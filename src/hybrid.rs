//! Hybrid isolation: small tenants share one database, large ones get their own.
//!
//! With `TENANCY_ISOLATION=hybrid` every tenant carries a [`Placement`] in
//! `data.tenancy_placement` (or the configured default):
//!
//! - **shared**: its rows live in the shared database (the template connection's), isolated by
//!   PostgreSQL row-level security, like [`Isolation::RowLevelSecurity`](crate::config::Isolation);
//! - **dedicated**: it has a database of its own, like database-per-tenant.
//!
//! One set of tenant migrations serves both: write them for row-level security (a tenant column
//! plus [`rls::enable`](crate::rls::enable)), and declare the tenant tables on the builder, parents
//! first:
//!
//! ```ignore
//! Tenancy::builder(config)
//!     .default_bootstrappers()          // picks the Hybrid bootstrapper
//!     .tenant_migrations(tenant_migrations())
//!     .tenant_table("projects")
//!     .tenant_table("tasks")            // tasks reference projects
//! ```
//!
//! A tenant that outgrows the shared database moves with [`promote`] (`tenants:promote`). The
//! reverse isn't offered: ids a dedicated database generated can collide with other tenants' ids
//! in the shared tables.
//!
//! Requirements: PostgreSQL, and an application role that is neither a superuser nor `BYPASSRLS`
//! (otherwise row-level security isolates nothing) and has `CREATEDB` (it creates the dedicated
//! databases). Destructive operations check the role and refuse a bypassing one.

use std::collections::BTreeMap;
use std::time::Duration;

use laravel::db::{Connection, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json, json};

use crate::bootstrap::database;
use crate::config::{Isolation, Placement};
use crate::error::{Result, TenancyError};
use crate::id::TenantId;
use crate::model::{Maintenance, Tenant, keys};
use crate::registry::Lease;
use crate::sql::{quote_identifier, trusted, validate_identifier};
use crate::tenancy::Tenancy;

/// The data key that records a promotion in progress.
pub const PROMOTION_KEY: &str = "tenancy_promotion";

/// The policy name [`rls::Policy`](crate::rls::Policy) creates.
const POLICY_NAME: &str = "tenancy_isolation";

impl Tenancy {
    /// Whether isolation is [`Isolation::Hybrid`].
    #[must_use]
    pub fn is_hybrid(&self) -> bool {
        self.config().database.isolation == Isolation::Hybrid
    }

    /// `tenant`'s placement: `data.tenancy_placement`, or the configured default.
    #[must_use]
    pub fn placement_of(&self, tenant: &Tenant) -> Placement {
        tenant
            .get::<String>(keys::PLACEMENT)
            .as_deref()
            .and_then(Placement::parse)
            .unwrap_or(self.config().database.default_placement)
    }

    /// Whether `tenant` lives in the shared database (hybrid isolation and a shared placement).
    #[must_use]
    pub fn is_shared_tenant(&self, tenant: &Tenant) -> bool {
        self.is_hybrid() && self.placement_of(tenant) == Placement::Shared
    }
}

impl Tenant {
    /// Set the tenant's hybrid placement (before provisioning it).
    #[must_use]
    pub fn with_placement(self, placement: Placement) -> Self {
        self.with(keys::PLACEMENT, placement.as_str())
    }
}

/// A leased connection to one side of a tenant's data.
pub(crate) struct Side {
    _lease: Lease,
    pub(crate) connection: Connection,
}

/// A connection to `tenant`'s rows in the shared database (its row-level-security session pool).
pub(crate) fn shared_side(tenancy: &Tenancy, tenant: &Tenant) -> Result<Side> {
    let name = database::rls_connection_name(tenant);
    let config = database::rls_connection_config(tenancy, tenant, None)?;
    let lease = tenancy.registry().acquire(&name, || config)?;
    Ok(Side {
        _lease: lease,
        connection: laravel::db::connection(&name)?,
    })
}

/// A connection to `tenant`'s own database.
pub(crate) fn dedicated_side(tenancy: &Tenancy, tenant: &Tenant) -> Result<Side> {
    let name = database::database_connection_name(tenant);
    let config = database::dedicated_connection_config(tenancy, tenant, None)?;
    let lease = tenancy.registry().acquire(&name, || config)?;
    Ok(Side {
        _lease: lease,
        connection: laravel::db::connection(&name)?,
    })
}

fn require_hybrid(tenancy: &Tenancy) -> Result<()> {
    if !tenancy.is_hybrid() {
        return Err(TenancyError::Config("this needs TENANCY_ISOLATION=hybrid".into()).into());
    }
    if tenancy.admin().dialect()? != database::Dialect::Postgres {
        return Err(TenancyError::Unsupported("hybrid isolation needs PostgreSQL".into()).into());
    }
    Ok(())
}

/// Reasons not to touch the shared tables through `connection`: a role that bypasses row-level
/// security, no declared tenant tables, or a table with a tenancy policy that isn't declared (its
/// rows would be left behind).
pub(crate) async fn shared_refusals(
    tenancy: &Tenancy,
    connection: &Connection,
) -> Result<Vec<String>> {
    let mut refusals = Vec::new();
    let row = connection
        .query(
            "SELECT (rolsuper OR rolbypassrls) AS bypass, current_user::text AS role \
             FROM pg_roles WHERE rolname = current_user",
        )
        .select_one()
        .await?;
    if let Some(row) = row
        && row.try_get::<bool>("bypass")?
    {
        let role: String = row.try_get("role")?;
        refusals.push(format!(
            "the role `{role}` bypasses row-level security, so the shared tables aren't isolated"
        ));
    }
    let declared = tenancy.schema().tenant_tables();
    if declared.is_empty() {
        refusals.push(
            "no tenant tables are declared (TenancyBuilder::tenant_table), so the tenant's shared rows can't be found"
                .into(),
        );
    }
    let rows = connection
        .query(trusted(format!(
            "SELECT tablename::text AS name FROM pg_policies \
             WHERE policyname = '{POLICY_NAME}' AND schemaname = current_schema() ORDER BY 1"
        )))
        .select()
        .await?;
    for row in rows {
        let table: String = row.try_get("name")?;
        if !declared.iter().any(|(name, _)| *name == table) {
            refusals.push(format!(
                "the table `{table}` has a tenancy policy but isn't declared with tenant_table"
            ));
        }
    }
    Ok(refusals)
}

fn quoted(name: &str) -> Result<String> {
    Ok(quote_identifier(
        laravel::db::Driver::Postgres,
        validate_identifier(name)?,
    )?)
}

/// `tenant`'s row count in each declared table, through `connection`, with an explicit filter on
/// the tenant column (never row-level security alone).
async fn counts(
    tenancy: &Tenancy,
    connection: &Connection,
    id: &TenantId,
) -> Result<BTreeMap<String, i64>> {
    let mut counts = BTreeMap::new();
    for (table, column) in tenancy.schema().tenant_tables() {
        let row = connection
            .query(trusted(format!(
                "SELECT count(*)::bigint AS n FROM {} WHERE {}::text = $1",
                quoted(table)?,
                quoted(column)?
            )))
            .bind(id.to_string())
            .select_one()
            .await?
            .ok_or_else(|| TenancyError::Config(format!("counting `{table}` returned nothing")))?;
        counts.insert(table.clone(), row.try_get::<i64>("n")?);
    }
    Ok(counts)
}

/// `tenant`'s row count in each declared table of the shared database.
///
/// # Errors
///
/// Fails without hybrid isolation, or on database errors.
pub async fn shared_row_counts(
    tenancy: &Tenancy,
    tenant: &Tenant,
) -> Result<BTreeMap<String, i64>> {
    require_hybrid(tenancy)?;
    let side = shared_side(tenancy, tenant)?;
    counts(tenancy, &side.connection, &tenant.id).await
}

/// Delete `tenant`'s rows from the declared shared tables (children first) in one transaction, on
/// its row-level-security connection **and** with an explicit filter on the tenant column.
/// Refuses on a role that bypasses row-level security or an undeclared tenancy policy table.
///
/// # Errors
///
/// Refuses as above; fails on database errors (nothing is deleted then).
pub async fn delete_shared_rows(
    tenancy: &Tenancy,
    tenant: &Tenant,
) -> Result<BTreeMap<String, u64>> {
    require_hybrid(tenancy)?;
    let side = shared_side(tenancy, tenant)?;
    let refusals = shared_refusals(tenancy, &side.connection).await?;
    if !refusals.is_empty() {
        return Err(TenancyError::Refused(refusals.join("; ")).into());
    }
    let tables = tenancy.schema().tenant_tables().to_vec();
    let id = tenant.id.to_string();
    side.connection
        .transaction(async move |tx: &mut Transaction<'_>| {
            let mut deleted = BTreeMap::new();
            for (table, column) in tables.iter().rev() {
                let n = tx
                    .query(trusted(format!(
                        "DELETE FROM {} WHERE {}::text = $1",
                        quoted(table)?,
                        quoted(column)?
                    )))
                    .bind(id.clone())
                    .delete()
                    .await?;
                deleted.insert(table.clone(), n);
            }
            Ok(deleted)
        })
        .await
}

/// What [`promote`] does besides its steps.
#[derive(Debug, Clone)]
pub struct PromoteOptions {
    /// How long to wait after putting the tenant in maintenance, and again after switching it,
    /// so other processes' resolver caches see the change (default: the resolver cache TTL).
    pub settle: Duration,
    /// Test hook: fail after copying this many tables.
    #[doc(hidden)]
    pub fail_after_tables: Option<usize>,
}

impl PromoteOptions {
    /// Wait the resolver cache TTL.
    #[must_use]
    pub fn new(tenancy: &Tenancy) -> Self {
        Self {
            settle: tenancy.config().resolver_cache_ttl,
            fail_after_tables: None,
        }
    }
}

/// What [`promote`] did.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct PromoteReport {
    /// The steps, in order.
    pub steps: Vec<String>,
    /// Rows copied per table.
    pub copied: BTreeMap<String, i64>,
}

/// The promotion record kept in the tenant's data until a promotion finishes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Promotion {
    /// Whether the tenant was in maintenance before the promotion started.
    maintenance_was_on: bool,
    /// Rows copied per table, set when the tenant switched to its own database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    copied: Option<BTreeMap<String, i64>>,
}

async fn patch(tenancy: &Tenancy, id: &TenantId, values: Vec<(&str, Json)>) -> Result<()> {
    let mut patch = Map::new();
    for (key, value) in values {
        patch.insert(key.to_owned(), value);
    }
    tenancy.store().merge_data(id, patch).await
}

/// Move a shared tenant into a database of its own.
///
/// 1. put it in maintenance and record the promotion, then wait [`settle`](PromoteOptions::settle);
/// 2. refuse a role that bypasses row-level security or an undeclared policy table;
/// 3. create its database (dropping one a failed promotion left) and run the tenant migrations;
/// 4. copy its rows table by table (parents first) in one transaction, then reset sequences;
/// 5. check the copied counts;
/// 6. switch it to `dedicated` (the commit point), close its pools, wait `settle` again;
/// 7. delete its shared rows, refusing when they changed since the copy;
/// 8. end maintenance (unless it was on before) and remove the record.
///
/// Running it again resumes: before the switch it starts over, after the switch it only finishes
/// the clean-up. HTTP requests see the maintenance; queue workers and scheduled commands don't, so
/// pause them for the tenant while it moves.
///
/// # Errors
///
/// Refuses without hybrid isolation, for an unknown tenant, or when a guard above fails. Fails on
/// database errors, leaving the tenant in maintenance and the promotion recorded.
pub async fn promote(
    tenancy: &Tenancy,
    id: &TenantId,
    options: &PromoteOptions,
) -> Result<PromoteReport> {
    require_hybrid(tenancy)?;
    let store = tenancy.store();
    let tenant = store.find_or_fail(id).await?;
    let mut report = PromoteReport::default();
    let promotion = tenant.get::<Promotion>(PROMOTION_KEY);

    if tenancy.placement_of(&tenant) == Placement::Dedicated {
        let Some(promotion) = promotion else {
            report
                .steps
                .push("the tenant already has its own database".into());
            return Ok(report);
        };
        return finish(tenancy, &tenant, promotion, options, report).await;
    }

    let promotion = match promotion {
        Some(promotion) => {
            report.steps.push("resuming an unfinished promotion".into());
            promotion
        }
        None => {
            let promotion = Promotion {
                maintenance_was_on: tenant.maintenance().is_some(),
                copied: None,
            };
            let mut values = vec![(PROMOTION_KEY, serde_json::to_value(&promotion)?)];
            if !promotion.maintenance_was_on {
                values.push((
                    keys::MAINTENANCE,
                    serde_json::to_value(Maintenance {
                        message: Some("Moving to a dedicated database".into()),
                        retry_after: Some(60),
                        secret: None,
                    })?,
                ));
            }
            patch(tenancy, id, values).await?;
            report.steps.push("put the tenant in maintenance".into());
            promotion
        }
    };
    tokio::time::sleep(options.settle).await;

    let shared = shared_side(tenancy, &tenant)?;
    let refusals = shared_refusals(tenancy, &shared.connection).await?;
    if !refusals.is_empty() {
        return Err(TenancyError::Refused(refusals.join("; ")).into());
    }

    let settings = &tenancy.config().database;
    let name = database::database_name(tenancy, &tenant)?;
    if settings.database_prefix.is_empty() && settings.database_suffix.is_empty() {
        return Err(TenancyError::Refused(format!(
            "tenant databases have neither a prefix nor a suffix, so `{name}` could be any database"
        ))
        .into());
    }
    let admin = tenancy.admin();
    admin.close_pools(&tenant);
    if admin.database_exists(&name).await? {
        // The tenant is still shared and its promotion is recorded: this is the database an
        // earlier attempt created.
        admin.drop_database(&name).await?;
        report
            .steps
            .push(format!("dropped {name} left by an earlier attempt"));
    }
    admin.create_database(&name).await?;
    report.steps.push(format!("created database {name}"));
    let dedicated_tenant = tenant.clone().with_placement(Placement::Dedicated);
    if tenancy.schema().migrations.is_some() {
        let migrated = tenancy.migrate(dedicated_tenant.clone()).await?;
        report.steps.push(format!(
            "ran {} tenant migrations",
            migrated.migrations.len()
        ));
    }

    let copied = copy_rows(tenancy, &tenant, &shared, options).await?;
    report
        .steps
        .push(format!("copied {} rows", copied.values().sum::<i64>()));

    let target = dedicated_side(tenancy, &dedicated_tenant)?;
    let landed = counts(tenancy, &target.connection, id).await?;
    drop(target);
    if landed != copied {
        return Err(TenancyError::Refused(format!(
            "the copy doesn't match: read {copied:?}, found {landed:?} in {name}"
        ))
        .into());
    }

    drop(shared);
    let promotion = Promotion {
        copied: Some(copied.clone()),
        ..promotion
    };
    patch(
        tenancy,
        id,
        vec![
            (keys::PLACEMENT, json!(Placement::Dedicated.as_str())),
            (PROMOTION_KEY, serde_json::to_value(&promotion)?),
        ],
    )
    .await?;
    admin.close_pools(&tenant);
    report
        .steps
        .push("switched the tenant to its own database".into());
    report.copied = copied;
    let tenant = store.find_or_fail(id).await?;
    finish(tenancy, &tenant, promotion, options, report).await
}

/// After the switch: wait, check the shared rows didn't change, delete them, end maintenance.
async fn finish(
    tenancy: &Tenancy,
    tenant: &Tenant,
    promotion: Promotion,
    options: &PromoteOptions,
    mut report: PromoteReport,
) -> Result<PromoteReport> {
    tokio::time::sleep(options.settle).await;
    let copied = promotion.copied.clone().unwrap_or_default();
    let remaining = shared_row_counts(tenancy, tenant).await?;
    let changed: Vec<String> = remaining
        .iter()
        .filter(|(table, n)| **n != 0 && copied.get(*table) != Some(*n))
        .map(|(table, n)| {
            format!(
                "{table}: {n} shared rows, {} copied",
                copied.get(table).copied().unwrap_or(0)
            )
        })
        .collect();
    if !changed.is_empty() {
        return Err(TenancyError::Refused(format!(
            "the tenant's shared rows changed after the copy, so they weren't deleted ({}); move the new rows by hand, then delete them or run the promotion again",
            changed.join(", ")
        ))
        .into());
    }
    let deleted = delete_shared_rows(tenancy, tenant).await?;
    report.steps.push(format!(
        "deleted {} shared rows",
        deleted.values().sum::<u64>()
    ));
    let mut values = vec![(PROMOTION_KEY, Json::Null)];
    if !promotion.maintenance_was_on {
        values.push((keys::MAINTENANCE, Json::Null));
        report.steps.push("ended maintenance".into());
    }
    patch(tenancy, &tenant.id, values).await?;
    if report.copied.is_empty() {
        report.copied = copied;
    }
    Ok(report)
}

/// Copy `tenant`'s rows of every declared table from the shared database into its own database,
/// in one transaction on the target, then move each serial column's sequence past the copied ids.
async fn copy_rows(
    tenancy: &Tenancy,
    tenant: &Tenant,
    shared: &Side,
    options: &PromoteOptions,
) -> Result<BTreeMap<String, i64>> {
    let mut batches = Vec::new();
    for (table, column) in tenancy.schema().tenant_tables() {
        let row = shared
            .connection
            .query(trusted(format!(
                "SELECT COALESCE(json_agg(t), '[]'::json)::text AS rows, count(*)::bigint AS n \
                 FROM {} AS t WHERE {}::text = $1",
                quoted(table)?,
                quoted(column)?
            )))
            .bind(tenant.id.to_string())
            .select_one()
            .await?
            .ok_or_else(|| TenancyError::Config(format!("reading `{table}` returned nothing")))?;
        batches.push((
            table.clone(),
            row.try_get::<String>("rows")?,
            row.try_get::<i64>("n")?,
        ));
    }
    let target = dedicated_side(
        tenancy,
        &tenant.clone().with_placement(Placement::Dedicated),
    )?;
    let fail_after = options.fail_after_tables;
    target
        .connection
        .transaction(async move |tx: &mut Transaction<'_>| {
            let mut copied = BTreeMap::new();
            for (index, (table, rows, n)) in batches.into_iter().enumerate() {
                if fail_after == Some(index) {
                    return Err(TenancyError::Config(format!(
                        "injected failure before copying `{table}`"
                    ))
                    .into());
                }
                let name = quoted(&table)?;
                tx.query(trusted(format!(
                    "INSERT INTO {name} OVERRIDING SYSTEM VALUE \
                     SELECT * FROM json_populate_recordset(NULL::{name}, $1::json)"
                )))
                .bind(rows)
                .statement()
                .await?;
                let serials = tx
                    .query(
                        "SELECT attname::text AS name FROM pg_attribute \
                         WHERE attrelid = $1::text::regclass AND attnum > 0 AND NOT attisdropped \
                         AND pg_get_serial_sequence($1::text, attname::text) IS NOT NULL",
                    )
                    .bind(table.clone())
                    .select()
                    .await?;
                for serial in serials {
                    let column: String = serial.try_get("name")?;
                    tx.query(trusted(format!(
                        "SELECT setval(pg_get_serial_sequence($1::text, $2::text), \
                         COALESCE((SELECT max({}) FROM {name}), 0) + 1, false)",
                        quoted(&column)?
                    )))
                    .bind(table.clone())
                    .bind(column.clone())
                    .select_one()
                    .await?;
                }
                copied.insert(table, n);
            }
            Ok(copied)
        })
        .await
}
