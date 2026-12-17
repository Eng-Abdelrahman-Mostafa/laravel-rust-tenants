//! Deleting a tenant and everything it owns, safely.
//!
//! A purge is two steps. [`preview`] builds a [`PurgePlan`]: the domains, the database or schema,
//! the storage and how many files it holds, plus warnings and **refusals**. [`purge`] executes a
//! plan only when it has no refusals and the caller typed the tenant's id as confirmation.
//!
//! Refusals guard against deleting what isn't the tenant's:
//!
//! - its bucket is the central bucket, or another tenant's bucket too;
//! - its local storage root isn't a directory of its own under the tenants root;
//! - its database name has neither a prefix nor a suffix (it could name any database);
//! - its schema is `public`.
//!
//! The teardown runs in an order that stops traffic first and deletes the row last, so a failure
//! half-way leaves a tenant that can be purged again (every step is idempotent):
//!
//! 1. `TenantDeleting` (a listener error aborts before anything is touched);
//! 2. remove the domains (requests stop resolving to the tenant);
//! 3. bump the tenant's cache version (its cached values become unreachable);
//! 4. delete its files;
//! 5. close its pools and drop its database or schema;
//! 6. delete the row and lookups, then `TenantDeleted`.

use std::path::Path;

use crate::admin::Created;
use crate::bootstrap::database;
use crate::config::Isolation;
use crate::error::{Result, TenancyError};
use crate::events;
use crate::model::{Domain, Tenant, keys};
use crate::storage::{StorageTarget, TenantDisk};
use crate::tenancy::Tenancy;

/// What a purge would delete.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PurgePlan {
    /// The tenant.
    pub tenant: Tenant,
    /// Its domains.
    pub domains: Vec<Domain>,
    /// Its database or schema, if the isolation gives it one.
    pub database: Option<Created>,
    /// Whether the database or schema exists.
    pub database_exists: bool,
    /// Under hybrid isolation, the tenant's rows per declared table in the shared database.
    pub shared_rows: Option<std::collections::BTreeMap<String, i64>>,
    /// Where its files live, if storage is configured.
    pub storage: Option<StorageTarget>,
    /// How many files it holds (`None` when they couldn't be listed).
    pub files: Option<usize>,
    /// Things to know that don't block the purge.
    pub warnings: Vec<String>,
    /// Reasons the purge is refused.
    pub refusals: Vec<String>,
}

impl PurgePlan {
    /// Whether [`purge`] would execute this plan.
    #[must_use]
    pub fn allowed(&self) -> bool {
        self.refusals.is_empty()
    }

    /// The text the operator must type to confirm: the tenant's id.
    #[must_use]
    pub fn confirmation(&self) -> String {
        self.tenant.id.to_string()
    }

    /// The plan as lines for a console.
    #[must_use]
    pub fn lines(&self) -> Vec<String> {
        let mut lines = vec![format!("Tenant {}", self.tenant.id)];
        let domains: Vec<&str> = self
            .domains
            .iter()
            .map(|domain| domain.domain.as_str())
            .collect();
        lines.push(format!(
            "Domains: {}",
            if domains.is_empty() {
                "none".to_owned()
            } else {
                domains.join(", ")
            }
        ));
        lines.push(match &self.database {
            Some(Created::Database(name)) => {
                format!("Database: {name}{}", missing(self.database_exists))
            }
            Some(Created::Schema(name)) => {
                format!("Schema: {name}{}", missing(self.database_exists))
            }
            None if self.shared_rows.is_some() => "Database: shared".to_owned(),
            None => "Database: shared (rows in shared tables are not deleted)".to_owned(),
        });
        if let Some(rows) = &self.shared_rows {
            let listed: Vec<String> = rows
                .iter()
                .map(|(table, n)| format!("{table} {n}"))
                .collect();
            lines.push(format!("Shared rows to delete: {}", listed.join(", ")));
        }
        lines.push(match &self.storage {
            Some(StorageTarget::LocalRoot(root)) => {
                format!("Files: {} ({})", root.display(), count(self.files))
            }
            Some(StorageTarget::SharedBucket { bucket, prefix }) => {
                format!("Files: s3://{bucket}/{prefix}/ ({})", count(self.files))
            }
            Some(StorageTarget::OwnBucket(bucket)) => {
                format!(
                    "Files: every object in bucket {bucket} ({}; the bucket itself is kept)",
                    count(self.files)
                )
            }
            None => "Files: no storage configured".to_owned(),
        });
        lines.extend(
            self.warnings
                .iter()
                .map(|warning| format!("Warning: {warning}")),
        );
        lines.extend(
            self.refusals
                .iter()
                .map(|refusal| format!("Refused: {refusal}")),
        );
        lines
    }
}

fn missing(exists: bool) -> &'static str {
    if exists { "" } else { " (doesn't exist)" }
}

fn count(files: Option<usize>) -> String {
    files.map_or_else(
        || "unknown file count".to_owned(),
        |files| format!("{files} files"),
    )
}

/// What a purge did.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct PurgeReport {
    /// The completed steps, in order.
    pub steps: Vec<String>,
}

/// Build the purge plan of `tenant`. Reads only.
///
/// # Errors
///
/// Fails on database errors.
pub async fn preview(tenancy: &Tenancy, tenant: &Tenant) -> Result<PurgePlan> {
    let config = tenancy.config();
    let store = tenancy.store();
    let mut plan = PurgePlan {
        tenant: tenant.clone(),
        domains: store.domains(&tenant.id).await?,
        database: None,
        database_exists: false,
        shared_rows: None,
        storage: None,
        files: None,
        warnings: Vec::new(),
        refusals: Vec::new(),
    };

    let admin = tenancy.admin();
    match config.database.isolation {
        Isolation::Database => {
            let name = database::database_name(tenancy, tenant)?;
            if config.database.database_prefix.is_empty() && config.database.database_suffix.is_empty() {
                plan.refusals.push(format!(
                    "tenant databases have neither a prefix nor a suffix, so `{name}` could be any database"
                ));
            }
            plan.database_exists = admin.database_exists(&name).await?;
            plan.database = Some(Created::Database(name));
        }
        Isolation::Schema => {
            let name = database::schema_name(tenancy, tenant)?;
            if name == "public" {
                plan.refusals.push("the tenant's schema is `public`".into());
            }
            plan.database_exists = admin.schema_exists(&name).await?;
            plan.database = Some(Created::Schema(name));
        }
        Isolation::Hybrid => preview_hybrid(tenancy, tenant, &mut plan).await?,
        Isolation::RowLevelSecurity | Isolation::None => plan.warnings.push(
            "the tenant shares the database: delete its rows from shared tables in a TenantDeleting listener".into(),
        ),
    }

    let storage_configured = tenancy.bootstrapper_names().contains(&"storage");
    if storage_configured {
        match TenantDisk::for_tenant(tenancy, tenant) {
            Ok(disk) => {
                plan.files = disk.all_files("").await.ok().map(|files| files.len());
                if plan.files.is_none() {
                    plan.warnings
                        .push("the tenant's files couldn't be listed".into());
                }
                let target = disk.target().clone();
                guard_storage(tenancy, tenant, &target, &mut plan.refusals).await?;
                plan.storage = Some(target);
            }
            Err(error) => plan
                .refusals
                .push(format!("the tenant's storage can't be resolved: {error}")),
        }
    }
    Ok(plan)
}

/// A hybrid tenant: its own database if it has one (dedicated, or left by an unfinished
/// promotion), and its rows in the shared database.
async fn preview_hybrid(tenancy: &Tenancy, tenant: &Tenant, plan: &mut PurgePlan) -> Result<()> {
    let config = tenancy.config();
    let shared = tenancy.is_shared_tenant(tenant);
    let name = database::database_name(tenancy, tenant)?;
    let exists = tenancy.admin().database_exists(&name).await?;
    if !shared || exists {
        if config.database.database_prefix.is_empty() && config.database.database_suffix.is_empty()
        {
            plan.refusals.push(format!(
                "tenant databases have neither a prefix nor a suffix, so `{name}` could be any database"
            ));
        }
        plan.database_exists = exists;
        plan.database = Some(Created::Database(name));
    }
    if tenancy.schema().tenant_tables().is_empty() && !shared {
        plan.warnings.push(
            "no tenant tables are declared, so leftover shared rows (from a promotion) aren't checked".into(),
        );
        return Ok(());
    }
    let side = crate::hybrid::shared_side(tenancy, tenant)?;
    plan.refusals
        .extend(crate::hybrid::shared_refusals(tenancy, &side.connection).await?);
    if !tenancy.schema().tenant_tables().is_empty() {
        plan.shared_rows = Some(crate::hybrid::shared_row_counts(tenancy, tenant).await?);
    }
    Ok(())
}

async fn guard_storage(
    tenancy: &Tenancy,
    tenant: &Tenant,
    target: &StorageTarget,
    refusals: &mut Vec<String>,
) -> Result<()> {
    let settings = &tenancy.config().storage;
    match target {
        StorageTarget::LocalRoot(root) => {
            let base = laravel::config().app.base_path.join(&settings.local_root);
            if !is_own_directory(root, &base) {
                refusals.push(format!(
                    "{} isn't a tenant directory under {}",
                    root.display(),
                    base.display()
                ));
            }
        }
        StorageTarget::SharedBucket { bucket, prefix } => {
            if prefix.trim_matches('/').is_empty() {
                refusals.push(format!(
                    "the tenant has no prefix in the shared bucket {bucket}"
                ));
            }
        }
        StorageTarget::OwnBucket(bucket) => {
            if let Some(reason) = crate::storage::reserved_bucket(tenancy, bucket) {
                refusals.push(format!("{bucket}: {reason}"));
            }
            for other in tenancy.store().all(None).await? {
                if other.id == tenant.id {
                    continue;
                }
                let theirs = other
                    .data
                    .get(keys::STORAGE)
                    .and_then(|storage| storage.get("bucket"))
                    .and_then(|bucket| bucket.as_str());
                if theirs == Some(bucket.as_str()) {
                    refusals.push(format!("tenant {} also uses the bucket {bucket}", other.id));
                }
            }
        }
    }
    Ok(())
}

fn is_own_directory(root: &Path, base: &Path) -> bool {
    root.parent() == Some(base) && root.file_name().is_some()
}

/// Execute `plan`.
///
/// # Errors
///
/// Refuses when the plan has refusals, the confirmation isn't the tenant's id, or the tenant no
/// longer exists. Otherwise fails at the first failing step; the steps already done stay done, and
/// purging again continues from there.
pub async fn purge(tenancy: &Tenancy, plan: &PurgePlan, confirmation: &str) -> Result<PurgeReport> {
    if confirmation.trim() != plan.confirmation() {
        return Err(TenancyError::Refused(format!(
            "type the tenant id `{}` to confirm the purge",
            plan.confirmation()
        ))
        .into());
    }
    let store = tenancy.store();
    let tenant = store.find_or_fail(&plan.tenant.id).await?;
    // Never act on the caller's plan: build it again and act on that, refusing when it no longer
    // matches what the operator confirmed.
    let fresh = preview(tenancy, &tenant).await?;
    if !fresh.allowed() {
        return Err(TenancyError::Refused(format!(
            "the purge is refused: {}",
            fresh.refusals.join("; ")
        ))
        .into());
    }
    if !plan.allowed() {
        return Err(TenancyError::Refused(format!(
            "the purge is refused: {}",
            plan.refusals.join("; ")
        ))
        .into());
    }
    let hosts = |plan: &PurgePlan| {
        plan.domains
            .iter()
            .map(|domain| domain.domain.clone())
            .collect::<Vec<_>>()
    };
    if fresh.database != plan.database
        || fresh.storage != plan.storage
        || hosts(&fresh) != hosts(plan)
    {
        return Err(TenancyError::Refused(
            "the tenant changed since the preview; preview it again before purging".into(),
        )
        .into());
    }
    let mut report = PurgeReport::default();

    events::dispatch(events::TenantDeleting {
        tenant: tenant.clone(),
    })
    .await?;
    report.steps.push("TenantDeleting dispatched".into());

    for domain in &fresh.domains {
        store.remove_domain(&domain.domain).await?;
        report
            .steps
            .push(format!("removed domain {}", domain.domain));
    }

    crate::cache::bump_version(Some(&tenant.id)).await?;
    report.steps.push("invalidated the tenant's cache".into());

    if fresh.storage.is_some() {
        let deleted = TenantDisk::for_tenant(tenancy, &tenant)?
            .delete_everything()
            .await?;
        report.steps.push(format!("deleted {deleted} files"));
    }

    if fresh.shared_rows.is_some() {
        let deleted = crate::hybrid::delete_shared_rows(tenancy, &tenant).await?;
        report.steps.push(format!(
            "deleted {} shared rows",
            deleted.values().sum::<u64>()
        ));
    }

    let admin = tenancy.admin();
    admin.close_pools(&tenant);
    match &fresh.database {
        Some(Created::Database(name)) => {
            admin.drop_database(name).await?;
            report.steps.push(format!("dropped database {name}"));
        }
        Some(Created::Schema(name)) => {
            admin.drop_schema(name).await?;
            report.steps.push(format!("dropped schema {name}"));
        }
        None => {}
    }

    store.delete_row(&tenant).await?;
    report.steps.push("deleted the tenant row".into());
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_roots_must_be_direct_children_of_the_tenants_root() {
        let base = Path::new("/app/storage/tenants");
        assert!(is_own_directory(Path::new("/app/storage/tenants/7"), base));
        assert!(!is_own_directory(base, base));
        assert!(!is_own_directory(Path::new("/app/storage"), base));
        assert!(!is_own_directory(
            Path::new("/app/storage/tenants/7/x"),
            base
        ));
    }
}
