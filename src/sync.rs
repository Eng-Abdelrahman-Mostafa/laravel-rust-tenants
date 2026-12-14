//! Keeping a table's rows in step between the central database and tenant databases.
//!
//! Some records live in both places: a user who signs in centrally and owns a profile in each of
//! their tenants, or a central catalogue every tenant keeps a copy of. A [`SyncedTable`] names the
//! central table, the tenant table, the key column both share, and the columns to copy:
//!
//! ```ignore
//! let users = SyncedTable::new("users", "users", "global_id").columns(["name", "email"]);
//!
//! // A central change, copied to the tenants that have this user:
//! tenancy::sync::push(&tenancy, &users, &json!(global_id), &tenant_ids).await;
//! // A change made inside a tenant, copied to central, then to the user's other tenants:
//! tenancy::sync::pull(&tenancy, &users, &tenant, &json!(global_id)).await?;
//! tenancy::sync::push(&tenancy, &users, &json!(global_id), &others).await;
//! ```
//!
//! Rows are upserted on the key (the key column needs a unique index on both sides); a key whose
//! central row is gone is deleted from the tenants. Tenants are written through [`TenantRunner`],
//! so one failing tenant doesn't stop the others, and the [`Summary`] says which failed. Which
//! tenants hold which keys is application data: pass the tenant ids (or every tenant).
//!
//! Values travel as text, integers, floats, booleans or JSON, which covers the usual columns; a
//! column of another type needs a cast in the application's own sync code.

use serde_json::{Map, Value as Json};

use laravel::db::{Connection, Driver, Value};

use crate::error::{Result, TenancyError};
use crate::id::TenantId;
use crate::model::Tenant;
use crate::runner::{Summary, TenantRunner};
use crate::sql::{quote_identifier, validate_identifier};
use crate::store::{Statement, decode_any, val};
use crate::tenancy::Tenancy;

/// A table synced between central and tenants.
#[derive(Debug, Clone)]
pub struct SyncedTable {
    central_table: String,
    tenant_table: String,
    key: String,
    columns: Vec<String>,
}

impl SyncedTable {
    /// Sync `central_table` and `tenant_table` on the `key` column.
    #[must_use]
    pub fn new(central_table: &str, tenant_table: &str, key: &str) -> Self {
        Self {
            central_table: central_table.to_owned(),
            tenant_table: tenant_table.to_owned(),
            key: key.to_owned(),
            columns: Vec::new(),
        }
    }

    /// The columns to copy (besides the key).
    #[must_use]
    pub fn columns<I: IntoIterator<Item = S>, S: Into<String>>(mut self, columns: I) -> Self {
        self.columns = columns.into_iter().map(Into::into).collect();
        self
    }

    fn validate(&self) -> Result<()> {
        for name in [&self.central_table, &self.tenant_table, &self.key]
            .into_iter()
            .chain(&self.columns)
        {
            validate_identifier(name)?;
        }
        if self.columns.is_empty() {
            return Err(
                TenancyError::Config("a synced table needs at least one column".into()).into(),
            );
        }
        Ok(())
    }
}

fn bind_json(value: &Json) -> Value<'static> {
    match value {
        Json::Null => Value::Text(None),
        Json::Bool(value) => val(*value),
        Json::Number(number) => match number.as_i64() {
            Some(value) => val(value),
            None => val(number.as_f64().unwrap_or_default()),
        },
        Json::String(value) => val(value.clone()),
        other => Value::json(other.clone()),
    }
}

async fn read(
    connection: &Connection,
    table: &str,
    synced: &SyncedTable,
    key: &Json,
) -> Result<Option<Map<String, Json>>> {
    let driver = connection.driver();
    let columns = synced
        .columns
        .iter()
        .map(|column| quote_identifier(driver, column))
        .collect::<std::result::Result<Vec<_>, _>>()?
        .join(", ");
    let mut statement = Statement::new(driver);
    statement
        .push(&format!(
            "SELECT {columns} FROM {} WHERE {} = ",
            quote_identifier(driver, table)?,
            quote_identifier(driver, &synced.key)?
        ))
        .bind(bind_json(key));
    let Some(row) = statement.query(connection).select_one().await? else {
        return Ok(None);
    };
    Ok(Some(
        synced
            .columns
            .iter()
            .map(|column| (column.clone(), decode_any(&row, column)))
            .collect(),
    ))
}

async fn write(
    connection: &Connection,
    table: &str,
    synced: &SyncedTable,
    key: &Json,
    row: Option<&Map<String, Json>>,
) -> Result<()> {
    let driver = connection.driver();
    let quoted_table = quote_identifier(driver, table)?;
    let quoted_key = quote_identifier(driver, &synced.key)?;
    let mut statement = Statement::new(driver);
    let Some(row) = row else {
        statement
            .push(&format!("DELETE FROM {quoted_table} WHERE {quoted_key} = "))
            .bind(bind_json(key));
        statement.query(connection).delete().await?;
        return Ok(());
    };
    let columns: Vec<String> = synced
        .columns
        .iter()
        .map(|column| quote_identifier(driver, column))
        .collect::<std::result::Result<_, _>>()?;
    statement.push(&format!(
        "INSERT INTO {quoted_table} ({quoted_key}, {}) VALUES (",
        columns.join(", ")
    ));
    statement.bind(bind_json(key));
    for column in &synced.columns {
        statement
            .push(", ")
            .bind(bind_json(row.get(column).unwrap_or(&Json::Null)));
    }
    let updates: Vec<String> = columns
        .iter()
        .map(|column| match driver {
            Driver::MySql | Driver::MariaDb => format!("{column} = VALUES({column})"),
            _ => format!("{column} = EXCLUDED.{column}"),
        })
        .collect();
    match driver {
        Driver::MySql | Driver::MariaDb => {
            statement.push(&format!(") ON DUPLICATE KEY UPDATE {}", updates.join(", ")))
        }
        _ => statement.push(&format!(
            ") ON CONFLICT ({quoted_key}) DO UPDATE SET {}",
            updates.join(", ")
        )),
    };
    statement.query(connection).statement().await?;
    Ok(())
}

/// Copy the central row of `key` to each of `tenants` (or delete it there when the central row is
/// gone). One tenant's failure doesn't stop the others.
///
/// # Errors
///
/// Fails before writing anything when the table definition is invalid or central can't be read.
pub async fn push(
    tenancy: &Tenancy,
    synced: &SyncedTable,
    key: &Json,
    tenants: &[TenantId],
) -> Result<Summary> {
    synced.validate()?;
    let row = read(&tenancy.central_db()?, &synced.central_table, synced, key).await?;
    let mut targets = Vec::with_capacity(tenants.len());
    for id in tenants {
        targets.push(tenancy.store().find_or_fail(id).await?);
    }
    let row = row.as_ref();
    Ok(TenantRunner::new(tenancy)
        .run_in_scope(
            tenancy,
            targets,
            |_tenant| async move {
                write(
                    &crate::db::connection()?,
                    &synced.tenant_table,
                    synced,
                    key,
                    row,
                )
                .await?;
                Ok(if row.is_some() { "synced" } else { "deleted" }.to_owned())
            },
            |_| {},
        )
        .await)
}

/// Copy `tenant`'s row of `key` to central (or delete it there when the tenant's row is gone).
///
/// # Errors
///
/// Fails when the table definition is invalid or either side fails.
pub async fn pull(
    tenancy: &Tenancy,
    synced: &SyncedTable,
    tenant: &Tenant,
    key: &Json,
) -> Result<()> {
    synced.validate()?;
    let row = tenancy
        .run_on_primary(tenant.clone(), async {
            read(&crate::db::connection()?, &synced.tenant_table, synced, key).await
        })
        .await??;
    write(
        &tenancy.central_db()?,
        &synced.central_table,
        synced,
        key,
        row.as_ref(),
    )
    .await
}
