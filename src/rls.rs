//! Row-level-security policies for tables shared by tenants.
//!
//! Call [`enable`] in the migration that creates a tenant-owned table. It turns RLS on, forces it
//! for the table owner too, and creates one policy that compares the table's tenant column to the
//! `app.tenant_id` setting:
//!
//! ```ignore
//! pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
//!     tx.schema().create("notes", |table| {
//!         table.id();
//!         table.big_integer("tenant_id");
//!         table.string("body");
//!     }).await?;
//!     tenancy::rls::enable(tx, &tenancy::rls::Policy::new("notes")).await
//! }
//! ```
//!
//! With no tenant set, `current_setting(.., true)` is `NULL`, the comparison is never true, and
//! the table returns no rows and refuses every insert: missing context fails closed. The column
//! defaults to the setting, so inserts don't have to name it.
//!
//! Superusers and roles with `BYPASSRLS` ignore every policy. The application must connect as an
//! ordinary role, or RLS isolates nothing.

use laravel::db::Transaction;

use crate::error::Result;
use crate::id::IdKind;
use crate::sql::{quote_identifier, trusted, validate_identifier};

/// A table's policy.
#[derive(Debug, Clone)]
pub struct Policy {
    table: String,
    column: String,
    setting: String,
    kind: IdKind,
    name: String,
}

impl Policy {
    /// A policy on `table`'s `tenant_id` column against `app.tenant_id`, for bigint ids.
    #[must_use]
    pub fn new(table: &str) -> Self {
        Self {
            table: table.to_owned(),
            column: "tenant_id".into(),
            setting: "app.tenant_id".into(),
            kind: IdKind::BigInt,
            name: "tenancy_isolation".into(),
        }
    }

    /// The tenant column (default `tenant_id`).
    #[must_use]
    pub fn column(mut self, column: &str) -> Self {
        column.clone_into(&mut self.column);
        self
    }

    /// The setting (default `app.tenant_id`; must match `TenancyConfig::database.rls_setting`).
    #[must_use]
    pub fn setting(mut self, setting: &str) -> Self {
        setting.clone_into(&mut self.setting);
        self
    }

    /// The id kind, which decides the cast (default bigint).
    #[must_use]
    pub fn id_kind(mut self, kind: IdKind) -> Self {
        self.kind = kind;
        self
    }

    /// The SQL statements that enable the policy.
    ///
    /// # Errors
    ///
    /// Fails on an invalid table, column or setting name.
    pub fn statements(&self) -> Result<Vec<String>> {
        let driver = laravel::db::Driver::Postgres;
        let table = quote_identifier(driver, validate_identifier(&self.table)?)?;
        let column = quote_identifier(driver, validate_identifier(&self.column)?)?;
        let name = quote_identifier(driver, validate_identifier(&self.name)?)?;
        let setting = crate::bootstrap::database::validate_setting(&self.setting)?;
        let current = match self.kind {
            IdKind::BigInt => format!("NULLIF(current_setting('{setting}', true), '')::bigint"),
            IdKind::Uuid => format!("NULLIF(current_setting('{setting}', true), '')::uuid"),
            IdKind::String => format!("NULLIF(current_setting('{setting}', true), '')"),
        };
        Ok(vec![
            format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
            format!("ALTER TABLE {table} FORCE ROW LEVEL SECURITY"),
            format!("DROP POLICY IF EXISTS {name} ON {table}"),
            format!(
                "CREATE POLICY {name} ON {table} USING ({column} = {current}) WITH CHECK ({column} = {current})"
            ),
            format!("ALTER TABLE {table} ALTER COLUMN {column} SET DEFAULT {current}"),
        ])
    }

    /// The statements that remove it, for a down migration.
    ///
    /// # Errors
    ///
    /// Fails on an invalid table, column or policy name.
    pub fn drop_statements(&self) -> Result<Vec<String>> {
        let driver = laravel::db::Driver::Postgres;
        let table = quote_identifier(driver, validate_identifier(&self.table)?)?;
        let column = quote_identifier(driver, validate_identifier(&self.column)?)?;
        let name = quote_identifier(driver, validate_identifier(&self.name)?)?;
        Ok(vec![
            format!("DROP POLICY IF EXISTS {name} ON {table}"),
            format!("ALTER TABLE {table} ALTER COLUMN {column} DROP DEFAULT"),
            format!("ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY"),
            format!("ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"),
        ])
    }
}

/// Enable `policy` inside a migration transaction. PostgreSQL only.
///
/// # Errors
///
/// Fails on another driver, an invalid name, or a failed statement.
pub async fn enable(tx: &mut Transaction<'_>, policy: &Policy) -> Result<()> {
    if tx.driver() != laravel::db::Driver::Postgres {
        return Err(
            crate::TenancyError::Unsupported("row-level security needs PostgreSQL".into()).into(),
        );
    }
    for statement in policy.statements()? {
        tx.query(trusted(statement)).unprepared().await?;
    }
    Ok(())
}

/// Remove `policy` inside a migration transaction.
///
/// # Errors
///
/// Fails on an invalid name or a failed statement.
pub async fn disable(tx: &mut Transaction<'_>, policy: &Policy) -> Result<()> {
    for statement in policy.drop_statements()? {
        tx.query(trusted(statement)).unprepared().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_a_fail_closed_policy() {
        let sql = Policy::new("notes").statements().unwrap();
        assert_eq!(sql[0], r#"ALTER TABLE "notes" ENABLE ROW LEVEL SECURITY"#);
        assert!(sql[3].contains(
            r#"USING ("tenant_id" = NULLIF(current_setting('app.tenant_id', true), '')::bigint)"#
        ));
        assert!(sql[3].contains("WITH CHECK"));
        let uuid = Policy::new("notes")
            .id_kind(IdKind::Uuid)
            .statements()
            .unwrap();
        assert!(uuid[3].contains("::uuid"));
    }

    #[test]
    fn rejects_injection() {
        assert!(Policy::new("notes; drop table x").statements().is_err());
        assert!(
            Policy::new("notes")
                .setting("app.x'; --")
                .statements()
                .is_err()
        );
    }
}
