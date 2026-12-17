//! Tenant migrations, seeders and (opt-in) rollbacks.
//!
//! The application keeps its tenant migrations in their own directory and hands them to the
//! builder:
//!
//! ```ignore
//! laravel::db::migrations!(fn tenant_migrations = "database/migrations/tenant");
//!
//! Tenancy::builder(config)
//!     .tenant_migrations(tenant_migrations())
//!     .seeder("roles", || Box::pin(async { seed_roles().await }))
//! ```
//!
//! They run with the framework's own migrator, against the tenant's connection, and are
//! recorded in the tenant's own `migrations` table. With row-level security every tenant shares
//! one database, so tenant migrations run once, on the shared connection.
//!
//! The framework's migrations are forward-only. `tenants:rollback` only works for migrations that
//! registered a [`down`](TenantSchema::down); it refuses the whole batch otherwise.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use laravel::db::{Connection, Migrations};
use laravel_database::db::migrations::Migrator;

use crate::config::Isolation;
use crate::error::{Result, TenancyError};
use crate::model::Tenant;
use crate::store::{Statement, val};
use crate::tenancy::Tenancy;

/// A boxed future returning the crate's result.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;
/// A seeder. It runs inside the tenant's scope, so the default connection is the tenant's.
pub type Seeder = Arc<dyn Fn() -> BoxFuture<()> + Send + Sync>;
/// The reverse of a migration, given the tenant's connection.
pub type Down = Arc<dyn Fn(Connection) -> BoxFuture<()> + Send + Sync>;

/// Everything that builds a tenant's database: migrations, seeders and optional downs.
#[derive(Clone, Default)]
pub struct TenantSchema {
    pub(crate) migrations: Option<Arc<Migrations>>,
    pub(crate) seeders: Vec<(String, Seeder)>,
    pub(crate) downs: HashMap<String, Down>,
    pub(crate) hooks: Vec<(String, Hook)>,
    pub(crate) tenant_tables: Vec<(String, String)>,
}

/// A provisioning hook registered on the builder; runs inside the new tenant's scope.
pub type Hook = Arc<dyn Fn(Arc<Tenant>) -> BoxFuture<()> + Send + Sync>;

impl std::fmt::Debug for TenantSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantSchema")
            .field("migrations", &self.migrations.is_some())
            .field(
                "seeders",
                &self
                    .seeders
                    .iter()
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>(),
            )
            .field("downs", &self.downs.keys().collect::<Vec<_>>())
            .field(
                "hooks",
                &self.hooks.iter().map(|(name, _)| name).collect::<Vec<_>>(),
            )
            .field("tenant_tables", &self.tenant_tables)
            .finish()
    }
}

impl TenantSchema {
    /// Declare a table that holds tenant rows, with the column naming the tenant, for hybrid
    /// isolation: promotion copies these tables and purging a shared tenant deletes from them.
    /// Declare parents before children (the order foreign keys need for inserts).
    #[must_use]
    pub fn tenant_table(mut self, table: &str, column: &str) -> Self {
        self.tenant_tables
            .push((table.to_owned(), column.to_owned()));
        self
    }

    /// The declared tenant tables and their tenant columns, parents first.
    #[must_use]
    pub fn tenant_tables(&self) -> &[(String, String)] {
        &self.tenant_tables
    }

    /// Set the tenant migrations.
    #[must_use]
    pub fn migrations(mut self, migrations: Migrations) -> Self {
        self.migrations = Some(Arc::new(migrations));
        self
    }

    /// Add a seeder; seeders run in the order they're added.
    #[must_use]
    pub fn seeder(
        mut self,
        name: &str,
        seeder: impl Fn() -> BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.seeders.push((name.to_owned(), Arc::new(seeder)));
        self
    }

    /// Add a provisioning hook, run by every [`Provisioner`](crate::provision::Provisioner) after
    /// the seeders, inside the new tenant's scope.
    #[must_use]
    pub fn provision_hook(
        mut self,
        name: &str,
        hook: impl Fn(Arc<Tenant>) -> BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.hooks.push((name.to_owned(), Arc::new(hook)));
        self
    }

    /// Register the reverse of the migration `name` (its file name without `.rs`).
    #[must_use]
    pub fn down(
        mut self,
        name: &str,
        down: impl Fn(Connection) -> BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.downs.insert(name.to_owned(), Arc::new(down));
        self
    }
}

/// What a migration run did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MigrationReport {
    /// The migrations that ran (or were rolled back), in order.
    pub migrations: Vec<String>,
}

impl Tenancy {
    fn tenant_migrations(&self) -> Result<Arc<Migrations>> {
        self.schema().migrations.clone().ok_or_else(|| {
            TenancyError::Config(
                "no tenant migrations: call TenancyBuilder::tenant_migrations".into(),
            )
            .into()
        })
    }

    /// Whether **every** tenant shares one database, so tenant migrations run only once on it.
    /// `false` under hybrid isolation, where the shared database and each dedicated tenant are
    /// migrated (see [`Tenancy::is_hybrid`]).
    #[must_use]
    pub fn shares_tenant_database(&self) -> bool {
        matches!(
            self.config().database.isolation,
            Isolation::RowLevelSecurity | Isolation::None
        )
    }

    /// Run `tenant`'s pending migrations inside its scope.
    ///
    /// # Errors
    ///
    /// Fails when a bootstrapper or a migration fails. Migrations that completed stay applied.
    pub async fn migrate(&self, tenant: impl Into<Arc<Tenant>>) -> Result<MigrationReport> {
        let migrations = self.tenant_migrations()?;
        self.run_on_primary(tenant, async move { migrate_default(&migrations).await })
            .await?
    }

    /// Run the tenant migrations once on the central (shared) connection, for row-level security.
    ///
    /// # Errors
    ///
    /// Fails when a migration fails.
    pub async fn migrate_shared(&self) -> Result<MigrationReport> {
        let migrations = self.tenant_migrations()?;
        self.central(async move { migrate_default(&migrations).await })
            .await
    }

    /// Run the seeders inside `tenant`'s scope.
    ///
    /// # Errors
    ///
    /// Fails at the first failing seeder.
    pub async fn seed(&self, tenant: impl Into<Arc<Tenant>>) -> Result<Vec<String>> {
        let seeders = self.schema().seeders.clone();
        self.run_on_primary(tenant, async move {
            let mut ran = Vec::new();
            for (name, seeder) in seeders {
                seeder().await?;
                ran.push(name);
            }
            Ok(ran)
        })
        .await?
    }

    /// Roll back the last `batches` batches of `tenant`'s migrations using the registered downs.
    /// Refuses (changing nothing) when any migration in those batches has no down.
    ///
    /// # Errors
    ///
    /// Fails when a down is missing or fails.
    pub async fn rollback(
        &self,
        tenant: impl Into<Arc<Tenant>>,
        batches: usize,
    ) -> Result<MigrationReport> {
        let downs = self.schema().downs.clone();
        self.run_on_primary(
            tenant,
            async move { rollback_default(&downs, batches).await },
        )
        .await?
    }

    /// Roll back on the shared connection (row-level security).
    ///
    /// # Errors
    ///
    /// Fails when a down is missing or fails.
    pub async fn rollback_shared(&self, batches: usize) -> Result<MigrationReport> {
        let downs = self.schema().downs.clone();
        self.central(async move { rollback_default(&downs, batches).await })
            .await
    }
}

async fn migrate_default(migrations: &Migrations) -> Result<MigrationReport> {
    let connection = laravel::db::manager().default_connection()?;
    let migrator = Migrator {
        connection,
        migrations,
    };
    let mut ran = Vec::new();
    migrator.migrate(|name| ran.push(name.to_owned())).await?;
    Ok(MigrationReport { migrations: ran })
}

async fn rollback_default(
    downs: &HashMap<String, Down>,
    batches: usize,
) -> Result<MigrationReport> {
    let connection = laravel::db::manager().default_connection()?;
    let rows = connection
        .query("SELECT migration, batch FROM migrations ORDER BY batch DESC, migration DESC")
        .select()
        .await?;
    let mut ran: Vec<(String, i64)> = Vec::new();
    for row in rows {
        ran.push((row.try_get("migration")?, row.try_get("batch")?));
    }
    let mut seen_batches: Vec<i64> = ran.iter().map(|(_, batch)| *batch).collect();
    seen_batches.dedup();
    let targets: Vec<i64> = seen_batches.into_iter().take(batches.max(1)).collect();
    let selected: Vec<String> = ran
        .into_iter()
        .filter(|(_, batch)| targets.contains(batch))
        .map(|(name, _)| name)
        .collect();
    let missing: Vec<&String> = selected
        .iter()
        .filter(|name| !downs.contains_key(*name))
        .collect();
    if !missing.is_empty() {
        let names: Vec<&str> = missing.iter().map(|name| name.as_str()).collect();
        return Err(TenancyError::Refused(format!(
            "Laravel Rust migrations are forward-only and these have no registered down: {}",
            names.join(", ")
        ))
        .into());
    }
    let mut rolled_back = Vec::new();
    for name in selected {
        let down = Arc::clone(&downs[&name]);
        down(connection.clone()).await?;
        let mut statement = Statement::new(connection.driver());
        statement
            .push("DELETE FROM migrations WHERE migration = ")
            .bind(val(name.clone()));
        statement.query(&connection).delete().await?;
        rolled_back.push(name);
    }
    Ok(MigrationReport {
        migrations: rolled_back,
    })
}
