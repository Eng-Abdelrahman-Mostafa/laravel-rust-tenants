//! Database isolation: a database per tenant, a schema per tenant, one database with
//! PostgreSQL row-level security, or a per-tenant mix of the first and last ([`Hybrid`]).
//!
//! All three register a tenant connection in the [`ConnectionRegistry`](crate::registry::ConnectionRegistry)
//! (copied from a template connection) and make it the scope's default connection, so raw queries,
//! the query builder and models all follow the tenant. The registry's lease keeps the pool open
//! while the scope runs.
//!
//! With read replicas configured, the bootstrappers lease a variant of that connection that reads
//! from the healthy replicas; see [`tenancy::replicas`](crate::replicas).

use async_trait::async_trait;
use laravel::config::database::{ConnectionConfig, Database, Source};

use crate::bootstrap::{Bootstrapper, Scope};
use crate::error::{Result, TenancyError};
use crate::model::{Tenant, keys};
use crate::sql::{quote_identifier, quote_literal, trusted, validate_identifier};
use crate::tenancy::Tenancy;

/// The database name of `tenant` for database-per-tenant: `data.tenancy_db_name` if set,
/// otherwise `<prefix><id><suffix>`.
///
/// # Errors
///
/// Fails when the name isn't a valid identifier.
pub fn database_name(tenancy: &Tenancy, tenant: &Tenant) -> Result<String, TenancyError> {
    let settings = &tenancy.config().database;
    let name = tenant
        .get::<String>(keys::DATABASE_NAME)
        .unwrap_or_else(|| {
            format!(
                "{}{}{}",
                settings.database_prefix,
                tenant.id.as_identifier_fragment(),
                settings.database_suffix
            )
        });
    validate_identifier(&name)?;
    Ok(name)
}

/// The schema name of `tenant` for schema-per-tenant: `data.tenancy_schema_name` if set,
/// otherwise `<schema_prefix><id>`.
///
/// # Errors
///
/// Fails when the name isn't a valid identifier.
pub fn schema_name(tenancy: &Tenancy, tenant: &Tenant) -> Result<String, TenancyError> {
    let name = tenant.get::<String>(keys::SCHEMA_NAME).unwrap_or_else(|| {
        format!(
            "{}{}",
            tenancy.config().database.schema_prefix,
            tenant.id.as_identifier_fragment()
        )
    });
    validate_identifier(&name)?;
    Ok(name)
}

/// The settings of the connection tenant connections copy: the bootstrapper's own template, the
/// configured `template_connection`, or the central connection.
///
/// # Errors
///
/// Fails when the connection isn't defined in the database configuration.
pub fn template_config(
    tenancy: &Tenancy,
    template: Option<&str>,
) -> Result<ConnectionConfig, TenancyError> {
    let name = template
        .map(str::to_owned)
        .or_else(|| tenancy.config().database.template_connection.clone())
        .unwrap_or_else(|| tenancy.central_connection());
    let config = laravel::config()
        .section::<Database>()
        .connections
        .get(&name)
        .cloned()
        .ok_or_else(|| {
            TenancyError::Config(format!("the template connection `{name}` isn't defined"))
        })?;
    // With failover, writes (and admin work: provisioning, migrations) go to the elected primary.
    let cluster = tenancy.replicas().cluster();
    cluster.configure(tenancy);
    Ok(cluster.redirect(config))
}

/// Which SQL dialect a connection config speaks, from its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    /// PostgreSQL.
    Postgres,
    /// MySQL or MariaDB.
    MySql,
    /// SQLite.
    Sqlite,
}

/// Detect the dialect of a connection config.
///
/// # Errors
///
/// Fails for sources this package doesn't understand.
pub fn dialect(config: &ConnectionConfig) -> Result<Dialect, TenancyError> {
    match &config.source {
        Source::Url(url) => {
            let scheme = url
                .split(':')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();
            match scheme.as_str() {
                "postgres" | "postgresql" => Ok(Dialect::Postgres),
                "mysql" | "mariadb" => Ok(Dialect::MySql),
                "sqlite" => Ok(Dialect::Sqlite),
                other => Err(TenancyError::Unsupported(format!(
                    "database URL scheme `{other}`"
                ))),
            }
        }
        #[cfg(feature = "postgres")]
        Source::Postgres(_) => Ok(Dialect::Postgres),
        #[cfg(feature = "mysql")]
        Source::MySql(_) | Source::MariaDb(_) => Ok(Dialect::MySql),
        #[cfg(feature = "sqlite")]
        Source::Sqlite(_) => Ok(Dialect::Sqlite),
        #[allow(unreachable_patterns)]
        _ => Err(TenancyError::Unsupported("this connection source".into())),
    }
}

/// `config` pointed at the database `database` (for SQLite, a sibling file `database.sqlite`).
///
/// # Errors
///
/// Fails for in-memory SQLite and unparsable URLs.
pub fn with_database(
    mut config: ConnectionConfig,
    database: &str,
) -> Result<ConnectionConfig, TenancyError> {
    validate_identifier(database)?;
    config.source = match config.source {
        Source::Url(url) => Source::Url(replace_url_database(&url, database)?),
        #[cfg(feature = "postgres")]
        Source::Postgres(options) => Source::Postgres(options.database(database)),
        #[cfg(feature = "mysql")]
        Source::MySql(options) => Source::MySql(options.database(database)),
        #[cfg(feature = "mysql")]
        Source::MariaDb(options) => Source::MariaDb(options.database(database)),
        #[cfg(feature = "sqlite")]
        Source::Sqlite(mut options) => {
            if options.in_memory {
                return Err(TenancyError::Unsupported(
                    "database-per-tenant on in-memory SQLite".into(),
                ));
            }
            let parent = options
                .filename
                .parent()
                .map(std::path::Path::to_path_buf)
                .unwrap_or_default();
            options.filename = parent.join(format!("{database}.sqlite"));
            options.create_if_missing = true;
            Source::Sqlite(options)
        }
        #[allow(unreachable_patterns)]
        _ => return Err(TenancyError::Unsupported("this connection source".into())),
    };
    Ok(config)
}

/// Replace the database in a connection URL, keeping credentials, host and query options.
///
/// # Errors
///
/// Fails for unparsable URLs and in-memory SQLite.
pub fn replace_url_database(url: &str, database: &str) -> Result<String, TenancyError> {
    validate_identifier(database)?;
    let (base, query) = match url.split_once('?') {
        Some((base, query)) => (base, Some(query)),
        None => (url, None),
    };
    let with_query = |base: String| match query {
        Some(query) => format!("{base}?{query}"),
        None => base,
    };
    let scheme = base
        .split(':')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if scheme == "sqlite" {
        let path = base.trim_start_matches("sqlite:").trim_start_matches("//");
        if path.is_empty() || path.contains(":memory:") {
            return Err(TenancyError::Unsupported(
                "database-per-tenant on in-memory SQLite".into(),
            ));
        }
        let directory = path.rsplit_once('/').map_or("", |(directory, _)| directory);
        let file = if directory.is_empty() {
            format!("{database}.sqlite")
        } else {
            format!("{directory}/{database}.sqlite")
        };
        let mut query = query.map(str::to_owned).unwrap_or_default();
        if !query.contains("mode=") {
            query = if query.is_empty() {
                "mode=rwc".into()
            } else {
                format!("{query}&mode=rwc")
            };
        }
        return Ok(format!("sqlite://{file}?{query}"));
    }
    let mut parsed = url::Url::parse(base)
        .map_err(|_| TenancyError::Config("the template database URL can't be parsed".into()))?;
    parsed.set_path(&format!("/{database}"));
    Ok(with_query(parsed.to_string()))
}

fn pool_config(tenancy: &Tenancy, config: ConnectionConfig) -> ConnectionConfig {
    let mut config = config;
    config.max_connections = tenancy.config().database.tenant_pool_size.max(1);
    // The template's own read hosts serve the template's database; tenant replicas come from
    // `TENANCY_READ_HOSTS` or the tenant's data instead (see `tenancy::replicas`), added on top
    // of this primary-only config by the bootstrappers.
    config.read = None;
    config
}

/// Connection name of a tenant's database-per-tenant connection.
#[must_use]
pub fn database_connection_name(tenant: &Tenant) -> String {
    format!("tenancy_db_{}", tenant.id.as_identifier_fragment())
}

/// Connection name of a tenant's schema-per-tenant connection.
#[must_use]
pub fn schema_connection_name(tenant: &Tenant) -> String {
    format!("tenancy_schema_{}", tenant.id.as_identifier_fragment())
}

/// Connection name of a tenant's row-level-security connection.
#[must_use]
pub fn rls_connection_name(tenant: &Tenant) -> String {
    format!("tenancy_rls_{}", tenant.id.as_identifier_fragment())
}

/// The connection config of `tenant`'s own database.
///
/// # Errors
///
/// Fails when the template is missing or the name is invalid.
pub fn database_connection_config(
    tenancy: &Tenancy,
    tenant: &Tenant,
    template: Option<&str>,
) -> Result<ConnectionConfig, TenancyError> {
    let name = database_name(tenancy, tenant)?;
    let config = with_database(template_config(tenancy, template)?, &name)?;
    Ok(pool_config(tenancy, config))
}

/// The connection config of `tenant`'s schema: the template plus `SET search_path` on every new
/// physical connection. The search path holds only the tenant schema plus `shared` schemas.
///
/// # Errors
///
/// Fails when the template isn't PostgreSQL or the schema name is invalid.
pub fn schema_connection_config(
    tenancy: &Tenancy,
    tenant: &Tenant,
    template: Option<&str>,
    shared: &[String],
) -> Result<ConnectionConfig, TenancyError> {
    let config = template_config(tenancy, template)?;
    if dialect(&config)? != Dialect::Postgres {
        return Err(TenancyError::Unsupported(
            "schema-per-tenant needs PostgreSQL; on MySQL a schema is a database, use DatabasePerTenant".into(),
        ));
    }
    let mut path = vec![quote_identifier(
        laravel::db::Driver::Postgres,
        &schema_name(tenancy, tenant)?,
    )?];
    for schema in shared {
        path.push(quote_identifier(laravel::db::Driver::Postgres, schema)?);
    }
    let config = config.initialize(trusted(format!("SET search_path TO {}", path.join(", "))));
    Ok(pool_config(tenancy, config))
}

/// The connection config for row-level security in session mode: the template plus
/// `set_config('<setting>', '<id>', false)` on every new physical connection.
///
/// # Errors
///
/// Fails when the template isn't PostgreSQL, or the setting or id has unsafe characters.
pub fn rls_connection_config(
    tenancy: &Tenancy,
    tenant: &Tenant,
    template: Option<&str>,
) -> Result<ConnectionConfig, TenancyError> {
    let config = template_config(tenancy, template)?;
    if dialect(&config)? != Dialect::Postgres {
        return Err(TenancyError::Unsupported(
            "row-level security needs PostgreSQL".into(),
        ));
    }
    let setting = quote_literal(validate_setting(&tenancy.config().database.rls_setting)?)?;
    let id = quote_literal(&tenant.id.to_string())?;
    let config = config.initialize(trusted(format!(
        "SELECT set_config({setting}, {id}, false)"
    )));
    Ok(pool_config(tenancy, config))
}

/// Accept only `namespace.name` settings made of lower-case letters, digits and `_`.
///
/// # Errors
///
/// Fails for anything else.
pub fn validate_setting(setting: &str) -> Result<&str, TenancyError> {
    let valid = setting.split_once('.').is_some_and(|(namespace, name)| {
        [namespace, name].iter().all(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        })
    });
    if valid {
        Ok(setting)
    } else {
        Err(TenancyError::Config(format!(
            "`{setting}` is not a valid custom setting name"
        )))
    }
}

/// One database per tenant.
///
/// Registers `tenancy_db_<id>` (a copy of the template connection pointed at the tenant's
/// database) and makes it the default connection inside the scope.
#[derive(Debug, Clone, Default)]
pub struct DatabasePerTenant {
    template: Option<String>,
}

impl DatabasePerTenant {
    /// Use the configured template (or central) connection.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Copy settings from `connection` instead.
    #[must_use]
    pub fn template(mut self, connection: impl Into<String>) -> Self {
        self.template = Some(connection.into());
        self
    }
}

#[async_trait]
impl Bootstrapper for DatabasePerTenant {
    fn name(&self) -> &'static str {
        "database"
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()> {
        let tenancy = scope.tenancy().clone();
        crate::replicas::wait_for_primary(&tenancy).await;
        let config = database_connection_config(&tenancy, tenant, self.template.as_deref())?;
        let database = database_name(&tenancy, tenant)?;
        crate::replicas::lease_into(
            &tenancy,
            tenant,
            scope,
            &database_connection_name(tenant),
            config,
            Some(&database),
        )
    }
}

/// One PostgreSQL schema per tenant, in a shared database.
///
/// Registers `tenancy_schema_<id>`, a copy of the template whose connections run
/// `SET search_path TO "<schema>"` once when opened, so the tenant's unqualified tables resolve in
/// its schema only.
///
/// `public` is deliberately **not** on the path: the framework's migrator looks for its
/// `migrations` table on the whole search path, so a central `public.migrations` would make every
/// tenant look migrated. Add shared schemas (for extensions or lookup tables) with
/// [`shared_schema`](Self::shared_schema) only if they hold no `migrations` table.
#[derive(Debug, Clone, Default)]
pub struct SchemaPerTenant {
    template: Option<String>,
    shared: Vec<String>,
}

impl SchemaPerTenant {
    /// Use the configured template (or central) connection.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Copy settings from `connection` instead.
    #[must_use]
    pub fn template(mut self, connection: impl Into<String>) -> Self {
        self.template = Some(connection.into());
        self
    }

    /// Append a schema to the search path after the tenant's.
    #[must_use]
    pub fn shared_schema(mut self, schema: impl Into<String>) -> Self {
        self.shared.push(schema.into());
        self
    }
}

#[async_trait]
impl Bootstrapper for SchemaPerTenant {
    fn name(&self) -> &'static str {
        "schema"
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()> {
        let tenancy = scope.tenancy().clone();
        crate::replicas::wait_for_primary(&tenancy).await;
        let config =
            schema_connection_config(&tenancy, tenant, self.template.as_deref(), &self.shared)?;
        crate::replicas::lease_into(
            &tenancy,
            tenant,
            scope,
            &schema_connection_name(tenant),
            config,
            None,
        )
    }
}

/// How [`RowLevelSecurity`] tells PostgreSQL the tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RlsMode {
    /// A small pool per tenant whose connections set the setting when they open. Every query in the
    /// scope carries the tenant, transactions or not. Default.
    #[default]
    SessionPool,
    /// No extra pool: queries must run through [`tenancy::db::transaction`](crate::db::transaction),
    /// which runs `set_config(.., true)` (the `SET LOCAL` equivalent) first. Queries outside it see
    /// no tenant, and the generated policies then return no rows (fail closed).
    TransactionLocal,
}

/// The tenant id the scope's row-level-security transactions set.
#[derive(Debug, Clone)]
pub struct RlsTenant {
    /// The setting name (`app.tenant_id`).
    pub setting: String,
    /// The tenant id as text.
    pub tenant_id: String,
}

/// A single shared database isolated by PostgreSQL row-level security.
///
/// Pair it with policies created by [`rls::enable`](crate::rls::enable) in your tenant-table
/// migrations. Policies use `FORCE ROW LEVEL SECURITY`, but superusers and roles with `BYPASSRLS`
/// still bypass them: connect as an ordinary role.
#[derive(Debug, Clone, Default)]
pub struct RowLevelSecurity {
    template: Option<String>,
    mode: RlsMode,
}

impl RowLevelSecurity {
    /// Session-pool mode with the configured template.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Choose the mode.
    #[must_use]
    pub fn mode(mut self, mode: RlsMode) -> Self {
        self.mode = mode;
        self
    }

    /// Copy settings from `connection`.
    #[must_use]
    pub fn template(mut self, connection: impl Into<String>) -> Self {
        self.template = Some(connection.into());
        self
    }
}

#[async_trait]
impl Bootstrapper for RowLevelSecurity {
    fn name(&self) -> &'static str {
        "row_level_security"
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()> {
        let tenancy = scope.tenancy().clone();
        crate::replicas::wait_for_primary(&tenancy).await;
        let setting = validate_setting(&tenancy.config().database.rls_setting)?.to_owned();
        scope.insert(RlsTenant {
            setting,
            tenant_id: tenant.id.to_string(),
        });
        if self.mode == RlsMode::SessionPool {
            let config = rls_connection_config(&tenancy, tenant, self.template.as_deref())?;
            crate::replicas::lease_into(
                &tenancy,
                tenant,
                scope,
                &rls_connection_name(tenant),
                config,
                None,
            )?;
        }
        Ok(())
    }
}

/// The connection config of a hybrid tenant's own database: [`database_connection_config`] plus
/// the row-level-security setting on every new connection. The same tenant migrations run in the
/// shared and the dedicated databases, so dedicated tables carry the same forced policies and
/// column defaults, and need the setting too.
///
/// # Errors
///
/// Fails when the template isn't PostgreSQL, or a name or the setting is invalid.
pub fn dedicated_connection_config(
    tenancy: &Tenancy,
    tenant: &Tenant,
    template: Option<&str>,
) -> Result<ConnectionConfig, TenancyError> {
    let config = database_connection_config(tenancy, tenant, template)?;
    if dialect(&config)? != Dialect::Postgres {
        return Err(TenancyError::Unsupported(
            "hybrid isolation needs PostgreSQL".into(),
        ));
    }
    let setting = quote_literal(validate_setting(&tenancy.config().database.rls_setting)?)?;
    let id = quote_literal(&tenant.id.to_string())?;
    Ok(config.initialize(trusted(format!(
        "SELECT set_config({setting}, {id}, false)"
    ))))
}

/// Hybrid isolation: each tenant is placed on its own (see
/// [`Placement`](crate::config::Placement)).
///
/// - A **shared** tenant gets the [`RowLevelSecurity`] session pool on the shared database
///   (`tenancy_rls_<id>`).
/// - A **dedicated** tenant gets its own database (`tenancy_db_<id>`), whose connections also set
///   the row-level-security setting.
///
/// Both put [`RlsTenant`] in the scope, so [`tenancy::db::transaction`](crate::db::transaction)
/// works the same either way. PostgreSQL only.
#[derive(Debug, Clone, Default)]
pub struct Hybrid {
    template: Option<String>,
}

impl Hybrid {
    /// Use the configured template (or central) connection.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Copy settings from `connection` instead.
    #[must_use]
    pub fn template(mut self, connection: impl Into<String>) -> Self {
        self.template = Some(connection.into());
        self
    }
}

#[async_trait]
impl Bootstrapper for Hybrid {
    fn name(&self) -> &'static str {
        "hybrid"
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()> {
        use crate::config::Placement;
        let tenancy = scope.tenancy().clone();
        crate::replicas::wait_for_primary(&tenancy).await;
        let setting = validate_setting(&tenancy.config().database.rls_setting)?.to_owned();
        scope.insert(RlsTenant {
            setting,
            tenant_id: tenant.id.to_string(),
        });
        let (name, config, database) = match tenancy.placement_of(tenant) {
            Placement::Shared => (
                rls_connection_name(tenant),
                rls_connection_config(&tenancy, tenant, self.template.as_deref())?,
                None,
            ),
            Placement::Dedicated => (
                database_connection_name(tenant),
                dedicated_connection_config(&tenancy, tenant, self.template.as_deref())?,
                Some(database_name(&tenancy, tenant)?),
            ),
        };
        crate::replicas::lease_into(&tenancy, tenant, scope, &name, config, database.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaces_the_database_in_urls() {
        assert_eq!(
            replace_url_database(
                "postgres://u:p@localhost:5432/central?sslmode=disable",
                "tenant_1"
            )
            .unwrap(),
            "postgres://u:p@localhost:5432/tenant_1?sslmode=disable"
        );
        assert_eq!(
            replace_url_database("mysql://root@db/app", "tenant_acme").unwrap(),
            "mysql://root@db/tenant_acme"
        );
        assert_eq!(
            replace_url_database("sqlite://storage/app/database.sqlite?mode=rwc", "tenant_1")
                .unwrap(),
            "sqlite://storage/app/tenant_1.sqlite?mode=rwc"
        );
        assert!(replace_url_database("sqlite::memory:", "t").is_err());
        assert!(replace_url_database("postgres://h/db", "bad-name").is_err());
    }

    #[test]
    fn settings_are_validated() {
        assert!(validate_setting("app.tenant_id").is_ok());
        assert!(validate_setting("tenant_id").is_err());
        assert!(validate_setting("app.tenant'id").is_err());
    }
}
