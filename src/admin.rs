//! Creating and dropping tenant databases and schemas.
//!
//! `CREATE DATABASE` and `DROP DATABASE` can't run inside a transaction on PostgreSQL, so these
//! run on a dedicated, unregistered admin connection (the template connection pointed at the
//! maintenance database), never inside the caller's transaction. Every name is validated and
//! quoted; nothing user-supplied is interpolated.

use laravel::db::{Connection, Driver};

use crate::bootstrap::database::{self, Dialect};
use crate::error::{Result, TenancyError};
use crate::model::Tenant;
use crate::sql::{quote_identifier, trusted, validate_identifier};
use crate::store::{Statement, val};
use crate::tenancy::Tenancy;

/// Database administration for one [`Tenancy`].
#[derive(Debug, Clone)]
pub struct DatabaseAdmin {
    tenancy: Tenancy,
}

impl DatabaseAdmin {
    /// Administration with the configured template connection.
    #[must_use]
    pub fn new(tenancy: Tenancy) -> Self {
        Self { tenancy }
    }

    fn template(&self) -> Result<laravel::config::database::ConnectionConfig> {
        Ok(database::template_config(&self.tenancy, None)?)
    }

    /// The template's dialect.
    ///
    /// # Errors
    ///
    /// Fails when the template connection is missing.
    pub fn dialect(&self) -> Result<Dialect> {
        Ok(database::dialect(&self.template()?)?)
    }

    /// A fresh connection to the server's maintenance database, for `CREATE`/`DROP DATABASE`.
    ///
    /// # Errors
    ///
    /// Fails when the template connection is missing.
    pub fn admin_connection(&self) -> Result<Connection> {
        let template = self.template()?;
        let maintenance = self.tenancy.config().database.maintenance_database.clone();
        let mut config = match database::dialect(&template)? {
            Dialect::Postgres => database::with_database(template, &maintenance)?,
            Dialect::MySql => {
                // MySQL connects without selecting a database by pointing at `mysql`.
                database::with_database(template, "mysql")?
            }
            Dialect::Sqlite => template,
        };
        config.max_connections = 1;
        config.read = None;
        laravel::db::manager().connect(config)
    }

    /// Whether a database exists.
    ///
    /// # Errors
    ///
    /// Fails on connection errors or invalid names.
    pub async fn database_exists(&self, name: &str) -> Result<bool> {
        validate_identifier(name)?;
        match self.dialect()? {
            Dialect::Sqlite => Ok(self.sqlite_path(name)?.exists()),
            Dialect::Postgres | Dialect::MySql => {
                let connection = self.admin_connection()?;
                let mut statement = Statement::new(connection.driver());
                match connection.driver() {
                    Driver::Postgres => {
                        statement.push("SELECT 1 AS found FROM pg_database WHERE datname = ")
                    }
                    _ => statement.push(
                        "SELECT 1 AS found FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ",
                    ),
                };
                statement.bind(val(name.to_owned()));
                Ok(statement.query(&connection).select_one().await?.is_some())
            }
        }
    }

    /// Create a database. Fails if it exists.
    ///
    /// # Errors
    ///
    /// Fails when the database exists or can't be created.
    pub async fn create_database(&self, name: &str) -> Result<()> {
        validate_identifier(name)?;
        match self.dialect()? {
            Dialect::Sqlite => {
                let path = self.sqlite_path(name)?;
                if path.exists() {
                    return Err(
                        TenancyError::Refused(format!("database `{name}` already exists")).into(),
                    );
                }
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(laravel::Error::from)?;
                }
                std::fs::File::create(&path).map_err(laravel::Error::from)?;
                Ok(())
            }
            Dialect::Postgres | Dialect::MySql => {
                let connection = self.admin_connection()?;
                let quoted = quote_identifier(connection.driver(), name)?;
                connection
                    .query(trusted(format!("CREATE DATABASE {quoted}")))
                    .unprepared()
                    .await?;
                Ok(())
            }
        }
    }

    /// Drop a database if it exists, closing the package's pools to it first. On PostgreSQL 13+
    /// other sessions are terminated (`WITH (FORCE)`).
    ///
    /// # Errors
    ///
    /// Fails when the database can't be dropped.
    pub async fn drop_database(&self, name: &str) -> Result<()> {
        validate_identifier(name)?;
        match self.dialect()? {
            Dialect::Sqlite => {
                // The database is the file plus its WAL, shared-memory and rollback-journal
                // companions; the WAL can still hold committed rows, so they all go.
                let path = self.sqlite_path(name)?;
                for suffix in ["", "-wal", "-shm", "-journal"] {
                    let mut file = path.clone().into_os_string();
                    file.push(suffix);
                    // A pool closing meanwhile can checkpoint and delete the companions itself.
                    match std::fs::remove_file(std::path::PathBuf::from(file)) {
                        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                            return Err(laravel::Error::from(error));
                        }
                        _ => {}
                    }
                }
                Ok(())
            }
            Dialect::Postgres | Dialect::MySql => {
                let connection = self.admin_connection()?;
                let driver = connection.driver();
                let quoted = quote_identifier(driver, name)?;
                let sql = match driver {
                    Driver::Postgres => format!("DROP DATABASE IF EXISTS {quoted} WITH (FORCE)"),
                    _ => format!("DROP DATABASE IF EXISTS {quoted}"),
                };
                connection.query(trusted(sql)).unprepared().await?;
                Ok(())
            }
        }
    }

    /// Rename a PostgreSQL database (`ALTER DATABASE .. RENAME TO ..`). Nothing may be connected
    /// to it.
    ///
    /// # Errors
    ///
    /// Fails for other dialects, invalid names, or when the rename fails.
    pub async fn rename_database(&self, from: &str, to: &str) -> Result<()> {
        if self.dialect()? != Dialect::Postgres {
            return Err(
                TenancyError::Unsupported("renaming a database outside PostgreSQL".into()).into(),
            );
        }
        let connection = self.admin_connection()?;
        let sql = format!(
            "ALTER DATABASE {} RENAME TO {}",
            quote_identifier(Driver::Postgres, from)?,
            quote_identifier(Driver::Postgres, to)?
        );
        connection.query(trusted(sql)).unprepared().await?;
        Ok(())
    }

    /// Databases whose names start with `prefix`.
    ///
    /// # Errors
    ///
    /// Fails on connection errors.
    pub async fn databases_with_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        match self.dialect()? {
            Dialect::Sqlite => {
                let directory = self.sqlite_path("probe")?;
                let directory = directory
                    .parent()
                    .map(std::path::Path::to_path_buf)
                    .unwrap_or_default();
                let mut names = Vec::new();
                if let Ok(entries) = std::fs::read_dir(directory) {
                    for entry in entries.flatten() {
                        let file = entry.file_name().to_string_lossy().into_owned();
                        if let Some(name) = file.strip_suffix(".sqlite")
                            && name.starts_with(prefix)
                        {
                            names.push(name.to_owned());
                        }
                    }
                }
                Ok(names)
            }
            Dialect::Postgres | Dialect::MySql => {
                let connection = self.admin_connection()?;
                let sql = match connection.driver() {
                    Driver::Postgres => "SELECT datname AS name FROM pg_database",
                    _ => "SELECT SCHEMA_NAME AS name FROM information_schema.SCHEMATA",
                };
                let rows = connection.query(sql).select().await?;
                let mut names = Vec::new();
                for row in rows {
                    let name: String = row.try_get("name")?;
                    if name.starts_with(prefix) {
                        names.push(name);
                    }
                }
                Ok(names)
            }
        }
    }

    fn sqlite_path(&self, name: &str) -> Result<std::path::PathBuf> {
        validate_identifier(name)?;
        let config = database::with_database(self.template()?, name)?;
        match config.source {
            laravel::config::database::Source::Url(url) => {
                let path = url.trim_start_matches("sqlite:").trim_start_matches("//");
                let path = path.split('?').next().unwrap_or(path);
                Ok(std::path::PathBuf::from(path))
            }
            #[cfg(feature = "sqlite")]
            laravel::config::database::Source::Sqlite(options) => Ok(options.filename),
            #[allow(unreachable_patterns)]
            _ => Err(TenancyError::Unsupported("this SQLite source".into()).into()),
        }
    }

    /// Create a schema on the template connection's database (PostgreSQL).
    ///
    /// # Errors
    ///
    /// Fails when the schema exists or the driver isn't PostgreSQL.
    pub async fn create_schema(&self, name: &str) -> Result<()> {
        let connection = self.schema_connection()?;
        let quoted = quote_identifier(Driver::Postgres, name)?;
        connection
            .query(trusted(format!("CREATE SCHEMA {quoted}")))
            .unprepared()
            .await?;
        Ok(())
    }

    /// Drop a schema and everything in it, if it exists.
    ///
    /// # Errors
    ///
    /// Fails when the driver isn't PostgreSQL.
    pub async fn drop_schema(&self, name: &str) -> Result<()> {
        let connection = self.schema_connection()?;
        let quoted = quote_identifier(Driver::Postgres, name)?;
        connection
            .query(trusted(format!("DROP SCHEMA IF EXISTS {quoted} CASCADE")))
            .unprepared()
            .await?;
        Ok(())
    }

    /// Whether a schema exists.
    ///
    /// # Errors
    ///
    /// Fails when the driver isn't PostgreSQL.
    pub async fn schema_exists(&self, name: &str) -> Result<bool> {
        let connection = self.schema_connection()?;
        let mut statement = Statement::new(Driver::Postgres);
        statement
            .push("SELECT 1 AS found FROM information_schema.schemata WHERE schema_name = ")
            .bind(val(name.to_owned()));
        Ok(statement.query(&connection).select_one().await?.is_some())
    }

    fn schema_connection(&self) -> Result<Connection> {
        let template = self.template()?;
        if database::dialect(&template)? != Dialect::Postgres {
            return Err(TenancyError::Unsupported("schemas need PostgreSQL".into()).into());
        }
        let mut config = template;
        config.max_connections = 1;
        config.read = None;
        laravel::db::manager().connect(config)
    }

    /// Create whatever the configured isolation needs for `tenant` (its database or schema).
    /// Returns what was created, for compensation.
    ///
    /// # Errors
    ///
    /// Fails when it already exists or can't be created.
    pub async fn create_for(&self, tenant: &Tenant) -> Result<Option<Created>> {
        use crate::config::Isolation;
        match self.tenancy.config().database.isolation {
            Isolation::Database => {
                let name = database::database_name(&self.tenancy, tenant)?;
                self.create_database(&name).await?;
                Ok(Some(Created::Database(name)))
            }
            Isolation::Schema => {
                let name = database::schema_name(&self.tenancy, tenant)?;
                self.create_schema(&name).await?;
                Ok(Some(Created::Schema(name)))
            }
            Isolation::Hybrid if !self.tenancy.is_shared_tenant(tenant) => {
                let name = database::database_name(&self.tenancy, tenant)?;
                self.create_database(&name).await?;
                Ok(Some(Created::Database(name)))
            }
            Isolation::RowLevelSecurity | Isolation::None | Isolation::Hybrid => Ok(None),
        }
    }

    /// Drop what [`create_for`](Self::create_for) created, closing the tenant's pools first.
    ///
    /// # Errors
    ///
    /// Fails when the drop fails.
    pub async fn drop_created(&self, tenant: &Tenant, created: &Created) -> Result<()> {
        self.close_pools(tenant);
        match created {
            Created::Database(name) => self.drop_database(name).await,
            Created::Schema(name) => self.drop_schema(name).await,
        }
    }

    /// Close the package's registered pools of `tenant` (all isolation kinds).
    pub fn close_pools(&self, tenant: &Tenant) {
        let registry = self.tenancy.registry();
        for name in [
            database::database_connection_name(tenant),
            database::schema_connection_name(tenant),
            database::rls_connection_name(tenant),
        ] {
            registry.forget_family(&name);
        }
    }
}

/// A database object created for a tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Created {
    /// A database, by name.
    Database(String),
    /// A schema, by name.
    Schema(String),
}
