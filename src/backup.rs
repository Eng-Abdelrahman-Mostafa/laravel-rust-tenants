//! Backing up and restoring one tenant.
//!
//! | Isolation | Backup | Restore |
//! | --- | --- | --- |
//! | Database per tenant, PostgreSQL | `pg_dump --format=custom` | `pg_restore` in one transaction |
//! | Database per tenant, MySQL / MariaDB | `mysqldump --single-transaction` | `mysql` |
//! | Database per tenant, SQLite | `VACUUM INTO` (a consistent copy while in use) | the file put back |
//! | Schema per tenant (PostgreSQL) | `pg_dump --schema` | `pg_restore` |
//! | Hybrid, dedicated tenant | as database per tenant | as database per tenant |
//! | RLS, hybrid shared tenant, none | refused: the tenant's rows share tables with other tenants | |
//!
//! Each backup is a data file plus a `.json` manifest next to it (tenant, isolation, dialect,
//! time, size). Both are created readable by their owner only. Passwords reach `pg_dump` and
//! friends through the environment or a private options file, never the command line, so they
//! don't show up in `ps`.
//!
//! A restore refuses a target that already holds tables, unless `replace` is set, in which case
//! the tenant's database (or schema) is dropped and recreated first: take a backup of it before.
//! A database-per-tenant backup can be restored into another tenant (a copy); a schema backup
//! only into the tenant it came from, since the dump names the schema.
//!
//! The command-line tools must be at least as new as the server (`pg_dump` refuses a newer
//! server); point `bindir` at them when they aren't on `PATH`.

use std::path::{Path, PathBuf};
use std::process::Stdio;

use laravel::config::database::{ConnectionConfig, Source};
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::bootstrap::database::{self, Dialect};
use crate::config::Isolation;
use crate::error::{Result, TenancyError};
use crate::model::Tenant;
use crate::tenancy::Tenancy;

/// What a backup holds, saved next to it as `<file>.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[non_exhaustive]
pub struct Manifest {
    /// The tenant it was taken from.
    pub tenant: String,
    /// `database` or `schema`.
    pub isolation: String,
    /// `postgres`, `mysql` or `sqlite`.
    pub dialect: String,
    /// The schema, for a schema backup.
    pub schema: Option<String>,
    /// The data file, relative to the manifest.
    pub file: String,
    /// Its size in bytes.
    pub bytes: u64,
    /// When it was taken, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    /// The package version that took it.
    pub version: String,
}

/// Where the command-line tools are.
#[derive(Debug, Clone, Default)]
pub struct Tools {
    /// The directory of `pg_dump`/`pg_restore` or `mysqldump`/`mysql` (`None`: `PATH`).
    pub bindir: Option<PathBuf>,
}

impl Tools {
    fn command(&self, name: &str) -> Command {
        let program = self
            .bindir
            .as_ref()
            .map_or_else(|| PathBuf::from(name), |dir| dir.join(name));
        let mut command = Command::new(program);
        command.stdin(Stdio::null()).kill_on_drop(true);
        command
    }
}

/// Back up `tenant` into `dir` (created if missing) and return the manifest.
///
/// # Errors
///
/// Fails for isolation modes that share tables between tenants, when a tool fails, or on I/O
/// errors. A failed backup leaves no partial file behind.
pub async fn backup(
    tenancy: &Tenancy,
    tenant: &Tenant,
    dir: &Path,
    tools: &Tools,
) -> Result<Manifest> {
    let target = Target::of(tenancy, tenant)?;
    create_private_dir(dir)?;
    let stamp = crate::cluster::now_ms();
    let id = tenant.id.to_string();
    let extension = match target.dialect {
        Dialect::Postgres => "dump",
        Dialect::MySql => "sql",
        Dialect::Sqlite => "sqlite",
    };
    let file = format!("{id}-{stamp}.{extension}");
    let path = dir.join(&file);
    let outcome = match (&target.kind, target.dialect) {
        (_, Dialect::Sqlite) => sqlite_backup(&target, &path).await,
        (_, Dialect::Postgres) => pg_dump(&target, &path, tools).await,
        (_, Dialect::MySql) => mysqldump(&target, &path, tools).await,
    };
    if let Err(error) = outcome {
        let _ = std::fs::remove_file(&path);
        return Err(error);
    }
    restrict(&path)?;
    let manifest = Manifest {
        tenant: id,
        isolation: target.kind.label().to_owned(),
        dialect: dialect_label(target.dialect).to_owned(),
        schema: match &target.kind {
            Kind::Schema(schema) => Some(schema.clone()),
            Kind::Database(_) => None,
        },
        file,
        bytes: std::fs::metadata(&path).map_err(io)?.len(),
        created_at_ms: stamp,
        version: env!("CARGO_PKG_VERSION").to_owned(),
    };
    let manifest_path = manifest_path(&path);
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest)
            .map_err(|error| TenancyError::Config(error.to_string()))?,
    )
    .map_err(io)?;
    restrict(&manifest_path)?;
    Ok(manifest)
}

/// Restore the backup `file` (a data file with its `.json` manifest next to it) into `tenant`.
/// With `replace`, the tenant's database or schema is dropped and recreated first; without it,
/// a target that already holds tables is refused.
///
/// # Errors
///
/// Fails when the manifest is missing or doesn't match this tenant's isolation and database, when
/// the target isn't empty and `replace` is off, or when a tool fails.
pub async fn restore(
    tenancy: &Tenancy,
    tenant: &Tenant,
    file: &Path,
    replace: bool,
    tools: &Tools,
) -> Result<()> {
    let manifest: Manifest =
        serde_json::from_slice(&std::fs::read(manifest_path(file)).map_err(|error| {
            TenancyError::Config(format!(
                "the backup's manifest `{}` can't be read: {error}",
                manifest_path(file).display()
            ))
        })?)
        .map_err(|error| {
            TenancyError::Config(format!("the backup's manifest is invalid: {error}"))
        })?;
    let target = Target::of(tenancy, tenant)?;
    if manifest.isolation != target.kind.label()
        || manifest.dialect != dialect_label(target.dialect)
    {
        return Err(TenancyError::Config(format!(
            "the backup is a {} {} backup; this tenant is {} on {}",
            manifest.dialect,
            manifest.isolation,
            target.kind.label(),
            dialect_label(target.dialect)
        ))
        .into());
    }
    if let Kind::Schema(schema) = &target.kind
        && manifest.schema.as_deref() != Some(schema.as_str())
    {
        return Err(TenancyError::Config(format!(
            "the backup holds schema `{}`, and a schema backup restores only into its own tenant",
            manifest.schema.as_deref().unwrap_or_default()
        ))
        .into());
    }

    let admin = tenancy.admin();
    admin.close_pools(tenant);
    match &target.kind {
        Kind::Database(name) => {
            if admin.database_exists(name).await? {
                if has_tables(&target).await? {
                    if !replace {
                        return Err(not_empty(&tenant.id.to_string()));
                    }
                    admin.drop_database(name).await?;
                    admin.create_database(name).await?;
                }
            } else {
                admin.create_database(name).await?;
            }
        }
        Kind::Schema(schema) => {
            if admin.schema_exists(schema).await? {
                if has_tables(&target).await? && !replace {
                    return Err(not_empty(&tenant.id.to_string()));
                }
                admin.drop_schema(schema).await?;
            }
        }
    }
    let outcome = match target.dialect {
        Dialect::Sqlite => sqlite_restore(&target, file),
        Dialect::Postgres => pg_restore(&target, file, tools).await,
        Dialect::MySql => mysql_restore(&target, file, tools).await,
    };
    admin.close_pools(tenant);
    outcome
}

fn not_empty(tenant: &str) -> laravel::Error {
    TenancyError::Config(format!(
        "tenant `{tenant}` already has tables; restore with `replace` to drop them first (back them up before)"
    ))
    .into()
}

/// The `.json` manifest next to a data file.
#[must_use]
pub fn manifest_path(file: &Path) -> PathBuf {
    let mut name = file.as_os_str().to_owned();
    name.push(".json");
    PathBuf::from(name)
}

#[derive(Debug)]
enum Kind {
    Database(String),
    Schema(String),
}

impl Kind {
    fn label(&self) -> &'static str {
        match self {
            Self::Database(_) => "database",
            Self::Schema(_) => "schema",
        }
    }
}

/// Where a tenant's data lives and how to reach it.
struct Target {
    kind: Kind,
    dialect: Dialect,
    /// A connection to the tenant's database (database kind) or the template database (schema).
    config: ConnectionConfig,
    endpoint: Endpoint,
}

impl Target {
    fn of(tenancy: &Tenancy, tenant: &Tenant) -> Result<Self> {
        let isolation = tenancy.config().database.isolation;
        let shared = || -> laravel::Error {
            TenancyError::Unsupported(
                "backing up a tenant whose rows share tables with other tenants (RLS, a shared \
                 hybrid tenant, or no isolation); export its rows with your own queries"
                    .into(),
            )
            .into()
        };
        let (kind, config) = match isolation {
            Isolation::Database => (
                Kind::Database(database::database_name(tenancy, tenant)?),
                database::database_connection_config(tenancy, tenant, None)?,
            ),
            Isolation::Hybrid if !tenancy.is_shared_tenant(tenant) => (
                Kind::Database(database::database_name(tenancy, tenant)?),
                database::database_connection_config(tenancy, tenant, None)?,
            ),
            Isolation::Schema => (
                Kind::Schema(database::schema_name(tenancy, tenant)?),
                database::template_config(tenancy, None)?,
            ),
            _ => return Err(shared()),
        };
        let dialect = database::dialect(&config)?;
        let mut endpoint = Endpoint::of(&config)?;
        // With failover, the template's host may no longer be the primary.
        if let Some(primary) = tenancy.replicas().cluster().redirect_address()
            && let Endpoint::Server { host, port, .. } = &mut endpoint
        {
            let (primary_host, primary_port) = primary
                .rsplit_once(':')
                .map_or((primary.as_str(), *port), |(host, port_text)| {
                    (host, port_text.parse().unwrap_or(*port))
                });
            *host = primary_host
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_owned();
            *port = primary_port;
        }
        Ok(Self {
            kind,
            dialect,
            config,
            endpoint,
        })
    }
}

/// How the command-line tools reach the database.
enum Endpoint {
    Server {
        host: String,
        port: u16,
        user: String,
        password: Option<String>,
        database: String,
        sslmode: Option<String>,
    },
    File(PathBuf),
}

impl Endpoint {
    fn of(config: &ConnectionConfig) -> Result<Self> {
        let unsupported = || -> laravel::Error {
            TenancyError::Unsupported(
                "backing up a database reached through this connection source".into(),
            )
            .into()
        };
        match &config.source {
            Source::Url(url) => {
                let parsed = url::Url::parse(url).map_err(|_| unsupported())?;
                if parsed.scheme() == "sqlite" {
                    let path = url
                        .trim_start_matches("sqlite:")
                        .trim_start_matches("//")
                        .split('?')
                        .next()
                        .unwrap_or_default();
                    return Ok(Self::File(PathBuf::from(path)));
                }
                let default_port = if parsed.scheme().starts_with("postgres") {
                    5432
                } else {
                    3306
                };
                Ok(Self::Server {
                    host: parsed.host_str().ok_or_else(unsupported)?.to_owned(),
                    port: parsed.port().unwrap_or(default_port),
                    user: crate::cluster::percent_decode(parsed.username()),
                    password: parsed.password().map(crate::cluster::percent_decode),
                    database: parsed.path().trim_start_matches('/').to_owned(),
                    sslmode: parsed
                        .query_pairs()
                        .find(|(key, _)| key == "sslmode" || key == "ssl-mode")
                        .map(|(_, value)| value.into_owned()),
                })
            }
            #[cfg(feature = "postgres")]
            Source::Postgres(options) => Ok(Self::Server {
                host: options.host.clone(),
                port: options.port,
                user: options.username.clone(),
                password: options.password.clone(),
                database: options.database.clone().unwrap_or_default(),
                sslmode: None,
            }),
            #[cfg(feature = "mysql")]
            Source::MySql(options) | Source::MariaDb(options) => Ok(Self::Server {
                host: options.host.clone(),
                port: options.port,
                user: options.username.clone(),
                password: options.password.clone(),
                database: options.database.clone().unwrap_or_default(),
                sslmode: None,
            }),
            #[cfg(feature = "sqlite")]
            Source::Sqlite(options) => Ok(Self::File(options.filename.clone())),
            #[allow(unreachable_patterns)]
            _ => Err(unsupported()),
        }
    }
}

/// Whether the target already holds tables (or views, sequences).
async fn has_tables(target: &Target) -> Result<bool> {
    let sql = match (&target.kind, target.dialect) {
        (Kind::Schema(schema), _) => format!(
            "SELECT count(*) AS n FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = {} AND c.relkind IN ('r', 'p', 'v', 'm', 'S')",
            crate::cluster::literal(schema)
        ),
        (Kind::Database(_), Dialect::Postgres) => "SELECT count(*) AS n FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') \
             AND n.nspname NOT LIKE 'pg_toast%' AND c.relkind IN ('r', 'p', 'v', 'm', 'S')"
            .to_owned(),
        (Kind::Database(name), Dialect::MySql) => format!(
            "SELECT count(*) AS n FROM information_schema.tables WHERE table_schema = {}",
            crate::cluster::literal(name)
        ),
        (Kind::Database(_), Dialect::Sqlite) => {
            let Endpoint::File(path) = &target.endpoint else {
                return Ok(false);
            };
            if !path.exists() {
                return Ok(false);
            }
            "SELECT count(*) AS n FROM sqlite_master WHERE type IN ('table', 'view')".to_owned()
        }
    };
    let mut config = target.config.clone();
    config.max_connections = 1;
    config.read = None;
    let connection = laravel::db::manager().connect(config)?;
    let row = connection
        .query(crate::sql::trusted(sql))
        .select_one()
        .await;
    // Closed now: the database may be dropped next.
    connection.close().await;
    let count = row?
        .map(|row| row.try_get::<i64>("n"))
        .transpose()?
        .unwrap_or(0);
    Ok(count > 0)
}

async fn pg_dump(target: &Target, path: &Path, tools: &Tools) -> Result<()> {
    let mut command = tools.command("pg_dump");
    command
        .args(["--format=custom", "--no-owner", "--no-privileges", "--file"])
        .arg(path);
    if let Kind::Schema(schema) = &target.kind {
        command.arg(format!("--schema={schema}"));
    }
    pg_connect(&mut command, &target.endpoint)?;
    run(command, "pg_dump").await
}

async fn pg_restore(target: &Target, file: &Path, tools: &Tools) -> Result<()> {
    let mut command = tools.command("pg_restore");
    command.args([
        "--no-owner",
        "--no-privileges",
        "--exit-on-error",
        "--single-transaction",
    ]);
    pg_connect(&mut command, &target.endpoint)?;
    command.arg(file);
    run(command, "pg_restore").await
}

/// Connection options for `pg_dump`/`pg_restore`; the password goes in the environment.
fn pg_connect(command: &mut Command, endpoint: &Endpoint) -> Result<()> {
    let Endpoint::Server {
        host,
        port,
        user,
        password,
        database,
        sslmode,
    } = endpoint
    else {
        return Err(TenancyError::Unsupported("pg_dump without a server".into()).into());
    };
    command
        .arg(format!("--host={host}"))
        .arg(format!("--port={port}"))
        .arg(format!("--username={user}"))
        .arg(format!("--dbname={database}"))
        .arg("--no-password")
        .env_remove("PGPASSWORD");
    if let Some(password) = password {
        command.env("PGPASSWORD", password);
    }
    if let Some(sslmode) = sslmode {
        command.env("PGSSLMODE", sslmode);
    }
    Ok(())
}

async fn mysqldump(target: &Target, path: &Path, tools: &Tools) -> Result<()> {
    let (options, database) = mysql_options(&target.endpoint)?;
    let mut command = tools.command("mysqldump");
    command
        .arg(format!(
            "--defaults-extra-file={}",
            options.path().display()
        ))
        .args([
            "--single-transaction",
            "--routines",
            "--triggers",
            "--events",
            "--no-tablespaces",
            "--skip-add-locks",
        ])
        .arg(format!("--result-file={}", path.display()));
    if !is_mariadb(&target.config) {
        // One tenant's dump must not carry the server's GTID history: restoring it would try to
        // rewrite @@GLOBAL.GTID_PURGED and fail on any server that has executed transactions.
        // (MariaDB's dump tool has no such option and writes no GTID state.)
        command.arg("--set-gtid-purged=OFF");
    }
    command.arg(database);
    run(command, "mysqldump").await
}

async fn mysql_restore(target: &Target, file: &Path, tools: &Tools) -> Result<()> {
    let (options, database) = mysql_options(&target.endpoint)?;
    let mut command = tools.command("mysql");
    command
        .arg(format!(
            "--defaults-extra-file={}",
            options.path().display()
        ))
        .arg(database)
        .stdin(std::fs::File::open(file).map_err(io)?);
    run(command, "mysql").await
}

/// Whether the connection is to MariaDB rather than MySQL.
fn is_mariadb(config: &ConnectionConfig) -> bool {
    match &config.source {
        Source::Url(url) => url.starts_with("mariadb:"),
        #[cfg(feature = "mysql")]
        Source::MariaDb(_) => true,
        #[allow(unreachable_patterns)]
        _ => false,
    }
}

/// A private options file with the connection and password (so it isn't on the command line),
/// deleted when dropped.
fn mysql_options(endpoint: &Endpoint) -> Result<(PrivateFile, String)> {
    let Endpoint::Server {
        host,
        port,
        user,
        password,
        database,
        ..
    } = endpoint
    else {
        return Err(TenancyError::Unsupported("mysqldump without a server".into()).into());
    };
    let quote = |value: &str| format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""));
    let mut contents = format!(
        "[client]\nhost={}\nport={port}\nuser={}\nprotocol=TCP\n",
        quote(host),
        quote(user)
    );
    if let Some(password) = password {
        contents.push_str(&format!("password={}\n", quote(password)));
    }
    Ok((PrivateFile::new(&contents)?, database.clone()))
}

async fn sqlite_backup(target: &Target, path: &Path) -> Result<()> {
    let destination = path
        .to_str()
        .ok_or_else(|| TenancyError::Config("a non-UTF-8 path".into()))?;
    let mut config = target.config.clone();
    config.max_connections = 1;
    let connection = laravel::db::manager().connect(config)?;
    let outcome = connection
        .query(crate::sql::trusted(format!(
            "VACUUM INTO {}",
            crate::cluster::literal(destination)
        )))
        .statement()
        .await;
    connection.close().await;
    outcome.map(|_| ())
}

fn sqlite_restore(target: &Target, file: &Path) -> Result<()> {
    let Endpoint::File(path) = &target.endpoint else {
        return Err(TenancyError::Unsupported("SQLite without a file".into()).into());
    };
    let staging = path.with_extension("sqlite.restoring");
    std::fs::copy(file, &staging).map_err(io)?;
    for suffix in ["-wal", "-shm"] {
        let mut stale = path.as_os_str().to_owned();
        stale.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(stale));
    }
    std::fs::rename(&staging, path).map_err(io)?;
    Ok(())
}

async fn run(mut command: Command, tool: &str) -> Result<()> {
    let output = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .map_err(|error| TenancyError::Config(format!("{tool} couldn't run: {error}")))?;
    if output.status.success() {
        return Ok(());
    }
    let mut message = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if message.is_empty() {
        message = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    }
    Err(TenancyError::Config(format!("{tool} failed: {message}")).into())
}

fn dialect_label(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Postgres => "postgres",
        Dialect::MySql => "mysql",
        Dialect::Sqlite => "sqlite",
    }
}

fn io(error: std::io::Error) -> laravel::Error {
    TenancyError::Config(error.to_string()).into()
}

fn create_private_dir(dir: &Path) -> Result<()> {
    if !dir.exists() {
        std::fs::create_dir_all(dir).map_err(io)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).map_err(io)?;
        }
    }
    Ok(())
}

fn restrict(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(io)?;
    }
    let _ = path;
    Ok(())
}

/// A file only its owner can read, removed on drop.
struct PrivateFile(PathBuf);

impl PrivateFile {
    fn new(contents: &str) -> Result<Self> {
        use std::io::Write as _;
        let path = std::env::temp_dir().join(format!(
            "lrt-{}-{:016x}.cnf",
            std::process::id(),
            rand::random::<u64>()
        ));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options.open(&path).map_err(io)?;
        file.write_all(contents.as_bytes()).map_err(io)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for PrivateFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifests_sit_next_to_the_data() {
        assert_eq!(
            manifest_path(Path::new("/b/1-5.dump")),
            PathBuf::from("/b/1-5.dump.json")
        );
    }

    #[test]
    fn mysql_options_keep_the_password_off_the_command_line() {
        let endpoint = Endpoint::Server {
            host: "db".into(),
            port: 3307,
            user: "app".into(),
            password: Some("s3\"cret".into()),
            database: "tenant_1".into(),
            sslmode: None,
        };
        let (file, database) = mysql_options(&endpoint).unwrap();
        let contents = std::fs::read_to_string(file.path()).unwrap();
        assert!(contents.contains("password=\"s3\\\"cret\""), "{contents}");
        assert_eq!(database, "tenant_1");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(file.path()).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let path = file.path().to_path_buf();
        drop(file);
        assert!(!path.exists(), "removed on drop");
    }

    #[test]
    fn url_endpoints_decode_credentials() {
        let config = ConnectionConfig::new(
            "postgres://us%40er:p%2Fss@db.internal:6432/tenant_7?sslmode=require",
        );
        let Endpoint::Server {
            host,
            port,
            user,
            password,
            database,
            sslmode,
        } = Endpoint::of(&config).unwrap()
        else {
            panic!("a server");
        };
        assert_eq!((host.as_str(), port), ("db.internal", 6432));
        assert_eq!(user, "us@er");
        assert_eq!(password.as_deref(), Some("p/ss"));
        assert_eq!(database, "tenant_7");
        assert_eq!(sslmode.as_deref(), Some("require"));
    }
}
