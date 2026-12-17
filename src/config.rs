//! The `TenancyConfig` section.
//!
//! The service provider registers it from the environment in its `config` hook, so an application
//! can change any field afterwards:
//!
//! ```ignore
//! Application::configure().with_config(|config, _| {
//!     let tenancy = config.section_mut::<tenancy::TenancyConfig>();
//!     tenancy.central_domains = vec!["example.com".into()];
//!     tenancy.custom_columns = vec!["plan".into()];
//! })
//! ```

use std::time::Duration;

use laravel::config::Env;

use crate::id::IdKind;

/// What [`ConnectionRegistry`](crate::registry::ConnectionRegistry) does when every pool slot is
/// taken by a tenant that is in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum OnRegistryFull {
    /// Open the pool anyway and log a warning; the registry shrinks back as leases end. Default.
    #[default]
    Overflow,
    /// Fail the bootstrap with [`TenancyError::RegistryFull`](crate::TenancyError::RegistryFull).
    Error,
}

/// How tenant data is isolated in the database. Provisioning, purging and the migration commands
/// follow it, and [`TenancyBuilder::default_bootstrappers`](crate::TenancyBuilder::default_bootstrappers)
/// picks the matching bootstrapper.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Isolation {
    /// One database per tenant (`TENANCY_ISOLATION=database`). Default.
    #[default]
    Database,
    /// One PostgreSQL schema per tenant in a shared database (`schema`).
    Schema,
    /// One shared database, rows isolated by PostgreSQL row-level security (`rls`). Tenant
    /// migrations run once, on the shared database.
    RowLevelSecurity,
    /// The package doesn't isolate the database (`none`); the application scopes its queries.
    None,
    /// Each tenant is placed on its own: small tenants share one database isolated by row-level
    /// security, large ones get a database of their own (`hybrid`). PostgreSQL only. See
    /// [`Placement`] and [`tenancy::hybrid`](crate::hybrid).
    Hybrid,
}

impl Isolation {
    /// The `TENANCY_ISOLATION` spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Database => "database",
            Self::Schema => "schema",
            Self::RowLevelSecurity => "rls",
            Self::None => "none",
            Self::Hybrid => "hybrid",
        }
    }
}

/// Where a tenant's rows live under [`Isolation::Hybrid`], stored in its
/// `data.tenancy_placement`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Placement {
    /// In the shared database, isolated by row-level security (`shared`). Default.
    #[default]
    Shared,
    /// In a database of its own (`dedicated`).
    Dedicated,
}

impl Placement {
    /// The stored spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Dedicated => "dedicated",
        }
    }

    /// Parse the stored spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "shared" => Some(Self::Shared),
            "dedicated" => Some(Self::Dedicated),
            _ => None,
        }
    }
}

/// Database isolation settings.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DatabaseSettings {
    /// The isolation strategy.
    pub isolation: Isolation,
    /// The connection whose settings tenant connections copy (host, credentials, options). `None`
    /// uses the central connection.
    pub template_connection: Option<String>,
    /// Prefix of generated tenant database names (`TENANCY_DB_PREFIX`, default `tenant_`).
    pub database_prefix: String,
    /// Suffix of generated tenant database names (`TENANCY_DB_SUFFIX`). Test harnesses set a
    /// per-run suffix so parallel runs never share databases.
    pub database_suffix: String,
    /// Prefix of generated schema names for schema-per-tenant (default `tenant_`).
    pub schema_prefix: String,
    /// The database CREATE/DROP DATABASE connects to on PostgreSQL (default `postgres`).
    pub maintenance_database: String,
    /// The most tenant pools kept open at once (`TENANCY_MAX_OPEN_POOLS`, default 50).
    pub max_open_pools: usize,
    /// `max_connections` of each tenant pool (`TENANCY_TENANT_POOL_SIZE`, default 5).
    pub tenant_pool_size: u32,
    /// What to do when the registry is full of pools in use.
    pub on_registry_full: OnRegistryFull,
    /// The PostgreSQL setting row-level security policies read (default `app.tenant_id`).
    pub rls_setting: String,
    /// Under [`Isolation::Hybrid`], where tenants with no `data.tenancy_placement` live
    /// (`TENANCY_HYBRID_DEFAULT`: `shared` or `dedicated`; default `shared`).
    pub default_placement: Placement,
}

impl Default for DatabaseSettings {
    fn default() -> Self {
        Self {
            isolation: Isolation::Database,
            template_connection: None,
            database_prefix: "tenant_".into(),
            database_suffix: String::new(),
            schema_prefix: "tenant_".into(),
            maintenance_database: "postgres".into(),
            max_open_pools: 50,
            tenant_pool_size: 5,
            on_registry_full: OnRegistryFull::Overflow,
            rls_setting: "app.tenant_id".into(),
            default_placement: Placement::Shared,
        }
    }
}

/// Cache isolation settings.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CacheSettings {
    /// The store the `tenancy` cache driver wraps (`TENANCY_CACHE_INNER_STORE`). `None` uses the
    /// `database` store.
    pub inner_store: Option<String>,
    /// The store [`tenancy::cache::central`](crate::cache::central) returns
    /// (`TENANCY_CENTRAL_CACHE_STORE`). `None` uses the inner store, under a `central:` namespace.
    pub central_store: Option<String>,
    /// The key namespace prefix (default `tenancy`).
    pub prefix: String,
}

impl Default for CacheSettings {
    fn default() -> Self {
        Self {
            inner_store: None,
            central_store: None,
            prefix: "tenancy".into(),
        }
    }
}

/// Storage isolation settings.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StorageSettings {
    /// Root of per-tenant local disks, relative to the application base path (default
    /// `storage/tenants`). Each tenant gets `<root>/<id>`.
    pub local_root: String,
    /// The bucket the central application uses, if any. Purge refuses to delete it.
    pub central_bucket: Option<String>,
    /// A configured S3 disk (`TENANCY_S3_DISK`) used as the template for tenant disks. Tenants
    /// share its bucket under `tenants/<id>/`, unless their data names a bucket of their own
    /// (`data.tenancy_storage.bucket`). `None` gives every tenant a local directory instead.
    pub s3_disk: Option<String>,
    /// The prefix tenants get inside a shared bucket (default `tenants`).
    pub shared_prefix: String,
}

impl Default for StorageSettings {
    fn default() -> Self {
        Self {
            local_root: "storage/tenants".into(),
            central_bucket: None,
            s3_disk: None,
            shared_prefix: "tenants".into(),
        }
    }
}

/// Read replicas of tenant connections. See [`tenancy::replicas`](crate::replicas).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplicaSettings {
    /// Replicas every tenant connection reads from (`TENANCY_READ_HOSTS`, comma-separated, as
    /// `DB_READ_HOSTS`: `host`, `host:port`, or a URL). A tenant's `data.tenancy_read_hosts`
    /// replaces them for that tenant. Empty: no replicas, reads go to the primary.
    pub read_hosts: Vec<String>,
    /// A replica further behind than this is taken out of rotation (`TENANCY_REPLICA_MAX_LAG`,
    /// seconds). PostgreSQL only. `None`: lag isn't checked.
    pub max_lag: Option<Duration>,
    /// With no healthy replica, read from the primary (`TENANCY_REPLICA_FALLBACK`, default
    /// true). When false, reads keep going to the configured replicas and fail while they're down.
    pub fallback_to_primary: bool,
    /// How often replicas are checked (`TENANCY_REPLICA_CHECK_INTERVAL`, seconds, default 5).
    /// Zero turns the automatic checks off; call
    /// [`ReplicaMonitor::check`](crate::replicas::ReplicaMonitor::check) yourself.
    pub check_interval: Duration,
    /// How long a check waits for a replica (`TENANCY_REPLICA_CHECK_TIMEOUT`, seconds, default 2).
    pub check_timeout: Duration,
    /// Passing checks in a row before a replica that was down is used again
    /// (`TENANCY_REPLICA_RISE`, default 2).
    pub rise: u32,
    /// Failing checks in a row before a replica that was up is taken out
    /// (`TENANCY_REPLICA_FALL`, default 1).
    pub fall: u32,
    /// Share replica health and coordinate checks through the central cache store when it is
    /// shared between processes, such as Redis (`TENANCY_REPLICA_SHARED_STATE`, default true).
    pub shared_state: bool,
    /// Primary failover. See [`tenancy::cluster`](crate::cluster).
    pub failover: FailoverSettings,
}

/// What the package does when the primary changes or fails. PostgreSQL only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FailoverMode {
    /// Writes always go to the template connection's host (the default).
    Off,
    /// Find the primary among the configured servers on every check and send writes there, so a
    /// failover done by something else (Patroni, a managed service, a person) is followed.
    Follow,
    /// [`Follow`](Self::Follow), and promote the most up-to-date replica when the primary has
    /// failed `TENANCY_FAILOVER_AFTER` checks in a row and no replica still streams from it.
    /// Needs a shared central cache store (Redis or the database), so only one process promotes.
    Auto,
}

/// When the preferred primary is back as a caught-up replica after a failover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FailbackMode {
    /// Keep the promoted server as the primary; switch back with `tenants:db-switchover`.
    Manual,
    /// Switch back automatically once the preferred primary has streamed and caught up for
    /// `TENANCY_REPLICA_RISE` checks in a row. Writes pause for the switch.
    Auto,
}

/// Synchronous replication, managed on the primary (`synchronous_standby_names`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SyncMode {
    /// Leave `synchronous_standby_names` alone (the default).
    Off,
    /// Every commit waits until at least one replica has it (`ANY 1 (*)`), so a promotion loses
    /// nothing; with no replica streaming, commits stop waiting until one is back, so writes never
    /// hang on a lost replica.
    On,
    /// Like `on`, but never stop waiting: with no replica, commits block (no data can be lost,
    /// writes can stall).
    Strict,
}

/// Primary failover settings. PostgreSQL only.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FailoverSettings {
    /// `TENANCY_FAILOVER`: `off` (default), `follow` or `auto`.
    pub mode: FailoverMode,
    /// The preferred primary, as `host` or `host:port` (`TENANCY_PRIMARY_HOST`). `None`: the
    /// template connection's host. The cluster is this server plus `TENANCY_READ_HOSTS`.
    pub primary_host: Option<String>,
    /// Failed checks of the primary in a row before a replica is promoted
    /// (`TENANCY_FAILOVER_AFTER`, default 3).
    pub after: u32,
    /// The most WAL, in bytes, a replica may be missing compared with the last position seen on
    /// the primary and still be promoted (`TENANCY_FAILOVER_MAX_DATA_LOSS`). `None`: any.
    pub max_data_loss: Option<u64>,
    /// `TENANCY_FAILBACK`: `manual` (default) or `auto`.
    pub failback: FailbackMode,
    /// Make a primary that lost the election read-only and end its client sessions
    /// (`TENANCY_FAILOVER_FENCE`, default true).
    pub fence: bool,
    /// After a promotion, point the other replicas at the new primary
    /// (`TENANCY_FAILOVER_REPOINT_REPLICAS`, default true).
    pub repoint_replicas: bool,
    /// The role the cluster is checked, promoted and fenced with (`TENANCY_CLUSTER_USERNAME`).
    /// `None`: the template connection's. Needs `pg_promote`, `ALTER SYSTEM` and
    /// `pg_read_all_stats` rights; a superuser has them all.
    pub username: Option<String>,
    /// Its password (`TENANCY_CLUSTER_PASSWORD`).
    pub password: Option<String>,
    /// More connections to point at the new primary, besides the central and template ones
    /// (`TENANCY_FAILOVER_CONNECTIONS`, comma-separated names). Only connections whose host is
    /// one of the cluster's servers are changed.
    pub connections: Vec<String>,
    /// How long a promotion or switchover waits for replay to catch up and for the promotion
    /// itself (`TENANCY_FAILOVER_TIMEOUT`, seconds, default 30).
    pub timeout: Duration,
    /// `TENANCY_FAILOVER_SYNC`: `off`, `on` or `strict`. From the environment it defaults to `on`
    /// under `TENANCY_FAILOVER=auto` (the package's own promotions then lose nothing) and `off`
    /// otherwise (with `follow`, whatever promotes also owns `synchronous_standby_names`).
    pub sync: SyncMode,
    /// How often to check while the primary is failing (`TENANCY_FAILOVER_RECHECK_INTERVAL`,
    /// seconds, default 1), so a failover takes about `after` × this.
    pub recheck_interval: Duration,
    /// How long a tenant scope that starts while the primary is down waits for a primary
    /// (`TENANCY_FAILOVER_WAIT`, seconds, default 10) before it runs anyway (and its writes fail).
    pub wait: Duration,
}

impl Default for FailoverSettings {
    fn default() -> Self {
        Self {
            mode: FailoverMode::Off,
            primary_host: None,
            after: 3,
            max_data_loss: None,
            failback: FailbackMode::Manual,
            fence: true,
            repoint_replicas: true,
            username: None,
            password: None,
            connections: Vec::new(),
            timeout: Duration::from_secs(30),
            sync: SyncMode::Off,
            recheck_interval: Duration::from_secs(1),
            wait: Duration::from_secs(10),
        }
    }
}

impl Default for ReplicaSettings {
    fn default() -> Self {
        Self {
            read_hosts: Vec::new(),
            max_lag: None,
            fallback_to_primary: true,
            check_interval: Duration::from_secs(5),
            check_timeout: Duration::from_secs(2),
            rise: 2,
            fall: 1,
            shared_state: true,
            failover: FailoverSettings::default(),
        }
    }
}

/// The package's configuration section.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenancyConfig {
    /// How tenant ids are stored (`TENANCY_ID_KIND`: `bigint`, `string`, `uuid`).
    pub id_kind: IdKind,
    /// The tenants table (default `tenants`).
    pub tenants_table: String,
    /// The domains table (default `domains`).
    pub domains_table: String,
    /// The external-id lookup table used by [`LookupResolver`](crate::resolver::LookupResolver).
    pub lookups_table: String,
    /// The one-time impersonation token table.
    pub tokens_table: String,
    /// Extra columns on the tenants table that the application manages (e.g. `plan`, `name`).
    pub custom_columns: Vec<String>,
    /// The connection the central tables live on (`TENANCY_CENTRAL_CONNECTION`). `None` uses
    /// the application's default connection as configured at boot.
    pub central_connection: Option<String>,
    /// Hosts that belong to the central application (`TENANCY_CENTRAL_DOMAINS`, comma-separated).
    pub central_domains: Vec<String>,
    /// Database isolation.
    pub database: DatabaseSettings,
    /// Cache isolation.
    pub cache: CacheSettings,
    /// Storage isolation.
    pub storage: StorageSettings,
    /// Read replicas of tenant connections.
    pub replicas: ReplicaSettings,
    /// How long resolved hosts and keys stay in the in-process resolver cache (default 60s).
    pub resolver_cache_ttl: Duration,
    /// Default concurrency of tenant commands (`TENANCY_CONCURRENCY`, default 4).
    pub concurrency: usize,
    /// Key for signed state and impersonation tokens (`TENANCY_SIGNING_KEY`, falling back to
    /// `APP_KEY`).
    pub signing_key: Option<String>,
}

impl Default for TenancyConfig {
    fn default() -> Self {
        Self {
            id_kind: IdKind::BigInt,
            tenants_table: "tenants".into(),
            domains_table: "domains".into(),
            lookups_table: "tenant_lookups".into(),
            tokens_table: "tenant_impersonation_tokens".into(),
            custom_columns: Vec::new(),
            central_connection: None,
            central_domains: Vec::new(),
            database: DatabaseSettings::default(),
            cache: CacheSettings::default(),
            storage: StorageSettings::default(),
            replicas: ReplicaSettings::default(),
            resolver_cache_ttl: Duration::from_secs(60),
            concurrency: 4,
            signing_key: None,
        }
    }
}

impl TenancyConfig {
    /// Read the configuration from the environment, starting from the defaults.
    #[must_use]
    pub fn from_env(env: &Env) -> Self {
        let mut config = Self::default();
        if let Some(kind) = env.get::<String>("TENANCY_ID_KIND") {
            config.id_kind = match kind.to_ascii_lowercase().as_str() {
                "string" => IdKind::String,
                "uuid" => IdKind::Uuid,
                _ => IdKind::BigInt,
            };
        }
        if let Some(domains) = env.get::<String>("TENANCY_CENTRAL_DOMAINS") {
            config.central_domains = split_list(&domains);
        }
        config.central_connection = env.get("TENANCY_CENTRAL_CONNECTION");
        if let Some(columns) = env.get::<String>("TENANCY_CUSTOM_COLUMNS") {
            config.custom_columns = split_list(&columns);
        }
        if let Some(isolation) = env.get::<String>("TENANCY_ISOLATION") {
            config.database.isolation = match isolation.to_ascii_lowercase().as_str() {
                "schema" => Isolation::Schema,
                "rls" | "row_level_security" => Isolation::RowLevelSecurity,
                "none" => Isolation::None,
                "hybrid" => Isolation::Hybrid,
                _ => Isolation::Database,
            };
        }
        if let Some(placement) = env
            .get::<String>("TENANCY_HYBRID_DEFAULT")
            .as_deref()
            .and_then(Placement::parse)
        {
            config.database.default_placement = placement;
        }
        config.database.template_connection = env.get("TENANCY_TEMPLATE_CONNECTION");
        if let Some(prefix) = env.get("TENANCY_DB_PREFIX") {
            config.database.database_prefix = prefix;
        }
        if let Some(suffix) = env.get("TENANCY_DB_SUFFIX") {
            config.database.database_suffix = suffix;
        }
        if let Some(prefix) = env.get("TENANCY_SCHEMA_PREFIX") {
            config.database.schema_prefix = prefix;
        }
        if let Some(max) = env.get("TENANCY_MAX_OPEN_POOLS") {
            config.database.max_open_pools = max;
        }
        if let Some(size) = env.get("TENANCY_TENANT_POOL_SIZE") {
            config.database.tenant_pool_size = size;
        }
        config.cache.inner_store = env.get("TENANCY_CACHE_INNER_STORE");
        config.cache.central_store = env.get("TENANCY_CENTRAL_CACHE_STORE");
        if let Some(root) = env.get("TENANCY_STORAGE_ROOT") {
            config.storage.local_root = root;
        }
        config.storage.central_bucket = env.get("TENANCY_CENTRAL_BUCKET");
        config.storage.s3_disk = env.get("TENANCY_S3_DISK");
        if let Some(hosts) = env.get::<String>("TENANCY_READ_HOSTS") {
            config.replicas.read_hosts = split_list(&hosts);
        }
        config.replicas.max_lag = seconds(env, "TENANCY_REPLICA_MAX_LAG");
        if let Some(fallback) = flag(env, "TENANCY_REPLICA_FALLBACK") {
            config.replicas.fallback_to_primary = fallback;
        }
        if let Some(interval) = seconds(env, "TENANCY_REPLICA_CHECK_INTERVAL") {
            config.replicas.check_interval = interval;
        }
        if let Some(timeout) = seconds(env, "TENANCY_REPLICA_CHECK_TIMEOUT") {
            config.replicas.check_timeout = timeout;
        }
        if let Some(rise) = env.get::<u32>("TENANCY_REPLICA_RISE") {
            config.replicas.rise = rise.max(1);
        }
        if let Some(fall) = env.get::<u32>("TENANCY_REPLICA_FALL") {
            config.replicas.fall = fall.max(1);
        }
        if let Some(shared) = flag(env, "TENANCY_REPLICA_SHARED_STATE") {
            config.replicas.shared_state = shared;
        }
        if let Some(concurrency) = env.get("TENANCY_CONCURRENCY") {
            config.concurrency = concurrency;
        }
        failover_from_env(&mut config.replicas.failover, env);
        config.signing_key = env
            .get("TENANCY_SIGNING_KEY")
            .or_else(|| env.get("APP_KEY"));
        config
    }

    /// Whether `host` is one of the central domains (exact, case-insensitive, port ignored).
    #[must_use]
    pub fn is_central_host(&self, host: &str) -> bool {
        let host = crate::model::normalize_host(host);
        self.central_domains
            .iter()
            .any(|central| crate::model::normalize_host(central) == host)
    }
}

fn failover_from_env(failover: &mut FailoverSettings, env: &Env) {
    if let Some(mode) = env.get::<String>("TENANCY_FAILOVER") {
        failover.mode = match mode.trim().to_ascii_lowercase().as_str() {
            "follow" => FailoverMode::Follow,
            "auto" | "on" | "true" | "1" => FailoverMode::Auto,
            _ => FailoverMode::Off,
        };
    }
    failover.primary_host = env
        .get::<String>("TENANCY_PRIMARY_HOST")
        .map(|host| host.trim().to_owned())
        .filter(|host| !host.is_empty());
    if let Some(after) = env.get::<u32>("TENANCY_FAILOVER_AFTER") {
        failover.after = after.max(1);
    }
    failover.max_data_loss = env.get::<u64>("TENANCY_FAILOVER_MAX_DATA_LOSS");
    if let Some(failback) = env.get::<String>("TENANCY_FAILBACK") {
        failover.failback = match failback.trim().to_ascii_lowercase().as_str() {
            "auto" | "on" | "true" | "1" => FailbackMode::Auto,
            _ => FailbackMode::Manual,
        };
    }
    if let Some(fence) = flag(env, "TENANCY_FAILOVER_FENCE") {
        failover.fence = fence;
    }
    if let Some(repoint) = flag(env, "TENANCY_FAILOVER_REPOINT_REPLICAS") {
        failover.repoint_replicas = repoint;
    }
    failover.username = env
        .get::<String>("TENANCY_CLUSTER_USERNAME")
        .filter(|name| !name.is_empty());
    failover.password = env.get::<String>("TENANCY_CLUSTER_PASSWORD");
    if let Some(connections) = env.get::<String>("TENANCY_FAILOVER_CONNECTIONS") {
        failover.connections = split_list(&connections);
    }
    if let Some(timeout) = seconds(env, "TENANCY_FAILOVER_TIMEOUT") {
        failover.timeout = timeout.max(Duration::from_secs(1));
    }
    failover.sync = match env.get::<String>("TENANCY_FAILOVER_SYNC") {
        Some(sync) => match sync.trim().to_ascii_lowercase().as_str() {
            "on" | "true" | "1" | "yes" => SyncMode::On,
            "strict" => SyncMode::Strict,
            _ => SyncMode::Off,
        },
        None if failover.mode == FailoverMode::Auto => SyncMode::On,
        None => failover.sync,
    };
    if let Some(recheck) = seconds(env, "TENANCY_FAILOVER_RECHECK_INTERVAL") {
        failover.recheck_interval = recheck.max(Duration::from_millis(100));
    }
    if let Some(wait) = seconds(env, "TENANCY_FAILOVER_WAIT") {
        failover.wait = wait;
    }
}

/// A duration in (possibly fractional) seconds.
fn seconds(env: &Env, name: &str) -> Option<Duration> {
    env.get::<String>(name)
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value >= 0.0)
        .map(Duration::from_secs_f64)
}

fn flag(env: &Env, name: &str) -> Option<bool> {
    env.get::<String>(name).map(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn split_list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_owned)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failover(vars: &[(&str, &str)]) -> FailoverSettings {
        TenancyConfig::from_env(&Env::from_iter(vars.iter().copied()))
            .replicas
            .failover
    }

    #[test]
    fn synchronous_commits_default_on_only_when_the_package_promotes() {
        assert_eq!(failover(&[]).sync, SyncMode::Off);
        assert_eq!(
            failover(&[("TENANCY_FAILOVER", "follow")]).sync,
            SyncMode::Off
        );
        assert_eq!(failover(&[("TENANCY_FAILOVER", "auto")]).sync, SyncMode::On);
        assert_eq!(
            failover(&[
                ("TENANCY_FAILOVER", "auto"),
                ("TENANCY_FAILOVER_SYNC", "off")
            ])
            .sync,
            SyncMode::Off
        );
        assert_eq!(
            failover(&[
                ("TENANCY_FAILOVER", "follow"),
                ("TENANCY_FAILOVER_SYNC", "strict")
            ])
            .sync,
            SyncMode::Strict
        );
    }

    #[test]
    fn failover_timings_parse_fractions() {
        let settings = failover(&[
            ("TENANCY_FAILOVER_RECHECK_INTERVAL", "0.5"),
            ("TENANCY_FAILOVER_WAIT", "0"),
        ]);
        assert_eq!(settings.recheck_interval, Duration::from_millis(500));
        assert!(settings.wait.is_zero());
        assert_eq!(failover(&[]).wait, Duration::from_secs(10));
    }
}
