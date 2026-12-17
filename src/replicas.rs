//! Read replicas for tenant connections, with health checks and failover.
//!
//! Set `TENANCY_READ_HOSTS` (every tenant) or a tenant's `data.tenancy_read_hosts` (that tenant
//! only) and the tenant's pool sends reads to the healthy replicas and writes to the primary, as
//! the framework's `read` endpoint does:
//!
//! - **Entries.** `host` or `host:port` keeps the tenant connection's credentials, database and
//!   options. A URL entry brings its own credentials; under database-per-tenant (and for hybrid
//!   tenants with their own database) its database is replaced with the tenant's, elsewhere it
//!   should name the shared database.
//! - **Health.** A [`ReplicaMonitor`] checks each replica server: it connects with a short timeout
//!   and, on PostgreSQL, reads the replication lag. A replica that fails a check, or lags more
//!   than `TENANCY_REPLICA_MAX_LAG`, is taken out of rotation; it comes back after
//!   `TENANCY_REPLICA_RISE` passing checks in a row. A replica is unknown, and not used, until its
//!   first check.
//! - **Failover.** With no healthy replica, reads go to the primary (`TENANCY_REPLICA_FALLBACK`,
//!   default on).
//! - **Pools.** The healthy set picks the pool: `tenancy_db_7` reads from the primary only, and
//!   `tenancy_db_7_r1a2b3c4d` from one set of replicas. When the set changes, scopes that start
//!   afterwards use the new pool and the old one closes once the scopes using it end, so queries
//!   already running finish where they started.
//! - **Sticky reads.** The template connection's `sticky` setting applies: after a write, later
//!   reads in the same request, command or scope go to the primary.
//! - **Shared state.** When the central cache store is shared between processes (Redis or the
//!   database), every process sees the same health, and a lock lets one process check each
//!   replica per interval. With a per-process store, each process checks on its own.
//!
//! Checks run in the background, started by the bootstraps that need them, at most once per
//! `TENANCY_REPLICA_CHECK_INTERVAL`; `tenants:replicas` lists the results. Migrations, seeders,
//! provisioning, promotion and synced-resource reads always use the primary (see
//! [`on_primary`]).
//!
//! On PostgreSQL a replica is also taken out when it isn't streaming from the primary while the
//! primary answers (it would serve ever older data with a lag of zero), and when it isn't in
//! recovery at all (a promoted server listed as a replica). While the primary is down, replicas
//! keep serving reads. Primary failover lives in [`tenancy::cluster`](crate::cluster).
//!
//! Lag is measured on PostgreSQL only. SQLite connections ignore replicas.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use laravel::config::database::{ConnectionConfig, Endpoint, Host};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::bootstrap::database::{Dialect, dialect, replace_url_database, with_database};
use crate::config::ReplicaSettings;
use crate::error::TenancyError;
use crate::model::{Tenant, keys};
use crate::tenancy::Tenancy;

tokio::task_local! {
    static PRIMARY_ONLY: ();
}

/// Run `future` with every tenant scope it starts reading from the primary only. Migrations,
/// seeders, provisioning and promotion run this way, because a replica can lag behind (or not
/// have a new tenant's database yet).
pub async fn on_primary<F: Future>(future: F) -> F::Output {
    PRIMARY_ONLY.scope((), future).await
}

/// Whether the current task runs inside [`on_primary`].
#[must_use]
pub fn is_primary_only() -> bool {
    PRIMARY_ONLY.try_with(|()| ()).is_ok()
}

/// One configured replica.
#[derive(Clone)]
pub struct Replica {
    entry: Host,
    key: String,
}

impl std::fmt::Debug for Replica {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Replica").field(&self.key).finish()
    }
}

impl Replica {
    /// Parse an entry: one with `://` is a URL, anything else `host` or `host:port`.
    #[must_use]
    pub fn parse(entry: &str) -> Option<Self> {
        let entry = entry.trim();
        if entry.is_empty() {
            return None;
        }
        if entry.contains("://") {
            let parsed = url::Url::parse(entry).ok()?;
            let host = parsed.host_str()?.to_ascii_lowercase();
            let port = parsed.port().or(match parsed.scheme() {
                "postgres" | "postgresql" => Some(5432),
                "mysql" | "mariadb" => Some(3306),
                _ => None,
            });
            let key = match port {
                Some(port) => format!("{host}:{port}"),
                None => host,
            };
            Some(Self {
                entry: Host::Url(entry.to_owned()),
                key,
            })
        } else {
            Some(Self {
                entry: Host::Address(entry.to_owned()),
                key: entry.to_ascii_lowercase(),
            })
        }
    }

    /// The server, as `host` or `host:port`, without credentials. Health is tracked per server.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The endpoint host, with a URL entry pointed at `database` when given.
    fn host_for(&self, database: Option<&str>) -> Result<Host, TenancyError> {
        Ok(match (&self.entry, database) {
            (Host::Url(url), Some(database)) => Host::Url(replace_url_database(url, database)?),
            (entry, _) => entry.clone(),
        })
    }
}

/// The replicas `tenant` reads from: its `data.tenancy_read_hosts`, or `TENANCY_READ_HOSTS`.
#[must_use]
pub fn replicas_of(settings: &ReplicaSettings, tenant: &Tenant) -> Vec<Replica> {
    let entries: Vec<String> = match tenant.data.get(keys::READ_HOSTS) {
        Some(Json::String(list)) => list.split(',').map(str::to_owned).collect(),
        Some(Json::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_owned))
            .collect(),
        _ => settings.read_hosts.clone(),
    };
    let mut replicas: Vec<Replica> = Vec::new();
    for replica in entries.iter().filter_map(|entry| Replica::parse(entry)) {
        if !replicas.iter().any(|known| known.key == replica.key) {
            replicas.push(replica);
        }
    }
    replicas
}

/// The last check of one replica server, as stored in the shared cache.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub struct ReplicaStatus {
    /// The server, as `host:port`.
    pub replica: String,
    /// Whether reads may use it.
    pub up: bool,
    /// Passing checks in a row.
    pub passes: u32,
    /// Failing checks in a row.
    pub failures: u32,
    /// Replication lag at the last passing check, in milliseconds (PostgreSQL).
    pub lag_ms: Option<u64>,
    /// When it was last checked, in milliseconds since the Unix epoch.
    pub checked_at_ms: u64,
    /// Why the last check failed.
    pub error: Option<String>,
}

impl ReplicaStatus {
    /// How long ago it was checked.
    #[must_use]
    pub fn age(&self) -> Duration {
        Duration::from_millis(now_ms().saturating_sub(self.checked_at_ms))
    }
}

/// The outcome of one probe: the lag when the replica answered, or why it didn't.
type Probe = std::result::Result<Option<Duration>, String>;

/// The next status after `probe`, given the previous one (hysteresis).
fn transition(
    settings: &ReplicaSettings,
    key: &str,
    previous: Option<&ReplicaStatus>,
    probe: Probe,
) -> ReplicaStatus {
    let (lag, error) = match probe {
        Ok(lag) => match (lag, settings.max_lag) {
            (Some(lag), Some(max)) if lag > max => (
                Some(lag),
                Some(format!(
                    "lags {:.1}s behind (more than {:.1}s)",
                    lag.as_secs_f64(),
                    max.as_secs_f64()
                )),
            ),
            (lag, _) => (lag, None),
        },
        Err(error) => (None, Some(error)),
    };
    let lag_ms = lag.map(|lag| u64::try_from(lag.as_millis()).unwrap_or(u64::MAX));
    let checked_at_ms = now_ms();
    match error {
        None => {
            let passes = previous
                .map_or(0, |previous| previous.passes)
                .saturating_add(1);
            // A replica seen for the first time, or one that was up, is used right away; one that
            // was down needs `rise` passes in a row.
            let up = previous.is_none_or(|previous| previous.up || passes >= settings.rise);
            ReplicaStatus {
                replica: key.to_owned(),
                up,
                passes,
                failures: 0,
                lag_ms,
                checked_at_ms,
                error: None,
            }
        }
        Some(error) => {
            let failures = previous
                .map_or(0, |previous| previous.failures)
                .saturating_add(1);
            let up = previous.is_some_and(|previous| previous.up && failures < settings.fall);
            ReplicaStatus {
                replica: key.to_owned(),
                up,
                passes: 0,
                failures,
                lag_ms,
                checked_at_ms,
                error: Some(truncate(&error, 300)),
            }
        }
    }
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max).collect();
    out.push('…');
    out
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// How a replica is checked.
#[derive(Clone)]
struct Target {
    config: ConnectionConfig,
    dialect: Dialect,
}

/// PostgreSQL replication lag in seconds: zero on a primary and on a replica that has replayed
/// everything it received, otherwise the age of the last replayed transaction. A paused or slow
/// replay shows up here; `now() - pg_last_xact_replay_timestamp()` alone would also grow on an
/// idle primary whose replica is fully caught up.
const LAG_SQL: &str = "SELECT (CASE \
    WHEN NOT pg_is_in_recovery() THEN 0 \
    WHEN pg_last_wal_receive_lsn() IS NOT NULL \
         AND pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0 \
    ELSE COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - pg_last_xact_replay_timestamp())), 0) \
    END)::float8 AS lag, \
    pg_is_in_recovery() AS standby, \
    (SELECT pid FROM pg_stat_wal_receiver LIMIT 1) AS receiver_pid, \
    (SELECT status FROM pg_stat_wal_receiver LIMIT 1)::text AS receiver";

/// What a replica check saw besides the lag (PostgreSQL).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovery {
    /// In recovery.
    pub standby: bool,
    /// Streaming from its primary: `None` when the role can't tell (it sees the receiver's pid
    /// only; grant `pg_read_all_stats` for the state).
    pub streaming: Option<bool>,
}

/// One probe's raw outcome: the lag and recovery state, or why it didn't answer.
type Seen = std::result::Result<(Option<Duration>, Option<Recovery>), String>;

/// Turn what a replica check saw into a pass or a failure: a server out of recovery that isn't
/// the elected primary, or one that doesn't stream while the primary answers, fails.
fn judge(seen: Seen, primary_reachable: Option<bool>, is_primary: bool) -> Probe {
    let (lag, recovery) = seen?;
    match recovery {
        Some(recovery) if !recovery.standby && !is_primary => {
            Err("is a primary, not a replica (promoted?)".into())
        }
        Some(Recovery {
            standby: true,
            streaming: Some(false),
        }) if primary_reachable == Some(true) => {
            Err("isn't streaming from the primary, which is up".into())
        }
        _ => Ok(lag),
    }
}

async fn probe(target: &Target, timeout: Duration) -> Seen {
    let connection = laravel::db::manager()
        .connect(target.config.clone())
        .map_err(|error| error.to_string())?;
    let sql = match target.dialect {
        Dialect::Postgres => LAG_SQL,
        _ => "SELECT 1 AS lag",
    };
    let outcome = tokio::time::timeout(timeout, connection.query(sql).select_one()).await;
    connection.close().await;
    match outcome {
        Err(_) => Err(format!("no answer within {:.1}s", timeout.as_secs_f64())),
        Ok(Err(error)) => Err(error.to_string()),
        Ok(Ok(row)) => match target.dialect {
            Dialect::Postgres => {
                let seconds = row
                    .as_ref()
                    .and_then(|row| row.try_get::<f64>("lag").ok())
                    .unwrap_or(0.0)
                    .max(0.0);
                let recovery = row.as_ref().and_then(|row| {
                    let standby = row.try_get::<bool>("standby").ok()?;
                    let pid = row.try_get::<Option<i32>>("receiver_pid").ok().flatten();
                    let status = row.try_get::<Option<String>>("receiver").ok().flatten();
                    let streaming = match (pid, status) {
                        (_, Some(status)) => Some(status == "streaming"),
                        (Some(_), None) => None,
                        (None, None) => Some(false),
                    };
                    Some(Recovery { standby, streaming })
                });
                Ok((Some(Duration::from_secs_f64(seconds)), recovery))
            }
            _ => Ok((None, None)),
        },
    }
}

/// The probe connection of `replica`: `base` (a tenant or template connection) pointed at a
/// database every server has, reading from `replica` only, one connection, the check timeout.
fn probe_config(
    settings: &ReplicaSettings,
    base: &ConnectionConfig,
    replica: &Replica,
    maintenance_database: &str,
) -> Result<Target, TenancyError> {
    let dialect = dialect(base)?;
    let database = match dialect {
        Dialect::Postgres => maintenance_database,
        _ => "information_schema",
    };
    let mut config = base.clone();
    config.init_sql = Vec::new();
    config.max_connections = 1;
    config.write = None;
    config.read = None;
    config.sticky = false;
    config = config.acquire_timeout(settings.check_timeout);
    let config = match &replica.entry {
        Host::Url(url) => {
            config.source =
                laravel::config::database::Source::Url(replace_url_database(url, database)?);
            config
        }
        Host::Address(address) => {
            with_database(config, database)?.read(Endpoint::hosts([address.clone()]))
        }
    };
    Ok(Target { config, dialect })
}

/// Tracks replica health for one [`Tenancy`] and picks each tenant pool's replicas.
pub struct ReplicaMonitor {
    settings: ReplicaSettings,
    cluster: crate::cluster::Cluster,
    maintenance_database: String,
    targets: Mutex<BTreeMap<String, Target>>,
    statuses: Mutex<HashMap<String, ReplicaStatus>>,
    current: Mutex<HashMap<String, String>>,
    refreshing: AtomicBool,
    last_refresh: Mutex<Option<Instant>>,
}

impl std::fmt::Debug for ReplicaMonitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaMonitor")
            .field("replicas", &self.lock_targets().keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// The pool a tenant scope uses.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Route {
    /// The connection name: the family name, or a variant for one set of replicas.
    pub name: String,
    /// Its config.
    pub config: ConnectionConfig,
    /// The replicas it reads from (none: the primary).
    pub replicas: Vec<String>,
}

impl ReplicaMonitor {
    /// A monitor with `settings`, checking PostgreSQL replicas against `maintenance_database`.
    #[must_use]
    pub fn new(settings: ReplicaSettings, maintenance_database: impl Into<String>) -> Self {
        let maintenance_database = maintenance_database.into();
        Self {
            cluster: crate::cluster::Cluster::new(settings.clone(), maintenance_database.clone()),
            settings,
            maintenance_database,
            targets: Mutex::new(BTreeMap::new()),
            statuses: Mutex::new(HashMap::new()),
            current: Mutex::new(HashMap::new()),
            refreshing: AtomicBool::new(false),
            last_refresh: Mutex::new(None),
        }
    }

    /// The settings.
    #[must_use]
    pub fn settings(&self) -> &ReplicaSettings {
        &self.settings
    }

    /// The primary and its failover. See [`tenancy::cluster`](crate::cluster).
    #[must_use]
    pub fn cluster(&self) -> &crate::cluster::Cluster {
        &self.cluster
    }

    fn lock_targets(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Target>> {
        self.targets.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last known health of every replica, sorted by server.
    #[must_use]
    pub fn statuses(&self) -> Vec<ReplicaStatus> {
        let mut statuses: Vec<ReplicaStatus> = self.lock_statuses().values().cloned().collect();
        statuses.sort_by(|a, b| a.replica.cmp(&b.replica));
        statuses
    }

    fn lock_statuses(&self) -> std::sync::MutexGuard<'_, HashMap<String, ReplicaStatus>> {
        self.statuses.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start tracking `replica`, checked through `base`'s credentials. The first registration of
    /// a server wins.
    ///
    /// # Errors
    ///
    /// Fails when `base` has an unsupported source or a name is invalid.
    pub fn track(&self, base: &ConnectionConfig, replica: &Replica) -> Result<(), TenancyError> {
        if self.lock_targets().contains_key(&replica.key) {
            return Ok(());
        }
        let target = probe_config(&self.settings, base, replica, &self.maintenance_database)?;
        self.lock_targets()
            .entry(replica.key.clone())
            .or_insert(target);
        Ok(())
    }

    /// The servers being tracked.
    #[must_use]
    pub fn tracked(&self) -> Vec<String> {
        self.lock_targets().keys().cloned().collect()
    }

    /// The last known status of `replica`, `None` before its first check.
    #[must_use]
    pub fn status(&self, replica: &str) -> Option<ReplicaStatus> {
        self.lock_statuses().get(replica).cloned()
    }

    /// Whether reads may use `replica` now. Unknown replicas aren't used.
    #[must_use]
    pub fn is_up(&self, replica: &str) -> bool {
        self.lock_statuses()
            .get(replica)
            .is_some_and(|status| status.up)
    }

    /// The pool `family` (with the primary-only `config`) should use for `replicas`. `database`
    /// is the database URL entries are pointed at, when the pool has one of its own.
    ///
    /// # Errors
    ///
    /// Fails when an entry can't be pointed at `database`.
    pub fn route(
        &self,
        family: &str,
        config: ConnectionConfig,
        replicas: &[Replica],
        database: Option<&str>,
    ) -> Result<Route, TenancyError> {
        let mut healthy: Vec<&Replica> = replicas
            .iter()
            .filter(|replica| self.is_up(&replica.key))
            .collect();
        if healthy.is_empty() && !self.settings.fallback_to_primary {
            healthy = replicas.iter().collect();
        }
        if healthy.is_empty() {
            return Ok(Route {
                name: family.to_owned(),
                config,
                replicas: Vec::new(),
            });
        }
        healthy.sort_by(|a, b| a.key.cmp(&b.key));
        let mut endpoint = Endpoint::default();
        for replica in &healthy {
            endpoint.hosts.push(replica.host_for(database)?);
        }
        let keys: Vec<String> = healthy.iter().map(|replica| replica.key.clone()).collect();
        Ok(Route {
            name: format!("{family}_r{}", fingerprint(&keys)),
            config: config.read(endpoint),
            replicas: keys,
        })
    }

    /// Remember that new scopes of `family` use `name`; returns the name they used before, if it
    /// was different.
    pub fn switch(&self, family: &str, name: &str) -> Option<String> {
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        match current.insert(family.to_owned(), name.to_owned()) {
            Some(previous) if previous != name => Some(previous),
            _ => None,
        }
    }

    /// Check every tracked replica now, ignoring the interval and the shared lock, and return the
    /// statuses. `tenants:replicas` and tests use it.
    pub async fn check(&self) -> Vec<ReplicaStatus> {
        self.refresh_with(true).await;
        let mut statuses: Vec<ReplicaStatus> = self.lock_statuses().values().cloned().collect();
        statuses.sort_by(|a, b| a.replica.cmp(&b.replica));
        statuses
    }

    /// The statuses other processes shared through the central cache store, without checking.
    /// `None` for a replica nobody has checked recently, or when the store isn't shared.
    pub async fn shared_statuses(&self) -> Vec<(String, Option<ReplicaStatus>)> {
        let store = self.shared_store();
        let mut out = Vec::new();
        for key in self.tracked() {
            let status = match &store {
                Some(store) => store
                    .get::<ReplicaStatus>(&format!("tenancy:replica:{key}"))
                    .await
                    .unwrap_or_else(|error| {
                        warn_shared(&error);
                        None
                    }),
                None => None,
            };
            out.push((key, status));
        }
        out
    }

    /// Whether health is shared through the central cache store.
    #[must_use]
    pub fn is_shared(&self) -> bool {
        self.settings.shared_state && crate::cache::central_store_unshared().is_none()
    }

    /// Refresh in the background when the last refresh is older than the interval.
    pub fn refresh_if_due(self: &Arc<Self>) {
        let interval = self.settings.check_interval;
        if interval.is_zero() {
            return;
        }
        let due = self
            .last_refresh
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none_or(|last| last.elapsed() >= interval);
        if !due || self.refreshing.swap(true, Ordering::AcqRel) {
            return;
        }
        if laravel::context::Context::current().is_none() {
            self.refreshing.store(false, Ordering::Release);
            return;
        }
        let this = Arc::clone(self);
        // Outside any tenant scope: the probes use connections of their own.
        laravel::task::spawn(crate::context::scope_frame(None, async move {
            this.refresh().await;
        }));
    }

    /// Check every tracked replica now, or, when the central cache store is shared and another
    /// process checked it within the interval, take that process's result. The background checks
    /// run this.
    pub async fn refresh(&self) {
        self.refresh_with(false).await;
    }

    async fn refresh_with(&self, force: bool) {
        self.refreshing.store(true, Ordering::Release);
        let targets: Vec<(String, Target)> = self
            .lock_targets()
            .iter()
            .map(|(key, target)| (key.clone(), target.clone()))
            .collect();
        let shared = self.shared_store();
        // The primary first: replica health depends on whether it answers.
        self.cluster.refresh(shared.as_ref(), force).await;
        futures::future::join_all(
            targets
                .iter()
                .map(|(key, target)| self.refresh_one(key, target, shared.as_ref(), force)),
        )
        .await;
        *self
            .last_refresh
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
        self.refreshing.store(false, Ordering::Release);
    }

    async fn refresh_one(
        &self,
        key: &str,
        target: &Target,
        shared: Option<&laravel::cache::Repository>,
        force: bool,
    ) {
        let state_key = format!("tenancy:replica:{key}");
        let mut previous = self.status(key);
        if let Some(store) = shared {
            if !force {
                // One process checks each replica per interval; the others read its result.
                let lock = store.lock(
                    &format!("tenancy:replica-check:{key}"),
                    self.settings.check_interval.max(Duration::from_millis(100)),
                );
                match lock.acquire().await {
                    Ok(true) => {}
                    Ok(false) => {
                        match store.get::<ReplicaStatus>(&state_key).await {
                            Ok(Some(status)) => {
                                self.lock_statuses().insert(key.to_owned(), status);
                                return;
                            }
                            // Nothing shared yet (the holder is still checking): check here.
                            Ok(None) => {}
                            Err(error) => warn_shared(&error),
                        }
                    }
                    Err(error) => warn_shared(&error),
                }
            }
            match store.get::<ReplicaStatus>(&state_key).await {
                Ok(Some(status)) => previous = Some(status),
                Ok(None) => {}
                Err(error) => warn_shared(&error),
            }
        }
        let seen = probe(target, self.settings.check_timeout).await;
        let is_primary = self.cluster.primary().is_some_and(|primary| {
            primary == crate::cluster::normalize(key, crate::cluster::port_of_key(&primary))
        });
        let outcome = judge(seen, self.cluster.primary_reachable(), is_primary);
        let status = transition(&self.settings, key, previous.as_ref(), outcome);
        if let Some(previous) = &previous
            && previous.up != status.up
        {
            crate::events::notify(crate::events::ReplicaHealthChanged {
                replica: key.to_owned(),
                healthy: status.up,
                reason: if status.up {
                    None
                } else {
                    status.error.clone()
                },
            })
            .await;
        }
        if previous.as_ref().map(|previous| previous.up) != Some(status.up) {
            if status.up {
                tracing::info!(replica = key, "read replica is back in rotation");
            } else {
                tracing::warn!(
                    replica = key,
                    error = status.error.as_deref().unwrap_or_default(),
                    "read replica taken out of rotation"
                );
            }
        }
        if let Some(store) = shared {
            let ttl = (self.settings.check_interval * 10).max(Duration::from_secs(60));
            if let Err(error) = store.put(&state_key, &status, ttl).await {
                warn_shared(&error);
            }
        }
        self.lock_statuses().insert(key.to_owned(), status);
    }

    /// The central cache store, when it is shared between processes and sharing is on.
    pub(crate) fn shared_store(&self) -> Option<laravel::cache::Repository> {
        if !self.settings.shared_state || crate::cache::central_store_unshared().is_some() {
            return None;
        }
        match crate::cache::central() {
            Ok(store) => Some(store),
            Err(error) => {
                warn_shared(&error);
                None
            }
        }
    }
}

fn warn_shared(error: &dyn std::fmt::Display) {
    tracing::warn!(%error, "replica health: the shared cache store failed; checking in this process");
}

/// A short, stable fingerprint of a replica set (FNV-1a, 32 bits).
fn fingerprint(keys: &[String]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in keys.join(",").bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{:08x}", (hash ^ (hash >> 32)) & 0xffff_ffff)
}

/// When failover is on and the primary is down, wait (up to `TENANCY_FAILOVER_WAIT`) for a
/// primary before a tenant scope starts, checking as it waits, so requests during a failover take
/// a few seconds longer instead of failing. Admin paths wait too.
pub(crate) async fn wait_for_primary(tenancy: &Tenancy) {
    let monitor = tenancy.replicas();
    let cluster = monitor.cluster();
    let wait = cluster.settings().wait;
    if cluster.settings().mode == crate::config::FailoverMode::Off || wait.is_zero() {
        return;
    }
    cluster.configure(tenancy);
    if cluster.primary_reachable() != Some(false) {
        return;
    }
    let deadline = Instant::now() + wait;
    while cluster.primary_reachable() == Some(false) && Instant::now() < deadline {
        // One check at a time per process; the others wait for its result.
        if monitor.refreshing.swap(true, Ordering::AcqRel) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        } else {
            monitor.refresh_with(false).await;
            if cluster.primary_reachable() == Some(false) {
                tokio::time::sleep(
                    cluster
                        .settings()
                        .recheck_interval
                        .min(Duration::from_secs(1)),
                )
                .await;
            }
        }
    }
}

/// Lease the pool of `tenant`'s connection `family` (whose primary-only config is `config`) for a
/// scope, routed to its healthy replicas, and make it the scope's connection. `database` is the
/// tenant's own database, for URL entries.
pub(crate) fn lease_into(
    tenancy: &Tenancy,
    tenant: &Tenant,
    scope: &mut crate::bootstrap::Scope,
    family: &str,
    config: ConnectionConfig,
    database: Option<&str>,
) -> crate::error::Result<()> {
    let route = route_for(tenancy, tenant, family, config, database)?;
    let registry = tenancy.registry();
    let lease = registry.acquire_variant(family, &route.name, || route.config)?;
    if let Some(previous) = tenancy.replicas().switch(family, &route.name) {
        registry.retire(&previous);
    }
    scope.insert(lease);
    scope.set_connection(route.name);
    Ok(())
}

fn route_for(
    tenancy: &Tenancy,
    tenant: &Tenant,
    family: &str,
    config: ConnectionConfig,
    database: Option<&str>,
) -> Result<Route, TenancyError> {
    let monitor = tenancy.replicas();
    let cluster = monitor.cluster();
    cluster.configure(tenancy);
    // After a failover the pools are named after the primary, so the old ones are retired.
    let family = match cluster.redirect_address() {
        Some(primary) => format!("{family}_p{}", fingerprint(&[primary])),
        None => family.to_owned(),
    };
    let family = family.as_str();
    let primary = |config| Route {
        name: family.to_owned(),
        config,
        replicas: Vec::new(),
    };
    if cluster.settings().mode != crate::config::FailoverMode::Off {
        monitor.refresh_if_due();
    }
    if is_primary_only() {
        return Ok(primary(config));
    }
    let mut replicas = replicas_of(monitor.settings(), tenant);
    if !tenant.data.contains_key(keys::READ_HOSTS)
        && let Some(members) = cluster.read_members()
    {
        replicas = members
            .iter()
            .filter_map(|key| Replica::parse(key))
            .collect();
    }
    if let Some(primary) = cluster.primary() {
        replicas.retain(|replica| {
            crate::cluster::normalize(&replica.key, crate::cluster::port_of_key(&primary))
                != primary
        });
    }
    if replicas.is_empty() || dialect(&config)? == Dialect::Sqlite {
        return Ok(primary(config));
    }
    for replica in &replicas {
        monitor.track(&config, replica)?;
    }
    monitor.refresh_if_due();
    monitor.route(family, config, &replicas, database)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> ReplicaSettings {
        ReplicaSettings {
            max_lag: Some(Duration::from_secs(5)),
            rise: 2,
            fall: 2,
            ..ReplicaSettings::default()
        }
    }

    #[test]
    fn entries_parse_without_keeping_credentials_in_keys() {
        let url = Replica::parse("postgres://app:secret@Replica-2.internal/app").unwrap();
        assert_eq!(url.key(), "replica-2.internal:5432");
        assert!(!format!("{url:?}").contains("secret"));
        assert_eq!(
            Replica::parse(" 10.0.0.6:6432 ").unwrap().key(),
            "10.0.0.6:6432"
        );
        assert!(Replica::parse("  ").is_none());
    }

    #[test]
    fn tenants_override_the_default_replicas() {
        let settings = ReplicaSettings {
            read_hosts: vec!["a".into(), "b".into(), "a".into()],
            ..ReplicaSettings::default()
        };
        let keys = |tenant: &Tenant| {
            replicas_of(&settings, tenant)
                .iter()
                .map(|replica| replica.key().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(&Tenant::new(1)), ["a", "b"]);
        assert_eq!(
            keys(&Tenant::new(1).with(keys::READ_HOSTS, "c, d")),
            ["c", "d"]
        );
        assert_eq!(
            keys(&Tenant::new(1).with(keys::READ_HOSTS, serde_json::json!(["e"]))),
            ["e"]
        );
        assert!(keys(&Tenant::new(1).with(keys::READ_HOSTS, "")).is_empty());
    }

    #[test]
    fn health_has_hysteresis() {
        let settings = settings();
        let ok = || Ok(Some(Duration::from_millis(10)));
        let first = transition(&settings, "r", None, ok());
        assert!(
            first.up,
            "a new replica is used after its first passing check"
        );

        let failed = transition(&settings, "r", Some(&first), Err("refused".into()));
        assert!(failed.up, "fall = 2: one failure keeps it");
        let down = transition(&settings, "r", Some(&failed), Err("refused".into()));
        assert!(!down.up);

        let once = transition(&settings, "r", Some(&down), ok());
        assert!(!once.up, "rise = 2: one pass isn't enough");
        let back = transition(&settings, "r", Some(&once), ok());
        assert!(back.up);

        let unknown_failure = transition(&settings, "r", None, Err("refused".into()));
        assert!(!unknown_failure.up);
    }

    #[test]
    fn lag_beyond_the_limit_counts_as_a_failure() {
        let settings = ReplicaSettings {
            max_lag: Some(Duration::from_secs(1)),
            ..ReplicaSettings::default()
        };
        let up = transition(&settings, "r", None, Ok(Some(Duration::ZERO)));
        let lagging = transition(&settings, "r", Some(&up), Ok(Some(Duration::from_secs(3))));
        assert!(!lagging.up);
        assert_eq!(lagging.lag_ms, Some(3000));
        assert!(lagging.error.unwrap().contains("lags"));
    }

    #[test]
    fn routes_pick_healthy_replicas_and_fall_back_to_the_primary() {
        let monitor = ReplicaMonitor::new(settings(), "postgres");
        let replicas: Vec<Replica> = ["b:5432", "a:5432", "postgres://u:p@c/whatever"]
            .iter()
            .map(|entry| Replica::parse(entry).unwrap())
            .collect();
        let config = ConnectionConfig::new("postgres://app@primary/tenant_1");

        // Nothing checked yet: the primary.
        let route = monitor
            .route("tenancy_db_1", config.clone(), &replicas, Some("tenant_1"))
            .unwrap();
        assert_eq!(route.name, "tenancy_db_1");
        assert!(route.config.read.is_none());

        let up = |key: &str| {
            monitor.lock_statuses().insert(
                key.to_owned(),
                transition(&monitor.settings, key, None, Ok(None)),
            );
        };
        up("a:5432");
        up("c:5432");
        let route = monitor
            .route("tenancy_db_1", config.clone(), &replicas, Some("tenant_1"))
            .unwrap();
        assert!(route.name.starts_with("tenancy_db_1_r"));
        assert_eq!(route.replicas, ["a:5432", "c:5432"]);
        let hosts = &route.config.read.as_ref().unwrap().hosts;
        assert!(matches!(&hosts[0], Host::Address(a) if a == "a:5432"));
        assert!(matches!(&hosts[1], Host::Url(u) if u == "postgres://u:p@c/tenant_1"));

        // Same set, same name; a different set, another name.
        let again = monitor
            .route("tenancy_db_1", config.clone(), &replicas, Some("tenant_1"))
            .unwrap();
        assert_eq!(again.name, route.name);
        up("b:5432");
        let wider = monitor
            .route("tenancy_db_1", config.clone(), &replicas, Some("tenant_1"))
            .unwrap();
        assert_ne!(wider.name, route.name);

        // Without fallback, a fully-down set still routes to the replicas.
        let strict = ReplicaMonitor::new(
            ReplicaSettings {
                fallback_to_primary: false,
                ..settings()
            },
            "postgres",
        );
        let route = strict
            .route("tenancy_db_1", config, &replicas, None)
            .unwrap();
        assert_eq!(route.replicas.len(), 3);
        assert!(matches!(
            &route.config.read.as_ref().unwrap().hosts[2],
            Host::Url(u) if u == "postgres://u:p@c/whatever"
        ));
    }

    #[test]
    fn replicas_that_lost_their_primary_or_were_promoted_fail() {
        let lag = Some(Duration::ZERO);
        let streaming = |streaming| {
            Ok((
                lag,
                Some(Recovery {
                    standby: true,
                    streaming,
                }),
            ))
        };
        assert!(judge(streaming(Some(true)), Some(true), false).is_ok());
        let cut_off = judge(streaming(Some(false)), Some(true), false).unwrap_err();
        assert!(cut_off.contains("streaming"), "{cut_off}");
        assert!(
            judge(streaming(Some(false)), Some(false), false).is_ok(),
            "with the primary down, replicas keep serving reads"
        );
        assert!(
            judge(streaming(None), Some(true), false).is_ok(),
            "the role can't tell"
        );
        let promoted = Ok((
            lag,
            Some(Recovery {
                standby: false,
                streaming: Some(false),
            }),
        ));
        assert!(judge(promoted.clone(), Some(true), false).is_err());
        assert!(
            judge(promoted, Some(true), true).is_ok(),
            "the elected primary"
        );
        assert!(judge(Err("refused".into()), None, false).is_err());
    }

    #[test]
    fn switching_reports_the_superseded_pool() {
        let monitor = ReplicaMonitor::new(settings(), "postgres");
        assert_eq!(monitor.switch("f", "f_ra"), None);
        assert_eq!(monitor.switch("f", "f_ra"), None);
        assert_eq!(monitor.switch("f", "f").as_deref(), Some("f_ra"));
    }

    #[test]
    fn probes_read_from_the_replica_only() {
        let monitor = ReplicaMonitor::new(settings(), "postgres");
        let base = ConnectionConfig::new("postgres://app:pw@primary/tenant_1");
        monitor
            .track(&base, &Replica::parse("r1:6000").unwrap())
            .unwrap();
        monitor
            .track(&base, &Replica::parse("postgres://ro:pw@r2/x").unwrap())
            .unwrap();
        let targets = monitor.lock_targets();
        let address = &targets["r1:6000"].config;
        assert_eq!(address.max_connections, 1);
        assert!(matches!(
            address.read.as_ref().unwrap().hosts.as_slice(),
            [Host::Address(a)] if a == "r1:6000"
        ));
        let url = &targets["r2:5432"].config;
        assert!(url.read.is_none());
        assert!(
            matches!(&url.source, laravel::config::database::Source::Url(u) if u == "postgres://ro:pw@r2/postgres")
        );
    }
}
