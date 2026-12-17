//! Primary discovery, automatic failover, fencing and switchover for PostgreSQL.
//!
//! The cluster is the preferred primary (`TENANCY_PRIMARY_HOST`, or the template connection's
//! host) plus the default replicas (`TENANCY_READ_HOSTS`). With `TENANCY_FAILOVER`:
//!
//! - **`off`** (default): writes go to the template connection's host. The primary is still
//!   checked, so replica health can tell "the replica lost its primary" from "the primary is down".
//! - **`follow`**: every check finds the primary among the servers (the one out of recovery on the
//!   highest timeline) and writes go there: tenant pools, provisioning and migrations, and the
//!   central and template connections. A failover done by Patroni, a managed service or a person
//!   is followed without a restart.
//! - **`auto`**: `follow`, and when the primary fails `TENANCY_FAILOVER_AFTER` checks in a row the
//!   package promotes the replica that has received the most WAL, as long as no replica still
//!   streams from the old primary (that would mean the primary is alive and only this process
//!   can't reach it) and the replica is within `TENANCY_FAILOVER_MAX_DATA_LOSS` bytes of the last
//!   position seen on the primary. One process promotes, under a lock in the shared central cache
//!   store, which `auto` needs. The other replicas are pointed at the new primary.
//!
//! **Fencing.** A primary that loses the election (the old primary coming back, on an older
//! timeline) is never written to; with `TENANCY_FAILOVER_FENCE` it is also made read-only and its
//! client sessions are ended, so other clients can't write to it either.
//!
//! **Rejoin and failback.** A fenced old primary has to be rewound before it can follow the new
//! one; that needs its data directory, so `tenants:cluster:agent`, running on every database
//! host, does it there ([`Cluster::tend`], [`Cluster::rejoin`]: `pg_rewind`, or a fresh copy, then
//! a restart as a replica). Once it streams and has caught up, it serves reads, and with
//! `TENANCY_FAILBACK=auto` the package switches the primary back to it (writes pause while the
//! switch runs); otherwise run `tenants:cluster:switchover`.
//!
//! **No lost commits.** With `TENANCY_FAILOVER_SYNC` (the default under `auto`) the package keeps
//! `synchronous_standby_names` on the primary, so a commit returns only once a replica has it.
//!
//! **Short outages.** While the primary is failing every process re-checks every
//! `TENANCY_FAILOVER_RECHECK_INTERVAL`, and tenant scopes wait up to `TENANCY_FAILOVER_WAIT` for
//! the new primary instead of failing.
//!
//! **Server settings.** [`Cluster::setup`] (`tenants:cluster:setup`) turns on what rewinding and
//! fast detection need; [`Cluster::create_role`] creates a least-privilege failover role.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use laravel::config::database::{ConnectionConfig, Database, Endpoint, Source};
use serde::{Deserialize, Serialize};

use crate::bootstrap::database::{Dialect, dialect, with_database};
use crate::config::{FailbackMode, FailoverMode, FailoverSettings, ReplicaSettings};
use crate::error::TenancyError;
use crate::sql::trusted;
use crate::tenancy::Tenancy;

/// What a server is, as the last check saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Role {
    /// The elected primary: writes go here.
    Primary,
    /// A server in recovery.
    Replica,
    /// A primary that lost the election. Never written to; rejoin it with
    /// `tenants:cluster:rejoin`.
    Fenced,
    /// It didn't answer.
    Down,
}

impl Role {
    /// The role as `tenants:cluster` prints it.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Replica => "replica",
            Self::Fenced => "fenced",
            Self::Down => "down",
        }
    }
}

/// The last check of one server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct MemberStatus {
    /// The server, as `host:port`.
    pub server: String,
    /// What it is.
    pub role: Role,
    /// Its timeline: a primary's current one, a replica's received one.
    pub timeline: Option<u32>,
    /// A primary's current WAL position, a replica's received position, in bytes.
    pub position: Option<u64>,
    /// A replica's replayed position, in bytes.
    pub replayed: Option<u64>,
    /// A replica's WAL receiver state (`streaming`, ...); `None` with no receiver, `hidden` when
    /// the cluster role can't see it.
    pub receiver: Option<String>,
    /// Whether new transactions are read-only (`default_transaction_read_only`).
    pub read_only: bool,
    /// Its `synchronous_standby_names` (a primary's matters).
    #[serde(default)]
    pub sync_names: String,
    /// Settings waiting for a restart.
    #[serde(default)]
    pub pending_restart: Vec<String>,
    /// Failing checks in a row.
    pub failures: u32,
    /// When it was checked, in milliseconds since the Unix epoch.
    pub checked_at_ms: u64,
    /// Why the last check failed, or what was done to it.
    pub error: Option<String>,
}

/// The elected primary, shared between processes through the central cache store.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Election {
    /// The primary, as `host:port`.
    pub primary: Option<String>,
    /// Its timeline when elected (or last seen). A primary on an older one is fenced.
    pub timeline: Option<u32>,
    /// The last WAL position seen on it, in bytes.
    pub position: Option<u64>,
    /// Failing checks of the primary in a row.
    pub failures: u32,
    /// Checks in a row the preferred primary has been a caught-up replica (automatic failback).
    pub failback_streak: u32,
    /// When the primary last changed, in milliseconds since the Unix epoch.
    pub changed_at_ms: u64,
    /// Why it last changed.
    pub reason: Option<String>,
}

/// One probe's view of a server.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Observed {
    /// In recovery.
    pub standby: bool,
    /// See [`MemberStatus::timeline`].
    pub timeline: Option<u32>,
    /// See [`MemberStatus::position`].
    pub position: Option<u64>,
    /// See [`MemberStatus::replayed`].
    pub replayed: Option<u64>,
    /// See [`MemberStatus::receiver`].
    pub receiver: Option<String>,
    /// See [`MemberStatus::read_only`].
    pub read_only: bool,
    /// Replicas streaming from it (a primary's `pg_stat_replication`).
    pub senders: u32,
    /// Its `synchronous_standby_names`.
    pub sync_names: String,
    /// Settings changed but waiting for a restart.
    pub pending_restart: Vec<String>,
}

impl Observed {
    fn streaming(&self) -> bool {
        self.receiver.as_deref() == Some("streaming")
    }
}

/// A probe outcome: what the server said, or why it didn't answer.
pub type Probe = Result<Observed, String>;

/// What a check decided to do.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Action {
    /// Promote a replica (the primary has failed `after` checks).
    Promote,
    /// Switch the primary over to this replica (automatic failback).
    Switchover(String),
}

/// The outcome of [`decide`]: roles, primaries to fence and what to do next.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Decision {
    /// Each server's role.
    pub roles: BTreeMap<String, Role>,
    /// Primaries that lost the election and aren't read-only yet.
    pub fence: Vec<String>,
    /// What to do next.
    pub action: Option<Action>,
}

const FAILBACK_SLACK: u64 = 16 * 1024 * 1024;

/// Decide the primary and the next step from one round of probes. `members` is the configured
/// order, preferred primary first. Pure, so it is unit-tested.
#[must_use]
pub fn decide(
    settings: &FailoverSettings,
    rise: u32,
    members: &[String],
    election: &mut Election,
    probes: &BTreeMap<String, Probe>,
) -> Decision {
    let mut decision = Decision::default();
    let observed = |key: &str| probes.get(key).and_then(|probe| probe.as_ref().ok());
    for key in members {
        let role = match observed(key) {
            None => Role::Down,
            Some(seen) if seen.standby => Role::Replica,
            Some(_) => Role::Fenced,
        };
        decision.roles.insert(key.clone(), role);
    }
    let preferred = members.first().cloned();
    if settings.mode == FailoverMode::Off {
        let primary = election.primary.clone().or(preferred);
        if let Some(primary) = &primary {
            match observed(primary) {
                Some(seen) => {
                    election.failures = 0;
                    election.position = seen.position;
                    election.timeline = seen.timeline.or(election.timeline);
                    decision.roles.insert(primary.clone(), Role::Primary);
                }
                None => election.failures = election.failures.saturating_add(1),
            }
        }
        election.primary = primary;
        return decision;
    }

    // Primaries: out of recovery and answering. The highest timeline wins, never one older than
    // the election's; ties go to the current primary, then to the configured order.
    let order = |key: &str| {
        members
            .iter()
            .position(|member| member == key)
            .unwrap_or(usize::MAX)
    };
    let mut primaries: Vec<(&String, &Observed)> = members
        .iter()
        .filter_map(|key| {
            observed(key)
                .filter(|seen| !seen.standby)
                .map(|seen| (key, seen))
        })
        .filter(|(_, seen)| match (seen.timeline, election.timeline) {
            (Some(timeline), Some(elected)) => timeline >= elected,
            _ => true,
        })
        .collect();
    primaries.sort_by(|(a, seen_a), (b, seen_b)| {
        seen_b
            .timeline
            .cmp(&seen_a.timeline)
            .then_with(|| {
                let current = |key: &String| election.primary.as_ref() == Some(key);
                current(b).cmp(&current(a))
            })
            .then_with(|| order(a).cmp(&order(b)))
    });
    match primaries.first() {
        Some((key, seen)) => {
            let key = (*key).clone();
            if election.primary.as_ref() != Some(&key) {
                tracing::warn!(primary = %key, "following the new primary");
                election.changed_at_ms = now_ms();
                election.reason = Some(match &election.primary {
                    Some(old) => format!("{old} is no longer the primary; {key} is"),
                    None => format!("{key} is the primary"),
                });
                election.failback_streak = 0;
            }
            election.primary = Some(key.clone());
            election.timeline = seen.timeline.or(election.timeline);
            election.position = seen.position;
            election.failures = 0;
            decision.roles.insert(key.clone(), Role::Primary);
        }
        None => {
            if election.primary.is_none() {
                election.primary = preferred.clone();
            }
            election.failures = election.failures.saturating_add(1);
            if settings.mode == FailoverMode::Auto && election.failures >= settings.after {
                decision.action = Some(Action::Promote);
            }
        }
    }

    // Every other primary is fenced.
    if settings.fence {
        for key in members {
            if decision.roles.get(key) == Some(&Role::Fenced)
                && observed(key).is_some_and(|seen| !seen.read_only)
            {
                decision.fence.push(key.clone());
            }
        }
    }

    // Failback: the preferred primary streams from the current one and has caught up.
    let caught_up = match (&preferred, &election.primary) {
        (Some(preferred), Some(primary)) if preferred != primary && decision.action.is_none() => {
            observed(preferred).is_some_and(|seen| {
                seen.standby
                    && seen.streaming()
                    && match (seen.replayed, election.position) {
                        (Some(replayed), Some(position)) => {
                            position.saturating_sub(replayed) <= FAILBACK_SLACK
                        }
                        _ => false,
                    }
            }) && decision.roles.get(primary) == Some(&Role::Primary)
        }
        _ => false,
    };
    if caught_up && settings.failback == FailbackMode::Auto {
        election.failback_streak = election.failback_streak.saturating_add(1);
        if election.failback_streak >= rise.max(1) {
            decision.action = preferred.map(Action::Switchover);
        }
    } else {
        election.failback_streak = 0;
    }
    decision
}

/// The replica to promote: answering, in recovery, the most WAL received (then replayed, then
/// the configured order). `Err` explains why none may be promoted.
///
/// # Errors
///
/// When a replica still streams from the primary, can't be inspected, or none qualifies.
pub fn candidate(
    settings: &FailoverSettings,
    members: &[String],
    election: &Election,
    probes: &BTreeMap<String, Probe>,
) -> Result<String, String> {
    let replicas: Vec<(&String, &Observed)> = members
        .iter()
        .filter_map(|key| {
            probes
                .get(key)
                .and_then(|probe| probe.as_ref().ok())
                .filter(|seen| seen.standby)
                .map(|seen| (key, seen))
        })
        .collect();
    if let Some((key, _)) = replicas.iter().find(|(_, seen)| seen.streaming()) {
        return Err(format!(
            "{key} still streams from the primary, so the primary is alive but unreachable from \
             here; not promoting"
        ));
    }
    if let Some((key, _)) = replicas
        .iter()
        .find(|(_, seen)| seen.receiver.as_deref() == Some("hidden"))
    {
        return Err(format!(
            "the cluster role can't read pg_stat_wal_receiver on {key}; give it pg_read_all_stats \
             (or set TENANCY_CLUSTER_USERNAME)"
        ));
    }
    let order = |key: &str| {
        members
            .iter()
            .position(|member| member == key)
            .unwrap_or(usize::MAX)
    };
    let best = replicas.iter().max_by(|(a, seen_a), (b, seen_b)| {
        seen_a
            .position
            .cmp(&seen_b.position)
            .then_with(|| seen_a.replayed.cmp(&seen_b.replayed))
            .then_with(|| order(b).cmp(&order(a)))
    });
    let Some((key, seen)) = best else {
        return Err("no replica answered, nothing to promote".into());
    };
    if let (Some(max), Some(last), Some(received)) =
        (settings.max_data_loss, election.position, seen.position)
    {
        let missing = last.saturating_sub(received);
        if missing > max {
            return Err(format!(
                "the best replica, {key}, is {missing} bytes behind the last position seen on the \
                 primary (TENANCY_FAILOVER_MAX_DATA_LOSS is {max}); not promoting"
            ));
        }
    }
    Ok((*key).clone())
}

/// `host` or `host:port` as `host:port`, lowercase.
#[must_use]
pub fn normalize(address: &str, default_port: u16) -> String {
    let address = address.trim().to_ascii_lowercase();
    let has_port = if let Some(rest) = address.strip_prefix('[') {
        rest.contains("]:")
    } else {
        address.matches(':').count() == 1
    };
    if has_port {
        address
    } else {
        format!("{address}:{default_port}")
    }
}

/// The `host:port` a config's source connects to, when it is a PostgreSQL server on TCP.
#[must_use]
pub fn source_address(config: &ConnectionConfig) -> Option<String> {
    match &config.source {
        Source::Url(url) => {
            let parsed = url::Url::parse(url).ok()?;
            if !matches!(parsed.scheme(), "postgres" | "postgresql") {
                return None;
            }
            let host = parsed.host_str().filter(|host| !host.is_empty())?;
            Some(normalize(
                &format!("{}:{}", host, parsed.port().unwrap_or(5432)),
                5432,
            ))
        }
        #[cfg(feature = "postgres")]
        Source::Postgres(options) => (!options.host.is_empty())
            .then(|| normalize(&format!("{}:{}", options.host, options.port), 5432)),
        #[allow(unreachable_patterns)]
        _ => None,
    }
}

/// The port of a `host:port` key (5432 without one).
#[must_use]
pub fn port_of_key(address: &str) -> u16 {
    address
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok())
        .unwrap_or(5432)
}

/// `config` connecting to `address` with the cluster role, one connection, `timeout`.
fn admin_config(
    base: &ConnectionConfig,
    settings: &FailoverSettings,
    address: &str,
    timeout: Duration,
) -> Result<ConnectionConfig, TenancyError> {
    let mut config = base.clone();
    config.init_sql = Vec::new();
    config.max_connections = 1;
    config.read = None;
    config.write = None;
    config.sticky = false;
    config = config.acquire_timeout(timeout);
    let (host, port) = match address.rsplit_once(':') {
        Some((host, port)) => (
            host.trim_start_matches('[')
                .trim_end_matches(']')
                .to_owned(),
            port.parse::<u16>().unwrap_or(5432),
        ),
        None => (address.to_owned(), 5432),
    };
    config.source = match config.source {
        Source::Url(url) => {
            let mut parsed = url::Url::parse(&url).map_err(|_| {
                TenancyError::Config("the template database URL can't be parsed".into())
            })?;
            let bad = |_| TenancyError::Config(format!("`{address}` isn't a valid server"));
            parsed.set_host(Some(&host)).map_err(bad)?;
            parsed
                .set_port(Some(port))
                .map_err(|()| TenancyError::Config(format!("`{address}` isn't a valid server")))?;
            if let Some(username) = &settings.username {
                parsed.set_username(username).map_err(|()| {
                    TenancyError::Config("TENANCY_CLUSTER_USERNAME is invalid".into())
                })?;
                parsed
                    .set_password(settings.password.as_deref())
                    .map_err(|()| {
                        TenancyError::Config("TENANCY_CLUSTER_PASSWORD is invalid".into())
                    })?;
            }
            Source::Url(parsed.to_string())
        }
        #[cfg(feature = "postgres")]
        Source::Postgres(mut options) => {
            options.host = host;
            options.port = port;
            options.socket = None;
            if let Some(username) = &settings.username {
                options.username.clone_from(username);
                options.password.clone_from(&settings.password);
            }
            Source::Postgres(options)
        }
        #[allow(unreachable_patterns)]
        other => other,
    };
    Ok(config)
}

const PROBE_SQL: &str = "SELECT pg_is_in_recovery() AS standby, \
    CASE WHEN pg_is_in_recovery() \
         THEN (SELECT received_tli FROM pg_stat_wal_receiver LIMIT 1) \
         ELSE ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int END AS timeline, \
    (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_receive_lsn() - '0/0'::pg_lsn \
          ELSE pg_current_wal_lsn() - '0/0'::pg_lsn END)::bigint AS position, \
    (pg_last_wal_replay_lsn() - '0/0'::pg_lsn)::bigint AS replayed, \
    (SELECT pid FROM pg_stat_wal_receiver LIMIT 1) AS receiver_pid, \
    (SELECT status FROM pg_stat_wal_receiver LIMIT 1)::text AS receiver, \
    current_setting('default_transaction_read_only') = 'on' AS read_only, \
    (SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming')::int AS senders, \
    current_setting('synchronous_standby_names') AS sync_names, \
    (SELECT string_agg(name, ',' ORDER BY name) FROM pg_settings WHERE pending_restart) AS pending_restart";

async fn probe(config: &ConnectionConfig, timeout: Duration) -> Probe {
    let connection = laravel::db::manager()
        .connect(config.clone())
        .map_err(|error| error.to_string())?;
    let outcome = tokio::time::timeout(timeout, connection.query(PROBE_SQL).select_one()).await;
    connection.close().await;
    let row = match outcome {
        Err(_) => return Err(format!("no answer within {:.1}s", timeout.as_secs_f64())),
        Ok(Err(error)) => return Err(error.to_string()),
        Ok(Ok(None)) => return Err("the check returned nothing".into()),
        Ok(Ok(Some(row))) => row,
    };
    let get_u64 = |column: &str| {
        row.try_get::<Option<i64>>(column)
            .ok()
            .flatten()
            .and_then(|value| u64::try_from(value).ok())
    };
    let pid = row.try_get::<Option<i32>>("receiver_pid").ok().flatten();
    let status = row.try_get::<Option<String>>("receiver").ok().flatten();
    let receiver = match (pid, status) {
        (_, Some(status)) => Some(status),
        // The receiver exists but the role may only see its pid.
        (Some(_), None) => Some("hidden".to_owned()),
        (None, None) => None,
    };
    Ok(Observed {
        standby: row
            .try_get::<bool>("standby")
            .map_err(|error| error.to_string())?,
        timeline: row
            .try_get::<Option<i32>>("timeline")
            .ok()
            .flatten()
            .and_then(|value| u32::try_from(value).ok()),
        position: get_u64("position"),
        replayed: get_u64("replayed"),
        receiver,
        read_only: row.try_get::<bool>("read_only").unwrap_or(false),
        senders: row
            .try_get::<Option<i32>>("senders")
            .ok()
            .flatten()
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or(0),
        sync_names: row
            .try_get::<Option<String>>("sync_names")
            .ok()
            .flatten()
            .unwrap_or_default(),
        pending_restart: row
            .try_get::<Option<String>>("pending_restart")
            .ok()
            .flatten()
            .map(|list| list.split(',').map(str::to_owned).collect())
            .unwrap_or_default(),
    })
}

async fn run(config: &ConnectionConfig, sql: String, timeout: Duration) -> Result<(), String> {
    let connection = laravel::db::manager()
        .connect(config.clone())
        .map_err(|error| error.to_string())?;
    let outcome = tokio::time::timeout(timeout, connection.query(trusted(sql)).unprepared()).await;
    connection.close().await;
    match outcome {
        Err(_) => Err(format!("no answer within {:.1}s", timeout.as_secs_f64())),
        Ok(Err(error)) => Err(error.to_string()),
        Ok(Ok(_)) => Ok(()),
    }
}

async fn select_text(
    config: &ConnectionConfig,
    sql: &'static str,
    column: &str,
    timeout: Duration,
) -> Result<Option<String>, String> {
    let connection = laravel::db::manager()
        .connect(config.clone())
        .map_err(|error| error.to_string())?;
    let outcome = tokio::time::timeout(timeout, connection.query(sql).select_one()).await;
    connection.close().await;
    match outcome {
        Err(_) => Err(format!("no answer within {:.1}s", timeout.as_secs_f64())),
        Ok(Err(error)) => Err(error.to_string()),
        Ok(Ok(row)) => Ok(row.and_then(|row| row.try_get::<Option<String>>(column).ok().flatten())),
    }
}

/// A SQL string literal.
pub(crate) fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// `conninfo` (libpq `key=value` pairs) pointed at `host` and `port`.
#[must_use]
pub fn repoint_conninfo(conninfo: &str, host: &str, port: u16) -> String {
    let mut pairs: Vec<(String, String)> = Vec::new();
    let mut chars = conninfo.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut key = String::new();
        while let Some(&c) = chars.peek() {
            if c == '=' || c.is_whitespace() {
                break;
            }
            key.push(c);
            chars.next();
        }
        if key.is_empty() {
            break;
        }
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        if chars.peek() == Some(&'=') {
            chars.next();
        }
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut value = String::new();
        if chars.peek() == Some(&'\'') {
            chars.next();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => {
                        if let Some(next) = chars.next() {
                            value.push(next);
                        }
                    }
                    '\'' => break,
                    c => value.push(c),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c.is_whitespace() {
                    break;
                }
                value.push(c);
                chars.next();
            }
        }
        pairs.push((key, value));
    }
    pairs.retain(|(key, _)| !matches!(key.as_str(), "host" | "hostaddr" | "port"));
    pairs.insert(0, ("port".into(), port.to_string()));
    pairs.insert(0, ("host".into(), host.to_owned()));
    pairs
        .iter()
        .map(|(key, value)| {
            format!(
                "{key}='{}'",
                value.replace('\\', "\\\\").replace('\'', "\\'")
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(hex) = value.get(i + 1..i + 3)
            && let Ok(byte) = u8::from_str_radix(hex, 16)
        {
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

fn truncate(text: &str) -> String {
    if text.chars().count() <= 300 {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(300).collect();
    out.push('…');
    out
}

/// How [`Cluster::rejoin`] brings an old primary back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Rejoin {
    /// `pg_rewind`, falling back to a fresh copy when the WAL it needs is gone.
    Auto,
    /// `pg_rewind` only.
    Rewind,
    /// A fresh copy (`pg_basebackup`) only.
    Clone,
}

/// The PostgreSQL server on this host, for [`Cluster::rejoin`] and [`Cluster::tend`].
#[derive(Debug, Clone)]
pub struct LocalServer {
    /// Its data directory.
    pub data_dir: PathBuf,
    /// Where `pg_ctl`, `pg_rewind` and `pg_basebackup` are (`None`: `PATH`).
    pub bindir: Option<PathBuf>,
    /// The log file it is started with (`None`: `<data-dir>-rejoin.log` next to it).
    pub log: Option<PathBuf>,
}

fn output_text(out: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
    .trim()
    .to_owned()
}

impl LocalServer {
    fn bin(&self, name: &str) -> PathBuf {
        self.bindir
            .as_ref()
            .map_or_else(|| PathBuf::from(name), |dir| dir.join(name))
    }

    fn pg_ctl(&self, args: &[&str]) -> Result<std::process::Output, String> {
        Command::new(self.bin("pg_ctl"))
            .arg("-D")
            .arg(&self.data_dir)
            .args(args)
            .output()
            .map_err(|error| format!("pg_ctl couldn't run: {error}"))
    }

    /// Whether the server is running.
    #[must_use]
    pub fn running(&self) -> bool {
        self.pg_ctl(&["status"])
            .is_ok_and(|out| out.status.success())
    }

    /// Whether it is set up to start as a replica (`standby.signal`).
    #[must_use]
    pub fn is_replica(&self) -> bool {
        self.data_dir.join("standby.signal").exists()
    }

    fn log_file(&self) -> PathBuf {
        self.log.clone().unwrap_or_else(|| {
            let name = self.data_dir.file_name().map_or_else(
                || "postgres".to_owned(),
                |name| name.to_string_lossy().into_owned(),
            );
            self.data_dir
                .parent()
                .unwrap_or(&self.data_dir)
                .join(format!("{name}-rejoin.log"))
        })
    }

    /// Start it and wait until it accepts connections.
    ///
    /// # Errors
    ///
    /// When `pg_ctl start` fails.
    pub fn start(&self) -> Result<(), String> {
        let log = self.log_file();
        let log = log.to_string_lossy().into_owned();
        let out = self.pg_ctl(&["-l", &log, "-w", "-t", "120", "start"])?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!("pg_ctl start failed: {}", output_text(&out)))
        }
    }

    fn stop(&self) -> Result<(), String> {
        let out = self.pg_ctl(&["-m", "fast", "-w", "-t", "120", "stop"])?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!("pg_ctl stop failed: {}", output_text(&out)))
        }
    }

    fn restart(&self) -> Result<(), String> {
        let log = self.log_file();
        let log = log.to_string_lossy().into_owned();
        let out = self.pg_ctl(&["-m", "fast", "-l", &log, "-w", "-t", "120", "restart"])?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!("pg_ctl restart failed: {}", output_text(&out)))
        }
    }
}

/// What [`Cluster::configure`] learned from the application's configuration.
#[derive(Clone)]
struct Layout {
    /// The template connection (primary-only), for admin connections to the servers.
    base: ConnectionConfig,
    /// Servers, preferred primary first.
    members: Vec<String>,
    /// The template connection's own server.
    template_address: Option<String>,
    /// Connections pointed at the elected primary.
    managed: Vec<String>,
}

/// The cluster of one [`Tenancy`]: its servers, their roles and the elected primary.
pub struct Cluster {
    settings: FailoverSettings,
    replica_settings: ReplicaSettings,
    maintenance_database: String,
    layout: OnceLock<Option<Layout>>,
    statuses: Mutex<BTreeMap<String, MemberStatus>>,
    election: Mutex<Election>,
    /// The original configs of the connections pointed at the primary.
    originals: Mutex<HashMap<String, ConnectionConfig>>,
    /// The primary the managed connections point at.
    applied: Mutex<Option<String>>,
    warned_unshared: std::sync::atomic::AtomicBool,
    /// The primary this process last reported, for [`PrimaryChanged`](crate::events::PrimaryChanged).
    observed: Mutex<Option<String>>,
    /// Events of actions taken under a lock, dispatched once the lock is released.
    pending: Mutex<Vec<Happened>>,
    promotions: std::sync::atomic::AtomicU64,
    switchovers: std::sync::atomic::AtomicU64,
    fences: std::sync::atomic::AtomicU64,
}

/// An event waiting for [`Cluster::flush_events`].
#[derive(Debug)]
enum Happened {
    Promoted(crate::events::PrimaryPromoted),
    SwitchedOver(crate::events::PrimarySwitchedOver),
    Fenced(crate::events::ServerFenced),
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("mode", &self.settings.mode)
            .field("primary", &self.primary())
            .finish_non_exhaustive()
    }
}

const ELECTION_TTL: Duration = Duration::from_secs(10 * 365 * 24 * 3600);

impl Cluster {
    /// A cluster with the replica settings (and their failover settings).
    #[must_use]
    pub fn new(replica_settings: ReplicaSettings, maintenance_database: impl Into<String>) -> Self {
        Self {
            settings: replica_settings.failover.clone(),
            replica_settings,
            maintenance_database: maintenance_database.into(),
            layout: OnceLock::new(),
            statuses: Mutex::new(BTreeMap::new()),
            election: Mutex::new(Election::default()),
            originals: Mutex::new(HashMap::new()),
            applied: Mutex::new(None),
            warned_unshared: std::sync::atomic::AtomicBool::new(false),
            observed: Mutex::new(None),
            pending: Mutex::new(Vec::new()),
            promotions: std::sync::atomic::AtomicU64::new(0),
            switchovers: std::sync::atomic::AtomicU64::new(0),
            fences: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// What this process did to the cluster since it started.
    #[must_use]
    pub fn counters(&self) -> crate::metrics::FailoverCounters {
        use std::sync::atomic::Ordering::Relaxed;
        crate::metrics::FailoverCounters {
            promotions: self.promotions.load(Relaxed),
            switchovers: self.switchovers.load(Relaxed),
            fences: self.fences.load(Relaxed),
        }
    }

    fn happened(&self, event: Happened) {
        use std::sync::atomic::Ordering::Relaxed;
        match &event {
            Happened::Promoted(_) => self.promotions.fetch_add(1, Relaxed),
            Happened::SwitchedOver(_) => self.switchovers.fetch_add(1, Relaxed),
            Happened::Fenced(_) => self.fences.fetch_add(1, Relaxed),
        };
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
    }

    /// Dispatch what happened since the last call, plus [`PrimaryChanged`] when the primary this
    /// process uses changed. Runs with no lock held, so listeners can't stall a failover.
    ///
    /// [`PrimaryChanged`]: crate::events::PrimaryChanged
    async fn flush_events(&self) {
        let changed = {
            let current = self.primary();
            let mut observed = self.observed.lock().unwrap_or_else(PoisonError::into_inner);
            let changed = match (observed.as_ref(), current.as_ref()) {
                (Some(previous), Some(primary)) if previous != primary => {
                    Some(crate::events::PrimaryChanged {
                        previous: previous.clone(),
                        primary: primary.clone(),
                    })
                }
                _ => None,
            };
            if current.is_some() {
                *observed = current;
            }
            changed
        };
        let pending =
            std::mem::take(&mut *self.pending.lock().unwrap_or_else(PoisonError::into_inner));
        for event in pending {
            match event {
                Happened::Promoted(event) => crate::events::notify(event).await,
                Happened::SwitchedOver(event) => crate::events::notify(event).await,
                Happened::Fenced(event) => crate::events::notify(event).await,
            }
        }
        if let Some(event) = changed {
            crate::events::notify(event).await;
        }
    }

    /// The failover settings.
    #[must_use]
    pub fn settings(&self) -> &FailoverSettings {
        &self.settings
    }

    /// Learn the servers and connections from the application's configuration. Runs once; later
    /// calls do nothing. Without a PostgreSQL template on TCP there is no cluster.
    pub fn configure(&self, tenancy: &Tenancy) {
        self.layout.get_or_init(|| {
            let template = tenancy
                .config()
                .database
                .template_connection
                .clone()
                .unwrap_or_else(|| tenancy.central_connection());
            let base = laravel::config()
                .section::<Database>()
                .connections
                .get(&template)
                .cloned()?;
            if dialect(&base).ok()? != Dialect::Postgres {
                if self.settings.mode != FailoverMode::Off {
                    tracing::warn!(
                        "TENANCY_FAILOVER is for PostgreSQL; the template isn't, so it is off"
                    );
                }
                return None;
            }
            let template_address = source_address(&base);
            let preferred = self
                .settings
                .primary_host
                .as_deref()
                .map(|host| normalize(host, 5432))
                .or_else(|| template_address.clone())?;
            let default_port = port_of_key(&preferred);
            let base = with_database(base, &self.maintenance_database).ok()?;
            let mut members = vec![preferred];
            for entry in &self.replica_settings.read_hosts {
                if let Some(replica) = crate::replicas::Replica::parse(entry) {
                    let key = normalize(replica.key(), default_port);
                    if !members.contains(&key) {
                        members.push(key);
                    }
                }
            }
            let mut managed = vec![tenancy.central_connection(), template];
            managed.extend(self.settings.connections.iter().cloned());
            managed.dedup();
            Some(Layout {
                base,
                members,
                template_address,
                managed,
            })
        });
    }

    fn layout(&self) -> Option<&Layout> {
        self.layout.get().and_then(Option::as_ref)
    }

    /// The servers, preferred primary first (empty before [`configure`](Self::configure)).
    #[must_use]
    pub fn members(&self) -> Vec<String> {
        self.layout()
            .map(|layout| layout.members.clone())
            .unwrap_or_default()
    }

    /// Whether `address` (`host` or `host:port`) is one of the servers.
    #[must_use]
    pub fn is_member(&self, address: &str) -> bool {
        self.layout()
            .is_some_and(|layout| layout.members.contains(&normalize(address, 5432)))
    }

    /// The elected primary, as `host:port`.
    #[must_use]
    pub fn primary(&self) -> Option<String> {
        self.lock_election().primary.clone()
    }

    /// The election as this process knows it.
    #[must_use]
    pub fn election(&self) -> Election {
        self.lock_election().clone()
    }

    /// The last status of every server.
    #[must_use]
    pub fn statuses(&self) -> Vec<MemberStatus> {
        let statuses = self.lock_statuses();
        self.members()
            .iter()
            .filter_map(|key| statuses.get(key).cloned())
            .collect()
    }

    /// Whether the primary answered its last check: `None` before the first.
    #[must_use]
    pub fn primary_reachable(&self) -> Option<bool> {
        let primary = self.primary().or_else(|| self.members().first().cloned())?;
        self.lock_statuses()
            .get(&primary)
            .map(|status| status.role != Role::Down)
    }

    /// Whether failover routing is on and the writes go somewhere other than the template's
    /// server: the elected primary's address.
    #[must_use]
    pub fn redirect_address(&self) -> Option<String> {
        if self.settings.mode == FailoverMode::Off {
            return None;
        }
        let layout = self.layout()?;
        let primary = self.primary()?;
        (layout.template_address.as_ref() != Some(&primary)).then_some(primary)
    }

    /// Point `config` (a copy of the template, or a connection on one of the servers) at the
    /// elected primary, when failover routing moved it.
    #[must_use]
    pub fn redirect(&self, config: ConnectionConfig) -> ConnectionConfig {
        if self.settings.mode == FailoverMode::Off {
            return config;
        }
        let Some(primary) = self.primary() else {
            return config;
        };
        match source_address(&config) {
            Some(address) if address != primary && self.is_member(&address) => {
                config.write(Endpoint::hosts([primary]))
            }
            _ => config,
        }
    }

    /// The servers tenants without their own replica list read from: every replica that isn't
    /// the primary or fenced. `None` when failover routing is off.
    #[must_use]
    pub fn read_members(&self) -> Option<Vec<String>> {
        if self.settings.mode == FailoverMode::Off {
            return None;
        }
        let primary = self.primary();
        let statuses = self.lock_statuses();
        Some(
            self.members()
                .into_iter()
                .filter(|key| Some(key) != primary.as_ref())
                .filter(|key| {
                    statuses
                        .get(key)
                        .is_none_or(|status| status.role != Role::Fenced)
                })
                .collect(),
        )
    }

    /// A key in the shared cache store, namespaced by the preferred primary, so two clusters
    /// sharing a store don't mix. Credentials never appear in it.
    fn shared_key(&self, name: &str) -> String {
        let cluster = self.members().first().cloned().unwrap_or_default();
        format!("tenancy:cluster:{cluster}:{name}")
    }

    fn lock_election(&self) -> std::sync::MutexGuard<'_, Election> {
        self.election.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_statuses(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, MemberStatus>> {
        self.statuses.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn admin(&self, address: &str) -> Result<ConnectionConfig, String> {
        let layout = self.layout().ok_or("the cluster isn't configured")?;
        admin_config(
            &layout.base,
            &self.settings,
            address,
            self.replica_settings.check_timeout,
        )
        .map_err(|error| error.to_string())
    }

    async fn probe_all(&self) -> BTreeMap<String, Probe> {
        let members = self.members();
        let timeout = self.replica_settings.check_timeout;
        let probes = futures::future::join_all(members.iter().map(|key| async move {
            let outcome = match self.admin(key) {
                Ok(config) => probe(&config, timeout).await,
                Err(error) => Err(error),
            };
            (key.clone(), outcome.map_err(|error| truncate(&error)))
        }))
        .await;
        probes.into_iter().collect()
    }

    /// Check every server, decide the primary, fence, promote or switch back as the settings
    /// say, and point the managed connections at the primary. `shared` coordinates processes.
    pub(crate) async fn refresh(&self, shared: Option<&laravel::cache::Repository>, force: bool) {
        self.refresh_locked_parts(shared, force).await;
        self.flush_events().await;
    }

    async fn refresh_locked_parts(&self, shared: Option<&laravel::cache::Repository>, force: bool) {
        if self.layout().is_none() {
            return;
        }
        if let Some(store) = shared {
            if let Ok(Some(election)) = store.get::<Election>(&self.shared_key("election")).await {
                *self.lock_election() = election;
            }
            // While the primary is failing every process checks, so the failover isn't held up
            // by one process's interval.
            if !force && !self.is_failing() {
                let lock = store.lock(
                    &self.shared_key("check"),
                    self.replica_settings
                        .check_interval
                        .max(Duration::from_millis(100)),
                );
                if let Ok(false) = lock.acquire().await {
                    // Another process checks this interval: take its view.
                    let mut statuses = BTreeMap::new();
                    for key in self.members() {
                        if let Ok(Some(status)) = store
                            .get::<MemberStatus>(&self.shared_key(&format!("server:{key}")))
                            .await
                        {
                            statuses.insert(key, status);
                        }
                    }
                    if !statuses.is_empty() {
                        *self.lock_statuses() = statuses;
                        self.apply();
                        return;
                    }
                }
            }
        }
        let probes = self.probe_all().await;
        let decision = {
            let mut election = self.lock_election();
            decide(
                &self.settings,
                self.replica_settings.rise,
                &self.members(),
                &mut election,
                &probes,
            )
        };
        self.record(&probes, &decision, shared).await;
        for key in &decision.fence {
            self.fence(key).await;
        }
        match decision.action {
            Some(Action::Promote) => {
                if let Err(error) = self.promote(shared).await {
                    tracing::error!(%error, "automatic failover didn't promote a replica");
                    self.note_error(&error);
                }
            }
            Some(Action::Switchover(target)) => {
                if let Err(error) = self.switchover(shared, Some(&target)).await {
                    tracing::error!(%error, "automatic failback didn't switch the primary back");
                }
            }
            None => {}
        }
        self.manage_sync(&probes).await;
        if let Some(store) = shared
            && let Err(error) = store
                .put(&self.shared_key("election"), &self.election(), ELECTION_TTL)
                .await
        {
            tracing::warn!(%error, "the cluster state couldn't be shared");
        }
        self.apply();
    }

    /// Whether the primary is failing: it missed its last check, or no primary answered.
    #[must_use]
    pub fn is_failing(&self) -> bool {
        self.lock_election().failures > 0 || self.primary_reachable() == Some(false)
    }

    /// Keep `synchronous_standby_names` on the primary as `TENANCY_FAILOVER_SYNC` says: `ANY 1
    /// (*)` while a replica streams (or always, when strict), empty otherwise.
    async fn manage_sync(&self, probes: &BTreeMap<String, Probe>) {
        let sync = self.settings.sync;
        if sync == crate::config::SyncMode::Off {
            return;
        }
        let Some(primary) = self.primary() else {
            return;
        };
        let Some(Ok(seen)) = probes.get(&primary) else {
            return;
        };
        if seen.standby {
            return;
        }
        let desired = if sync == crate::config::SyncMode::Strict || seen.senders > 0 {
            "ANY 1 (*)"
        } else {
            ""
        };
        if seen.sync_names.trim() == desired {
            return;
        }
        let outcome = async {
            let config = self.admin(&primary)?;
            run(
                &config,
                format!(
                    "ALTER SYSTEM SET synchronous_standby_names = {}",
                    literal(desired)
                ),
                self.settings.timeout,
            )
            .await?;
            run(
                &config,
                "SELECT pg_reload_conf()".into(),
                self.settings.timeout,
            )
            .await
        }
        .await;
        match outcome {
            Ok(()) if desired.is_empty() => tracing::warn!(
                primary = %primary,
                "no replica streams: commits no longer wait for one until a replica is back"
            ),
            Ok(()) => {
                tracing::info!(primary = %primary, "commits wait for a replica (synchronous)")
            }
            Err(error) => {
                tracing::error!(primary = %primary, %error, "couldn't set synchronous replication");
            }
        }
    }

    fn note_error(&self, error: &str) {
        let Some(primary) = self.primary() else {
            return;
        };
        if let Some(status) = self.lock_statuses().get_mut(&primary) {
            status.error = Some(truncate(error));
        }
    }

    async fn record(
        &self,
        probes: &BTreeMap<String, Probe>,
        decision: &Decision,
        shared: Option<&laravel::cache::Repository>,
    ) {
        let checked_at_ms = now_ms();
        let mut fresh = Vec::new();
        {
            let mut statuses = self.lock_statuses();
            for (key, probe) in probes {
                let role = decision.roles.get(key).copied().unwrap_or(Role::Down);
                let previous_failures = statuses.get(key).map_or(0, |status| status.failures);
                let status = match probe {
                    Ok(seen) => MemberStatus {
                        server: key.clone(),
                        role,
                        timeline: seen.timeline,
                        position: seen.position,
                        replayed: seen.replayed,
                        receiver: seen.receiver.clone(),
                        read_only: seen.read_only,
                        sync_names: seen.sync_names.clone(),
                        pending_restart: seen.pending_restart.clone(),
                        failures: 0,
                        checked_at_ms,
                        error: (role == Role::Fenced).then(|| {
                            "a primary that lost the election: rejoin it with tenants:cluster:rejoin"
                                .to_owned()
                        }),
                    },
                    Err(error) => MemberStatus {
                        server: key.clone(),
                        role: Role::Down,
                        timeline: None,
                        position: None,
                        replayed: None,
                        receiver: None,
                        read_only: false,
                        sync_names: String::new(),
                        pending_restart: Vec::new(),
                        failures: previous_failures.saturating_add(1),
                        checked_at_ms,
                        error: Some(error.clone()),
                    },
                };
                if statuses.get(key).map(|previous| previous.role) != Some(status.role) {
                    tracing::info!(server = %key, role = status.role.label(), "cluster server role");
                }
                statuses.insert(key.clone(), status.clone());
                fresh.push(status);
            }
        }
        if let Some(store) = shared {
            let ttl = (self.replica_settings.check_interval * 10).max(Duration::from_secs(60));
            for status in fresh {
                let _ = store
                    .put(
                        &self.shared_key(&format!("server:{}", status.server)),
                        &status,
                        ttl,
                    )
                    .await;
            }
        }
    }

    async fn fence(&self, key: &str) {
        let config = match self.admin(key) {
            Ok(config) => config,
            Err(error) => {
                tracing::error!(server = key, %error, "couldn't fence a stale primary");
                return;
            }
        };
        let timeout = self.settings.timeout;
        let outcome = async {
            run(
                &config,
                "ALTER SYSTEM SET default_transaction_read_only = on".into(),
                timeout,
            )
            .await?;
            run(&config, "SELECT pg_reload_conf()".into(), timeout).await?;
            run(
                &config,
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()"
                    .into(),
                timeout,
            )
            .await
        }
        .await;
        match outcome {
            Ok(()) => {
                tracing::warn!(
                    server = key,
                    "fenced a primary that lost the election (read-only)"
                );
                self.happened(Happened::Fenced(crate::events::ServerFenced {
                    server: key.to_owned(),
                }));
            }
            Err(error) => tracing::error!(server = key, %error, "couldn't fence a stale primary"),
        }
    }

    async fn unfence(&self, key: &str) -> Result<(), String> {
        let config = self.admin(key)?;
        run(
            &config,
            "ALTER SYSTEM RESET default_transaction_read_only".into(),
            self.settings.timeout,
        )
        .await?;
        run(
            &config,
            "SELECT pg_reload_conf()".into(),
            self.settings.timeout,
        )
        .await
    }

    fn unshared_refusal(&self) -> String {
        if !self
            .warned_unshared
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            tracing::error!(
                "TENANCY_FAILOVER=auto needs a central cache store shared between processes \
                 (TENANCY_CENTRAL_CACHE_STORE=redis or database) so only one process promotes"
            );
        }
        "no shared central cache store: promotion needs one so only one process promotes".into()
    }

    /// Promote the best replica, if the primary is still down when re-checked under the lock.
    async fn promote(&self, shared: Option<&laravel::cache::Repository>) -> Result<(), String> {
        let Some(store) = shared else {
            return Err(self.unshared_refusal());
        };
        let lock = store.lock(&self.shared_key("promote"), self.settings.timeout * 3);
        if !lock.acquire().await.map_err(|error| error.to_string())? {
            return Ok(());
        }
        let result = self.promote_locked(store).await;
        let _ = lock.release().await;
        result
    }

    async fn promote_locked(&self, store: &laravel::cache::Repository) -> Result<(), String> {
        // Another process may have promoted while this one waited.
        if let Ok(Some(election)) = store.get::<Election>(&self.shared_key("election")).await {
            *self.lock_election() = election;
        }
        let members = self.members();
        let probes = self.probe_all().await;
        let mut election = self.election();
        let failures = election.failures;
        let recheck = decide(
            &FailoverSettings {
                mode: FailoverMode::Follow,
                ..self.settings.clone()
            },
            self.replica_settings.rise,
            &members,
            &mut election,
            &probes,
        );
        if recheck.roles.values().any(|role| *role == Role::Primary) {
            *self.lock_election() = election;
            return Ok(());
        }
        election.failures = failures;
        let target = candidate(&self.settings, &members, &election, &probes)?;
        let old = election.primary.clone().unwrap_or_default();
        self.promote_server(&target).await?;
        let reason = format!("{old} failed {failures} checks in a row; promoted {target}");
        self.after_promotion(store, &target, &old, reason.clone())
            .await?;
        self.happened(Happened::Promoted(crate::events::PrimaryPromoted {
            previous: (!old.is_empty()).then_some(old),
            primary: target,
            reason,
        }));
        Ok(())
    }

    /// Wait for `target` to replay what it received, then promote it.
    async fn promote_server(&self, target: &str) -> Result<(), String> {
        let config = self.admin(target)?;
        let deadline = Instant::now() + self.settings.timeout;
        loop {
            let seen = probe(&config, self.replica_settings.check_timeout).await?;
            if !seen.standby {
                return Ok(());
            }
            if seen.replayed >= seen.position || Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let seconds = self.settings.timeout.as_secs().max(1);
        let connection = laravel::db::manager()
            .connect(config.clone().acquire_timeout(self.settings.timeout))
            .map_err(|error| error.to_string())?;
        let promoted = connection
            .query(trusted(format!(
                "SELECT pg_promote(true, {seconds}) AS promoted"
            )))
            .select_one()
            .await;
        connection.close().await;
        let promoted = promoted
            .map_err(|error| error.to_string())?
            .and_then(|row| row.try_get::<bool>("promoted").ok())
            .unwrap_or(false);
        if !promoted {
            return Err(format!(
                "{target} didn't finish promoting within {seconds}s"
            ));
        }
        // A server fenced before it was rewound carries the setting; a primary must take writes.
        let seen = probe(&config, self.replica_settings.check_timeout).await?;
        if seen.read_only {
            self.unfence(target).await?;
        }
        Ok(())
    }

    async fn after_promotion(
        &self,
        store: &laravel::cache::Repository,
        target: &str,
        old: &str,
        reason: String,
    ) -> Result<(), String> {
        let config = self.admin(target)?;
        let seen = probe(&config, self.replica_settings.check_timeout).await?;
        let election = Election {
            primary: Some(target.to_owned()),
            timeline: seen.timeline,
            position: seen.position,
            failures: 0,
            failback_streak: 0,
            changed_at_ms: now_ms(),
            reason: Some(reason.clone()),
        };
        *self.lock_election() = election.clone();
        if let Err(error) = store
            .put(&self.shared_key("election"), &election, ELECTION_TTL)
            .await
        {
            tracing::error!(%error, "the new primary couldn't be shared");
        }
        tracing::warn!(primary = target, %reason, "promoted a new primary");
        if self.settings.repoint_replicas {
            for key in self.members() {
                if key != target
                    && key != old
                    && let Err(error) = self.repoint(&key, target).await
                {
                    tracing::warn!(server = %key, %error, "couldn't point a replica at the new primary");
                }
            }
        }
        // A replica carries the `synchronous_standby_names` of the primary it was cloned or
        // rewound from; settle it now, or the first commits wait for a replica that isn't there.
        let fresh = BTreeMap::from([(
            target.to_owned(),
            probe(&config, self.replica_settings.check_timeout).await,
        )]);
        self.manage_sync(&fresh).await;
        // The statuses are from the check before the promotion: show the new primary as one now
        // (the next check refreshes the rest).
        if let Some(Ok(seen)) = fresh.get(target)
            && let Some(status) = self.lock_statuses().get_mut(target)
        {
            status.role = Role::Primary;
            status.timeline = seen.timeline;
            status.position = seen.position;
            status.receiver = None;
            status.read_only = seen.read_only;
            status.sync_names = seen.sync_names.clone();
            status.checked_at_ms = now_ms();
        }
        self.apply();
        Ok(())
    }

    /// Point replica `key` at `primary`: rewrite its `primary_conninfo` and reload.
    async fn repoint(&self, key: &str, primary: &str) -> Result<(), String> {
        let config = self.admin(key)?;
        let timeout = self.settings.timeout;
        let seen = probe(&config, timeout).await?;
        if !seen.standby {
            return Ok(());
        }
        let current = select_text(
            &config,
            "SELECT current_setting('primary_conninfo') AS conninfo",
            "conninfo",
            timeout,
        )
        .await?
        .unwrap_or_default();
        if current.trim().is_empty() {
            return Err("its primary_conninfo is empty".into());
        }
        let (host, port) = primary
            .rsplit_once(':')
            .map_or((primary, 5432), |(host, port)| {
                (host, port.parse().unwrap_or(5432))
            });
        let next = repoint_conninfo(
            &current,
            host.trim_start_matches('[').trim_end_matches(']'),
            port,
        );
        run(
            &config,
            format!("ALTER SYSTEM SET primary_conninfo = {}", literal(&next)),
            timeout,
        )
        .await?;
        run(&config, "SELECT pg_reload_conf()".into(), timeout).await?;
        tracing::info!(
            server = key,
            primary,
            "pointed a replica at the new primary"
        );
        Ok(())
    }

    /// Switch the primary to `target` (default: the preferred primary) without losing writes:
    /// make the current primary read-only, wait for `target` to replay everything, promote it,
    /// and point the other replicas at it. The old primary stays fenced until it is rejoined.
    ///
    /// # Errors
    ///
    /// When the cluster isn't configured, no shared store coordinates it while other processes
    /// could act, the target isn't a streaming replica, or it doesn't catch up in time (the old
    /// primary is then made writable again).
    pub async fn switchover(
        &self,
        shared: Option<&laravel::cache::Repository>,
        target: Option<&str>,
    ) -> Result<String, String> {
        let members = self.members();
        let target = target
            .map(|target| normalize(target, 5432))
            .or_else(|| members.first().cloned())
            .ok_or("the cluster isn't configured")?;
        if !members.contains(&target) {
            return Err(format!("{target} isn't one of the cluster's servers"));
        }
        let lock =
            shared.map(|store| store.lock(&self.shared_key("promote"), self.settings.timeout * 3));
        if let Some(lock) = &lock
            && !lock.acquire().await.map_err(|error| error.to_string())?
        {
            return Err("another process is promoting or switching over".into());
        }
        let previous = self.primary();
        let result = self.switchover_locked(shared, &target).await;
        if let Some(lock) = &lock {
            let _ = lock.release().await;
        }
        if result.is_ok()
            && let Some(previous) = previous
            && previous != target
        {
            self.happened(Happened::SwitchedOver(crate::events::PrimarySwitchedOver {
                previous,
                primary: target.clone(),
            }));
        }
        self.flush_events().await;
        result.map(|()| target)
    }

    async fn switchover_locked(
        &self,
        shared: Option<&laravel::cache::Repository>,
        target: &str,
    ) -> Result<(), String> {
        let members = self.members();
        let probes = self.probe_all().await;
        let mut election = self.election();
        let decision = decide(
            &FailoverSettings {
                mode: FailoverMode::Follow,
                failback: FailbackMode::Manual,
                ..self.settings.clone()
            },
            self.replica_settings.rise,
            &members,
            &mut election,
            &probes,
        );
        *self.lock_election() = election.clone();
        let old = election
            .primary
            .clone()
            .filter(|primary| decision.roles.get(primary) == Some(&Role::Primary))
            .ok_or("there is no primary to switch from")?;
        if old == target {
            return Err(format!("{target} is already the primary"));
        }
        let seen = probes
            .get(target)
            .and_then(|probe| probe.as_ref().ok())
            .ok_or_else(|| format!("{target} didn't answer"))?;
        if !seen.standby || seen.receiver.as_deref() != Some("streaming") {
            return Err(format!("{target} isn't a replica streaming from {old}"));
        }

        // Stop new writes, then wait for the target to replay everything the old primary wrote.
        let old_config = self.admin(&old)?;
        run(
            &old_config,
            "ALTER SYSTEM SET default_transaction_read_only = on".into(),
            self.settings.timeout,
        )
        .await?;
        run(
            &old_config,
            "SELECT pg_reload_conf()".into(),
            self.settings.timeout,
        )
        .await?;
        let target_config = self.admin(target)?;
        let deadline = Instant::now() + self.settings.timeout;
        let mut last: Option<u64> = None;
        let caught_up = loop {
            let primary = probe(&old_config, self.replica_settings.check_timeout).await;
            let replica = probe(&target_config, self.replica_settings.check_timeout).await;
            if let (Ok(primary), Ok(replica)) = (&primary, &replica) {
                let stable = last.is_some() && last == primary.position;
                if stable && replica.replayed >= primary.position {
                    break true;
                }
                last = primary.position;
            }
            if Instant::now() >= deadline {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        if !caught_up {
            let _ = self.unfence(&old).await;
            return Err(format!(
                "{target} didn't catch up with {old} within {:.0}s; {old} takes writes again",
                self.settings.timeout.as_secs_f64()
            ));
        }
        if let Err(error) = self.promote_server(target).await {
            let _ = self.unfence(&old).await;
            return Err(error);
        }
        let reason = format!("switched over from {old} to {target}");
        match shared {
            Some(store) => self.after_promotion(store, target, &old, reason).await?,
            None => {
                let seen = probe(&target_config, self.replica_settings.check_timeout).await?;
                *self.lock_election() = Election {
                    primary: Some(target.to_owned()),
                    timeline: seen.timeline,
                    position: seen.position,
                    changed_at_ms: now_ms(),
                    reason: Some(reason),
                    ..Election::default()
                };
                if self.settings.repoint_replicas {
                    for key in &members {
                        if key != target && *key != old {
                            let _ = self.repoint(key, target).await;
                        }
                    }
                }
                self.apply();
            }
        }
        // Sessions still on the old primary would only see read-only errors.
        self.fence(&old).await;
        Ok(())
    }

    /// A libpq conninfo for the cluster role on `address` (without the password) and the
    /// password, for `pg_rewind`.
    ///
    /// # Errors
    ///
    /// When the cluster isn't configured or the template's source can't be read.
    pub fn conninfo(&self, address: &str) -> Result<(String, Option<String>), String> {
        let config = self.admin(address)?;
        let quote = |value: &str| format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"));
        let (host, port) = address
            .rsplit_once(':')
            .map_or((address, 5432), |(host, port)| {
                (host, port.parse().unwrap_or(5432))
            });
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let (user, password, database, sslmode) = match &config.source {
            Source::Url(url) => {
                let parsed = url::Url::parse(url).map_err(|error| error.to_string())?;
                let decode = percent_decode;
                let sslmode = parsed
                    .query_pairs()
                    .find(|(key, _)| key == "sslmode")
                    .map(|(_, value)| value.into_owned());
                (
                    decode(parsed.username()),
                    parsed.password().map(decode),
                    parsed.path().trim_start_matches('/').to_owned(),
                    sslmode,
                )
            }
            #[cfg(feature = "postgres")]
            Source::Postgres(options) => (
                options.username.clone(),
                options.password.clone(),
                options
                    .database
                    .clone()
                    .unwrap_or_else(|| self.maintenance_database.clone()),
                None,
            ),
            #[allow(unreachable_patterns)]
            _ => return Err("the template isn't PostgreSQL".into()),
        };
        let mut conninfo = format!(
            "host={} port={port} user={} dbname={}",
            quote(host),
            quote(&user),
            quote(&database)
        );
        if let Some(sslmode) = sslmode {
            conninfo.push_str(&format!(" sslmode={}", quote(&sslmode)));
        }
        Ok((conninfo, password))
    }

    /// Rejoin the server on this host as a replica of `source`: stop it, rewind it (or replace
    /// it with a fresh copy), keep its `postgresql.conf`, `pg_hba.conf` and `pg_ident.conf`, and
    /// start it. Returns the steps taken. Blocking: it runs `pg_ctl`, `pg_rewind` and
    /// `pg_basebackup`.
    ///
    /// # Errors
    ///
    /// When a step fails; a failed copy puts the old data back.
    pub fn rejoin(
        &self,
        local: &LocalServer,
        source: &str,
        method: Rejoin,
    ) -> Result<Vec<String>, String> {
        let (conninfo, password) = self.conninfo(source)?;
        let data = &local.data_dir;
        let mut steps = Vec::new();
        if local.running() {
            steps.push("Stopped the old primary".to_owned());
            local.stop()?;
        }
        // pg_rewind and pg_basebackup copy the source's configuration files; keep this server's.
        let kept: Vec<(&str, Vec<u8>)> = ["postgresql.conf", "pg_hba.conf", "pg_ident.conf"]
            .iter()
            .filter_map(|file| {
                std::fs::read(data.join(file))
                    .ok()
                    .map(|bytes| (*file, bytes))
            })
            .collect();
        let restore = |dir: &std::path::Path| -> Result<(), String> {
            for (file, bytes) in &kept {
                std::fs::write(dir.join(file), bytes).map_err(|error| error.to_string())?;
            }
            Ok(())
        };
        let mut rewound = false;
        if method != Rejoin::Clone {
            let mut rewind = Command::new(local.bin("pg_rewind"));
            rewind
                .arg("--target-pgdata")
                .arg(data)
                .arg(format!("--source-server={conninfo}"))
                .arg("--write-recovery-conf");
            if let Some(password) = &password {
                rewind.env("PGPASSWORD", password);
            }
            let out = rewind
                .output()
                .map_err(|error| format!("pg_rewind couldn't run: {error}"))?;
            restore(data)?;
            if out.status.success() {
                rewound = true;
                steps.push(format!("Rewinding onto {source}: done"));
            } else if method == Rejoin::Rewind {
                return Err(format!("pg_rewind failed: {}", output_text(&out)));
            } else {
                steps.push(format!(
                    "pg_rewind couldn't rewind it (keep more WAL with wal_keep_size to avoid a copy): {}",
                    output_text(&out)
                ));
            }
        }
        if !rewound {
            let name = data.file_name().map_or_else(
                || "data".to_owned(),
                |name| name.to_string_lossy().into_owned(),
            );
            let aside = data.with_file_name(format!("{name}.rejoin-old"));
            let _ = std::fs::remove_dir_all(&aside);
            std::fs::rename(data, &aside).map_err(|error| error.to_string())?;
            let mut backup = Command::new(local.bin("pg_basebackup"));
            backup
                .arg(format!("--dbname={conninfo}"))
                .arg("-D")
                .arg(data)
                .args(["-R", "-X", "stream", "--checkpoint=fast"]);
            if let Some(password) = &password {
                backup.env("PGPASSWORD", password);
            }
            let out = backup
                .output()
                .map_err(|error| format!("pg_basebackup couldn't run: {error}"))?;
            if !out.status.success() {
                let _ = std::fs::remove_dir_all(data);
                let _ = std::fs::rename(&aside, data);
                return Err(format!(
                    "pg_basebackup failed, the old data is back in place: {}",
                    output_text(&out)
                ));
            }
            restore(data)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::set_permissions(data, std::fs::Permissions::from_mode(0o700))
                    .map_err(|error| error.to_string())?;
            }
            std::fs::remove_dir_all(&aside).map_err(|error| error.to_string())?;
            steps.push(format!("Copied {source} with pg_basebackup"));
        }
        local.start()?;
        steps.push("Started it as a replica".to_owned());
        Ok(steps)
    }

    /// One pass of `tenants:cluster:agent` for the server on this host (`server`, as the cluster
    /// lists it), after a check: rejoin it when it is fenced, start it when it is stopped (as a
    /// replica, as the still-elected primary when no other primary answers, or rejoined when
    /// another took over), restart a replica with settings waiting for a restart. Returns what it
    /// did.
    ///
    /// # Errors
    ///
    /// When a step fails.
    pub fn tend(&self, local: &LocalServer, server: &str) -> Result<Option<String>, String> {
        let statuses = self.statuses();
        let mine = statuses.iter().find(|status| status.server == server);
        let other_primary = statuses
            .iter()
            .find(|status| status.role == Role::Primary && status.server != server)
            .map(|status| status.server.clone());
        if local.running() {
            let Some(mine) = mine else {
                return Ok(None);
            };
            match mine.role {
                Role::Fenced => {
                    let source = other_primary
                        .ok_or("it is fenced but no other primary answers; leaving it fenced")?;
                    let steps = self.rejoin(local, &source, Rejoin::Auto)?;
                    Ok(Some(format!(
                        "Rejoined {server} as a replica of {source}: {}",
                        steps.join("; ")
                    )))
                }
                Role::Replica if !mine.pending_restart.is_empty() => {
                    local.restart()?;
                    Ok(Some(format!(
                        "Restarted the replica {server} to apply {}",
                        mine.pending_restart.join(", ")
                    )))
                }
                _ => Ok(None),
            }
        } else if local.is_replica() {
            local.start()?;
            Ok(Some(format!("Started the replica {server}")))
        } else if let Some(source) = other_primary {
            // It was a primary, and another server took over: never start it as a primary.
            let steps = self.rejoin(local, &source, Rejoin::Auto)?;
            Ok(Some(format!(
                "Rejoined {server} as a replica of {source}: {}",
                steps.join("; ")
            )))
        } else if self.primary().as_deref() == Some(server) {
            local.start()?;
            Ok(Some(format!("Started the primary {server} again")))
        } else {
            Ok(None)
        }
    }

    /// Turn on what rewinding and fast failover need on every server that answers
    /// (`wal_log_hints`, `wal_keep_size` of at least 1 GB, `wal_receiver_timeout` and
    /// `wal_sender_timeout` of at most 5 s, `hot_standby`), reload, and return each server's settings still waiting for a restart.
    /// Needs a superuser as the cluster role.
    pub async fn setup(&self) -> Vec<(String, Result<Vec<String>, String>)> {
        let timeout = self.settings.timeout;
        let mut report = Vec::new();
        for key in self.members() {
            let outcome = async {
                let config = self.admin(&key)?;
                let connection = laravel::db::manager()
                    .connect(config.clone())
                    .map_err(|error| error.to_string())?;
                let row = connection
                    .query(
                        "SELECT current_setting('wal_log_hints') = 'on' \
                                OR current_setting('data_checksums') = 'on' AS hints, \
                         pg_size_bytes(current_setting('wal_keep_size')) AS keep, \
                         (SELECT setting::int FROM pg_settings WHERE name = 'wal_receiver_timeout') \
                             AS receiver_timeout_ms, \
                         (SELECT setting::int FROM pg_settings WHERE name = 'wal_sender_timeout') \
                             AS sender_timeout_ms, \
                         current_setting('hot_standby') = 'on' AS hot_standby",
                    )
                    .select_one()
                    .await;
                connection.close().await;
                let row = row
                    .map_err(|error| error.to_string())?
                    .ok_or("the settings query returned nothing")?;
                let mut statements = Vec::new();
                if !row.try_get::<bool>("hints").unwrap_or(false) {
                    statements.push("ALTER SYSTEM SET wal_log_hints = on");
                }
                if row.try_get::<i64>("keep").unwrap_or(0) < 1024 * 1024 * 1024 {
                    statements.push("ALTER SYSTEM SET wal_keep_size = '1GB'");
                }
                let receiver_timeout = row.try_get::<i32>("receiver_timeout_ms").unwrap_or(60_000);
                if receiver_timeout == 0 || receiver_timeout > 5_000 {
                    statements.push("ALTER SYSTEM SET wal_receiver_timeout = '5s'");
                }
                // With synchronous commits, a replica that vanished without closing its connection
                // holds every commit until this runs out.
                let sender_timeout = row.try_get::<i32>("sender_timeout_ms").unwrap_or(60_000);
                if sender_timeout == 0 || sender_timeout > 5_000 {
                    statements.push("ALTER SYSTEM SET wal_sender_timeout = '5s'");
                }
                if !row.try_get::<bool>("hot_standby").unwrap_or(true) {
                    statements.push("ALTER SYSTEM SET hot_standby = on");
                }
                for statement in &statements {
                    run(&config, (*statement).to_owned(), timeout).await?;
                }
                run(&config, "SELECT pg_reload_conf()".into(), timeout).await?;
                tokio::time::sleep(Duration::from_millis(300)).await;
                let seen = probe(&config, timeout).await?;
                Ok::<_, String>(seen.pending_restart)
            }
            .await;
            report.push((key, outcome));
        }
        report
    }

    /// Create (or update) a login role with exactly what failover needs, on the primary (roles
    /// replicate): `REPLICATION`, `pg_read_all_stats`, `pg_signal_backend`, `pg_promote`,
    /// `pg_reload_conf`, `ALTER SYSTEM` on the settings failover changes, and the functions
    /// `pg_rewind` reads files with. `pg_hba.conf` still has to let it connect for replication.
    ///
    /// # Errors
    ///
    /// When the name is invalid, no primary answers, or a statement fails.
    pub async fn create_role(&self, name: &str, password: &str) -> Result<(), String> {
        if name.is_empty()
            || name.len() > 63
            || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            || name.starts_with(|c: char| c.is_ascii_digit())
        {
            return Err(format!("`{name}` isn't a plain role name"));
        }
        let primary = self
            .primary()
            .ok_or("no primary is known; run tenants:cluster first")?;
        let config = self.admin(&primary)?;
        let timeout = self.settings.timeout;
        let exists = select_text(
            &config,
            "SELECT string_agg(rolname, ',') AS names FROM pg_roles",
            "names",
            timeout,
        )
        .await?
        .unwrap_or_default()
        .split(',')
        .any(|role| role == name);
        let verb = if exists { "ALTER" } else { "CREATE" };
        run(
            &config,
            format!(
                "{verb} ROLE \"{name}\" LOGIN REPLICATION PASSWORD {}",
                literal(password)
            ),
            timeout,
        )
        .await
        .map_err(|_| format!("couldn't {} the role {name}", verb.to_ascii_lowercase()))?;
        for grant in [
            format!("GRANT pg_read_all_stats, pg_signal_backend TO \"{name}\""),
            format!(
                "GRANT EXECUTE ON FUNCTION pg_catalog.pg_promote(boolean, integer) TO \"{name}\""
            ),
            format!("GRANT EXECUTE ON FUNCTION pg_catalog.pg_reload_conf() TO \"{name}\""),
            format!(
                "GRANT ALTER SYSTEM ON PARAMETER default_transaction_read_only, primary_conninfo, \
                 synchronous_standby_names TO \"{name}\""
            ),
            format!(
                "GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_dir(text, boolean, boolean), \
                 pg_catalog.pg_stat_file(text, boolean), pg_catalog.pg_read_binary_file(text), \
                 pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean) TO \"{name}\""
            ),
        ] {
            run(&config, grant, timeout).await?;
        }
        Ok(())
    }

    /// Point the managed connections (central, template, `TENANCY_FAILOVER_CONNECTIONS`) at the
    /// elected primary, when it changed since the last time.
    fn apply(&self) {
        if self.settings.mode == FailoverMode::Off {
            return;
        }
        let Some(layout) = self.layout() else {
            return;
        };
        let Some(primary) = self.primary() else {
            return;
        };
        {
            let mut applied = self.applied.lock().unwrap_or_else(PoisonError::into_inner);
            if applied.as_ref() == Some(&primary) {
                return;
            }
            *applied = Some(primary.clone());
        }
        let manager = laravel::db::manager();
        let mut originals = self
            .originals
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for name in &layout.managed {
            let original = match originals.get(name) {
                Some(original) => original.clone(),
                None => match manager.configuration(name) {
                    Ok(config) => {
                        originals.insert(name.clone(), config.clone());
                        config
                    }
                    Err(_) => continue,
                },
            };
            let Some(address) = source_address(&original) else {
                continue;
            };
            if !layout.members.contains(&address) {
                continue;
            }
            let config = if address == primary {
                original
            } else {
                original.write(Endpoint::hosts([primary.clone()]))
            };
            manager.add_connection(name.clone(), config);
            tracing::info!(connection = %name, %primary, "pointed the connection at the primary");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members() -> Vec<String> {
        vec!["p:5432".into(), "r1:5432".into(), "r2:5432".into()]
    }

    fn primary(timeline: u32, position: u64) -> Probe {
        Ok(Observed {
            standby: false,
            timeline: Some(timeline),
            position: Some(position),
            ..Observed::default()
        })
    }

    fn replica(position: u64, receiver: Option<&str>) -> Probe {
        Ok(Observed {
            standby: true,
            timeline: Some(1),
            position: Some(position),
            replayed: Some(position),
            receiver: receiver.map(str::to_owned),
            ..Observed::default()
        })
    }

    fn auto() -> FailoverSettings {
        FailoverSettings {
            mode: FailoverMode::Auto,
            after: 2,
            ..FailoverSettings::default()
        }
    }

    fn probes(list: &[(&str, Probe)]) -> BTreeMap<String, Probe> {
        list.iter()
            .map(|(key, probe)| ((*key).to_owned(), probe.clone()))
            .collect()
    }

    #[test]
    fn addresses_normalize() {
        assert_eq!(normalize("Db-1", 5432), "db-1:5432");
        assert_eq!(normalize("10.0.0.6:6432", 5432), "10.0.0.6:6432");
        assert_eq!(normalize("[::1]", 5433), "[::1]:5433");
        assert_eq!(normalize("[::1]:6000", 5433), "[::1]:6000");
        assert_eq!(
            source_address(&ConnectionConfig::new("postgres://u:p@Primary/app")).as_deref(),
            Some("primary:5432")
        );
    }

    #[test]
    fn the_primary_is_kept_while_it_answers() {
        let mut election = Election::default();
        let decision = decide(
            &auto(),
            2,
            &members(),
            &mut election,
            &probes(&[
                ("p:5432", primary(1, 100)),
                ("r1:5432", replica(100, Some("streaming"))),
                ("r2:5432", Err("refused".into())),
            ]),
        );
        assert_eq!(election.primary.as_deref(), Some("p:5432"));
        assert_eq!(election.timeline, Some(1));
        assert_eq!(decision.roles["r1:5432"], Role::Replica);
        assert_eq!(decision.roles["r2:5432"], Role::Down);
        assert_eq!(decision.action, None);
    }

    #[test]
    fn promotion_waits_for_the_failure_count() {
        let mut election = Election {
            primary: Some("p:5432".into()),
            timeline: Some(1),
            position: Some(100),
            ..Election::default()
        };
        let down = probes(&[
            ("p:5432", Err("refused".into())),
            ("r1:5432", replica(90, None)),
            ("r2:5432", replica(100, None)),
        ]);
        let first = decide(&auto(), 2, &members(), &mut election, &down);
        assert_eq!(first.action, None, "after = 2");
        let second = decide(&auto(), 2, &members(), &mut election, &down);
        assert_eq!(second.action, Some(Action::Promote));
        assert_eq!(
            candidate(&auto(), &members(), &election, &down).as_deref(),
            Ok("r2:5432"),
            "the replica with the most WAL"
        );

        let follow = FailoverSettings {
            mode: FailoverMode::Follow,
            ..auto()
        };
        let mut election = Election::default();
        for _ in 0..5 {
            assert_eq!(
                decide(&follow, 2, &members(), &mut election, &down).action,
                None
            );
        }
    }

    #[test]
    fn no_promotion_while_a_replica_still_streams() {
        let election = Election::default();
        let partitioned = probes(&[
            ("p:5432", Err("timeout".into())),
            ("r1:5432", replica(100, Some("streaming"))),
        ]);
        let error = candidate(&auto(), &members(), &election, &partitioned).unwrap_err();
        assert!(error.contains("still streams"), "{error}");
        let hidden = probes(&[("r1:5432", replica(100, Some("hidden")))]);
        assert!(candidate(&auto(), &members(), &election, &hidden).is_err());
    }

    #[test]
    fn data_loss_limit_blocks_a_far_behind_replica() {
        let settings = FailoverSettings {
            max_data_loss: Some(1000),
            ..auto()
        };
        let election = Election {
            position: Some(10_000),
            ..Election::default()
        };
        let far = probes(&[("r1:5432", replica(5_000, None))]);
        assert!(candidate(&settings, &members(), &election, &far).is_err());
        let near = probes(&[("r1:5432", replica(9_500, None))]);
        assert_eq!(
            candidate(&settings, &members(), &election, &near).as_deref(),
            Ok("r1:5432")
        );
    }

    #[test]
    fn the_higher_timeline_wins_and_the_old_primary_is_fenced() {
        let mut election = Election {
            primary: Some("p:5432".into()),
            timeline: Some(1),
            ..Election::default()
        };
        // r1 was promoted (timeline 2); p comes back as a primary on timeline 1.
        let decision = decide(
            &auto(),
            2,
            &members(),
            &mut election,
            &probes(&[
                ("p:5432", primary(1, 500)),
                ("r1:5432", primary(2, 400)),
                ("r2:5432", replica(400, Some("streaming"))),
            ]),
        );
        assert_eq!(election.primary.as_deref(), Some("r1:5432"));
        assert_eq!(election.timeline, Some(2));
        assert_eq!(decision.roles["p:5432"], Role::Fenced);
        assert_eq!(decision.fence, ["p:5432"]);

        // Never back to an older timeline, even when it is the only primary left.
        let decision = decide(
            &auto(),
            2,
            &members(),
            &mut election,
            &probes(&[
                (
                    "p:5432",
                    Ok(Observed {
                        read_only: true,
                        ..primary(1, 500).unwrap()
                    }),
                ),
                ("r1:5432", Err("refused".into())),
            ]),
        );
        assert_eq!(election.primary.as_deref(), Some("r1:5432"));
        assert_eq!(decision.roles["p:5432"], Role::Fenced);
        assert!(decision.fence.is_empty(), "already read-only");
    }

    #[test]
    fn failback_needs_a_caught_up_streaming_preferred_primary() {
        let settings = FailoverSettings {
            failback: FailbackMode::Auto,
            ..auto()
        };
        let mut election = Election {
            primary: Some("r1:5432".into()),
            timeline: Some(2),
            ..Election::default()
        };
        let rejoined = probes(&[
            ("p:5432", replica(1000, Some("streaming"))),
            ("r1:5432", primary(2, 1000)),
        ]);
        assert_eq!(
            decide(&settings, 2, &members(), &mut election, &rejoined).action,
            None
        );
        assert_eq!(
            decide(&settings, 2, &members(), &mut election, &rejoined).action,
            Some(Action::Switchover("p:5432".into()))
        );
        // Manual failback never switches.
        let mut election = Election {
            primary: Some("r1:5432".into()),
            ..Election::default()
        };
        for _ in 0..4 {
            assert_eq!(
                decide(&auto(), 2, &members(), &mut election, &rejoined).action,
                None
            );
        }
    }

    #[test]
    fn conninfo_is_repointed_keeping_everything_else() {
        let conninfo = "user=repl password='a \\'b' host=old port=5432 sslmode=prefer";
        let next = repoint_conninfo(conninfo, "new", 6000);
        assert!(next.starts_with("host='new' port='6000'"), "{next}");
        assert!(next.contains("user='repl'"));
        assert!(next.contains("password='a \\'b'"), "{next}");
        assert!(next.contains("sslmode='prefer'"));
        assert!(!next.contains("old"));
        assert_eq!(literal("a'b"), "'a''b'");
    }
}
