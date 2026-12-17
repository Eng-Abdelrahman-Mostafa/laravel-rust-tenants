//! What the package is doing right now, for dashboards and alerts.
//!
//! [`Tenancy::metrics`](crate::Tenancy::metrics) takes a [`Snapshot`] of this process: open
//! tenant pools, read-replica health and lag, the PostgreSQL cluster's roles and WAL positions,
//! and how many failovers this process performed. [`Snapshot::to_prometheus`] renders it in the
//! Prometheus text format; mount [`prometheus`] on a route that only your monitoring can reach:
//!
//! ```ignore
//! route.middleware(MonitoringOnly).get("/metrics", tenancy::metrics::prometheus);
//! ```
//!
//! Servers are labelled `host:port`, never with credentials, and no tenant ids appear, so the
//! series count stays bounded however many tenants there are. Each process reports its own view:
//! scrape every process, and alert on `max` (a single process seeing a replica down is enough).

use std::fmt::Write as _;

use crate::cluster::{MemberStatus, Role};
use crate::config::FailoverMode;
use crate::replicas::ReplicaStatus;

/// Counters of what this process did to the cluster since it started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FailoverCounters {
    /// Replicas this process promoted after the primary failed.
    pub promotions: u64,
    /// Switchovers (manual or automatic failback) this process ran.
    pub switchovers: u64,
    /// Stale primaries this process fenced.
    pub fences: u64,
}

/// The package's state in this process.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Snapshot {
    /// Tenant connection pools open now.
    pub pools_open: usize,
    /// The cap on open pools (`TENANCY_MAX_OPEN_POOLS`).
    pub pools_max: usize,
    /// Pools closed to make room since the process started.
    pub pool_evictions: u64,
    /// Every read replica this process has checked.
    pub replicas: Vec<ReplicaStatus>,
    /// Every server of the PostgreSQL cluster, at the last check (empty without a cluster).
    pub cluster: Vec<MemberStatus>,
    /// The server writes go to, when one is known.
    pub primary: Option<String>,
    /// `TENANCY_FAILOVER`.
    pub failover_mode: FailoverMode,
    /// What this process did to the cluster.
    pub failover: FailoverCounters,
}

impl Snapshot {
    /// The snapshot in the Prometheus text exposition format (version 0.0.4).
    #[must_use]
    pub fn to_prometheus(&self) -> String {
        let mut out = String::new();
        let mut family = |name: &str, kind: &str, help: &str, samples: &[(String, String)]| {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} {kind}");
            for (labels, value) in samples {
                let _ = writeln!(out, "{name}{labels} {value}");
            }
        };
        let plain = |value: String| vec![(String::new(), value)];

        family(
            "tenancy_pools_open",
            "gauge",
            "Tenant connection pools open in this process.",
            &plain(self.pools_open.to_string()),
        );
        family(
            "tenancy_pools_max",
            "gauge",
            "The cap on open tenant pools.",
            &plain(self.pools_max.to_string()),
        );
        family(
            "tenancy_pool_evictions_total",
            "counter",
            "Idle tenant pools closed to make room.",
            &plain(self.pool_evictions.to_string()),
        );

        let replica = |status: &ReplicaStatus| labels(&[("replica", &status.replica)]);
        family(
            "tenancy_replica_up",
            "gauge",
            "Whether the read replica serves reads (1) or is out of rotation (0).",
            &self
                .replicas
                .iter()
                .map(|status| (replica(status), u8::from(status.up).to_string()))
                .collect::<Vec<_>>(),
        );
        family(
            "tenancy_replica_lag_seconds",
            "gauge",
            "Replication lag at the replica's last passing check.",
            &self
                .replicas
                .iter()
                .filter_map(|status| status.lag_ms.map(|lag| (replica(status), seconds(lag))))
                .collect::<Vec<_>>(),
        );
        family(
            "tenancy_replica_check_failures",
            "gauge",
            "Failed health checks of the replica in a row.",
            &self
                .replicas
                .iter()
                .map(|status| (replica(status), status.failures.to_string()))
                .collect::<Vec<_>>(),
        );

        let server = |status: &MemberStatus| labels(&[("server", &status.server)]);
        family(
            "tenancy_cluster_role",
            "gauge",
            "The server's role: 1 for the role it has (primary, replica, fenced, down).",
            &self
                .cluster
                .iter()
                .map(|status| {
                    (
                        labels(&[("server", &status.server), ("role", role(status.role))]),
                        "1".to_owned(),
                    )
                })
                .collect::<Vec<_>>(),
        );
        family(
            "tenancy_cluster_wal_bytes",
            "gauge",
            "WAL position: written on a primary, received on a replica.",
            &self
                .cluster
                .iter()
                .filter_map(|status| {
                    status
                        .position
                        .map(|position| (server(status), position.to_string()))
                })
                .collect::<Vec<_>>(),
        );
        family(
            "tenancy_cluster_timeline",
            "gauge",
            "The server's timeline; it goes up with every promotion.",
            &self
                .cluster
                .iter()
                .filter_map(|status| {
                    status
                        .timeline
                        .map(|timeline| (server(status), timeline.to_string()))
                })
                .collect::<Vec<_>>(),
        );
        family(
            "tenancy_cluster_check_failures",
            "gauge",
            "Failed checks of the server in a row.",
            &self
                .cluster
                .iter()
                .map(|status| (server(status), status.failures.to_string()))
                .collect::<Vec<_>>(),
        );
        family(
            "tenancy_cluster_primary",
            "gauge",
            "1 for the server writes go to.",
            &self
                .primary
                .iter()
                .map(|primary| (labels(&[("server", primary)]), "1".to_owned()))
                .collect::<Vec<_>>(),
        );
        family(
            "tenancy_failover_auto",
            "gauge",
            "Whether this process promotes replicas by itself (TENANCY_FAILOVER=auto).",
            &plain(u8::from(self.failover_mode == FailoverMode::Auto).to_string()),
        );
        family(
            "tenancy_failover_promotions_total",
            "counter",
            "Replicas this process promoted after the primary failed.",
            &plain(self.failover.promotions.to_string()),
        );
        family(
            "tenancy_failover_switchovers_total",
            "counter",
            "Switchovers this process ran.",
            &plain(self.failover.switchovers.to_string()),
        );
        family(
            "tenancy_failover_fences_total",
            "counter",
            "Stale primaries this process fenced.",
            &plain(self.failover.fences.to_string()),
        );
        out
    }
}

/// A route handler serving [`Tenancy::metrics`](crate::Tenancy::metrics) of the running
/// application in the Prometheus text format. Put it behind authentication or a private network:
/// it shows the database topology.
///
/// # Errors
///
/// Fails when the application has no `Tenancy` service.
pub async fn prometheus() -> laravel::Result<laravel::http::Response> {
    let tenancy = crate::Tenancy::current_instance().await?;
    Ok(
        laravel::http::Response::new(tenancy.metrics().to_prometheus())
            .with_header("content-type", "text/plain; version=0.0.4; charset=utf-8"),
    )
}

fn role(role: Role) -> &'static str {
    match role {
        Role::Primary => "primary",
        Role::Replica => "replica",
        Role::Fenced => "fenced",
        Role::Down => "down",
    }
}

fn seconds(milliseconds: u64) -> String {
    format!("{}.{:03}", milliseconds / 1000, milliseconds % 1000)
}

/// `{name="value",...}`, with values escaped as the text format requires.
fn labels(pairs: &[(&str, &str)]) -> String {
    let body: Vec<String> = pairs
        .iter()
        .map(|(name, value)| {
            let escaped = value
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
            format!("{name}=\"{escaped}\"")
        })
        .collect();
    format!("{{{}}}", body.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot() -> Snapshot {
        Snapshot {
            pools_open: 3,
            pools_max: 50,
            pool_evictions: 7,
            replicas: vec![
                ReplicaStatus {
                    replica: "db-2:5432".into(),
                    up: true,
                    passes: 4,
                    failures: 0,
                    lag_ms: Some(1500),
                    checked_at_ms: 0,
                    error: None,
                },
                ReplicaStatus {
                    replica: "db-3:5432".into(),
                    up: false,
                    passes: 0,
                    failures: 2,
                    lag_ms: None,
                    checked_at_ms: 0,
                    error: Some("refused".into()),
                },
            ],
            cluster: Vec::new(),
            primary: Some("db-1:5432".into()),
            failover_mode: FailoverMode::Auto,
            failover: FailoverCounters {
                promotions: 1,
                switchovers: 0,
                fences: 2,
            },
        }
    }

    #[test]
    fn renders_every_family_with_help_type_and_samples() {
        let text = snapshot().to_prometheus();
        for line in [
            "# TYPE tenancy_pools_open gauge",
            "tenancy_pools_open 3",
            "tenancy_pool_evictions_total 7",
            "tenancy_replica_up{replica=\"db-2:5432\"} 1",
            "tenancy_replica_up{replica=\"db-3:5432\"} 0",
            "tenancy_replica_lag_seconds{replica=\"db-2:5432\"} 1.500",
            "tenancy_replica_check_failures{replica=\"db-3:5432\"} 2",
            "tenancy_cluster_primary{server=\"db-1:5432\"} 1",
            "tenancy_failover_auto 1",
            "tenancy_failover_promotions_total 1",
            "tenancy_failover_fences_total 2",
        ] {
            assert!(
                text.lines().any(|candidate| candidate == line),
                "missing `{line}` in\n{text}"
            );
        }
        assert!(
            !text.contains("tenancy_replica_lag_seconds{replica=\"db-3:5432\"}"),
            "no lag sample without a known lag"
        );
        // Every sample line belongs to a declared family.
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            let name = line.split(['{', ' ']).next().unwrap();
            assert!(
                text.contains(&format!("# TYPE {name} ")),
                "undeclared {name}"
            );
        }
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(
            labels(&[("server", "a\"b\\c\nd")]),
            r#"{server="a\"b\\c\nd"}"#
        );
    }
}
