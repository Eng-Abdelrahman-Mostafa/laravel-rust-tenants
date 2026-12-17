//! Primary failover against real PostgreSQL servers: a primary and streaming replicas built with
//! `initdb` and `pg_basebackup` in a throwaway `lrt_repl_*` directory, stopped and deleted at the
//! end whatever happens. Binaries come from `TENANCY_TEST_PG_BINDIR`, `pg_config --bindir` or
//! `PATH`; the tests skip without them (and fail in strict mode).
//!
//! - `follow`: a promotion done outside the package is followed (writes, central connection),
//!   and the old primary coming back is fenced.
//! - `auto` (with Redis): no promotion while a replica still streams from a primary this process
//!   can't reach; the primary dies and two monitors promote exactly one replica, the other
//!   replica follows it, the old primary comes back fenced, is rejoined with
//!   `tenants:cluster:rejoin`, and `tenants:cluster:switchover` makes it the primary again.

#![cfg(feature = "postgres")]

mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use tenancy::cluster::Role;
use tenancy::provision::Provisioner;
use tenancy::{Tenancy, TenancyConfig, TenancyServiceProvider, Tenant};

const ADMIN: &str = "lrt_admin";

/// Cluster events seen by the automatic failover test, as `Name detail`.
static EVENTS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

fn events_named(prefix: &str) -> Vec<String> {
    EVENTS
        .lock()
        .unwrap()
        .iter()
        .filter(|event| event.starts_with(prefix))
        .cloned()
        .collect()
}

fn push_event(line: String) {
    EVENTS.lock().unwrap().push(line);
}

fn record_cluster_events(events: &mut laravel::event::Dispatcher) {
    use laravel::event::Event;
    use tenancy::events::{
        PrimaryChanged, PrimaryPromoted, PrimarySwitchedOver, ReplicaHealthChanged, ServerFenced,
    };
    events
        .listen(async |event: Event<PrimaryPromoted>| {
            push_event(format!("PrimaryPromoted {}", event.primary));
        })
        .listen(async |event: Event<PrimarySwitchedOver>| {
            push_event(format!(
                "PrimarySwitchedOver {} {}",
                event.previous, event.primary
            ));
        })
        .listen(async |event: Event<ServerFenced>| {
            push_event(format!("ServerFenced {}", event.server));
        })
        .listen(async |event: Event<PrimaryChanged>| {
            push_event(format!("PrimaryChanged {}", event.primary));
        })
        .listen(async |event: Event<ReplicaHealthChanged>| {
            push_event(format!(
                "ReplicaHealthChanged {} {}",
                event.replica, event.healthy
            ));
        });
}

/// A primary (`n0`) and replicas (`n1`, ...), stopped and deleted on drop.
struct Servers {
    bindir: PathBuf,
    dir: PathBuf,
    ports: Vec<u16>,
}

impl Servers {
    fn bin(&self, name: &str) -> PathBuf {
        self.bindir.join(name)
    }

    fn data(&self, node: usize) -> PathBuf {
        self.dir.join(format!("n{node}"))
    }

    fn address(&self, node: usize) -> String {
        format!("127.0.0.1:{}", self.ports[node])
    }

    fn pg_ctl(&self, node: usize, args: &[&str]) -> Output {
        Command::new(self.bin("pg_ctl"))
            .arg("-D")
            .arg(self.data(node))
            .args(args)
            .output()
            .expect("pg_ctl runs")
    }

    fn start(&self, node: usize) {
        let log = self.dir.join(format!("n{node}.log"));
        let out = self.pg_ctl(
            node,
            &["-l", log.to_str().unwrap(), "-w", "-t", "60", "start"],
        );
        assert!(out.status.success(), "n{node} start: {}", text(&out));
    }

    fn kill(&self, node: usize) {
        let out = self.pg_ctl(node, &["-m", "immediate", "-w", "stop"]);
        assert!(out.status.success(), "n{node} stop: {}", text(&out));
    }

    fn try_psql(&self, node: usize, database: &str, sql: &str) -> Option<String> {
        let out = Command::new(self.bin("psql"))
            .args([
                "-h",
                "127.0.0.1",
                "-p",
                &self.ports[node].to_string(),
                "-U",
                ADMIN,
            ])
            .args([
                "-d",
                database,
                "-X",
                "-A",
                "-t",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                sql,
            ])
            .output()
            .expect("psql runs");
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
    }

    fn psql(&self, node: usize, database: &str, sql: &str) -> String {
        self.try_psql(node, database, sql)
            .unwrap_or_else(|| panic!("n{node}: {sql} failed"))
    }

    fn in_recovery(&self, node: usize) -> bool {
        self.psql(node, "postgres", "SELECT pg_is_in_recovery()") == "t"
    }

    /// Wait until `check` holds, or panic with `what`.
    fn wait(&self, what: &str, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !check() {
            assert!(Instant::now() < deadline, "timed out waiting: {what}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn streaming(&self, node: usize) -> bool {
        self.try_psql(node, "postgres", "SELECT status FROM pg_stat_wal_receiver")
            .is_some_and(|status| status == "streaming")
    }

    fn primary_url(&self, database: &str) -> String {
        format!("postgres://{ADMIN}@127.0.0.1:{}/{database}", self.ports[0])
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        for node in (0..self.ports.len()).rev() {
            if self.data(node).join("postmaster.pid").exists() {
                let _ = self.pg_ctl(node, &["-m", "immediate", "-w", "stop"]);
            }
        }
        if self
            .dir
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("lrt_repl_"))
        {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

fn text(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn bindir() -> Option<PathBuf> {
    let has_all = |dir: &Path| {
        ["initdb", "pg_ctl", "pg_basebackup", "pg_rewind", "psql"]
            .iter()
            .all(|bin| dir.join(bin).exists())
    };
    if let Some(dir) = common::env("TENANCY_TEST_PG_BINDIR") {
        return Some(PathBuf::from(dir)).filter(|dir| has_all(dir));
    }
    if let Ok(out) = Command::new("pg_config").arg("--bindir").output()
        && out.status.success()
    {
        let dir = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
        if has_all(&dir) {
            return Some(dir);
        }
    }
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path).find(|dir| has_all(dir))
}

fn append(file: &Path, text: &str) {
    use std::io::Write as _;
    let mut file = std::fs::OpenOptions::new().append(true).open(file).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// Start a primary and `replicas` streaming replicas, or `None` (skipping).
fn start_servers(label: &str, replicas: usize) -> Option<Servers> {
    if common::env("TENANCY_TEST_SKIP_POSTGRES").is_some() {
        common::skip("TENANCY_TEST_SKIP_POSTGRES is set");
        return None;
    }
    let Some(bindir) = bindir() else {
        common::skip(
            "initdb/pg_ctl/pg_basebackup/pg_rewind/psql weren't found (set TENANCY_TEST_PG_BINDIR)",
        );
        return None;
    };
    let dir = PathBuf::from(format!(
        "/tmp/lrt_repl_{label}_{}",
        tenancy::testing::run_id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let servers = Servers {
        bindir,
        dir,
        ports: (0..=replicas).map(|_| free_port()).collect(),
    };
    let out = Command::new(servers.bin("initdb"))
        .arg("-D")
        .arg(servers.data(0))
        .args(["-U", ADMIN, "--auth=trust", "--encoding=UTF8", "--locale=C"])
        .output()
        .expect("initdb runs");
    assert!(out.status.success(), "initdb: {}", text(&out));
    // pg_rewind needs wal_log_hints and full_page_writes.
    let settings = |port: u16| {
        format!(
            "\nport = {port}\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = '{}'\n\
             wal_level = replica\nmax_wal_senders = 10\nhot_standby = on\nfsync = off\n\
             wal_log_hints = on\nfull_page_writes = on\nwal_receiver_timeout = '5s'\n\
             wal_retrieve_retry_interval = '500ms'\nwal_keep_size = '256MB'\n",
            servers.dir.display()
        )
    };
    append(
        &servers.data(0).join("postgresql.conf"),
        &settings(servers.ports[0]),
    );
    servers.start(0);
    for node in 1..=replicas {
        let out = Command::new(servers.bin("pg_basebackup"))
            .args([
                "-h",
                "127.0.0.1",
                "-p",
                &servers.ports[0].to_string(),
                "-U",
                ADMIN,
            ])
            .arg("-D")
            .arg(servers.data(node))
            .args(["-R", "-X", "stream"])
            .output()
            .expect("pg_basebackup runs");
        assert!(out.status.success(), "pg_basebackup: {}", text(&out));
        append(
            &servers.data(node).join("postgresql.conf"),
            &settings(servers.ports[node]),
        );
        servers.start(node);
        servers.wait("the replica streams", || servers.streaming(node));
    }
    Some(servers)
}

fn app(servers: &Servers, label: &str, extra: Vec<(&'static str, String)>) -> ApplicationBuilder {
    let envs = envs(servers, label, extra);
    let label = label.to_owned();
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs(envs)
        .with_config(move |config, _| {
            tenancy::testing::configure(config.section_mut::<TenancyConfig>(), &label);
        })
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new().bootstrappers(common::default_tenancy));
        })
}

/// The environment of the test application: the cluster's servers plus `extra`.
fn envs(
    servers: &Servers,
    label: &str,
    extra: Vec<(&'static str, String)>,
) -> Vec<(&'static str, String)> {
    let central = tenancy::testing::database_name(label);
    let read_hosts: Vec<String> = (1..servers.ports.len())
        .map(|node| servers.address(node))
        .collect();
    let mut envs = vec![
        ("DB_CONNECTION", "postgres".to_owned()),
        ("DATABASE_URL", servers.primary_url(&central)),
        ("CACHE_STORE", "memory".to_owned()),
        ("QUEUE_CONNECTION", "sync".to_owned()),
        ("SESSION_DRIVER", "memory".to_owned()),
        ("TENANCY_CENTRAL_DOMAINS", "central.test".to_owned()),
        ("TENANCY_READ_HOSTS", read_hosts.join(",")),
        ("TENANCY_REPLICA_CHECK_INTERVAL", "0".to_owned()),
        ("TENANCY_REPLICA_CHECK_TIMEOUT", "2".to_owned()),
        ("TENANCY_FAILOVER_TIMEOUT", "20".to_owned()),
    ];
    envs.extend(extra);
    envs
}

/// Run the standalone `tenancy-agent` binary, as a database host would, with `envs` as its whole
/// configuration and a working directory without a `.env`.
fn agent_binary(servers: &Servers, envs: &[(&'static str, String)], args: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tenancy-agent"))
        .args(args.split_whitespace())
        .envs(envs.iter().map(|(key, value)| (*key, value.as_str())))
        .current_dir(&servers.dir)
        .output()
        .expect("tenancy-agent runs")
}

async fn add_note(body: &str) {
    laravel::db::manager()
        .default_connection()
        .unwrap()
        .query("INSERT INTO notes (body) VALUES ($1)")
        .bind(body.to_owned())
        .insert()
        .await
        .unwrap();
}

/// The server the scope's writes land on: whether it is in recovery, and the pool's name.
async fn writer() -> (bool, String) {
    let connection = laravel::db::manager().default_connection().unwrap();
    let row = connection
        .query("SELECT pg_is_in_recovery() AS standby")
        .select_one()
        .await
        .unwrap()
        .unwrap();
    (
        row.try_get::<bool>("standby").unwrap(),
        connection.name().to_owned(),
    )
}

fn role(tenancy: &Tenancy, server: &str) -> Role {
    tenancy
        .replicas()
        .cluster()
        .statuses()
        .into_iter()
        .find(|status| status.server == server)
        .map_or(Role::Down, |status| status.role)
}

/// `follow`: a promotion done by someone else is followed, and the old primary is fenced.
#[tokio::test(flavor = "multi_thread")]
async fn writes_follow_an_external_promotion() {
    let Some(servers) = start_servers("f", 1) else {
        return;
    };
    let (n0, n1) = (servers.address(0), servers.address(1));
    let app = app(
        &servers,
        "follow",
        vec![
            ("TENANCY_FAILOVER", "follow".to_owned()),
            ("TENANCY_FAILOVER_SYNC", "on".to_owned()),
        ],
    )
    .create();
    common::with_central(&app, "follow", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let acme_db = tenancy::bootstrap::database::database_name(&tenancy, &acme).unwrap();
        tenancy.run(acme.clone(), add_note("first")).await.unwrap();
        tenancy.replicas().check().await;
        assert_eq!(
            tenancy.replicas().cluster().primary().as_deref(),
            Some(n0.as_str())
        );
        assert_eq!(role(&tenancy, &n1), Role::Replica);

        // Setup turns on what failover needs and creates a failover role with just its rights.
        app.command("tenants:cluster:setup --create-role lrt_failover --role-password pw")
            .await
            .assert_successful()
            .assert_output_contains("Role lrt_failover is ready");
        assert_eq!(servers.psql(1, "postgres", "SHOW wal_receiver_timeout"), "5s");
        assert_eq!(
            servers.psql(
                0,
                "postgres",
                "SELECT rolreplication AND has_function_privilege('lrt_failover', \
                 'pg_promote(boolean, integer)', 'execute') FROM pg_roles WHERE rolname = 'lrt_failover'"
            ),
            "t"
        );

        // Synchronous: commits wait for the replica while it streams, and stop waiting (rather
        // than hang) once it is gone.
        tenancy.replicas().check().await;
        assert_eq!(
            servers.psql(0, "postgres", "SHOW synchronous_standby_names"),
            "ANY 1 (*)"
        );
        tenancy.run(acme.clone(), add_note("synchronous")).await.unwrap();
        assert_eq!(
            servers.psql(1, &acme_db, "SELECT count(*) FROM notes"),
            "2",
            "the commit waited for the replica"
        );
        servers.kill(1);
        tenancy.replicas().check().await;
        assert_eq!(servers.psql(0, "postgres", "SHOW synchronous_standby_names"), "");
        tenancy.run(acme.clone(), add_note("alone")).await.unwrap();
        servers.start(1);
        servers.wait("n1 streams again", || servers.streaming(1));
        tenancy.replicas().check().await;
        assert_eq!(
            servers.psql(0, "postgres", "SHOW synchronous_standby_names"),
            "ANY 1 (*)"
        );
        servers.wait("n1 caught up", || {
            servers.try_psql(1, &acme_db, "SELECT count(*) FROM notes").as_deref() == Some("3")
        });
        app.command("tenants:cluster --strict")
            .await
            .assert_successful();

        // Someone else fails over: n0 dies and n1 is promoted.
        servers.kill(0);
        let out = servers.pg_ctl(1, &["-w", "promote"]);
        assert!(out.status.success(), "promote: {}", text(&out));
        servers.wait("n1 leaves recovery", || !servers.in_recovery(1));
        tenancy.replicas().check().await;
        assert_eq!(
            tenancy.replicas().cluster().primary().as_deref(),
            Some(n1.as_str())
        );

        // Writes, admin paths and the central connection follow.
        tenancy.run(acme.clone(), add_note("second")).await.unwrap();
        let (standby, pool) = tenancy
            .run_on_primary(acme.clone(), writer())
            .await
            .unwrap();
        assert!(!standby);
        assert!(
            pool.contains("_p"),
            "pools are named after the primary: {pool}"
        );
        assert_eq!(servers.psql(1, &acme_db, "SELECT count(*) FROM notes"), "4");
        assert!(
            tenancy.store().find(&acme.id).await.unwrap().is_some(),
            "the central connection moved"
        );

        // The old primary comes back on the old timeline: fenced, never written to.
        servers.start(0);
        tenancy.replicas().check().await;
        assert_eq!(role(&tenancy, &n0), Role::Fenced);
        assert_eq!(
            servers.psql(0, "postgres", "SHOW default_transaction_read_only"),
            "on"
        );
        tenancy.run(acme.clone(), add_note("third")).await.unwrap();
        assert_eq!(servers.psql(1, &acme_db, "SELECT count(*) FROM notes"), "5");

        app.command("tenants:cluster")
            .await
            .assert_successful()
            .assert_output_contains("fenced")
            .assert_output_contains(n1.as_str());
        app.command("tenants:cluster --strict")
            .await
            .assert_exit_code(1);

        // Rejoin it with a fresh copy; it replicates the new primary and serves no writes.
        app.command(&format!(
            "tenants:cluster:rejoin --method clone --data-dir {} --bindir {}",
            servers.data(0).display(),
            servers.bindir.display()
        ))
        .await
        .assert_successful();
        servers.wait("the copy streams", || {
            servers.in_recovery(0) && servers.streaming(0)
        });
        servers.wait("it caught up", || {
            servers
                .try_psql(0, &acme_db, "SELECT count(*) FROM notes")
                .as_deref()
                == Some("5")
        });
        assert_eq!(
            servers.try_psql(0, "postgres", "SHOW port").as_deref(),
            Some(servers.ports[0].to_string().as_str()),
            "its own postgresql.conf was kept"
        );
        tenancy.replicas().check().await;
        assert_eq!(role(&tenancy, &n0), Role::Replica);
    })
    .await;
}

/// `auto`: no promotion through a partition; one promotion by two monitors; the other replica
/// follows; the old primary is fenced, rejoined and switched back.
#[cfg(feature = "redis")]
#[tokio::test(flavor = "multi_thread")]
async fn automatic_failover_rejoin_and_switch_back() {
    let Some(redis) = common::env("TENANCY_TEST_REDIS_URL") else {
        common::skip("TENANCY_TEST_REDIS_URL isn't set (run scripts/test-services.sh up)");
        return;
    };
    let Some(servers) = start_servers("g", 2) else {
        return;
    };
    let (n0, n1, n2) = (servers.address(0), servers.address(1), servers.address(2));
    let extra = vec![
        ("TENANCY_FAILOVER", "auto".to_owned()),
        ("TENANCY_FAILOVER_AFTER", "2".to_owned()),
        ("TENANCY_FAILOVER_WAIT", "30".to_owned()),
        ("TENANCY_FAILOVER_RECHECK_INTERVAL", "0.2".to_owned()),
        ("REDIS_URL", redis),
        ("TENANCY_CENTRAL_CACHE_STORE", "redis".to_owned()),
    ];
    let host_envs = envs(&servers, "auto", extra.clone());
    let app = app(&servers, "auto", extra)
        .with_events(|events, _| record_cluster_events(events))
        .create();
    common::with_central(&app, "auto", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let acme_db = tenancy::bootstrap::database::database_name(&tenancy, &acme).unwrap();
        tenancy.run(acme.clone(), add_note("first")).await.unwrap();
        tenancy.replicas().check().await;
        assert_eq!(
            tenancy.replicas().cluster().primary().as_deref(),
            Some(n0.as_str())
        );

        // A partition: this side can't reach its "primary" (a dead port) but the replicas still
        // stream from the real one, so nothing is promoted however often it checks.
        let mut config = tenancy.config().clone();
        config.replicas.failover.primary_host = Some(format!("127.0.0.1:{}", free_port()));
        let partitioned = Tenancy::builder(config).build();
        partitioned.replicas().cluster().configure(&partitioned);
        for _ in 0..4 {
            partitioned.replicas().check().await;
        }
        assert!(
            servers.in_recovery(1) && servers.in_recovery(2),
            "nothing was promoted"
        );

        // The primary dies. Two monitors (two processes) check; exactly one replica is promoted.
        let base = tenancy.config().clone();
        let first = Tenancy::builder(base.clone()).build();
        let second = Tenancy::builder(base).build();
        first.replicas().cluster().configure(&first);
        second.replicas().cluster().configure(&second);
        servers.kill(0);
        // A request that starts now waits for the new primary instead of failing.
        tenancy.replicas().check().await;
        assert!(tenancy.replicas().cluster().is_failing());
        let held = laravel::task::spawn({
            let tenancy = tenancy.clone();
            let acme = acme.clone();
            async move { tenancy.run(acme, add_note("during")).await }
        });
        let deadline = Instant::now() + Duration::from_secs(60);
        let promoted = loop {
            tokio::join!(first.replicas().check(), second.replicas().check());
            let primary = first.replicas().cluster().primary();
            if primary.as_deref().is_some_and(|primary| primary != n0) {
                break primary.unwrap();
            }
            assert!(Instant::now() < deadline, "nothing was promoted");
            tokio::time::sleep(Duration::from_millis(300)).await;
        };
        assert!(promoted == n1 || promoted == n2, "{promoted}");
        let out_of_recovery = [1, 2]
            .iter()
            .filter(|node| !servers.in_recovery(**node))
            .count();
        assert_eq!(out_of_recovery, 1, "exactly one replica was promoted");
        assert_eq!(
            events_named("PrimaryPromoted"),
            [format!("PrimaryPromoted {promoted}")],
            "two monitors, one promotion, one event"
        );
        assert_eq!(
            [&tenancy, &first, &second]
                .iter()
                .map(|monitor| monitor.metrics().failover.promotions)
                .sum::<u64>(),
            1,
            "the promotion is counted once, by whichever monitor (the app's own check loop \
             included) did it"
        );
        // Whichever monitor promoted, its statuses show the new primary as one at once.
        let promoter = [&tenancy, &first, &second]
            .into_iter()
            .filter(|monitor| monitor.metrics().failover.promotions == 1)
            .count();
        assert_eq!(promoter, 1, "exactly one monitor promoted");
        for monitor in [&tenancy, &first, &second] {
            if monitor.metrics().failover.promotions == 1 {
                let roles = monitor.replicas().cluster().statuses();
                assert!(
                    roles
                        .iter()
                        .any(|status| status.server == promoted && status.role == Role::Primary),
                    "{roles:?}"
                );
            }
        }
        let exposition = first.metrics().to_prometheus();
        assert!(
            exposition.contains(&format!(
                "tenancy_cluster_primary{{server=\"{promoted}\"}} 1"
            )),
            "{exposition}"
        );
        assert!(
            exposition.contains(&format!(
                "tenancy_cluster_role{{server=\"{n0}\",role=\"down\"}} 1"
            )),
            "{exposition}"
        );
        let (new, other) = if promoted == n1 { (1, 2) } else { (2, 1) };
        held.await
            .unwrap()
            .expect("the held request ran on the new primary");

        // This process learns it from the shared state; writes and the central connection move.
        tenancy.replicas().check().await;
        assert_eq!(
            tenancy.replicas().cluster().primary(),
            Some(promoted.clone())
        );
        tenancy.run(acme.clone(), add_note("second")).await.unwrap();
        assert_eq!(
            servers.psql(new, &acme_db, "SELECT count(*) FROM notes"),
            "3"
        );
        assert!(tenancy.store().find(&acme.id).await.unwrap().is_some());

        // The other replica was pointed at the new primary and replicates its writes.
        servers.wait("the other replica follows the new primary", || {
            servers.streaming(other)
                && servers
                    .try_psql(other, &acme_db, "SELECT count(*) FROM notes")
                    .as_deref()
                    == Some("3")
        });

        // The old primary comes back: fenced.
        servers.start(0);
        tenancy.replicas().check().await;
        assert_eq!(role(&tenancy, &n0), Role::Fenced);
        assert_eq!(
            servers.psql(0, "postgres", "SHOW default_transaction_read_only"),
            "on"
        );

        assert!(
            events_named("ServerFenced").contains(&format!("ServerFenced {n0}")),
            "{:?}",
            EVENTS.lock().unwrap()
        );
        let changed = events_named("PrimaryChanged");
        assert!(!changed.is_empty());
        assert!(
            changed
                .iter()
                .all(|event| *event == format!("PrimaryChanged {promoted}")),
            "{changed:?}"
        );

        // The agent on its host rejoins it as a replica of the new primary, by itself.
        let agent = |node: usize| {
            format!(
                "tenants:cluster:agent --once --server {} --data-dir {} --bindir {}",
                servers.address(node),
                servers.data(node).display(),
                servers.bindir.display()
            )
        };
        app.command(&agent(0))
            .await
            .assert_successful()
            .assert_output_contains("Rewinding")
            .assert_output_missing("pg_basebackup");
        servers.wait("the old primary streams again", || {
            servers.in_recovery(0) && servers.streaming(0)
        });
        servers.wait("it caught up", || {
            servers
                .try_psql(0, &acme_db, "SELECT count(*) FROM notes")
                .as_deref()
                == Some("3")
        });
        tenancy.replicas().check().await;
        assert_eq!(role(&tenancy, &n0), Role::Replica);
        app.command(&agent(0))
            .await
            .assert_successful()
            .assert_output_missing("Rejoined");
        assert_eq!(
            servers.psql(0, "postgres", "SHOW default_transaction_read_only"),
            "off"
        );

        // Switch back to the preferred primary without losing a write.
        app.command("tenants:cluster:switchover")
            .await
            .assert_successful();
        assert_eq!(
            events_named("PrimarySwitchedOver"),
            [format!("PrimarySwitchedOver {promoted} {n0}")]
        );
        assert!(
            events_named("ReplicaHealthChanged")
                .iter()
                .any(|event| event.ends_with(" false")),
            "a replica that lost its primary went out of rotation: {:?}",
            EVENTS.lock().unwrap()
        );
        tenancy.replicas().check().await;
        assert_eq!(tenancy.replicas().cluster().primary(), Some(n0.clone()));
        assert!(!servers.in_recovery(0));
        tenancy.run(acme.clone(), add_note("third")).await.unwrap();
        assert_eq!(servers.psql(0, &acme_db, "SELECT count(*) FROM notes"), "4");
        assert_eq!(
            role(&tenancy, &promoted),
            Role::Fenced,
            "the interim primary is fenced"
        );
        servers.wait(
            "the other replica follows the preferred primary again",
            || {
                servers
                    .try_psql(other, &acme_db, "SELECT count(*) FROM notes")
                    .as_deref()
                    == Some("4")
            },
        );

        // A replica that stopped is started again by its agent: here the standalone binary, with
        // nothing but the environment, as on a database host without the application.
        servers.kill(other);
        tenancy.replicas().check().await;
        let output = agent_binary(&servers, &host_envs, &agent(other));
        assert!(
            output.status.success() && text(&output).contains("Started the replica"),
            "{}",
            text(&output)
        );
        servers.wait("the restarted replica streams", || servers.streaming(other));
        app.command("tenants:cluster")
            .await
            .assert_successful()
            .assert_output_contains(n0.as_str())
            .assert_output_contains("switched over");
    })
    .await;
}

/// A replica that carries `synchronous_standby_names` (rejoined or cloned from a primary that had
/// it) and is promoted with no other replica must not hold commits waiting for one.
#[cfg(feature = "redis")]
#[tokio::test(flavor = "multi_thread")]
async fn a_promoted_replica_does_not_wait_for_a_missing_replica() {
    let Some(redis) = common::env("TENANCY_TEST_REDIS_URL") else {
        common::skip("TENANCY_TEST_REDIS_URL isn't set (run scripts/test-services.sh up)");
        return;
    };
    let Some(servers) = start_servers("s", 1) else {
        return;
    };
    let n1 = servers.address(1);
    let app = app(
        &servers,
        "sync",
        vec![
            ("TENANCY_FAILOVER", "auto".to_owned()),
            ("TENANCY_FAILOVER_AFTER", "1".to_owned()),
            ("REDIS_URL", redis),
            ("TENANCY_CENTRAL_CACHE_STORE", "redis".to_owned()),
        ],
    )
    .create();
    common::with_central(&app, "sync", async |tenancy: Tenancy| {
        let acme = Provisioner::new(tenancy.clone())
            .provision(Tenant::new(0))
            .await
            .unwrap();
        tenancy.run(acme.clone(), add_note("first")).await.unwrap();
        // As a clone of a synchronous primary would have it.
        servers.psql(
            1,
            "postgres",
            "ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 (*)'",
        );
        servers.psql(1, "postgres", "SELECT pg_reload_conf()");
        tenancy.replicas().check().await;

        servers.kill(0);
        let deadline = Instant::now() + Duration::from_secs(60);
        while tenancy.replicas().cluster().primary().as_deref() != Some(n1.as_str()) {
            assert!(Instant::now() < deadline, "nothing was promoted");
            tenancy.replicas().check().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::timeout(
            Duration::from_secs(3),
            tenancy.run(acme.clone(), add_note("after")),
        )
        .await
        .expect("the first write on the new primary didn't wait for a replica")
        .unwrap();
    })
    .await;
}

/// With no waiting for a primary (`TENANCY_FAILOVER_WAIT=0`), work that starts while the primary
/// is down fails; `run_with_retry` runs it again in a new scope until the promoted replica takes
/// it.
#[cfg(feature = "redis")]
#[tokio::test(flavor = "multi_thread")]
async fn work_interrupted_by_a_failover_is_retried_on_the_new_primary() {
    let Some(redis) = common::env("TENANCY_TEST_REDIS_URL") else {
        common::skip("TENANCY_TEST_REDIS_URL isn't set (run scripts/test-services.sh up)");
        return;
    };
    let Some(servers) = start_servers("r", 1) else {
        return;
    };
    let app = app(
        &servers,
        "retry",
        vec![
            ("TENANCY_FAILOVER", "auto".to_owned()),
            ("TENANCY_FAILOVER_AFTER", "2".to_owned()),
            ("TENANCY_FAILOVER_WAIT", "0".to_owned()),
            ("REDIS_URL", redis),
            ("TENANCY_CENTRAL_CACHE_STORE", "redis".to_owned()),
        ],
    )
    .create();
    common::with_central(&app, "retry", async |tenancy: Tenancy| {
        let acme = Provisioner::new(tenancy.clone())
            .provision(Tenant::new(0))
            .await
            .unwrap();
        let acme_db = tenancy::bootstrap::database::database_name(&tenancy, &acme).unwrap();
        tenancy.run(acme.clone(), add_note("first")).await.unwrap();
        tenancy.replicas().check().await;

        // The primary dies between a transaction's write and its COMMIT: the work may or may not
        // have committed, so the error must never read as safe to run again.
        let commit_error = tenancy
            .run(acme.clone(), async {
                let connection = laravel::db::manager().default_connection().unwrap();
                let mut transaction = connection.begin().await.unwrap();
                transaction
                    .query("INSERT INTO notes (body) VALUES ($1)")
                    .bind("in flight".to_owned())
                    .statement()
                    .await
                    .unwrap();
                servers.kill(0);
                transaction.commit().await.expect_err("the primary is gone")
            })
            .await
            .unwrap();
        let class = tenancy::retry::classify(&commit_error);
        assert_ne!(
            class,
            Some(tenancy::retry::Transient::Safe),
            "{commit_error:#}"
        );
        assert!(
            !tenancy::retry::Retry::new().retries(&commit_error),
            "{commit_error:#}"
        );

        // Without retrying, the write fails: no primary answers and nothing waits for one.
        assert!(!matches!(
            tenancy.run(acme.clone(), try_add_note("lost")).await,
            Ok(Ok(()))
        ));

        let mut attempts = 0;
        tenancy
            .run_with_retry(
                acme.clone(),
                tenancy::retry::Retry::new()
                    .attempts(100)
                    .backoff(Duration::from_millis(200), Duration::from_millis(200)),
                || {
                    attempts += 1;
                    try_add_note("retried")
                },
            )
            .await
            .expect("retried until the promoted replica took the write");
        assert!(attempts > 1, "the first attempts failed");
        assert!(!servers.in_recovery(1), "n1 was promoted");
        assert_eq!(
            servers.psql(1, &acme_db, "SELECT body FROM notes ORDER BY id"),
            "first\nretried"
        );

        // An error that isn't transient is returned at once.
        let mut calls = 0;
        let refused = tenancy
            .run_with_retry(acme.clone(), tenancy::retry::Retry::new(), || {
                calls += 1;
                async { Err::<(), _>(laravel::Error::msg("not a database error")) }
            })
            .await;
        assert!(refused.is_err());
        assert_eq!(calls, 1);
    })
    .await;
}

async fn try_add_note(body: &str) -> laravel::Result<()> {
    laravel::db::manager()
        .default_connection()?
        .query("INSERT INTO notes (body) VALUES ($1)")
        .bind(body.to_owned())
        .statement()
        .await
        .map(|_| ())
}
