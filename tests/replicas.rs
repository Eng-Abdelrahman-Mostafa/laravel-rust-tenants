//! Read replicas against a real PostgreSQL primary and a streaming replica.
//!
//! The test builds its own pair: `initdb` a primary, `pg_basebackup -R` a replica from it, both
//! plain user processes on free ports with their data in a throwaway `lrt_repl_*` directory that
//! is stopped and deleted at the end, whatever happens. The binaries come from
//! `TENANCY_TEST_PG_BINDIR`, `pg_config --bindir`, or `PATH`; the test skips without them (and
//! fails in strict mode).
//!
//! It then kills the replica (reads fall back to the primary), starts it again (it rejoins after
//! the configured number of passing checks), pauses its replay until it lags past the limit (it
//! is taken out), and, with Redis, checks that two monitors share health through the central
//! cache store without both checking.

#![cfg(feature = "postgres")]

mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use tenancy::model::keys;
use tenancy::provision::Provisioner;
use tenancy::{Tenancy, TenancyConfig, TenancyServiceProvider, Tenant};

const ADMIN: &str = "lrt_admin";

/// A primary and a streaming replica, stopped and deleted on drop.
struct Pair {
    bindir: PathBuf,
    dir: PathBuf,
    primary_port: u16,
    replica_port: u16,
}

impl Pair {
    fn bin(&self, name: &str) -> PathBuf {
        self.bindir.join(name)
    }

    fn primary_dir(&self) -> PathBuf {
        self.dir.join("primary")
    }

    fn replica_dir(&self) -> PathBuf {
        self.dir.join("replica")
    }

    fn pg_ctl(&self, data: &Path, args: &[&str]) -> Output {
        Command::new(self.bin("pg_ctl"))
            .arg("-D")
            .arg(data)
            .args(args)
            .output()
            .expect("pg_ctl runs")
    }

    fn start_replica(&self) {
        let log = self.dir.join("replica.log");
        let out = self.pg_ctl(
            &self.replica_dir(),
            &["-l", log.to_str().unwrap(), "-w", "-t", "60", "start"],
        );
        assert!(out.status.success(), "replica start: {}", text(&out));
    }

    fn kill_replica(&self) {
        let out = self.pg_ctl(&self.replica_dir(), &["-m", "immediate", "-w", "stop"]);
        assert!(out.status.success(), "replica stop: {}", text(&out));
    }

    /// Run `sql` on `port` in `database` as the admin role and return the trimmed output.
    fn psql(&self, port: u16, database: &str, sql: &str) -> String {
        let out = Command::new(self.bin("psql"))
            .args(["-h", "127.0.0.1", "-p", &port.to_string(), "-U", ADMIN])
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
        assert!(out.status.success(), "{sql}: {}", text(&out));
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn primary_url(&self, database: &str) -> String {
        format!(
            "postgres://{ADMIN}@127.0.0.1:{}/{database}",
            self.primary_port
        )
    }

    fn replica_address(&self) -> String {
        format!("127.0.0.1:{}", self.replica_port)
    }

    /// Wait until the replica has replayed everything the primary has written.
    fn wait_for_catch_up(&self) {
        let target = self.psql(
            self.primary_port,
            "postgres",
            "SELECT pg_current_wal_flush_lsn()",
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let caught_up = self.psql(
                self.replica_port,
                "postgres",
                &format!("SELECT pg_last_wal_replay_lsn() >= '{target}'::pg_lsn"),
            );
            if caught_up == "t" {
                return;
            }
            assert!(Instant::now() < deadline, "the replica didn't catch up");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        for data in [self.replica_dir(), self.primary_dir()] {
            if data.join("postmaster.pid").exists() {
                let _ = self.pg_ctl(&data, &["-m", "immediate", "-w", "stop"]);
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

/// Where `initdb`, `pg_ctl`, `pg_basebackup` and `psql` live, if anywhere.
fn bindir() -> Option<PathBuf> {
    let has_all = |dir: &Path| {
        ["initdb", "pg_ctl", "pg_basebackup", "psql"]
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

/// Start a primary and a replica of it, or `None` (skipping) when the binaries are missing.
fn start_pair(label: &str) -> Option<Pair> {
    if common::env("TENANCY_TEST_SKIP_POSTGRES").is_some() {
        common::skip("TENANCY_TEST_SKIP_POSTGRES is set");
        return None;
    }
    let Some(bindir) = bindir() else {
        common::skip("initdb/pg_ctl/pg_basebackup/psql weren't found (set TENANCY_TEST_PG_BINDIR)");
        return None;
    };
    // A short path: the Unix socket lives in it.
    let dir = PathBuf::from(format!(
        "/tmp/lrt_repl_{label}_{}",
        tenancy::testing::run_id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let pair = Pair {
        bindir,
        dir,
        primary_port: free_port(),
        replica_port: free_port(),
    };

    let out = Command::new(pair.bin("initdb"))
        .arg("-D")
        .arg(pair.primary_dir())
        .args(["-U", ADMIN, "--auth=trust", "--encoding=UTF8", "--locale=C"])
        .output()
        .expect("initdb runs");
    assert!(out.status.success(), "initdb: {}", text(&out));
    let settings = |port: u16| {
        format!(
            "\nport = {port}\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = '{}'\n\
             wal_level = replica\nmax_wal_senders = 5\nhot_standby = on\nfsync = off\n\
             full_page_writes = off\n",
            pair.dir.display()
        )
    };
    append(
        &pair.primary_dir().join("postgresql.conf"),
        &settings(pair.primary_port),
    );
    let log = pair.dir.join("primary.log");
    let out = pair.pg_ctl(
        &pair.primary_dir(),
        &["-l", log.to_str().unwrap(), "-w", "-t", "60", "start"],
    );
    assert!(out.status.success(), "primary start: {}", text(&out));

    let out = Command::new(pair.bin("pg_basebackup"))
        .args([
            "-h",
            "127.0.0.1",
            "-p",
            &pair.primary_port.to_string(),
            "-U",
            ADMIN,
        ])
        .arg("-D")
        .arg(pair.replica_dir())
        .args(["-R", "-X", "stream"])
        .output()
        .expect("pg_basebackup runs");
    assert!(out.status.success(), "pg_basebackup: {}", text(&out));
    append(
        &pair.replica_dir().join("postgresql.conf"),
        &settings(pair.replica_port),
    );
    pair.start_replica();
    assert_eq!(
        pair.psql(pair.replica_port, "postgres", "SELECT pg_is_in_recovery()"),
        "t"
    );
    Some(pair)
}

fn append(file: &Path, text: &str) {
    use std::io::Write as _;
    let mut file = std::fs::OpenOptions::new().append(true).open(file).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// An application whose central database lives on the pair's primary.
fn app(pair: &Pair, label: &str, extra: Vec<(&'static str, String)>) -> ApplicationBuilder {
    let central = tenancy::testing::database_name(label);
    let mut envs = vec![
        ("DB_CONNECTION", "postgres".to_owned()),
        ("DATABASE_URL", pair.primary_url(&central)),
        ("CACHE_STORE", "memory".to_owned()),
        ("QUEUE_CONNECTION", "sync".to_owned()),
        ("SESSION_DRIVER", "memory".to_owned()),
        ("TENANCY_CENTRAL_DOMAINS", "central.test".to_owned()),
        ("TENANCY_READ_HOSTS", pair.replica_address()),
        // Checks run when the test says so.
        ("TENANCY_REPLICA_CHECK_INTERVAL", "0".to_owned()),
        ("TENANCY_REPLICA_MAX_LAG", "1".to_owned()),
        ("TENANCY_REPLICA_RISE", "2".to_owned()),
        ("TENANCY_REPLICA_FALL", "1".to_owned()),
    ];
    envs.extend(extra);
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

/// Where the scope's reads go: the connection name, whether the server is a replica, and the
/// database.
async fn reads() -> (String, bool, String) {
    let connection = laravel::db::manager().default_connection().unwrap();
    let row = connection
        .query("SELECT pg_is_in_recovery() AS replica, current_database()::text AS db")
        .select_one()
        .await
        .unwrap()
        .unwrap();
    (
        connection.name().to_owned(),
        row.try_get::<bool>("replica").unwrap(),
        row.try_get::<String>("db").unwrap(),
    )
}

async fn notes() -> i64 {
    laravel::db::manager()
        .default_connection()
        .unwrap()
        .query("SELECT count(*)::bigint AS n FROM notes")
        .select_one()
        .await
        .unwrap()
        .unwrap()
        .try_get::<i64>("n")
        .unwrap()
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

fn status_of(
    statuses: &[tenancy::replicas::ReplicaStatus],
    key: &str,
) -> tenancy::replicas::ReplicaStatus {
    statuses
        .iter()
        .find(|status| status.replica == key)
        .cloned()
        .unwrap_or_else(|| panic!("no status for {key} in {statuses:?}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_follow_replica_health() {
    let Some(pair) = start_pair("a") else {
        return;
    };
    let replica = pair.replica_address();
    let app = app(&pair, "repl", Vec::new()).create();
    common::with_central(&app, "repl", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let family = tenancy::bootstrap::database::database_connection_name(&acme);
        let acme_db = tenancy::bootstrap::database::database_name(&tenancy, &acme).unwrap();
        tenancy.run(acme.clone(), add_note("first")).await.unwrap();
        pair.wait_for_catch_up();

        // Unknown until checked: the primary.
        let (name, on_replica, _) = tenancy.run(acme.clone(), reads()).await.unwrap();
        assert_eq!(name, family);
        assert!(!on_replica, "an unchecked replica isn't used");

        // Healthy: reads go to the replica, in the tenant's own database.
        let statuses = tenancy.replicas().check().await;
        assert!(status_of(&statuses, &replica).up, "{statuses:?}");
        let (name, on_replica, db) = tenancy.run(acme.clone(), reads()).await.unwrap();
        assert!(name.starts_with(&format!("{family}_r")), "{name}");
        assert!(on_replica);
        assert_eq!(db, acme_db);
        assert_eq!(tenancy.run(acme.clone(), notes()).await.unwrap(), 1);
        let replica_pool = name;

        // Sticky: after a write, the scope reads its own write from the primary.
        let (_, after_write, _) = tenancy
            .run(acme.clone(), async {
                add_note("second").await;
                reads().await
            })
            .await
            .unwrap();
        assert!(!after_write, "reads after a write stick to the primary");

        // Admin paths never use a replica.
        let (name, on_replica, _) = tenancy.run_on_primary(acme.clone(), reads()).await.unwrap();
        assert_eq!(name, family);
        assert!(!on_replica);

        // The replica dies: once checked, reads fall back to the primary and the replica pool
        // is closed (no scope holds it).
        pair.kill_replica();
        let status = status_of(&tenancy.replicas().check().await, &replica);
        assert!(!status.up);
        assert!(status.error.is_some());
        let (name, on_replica, _) = tenancy.run(acme.clone(), reads()).await.unwrap();
        assert_eq!(name, family);
        assert!(!on_replica);
        assert_eq!(tenancy.run(acme.clone(), notes()).await.unwrap(), 2);
        assert!(
            !tenancy.registry().is_open(&replica_pool),
            "the superseded pool closed"
        );

        // It comes back: one passing check isn't enough (rise = 2), two are.
        pair.start_replica();
        pair.wait_for_catch_up();
        let status = status_of(&tenancy.replicas().check().await, &replica);
        assert!(!status.up && status.passes == 1, "{status:?}");
        assert!(!tenancy.run(acme.clone(), reads()).await.unwrap().1);
        assert!(status_of(&tenancy.replicas().check().await, &replica).up);
        let (name, on_replica, _) = tenancy.run(acme.clone(), reads()).await.unwrap();
        assert_eq!(name, replica_pool, "the same set gets the same pool name");
        assert!(on_replica);
        assert_eq!(tenancy.run(acme.clone(), notes()).await.unwrap(), 2);

        // Lag: pause replay, write on the primary, wait past the limit (1s).
        pair.psql(
            pair.replica_port,
            "postgres",
            "SELECT pg_wal_replay_pause()",
        );
        tenancy.run(acme.clone(), add_note("third")).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let status = status_of(&tenancy.replicas().check().await, &replica);
        assert!(!status.up, "{status:?}");
        assert!(status.lag_ms.unwrap() > 1000, "{status:?}");
        assert!(
            status.error.as_deref().unwrap().contains("lags"),
            "{status:?}"
        );
        let (name, on_replica, _) = tenancy.run(acme.clone(), reads()).await.unwrap();
        assert_eq!(name, family);
        assert!(!on_replica);
        assert_eq!(
            tenancy.run(acme.clone(), notes()).await.unwrap(),
            3,
            "the primary is current"
        );

        pair.psql(
            pair.replica_port,
            "postgres",
            "SELECT pg_wal_replay_resume()",
        );
        pair.wait_for_catch_up();
        tenancy.replicas().check().await;
        let status = status_of(&tenancy.replicas().check().await, &replica);
        assert!(status.up, "{status:?}");
        assert!(status.lag_ms.unwrap() < 1000, "{status:?}");
        assert!(tenancy.run(acme.clone(), reads()).await.unwrap().1);
        assert_eq!(tenancy.run(acme.clone(), notes()).await.unwrap(), 3);

        // Per tenant: an empty list opts out; a URL entry is pointed at the tenant's database.
        let solo = provisioner
            .provision(Tenant::new(0).with(keys::READ_HOSTS, ""))
            .await
            .unwrap();
        pair.wait_for_catch_up();
        let (name, on_replica, _) = tenancy.run(solo.clone(), reads()).await.unwrap();
        assert_eq!(
            name,
            tenancy::bootstrap::database::database_connection_name(&solo)
        );
        assert!(!on_replica);

        let url = format!("postgres://{ADMIN}@{replica}/postgres");
        let own = provisioner
            .provision(Tenant::new(0).with(keys::READ_HOSTS, serde_json::json!([url])))
            .await
            .unwrap();
        pair.wait_for_catch_up();
        let (_, on_replica, db) = tenancy.run(own.clone(), reads()).await.unwrap();
        assert!(on_replica);
        assert_eq!(
            db,
            tenancy::bootstrap::database::database_name(&tenancy, &own).unwrap()
        );

        // The command lists the server, its state, and who uses it.
        app.command("tenants:replicas")
            .await
            .assert_successful()
            .assert_output_contains(replica.as_str())
            .assert_output_contains("up")
            .assert_output_contains("default");
        pair.kill_replica();
        app.command("tenants:replicas --strict")
            .await
            .assert_exit_code(1)
            .assert_output_contains("down");

        // Purging closes every variant of the tenant's pool.
        tenancy.registry().forget_family(&family);
        assert!(tenancy.registry().variants(&family).is_empty());
    })
    .await;
}

/// With a shared central cache store (Redis), two monitors (as two processes would have) see the
/// same health, and only one of them checks per interval.
#[cfg(feature = "redis")]
#[tokio::test(flavor = "multi_thread")]
async fn replica_health_is_shared_through_redis() {
    let Some(redis) = common::env("TENANCY_TEST_REDIS_URL") else {
        common::skip("TENANCY_TEST_REDIS_URL isn't set (run scripts/test-services.sh up)");
        return;
    };
    use tenancy::replicas::Replica;

    let Some(pair) = start_pair("b") else {
        return;
    };
    let replica = pair.replica_address();
    let app = app(
        &pair,
        "replredis",
        vec![
            ("REDIS_URL", redis),
            ("TENANCY_CENTRAL_CACHE_STORE", "redis".to_owned()),
        ],
    )
    .create();
    common::with_central(&app, "replredis", async |tenancy: Tenancy| {
        let mut config = tenancy.config().clone();
        config.replicas.check_interval = Duration::from_secs(30);
        let first = Tenancy::builder(config.clone()).build();
        let second = Tenancy::builder(config).build();
        let base = tenancy::bootstrap::database::template_config(&tenancy, None).unwrap();
        let entry = Replica::parse(&replica).unwrap();
        first.replicas().track(&base, &entry).unwrap();
        second.replicas().track(&base, &entry).unwrap();
        assert!(first.replicas().is_shared());

        // The first monitor takes the check lock and checks; the second reads its result.
        first.replicas().refresh().await;
        second.replicas().refresh().await;
        let checked = first.replicas().status(&replica).unwrap();
        assert!(checked.up);
        assert_eq!(
            second.replicas().status(&replica).as_ref(),
            Some(&checked),
            "the second monitor took the shared result instead of checking"
        );

        // A forced check by the first is seen by the second while the lock still holds.
        pair.kill_replica();
        let down = status_of(&first.replicas().check().await, &replica);
        assert!(!down.up);
        second.replicas().refresh().await;
        assert_eq!(second.replicas().status(&replica), Some(down));
        let shared = second.replicas().shared_statuses().await;
        assert!(shared.iter().any(
            |(key, status)| key == &replica && status.as_ref().is_some_and(|status| !status.up)
        ));
    })
    .await;
}
