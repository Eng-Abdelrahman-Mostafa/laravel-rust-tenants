//! Tests that need real processes: `tenants:run` (which starts this binary once per tenant), its
//! `--tenant-time` and `--without-overlapping` options, and a real `queue:work` worker running
//! tenant jobs from the `database` driver on PostgreSQL and, when `TENANCY_TEST_REDIS_URL` is set
//! (and the `redis` feature is on), from the `redis` driver.
//!
//! This target has no libtest harness (`harness = false`): the same binary is both the test driver
//! and the application the commands start. Run as `<binary> --no-interaction <command>`, it is the
//! application; otherwise it runs the scenarios below in order and exits non-zero on the first
//! failure. Everything it creates is named `lrt_*` and removed at the end.

mod common;

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use tenancy::provision::Provisioner;
use tenancy::queue::{InTenant, TenantKey, WithoutOverlapping};
use tenancy::{Tenancy, TenancyConfig, TenancyServiceProvider, Tenant, TenantId};

laravel::db::migrations!(fn process_migrations = "tests/fixtures/process_migrations");

const LABEL: &str = "proc";

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

/// The application, configured only from `LRT_PROC_*` process variables so that every process
/// this binary starts (they inherit the environment) sees the same databases.
fn app(queue: &str, cache: &str) -> ApplicationBuilder {
    let mut envs = vec![
        ("DB_CONNECTION", "postgres".to_owned()),
        ("DATABASE_URL", var("LRT_PROC_DATABASE_URL")),
        ("CACHE_STORE", cache.to_owned()),
        ("QUEUE_CONNECTION", queue.to_owned()),
        ("SESSION_DRIVER", "memory".to_owned()),
        ("TENANCY_CENTRAL_DOMAINS", "central.test".to_owned()),
    ];
    if let Some(redis) = common::env("TENANCY_TEST_REDIS_URL") {
        envs.push(("REDIS_URL", redis));
        envs.push(("REDIS_QUEUE", format!("lrt_{}", var("LRT_PROC_RUN"))));
    }
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs(envs)
        .with_config(|config, _| {
            let tenancy = config.section_mut::<TenancyConfig>();
            tenancy.database.database_prefix = "lrt_t".to_owned();
            tenancy.database.database_suffix = var("LRT_PROC_DB_SUFFIX");
        })
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new().bootstrappers(common::default_tenancy));
        })
        .with_commands(|commands, _| {
            commands.add::<NoteCommand>();
            commands.add::<HoldCommand>();
        })
        // What an application registers to run a command for every tenant each minute.
        .with_schedule(|schedule, _| {
            schedule
                .command(
                    tenancy::schedule::PerTenant::new("probe:note sched")
                        .without_overlapping()
                        .concurrency(2)
                        .command_line(),
                )
                .every_minute();
        })
}

fn child_app() -> ApplicationBuilder {
    let queue = std::env::var("LRT_PROC_QUEUE").unwrap_or_else(|_| "database".into());
    let cache = std::env::var("LRT_PROC_CACHE").unwrap_or_else(|_| "database".into());
    app(&queue, &cache)
}

fn main() -> ExitCode {
    if std::env::args().nth(1).as_deref() == Some("--no-interaction") {
        return child_app().create().run();
    }
    if !matches!(
        std::panic::catch_unwind(common::postgres_available),
        Ok(true)
    ) {
        return if common::strict() {
            ExitCode::FAILURE
        } else {
            ExitCode::SUCCESS
        };
    }
    let central = tenancy::testing::database_name(LABEL);
    let dir = std::env::temp_dir().join(format!("lrt_proc_{}", tenancy::testing::run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    // SAFETY: single-threaded here; no runtime or other thread exists yet.
    unsafe {
        std::env::set_var(
            "LRT_PROC_DATABASE_URL",
            format!("{}/{central}", common::server_url()),
        );
        std::env::set_var(
            "LRT_PROC_DB_SUFFIX",
            format!("_{LABEL}{}", tenancy::testing::database_suffix()),
        );
        std::env::set_var("LRT_PROC_RUN", tenancy::testing::run_id());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let outcome = std::panic::catch_unwind(|| runtime.block_on(scenarios(&dir)));
    let _ = std::fs::remove_dir_all(&dir);
    match outcome {
        Ok(()) => {
            println!("process tests: ok");
            ExitCode::SUCCESS
        }
        Err(_) => ExitCode::FAILURE,
    }
}

// ---------------------------------------------------------------------------------------------
// Commands the child processes run.

async fn insert_note(body: &str) -> laravel::Result<()> {
    tenancy::db::connection()?
        .query("INSERT INTO notes (body) VALUES ($1)")
        .bind(body.to_owned())
        .statement()
        .await
        .map(|_| ())
}

fn current() -> String {
    tenancy::current_id().map_or_else(|| "central".to_owned(), |id| id.to_string())
}

/// Write `<body>:<tenant>` into the current tenant's `notes`.
#[derive(Debug, clap::Parser)]
#[command(name = "probe:note")]
struct NoteCommand {
    body: String,
}

#[laravel::console::command]
impl NoteCommand {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        insert_note(&format!("{}:{}", self.body, current())).await?;
        console.line(format!("noted in {}", current()));
        Ok(0)
    }
}

/// Mark `<dir>/<tenant>.started`, wait for `<dir>/release`, then write `held:<tenant>`.
#[derive(Debug, clap::Parser)]
#[command(name = "probe:hold")]
struct HoldCommand {
    dir: PathBuf,
}

#[laravel::console::command]
impl HoldCommand {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let tenant = current();
        std::fs::write(self.dir.join(format!("{tenant}.started")), b"")?;
        let release = self.dir.join("release");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !release.exists() {
            if std::time::Instant::now() > deadline {
                return Err(laravel::Error::msg("never released"));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        insert_note(&format!("held:{tenant}")).await?;
        console.line(format!("held in {tenant}"));
        Ok(0)
    }
}

// ---------------------------------------------------------------------------------------------
// Jobs the worker runs. They report into the central `lrt_probe` table.

async fn record(label: &str, extra: &str) -> laravel::Result<()> {
    let database: String = tenancy::db::connection()?
        .query("SELECT current_database() AS name")
        .select_one()
        .await?
        .expect("a row")
        .try_get("name")?;
    let app_name = tenancy::overrides::<String>("app.name").unwrap_or_default();
    Tenancy::current_instance()
        .await?
        .central_db()?
        .query(
            "INSERT INTO lrt_probe (label, tenant, db, app_name, extra) VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(label.to_owned())
        .bind(current())
        .bind(database)
        .bind(app_name)
        .bind(extra.to_owned())
        .statement()
        .await
        .map(|_| ())
}

/// Runs in its tenant (`InTenant`).
#[derive(laravel::queue::Queueable)]
pub struct TenantProbe {
    pub tenant: TenantKey,
    pub label: String,
}

#[laravel::queue::job]
impl TenantProbe {
    fn middleware(&self) -> impl laravel::queue::IntoMiddleware {
        InTenant(self.tenant.clone())
    }

    async fn handle(self) -> laravel::Result<()> {
        record(&self.label, "").await
    }
}

/// No tenant middleware: must run in central.
#[derive(laravel::queue::Queueable)]
pub struct CentralProbe {
    pub label: String,
}

#[laravel::queue::job]
impl CentralProbe {
    async fn handle(self) -> laravel::Result<()> {
        record(&self.label, "").await
    }
}

fn millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

/// Holds the per-tenant `WithoutOverlapping` lock for 1.5 seconds and records when it ran. A
/// release counts as a try, so the job allows several.
#[derive(laravel::queue::Queueable)]
pub struct OverlapProbe {
    pub tenant: TenantKey,
    pub label: String,
}

#[laravel::queue::job(tries = 5)]
impl OverlapProbe {
    fn middleware(&self) -> impl laravel::queue::IntoMiddleware {
        (
            InTenant(self.tenant.clone()),
            WithoutOverlapping::new(&self.tenant, "probe", Duration::from_secs(60))
                .retry_after(Duration::from_secs(1)),
        )
    }

    async fn handle(self) -> laravel::Result<()> {
        let started = millis();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        record(&self.label, &format!("{started}-{}", millis())).await
    }
}

// ---------------------------------------------------------------------------------------------
// The driver.

fn exe() -> PathBuf {
    std::env::current_exe().unwrap()
}

/// Run `args` as a separate application process.
fn child(args: &[&str], queue: &str, cache: &str) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(exe());
    command
        .arg("--no-interaction")
        .args(args)
        .env("LRT_PROC_QUEUE", queue)
        .env("LRT_PROC_CACHE", cache)
        .kill_on_drop(true);
    command
}

async fn output(mut command: tokio::process::Command) -> (bool, String) {
    let output = command.output().await.unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status.success(), text)
}

async fn notes(tenancy: &Tenancy, tenant: &Tenant) -> Vec<String> {
    tenancy
        .run(tenant.clone(), async {
            tenancy::db::connection()
                .unwrap()
                .query("SELECT body FROM notes ORDER BY id")
                .select()
                .await
                .unwrap()
                .iter()
                .map(|row| row.try_get::<String>("body").unwrap())
                .collect::<Vec<_>>()
        })
        .await
        .unwrap()
}

async fn clear_notes(tenancy: &Tenancy, tenants: &[&Tenant]) {
    for tenant in tenants {
        tenancy
            .run((*tenant).clone(), async {
                tenancy::db::connection()
                    .unwrap()
                    .query("DELETE FROM notes")
                    .statement()
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
    }
}

async fn wait_for(path: &Path) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !path.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "{} never appeared",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

struct Probe {
    label: String,
    tenant: String,
    db: String,
    app_name: String,
    extra: String,
}

async fn probes(tenancy: &Tenancy) -> Vec<Probe> {
    tenancy
        .central_db()
        .unwrap()
        .query("SELECT label, tenant, db, app_name, extra FROM lrt_probe ORDER BY id")
        .select()
        .await
        .unwrap()
        .iter()
        .map(|row| Probe {
            label: row.try_get("label").unwrap(),
            tenant: row.try_get("tenant").unwrap(),
            db: row.try_get("db").unwrap(),
            app_name: row.try_get("app_name").unwrap(),
            extra: row.try_get("extra").unwrap(),
        })
        .collect()
}

async fn count(tenancy: &Tenancy, table: &str) -> i64 {
    let sql = match table {
        "jobs" => "SELECT count(*) AS n FROM jobs",
        "failed_jobs" => "SELECT count(*) AS n FROM failed_jobs",
        other => panic!("unexpected table {other}"),
    };
    tenancy
        .central_db()
        .unwrap()
        .query(sql)
        .select_one()
        .await
        .unwrap()
        .unwrap()
        .try_get("n")
        .unwrap()
}

fn step(name: &str) {
    println!("process test: {name}");
}

async fn scenarios(dir: &Path) {
    let app = app("database", "database").create();
    common::with_central(&app, LABEL, async |tenancy: Tenancy| {
        let connection = tenancy.central_db().unwrap();
        laravel_database::db::migrations::Migrator {
            connection: connection.clone(),
            migrations: &process_migrations(),
        }
        .migrate(|_| {})
        .await
        .unwrap();
        connection
            .query(
                "CREATE TABLE lrt_probe (id bigserial PRIMARY KEY, label text NOT NULL, \
                 tenant text NOT NULL, db text NOT NULL, app_name text NOT NULL, extra text NOT NULL)",
            )
            .statement()
            .await
            .unwrap();
        let central_name = tenancy::testing::database_name(LABEL);

        let provisioner = Provisioner::new(tenancy.clone());
        let overrides = |name: &str| serde_json::json!({ "app.name": name });
        let kolkata = provisioner
            .provision(
                Tenant::new(0)
                    .with("timezone", "Asia/Kolkata")
                    .with("tenancy_overrides", overrides("Acme")),
            )
            .await
            .unwrap();
        let tokyo = provisioner
            .provision(
                Tenant::new(0)
                    .with("timezone", "Asia/Tokyo")
                    .with("tenancy_overrides", overrides("Globex")),
            )
            .await
            .unwrap();
        let utc = provisioner.provision(Tenant::new(0)).await.unwrap();
        let all = [&kolkata, &tokyo, &utc];
        let id = |tenant: &Tenant| tenant.id.to_string();

        step("tenants:run starts one process per tenant, inside that tenant");
        app.command("tenants:run --all probe:note run")
            .await
            .assert_successful()
            .assert_error_output_contains("3 succeeded, 0 failed, 0 skipped");
        for tenant in all {
            assert_eq!(notes(&tenancy, tenant).await, [format!("run:{}", id(tenant))]);
        }
        app.command(&format!("tenants:run --tenant {} probe:missing", id(&utc)))
            .await
            .assert_exit_code(1)
            .assert_error_output_contains("0 succeeded, 1 failed");
        clear_notes(&tenancy, &all).await;

        step("--tenant-time fires in each tenant's own time zone (injected clock)");
        // 07:00 UTC is 12:30 in Kolkata (+05:30) and 16:00 in Tokyo (+09:00).
        app.travel_to("2026-06-01T07:00:00Z".parse::<laravel::time::Timestamp>().unwrap());
        for (at, due) in [("12:30", &kolkata), ("16:00", &tokyo), ("07:00", &utc)] {
            app.command(&format!("tenants:run --all --tenant-time {at} probe:note at-{at}"))
                .await
                .assert_successful()
                .assert_error_output_contains("1 succeeded, 0 failed");
            for tenant in all {
                let expected = if tenant.id == due.id {
                    vec![format!("at-{at}:{}", id(tenant))]
                } else {
                    vec![]
                };
                assert_eq!(notes(&tenancy, tenant).await, expected, "at {at}");
            }
            clear_notes(&tenancy, &all).await;
        }
        // No tenant is at 08:00: nothing runs, and that is a success.
        app.command("tenants:run --all --tenant-time 08:00 probe:note none")
            .await
            .assert_successful();
        // The scheduled form (what `schedule.command(..)` runs) behaves the same.
        let scheduled = tenancy::schedule::PerTenant::new("probe:note sched")
            .at_tenant_time("12:30")
            .without_overlapping()
            .command_line();
        app.command(&scheduled).await.assert_successful();
        app.travel_back();
        assert_eq!(notes(&tenancy, &kolkata).await, [format!("sched:{}", id(&kolkata))]);
        assert!(notes(&tenancy, &tokyo).await.is_empty());
        assert!(notes(&tenancy, &utc).await.is_empty());
        clear_notes(&tenancy, &all).await;

        step("schedule:run starts the PerTenant command line for every tenant");
        let (ok, text) = output(child(&["schedule:run"], "database", "database")).await;
        assert!(ok, "{text}");
        for tenant in all {
            assert_eq!(notes(&tenancy, tenant).await, [format!("sched:{}", id(tenant))], "{text}");
        }
        clear_notes(&tenancy, &all).await;

        step("--without-overlapping: a second process skips a tenant still running, not others");
        let hold = dir.join("hold");
        std::fs::create_dir_all(&hold).unwrap();
        let hold_arg = hold.display().to_string();
        let run_for = |tenant: &Tenant| {
            child(
                &[
                    "tenants:run",
                    "--tenant",
                    &id(tenant),
                    "--without-overlapping",
                    "probe:hold",
                    &hold_arg,
                ],
                "database",
                "database",
            )
        };
        let mut first = run_for(&kolkata).spawn().unwrap();
        wait_for(&hold.join(format!("{}.started", id(&kolkata)))).await;
        let (ok, text) = output(run_for(&kolkata)).await;
        assert!(ok, "{text}");
        assert!(text.contains("still running from an earlier run; skipped"), "{text}");
        // Another tenant isn't blocked by the first tenant's lock.
        let mut other = run_for(&tokyo).spawn().unwrap();
        wait_for(&hold.join(format!("{}.started", id(&tokyo)))).await;
        std::fs::write(hold.join("release"), b"").unwrap();
        assert!(first.wait().await.unwrap().success());
        assert!(other.wait().await.unwrap().success());
        assert_eq!(notes(&tenancy, &kolkata).await, [format!("held:{}", id(&kolkata))]);
        assert_eq!(notes(&tenancy, &tokyo).await, [format!("held:{}", id(&tokyo))]);
        // A per-process store can't hold the lock between runs: refused, not silently ignored.
        let (ok, text) = output(child(
            &["tenants:run", "--all", "--without-overlapping", "probe:note", "x"],
            "database",
            "memory",
        ))
        .await;
        assert!(!ok && text.contains("needs a cache store that every process shares"), "{text}");
        // The lock was released: the next run goes ahead.
        let (ok, text) = output(run_for(&kolkata)).await;
        assert!(ok && !text.contains("still running"), "{text}");
        assert_eq!(notes(&tenancy, &kolkata).await.len(), 2);
        clear_notes(&tenancy, &all).await;

        step("queue:work (database driver): tenant jobs run in their tenant, central restored");
        worker_round(&tenancy, &app, "database", &kolkata, &tokyo, &central_name).await;

        step("queue:work: WithoutOverlapping serializes one tenant, not the others");
        for (tenant, label) in [(&kolkata, "k1"), (&kolkata, "k2"), (&tokyo, "t1")] {
            OverlapProbe {
                tenant: TenantKey::tenant(tenant.id.clone()),
                label: label.into(),
            }
            .dispatch()
            .await
            .unwrap();
        }
        let (ok, text) = output(child(
            &["queue:work", "--concurrency", "3", "--sleep", "1", "--max-time", "7"],
            "database",
            "database",
        ))
        .await;
        assert!(ok, "{text}");
        let runs = probes(&tenancy).await;
        let span = |label: &str| -> (u128, u128) {
            let probe = runs.iter().find(|p| p.label == label).expect(label);
            let (a, b) = probe.extra.split_once('-').unwrap();
            (a.parse().unwrap(), b.parse().unwrap())
        };
        let (k1, k2, t1) = (span("k1"), span("k2"), span("t1"));
        assert!(k1.1 <= k2.0 || k2.1 <= k1.0, "same-tenant jobs overlapped: {k1:?} {k2:?}");
        let first_k = if k1.0 < k2.0 { k1 } else { k2 };
        assert!(t1.0 < first_k.1 && first_k.0 < t1.1, "the other tenant was blocked: {first_k:?} {t1:?}");
        assert_eq!(count(&tenancy, "jobs").await, 0);
        assert_eq!(count(&tenancy, "failed_jobs").await, 0);
        connection.query("DELETE FROM lrt_probe").statement().await.unwrap();

        #[cfg(feature = "redis")]
        if common::env("TENANCY_TEST_REDIS_URL").is_some() {
            step("queue:work (redis driver): same guarantees");
            let redis = self::app("redis", "database").create();
            redis
                .scope(async || {
                    let tenancy = Tenancy::current_instance().await.unwrap();
                    worker_round(&tenancy, &redis, "redis", &kolkata, &tokyo, &central_name).await;
                })
                .await;
        } else {
            common::skip("TENANCY_TEST_REDIS_URL isn't set (run scripts/test-services.sh up)");
        }
        #[cfg(not(feature = "redis"))]
        common::skip("the redis worker test needs the `redis` feature");
    })
    .await;
}

/// Dispatch tenant and central jobs in an interleaved order, run one worker process with
/// concurrency 1 until the queue is empty, and check where each job ran.
async fn worker_round(
    tenancy: &Tenancy,
    _app: &Application,
    queue: &str,
    acme: &Tenant,
    globex: &Tenant,
    central: &str,
) {
    // Dispatched inside a tenant: the job row goes to the central queue, not the tenant database.
    tenancy
        .run(acme.clone(), async {
            TenantProbe {
                tenant: TenantKey::current(),
                label: "acme".into(),
            }
            .dispatch()
            .await
            .unwrap();
            CentralProbe {
                label: "after-acme".into(),
            }
            .dispatch()
            .await
            .unwrap();
        })
        .await
        .unwrap();
    TenantProbe {
        tenant: TenantKey::tenant(globex.id.clone()),
        label: "globex".into(),
    }
    .dispatch()
    .await
    .unwrap();
    CentralProbe {
        label: "after-globex".into(),
    }
    .dispatch()
    .await
    .unwrap();
    TenantProbe {
        tenant: TenantKey::tenant(TenantId::Int(987_654)),
        label: "missing".into(),
    }
    .dispatch()
    .await
    .unwrap();
    if queue == "database" {
        assert_eq!(
            count(tenancy, "jobs").await,
            5,
            "every job is queued centrally"
        );
    }

    let (ok, text) = output(child(
        &["queue:work", queue, "--stop-when-empty"],
        queue,
        "database",
    ))
    .await;
    assert!(ok, "{text}");

    let runs = probes(tenancy).await;
    let labels: Vec<&str> = runs.iter().map(|p| p.label.as_str()).collect();
    assert_eq!(
        labels,
        ["acme", "after-acme", "globex", "after-globex"],
        "{text}"
    );
    let acme_db = tenancy::bootstrap::database::database_name(tenancy, acme).unwrap();
    let globex_db = tenancy::bootstrap::database::database_name(tenancy, globex).unwrap();
    let expect = |probe: &Probe, tenant: &str, db: &str, app_name: &str| {
        assert_eq!(
            (
                probe.tenant.as_str(),
                probe.db.as_str(),
                probe.app_name.as_str()
            ),
            (tenant, db, app_name),
            "{}",
            probe.label
        );
    };
    expect(&runs[0], &acme.id.to_string(), &acme_db, "Acme");
    expect(&runs[1], "central", central, "");
    expect(&runs[2], &globex.id.to_string(), &globex_db, "Globex");
    expect(&runs[3], "central", central, "");
    // The job for a tenant that no longer exists was deleted, not failed.
    assert_eq!(count(tenancy, "failed_jobs").await, 0);
    if queue == "database" {
        assert_eq!(count(tenancy, "jobs").await, 0);
    }
    tenancy
        .central_db()
        .unwrap()
        .query("DELETE FROM lrt_probe")
        .statement()
        .await
        .unwrap();
}
