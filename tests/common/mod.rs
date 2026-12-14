//! A throwaway PostgreSQL application for integration tests.
//!
//! Tests are skipped (they pass without doing anything) when PostgreSQL isn't reachable. Every
//! database they create is named `lrt_*_<pid>x<random>` and dropped at the end; existing
//! databases are never touched.

#![allow(dead_code)]

use std::future::Future;
use std::process::Command;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use tenancy::{Tenancy, TenancyBuilder, TenancyConfig, TenancyServiceProvider};

laravel::db::migrations!(pub fn tenant_migrations = "tests/fixtures/tenant_migrations");

/// The server URL without a database, from `TENANCY_TEST_POSTGRES_URL` or the local socket user.
pub fn server_url() -> String {
    env("TENANCY_TEST_POSTGRES_URL").unwrap_or_else(|| {
        let user = std::env::var("USER").unwrap_or_else(|_| "postgres".into());
        format!("postgres://{user}@127.0.0.1:5432")
    })
}

/// Run `sql` with `psql` against the server's `postgres` database, using [`server_url`] (and so
/// its credentials, which CI needs).
pub fn psql(sql: &str) -> std::io::Result<std::process::Output> {
    let mut url = url::Url::parse(&server_url()).expect("a valid server URL");
    url.set_path("/postgres");
    Command::new("psql")
        .arg(url.as_str())
        .args(["-v", "ON_ERROR_STOP=1", "-c", sql])
        .output()
}

/// An environment variable, `None` when unset or empty.
pub fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// Whether `TENANCY_TEST_STRICT` is set: every backend and service must then be there, and a test
/// that would skip fails instead, so a green run can't hide suites that never ran.
pub fn strict() -> bool {
    env("TENANCY_TEST_STRICT").is_some_and(|value| value != "0")
}

/// Skip (print `reason`), or fail in strict mode.
pub fn skip(reason: &str) -> bool {
    assert!(!strict(), "TENANCY_TEST_STRICT is set, but {reason}");
    eprintln!("{reason}; skipping");
    false
}

/// The server URL with `user:password` as its credentials, pointed at `database`.
pub fn server_url_as(user: &str, password: &str, database: &str) -> String {
    let mut url = url::Url::parse(&server_url()).expect("a valid server URL");
    url.set_username(user).unwrap();
    url.set_password(Some(password)).unwrap();
    url.set_path(&format!("/{database}"));
    url.to_string()
}

/// Whether a PostgreSQL server accepts connections.
pub fn postgres_available() -> bool {
    if env("TENANCY_TEST_SKIP_POSTGRES").is_some() {
        return false;
    }
    let ready = Command::new("pg_isready")
        .args(["-h", "127.0.0.1", "-p", "5432"])
        .output()
        .is_ok_and(|output| output.status.success());
    ready || skip("PostgreSQL isn't reachable")
}

/// A database server the integration tests can run against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// The local PostgreSQL (or `TENANCY_TEST_POSTGRES_URL`).
    Postgres,
    /// `TENANCY_TEST_MYSQL_URL` (see `scripts/test-services.sh`).
    MySql,
    /// Files in a per-run temp directory.
    Sqlite,
}

impl Backend {
    /// Whether the backend can be used; prints why not.
    pub fn available(self) -> bool {
        match self {
            Self::Postgres => postgres_available(),
            Self::MySql => {
                env("TENANCY_TEST_MYSQL_URL").is_some()
                    || skip("TENANCY_TEST_MYSQL_URL isn't set (run scripts/test-services.sh up)")
            }
            Self::Sqlite => true,
        }
    }

    /// The connection name.
    pub fn name(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::MySql => "mysql",
            Self::Sqlite => "sqlite",
        }
    }

    /// The URL of the central database `central`.
    pub fn url(self, central: &str) -> String {
        match self {
            Self::Postgres => format!("{}/{central}", server_url()),
            Self::MySql => format!(
                "{}/{central}",
                env("TENANCY_TEST_MYSQL_URL").unwrap_or_default()
            ),
            Self::Sqlite => format!(
                "sqlite://{}/{central}.sqlite?mode=rwc",
                sqlite_dir().display()
            ),
        }
    }
}

/// This run's SQLite directory (created on demand, removed once empty).
pub fn sqlite_dir() -> std::path::PathBuf {
    let dir = sqlite_dir_path();
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn sqlite_dir_path() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("lrt_sqlite_{}", tenancy::testing::run_id()))
}

/// An application whose central database is a fresh `lrt_<label>_<run>` PostgreSQL database.
pub fn configure(
    label: &str,
    tenancy: impl Fn(TenancyBuilder) -> TenancyBuilder + Send + Sync + 'static,
) -> ApplicationBuilder {
    configure_on(Backend::Postgres, label, tenancy)
}

/// An application whose central database is a fresh `lrt_<label>_<run>` database on `backend`.
pub fn configure_on(
    backend: Backend,
    label: &str,
    tenancy: impl Fn(TenancyBuilder) -> TenancyBuilder + Send + Sync + 'static,
) -> ApplicationBuilder {
    let central = tenancy::testing::database_name(label);
    let url = backend.url(&central);
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("DB_CONNECTION", backend.name().to_owned()),
            ("DATABASE_URL", url),
            ("CACHE_STORE", "memory".to_owned()),
            ("QUEUE_CONNECTION", "sync".to_owned()),
            ("SESSION_DRIVER", "memory".to_owned()),
            ("TENANCY_CENTRAL_DOMAINS", "central.test".to_owned()),
        ])
        .with_config({
            let label = label.to_owned();
            move |config, _| {
                tenancy::testing::configure(config.section_mut::<TenancyConfig>(), &label);
            }
        })
        .with_providers(move |providers| {
            let tenancy = std::sync::Arc::new(tenancy);
            providers
                .add(TenancyServiceProvider::new().bootstrappers(move |builder| tenancy(builder)));
        })
}

/// The default service: database per tenant, the fixture migrations.
pub fn default_tenancy(builder: TenancyBuilder) -> TenancyBuilder {
    builder
        .default_bootstrappers()
        .tenant_migrations(tenant_migrations())
}

/// Create the central database, migrate it, run `test`, then drop every database of this run
/// that the test created (tenants first, then the central one), even when `test` panics.
pub async fn with_central<F, Fut>(app: &Application, label: &str, test: F)
where
    F: FnOnce(Tenancy) -> Fut,
    Fut: Future<Output = ()>,
{
    use futures::FutureExt as _;

    let central = tenancy::testing::database_name(label);
    let outcome = app
        .scope(async || {
            let tenancy = Tenancy::current_instance().await.unwrap();
            let admin = tenancy.admin();
            admin.drop_database(&central).await.unwrap();
            admin.create_database(&central).await.unwrap();
            tenancy::testing::fresh_central(&tenancy, &tenancy::migrations::central())
                .await
                .unwrap();
            let outcome = std::panic::AssertUnwindSafe(test(tenancy.clone()))
                .catch_unwind()
                .await;
            // Drop this test's tenant databases (their names carry the run id), then central.
            tenancy.registry().flush_idle();
            for tenant in tenancy.store().all(None).await.unwrap_or_default() {
                let _ = tenancy::testing::teardown(&tenancy, &tenant).await;
            }
            laravel::db::manager().disconnect(&tenancy.central_connection());
            admin.drop_database(&central).await.unwrap();
            // The SQLite run directory goes once its last database is gone (fails while others
            // still use it, which is fine).
            let _ = std::fs::remove_dir(sqlite_dir_path());
            outcome
        })
        .await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
