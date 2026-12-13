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
    std::env::var("TENANCY_TEST_POSTGRES_URL").unwrap_or_else(|_| {
        let user = std::env::var("USER").unwrap_or_else(|_| "postgres".into());
        format!("postgres://{user}@127.0.0.1:5432")
    })
}

/// Whether a PostgreSQL server accepts connections.
pub fn postgres_available() -> bool {
    if std::env::var("TENANCY_TEST_SKIP_POSTGRES").is_ok() {
        return false;
    }
    let ready = Command::new("pg_isready")
        .args(["-h", "127.0.0.1", "-p", "5432"])
        .output()
        .is_ok_and(|output| output.status.success());
    if !ready {
        eprintln!("PostgreSQL isn't reachable; skipping");
    }
    ready
}

/// An application whose central database is a fresh `lrt_<label>_<run>` database.
pub fn configure(
    label: &str,
    tenancy: impl Fn(TenancyBuilder) -> TenancyBuilder + Send + Sync + 'static,
) -> ApplicationBuilder {
    let central = tenancy::testing::database_name(label);
    let url = format!("{}/{central}", server_url());
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("DB_CONNECTION", "postgres".to_owned()),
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
            outcome
        })
        .await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
