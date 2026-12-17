//! The database-per-tenant suite, run against every backend: PostgreSQL, MySQL and SQLite.
//!
//! PostgreSQL runs when a local server answers `pg_isready`; MySQL when `TENANCY_TEST_MYSQL_URL`
//! is set (`scripts/test-services.sh up` starts a throwaway server); SQLite always, with files in
//! a per-run temp directory. MySQL and SQLite need their cargo features (`--all-features`).

mod common;

use common::Backend;
use laravel::testing::prelude::*;
use tenancy::provision::Provisioner;
use tenancy::{DomainKind, Tenancy, TenancyBuilder, Tenant, TenantId};

const NOTES: &str = "2026_02_01_000001_create_notes_table";
const USERS: &str = "2026_02_01_000002_create_synced_users_table";

async fn bodies() -> Vec<String> {
    tenancy::db::connection()
        .unwrap()
        .query("SELECT body FROM notes ORDER BY id")
        .select()
        .await
        .unwrap()
        .iter()
        .map(|row| row.try_get::<String>("body").unwrap())
        .collect()
}

async fn add(body: &str) -> laravel::Result<()> {
    let connection = tenancy::db::connection()?;
    let sql = match connection.driver() {
        laravel::db::Driver::Postgres => "INSERT INTO notes (body) VALUES ($1)",
        _ => "INSERT INTO notes (body) VALUES (?)",
    };
    connection
        .query(sql)
        .bind(body.to_owned())
        .statement()
        .await
        .map(|_| ())
}

async fn has_notes_table() -> bool {
    tenancy::db::connection()
        .unwrap()
        .query("SELECT count(*) AS n FROM notes")
        .select()
        .await
        .is_ok()
}

/// The fixture migrations, a seeder that fails for tenants marked `fail_seed`, and downs for
/// both fixture migrations.
fn full(builder: TenancyBuilder) -> TenancyBuilder {
    common::default_tenancy(builder)
        .seeder("notes", || {
            Box::pin(async {
                let tenant = tenancy::require()?;
                if tenant.get::<bool>("fail_seed") == Some(true) {
                    return Err(laravel::Error::msg("seeding refused for this tenant"));
                }
                add("seeded").await
            })
        })
        .down(NOTES, |connection| {
            Box::pin(async move {
                connection
                    .query("DROP TABLE notes")
                    .unprepared()
                    .await
                    .map(|_| ())
            })
        })
        .down(USERS, |connection| {
            Box::pin(async move {
                connection
                    .query("DROP TABLE synced_users")
                    .unprepared()
                    .await
                    .map(|_| ())
            })
        })
}

async fn isolation(backend: Backend, label: &str) {
    if !backend.available() {
        return;
    }
    let app = common::configure_on(backend, label, common::default_tenancy).create();
    common::with_central(&app, label, async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner
            .provision_with_domains(
                Tenant::new(0).with_type("school").with("plan", "pro"),
                vec![
                    ("acme.test".into(), DomainKind::Frontend, true),
                    ("api.acme.test".into(), DomainKind::Backend, false),
                ],
            )
            .await
            .unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        assert!(matches!(acme.id, TenantId::Int(id) if id > 0));
        assert_ne!(acme.id, globex.id);

        tenancy
            .run(acme.clone(), add("acme"))
            .await
            .unwrap()
            .unwrap();
        tenancy
            .run(globex.clone(), add("globex"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tenancy.run(acme.clone(), bodies()).await.unwrap(), ["acme"]);
        assert_eq!(
            tenancy.run(globex.clone(), bodies()).await.unwrap(),
            ["globex"]
        );

        // Nested scopes restore the outer tenant; central has no tenant tables.
        let nested = tenancy
            .run(acme.clone(), {
                let tenancy = tenancy.clone();
                let globex = globex.clone();
                async move {
                    let inner = tenancy.run(globex, bodies()).await.unwrap();
                    (inner, bodies().await)
                }
            })
            .await
            .unwrap();
        assert_eq!(nested, (vec!["globex".to_owned()], vec!["acme".to_owned()]));
        assert!(!has_notes_table().await);

        // The central store on this backend.
        let store = tenancy.store();
        assert_eq!(
            store
                .find_by_domain("API.acme.test:8080")
                .await
                .unwrap()
                .unwrap()
                .id,
            acme.id
        );
        assert_eq!(store.all(Some("school")).await.unwrap().len(), 1);
        let mut patch = serde_json::Map::new();
        patch.insert("plan".into(), serde_json::json!("enterprise"));
        patch.insert("seats".into(), serde_json::json!(5));
        store.merge_data(&acme.id, patch).await.unwrap();
        let mut remove = serde_json::Map::new();
        remove.insert("seats".into(), serde_json::Value::Null);
        store.merge_data(&acme.id, remove).await.unwrap();
        let reloaded = store.find(&acme.id).await.unwrap().unwrap();
        assert_eq!(
            reloaded.get::<String>("plan").as_deref(),
            Some("enterprise")
        );
        assert_eq!(reloaded.get::<i64>("seats"), None);
        assert!(
            store
                .add_domain(&globex.id, "acme.test", DomainKind::Frontend, true)
                .await
                .is_err()
        );
        assert!(
            store
                .add_domain(&globex.id, "central.test", DomainKind::Frontend, true)
                .await
                .is_err()
        );

        // A failing provisioning step is compensated.
        let failing = Provisioner::new(tenancy.clone()).hook("explode", |_tenant| {
            Box::pin(async { Err(laravel::Error::msg("boom")) })
        });
        let error = failing
            .provision(Tenant::new(0))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("explode"), "{error}");
        assert_eq!(
            store.all(None).await.unwrap().len(),
            2,
            "the failed tenant's row is gone"
        );
        let leftovers = tenancy
            .admin()
            .databases_with_prefix("lrt_t")
            .await
            .unwrap();
        let suffix = tenancy::testing::database_suffix();
        let ours: Vec<_> = leftovers
            .iter()
            .filter(|name| name.ends_with(&format!("_{label}{suffix}")))
            .collect();
        assert_eq!(
            ours.len(),
            2,
            "only the two real tenants' databases remain: {ours:?}"
        );

        // Purge one, keep the other.
        let plan = tenancy::purge::preview(&tenancy, &globex).await.unwrap();
        assert!(
            plan.allowed() && plan.database_exists,
            "{:?}",
            plan.refusals
        );
        tenancy::purge::purge(&tenancy, &plan, &globex.id.to_string())
            .await
            .unwrap();
        let name = tenancy::bootstrap::database::database_name(&tenancy, &globex).unwrap();
        assert!(!tenancy.admin().database_exists(&name).await.unwrap());
        if backend == Backend::Sqlite {
            // No WAL or shared-memory file is left behind either.
            let left: Vec<String> = std::fs::read_dir(common::sqlite_dir())
                .unwrap()
                .flatten()
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .filter(|file| file.starts_with(&name))
                .collect();
            assert!(left.is_empty(), "{left:?}");
        }
        assert!(store.find(&globex.id).await.unwrap().is_none());
        assert_eq!(tenancy.run(acme.clone(), bodies()).await.unwrap(), ["acme"]);
    })
    .await;
}

async fn cli(backend: Backend, label: &str) {
    if !backend.available() {
        return;
    }
    let app = common::configure_on(backend, label, full).create();
    common::with_central(&app, label, async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        // Provisioning seeds too, so the tenant is marked as failing only once it exists.
        let bad = provisioner
            .provision(Tenant::new(0).with_type("school"))
            .await
            .unwrap();
        let mut mark = serde_json::Map::new();
        mark.insert("fail_seed".into(), serde_json::json!(true));
        tenancy.store().merge_data(&bad.id, mark).await.unwrap();
        let acme = provisioner
            .provision(Tenant::new(0).with_type("school"))
            .await
            .unwrap();
        let globex = provisioner
            .provision(Tenant::new(0).with_type("company"))
            .await
            .unwrap();
        assert_eq!(
            tenancy.run(acme.clone(), bodies()).await.unwrap(),
            ["seeded"]
        );

        app.command("tenants:list")
            .await
            .assert_successful()
            .assert_output_contains("company");
        app.command("tenants:migrate").await.assert_failed();
        app.command("tenants:migrate --tenant 999")
            .await
            .assert_failed();
        app.command("tenants:migrate --all")
            .await
            .assert_successful()
            .assert_error_output_contains("3 succeeded, 0 failed, 0 skipped");

        // A failing tenant doesn't stop the others; the exit code reports it.
        app.command("tenants:seed --all")
            .await
            .assert_exit_code(1)
            .assert_error_output_contains("seeding refused for this tenant")
            .assert_error_output_contains("2 succeeded, 1 failed, 0 skipped");
        assert_eq!(
            tenancy.run(acme.clone(), bodies()).await.unwrap(),
            ["seeded", "seeded"]
        );
        app.command(&format!(
            "tenants:seed --tenants {},{},{} --concurrency 1 --stop-on-failure",
            bad.id, acme.id, globex.id
        ))
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("0 succeeded, 1 failed, 2 skipped");
        app.command("tenants:seed --all --type=company")
            .await
            .assert_successful()
            .assert_error_output_contains("1 succeeded");

        // Rollback runs the downs, migrate brings the tables back.
        app.command(&format!("tenants:rollback --tenant {}", acme.id))
            .await
            .assert_successful()
            .assert_error_output_contains("2 migrations rolled back");
        assert!(!tenancy.run(acme.clone(), has_notes_table()).await.unwrap());
        assert!(
            tenancy
                .run(globex.clone(), has_notes_table())
                .await
                .unwrap()
        );
        app.command(&format!("tenants:migrate --tenant {}", acme.id))
            .await
            .assert_successful()
            .assert_error_output_contains("2 migrations ran");
        assert_eq!(
            tenancy.run(acme.clone(), bodies()).await.unwrap(),
            Vec::<String>::new()
        );

        app.command(&format!(
            "tenants:maintenance on --tenant {} --message Upgrading",
            acme.id
        ))
        .await
        .assert_successful();
        assert!(
            tenancy
                .store()
                .find(&acme.id)
                .await
                .unwrap()
                .unwrap()
                .maintenance()
                .is_some()
        );
        app.command(&format!("tenants:maintenance off --tenant {}", acme.id))
            .await
            .assert_successful();
        assert!(
            tenancy
                .store()
                .find(&acme.id)
                .await
                .unwrap()
                .unwrap()
                .maintenance()
                .is_none()
        );

        app.command(&format!(
            "tenants:purge --tenant {} --confirm wrong",
            bad.id
        ))
        .await
        .assert_failed();
        app.command(&format!(
            "tenants:purge --tenant {} --confirm {}",
            bad.id, bad.id
        ))
        .await
        .assert_successful();
        assert!(tenancy.store().find(&bad.id).await.unwrap().is_none());
    })
    .await;
}

async fn rollback_refuses_without_downs(backend: Backend, label: &str) {
    if !backend.available() {
        return;
    }
    let app = common::configure_on(backend, label, |builder| {
        // A down for one migration only: the batch can't be rolled back.
        common::default_tenancy(builder).down(NOTES, |connection| {
            Box::pin(async move {
                connection
                    .query("DROP TABLE notes")
                    .unprepared()
                    .await
                    .map(|_| ())
            })
        })
    })
    .create();
    common::with_central(&app, label, async |tenancy: Tenancy| {
        let acme = Provisioner::new(tenancy.clone())
            .provision(Tenant::new(0))
            .await
            .unwrap();
        app.command("tenants:rollback --all")
            .await
            .assert_exit_code(1)
            .assert_error_output_contains("forward-only")
            .assert_error_output_contains(USERS);
        // Nothing was rolled back, not even the migration that has a down.
        assert!(tenancy.run(acme.clone(), has_notes_table()).await.unwrap());
    })
    .await;
}

/// `cleanup_leftovers` drops exactly the databases named like a harness database of a run whose
/// process has exited, and nothing that merely resembles one.
async fn leftovers(backend: Backend, label: &str) {
    if !backend.available() {
        return;
    }
    let app = common::configure_on(backend, label, common::default_tenancy).create();
    common::with_central(&app, label, async |tenancy: Tenancy| {
        // A pid that has exited: a child that already finished.
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let dead = child.id();
        child.wait().unwrap();
        let live = std::process::id();
        let tag = &label[..2];
        let matching = [
            format!("lrt_{tag}a_{dead}xabc123"),
            format!("lrt_t1_{tag}b_{dead}x000000"),
        ];
        let near_misses = [
            format!("lrt_{tag}c_{live}xabc123"),     // its process is alive
            format!("lrt_{tag}d_{dead}xabc12"),      // 5 random characters
            format!("lrt_{tag}e_{dead}xabc1234"),    // 7 random characters
            format!("lrt_{tag}f_{dead}yabc123"),     // `y`, not `x`
            format!("lrt_{tag}g_{dead}xabc123_old"), // something after the run id
            format!("lrt_{tag}h_x{dead}xabc123"),    // a non-numeric pid
            format!("lrtx{tag}i_{dead}xabc123"),     // not the `lrt_` prefix
            format!("my_lrt_{tag}j_{dead}xabc123"),  // the prefix isn't at the start
        ];
        let admin = tenancy.admin();
        for name in matching.iter().chain(&near_misses) {
            admin.create_database(name).await.unwrap();
        }
        // (Leftovers of earlier aborted runs may be dropped too; ours must be exactly these.)
        let dropped = tenancy::testing::cleanup_leftovers(&tenancy).await.unwrap();
        for name in &matching {
            assert!(dropped.contains(name), "{name} wasn't dropped: {dropped:?}");
        }
        for name in &near_misses {
            assert!(!dropped.contains(name), "{name} was dropped");
        }
        for name in &matching {
            assert!(
                !admin.database_exists(name).await.unwrap(),
                "{name} survived"
            );
        }
        for name in &near_misses {
            assert!(
                admin.database_exists(name).await.unwrap(),
                "{name} was dropped"
            );
            admin.drop_database(name).await.unwrap();
        }
    })
    .await;
}

/// Resource syncing (central -> tenants -> central), including the per-dialect upsert.
async fn sync(backend: Backend, label: &str) {
    if !backend.available() {
        return;
    }
    let app = common::configure_on(backend, label, common::default_tenancy).create();
    common::with_central(&app, label, async |tenancy: Tenancy| {
        use serde_json::json;
        use tenancy::sync::{self, SyncedTable};

        let central = tenancy.central_db().unwrap();
        central
            .query("CREATE TABLE central_users (global_id varchar(64) PRIMARY KEY, name varchar(255) NOT NULL, email varchar(255))")
            .unprepared()
            .await
            .unwrap();
        central
            .query("INSERT INTO central_users VALUES ('u1', 'Taylor', 'taylor@example.com')")
            .unprepared()
            .await
            .unwrap();
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        let users = SyncedTable::new("central_users", "synced_users", "global_id").columns(["name", "email"]);
        let tenant_row = |tenant: Tenant| {
            let tenancy = tenancy.clone();
            async move {
                tenancy
                    .run(tenant, async {
                        tenancy::db::connection()
                            .unwrap()
                            .query("SELECT name FROM synced_users WHERE global_id = 'u1'")
                            .select_one()
                            .await
                            .unwrap()
                            .map(|row| row.try_get::<String>("name").unwrap())
                    })
                    .await
                    .unwrap()
            }
        };
        let both = [acme.id.clone(), globex.id.clone()];

        // Insert, then update through the same upsert.
        for _ in 0..2 {
            let summary = sync::push(&tenancy, &users, &json!("u1"), &both).await.unwrap();
            assert_eq!(summary.exit_code(), 0, "{summary:?}");
        }
        assert_eq!(tenant_row(acme.clone()).await.as_deref(), Some("Taylor"));
        assert_eq!(tenant_row(globex.clone()).await.as_deref(), Some("Taylor"));

        tenancy
            .run(acme.clone(), async {
                tenancy::db::connection()
                    .unwrap()
                    .query("UPDATE synced_users SET name = 'Taylor Otwell' WHERE global_id = 'u1'")
                    .update()
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
        sync::pull(&tenancy, &users, &acme, &json!("u1")).await.unwrap();
        let summary = sync::push(&tenancy, &users, &json!("u1"), std::slice::from_ref(&globex.id)).await.unwrap();
        assert_eq!(summary.exit_code(), 0, "{summary:?}");
        assert_eq!(tenant_row(globex.clone()).await.as_deref(), Some("Taylor Otwell"));

        central.query("DELETE FROM central_users").unprepared().await.unwrap();
        sync::push(&tenancy, &users, &json!("u1"), &both).await.unwrap();
        assert_eq!(tenant_row(acme.clone()).await, None);
        assert_eq!(tenant_row(globex.clone()).await, None);
    })
    .await;
}

/// One-time impersonation tokens: tenant-bound, single use, expiring.
async fn impersonation(backend: Backend, label: &str) {
    if !backend.available() {
        return;
    }
    let app = common::configure_on(backend, label, common::default_tenancy).create();
    common::with_central(&app, label, async |tenancy: Tenancy| {
        use tenancy::impersonation::{self, Grant};

        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        let token = impersonation::issue(
            &tenancy,
            &acme.id,
            "42",
            Grant::default().redirect_to("/home"),
        )
        .await
        .unwrap();
        assert!(
            impersonation::redeem(&tenancy, &token).await.is_err(),
            "central"
        );
        assert!(
            tenancy
                .run(globex.clone(), impersonation::redeem(&tenancy, &token))
                .await
                .unwrap()
                .is_err(),
            "another tenant"
        );
        let redeemed = tenancy
            .run(acme.clone(), impersonation::redeem(&tenancy, &token))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (redeemed.user_id.as_str(), &redeemed.tenant_id),
            ("42", &acme.id)
        );
        assert!(
            tenancy
                .run(acme.clone(), impersonation::redeem(&tenancy, &token))
                .await
                .unwrap()
                .is_err(),
            "single use"
        );
        let stale = impersonation::issue(
            &tenancy,
            &acme.id,
            "42",
            Grant::default().ttl(std::time::Duration::ZERO),
        )
        .await
        .unwrap();
        assert!(
            tenancy
                .run(acme.clone(), impersonation::redeem(&tenancy, &stale))
                .await
                .unwrap()
                .is_err(),
            "expired"
        );
        assert_eq!(impersonation::prune(&tenancy).await.unwrap(), 2);
    })
    .await;
}

macro_rules! suite {
    ($module:ident, $backend:expr, $prefix:literal) => {
        mod $module {
            use super::*;

            #[tokio::test(flavor = "multi_thread")]
            async fn isolates_provisions_and_purges() {
                isolation($backend, concat!($prefix, "iso")).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn commands_and_runner() {
                cli($backend, concat!($prefix, "cli")).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn sync_upserts_pulls_and_deletes() {
                sync($backend, concat!($prefix, "sy")).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn impersonation_tokens_are_single_use() {
                impersonation($backend, concat!($prefix, "im")).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn cleanup_leftovers_drops_only_exact_matches() {
                leftovers($backend, concat!($prefix, "lo")).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn rollback_refuses_without_every_down() {
                rollback_refuses_without_downs($backend, concat!($prefix, "rb")).await;
            }
        }
    };
}

/// In strict mode every optional suite must be compiled in, not silently left out.
#[test]
fn strict_mode_needs_every_feature() {
    if common::strict() {
        let missing: Vec<&str> = [
            ("mysql", cfg!(feature = "mysql")),
            ("sqlite", cfg!(feature = "sqlite")),
            ("redis", cfg!(feature = "redis")),
            ("s3", cfg!(feature = "s3")),
        ]
        .into_iter()
        .filter_map(|(name, on)| (!on).then_some(name))
        .collect();
        assert!(
            missing.is_empty(),
            "TENANCY_TEST_STRICT needs --all-features; missing {missing:?}"
        );
    }
}

suite!(postgres, Backend::Postgres, "pg");
#[cfg(feature = "mysql")]
suite!(mysql, Backend::MySql, "my");
#[cfg(feature = "sqlite")]
suite!(sqlite, Backend::Sqlite, "sq");

/// Failover is PostgreSQL-only: asking for it on MySQL or SQLite stops the application at boot
/// instead of leaving it unprotected while it believes otherwise.
async fn failover_needs_postgres(backend: Backend, label: &str) {
    if !backend.available() {
        return;
    }
    let app = common::configure_on(backend, label, common::default_tenancy)
        .with_envs([("TENANCY_FAILOVER", "auto".to_owned())])
        .create();
    // The framework panics when a provider fails to boot; the message is what an operator sees.
    use futures::FutureExt as _;
    let booted = std::panic::AssertUnwindSafe(
        app.scope(async || Tenancy::current_instance().await.map(|_| ())),
    )
    .catch_unwind()
    .await;
    let message = match booted {
        Err(panic) => panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
            .unwrap_or_default(),
        Ok(outcome) => match outcome {
            Err(error) => error.to_string(),
            Ok(()) => panic!(
                "the application started with failover on {}",
                backend.name()
            ),
        },
    };
    assert!(
        message.contains("TENANCY_FAILOVER=auto needs PostgreSQL"),
        "{message}"
    );
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_refuses_failover() {
    failover_needs_postgres(Backend::Sqlite, "fosq").await;
}

#[cfg(feature = "mysql")]
#[tokio::test(flavor = "multi_thread")]
async fn mysql_refuses_failover() {
    failover_needs_postgres(Backend::MySql, "fomy").await;
}
