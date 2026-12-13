//! Integration tests against a local PostgreSQL server (skipped when there is none).

mod common;

use std::sync::Arc;

use laravel::testing::prelude::*;
use tenancy::middleware::{CentralOnly, InitializeTenancy};
use tenancy::provision::Provisioner;
use tenancy::{DomainKind, Maintenance, Tenancy, Tenant, TenantId};

async fn note_bodies() -> Vec<String> {
    let rows = laravel::db::manager()
        .default_connection()
        .unwrap()
        .query("SELECT body FROM notes ORDER BY id")
        .select()
        .await
        .unwrap();
    rows.iter()
        .map(|row| row.try_get::<String>("body").unwrap())
        .collect()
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

#[tokio::test(flavor = "multi_thread")]
async fn database_per_tenant_isolates_and_restores() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("dbpt", common::default_tenancy).create();
    common::with_central(&app, "dbpt", async |tenancy: Tenancy| {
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
        assert_ne!(acme.id, globex.id);
        assert!(matches!(acme.id, TenantId::Int(id) if id > 0));

        tenancy
            .run(acme.clone(), add_note("acme note"))
            .await
            .unwrap();
        tenancy
            .run(globex.clone(), add_note("globex note"))
            .await
            .unwrap();

        // Each tenant sees only its own rows, including when scopes nest.
        let nested = tenancy
            .run(acme.clone(), {
                let tenancy = tenancy.clone();
                let globex = globex.clone();
                async move {
                    let outer = note_bodies().await;
                    let inner = tenancy.run(globex, note_bodies()).await.unwrap();
                    let back = note_bodies().await;
                    (outer, inner, back)
                }
            })
            .await
            .unwrap();
        assert_eq!(nested.0, ["acme note"]);
        assert_eq!(nested.1, ["globex note"]);
        assert_eq!(nested.2, ["acme note"]);

        // Central context has no `notes` table at all.
        let central_has_notes = tenancy
            .central(async {
                laravel::db::manager()
                    .default_connection()
                    .unwrap()
                    .schema()
                    .has_table("notes")
                    .await
            })
            .await
            .unwrap();
        assert!(!central_has_notes);

        // The store round-trips the type, data and domains.
        let stored = tenancy.store().find_or_fail(&acme.id).await.unwrap();
        assert_eq!(stored.tenant_type.as_deref(), Some("school"));
        assert_eq!(stored.get::<String>("plan").as_deref(), Some("pro"));
        let domains = tenancy.store().domains(&acme.id).await.unwrap();
        assert_eq!(domains.len(), 2);
        assert!(domains[0].is_primary);
        assert_eq!(
            tenancy
                .store()
                .find_by_domain("API.ACME.TEST")
                .await
                .unwrap()
                .unwrap()
                .id,
            acme.id
        );

        // Atomic data patches keep other keys and remove nulls.
        let mut patch = serde_json::Map::new();
        patch.insert("seats".into(), 30.into());
        patch.insert("plan".into(), serde_json::Value::Null);
        tenancy.store().merge_data(&acme.id, patch).await.unwrap();
        let patched = tenancy.store().find_or_fail(&acme.id).await.unwrap();
        assert_eq!(patched.get::<i64>("seats"), Some(30));
        assert!(!patched.data.contains_key("plan"));

        // Migrating again is a no-op.
        assert!(
            tenancy
                .migrate(acme.clone())
                .await
                .unwrap()
                .migrations
                .is_empty()
        );

        // Leases end with their scope.
        assert_eq!(tenancy.registry().leases("tenancy_db_1"), 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_provisioning_compensates() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("comp", common::default_tenancy).create();
    common::with_central(&app, "comp", async |tenancy: Tenancy| {
        let result = Provisioner::new(tenancy.clone())
            .hook("explode", |_tenant| {
                Box::pin(async { Err(laravel::Error::msg("hook failed")) })
            })
            .provision(Tenant::new(0))
            .await;
        let message = result.unwrap_err().to_string();
        assert!(message.contains("`explode`"), "{message}");
        assert!(
            message.contains("compensated: [seed, migrate, database, tenant_row]"),
            "{message}"
        );
        assert!(tenancy.store().all(None).await.unwrap().is_empty());
        let leftovers = tenancy
            .admin()
            .databases_with_prefix("lrt_t")
            .await
            .unwrap();
        let suffix = format!("_comp{}", tenancy::testing::database_suffix());
        assert!(
            leftovers.iter().all(|name| !name.ends_with(&suffix)),
            "{leftovers:?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn middleware_identifies_tenants_and_fails_closed() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("http", common::default_tenancy)
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.middleware(InitializeTenancy::new()).group(|route| {
                    route.get("/whoami", async || {
                        let id = tenancy::current_id()
                            .map(|id| id.to_string())
                            .unwrap_or_default();
                        let notes = note_bodies().await;
                        Json(json!({ "tenant": id, "notes": notes }))
                    });
                });
                route.middleware(CentralOnly::new()).group(|route| {
                    route.get("/signup", async || {
                        Json(json!({ "tenant": tenancy::current_id().map(|id| id.to_string()) }))
                    });
                });
            });
        })
        .create();
    let app = Arc::new(app);
    let client = Arc::clone(&app);
    common::with_central(&app, "http", async move |tenancy: Tenancy| {
        let acme = Provisioner::new(tenancy.clone())
            .provision_with_domains(
                Tenant::new(0),
                vec![("acme.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        tenancy.run(acme.clone(), add_note("hello")).await.unwrap();

        let response = client.get("http://acme.test/whoami").await;
        response.assert_status(200);
        assert_eq!(
            response.json(),
            json!({ "tenant": acme.id.to_string(), "notes": ["hello"] })
        );

        let missing = client.get("http://nobody.test/whoami").await;
        missing.assert_status(404);
        assert_eq!(missing.json(), json!({ "message": "Tenant not found." }));

        // Central routes refuse tenant hosts, and tenant routes refuse central hosts.
        client
            .get("http://acme.test/signup")
            .await
            .assert_status(404);
        let central = client.get("http://central.test/signup").await;
        central.assert_status(200);
        assert_eq!(central.json(), json!({ "tenant": null }));
        client
            .get("http://central.test/whoami")
            .await
            .assert_status(404);

        // Maintenance applies to every tenant route, with a bypass secret.
        let mut down = acme.clone();
        down.set_maintenance(Some(Maintenance {
            message: Some("Upgrading".into()),
            retry_after: Some(60),
            secret: Some("let-me-in".into()),
        }));
        tenancy.store().save(&down).await.unwrap();
        let blocked = client.get("http://acme.test/whoami").await;
        blocked.assert_status(503);
        assert_eq!(blocked.header("retry-after"), Some("60"));
        client
            .get("http://acme.test/whoami")
            .header("x-tenancy-bypass", "let-me-in")
            .await
            .assert_status(200);
    })
    .await;
}

#[derive(laravel::queue::Queueable)]
pub struct WriteNote {
    pub tenant: tenancy::queue::TenantKey,
    pub body: String,
}

#[laravel::queue::job]
impl WriteNote {
    fn middleware(&self) -> impl laravel::queue::IntoMiddleware {
        tenancy::queue::InTenant(self.tenant.clone())
    }

    async fn handle(self) -> laravel::Result<()> {
        assert_eq!(
            tenancy::current_id(),
            self.tenant.0,
            "the job runs in its tenant"
        );
        add_note(&self.body).await;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_restore_their_tenant_and_provisioning_can_be_queued() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("queue", common::default_tenancy).create();
    common::with_central(&app, "queue", async |tenancy: Tenancy| {
        use tenancy::provision::ProvisionTenant;
        use tenancy::queue::TenantKey;

        ProvisionTenant::new(Tenant::new(0).with("name", "Acme"))
            .domain("acme.test", DomainKind::Frontend, true)
            .dispatch()
            .await
            .unwrap();
        let acme = tenancy
            .store()
            .find_by_domain("acme.test")
            .await
            .unwrap()
            .expect("provisioned by the job");
        let globex = Provisioner::new(tenancy.clone())
            .provision(Tenant::new(0))
            .await
            .unwrap();

        // Dispatched inside a tenant: the key defaults to the current tenant.
        tenancy
            .run(acme.clone(), async {
                WriteNote {
                    tenant: TenantKey::current(),
                    body: "from acme".into(),
                }
                .dispatch()
                .await
                .unwrap();
            })
            .await
            .unwrap();
        // Dispatched centrally for another tenant.
        WriteNote {
            tenant: TenantKey::tenant(globex.id.clone()),
            body: "for globex".into(),
        }
        .dispatch()
        .await
        .unwrap();

        assert_eq!(
            tenancy.run(acme.clone(), note_bodies()).await.unwrap(),
            ["from acme"]
        );
        assert_eq!(
            tenancy.run(globex.clone(), note_bodies()).await.unwrap(),
            ["for globex"]
        );
        assert_eq!(TenantKey::tenant(7).scoped("post:1"), "tenant:7:post:1");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn purge_previews_confirms_and_tears_down() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("purge", |builder| {
        common::default_tenancy(builder).bootstrapper(tenancy::storage::Storage)
    })
    .with_envs([("TENANCY_STORAGE_ROOT", "target/lrt-storage")])
    .create();
    common::with_central(&app, "purge", async |tenancy: Tenancy| {
        use tenancy::purge;

        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner
            .provision_with_domains(
                Tenant::new(0),
                vec![("doomed.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        let survivor = provisioner.provision(Tenant::new(0)).await.unwrap();
        tenancy
            .run(acme.clone(), async {
                tenancy::storage::disk()
                    .unwrap()
                    .put("a/b.txt", "x")
                    .await
                    .unwrap();
                add_note("doomed").await;
            })
            .await
            .unwrap();
        tenancy
            .run(survivor.clone(), async {
                tenancy::storage::disk()
                    .unwrap()
                    .put("keep.txt", "y")
                    .await
                    .unwrap()
            })
            .await
            .unwrap();

        let plan = purge::preview(&tenancy, &acme).await.unwrap();
        assert!(plan.allowed(), "{:?}", plan.refusals);
        assert_eq!(plan.files, Some(1));
        assert!(plan.database_exists);
        assert_eq!(plan.domains.len(), 1);
        assert!(plan.lines().iter().any(|line| line.contains("doomed.test")));

        // A tampered plan is never acted on: purge rebuilds the plan and refuses a mismatch.
        let mut tampered = plan.clone();
        tampered.database = Some(tenancy::admin::Created::Database("postgres".into()));
        assert!(
            purge::purge(&tenancy, &tampered, &acme.id.to_string())
                .await
                .is_err()
        );
        assert!(tenancy.admin().database_exists("postgres").await.unwrap());

        // Wrong confirmation: nothing happens.
        assert!(purge::purge(&tenancy, &plan, "yes").await.is_err());
        assert!(tenancy.store().find(&acme.id).await.unwrap().is_some());

        let report = purge::purge(&tenancy, &plan, &acme.id.to_string())
            .await
            .unwrap();
        assert!(report.steps.last().unwrap().contains("row"));
        assert!(tenancy.store().find(&acme.id).await.unwrap().is_none());
        assert!(
            tenancy
                .store()
                .find_by_domain("doomed.test")
                .await
                .unwrap()
                .is_none()
        );
        let name = tenancy::bootstrap::database::database_name(&tenancy, &acme).unwrap();
        assert!(!tenancy.admin().database_exists(&name).await.unwrap());

        // The other tenant is untouched.
        let kept = tenancy
            .run(survivor.clone(), async {
                tenancy::storage::disk()
                    .unwrap()
                    .exists("keep.txt")
                    .await
                    .unwrap()
            })
            .await
            .unwrap();
        assert!(kept);
        tenancy::storage::TenantDisk::for_tenant(&tenancy, &survivor)
            .unwrap()
            .delete_everything()
            .await
            .unwrap();

        // A plan with refusals is never executed, whatever the confirmation.
        let mut refused = purge::preview(&tenancy, &survivor).await.unwrap();
        refused.refusals.push("forced".into());
        assert!(
            purge::purge(&tenancy, &refused, &survivor.id.to_string())
                .await
                .is_err()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_select_isolate_failures_and_summarize() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("cli", common::default_tenancy).create();
    common::with_central(&app, "cli", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner
            .provision(Tenant::new(0).with_type("school"))
            .await
            .unwrap();
        let globex = provisioner
            .provision(Tenant::new(0).with_type("company"))
            .await
            .unwrap();
        let initech = provisioner
            .provision(Tenant::new(0).with_type("school"))
            .await
            .unwrap();

        app.command("tenants:list")
            .await
            .assert_successful()
            .assert_output_contains("school")
            .assert_output_contains("company");

        // A selection is required.
        app.command("tenants:migrate").await.assert_failed();
        // Unknown tenants are an error, not a silent no-op.
        app.command("tenants:migrate --tenant 999")
            .await
            .assert_failed();

        app.command("tenants:migrate --all")
            .await
            .assert_successful()
            .assert_error_output_contains("3 succeeded, 0 failed, 0 skipped");
        app.command("tenants:migrate --all --type=school")
            .await
            .assert_successful()
            .assert_error_output_contains("2 succeeded");

        // Break one tenant: the others still run, and the exit code says something failed.
        tenancy.admin().close_pools(&globex);
        let globex_db = tenancy::bootstrap::database::database_name(&tenancy, &globex).unwrap();
        tenancy.admin().drop_database(&globex_db).await.unwrap();
        app.command(&format!(
            "tenants:migrate --tenants {},{},{}",
            acme.id, globex.id, initech.id
        ))
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("2 succeeded, 1 failed, 0 skipped");
        app.command(&format!(
            "tenants:migrate --tenants {},{} --concurrency 1 --stop-on-failure",
            globex.id, initech.id
        ))
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("1 failed, 1 skipped");
        tenancy.admin().create_database(&globex_db).await.unwrap();

        app.command(&format!(
            "tenants:maintenance on --tenant {} --message Upgrading --retry-after 60",
            acme.id
        ))
        .await
        .assert_successful();
        let maintenance = tenancy
            .store()
            .find(&acme.id)
            .await
            .unwrap()
            .unwrap()
            .maintenance()
            .unwrap();
        assert_eq!(maintenance.message.as_deref(), Some("Upgrading"));
        assert_eq!(maintenance.retry_after, Some(60));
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

        app.command(&format!("tenants:purge --tenant {} --dry-run", initech.id))
            .await
            .assert_successful()
            .assert_output_contains("Database:");
        assert!(tenancy.store().find(&initech.id).await.unwrap().is_some());
        app.command(&format!(
            "tenants:purge --tenant {} --confirm wrong",
            initech.id
        ))
        .await
        .assert_failed();
        app.command(&format!(
            "tenants:purge --tenant {} --confirm {}",
            initech.id, initech.id
        ))
        .await
        .assert_successful();
        assert!(tenancy.store().find(&initech.id).await.unwrap().is_none());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn impersonation_tokens_are_single_use_and_tenant_bound() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("imp", common::default_tenancy).create();
    common::with_central(&app, "imp", async |tenancy: Tenancy| {
        use tenancy::impersonation::{self, Grant};

        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();

        assert!(
            impersonation::issue(
                &tenancy,
                &acme.id,
                "42",
                Grant::default().redirect_to("https://evil.test")
            )
            .await
            .is_err()
        );
        assert!(
            impersonation::issue(&tenancy, &TenantId::Int(999), "42", Grant::default())
                .await
                .is_err()
        );

        let token = impersonation::issue(
            &tenancy,
            &acme.id,
            "42",
            Grant::default()
                .impersonator("ops@central")
                .redirect_to("/home"),
        )
        .await
        .unwrap();
        // Not in central context, not on another tenant, and that doesn't use it up.
        assert!(impersonation::redeem(&tenancy, &token).await.is_err());
        assert!(
            tenancy
                .run(globex.clone(), impersonation::redeem(&tenancy, &token))
                .await
                .unwrap()
                .is_err()
        );

        let redeemed = tenancy
            .run(acme.clone(), impersonation::redeem(&tenancy, &token))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(redeemed.user_id, "42");
        assert_eq!(redeemed.tenant_id, acme.id);
        assert_eq!(redeemed.impersonator.as_deref(), Some("ops@central"));
        assert_eq!(redeemed.redirect_to.as_deref(), Some("/home"));
        // Only once.
        assert!(
            tenancy
                .run(acme.clone(), impersonation::redeem(&tenancy, &token))
                .await
                .unwrap()
                .is_err()
        );

        // Expired tokens are refused.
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
                .is_err()
        );
        assert_eq!(impersonation::prune(&tenancy).await.unwrap(), 2);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resources_sync_between_central_and_tenants() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("sync", common::default_tenancy).create();
    common::with_central(&app, "sync", async |tenancy: Tenancy| {
        use serde_json::json;
        use tenancy::sync::{self, SyncedTable};

        let central = tenancy.central_db().unwrap();
        central
            .query("CREATE TABLE central_users (global_id text PRIMARY KEY, name text NOT NULL, email text)")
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

        let summary = sync::push(&tenancy, &users, &json!("u1"), &[acme.id.clone(), globex.id.clone()]).await.unwrap();
        assert_eq!(summary.exit_code(), 0, "{summary:?}");
        assert_eq!(tenant_row(acme.clone()).await.as_deref(), Some("Taylor"));
        assert_eq!(tenant_row(globex.clone()).await.as_deref(), Some("Taylor"));

        // A change inside one tenant goes to central, then to the others.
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
        sync::push(&tenancy, &users, &json!("u1"), std::slice::from_ref(&globex.id)).await.unwrap();
        assert_eq!(tenant_row(globex.clone()).await.as_deref(), Some("Taylor Otwell"));

        // Deleting centrally deletes from the tenants.
        central.query("DELETE FROM central_users").unprepared().await.unwrap();
        sync::push(&tenancy, &users, &json!("u1"), &[acme.id.clone(), globex.id.clone()]).await.unwrap();
        assert_eq!(tenant_row(acme.clone()).await, None);

        // Invalid identifiers are rejected before anything runs.
        let bad = SyncedTable::new("central_users; --", "synced_users", "global_id").columns(["name"]);
        assert!(sync::push(&tenancy, &bad, &json!("u1"), &[]).await.is_err());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn impersonation_state_is_saved_restored_and_tenant_bound() {
    use laravel::session::Session;
    use serde_json::json;
    use tenancy::impersonation::{self, Grant};

    if !common::postgres_available() {
        return;
    }
    let app = common::configure("impsession", common::default_tenancy)
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.middleware(InitializeTenancy::new()).group(|route| {
                    route.get("/enter", async |request: Request| {
                        let session = request.session().unwrap();
                        let tenancy = Tenancy::current_instance().await.unwrap();
                        let token = request.header("x-token").unwrap_or_default().to_owned();
                        match impersonation::redeem(&tenancy, &token).await {
                            Ok(redeemed) => {
                                impersonation::enter(session, &redeemed, Some("1".into()));
                                Json(json!({ "ok": true }))
                            }
                            Err(_) => Json(json!({ "ok": false })),
                        }
                    });
                    route.get("/state", async |session: Session| {
                        Json(json!(impersonation::active(&session)))
                    });
                    route.get("/leave", async |session: Session| {
                        Json(json!(impersonation::leave(&session)))
                    });
                });
            });
        })
        .create();
    let app = Arc::new(app);
    let client = Arc::clone(&app);
    common::with_central(&app, "impsession", async move |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner
            .provision_with_domains(
                Tenant::new(0),
                vec![("acme.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        provisioner
            .provision_with_domains(
                Tenant::new(0),
                vec![("globex.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        let token = impersonation::issue(
            &tenancy,
            &acme.id,
            "42",
            Grant::default().impersonator("ops"),
        )
        .await
        .unwrap();

        let entered = client
            .get("http://acme.test/enter")
            .header("x-token", &token)
            .await;
        assert_eq!(entered.json(), json!({ "ok": true }));
        let saved = entered
            .session(impersonation::SESSION_KEY)
            .cloned()
            .expect("state saved");
        assert_eq!(saved["user_id"], "42");
        assert_eq!(saved["previous_user_id"], "1");
        assert_eq!(saved["impersonator"], "ops");

        let session = json!({ impersonation::SESSION_KEY: saved });
        // Active on its tenant, invisible on another tenant sharing the cookie.
        let state = client
            .get("http://acme.test/state")
            .with_session(session.clone())
            .await;
        assert_eq!(state.json()["user_id"], "42");
        let elsewhere = client
            .get("http://globex.test/state")
            .with_session(session.clone())
            .await;
        assert_eq!(elsewhere.json(), json!(null));

        // Leaving returns what to restore and clears the state.
        let left = client
            .get("http://acme.test/leave")
            .with_session(session)
            .await;
        assert_eq!(left.json()["previous_user_id"], "1");
        left.assert_session_missing(impersonation::SESSION_KEY);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn with_test_tenant_provisions_runs_inside_and_tears_down() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("harness", common::default_tenancy).create();
    common::with_central(&app, "harness", async |tenancy: Tenancy| {
        let (id, notes) = tenancy::testing::with_test_tenant(&tenancy, |tenant| async move {
            assert_eq!(tenancy::current_id(), Some(tenant.id.clone()));
            add_note("inside").await;
            (tenant.id.clone(), note_bodies().await)
        })
        .await
        .unwrap();
        assert_eq!(notes, ["inside"]);
        assert!(tenancy.store().find(&id).await.unwrap().is_none());
        let name = tenancy::bootstrap::database::database_name(&tenancy, &Tenant::new(id)).unwrap();
        assert!(!tenancy.admin().database_exists(&name).await.unwrap());
    })
    .await;
}
