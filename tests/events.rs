//! Lifecycle events through the framework's dispatcher, against PostgreSQL (skipped when it isn't
//! reachable): every tenant, domain, scope and provisioning event fires once, in order, and a
//! `TenantCreating` listener that fails vetoes the creation.

mod common;

use std::sync::Mutex;

use laravel::event::Event;
use tenancy::events::{
    DomainCreated, DomainDeleted, DomainUpdated, TenancyBootstrapped, TenancyEnded,
    TenancyInitialized, TenantCreated, TenantCreating, TenantDeleted, TenantDeleting,
    TenantProvisioned, TenantUpdated,
};
use tenancy::provision::Provisioner;
use tenancy::{DomainKind, Tenancy, Tenant};

static SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn saw(name: &str) {
    SEEN.lock().unwrap().push(name.to_owned());
}

fn take() -> Vec<String> {
    std::mem::take(&mut *SEEN.lock().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn lifecycle_events_fire_once_in_order_and_creating_can_veto() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("events", common::default_tenancy)
        .with_events(|events, _| {
            events
                .listen(
                    async |event: Event<TenantCreating>| -> laravel::Result<()> {
                        if event.tenant.get::<bool>("veto") == Some(true) {
                            return Err(laravel::Error::msg("vetoed by a listener"));
                        }
                        saw("TenantCreating");
                        Ok(())
                    },
                )
                .listen(async |_: Event<TenantCreated>| saw("TenantCreated"))
                .listen(async |_: Event<TenantUpdated>| saw("TenantUpdated"))
                .listen(async |_: Event<TenantDeleting>| saw("TenantDeleting"))
                .listen(async |_: Event<TenantDeleted>| saw("TenantDeleted"))
                .listen(async |event: Event<DomainCreated>| {
                    saw(&format!("DomainCreated {}", event.domain.domain));
                })
                .listen(async |event: Event<DomainUpdated>| {
                    saw(&format!("DomainUpdated {}", event.domain.domain));
                })
                .listen(async |event: Event<DomainDeleted>| {
                    saw(&format!("DomainDeleted {}", event.domain.domain));
                })
                .listen(async |_: Event<TenantProvisioned>| saw("TenantProvisioned"))
                .listen(async |_: Event<TenancyInitialized>| saw("TenancyInitialized"))
                .listen(async |_: Event<TenancyBootstrapped>| saw("TenancyBootstrapped"))
                .listen(async |_: Event<TenancyEnded>| saw("TenancyEnded"));
        })
        .create();
    common::with_central(&app, "events", async |tenancy: Tenancy| {
        take();
        let store = tenancy.store();
        let acme = Provisioner::new(tenancy.clone())
            .provision_with_domains(
                Tenant::new(0),
                vec![("acme.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        let provisioned = take();
        for expected in [
            "TenantCreating",
            "TenantCreated",
            "DomainCreated acme.test",
            "TenantProvisioned",
        ] {
            assert_eq!(
                provisioned.iter().filter(|seen| *seen == expected).count(),
                1,
                "{expected} once in {provisioned:?}"
            );
        }
        let position = |name: &str| provisioned.iter().position(|seen| seen == name).unwrap();
        assert!(position("TenantCreating") < position("TenantCreated"));
        assert!(position("TenantCreated") < position("TenantProvisioned"));

        // A scope: initialized, bootstrapped, ended, in that order.
        tenancy.run(acme.clone(), async {}).await.unwrap();
        assert_eq!(
            take(),
            ["TenancyInitialized", "TenancyBootstrapped", "TenancyEnded"]
        );

        store.save(&acme.clone().with("plan", "pro")).await.unwrap();
        assert_eq!(take(), ["TenantUpdated"]);

        store
            .update_domain("acme.test", Some("acme2.test"), None, None)
            .await
            .unwrap();
        assert_eq!(take(), ["DomainUpdated acme2.test"]);
        assert!(store.remove_domain("acme2.test").await.unwrap());
        assert_eq!(take(), ["DomainDeleted acme2.test"]);

        // A failing TenantCreating listener vetoes: no row, no TenantCreated.
        let before = store.all(None).await.unwrap().len();
        let vetoed = store.create(Tenant::new(0).with("veto", true)).await;
        assert!(vetoed.is_err(), "the listener's error aborts creation");
        assert_eq!(store.all(None).await.unwrap().len(), before);
        assert!(
            take().is_empty(),
            "nothing else fired for the vetoed tenant"
        );

        tenancy::testing::teardown(&tenancy, &acme).await.unwrap();
        let deleted = take();
        assert!(
            deleted.contains(&"TenantDeleting".to_owned()),
            "{deleted:?}"
        );
        assert!(deleted.contains(&"TenantDeleted".to_owned()), "{deleted:?}");
    })
    .await;
}

/// The log-context bootstrapper puts the tenant id in the framework's log context for the scope,
/// nested scopes replace and restore it, and it is gone once the outer scope ends.
#[tokio::test(flavor = "multi_thread")]
async fn log_context_carries_the_tenant_id_and_restores_it() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("logctx", common::default_tenancy).create();
    common::with_central(&app, "logctx", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        let logged =
            || laravel::context::get::<serde_json::Value>(tenancy::bootstrap::logging::KEY);
        let id_of = |tenant: &Tenant| serde_json::to_value(&tenant.id).unwrap();

        assert_eq!(logged(), None, "central context has no tenant id");
        tenancy
            .run(acme.clone(), async {
                assert_eq!(logged(), Some(id_of(&acme)));
                tenancy
                    .run(globex.clone(), async {
                        assert_eq!(logged(), Some(id_of(&globex)));
                    })
                    .await
                    .unwrap();
                assert_eq!(logged(), Some(id_of(&acme)), "the outer id is restored");
            })
            .await
            .unwrap();
        assert_eq!(logged(), None, "removed when the scope ends");
    })
    .await;
}
