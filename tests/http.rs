//! Real HTTP requests through the routing middleware and the broadcast auth endpoint, against
//! PostgreSQL (skipped when it isn't reachable).

mod common;

use std::sync::Arc;

use laravel::broadcast::Channels;
use laravel::http::Json;
use laravel::routing::Params;
use laravel::testing::prelude::*;
use serde_json::{Value, json};
use tenancy::middleware::{InitializeTenancy, PreventAccessFromCentralDomains};
use tenancy::provision::Provisioner;
use tenancy::resolver::HeaderResolver;
use tenancy::{DomainKind, Tenancy, Tenant};

fn whoami() -> Json<Value> {
    Json(json!({ "tenant": tenancy::current_id().map(|id| id.to_string()) }))
}

#[tokio::test(flavor = "multi_thread")]
async fn universal_and_central_domain_guards() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("route", common::default_tenancy)
        .with_routing(|routing, _| {
            routing.routes(|route| {
                // Shared by the central and the tenant apps.
                route
                    .middleware(InitializeTenancy::new().universal())
                    .group(|route| {
                        route.get("/shared", async || whoami());
                    });
                // Tenant-only, identified by header rather than domain: central hosts are refused
                // before identification.
                route
                    .middleware((
                        PreventAccessFromCentralDomains::new(),
                        InitializeTenancy::new().resolver(HeaderResolver::new()),
                    ))
                    .group(|route| {
                        route.get("/by-header", async || whoami());
                    });
            });
        })
        .create();
    let app = Arc::new(app);
    let client = Arc::clone(&app);
    common::with_central(&app, "route", async move |tenancy: Tenancy| {
        let acme = Provisioner::new(tenancy.clone())
            .provision_with_domains(
                Tenant::new(0),
                vec![("acme.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        let acme_id = acme.id.to_string();
        let not_found = json!({ "message": "Tenant not found." });

        // Universal: the central host runs in central context, a tenant host in its tenant, and an
        // unknown host is still refused.
        let central = client.get("http://central.test/shared").await;
        central.assert_status(200);
        assert_eq!(central.json(), json!({ "tenant": null }));
        let tenant = client.get("http://acme.test/shared").await;
        tenant.assert_status(200);
        assert_eq!(tenant.json(), json!({ "tenant": acme_id }));
        let unknown = client.get("http://nobody.test/shared").await;
        unknown.assert_status(404);
        assert_eq!(unknown.json(), not_found);

        // PreventAccessFromCentralDomains: a central host is refused even with a valid header.
        let blocked = client
            .get("http://central.test/by-header")
            .header("x-tenant-id", &acme_id)
            .await;
        blocked.assert_status(404);
        assert_eq!(blocked.json(), not_found);
        // Any other host is identified by the header...
        let by_header = client
            .get("http://api.example.test/by-header")
            .header("x-tenant-id", &acme_id)
            .await;
        by_header.assert_status(200);
        assert_eq!(by_header.json(), json!({ "tenant": acme_id }));
        // ...and fails closed without one, or with an unknown id.
        client
            .get("http://api.example.test/by-header")
            .await
            .assert_status(404);
        client
            .get("http://api.example.test/by-header")
            .header("x-tenant-id", "424242")
            .await
            .assert_status(404);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn broadcast_auth_allows_only_the_current_tenant() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("bcast", common::default_tenancy)
        // A real (signing) connection: `discard` denies every request, which would prove nothing.
        .with_envs([
            ("BROADCAST_CONNECTION", "reverb".to_owned()),
            ("REVERB_APP_ID", "lrt-app".to_owned()),
            ("REVERB_APP_KEY", "lrt-key".to_owned()),
            ("REVERB_APP_SECRET", "lrt-secret".to_owned()),
        ])
        .with_routing(|routing, _| {
            routing.routes(|route| {
                // Universal, so a request without a tenant reaches the channel callback and is
                // denied there (fail closed), not by the middleware.
                route
                    .middleware(InitializeTenancy::new().universal())
                    .group(|route| {
                        let mut channels = Channels::default();
                        channels.private(
                            "tenant.{tenant}.orders",
                            |Params(tenant): Params<String>| async move {
                                Ok(tenancy::broadcast::owns(&tenant))
                            },
                        );
                        route.post("/broadcasting/auth", channels);
                    });
            });
        })
        .create();
    let app = Arc::new(app);
    let client = Arc::clone(&app);
    common::with_central(&app, "bcast", async move |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner
            .provision_with_domains(
                Tenant::new(0),
                vec![("acme.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        let globex = provisioner
            .provision_with_domains(
                Tenant::new(0),
                vec![("globex.test".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        let auth = |host: &str, channel: String| {
            client
                .post(format!("http://{host}/broadcasting/auth"))
                .json(json!({ "socket_id": "1234.5678", "channel_name": channel }))
        };
        let acme_channel = format!("private-tenant.{}.orders", acme.id);
        let globex_channel = format!("private-tenant.{}.orders", globex.id);

        // The tenant's own channel: a real signed grant.
        let allowed = auth("acme.test", acme_channel.clone()).await;
        allowed.assert_status(200);
        let grant = allowed.json();
        let signature = grant["auth"].as_str().expect("an auth signature");
        assert!(signature.starts_with("lrt-key:"), "{grant}");
        auth("globex.test", globex_channel.clone())
            .await
            .assert_status(200);

        // Another tenant's channel: denied.
        auth("acme.test", globex_channel.clone())
            .await
            .assert_status(403);
        auth("globex.test", acme_channel.clone())
            .await
            .assert_status(403);

        // No tenant (central host): denied, for every tenant's channel.
        auth("central.test", acme_channel).await.assert_status(403);
        auth("central.test", globex_channel)
            .await
            .assert_status(403);
    })
    .await;
}
