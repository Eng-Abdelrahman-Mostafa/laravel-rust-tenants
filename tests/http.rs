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
use tenancy::resolver::{
    Chain, HeaderResolver, LookupResolver, PathResolver, QueryResolver, SignedStateResolver,
    SubdomainResolver,
};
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

const STATE_KEY: &[u8] = b"lrt-signed-state-key-0123456789abcdef";

/// Every resolver other than domain and header, through real requests: the tenant each finds,
/// and the 404 for an unknown, forged or missing identifier.
#[tokio::test(flavor = "multi_thread")]
async fn every_resolver_identifies_tenants_over_http() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("resolve", common::default_tenancy)
        .with_routing(|routing, _| {
            routing.routes(|route| {
                route
                    .middleware(
                        InitializeTenancy::new().resolver(SubdomainResolver::new(["saas.test"])),
                    )
                    .group(|route| {
                        route.get("/sub", async || whoami());
                    });
                route.get("/metrics", tenancy::metrics::prometheus);
                route
                    .middleware(InitializeTenancy::new().resolver(PathResolver::new().segment(1)))
                    .group(|route| {
                        route.get("/t/{tenant}/whoami", async || whoami());
                    });
                route
                    .middleware(InitializeTenancy::new().resolver(QueryResolver::param("account")))
                    .group(|route| {
                        route.get("/query", async || whoami());
                    });
                route
                    .middleware(
                        InitializeTenancy::new().resolver(SignedStateResolver::new(STATE_KEY)),
                    )
                    .group(|route| {
                        route.get("/oauth/callback", async || whoami());
                    });
                route
                    .middleware(
                        InitializeTenancy::new()
                            .resolver(LookupResolver::header("stripe", "x-stripe-account")),
                    )
                    .group(|route| {
                        route.get("/webhook", async || whoami());
                    });
                route
                    .middleware(
                        InitializeTenancy::new().resolver(
                            Chain::new()
                                .then(HeaderResolver::new())
                                .then(QueryResolver::new()),
                        ),
                    )
                    .group(|route| {
                        route.get("/chain", async || whoami());
                    });
            });
        })
        .create();
    let app = Arc::new(app);
    let client = Arc::clone(&app);
    common::with_central(&app, "resolve", async move |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner
            .provision_with_domains(
                Tenant::new(0),
                vec![("acme".into(), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        let (acme_id, globex_id) = (acme.id.to_string(), globex.id.to_string());
        tenancy
            .store()
            .set_lookup("stripe", "acct_123", &globex.id)
            .await
            .unwrap();
        let is = |id: &str| json!({ "tenant": id });
        let found = async |response: laravel::testing::TestResponse, id: &str| {
            response.assert_status(200);
            assert_eq!(response.json(), is(id));
        };
        let missing = |response: laravel::testing::TestResponse| {
            response.assert_status(404);
        };

        // Subdomain: the label is the domain record; other labels and nested ones are refused.
        found(client.get("http://acme.saas.test/sub").await, &acme_id).await;
        missing(client.get("http://nobody.saas.test/sub").await);
        missing(client.get("http://a.acme.saas.test/sub").await);

        // Path segment.
        found(
            client
                .get(format!("http://api.test/t/{globex_id}/whoami"))
                .await,
            &globex_id,
        )
        .await;
        missing(client.get("http://api.test/t/999999/whoami").await);

        // Query parameter.
        found(
            client
                .get(format!("http://api.test/query?account={acme_id}"))
                .await,
            &acme_id,
        )
        .await;
        missing(client.get("http://api.test/query?account=999999").await);

        // Signed state: a real one finds its tenant; a tampered or foreign-key one doesn't.
        let resolver = SignedStateResolver::new(STATE_KEY);
        let state = resolver
            .state(
                &globex.id,
                std::time::Duration::from_secs(60),
                serde_json::Map::new(),
            )
            .unwrap();
        found(
            client
                .get(format!("http://api.test/oauth/callback?state={state}"))
                .await,
            &globex_id,
        )
        .await;
        let mut tampered = state.clone();
        tampered.pop();
        tampered.push(if state.ends_with('A') { 'B' } else { 'A' });
        missing(
            client
                .get(format!("http://api.test/oauth/callback?state={tampered}"))
                .await,
        );
        let foreign = SignedStateResolver::new(b"another-key-another-key-another-key".to_vec())
            .state(
                &acme.id,
                std::time::Duration::from_secs(60),
                serde_json::Map::new(),
            )
            .unwrap();
        missing(
            client
                .get(format!("http://api.test/oauth/callback?state={foreign}"))
                .await,
        );

        // Lookup table (a webhook's account id).
        found(
            client
                .get("http://api.test/webhook")
                .header("x-stripe-account", "acct_123")
                .await,
            &globex_id,
        )
        .await;
        missing(
            client
                .get("http://api.test/webhook")
                .header("x-stripe-account", "acct_unknown")
                .await,
        );

        // Chain: the header wins, the query is the fallback.
        found(
            client
                .get(format!("http://api.test/chain?tenant={globex_id}"))
                .header("x-tenant-id", &acme_id)
                .await,
            &acme_id,
        )
        .await;
        found(
            client
                .get(format!("http://api.test/chain?tenant={globex_id}"))
                .await,
            &globex_id,
        )
        .await;
        missing(client.get("http://api.test/chain").await);

        // The metrics route: Prometheus text, with the pools this test opened.
        let metrics = client.get("http://central.test/metrics").await;
        metrics.assert_status(200);
        assert!(
            metrics
                .header("content-type")
                .is_some_and(|value| value.starts_with("text/plain; version=0.0.4")),
        );
        let body = metrics.text();
        assert!(body.contains("# TYPE tenancy_pools_open gauge"), "{body}");
        let open: usize = body
            .lines()
            .find_map(|line| line.strip_prefix("tenancy_pools_open "))
            .unwrap()
            .parse()
            .unwrap();
        assert!(open >= 1, "the tenants above opened pools: {body}");
    })
    .await;
}
