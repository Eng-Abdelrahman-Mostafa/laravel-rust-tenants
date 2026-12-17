//! Failover end to end: a tenant app on a PostgreSQL primary with two streaming replicas, which
//! keeps taking writes while the primary is killed.
//!
//! ```shell
//! examples/failover/cluster.sh up            # a primary and two replicas; prints what to export
//! export ...                                 # the lines it printed (needs a Redis on REDIS_URL)
//! export APP_ENV=local                      # so `migrate` runs without --force
//! cargo run --example failover --features redis -- migrate
//! cargo run --example failover --features redis -- demo:setup
//! cargo run --example failover --features redis -- serve &
//!
//! curl -X POST -H 'x-note: before' http://acme.localhost:8000/api/notes
//! examples/failover/cluster.sh kill 0        # the primary dies
//! curl -X POST -H 'x-note: during' http://acme.localhost:8000/api/notes   # held, then succeeds
//! curl http://acme.localhost:8000/api/notes   # reads go to replicas: for a moment after a
//!                                             # promotion one may not have the newest write yet
//! curl http://localhost:8000/metrics         # tenancy_cluster_primary now names a replica
//! cargo run --example failover --features redis -- tenants:cluster
//!
//! examples/failover/cluster.sh down
//! ```
//!
//! The pieces: `TENANCY_FAILOVER=auto` promotes a replica after two failed checks; requests that
//! start meanwhile wait for it (`TENANCY_FAILOVER_WAIT`); a write that was running on the dead
//! primary is retried in a new scope by `run_with_retry`; the failover events are logged; and
//! `/metrics` serves the cluster's state to Prometheus.

use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::event::Event;
use laravel::http::{Json, Request};
use serde_json::json;
use tenancy::events::{PrimaryChanged, PrimaryPromoted, ReplicaHealthChanged, ServerFenced};
use tenancy::middleware::{CentralOnly, InitializeTenancy};
use tenancy::provision::Provisioner;
use tenancy::retry::Retry;
use tenancy::{DomainKind, Tenancy, TenancyServiceProvider, Tenant};

laravel::db::migrations!(fn tenant_migrations = "examples/minimal/tenant_migrations");

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new().bootstrappers(|builder| {
                builder
                    .default_bootstrappers()
                    .tenant_migrations(tenant_migrations())
            }));
        })
        .with_events(|events, _| {
            // Each promotion and fence is reported once, by the process that did it; every
            // process reports the primary it switched to.
            events
                .listen(async |event: Event<PrimaryPromoted>| {
                    tracing::error!(primary = %event.primary, reason = %event.reason, "promoted a replica");
                })
                .listen(async |event: Event<ServerFenced>| {
                    tracing::warn!(server = %event.server, "fenced the old primary");
                })
                .listen(async |event: Event<PrimaryChanged>| {
                    tracing::warn!(from = %event.previous, to = %event.primary, "writes moved");
                })
                .listen(async |event: Event<ReplicaHealthChanged>| {
                    tracing::warn!(replica = %event.replica, healthy = event.healthy, "replica health");
                });
        })
        .with_commands(|commands, _| {
            commands.add::<Setup>();
        })
        .with_routing(|routing, _| {
            // A JSON API (`/api/...`): no session or CSRF token.
            routing.api(|route| {
                route.middleware(InitializeTenancy::new()).group(|route| {
                    route.get("/notes", notes);
                    route.post("/notes", add_note);
                });
            });
            routing.routes(|route| {
                // Behind your monitoring's network or authentication in production: it shows the
                // database topology.
                route.middleware(CentralOnly::new()).group(|route| {
                    route.get("/metrics", tenancy::metrics::prometheus);
                });
            });
        })
        .run()
}

async fn notes() -> laravel::Result<Json<serde_json::Value>> {
    let rows = tenancy::db::connection()?
        .query("SELECT body FROM notes ORDER BY id")
        .select()
        .await?;
    let notes: Vec<String> = rows
        .iter()
        .map(|row| row.try_get::<String>("body"))
        .collect::<Result<_, _>>()?;
    Ok(Json(json!({ "notes": notes })))
}

/// One transaction, so a retry after a failover never writes the note twice: a failure left
/// nothing behind.
async fn add_note(request: Request) -> laravel::Result<Json<serde_json::Value>> {
    let body = request.header("x-note").unwrap_or("hello").to_owned();
    let tenancy = Tenancy::current_instance().await?;
    let tenant = tenancy::require()?;
    let attempts = std::sync::atomic::AtomicU32::new(0);
    tenancy
        .run_with_retry(tenant, Retry::new(), || {
            attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let body = body.clone();
            async move {
                tenancy::db::connection()?
                    .transaction(async |transaction| {
                        transaction
                            .query("INSERT INTO notes (body) VALUES ($1)")
                            .bind(body)
                            .statement()
                            .await?;
                        Ok(())
                    })
                    .await
            }
        })
        .await?;
    Ok(Json(json!({
        "created": true,
        "attempts": attempts.load(std::sync::atomic::Ordering::Relaxed),
    })))
}

/// Create a demo tenant at acme.localhost.
#[derive(clap::Parser)]
#[command(name = "demo:setup")]
struct Setup;

#[laravel::console::command]
impl Setup {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let tenancy = Tenancy::current_instance().await?;
        if tenancy
            .store()
            .find_by_domain("acme.localhost")
            .await?
            .is_some()
        {
            console.info("acme.localhost already exists");
            return Ok(());
        }
        let tenant = Provisioner::new(tenancy.clone())
            .provision_with_domains(
                Tenant::new(0).with("name", "Acme"),
                vec![("acme.localhost".to_owned(), DomainKind::Frontend, true)],
            )
            .await?;
        console.success(format!("Tenant {} at acme.localhost", tenant.id));
        Ok(())
    }
}
