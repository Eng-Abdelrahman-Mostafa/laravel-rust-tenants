//! A minimal multi-tenant application: a database per tenant, resolved by domain.
//!
//! ```shell
//! export DATABASE_URL=postgres://localhost/tenancy_example   # an empty database
//! export TENANCY_CENTRAL_DOMAINS=localhost
//! cargo run --example minimal -- migrate                     # the central tables
//! cargo run --example minimal -- demo:setup                  # two tenants and their domains
//! cargo run --example minimal -- tenants:list
//! cargo run --example minimal -- tenants:run --all notes:count
//! cargo run --example minimal -- serve                       # then open http://acme.localhost:8000/notes
//! ```

use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::http::{Json, Request};
use serde_json::json;
use tenancy::middleware::{CentralOnly, InitializeTenancy};
use tenancy::provision::Provisioner;
use tenancy::storage::Storage;
use tenancy::{DomainKind, Tenancy, TenancyServiceProvider, Tenant};

laravel::db::migrations!(fn tenant_migrations = "examples/minimal/tenant_migrations");

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new().bootstrappers(|builder| {
                builder
                    .default_bootstrappers()
                    .bootstrapper(Storage)
                    .tenant_migrations(tenant_migrations())
            }));
        })
        .with_commands(|commands, _| {
            commands.add::<Setup>();
            commands.add::<CountNotes>();
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.middleware(CentralOnly::new()).group(|route| {
                    route.get("/", async || Json(json!({ "app": "central" })));
                });
                route.middleware(InitializeTenancy::new()).group(|route| {
                    route.get("/notes", async || -> laravel::Result<Json<serde_json::Value>> {
                        let rows = tenancy::db::connection()?.query("SELECT body FROM notes ORDER BY id").select().await?;
                        let notes: Vec<String> = rows.iter().map(|row| row.try_get::<String>("body")).collect::<Result<_, _>>()?;
                        Ok(Json(json!({ "tenant": tenancy::current_id().map(|id| id.to_string()), "notes": notes })))
                    });
                    route.post("/notes", async |request: Request| -> laravel::Result<Json<serde_json::Value>> {
                        let body = request.header("x-note").unwrap_or("hello").to_owned();
                        tenancy::db::connection()?.query("INSERT INTO notes (body) VALUES ($1)").bind(body).statement().await?;
                        Ok(Json(json!({ "created": true })))
                    });
                });
            });
        })
        .run()
}

/// Create two demo tenants with domains, databases and migrations.
#[derive(clap::Parser)]
#[command(name = "demo:setup")]
struct Setup;

#[laravel::console::command]
impl Setup {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let tenancy = Tenancy::current_instance().await?;
        let provisioner = Provisioner::new(tenancy.clone());
        for (name, host) in [("Acme", "acme.localhost"), ("Globex", "globex.localhost")] {
            if tenancy.store().find_by_domain(host).await?.is_some() {
                console.info(format!("{host} already exists"));
                continue;
            }
            let tenant = provisioner
                .provision_with_domains(
                    Tenant::new(0).with("name", name),
                    vec![(host.to_owned(), DomainKind::Frontend, true)],
                )
                .await?;
            tenancy
                .run(tenant.clone(), async {
                    tenancy::db::connection()?
                        .query("INSERT INTO notes (body) VALUES ($1)")
                        .bind(format!("Welcome to {name}"))
                        .statement()
                        .await
                })
                .await??;
            console.success(format!("Tenant {} at {host}", tenant.id));
        }
        Ok(())
    }
}

/// Print the current tenant's note count. Run it with `tenants:run`.
#[derive(clap::Parser)]
#[command(name = "notes:count")]
struct CountNotes;

#[laravel::console::command]
impl CountNotes {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let tenant = tenancy::require()?;
        let row = tenancy::db::connection()?
            .query("SELECT count(*)::bigint AS n FROM notes")
            .select_one()
            .await?
            .expect("count returns a row");
        console.line(format!(
            "tenant {} has {} notes",
            tenant.id,
            row.try_get::<i64>("n")?
        ));
        Ok(())
    }
}
