//! The package's commands without your application: run it on database hosts, where the
//! application isn't deployed, to keep each PostgreSQL server in its cluster role.
//!
//! ```shell
//! cargo install laravel-rust-tenants --bin tenancy-agent
//! # Configured like the application: DATABASE_URL (or DB_*), TENANCY_REPLICAS, TENANCY_FAILOVER...
//! # from the environment or a .env in the working directory.
//! tenancy-agent tenants:cluster:agent --server db-1:5432 --data-dir /var/lib/postgresql/17/main
//! tenancy-agent tenants:cluster:status
//! tenancy-agent list
//! ```
//!
//! It holds no tenant migrations, routes or bootstrappers of yours, so run tenant migrations,
//! seeders and `tenants:run` from the application itself.

use std::process::ExitCode;

fn main() -> ExitCode {
    laravel::Application::configure()
        .with_providers(|providers| {
            providers.add(tenancy::TenancyServiceProvider::new());
        })
        .run()
}
