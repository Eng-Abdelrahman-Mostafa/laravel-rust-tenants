//! Multi-tenancy for [Laravel Rust](https://github.com/laravel/rust-framework).
//!
//! See the README for a guided tour. The short version:
//!
//! - [`TenancyServiceProvider`] registers the configuration, the [`Tenancy`] service, the central
//!   migrations and the `tenants:*` commands.
//! - [`middleware::InitializeTenancy`] identifies the tenant of a request and runs the request
//!   inside [`Tenancy::run`].
//! - [`run`] and [`central`] switch context for a future and always restore the previous one.
//! - [`Bootstrapper`]s isolate the database, cache, storage, configuration and logs.
//! - [`replicas`] spreads reads over healthy read replicas, and [`cluster`] follows, promotes,
//!   fences and rejoins the PostgreSQL primary (`TENANCY_FAILOVER`).

#![doc(
    html_logo_url = "https://raw.githubusercontent.com/Eng-Abdelrahman-Mostafa/laravel-rust-tenants/main/assets/logo.png"
)]
#![doc(
    html_favicon_url = "https://raw.githubusercontent.com/Eng-Abdelrahman-Mostafa/laravel-rust-tenants/main/assets/logo.png"
)]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod admin;
pub mod backup;
pub mod bootstrap;
pub mod broadcast;
pub mod cache;
pub mod cluster;
pub mod commands;
pub mod config;
mod context;
pub mod db;
pub mod error;
pub mod events;
pub mod hybrid;
pub mod id;
pub mod impersonation;
pub mod metrics;
pub mod middleware;
pub mod migrate;
pub mod migrations;
pub mod model;
pub mod provider;
pub mod provision;
pub mod purge;
pub mod queue;
pub mod rate_limit;
pub mod registry;
pub mod replicas;
pub mod resolver;
pub mod retry;
pub mod rls;
pub mod runner;
pub mod schedule;
pub mod signing;
pub mod sql;
pub mod storage;
pub mod store;
pub mod sync;
mod tenancy;
pub mod testing;
pub mod usage;

pub use bootstrap::{Bootstrapper, Scope};
pub use config::TenancyConfig;
pub use context::{central, current, current_id, is_tenant, require, run, scoped, spawn};
pub use error::{Result, TenancyError};
pub use id::{IdKind, TenantId};
pub use model::{Domain, DomainKind, Maintenance, Tenant};
pub use provider::TenancyServiceProvider;
pub use tenancy::{Tenancy, TenancyBuilder};

/// The current scope's override of a config key (`"mail.from"`, `"timezone"`), from the
/// [`ConfigOverrides`](bootstrap::ConfigOverrides) bootstrapper. `None` in central context, when the
/// tenant doesn't override the key, or when the bootstrapper isn't registered: fall back to the
/// application config.
#[must_use]
pub fn overrides<T: serde::de::DeserializeOwned>(key: &str) -> Option<T> {
    scoped::<bootstrap::Overrides>()?.get(key)
}
