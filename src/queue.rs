//! Tenant-aware queued jobs.
//!
//! A job carries its tenant **explicitly** in a [`TenantKey`] field, and the [`InTenant`] job
//! middleware runs the job inside that tenant's scope on the worker: the database connection,
//! cache namespace, disk, config overrides and log context are all the tenant's, exactly as in the
//! request that dispatched it, and they are reverted when the job ends.
//!
//! ```ignore
//! use laravel::queue::{IntoMiddleware, Queueable, job};
//! use tenancy::queue::{InTenant, TenantKey};
//!
//! #[derive(Queueable)]
//! pub struct SendInvoice {
//!     pub tenant: TenantKey,   // TenantKey::current() when dispatching
//!     pub invoice_id: i64,
//! }
//!
//! #[job]
//! impl SendInvoice {
//!     fn middleware(&self) -> impl IntoMiddleware {
//!         InTenant(self.tenant.clone())
//!     }
//!
//!     async fn handle(self) -> laravel::Result<()> {
//!         let invoice = Invoice::find_or_fail(self.invoice_id).await?; // tenant database
//!         Ok(())
//!     }
//! }
//! ```
//!
//! **Don't put tenant models in job fields.** The framework reloads model fields before any job
//! middleware runs, so they would be loaded from the central database. Carry ids and load the
//! models in `handle`.
//!
//! **Make unique and debounce keys tenant-aware.** A `debounce_id` of `post_id` lets tenant A's
//! dispatch supersede tenant B's post 7. Use [`TenantKey::scoped`] (or [`unique_key`]) to build
//! such keys.

use std::fmt;
use std::time::Duration;

use laravel::queue::{Attempt, Middleware, Next};
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::id::TenantId;
use crate::tenancy::Tenancy;

/// The tenant a job belongs to, or central.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantKey(pub Option<TenantId>);

impl Default for TenantKey {
    /// The current tenant at the time the job is built.
    fn default() -> Self {
        Self::current()
    }
}

impl TenantKey {
    /// The current tenant, or central.
    #[must_use]
    pub fn current() -> Self {
        Self(crate::current_id())
    }

    /// A specific tenant.
    #[must_use]
    pub fn tenant(id: impl Into<TenantId>) -> Self {
        Self(Some(id.into()))
    }

    /// Central.
    #[must_use]
    pub fn central() -> Self {
        Self(None)
    }

    /// `<tenant>:<key>` (or `central:<key>`), for `debounce_id`, unique keys and lock names.
    #[must_use]
    pub fn scoped(&self, key: impl fmt::Display) -> String {
        match &self.0 {
            Some(id) => format!("tenant:{id}:{key}"),
            None => format!("central:{key}"),
        }
    }
}

/// `key` scoped to the current tenant: `tenant:<id>:<key>` or `central:<key>`.
#[must_use]
pub fn unique_key(key: impl fmt::Display) -> String {
    TenantKey::current().scoped(key)
}

/// Job middleware that runs the job inside its tenant's scope (or explicit central context).
///
/// When the tenant no longer exists the job is deleted, not retried, and a warning is logged.
#[derive(Debug, Clone)]
pub struct InTenant(pub TenantKey);

impl Middleware for InTenant {
    async fn handle(self, attempt: &Attempt, next: Next) -> Result<()> {
        let tenancy = Tenancy::current_instance().await?;
        match self.0.0 {
            None => tenancy.central(next.run()).await,
            Some(id) => match tenancy.store().find(&id).await? {
                Some(tenant) => tenancy.run(tenant, next.run()).await?,
                None => {
                    tracing::warn!(tenant_id = %id, "deleting a queued job whose tenant no longer exists");
                    attempt.delete();
                    Ok(())
                }
            },
        }
    }
}

/// Job middleware that keeps two jobs with the same key from running at once **for the same
/// tenant**, using a lock in the central cache store named `tenant:<id>:<key>`. A job that finds
/// the lock taken is released back onto the queue after `retry_after`.
///
/// A release counts as a try (the framework's `tries` counts releases), so a job with the default
/// single try **fails** the first time it finds the lock taken. Give such jobs room, for example
/// `#[job(tries = 5)]`. The lock lives in the central cache store, so every worker that may run
/// the job must share that store (database or Redis, not `memory`).
#[derive(Debug, Clone)]
pub struct WithoutOverlapping {
    tenant: TenantKey,
    key: String,
    lock_for: Duration,
    retry_after: Duration,
}

impl WithoutOverlapping {
    /// Lock `key` for the job's tenant, for at most `lock_for`.
    #[must_use]
    pub fn new(tenant: &TenantKey, key: impl fmt::Display, lock_for: Duration) -> Self {
        Self {
            tenant: tenant.clone(),
            key: key.to_string(),
            lock_for,
            retry_after: Duration::from_secs(10),
        }
    }

    /// Release blocked jobs after `delay` (default 10 seconds).
    #[must_use]
    pub fn retry_after(mut self, delay: Duration) -> Self {
        self.retry_after = delay;
        self
    }
}

impl Middleware for WithoutOverlapping {
    async fn handle(self, attempt: &Attempt, next: Next) -> Result<()> {
        let name = self.tenant.scoped(format!("overlap:{}", self.key));
        let lock = crate::cache::central()?.lock(&name, self.lock_for);
        if !lock.acquire().await? {
            attempt.release(self.retry_after);
            return Ok(());
        }
        let result = next.run().await;
        lock.release().await?;
        result
    }
}
