//! Lifecycle events, dispatched through the framework's event dispatcher.
//!
//! Listen with `events.listen(async |event: Event<tenancy::events::TenantCreated>| { .. })` in
//! `with_events`, or `#[listener]` functions. Events are only dispatched inside a running
//! application (a request, command, job or `Application::scope`); outside one (plain unit tests)
//! they are skipped.
//!
//! `TenantCreating` and `TenantDeleting` are dispatched before the change: a listener that returns
//! an error vetoes it. The other events are notifications: a failing listener is reported but doesn't
//! undo the change.

use crate::id::TenantId;
use crate::model::{Domain, Tenant};

/// Before a tenant row is inserted. Returning an error from a listener aborts creation.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenantCreating {
    /// The tenant about to be created (its id may still be unassigned for big-integer ids).
    pub tenant: Tenant,
}

/// After a tenant row is inserted (before provisioning).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenantCreated {
    /// The created tenant.
    pub tenant: Tenant,
}

/// After a tenant is saved.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenantUpdated {
    /// The saved tenant.
    pub tenant: Tenant,
}

/// Before a tenant is deleted or purged. Returning an error from a listener aborts it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenantDeleting {
    /// The tenant about to be deleted.
    pub tenant: Tenant,
}

/// After a tenant is deleted or purged.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenantDeleted {
    /// The deleted tenant's id.
    pub tenant_id: TenantId,
}

/// After a domain is attached.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DomainCreated {
    /// The new domain.
    pub domain: Domain,
}

/// After a domain changes.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DomainUpdated {
    /// The domain after the change.
    pub domain: Domain,
    /// The host before the change.
    pub previous_host: String,
}

/// After a domain is detached.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DomainDeleted {
    /// The removed domain.
    pub domain: Domain,
}

/// A tenant was identified and its bootstrappers are about to run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenancyInitialized {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// Every bootstrapper succeeded and the tenant is now current.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenancyBootstrapped {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// The tenant scope ended and every bootstrapper was reverted.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenancyEnded {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// Provisioning a tenant finished.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenantProvisioned {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// Provisioning a tenant failed; completed steps were compensated.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TenantProvisioningFailed {
    /// The tenant.
    pub tenant_id: TenantId,
    /// The error message.
    pub message: String,
}

/// Dispatch `event` when running inside an application, returning a listener's error.
///
/// # Errors
///
/// Returns the first failing listener's error.
pub async fn dispatch<E: Send + Sync + 'static>(event: E) -> crate::Result<()> {
    if laravel::context::Context::current().is_none() {
        return Ok(());
    }
    laravel::event::dispatch(event).await
}

/// Dispatch a notification event, reporting (not returning) listener errors.
pub async fn notify<E: Send + Sync + 'static>(event: E) {
    if let Err(error) = dispatch(event).await {
        tracing::error!(%error, "a tenancy event listener failed");
        laravel::report(error);
    }
}

/// This process promoted a replica because the primary failed (`TENANCY_FAILOVER=auto`).
///
/// Fires once across all processes: only the process holding the promotion lock promotes. It is
/// dispatched after the promotion finished and the lock was released, so a slow or failing
/// listener never holds up a failover. Servers are `host:port`, never with credentials.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PrimaryPromoted {
    /// The primary that failed, when one was known.
    pub previous: Option<String>,
    /// The promoted server.
    pub primary: String,
    /// Why, as the cluster status shows it.
    pub reason: String,
}

/// This process moved the primary on purpose (`tenants:cluster:switchover`, or an automatic
/// failback) without losing writes. Fires once, in the process that switched.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PrimarySwitchedOver {
    /// The primary before.
    pub previous: String,
    /// The primary now.
    pub primary: String,
}

/// This process fenced a primary that lost the election (made it read-only and ended its
/// sessions). Fencing isn't under a lock, so two processes checking at the same moment can both
/// report it; fencing twice is harmless.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServerFenced {
    /// The fenced server.
    pub server: String,
}

/// This process noticed that the primary changed: its writes go to `primary` from now on. Fires
/// in every process (each learns it on its own), so use [`PrimaryPromoted`] to alert once.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PrimaryChanged {
    /// The primary this process wrote to before.
    pub previous: String,
    /// The primary it writes to now.
    pub primary: String,
}

/// A read replica went out of rotation, or came back. Fires in the process that checked it; with
/// shared health (Redis, or another shared central store) one process checks each replica per
/// interval, so it fires once. Not fired for the first check after a process starts.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplicaHealthChanged {
    /// The replica, `host:port`.
    pub replica: String,
    /// Whether it now serves reads.
    pub healthy: bool,
    /// Why it was taken out, when it was.
    pub reason: Option<String>,
}
