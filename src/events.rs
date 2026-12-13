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
pub struct TenantCreating {
    /// The tenant about to be created (its id may still be unassigned for big-integer ids).
    pub tenant: Tenant,
}

/// After a tenant row is inserted (before provisioning).
#[derive(Debug, Clone)]
pub struct TenantCreated {
    /// The created tenant.
    pub tenant: Tenant,
}

/// After a tenant is saved.
#[derive(Debug, Clone)]
pub struct TenantUpdated {
    /// The saved tenant.
    pub tenant: Tenant,
}

/// Before a tenant is deleted or purged. Returning an error from a listener aborts it.
#[derive(Debug, Clone)]
pub struct TenantDeleting {
    /// The tenant about to be deleted.
    pub tenant: Tenant,
}

/// After a tenant is deleted or purged.
#[derive(Debug, Clone)]
pub struct TenantDeleted {
    /// The deleted tenant's id.
    pub tenant_id: TenantId,
}

/// After a domain is attached.
#[derive(Debug, Clone)]
pub struct DomainCreated {
    /// The new domain.
    pub domain: Domain,
}

/// After a domain changes.
#[derive(Debug, Clone)]
pub struct DomainUpdated {
    /// The domain after the change.
    pub domain: Domain,
    /// The host before the change.
    pub previous_host: String,
}

/// After a domain is detached.
#[derive(Debug, Clone)]
pub struct DomainDeleted {
    /// The removed domain.
    pub domain: Domain,
}

/// A tenant was identified and its bootstrappers are about to run.
#[derive(Debug, Clone)]
pub struct TenancyInitialized {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// Every bootstrapper succeeded and the tenant is now current.
#[derive(Debug, Clone)]
pub struct TenancyBootstrapped {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// The tenant scope ended and every bootstrapper was reverted.
#[derive(Debug, Clone)]
pub struct TenancyEnded {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// Provisioning a tenant finished.
#[derive(Debug, Clone)]
pub struct TenantProvisioned {
    /// The tenant.
    pub tenant_id: TenantId,
}

/// Provisioning a tenant failed; completed steps were compensated.
#[derive(Debug, Clone)]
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
