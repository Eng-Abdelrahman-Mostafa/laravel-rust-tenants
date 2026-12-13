//! The current tenant, kept in a task-local frame.
//!
//! The frame is a Tokio task-local value set for the duration of a future by
//! [`Tenancy::run`](crate::Tenancy::run) or [`central`]. Nested scopes shadow the outer one and the
//! outer one is back as soon as the inner future finishes, so code can enter another tenant (or
//! central) and always return to where it was. Several scopes can be polled concurrently on one
//! task (a `join!` or a `buffer_unordered` over tenants): each sees its own tenant.
//!
//! The framework's own context values (`laravel::context::add`) are shared by every clone of a
//! request's context, so they are only *mirrored* for log lines; the task-local frame is the source
//! of truth.
//!
//! Task-locals don't cross `tokio::spawn`. Use [`spawn`], which carries the frame, the framework
//! context and the tracing span.

use std::future::Future;
use std::sync::{Arc, OnceLock};

use crate::bootstrap::Scope;
use crate::error::Result;
use crate::id::TenantId;
use crate::model::Tenant;
use crate::tenancy::Tenancy;

/// One active tenant scope.
#[derive(Clone)]
pub(crate) struct Frame {
    pub(crate) tenant: Arc<Tenant>,
    pub(crate) scope: Arc<Scope>,
    pub(crate) tenancy: Tenancy,
}

tokio::task_local! {
    /// `Some` inside a tenant scope, `None` inside an explicit central scope.
    static FRAME: Option<Frame>;
}

/// The frame a process-wide tenant command runs in (`tenants:run`), used when no task-local frame
/// is set.
static PROCESS_FRAME: OnceLock<Frame> = OnceLock::new();

pub(crate) fn frame() -> Option<Frame> {
    match FRAME.try_with(Clone::clone) {
        Ok(frame) => frame,
        Err(_) => PROCESS_FRAME.get().cloned(),
    }
}

pub(crate) fn set_process_frame(frame: Frame) -> bool {
    PROCESS_FRAME.set(frame).is_ok()
}

pub(crate) fn scope_frame<F: Future>(
    frame: Option<Frame>,
    future: F,
) -> impl Future<Output = F::Output> {
    FRAME.scope(frame, future)
}

/// The current tenant, or `None` in central context.
#[must_use]
pub fn current() -> Option<Arc<Tenant>> {
    frame().map(|frame| frame.tenant)
}

/// The current tenant's id, or `None` in central context.
#[must_use]
pub fn current_id() -> Option<TenantId> {
    frame().map(|frame| frame.tenant.id.clone())
}

/// Whether code runs inside a tenant scope.
#[must_use]
pub fn is_tenant() -> bool {
    frame().is_some()
}

/// The current tenant, or an error. Use in code that must never run centrally.
///
/// # Errors
///
/// Returns [`TenancyError::NotIdentified`](crate::TenancyError::NotIdentified) in central context.
pub fn require() -> Result<Arc<Tenant>> {
    current().ok_or_else(|| crate::TenancyError::NotIdentified.into())
}

/// A value a bootstrapper stored in the current scope, such as the tenant's
/// [`Overrides`](crate::bootstrap::Overrides) or [`TenantDisk`](crate::storage::TenantDisk).
#[must_use]
pub fn scoped<T: Send + Sync + 'static>() -> Option<Arc<T>> {
    frame().and_then(|frame| frame.scope.get_arc::<T>())
}

/// Run `future` as `tenant`, restoring whatever was active before when it ends.
///
/// Uses the [`Tenancy`] service of the current application. See [`Tenancy::run`].
///
/// # Errors
///
/// Fails when a bootstrapper fails (after reverting the ones that ran) or when no `Tenancy`
/// service is available.
pub async fn run<F: Future>(tenant: impl Into<Arc<Tenant>>, future: F) -> Result<F::Output> {
    Tenancy::current_instance().await?.run(tenant, future).await
}

/// Run `future` in central context: no current tenant, and the central connection as the default
/// database connection. Whatever was active before is restored when it ends.
///
/// # Errors
///
/// Fails when no `Tenancy` service is available.
pub async fn central<F: Future>(future: F) -> Result<F::Output> {
    let tenancy = Tenancy::current_instance().await?;
    Ok(tenancy.central(future).await)
}

/// Spawn a task that keeps the current tenant, the framework context and the tracing span.
///
/// `tokio::spawn` starts a task without task-locals, so inside it the tenant is unknown and
/// queries would hit the central database. Add `tokio::spawn` to `disallowed-methods` in
/// `clippy.toml` (see the README) and use this instead.
///
/// # Panics
///
/// Panics outside the application context, as `laravel::task::spawn` does.
pub fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    // `laravel::task::spawn` carries the framework context, which includes the scoped default
    // database connection, and the tracing span. The tenant frame is ours to carry.
    match FRAME.try_with(Clone::clone) {
        Ok(frame) => laravel::task::spawn(FRAME.scope(frame, future)),
        Err(_) => laravel::task::spawn(future),
    }
}
