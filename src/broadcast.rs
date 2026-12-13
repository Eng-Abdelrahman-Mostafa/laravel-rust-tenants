//! Tenant-namespaced broadcast channels with fail-closed authorization.
//!
//! Name every tenant channel `tenant.{tenant}.<name>` and put the tenant id in the event:
//!
//! ```ignore
//! #[derive(Event)]
//! #[event(broadcast(private = "tenant.{tenant}.orders.{order_id}"))]
//! pub struct OrderShipped {
//!     pub tenant: String,   // tenancy::broadcast::tenant_segment()?
//!     pub order_id: i64,
//! }
//! ```
//!
//! Authorize with [`owns`], and serve `POST /broadcasting/auth` behind
//! [`InitializeTenancy`](crate::middleware::InitializeTenancy):
//!
//! ```ignore
//! channel.private("tenant.{tenant}.orders.{order}", async |Params((tenant, order)): Params<(String, i64)>, user: Authenticated<User>| {
//!     tenancy::broadcast::owns(&tenant) && user_can_see(&user, order).await
//! });
//! ```
//!
//! [`owns`] is `false` in central context, for another tenant, and for an empty or malformed
//! segment, so a channel that forgets the check on the tenant domain, or a request that reaches the
//! auth route without tenancy, is denied rather than allowed.

use crate::error::{Result, TenancyError};

/// The first segment of every tenant channel.
pub const PREFIX: &str = "tenant";

/// The current tenant's id as a channel segment.
///
/// # Errors
///
/// Fails in central context: an event must never broadcast on a tenant channel without a tenant.
pub fn tenant_segment() -> Result<String> {
    crate::current_id()
        .map(|id| id.to_string())
        .ok_or_else(|| TenancyError::NotIdentified.into())
}

/// `tenant.<current id>.<name>`.
///
/// # Errors
///
/// Fails in central context.
pub fn channel(name: &str) -> Result<String> {
    Ok(format!(
        "{PREFIX}.{}.{}",
        tenant_segment()?,
        name.trim_start_matches('.')
    ))
}

/// Whether the channel's tenant segment is the current tenant. `false` in central context.
#[must_use]
pub fn owns(segment: &str) -> bool {
    !segment.is_empty()
        && !segment.contains('.')
        && crate::current_id().is_some_and(|id| id.to_string() == segment)
}

/// Whether a full channel name (`private-tenant.7.orders.1`, `tenant.7.orders`) belongs to the
/// current tenant. `false` for non-tenant channels and in central context.
#[must_use]
pub fn owns_channel(channel: &str) -> bool {
    let name = channel
        .strip_prefix("private-")
        .or_else(|| channel.strip_prefix("presence-"))
        .unwrap_or(channel);
    let mut parts = name.splitn(3, '.');
    matches!(parts.next(), Some(PREFIX)) && parts.next().is_some_and(owns)
}
