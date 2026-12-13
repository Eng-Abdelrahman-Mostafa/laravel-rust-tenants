//! Tenant id in log lines.
//!
//! [`Tenancy::run`](crate::Tenancy::run) already wraps every scope in a `tenancy` tracing span with
//! a `tenant_id` field. This bootstrapper also mirrors the id into the framework's log context
//! (`laravel::context::add("tenant_id", ..)`), so JSON logs and error reports of the request carry
//! it, and restores the previous value (or removes it) when the scope ends.

use async_trait::async_trait;
use serde_json::Value;

use crate::bootstrap::{Bootstrapper, Scope};
use crate::error::Result;
use crate::model::Tenant;

/// The log-context key.
pub const KEY: &str = "tenant_id";

#[derive(Debug, Clone)]
struct Previous(Option<Value>);

/// Mirrors the tenant id into the framework's log context.
#[derive(Debug, Clone, Copy, Default)]
pub struct LogContext;

#[async_trait]
impl Bootstrapper for LogContext {
    fn name(&self) -> &'static str {
        "log_context"
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()> {
        if laravel::context::Context::current().is_some() {
            scope.insert(Previous(laravel::context::get::<Value>(KEY)));
            laravel::context::add(KEY, &tenant.id);
        }
        Ok(())
    }

    async fn revert(&self, _tenant: &Tenant, scope: &Scope) -> Result<()> {
        if laravel::context::Context::current().is_some()
            && let Some(Previous(previous)) = scope.get::<Previous>()
        {
            match previous {
                Some(value) => laravel::context::add(KEY, value),
                None => laravel::context::forget(KEY),
            }
        }
        Ok(())
    }
}
