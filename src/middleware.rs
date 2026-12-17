//! HTTP middleware: identify the tenant and run the request inside its scope, keep tenant routes
//! off central domains, keep central routes off tenant domains, and per-tenant maintenance mode.

use std::future::Future;
use std::sync::Arc;

use laravel::http::{IntoResponse as _, Json, Middleware, Next, Request, Response};
use serde_json::json;

use crate::error::Result;
use crate::model::Maintenance;
use crate::resolver::{Cached, DomainResolver, Resolution, Resolver};
use crate::tenancy::Tenancy;

type Responder = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

/// What to answer when no tenant matches.
#[derive(Clone, Default)]
#[non_exhaustive]
pub enum OnFail {
    /// `404` with `{"message": "Tenant not found."}`. The response never says which resolver ran or
    /// which database or id was looked up.
    #[default]
    NotFound,
    /// A response of your own.
    Respond(Responder),
}

impl std::fmt::Debug for OnFail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OnFail::NotFound => f.write_str("NotFound"),
            OnFail::Respond(_) => f.write_str("Respond(..)"),
        }
    }
}

impl OnFail {
    /// Answer with a response of your own (a redirect to the marketing site, an HTML page).
    #[must_use]
    pub fn respond(respond: impl Fn(&Request) -> Response + Send + Sync + 'static) -> Self {
        OnFail::Respond(Arc::new(respond))
    }

    /// The response for `request`.
    pub fn response(&self, request: &Request) -> Response {
        match self {
            OnFail::NotFound => not_found(),
            OnFail::Respond(respond) => respond(request),
        }
    }
}

/// The default `404 {"message": "Tenant not found."}`.
pub fn not_found() -> Response {
    Json(json!({ "message": "Tenant not found." }))
        .into_response()
        .with_status(404)
}

/// The `503` of a tenant in maintenance.
pub fn maintenance_response(maintenance: &Maintenance) -> Response {
    let message = maintenance
        .message
        .clone()
        .unwrap_or_else(|| "Service unavailable.".into());
    let response = Json(json!({ "message": message }))
        .into_response()
        .with_status(503);
    match maintenance.retry_after {
        Some(seconds) => response.with_header("retry-after", seconds.to_string()),
        None => response,
    }
}

/// The header that bypasses maintenance mode when it carries the tenant's secret.
pub const BYPASS_HEADER: &str = "x-tenancy-bypass";
/// The cookie that bypasses maintenance mode when it carries the tenant's secret.
pub const BYPASS_COOKIE: &str = "tenancy_bypass";

fn bypasses(request: &Request, maintenance: &Maintenance) -> bool {
    let Some(secret) = maintenance
        .secret
        .as_deref()
        .filter(|secret| !secret.is_empty())
    else {
        return false;
    };
    let presented = request
        .header(BYPASS_HEADER)
        .map(str::to_owned)
        .or_else(|| request.cookie(BYPASS_COOKIE));
    presented.is_some_and(|presented| constant_time_eq(presented.as_bytes(), secret.as_bytes()))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Identifies the tenant and runs the rest of the request inside [`Tenancy::run`].
///
/// - The resolver defaults to [`DomainResolver`] cached for the configured TTL.
/// - When no tenant matches, [`OnFail`] answers (a JSON 404 by default).
/// - Maintenance mode is checked for **every** route this middleware covers, unless turned off
///   with [`without_maintenance`](Self::without_maintenance).
/// - [`universal`](Self::universal) lets requests without a tenant through in central context
///   instead of failing, for routes shared by the central and tenant apps.
#[derive(Clone)]
pub struct InitializeTenancy {
    resolver: Option<Arc<dyn Resolver>>,
    on_fail: OnFail,
    maintenance: bool,
    universal: bool,
}

impl std::fmt::Debug for InitializeTenancy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InitializeTenancy")
            .field("resolver", &self.resolver.as_ref().map(|r| r.name()))
            .field("on_fail", &self.on_fail)
            .field("maintenance", &self.maintenance)
            .field("universal", &self.universal)
            .finish()
    }
}

impl Default for InitializeTenancy {
    fn default() -> Self {
        Self {
            resolver: None,
            on_fail: OnFail::NotFound,
            maintenance: true,
            universal: false,
        }
    }
}

impl InitializeTenancy {
    /// Identify by domain, cached.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Identify with `resolver` instead (wrap it in [`Cached`] to cache it).
    #[must_use]
    pub fn resolver(mut self, resolver: impl Resolver) -> Self {
        self.resolver = Some(Arc::new(resolver));
        self
    }

    /// Answer failed identification with `on_fail`.
    #[must_use]
    pub fn on_fail(mut self, on_fail: OnFail) -> Self {
        self.on_fail = on_fail;
        self
    }

    /// Don't check maintenance mode.
    #[must_use]
    pub fn without_maintenance(mut self) -> Self {
        self.maintenance = false;
        self
    }

    /// Let requests that identify no tenant (a central host, no header) through in central
    /// context. Requests that name a missing tenant still fail.
    #[must_use]
    pub fn universal(mut self) -> Self {
        self.universal = true;
        self
    }

    async fn run(&self, request: Request, next: Next) -> Result<Response> {
        let tenancy = Tenancy::current_instance().await?;
        let resolver = match &self.resolver {
            Some(resolver) => Arc::clone(resolver),
            None => tenancy.default_resolver(),
        };
        let store = tenancy.store();
        let resolution = resolver.resolve(&request, &store).await?;
        match resolution {
            Resolution::Found(tenant) => {
                if self.maintenance
                    && let Some(maintenance) = tenant.maintenance()
                    && !bypasses(&request, &maintenance)
                {
                    return Ok(maintenance_response(&maintenance));
                }
                tenancy.run(tenant, next.run(request)).await
            }
            Resolution::Skip if self.universal => Ok(tenancy.central(next.run(request)).await),
            Resolution::Skip | Resolution::NotFound => Ok(self.on_fail.response(&request)),
        }
    }
}

impl Middleware for InitializeTenancy {
    fn handle(
        &self,
        request: Request,
        next: Next,
    ) -> impl Future<Output = Result<Response>> + Send {
        let this = self.clone();
        async move { this.run(request, next).await }
    }
}

/// Rejects requests to central domains, for tenant-only routes identified some other way (path,
/// header). Answers with [`OnFail`].
#[derive(Debug, Clone, Default)]
pub struct PreventAccessFromCentralDomains {
    on_fail: OnFail,
}

impl PreventAccessFromCentralDomains {
    /// Answer with a JSON 404.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Answer with `on_fail`.
    #[must_use]
    pub fn on_fail(mut self, on_fail: OnFail) -> Self {
        self.on_fail = on_fail;
        self
    }
}

impl Middleware for PreventAccessFromCentralDomains {
    fn handle(
        &self,
        request: Request,
        next: Next,
    ) -> impl Future<Output = Result<Response>> + Send {
        let on_fail = self.on_fail.clone();
        async move {
            let tenancy = Tenancy::current_instance().await?;
            if tenancy.config().is_central_host(&request.host()) {
                return Ok(on_fail.response(&request));
            }
            Ok(next.run(request).await)
        }
    }
}

/// Lets only central domains through, and runs the request in explicit central context. Use on
/// the central app's routes (sign-up, the admin of all tenants) so they can't be reached on a
/// tenant's domain. The host is compared once, exactly, against
/// [`TenancyConfig::central_domains`](crate::TenancyConfig::central_domains).
#[derive(Debug, Clone, Default)]
pub struct CentralOnly {
    on_fail: OnFail,
}

impl CentralOnly {
    /// Answer other hosts with a JSON 404.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Answer other hosts with `on_fail`.
    #[must_use]
    pub fn on_fail(mut self, on_fail: OnFail) -> Self {
        self.on_fail = on_fail;
        self
    }
}

impl Middleware for CentralOnly {
    fn handle(
        &self,
        request: Request,
        next: Next,
    ) -> impl Future<Output = Result<Response>> + Send {
        let on_fail = self.on_fail.clone();
        async move {
            let tenancy = Tenancy::current_instance().await?;
            if !tenancy.config().is_central_host(&request.host()) {
                return Ok(on_fail.response(&request));
            }
            Ok(tenancy.central(next.run(request)).await)
        }
    }
}

/// The default resolver: [`DomainResolver`] cached for the configured TTL.
pub(crate) fn default_resolver(tenancy: &Tenancy) -> Arc<dyn Resolver> {
    Arc::new(Cached::new(
        DomainResolver,
        tenancy.config().resolver_cache_ttl,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_secrets_in_constant_time() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secrets"));
    }
}
