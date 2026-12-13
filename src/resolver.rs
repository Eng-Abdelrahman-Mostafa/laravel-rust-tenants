//! Tenant identification: from the host, a subdomain, the path, a header, a query parameter, a
//! signed OAuth `state`, or an external-id lookup table, plus a chain and an in-process cache.
//!
//! A resolver returns [`Resolution::Found`] with the tenant, [`Resolution::NotFound`] when the
//! request names a tenant that doesn't exist, or [`Resolution::Skip`] when it doesn't apply (no
//! header, a central host). [`Chain`] tries resolvers in order until one finds a tenant.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Map, Value};

use crate::error::Result;
use crate::id::{IdKind, TenantId};
use crate::model::{Tenant, normalize_host};

/// What a resolver can read from a request. Implemented for `laravel::http::Request` and for
/// [`RequestInfo`], which tests and non-HTTP entry points build by hand.
pub trait RequestView: Send + Sync {
    /// The host, without port.
    fn host(&self) -> String;
    /// The path, starting with `/`.
    fn path(&self) -> String;
    /// A header value.
    fn header(&self, name: &str) -> Option<String>;
    /// A query-string parameter (percent-decoded).
    fn query(&self, name: &str) -> Option<String>;
}

impl RequestView for laravel::http::Request {
    fn host(&self) -> String {
        normalize_host(&laravel::http::Request::host(self))
    }

    fn path(&self) -> String {
        laravel::http::Request::path(self).to_owned()
    }

    fn header(&self, name: &str) -> Option<String> {
        laravel::http::Request::header(self, name).map(str::to_owned)
    }

    fn query(&self, name: &str) -> Option<String> {
        query_param(self.uri().query()?, name)
    }
}

/// Parse one parameter out of a raw query string.
#[must_use]
pub fn query_param(query: &str, name: &str) -> Option<String> {
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

/// A hand-built request, for tests and for identifying tenants outside HTTP.
#[derive(Debug, Clone, Default)]
pub struct RequestInfo {
    /// The host.
    pub host: String,
    /// The path.
    pub path: String,
    /// Headers, keyed by lower-case name.
    pub headers: BTreeMap<String, String>,
    /// Query parameters.
    pub query: BTreeMap<String, String>,
}

impl RequestInfo {
    /// A request to `host` and `path`.
    #[must_use]
    pub fn new(host: &str, path: &str) -> Self {
        Self {
            host: normalize_host(host),
            path: path.to_owned(),
            ..Self::default()
        }
    }

    /// Add a header.
    #[must_use]
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers
            .insert(name.to_ascii_lowercase(), value.to_owned());
        self
    }

    /// Add a query parameter.
    #[must_use]
    pub fn query(mut self, name: &str, value: &str) -> Self {
        self.query.insert(name.to_owned(), value.to_owned());
        self
    }
}

impl RequestView for RequestInfo {
    fn host(&self) -> String {
        self.host.clone()
    }

    fn path(&self) -> String {
        self.path.clone()
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers.get(&name.to_ascii_lowercase()).cloned()
    }

    fn query(&self, name: &str) -> Option<String> {
        self.query.get(name).cloned()
    }
}

/// Where resolvers look tenants up. [`TenantStore`](crate::store::TenantStore) reads the central
/// database; [`MemorySource`] is for tests.
#[async_trait]
pub trait TenantSource: Send + Sync {
    /// The id kind, used to validate ids taken from requests.
    fn id_kind(&self) -> IdKind;
    /// Whether `host` is a central domain.
    fn is_central_host(&self, host: &str) -> bool;
    /// A tenant by id.
    async fn by_id(&self, id: &TenantId) -> Result<Option<Tenant>>;
    /// A tenant by one of its domains.
    async fn by_domain(&self, host: &str) -> Result<Option<Tenant>>;
    /// A tenant by an external id.
    async fn by_lookup(&self, source: &str, external_id: &str) -> Result<Option<Tenant>>;
}

#[async_trait]
impl TenantSource for crate::store::TenantStore {
    fn id_kind(&self) -> IdKind {
        self.tenancy().config().id_kind
    }

    fn is_central_host(&self, host: &str) -> bool {
        self.tenancy().config().is_central_host(host)
    }

    async fn by_id(&self, id: &TenantId) -> Result<Option<Tenant>> {
        self.find(id).await
    }

    async fn by_domain(&self, host: &str) -> Result<Option<Tenant>> {
        self.find_by_domain(host).await
    }

    async fn by_lookup(&self, source: &str, external_id: &str) -> Result<Option<Tenant>> {
        self.find_by_lookup(source, external_id).await
    }
}

/// An in-memory [`TenantSource`].
#[derive(Debug, Clone, Default)]
pub struct MemorySource {
    /// The id kind.
    pub id_kind: IdKind,
    /// Central hosts.
    pub central: Vec<String>,
    /// Tenants by id.
    pub tenants: HashMap<TenantId, Tenant>,
    /// Host to tenant id.
    pub domains: HashMap<String, TenantId>,
    /// `(source, external id)` to tenant id.
    pub lookups: HashMap<(String, String), TenantId>,
}

impl MemorySource {
    /// Add a tenant with its domains.
    #[must_use]
    pub fn with(mut self, tenant: Tenant, domains: &[&str]) -> Self {
        for domain in domains {
            self.domains
                .insert(normalize_host(domain), tenant.id.clone());
        }
        self.tenants.insert(tenant.id.clone(), tenant);
        self
    }
}

#[async_trait]
impl TenantSource for MemorySource {
    fn id_kind(&self) -> IdKind {
        self.id_kind
    }

    fn is_central_host(&self, host: &str) -> bool {
        self.central
            .iter()
            .any(|central| normalize_host(central) == normalize_host(host))
    }

    async fn by_id(&self, id: &TenantId) -> Result<Option<Tenant>> {
        Ok(self.tenants.get(id).cloned())
    }

    async fn by_domain(&self, host: &str) -> Result<Option<Tenant>> {
        Ok(self
            .domains
            .get(&normalize_host(host))
            .and_then(|id| self.tenants.get(id))
            .cloned())
    }

    async fn by_lookup(&self, source: &str, external_id: &str) -> Result<Option<Tenant>> {
        Ok(self
            .lookups
            .get(&(source.to_owned(), external_id.to_owned()))
            .and_then(|id| self.tenants.get(id))
            .cloned())
    }
}

/// The outcome of a resolver.
#[derive(Debug, Clone, PartialEq)]
pub enum Resolution {
    /// The request belongs to this tenant.
    Found(Tenant),
    /// The request names a tenant that doesn't exist.
    NotFound,
    /// The resolver doesn't apply to this request.
    Skip,
}

impl Resolution {
    fn from_option(tenant: Option<Tenant>) -> Self {
        tenant.map_or(Resolution::NotFound, Resolution::Found)
    }
}

/// Identifies the tenant of a request.
#[async_trait]
pub trait Resolver: Send + Sync + 'static {
    /// A short name for logs.
    fn name(&self) -> &'static str;

    /// Identify the tenant.
    ///
    /// # Errors
    ///
    /// Database errors. A missing tenant is `Ok(Resolution::NotFound)`, not an error.
    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution>;

    /// A key under which [`Cached`] may remember this request's result, or `None` to never cache.
    /// Keys are `host:<host>`, `id:<id>` or `lookup:<source>:<external id>` so store changes can
    /// invalidate them.
    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        let _ = request;
        None
    }
}

/// The tenant whose domain is the request host. Skips central hosts.
#[derive(Debug, Clone, Copy, Default)]
pub struct DomainResolver;

#[async_trait]
impl Resolver for DomainResolver {
    fn name(&self) -> &'static str {
        "domain"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        let host = request.host();
        if host.is_empty() || source.is_central_host(&host) {
            return Ok(Resolution::Skip);
        }
        Ok(Resolution::from_option(source.by_domain(&host).await?))
    }

    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        Some(format!("host:{}", request.host()))
    }
}

/// `acme.example.com` under a base domain `example.com`: the tenant whose domain record is the
/// full host or the subdomain label (`acme`). Hosts outside the base domains and the bare base
/// domains are skipped; nested subdomains (`a.b.example.com`) are not found.
#[derive(Debug, Clone)]
pub struct SubdomainResolver {
    base_domains: Vec<String>,
}

impl SubdomainResolver {
    /// Resolve subdomains of these base domains.
    #[must_use]
    pub fn new<I: IntoIterator<Item = S>, S: AsRef<str>>(base_domains: I) -> Self {
        Self {
            base_domains: base_domains
                .into_iter()
                .map(|domain| normalize_host(domain.as_ref()))
                .collect(),
        }
    }

    fn label(&self, host: &str) -> Option<String> {
        self.base_domains.iter().find_map(|base| {
            host.strip_suffix(base.as_str())
                .and_then(|rest| rest.strip_suffix('.'))
                .map(str::to_owned)
        })
    }
}

#[async_trait]
impl Resolver for SubdomainResolver {
    fn name(&self) -> &'static str {
        "subdomain"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        let host = request.host();
        if source.is_central_host(&host) {
            return Ok(Resolution::Skip);
        }
        let Some(label) = self.label(&host) else {
            return Ok(Resolution::Skip);
        };
        if label.is_empty() || label.contains('.') || label == "www" {
            return Ok(Resolution::NotFound);
        }
        if let Some(tenant) = source.by_domain(&host).await? {
            return Ok(Resolution::Found(tenant));
        }
        Ok(Resolution::from_option(source.by_domain(&label).await?))
    }

    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        Some(format!("host:{}", request.host()))
    }
}

async fn by_raw_id(source: &dyn TenantSource, raw: &str) -> Result<Resolution> {
    match TenantId::parse(source.id_kind(), raw) {
        Ok(id) => Ok(Resolution::from_option(source.by_id(&id).await?)),
        Err(_) => Ok(Resolution::NotFound),
    }
}

/// The tenant id in a path segment: `/{tenant}/...` by default.
///
/// Routes still see the full path, so declare them with the segment (`/{tenant}/dashboard`) or
/// group them under it.
#[derive(Debug, Clone, Default)]
pub struct PathResolver {
    segment: usize,
}

impl PathResolver {
    /// Read the id from the first path segment.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Read the id from segment `index` (0-based).
    #[must_use]
    pub fn segment(mut self, index: usize) -> Self {
        self.segment = index;
        self
    }

    fn raw(&self, request: &dyn RequestView) -> Option<String> {
        request
            .path()
            .split('/')
            .filter(|segment| !segment.is_empty())
            .nth(self.segment)
            .map(str::to_owned)
    }
}

#[async_trait]
impl Resolver for PathResolver {
    fn name(&self) -> &'static str {
        "path"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        match self.raw(request) {
            Some(raw) => by_raw_id(source, &raw).await,
            None => Ok(Resolution::Skip),
        }
    }

    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        self.raw(request).map(|raw| format!("id:{raw}"))
    }
}

/// The tenant id in a header, `X-Tenant-Id` by default.
///
/// Anyone can send a header: pair this with authentication that checks the user belongs to the
/// tenant, or use it only for trusted service-to-service calls.
#[derive(Debug, Clone)]
pub struct HeaderResolver {
    header: String,
}

impl Default for HeaderResolver {
    fn default() -> Self {
        Self {
            header: "x-tenant-id".into(),
        }
    }
}

impl HeaderResolver {
    /// Read `X-Tenant-Id`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Read another header.
    #[must_use]
    pub fn header(name: &str) -> Self {
        Self {
            header: name.to_ascii_lowercase(),
        }
    }
}

#[async_trait]
impl Resolver for HeaderResolver {
    fn name(&self) -> &'static str {
        "header"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        match request
            .header(&self.header)
            .filter(|value| !value.trim().is_empty())
        {
            Some(raw) => by_raw_id(source, raw.trim()).await,
            None => Ok(Resolution::Skip),
        }
    }

    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        request
            .header(&self.header)
            .map(|raw| format!("id:{}", raw.trim()))
    }
}

/// The tenant id in a query parameter, `tenant` by default. The same caution as
/// [`HeaderResolver`] applies.
#[derive(Debug, Clone)]
pub struct QueryResolver {
    param: String,
}

impl Default for QueryResolver {
    fn default() -> Self {
        Self {
            param: "tenant".into(),
        }
    }
}

impl QueryResolver {
    /// Read `?tenant=`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Read another parameter.
    #[must_use]
    pub fn param(name: &str) -> Self {
        Self {
            param: name.to_owned(),
        }
    }
}

#[async_trait]
impl Resolver for QueryResolver {
    fn name(&self) -> &'static str {
        "query"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        match request.query(&self.param).filter(|value| !value.is_empty()) {
            Some(raw) => by_raw_id(source, &raw).await,
            None => Ok(Resolution::Skip),
        }
    }

    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        request.query(&self.param).map(|raw| format!("id:{raw}"))
    }
}

/// The tenant id inside a signed `state` parameter, for OAuth callbacks that land on a central
/// redirect URI. Create the state with [`SignedStateResolver::state`] before redirecting to the
/// provider; a forged, tampered or expired state is `NotFound`.
#[derive(Clone)]
pub struct SignedStateResolver {
    key: Arc<Vec<u8>>,
    param: String,
}

impl std::fmt::Debug for SignedStateResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignedStateResolver")
            .field("param", &self.param)
            .finish_non_exhaustive()
    }
}

impl SignedStateResolver {
    /// Verify with `key`, reading the `state` query parameter.
    #[must_use]
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        Self {
            key: Arc::new(key.into()),
            param: "state".into(),
        }
    }

    /// Read another parameter.
    #[must_use]
    pub fn param(mut self, name: &str) -> Self {
        self.param = name.to_owned();
        self
    }

    /// A signed state for `tenant`, valid for `ttl`, with extra claims (a nonce, a return URL).
    ///
    /// # Errors
    ///
    /// Fails when the key is too short.
    pub fn state(
        &self,
        tenant: &TenantId,
        ttl: Duration,
        extra: Map<String, Value>,
    ) -> Result<String> {
        let mut claims = extra;
        claims.insert(
            "tenant".into(),
            serde_json::to_value(tenant).unwrap_or(Value::Null),
        );
        Ok(crate::signing::sign(&self.key, claims, ttl)?)
    }

    /// Verify a state and return its claims.
    ///
    /// # Errors
    ///
    /// Fails for an invalid or expired state.
    pub fn claims(&self, state: &str) -> Result<Map<String, Value>> {
        Ok(crate::signing::verify(&self.key, state)?)
    }
}

#[async_trait]
impl Resolver for SignedStateResolver {
    fn name(&self) -> &'static str {
        "signed_state"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        let Some(state) = request.query(&self.param) else {
            return Ok(Resolution::Skip);
        };
        let Ok(claims) = crate::signing::verify(&self.key, &state) else {
            return Ok(Resolution::NotFound);
        };
        match claims
            .get("tenant")
            .cloned()
            .map(serde_json::from_value::<TenantId>)
        {
            Some(Ok(id)) => Ok(Resolution::from_option(source.by_id(&id).await?)),
            _ => Ok(Resolution::NotFound),
        }
    }
}

type Extractor = Arc<dyn Fn(&dyn RequestView) -> Option<String> + Send + Sync>;

/// An external id from the request (a webhook's account id) mapped to a tenant through the
/// lookup table. Register mappings with
/// [`TenantStore::set_lookup`](crate::store::TenantStore::set_lookup).
///
/// The extractor only sees headers, query and path, not the body: webhook bodies are usually
/// signed, so verify the signature in the handler and identify the tenant there with
/// `store.find_by_lookup` followed by [`tenancy::run`](crate::run).
#[derive(Clone)]
pub struct LookupResolver {
    source: String,
    extract: Extractor,
}

impl std::fmt::Debug for LookupResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LookupResolver")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl LookupResolver {
    /// Map ids of `source` taken from the request by `extract`.
    #[must_use]
    pub fn new(
        source: &str,
        extract: impl Fn(&dyn RequestView) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            source: source.to_owned(),
            extract: Arc::new(extract),
        }
    }

    /// Map ids of `source` taken from a header.
    #[must_use]
    pub fn header(source: &str, header: &str) -> Self {
        let header = header.to_ascii_lowercase();
        Self::new(source, move |request| request.header(&header))
    }
}

#[async_trait]
impl Resolver for LookupResolver {
    fn name(&self) -> &'static str {
        "lookup"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        match (self.extract)(request) {
            Some(external_id) => Ok(Resolution::from_option(
                source.by_lookup(&self.source, &external_id).await?,
            )),
            None => Ok(Resolution::Skip),
        }
    }

    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        (self.extract)(request)
            .map(|external_id| crate::store::lookup_key(&self.source, &external_id))
    }
}

/// Tries resolvers in order. The first `Found` wins; otherwise the result is `NotFound` if any
/// resolver said so, else `Skip`.
#[derive(Clone, Default)]
pub struct Chain {
    resolvers: Vec<Arc<dyn Resolver>>,
}

impl std::fmt::Debug for Chain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.resolvers.iter().map(|r| r.name()))
            .finish()
    }
}

impl Chain {
    /// An empty chain.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Append a resolver.
    #[must_use]
    pub fn then(mut self, resolver: impl Resolver) -> Self {
        self.resolvers.push(Arc::new(resolver));
        self
    }
}

#[async_trait]
impl Resolver for Chain {
    fn name(&self) -> &'static str {
        "chain"
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        let mut outcome = Resolution::Skip;
        for resolver in &self.resolvers {
            match resolver.resolve(request, source).await? {
                found @ Resolution::Found(_) => return Ok(found),
                Resolution::NotFound => outcome = Resolution::NotFound,
                Resolution::Skip => {}
            }
        }
        Ok(outcome)
    }
}

#[derive(Debug, Clone)]
struct Entry {
    tenant: Option<Tenant>,
    expires: Instant,
}

#[derive(Debug, Default)]
struct CacheInner {
    entries: Mutex<HashMap<String, Entry>>,
}

impl CacheInner {
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<String, Entry>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

static CACHES: Mutex<Vec<Weak<CacheInner>>> = Mutex::new(Vec::new());

fn each_cache(mut f: impl FnMut(&CacheInner)) {
    let mut caches = CACHES.lock().unwrap_or_else(PoisonError::into_inner);
    caches.retain(|cache| match cache.upgrade() {
        Some(cache) => {
            f(&cache);
            true
        }
        None => false,
    });
}

/// Forget every cached resolution of a tenant (by id, and every host or lookup that found it).
/// The store calls this on save, delete and data changes.
pub fn invalidate_tenant(id: &TenantId) {
    let id_key = format!("id:{id}");
    each_cache(|cache| {
        cache.entries().retain(|key, entry| {
            *key != id_key && entry.tenant.as_ref().is_none_or(|tenant| tenant.id != *id)
        });
    });
}

/// Forget the cached resolution of a host. The store calls this when domains change.
pub fn invalidate_host(host: &str) {
    invalidate_key(&format!("host:{}", normalize_host(host)));
}

/// Forget one cache key.
pub fn invalidate_key(key: &str) {
    each_cache(|cache| {
        cache.entries().remove(key);
    });
}

/// Forget everything every resolver cache holds.
pub fn flush_caches() {
    each_cache(|cache| cache.entries().clear());
}

/// Remembers another resolver's results in process memory for a while, including "not found"
/// (for a shorter time), so every request doesn't hit the central database.
///
/// Store changes made in this process invalidate entries immediately. Other processes see the
/// change when their entry expires, so keep the TTL short (the default is 60 seconds, 5 for
/// misses).
#[derive(Clone)]
pub struct Cached<R> {
    inner: R,
    ttl: Duration,
    miss_ttl: Duration,
    cache: Arc<CacheInner>,
}

impl<R: std::fmt::Debug> std::fmt::Debug for Cached<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cached")
            .field("inner", &self.inner)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

impl<R: Resolver> Cached<R> {
    /// Cache `inner` for `ttl` (misses for at most 5 seconds).
    #[must_use]
    pub fn new(inner: R, ttl: Duration) -> Self {
        let cache = Arc::new(CacheInner::default());
        CACHES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::downgrade(&cache));
        Self {
            inner,
            ttl,
            miss_ttl: ttl.min(Duration::from_secs(5)),
            cache,
        }
    }

    /// How many entries are cached.
    #[must_use]
    pub fn len(&self) -> usize {
        self.cache.entries().len()
    }

    /// Whether nothing is cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl<R: Resolver> Resolver for Cached<R> {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    async fn resolve(
        &self,
        request: &dyn RequestView,
        source: &dyn TenantSource,
    ) -> Result<Resolution> {
        let Some(key) = self.inner.cache_key(request) else {
            return self.inner.resolve(request, source).await;
        };
        if let Some(entry) = self.cache.entries().get(&key)
            && entry.expires > Instant::now()
        {
            return Ok(Resolution::from_option(entry.tenant.clone()));
        }
        let resolution = self.inner.resolve(request, source).await?;
        let tenant = match &resolution {
            Resolution::Found(tenant) => Some(tenant.clone()),
            Resolution::NotFound => None,
            Resolution::Skip => return Ok(resolution),
        };
        let ttl = if tenant.is_some() {
            self.ttl
        } else {
            self.miss_ttl
        };
        self.cache.entries().insert(
            key,
            Entry {
                tenant,
                expires: Instant::now() + ttl,
            },
        );
        Ok(resolution)
    }

    fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
        self.inner.cache_key(request)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn source() -> MemorySource {
        let mut source = MemorySource {
            central: vec!["example.com".into()],
            ..MemorySource::default()
        }
        .with(Tenant::new(1), &["acme.test", "acme"])
        .with(Tenant::new(2), &["globex.example.com"]);
        source
            .lookups
            .insert(("stripe".into(), "acct_9".into()), TenantId::Int(2));
        source
    }

    async fn resolve(resolver: &dyn Resolver, request: RequestInfo) -> Resolution {
        resolver.resolve(&request, &source()).await.unwrap()
    }

    fn found(id: i64) -> Resolution {
        Resolution::Found(source().tenants[&TenantId::Int(id)].clone())
    }

    #[tokio::test]
    async fn domain() {
        assert_eq!(
            resolve(&DomainResolver, RequestInfo::new("ACME.test:443", "/")).await,
            found(1)
        );
        assert_eq!(
            resolve(&DomainResolver, RequestInfo::new("nope.test", "/")).await,
            Resolution::NotFound
        );
        assert_eq!(
            resolve(&DomainResolver, RequestInfo::new("example.com", "/")).await,
            Resolution::Skip
        );
    }

    #[tokio::test]
    async fn subdomain() {
        let resolver = SubdomainResolver::new(["example.com"]);
        assert_eq!(
            resolve(&resolver, RequestInfo::new("acme.example.com", "/")).await,
            found(1)
        );
        assert_eq!(
            resolve(&resolver, RequestInfo::new("globex.example.com", "/")).await,
            found(2)
        );
        assert_eq!(
            resolve(&resolver, RequestInfo::new("a.b.example.com", "/")).await,
            Resolution::NotFound
        );
        assert_eq!(
            resolve(&resolver, RequestInfo::new("example.com", "/")).await,
            Resolution::Skip
        );
        assert_eq!(
            resolve(&resolver, RequestInfo::new("other.org", "/")).await,
            Resolution::Skip
        );
    }

    #[tokio::test]
    async fn path_header_and_query() {
        assert_eq!(
            resolve(&PathResolver::new(), RequestInfo::new("x", "/2/dashboard")).await,
            found(2)
        );
        assert_eq!(
            resolve(&PathResolver::new(), RequestInfo::new("x", "/abc")).await,
            Resolution::NotFound
        );
        assert_eq!(
            resolve(&PathResolver::new(), RequestInfo::new("x", "/")).await,
            Resolution::Skip
        );
        assert_eq!(
            resolve(
                &PathResolver::new().segment(1),
                RequestInfo::new("x", "/t/1")
            )
            .await,
            found(1)
        );
        assert_eq!(
            resolve(
                &HeaderResolver::new(),
                RequestInfo::new("x", "/").header("X-Tenant-Id", "1")
            )
            .await,
            found(1)
        );
        assert_eq!(
            resolve(&HeaderResolver::new(), RequestInfo::new("x", "/")).await,
            Resolution::Skip
        );
        assert_eq!(
            resolve(
                &QueryResolver::new(),
                RequestInfo::new("x", "/").query("tenant", "9")
            )
            .await,
            Resolution::NotFound
        );
    }

    #[tokio::test]
    async fn signed_state() {
        let resolver = SignedStateResolver::new(b"0123456789abcdef0123456789abcdef".to_vec());
        let state = resolver
            .state(&TenantId::Int(2), Duration::from_secs(60), Map::new())
            .unwrap();
        assert_eq!(
            resolve(&resolver, RequestInfo::new("x", "/").query("state", &state)).await,
            found(2)
        );
        let forged = format!("{state}x");
        assert_eq!(
            resolve(
                &resolver,
                RequestInfo::new("x", "/").query("state", &forged)
            )
            .await,
            Resolution::NotFound
        );
        assert_eq!(
            resolve(&resolver, RequestInfo::new("x", "/")).await,
            Resolution::Skip
        );
    }

    #[tokio::test]
    async fn lookup() {
        let resolver = LookupResolver::header("stripe", "Stripe-Account");
        assert_eq!(
            resolve(
                &resolver,
                RequestInfo::new("x", "/").header("stripe-account", "acct_9")
            )
            .await,
            found(2)
        );
        assert_eq!(
            resolve(
                &resolver,
                RequestInfo::new("x", "/").header("stripe-account", "acct_0")
            )
            .await,
            Resolution::NotFound
        );
    }

    #[tokio::test]
    async fn chain_falls_back() {
        let chain = Chain::new()
            .then(HeaderResolver::new())
            .then(DomainResolver);
        assert_eq!(
            resolve(&chain, RequestInfo::new("acme.test", "/")).await,
            found(1)
        );
        assert_eq!(
            resolve(
                &chain,
                RequestInfo::new("acme.test", "/").header("x-tenant-id", "2")
            )
            .await,
            found(2)
        );
        assert_eq!(
            resolve(
                &chain,
                RequestInfo::new("nope.test", "/").header("x-tenant-id", "9")
            )
            .await,
            Resolution::NotFound
        );
        assert_eq!(
            resolve(&chain, RequestInfo::new("example.com", "/")).await,
            Resolution::Skip
        );
    }

    struct Counting(Arc<AtomicUsize>);

    #[async_trait]
    impl Resolver for Counting {
        fn name(&self) -> &'static str {
            "counting"
        }
        async fn resolve(
            &self,
            request: &dyn RequestView,
            source: &dyn TenantSource,
        ) -> Result<Resolution> {
            self.0.fetch_add(1, Ordering::SeqCst);
            DomainResolver.resolve(request, source).await
        }
        fn cache_key(&self, request: &dyn RequestView) -> Option<String> {
            DomainResolver.cache_key(request)
        }
    }

    #[tokio::test]
    async fn cache_hits_and_invalidation() {
        let calls = Arc::new(AtomicUsize::new(0));
        let cached = Cached::new(Counting(calls.clone()), Duration::from_secs(60));
        for _ in 0..3 {
            assert_eq!(
                resolve(&cached, RequestInfo::new("acme.test", "/")).await,
                found(1)
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        invalidate_tenant(&TenantId::Int(1));
        assert!(cached.is_empty());
        resolve(&cached, RequestInfo::new("acme.test", "/")).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        invalidate_host("ACME.test");
        resolve(&cached, RequestInfo::new("acme.test", "/")).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
