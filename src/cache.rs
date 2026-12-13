//! Tenant-scoped caching.
//!
//! The package registers a cache driver named `tenancy` and a store named `tenant` that uses it.
//! The store wraps another store (`TenancyConfig::cache.inner_store`, default: the application's
//! default store) and namespaces every key by the **current** context:
//!
//! ```text
//! tenancy:<tenant id>:v<version>:<key>     inside a tenant scope
//! tenancy:central:v<version>:<key>         in central context
//! ```
//!
//! `flush()` on the `tenant` store never flushes the inner store (which would wipe every tenant,
//! and on Redis the whole database). It bumps the current namespace's version instead, so the old
//! keys become unreachable and expire on their own. [`bump_version`] does the same for any tenant
//! from anywhere, for example after a purge.
//!
//! Locks work (built on the inner store's `add`, with an owner check on release); the release is
//! not atomic, so a lock that expires between the check and the delete can be released from under
//! a new owner. `compare_and_swap` isn't supported, so use the [`central`] store or
//! [`crate::rate_limit`] keys for rate limiting.
//!
//! For data that belongs to no tenant (feature flags of the whole platform, the resolver's own
//! data), use [`central`], which is never namespaced by tenant.

use std::time::Duration;

use laravel::cache::{Repository, Store};
use laravel::config::cache::{Cache, StoreConfig};

use crate::error::{Result, TenancyError};
use crate::id::TenantId;

/// The driver name.
pub const DRIVER: &str = "tenancy";
/// The store the provider defines with the driver.
pub const STORE: &str = "tenant";
const VERSION_TTL: Duration = Duration::from_secs(10 * 365 * 24 * 3600);

/// The tenant-scoped store.
#[derive(Debug, Clone)]
pub struct TenantStore {
    inner: Repository,
    prefix: String,
}

impl TenantStore {
    /// Wrap `inner`, namespacing under `prefix` (`tenancy`).
    #[must_use]
    pub fn new(inner: Repository, prefix: impl Into<String>) -> Self {
        Self {
            inner,
            prefix: prefix.into(),
        }
    }

    fn scope_name(id: Option<&TenantId>) -> String {
        id.map_or_else(|| "central".to_owned(), ToString::to_string)
    }

    fn version_key(&self, scope: &str) -> String {
        format!("{}:{scope}:version", self.prefix)
    }

    async fn namespace(&self) -> Result<String> {
        let scope = Self::scope_name(crate::current_id().as_ref());
        let version = self
            .inner
            .get::<i64>(&self.version_key(&scope))
            .await?
            .unwrap_or(0);
        Ok(format!("{}:{scope}:v{version}:", self.prefix))
    }

    async fn key(&self, key: &str) -> Result<String> {
        Ok(format!("{}{key}", self.namespace().await?))
    }

    fn lock_key(namespace: &str, name: &str) -> String {
        format!("{namespace}lock:{name}")
    }

    /// Invalidate every key of `tenant` (or central with `None`) by bumping its version.
    ///
    /// # Errors
    ///
    /// Fails when the inner store can't be written.
    pub async fn bump(&self, tenant: Option<&TenantId>) -> Result<i64> {
        let scope = Self::scope_name(tenant);
        self.inner
            .increment_or_add(&self.version_key(&scope), 1, VERSION_TTL)
            .await
    }
}

fn parse(value: &str) -> Result<serde_json::Value> {
    serde_json::from_str(value).map_err(laravel::Error::from)
}

impl Store for TenantStore {
    async fn get(&self, key: &str) -> Result<Option<String>> {
        let value = self
            .inner
            .get::<serde_json::Value>(&self.key(key).await?)
            .await?;
        Ok(value.map(|value| value.to_string()))
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> Result<()> {
        self.inner
            .put(&self.key(key).await?, parse(&value)?, ttl)
            .await
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> Result<bool> {
        self.inner
            .add(&self.key(key).await?, parse(&value)?, ttl)
            .await
    }

    async fn increment(&self, key: &str, by: i64) -> Result<Option<i64>> {
        self.inner.increment(&self.key(key).await?, by).await
    }

    async fn increment_or_add(&self, key: &str, by: i64, ttl: Duration) -> Result<i64> {
        self.inner
            .increment_or_add(&self.key(key).await?, by, ttl)
            .await
    }

    async fn forget(&self, key: &str) -> Result<bool> {
        self.inner.forget(&self.key(key).await?).await
    }

    async fn touch(&self, key: &str, ttl: Duration) -> Result<bool> {
        self.inner.touch(&self.key(key).await?, ttl).await
    }

    /// Bumps the current namespace's version. Never flushes the inner store.
    async fn flush(&self) -> Result<()> {
        self.bump(crate::current_id().as_ref()).await.map(|_| ())
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> Result<bool> {
        let key = Self::lock_key(&self.namespace().await?, name);
        self.inner.add(&key, owner, ttl).await
    }

    async fn release_lock(&self, name: &str, owner: &str) -> Result<bool> {
        let key = Self::lock_key(&self.namespace().await?, name);
        if self.inner.get::<String>(&key).await?.as_deref() == Some(owner) {
            return self.inner.forget(&key).await;
        }
        Ok(false)
    }

    async fn force_release_lock(&self, name: &str) -> Result<()> {
        let key = Self::lock_key(&self.namespace().await?, name);
        self.inner.forget(&key).await.map(|_| ())
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> Result<bool> {
        let key = Self::lock_key(&self.namespace().await?, name);
        if self.inner.get::<String>(&key).await?.as_deref() == Some(owner) {
            self.inner.put(&key, owner, ttl).await?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn lock_owner(&self, name: &str) -> Result<Option<String>> {
        let key = Self::lock_key(&self.namespace().await?, name);
        self.inner.get::<String>(&key).await
    }
}

/// The name of the store the `tenant` store wraps.
#[must_use]
pub fn inner_store_name(config: &crate::TenancyConfig, cache: &Cache) -> String {
    config
        .cache
        .inner_store
        .clone()
        .unwrap_or_else(|| cache.default.clone())
}

/// Define the `tenant` store in the cache configuration, unless the application already did.
pub(crate) fn define_store(cache: &mut Cache) {
    if !cache.stores.contains_key(STORE) {
        cache.add_store(STORE, StoreConfig::custom(DRIVER));
    }
}

/// Register the `tenancy` driver.
pub(crate) fn register_driver(app: &mut laravel::container::Registrar) {
    app.cache().extend(DRIVER, async |container: laravel::container::Container, _definition| {
        let config = container.config();
        let tenancy = config.get::<crate::TenancyConfig>().cloned().unwrap_or_default();
        let inner = inner_store_name(&tenancy, config.section::<Cache>());
        if inner == STORE {
            return Err(TenancyError::Config(
                "the `tenant` cache store can't wrap itself: set TENANCY_CACHE_INNER_STORE to a real store".into(),
            )
            .into());
        }
        Ok(TenantStore::new(laravel::cache::store(&inner)?, tenancy.cache.prefix))
    });
}

/// The tenant-scoped repository (the `tenant` store).
///
/// # Errors
///
/// Fails when the store can't be built.
pub fn tenant() -> Result<Repository> {
    laravel::cache::store(STORE)
}

/// The central store's name and, when it can't hold a lock between processes (`memory` keeps it
/// inside one process, `discard` keeps nothing), its driver.
pub(crate) fn central_store_unshared() -> Option<(String, &'static str)> {
    let config = laravel::config();
    let tenancy = config
        .get::<crate::TenancyConfig>()
        .cloned()
        .unwrap_or_default();
    let cache = config.section::<Cache>();
    let name = tenancy
        .cache
        .central_store
        .clone()
        .unwrap_or_else(|| inner_store_name(&tenancy, cache));
    match cache.stores.get(&name) {
        Some(StoreConfig::Memory) => Some((name, "memory")),
        Some(StoreConfig::Discard) => Some((name, "discard")),
        _ => None,
    }
}

/// The central repository: `TenancyConfig::cache.central_store`, or the inner store. Keys are
/// never namespaced by tenant, so every tenant and the central app see the same values.
///
/// # Errors
///
/// Fails when the store can't be built.
pub fn central() -> Result<Repository> {
    let config = laravel::config();
    let tenancy = config
        .get::<crate::TenancyConfig>()
        .cloned()
        .unwrap_or_default();
    let name = tenancy
        .cache
        .central_store
        .clone()
        .unwrap_or_else(|| inner_store_name(&tenancy, config.section::<Cache>()));
    laravel::cache::store(&name)
}

/// Invalidate every cached key of `tenant` (or central with `None`), from any context.
///
/// # Errors
///
/// Fails when the store can't be built or written.
pub async fn bump_version(tenant: Option<&TenantId>) -> Result<i64> {
    let config = laravel::config();
    let tenancy = config
        .get::<crate::TenancyConfig>()
        .cloned()
        .unwrap_or_default();
    let inner = laravel::cache::store(&inner_store_name(&tenancy, config.section::<Cache>()))?;
    TenantStore::new(inner, tenancy.cache.prefix)
        .bump(tenant)
        .await
}
