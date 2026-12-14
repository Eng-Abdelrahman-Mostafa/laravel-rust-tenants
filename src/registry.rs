//! A registry of runtime database connections with LRU eviction and a cap on open pools.
//!
//! Each tenant connection is registered in the framework's `DatabaseManager` under its own name.
//! Registering thousands would keep thousands of pools open, so the registry keeps at most
//! `max_open` and unregisters the least recently used *idle* one to make room. A connection is
//! idle when no [`Lease`] for it is alive; leases live in tenant scopes, so a tenant that is in the
//! middle of a request is never evicted from under it.
//!
//! A connection can belong to a **family**: the variants of one tenant connection that read
//! replicas create (`tenancy_db_7_r1a2b3c4d`, one per set of healthy replicas, under the family
//! `tenancy_db_7`). [`retire`](ConnectionRegistry::retire) closes a superseded variant as soon as
//! its last lease ends, and [`forget_family`](ConnectionRegistry::forget_family) closes every
//! variant of a tenant connection.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use laravel::config::database::ConnectionConfig;

use crate::config::OnRegistryFull;
use crate::error::TenancyError;

/// Where the registry opens and closes pools. The real backend is the framework's
/// `DatabaseManager`; tests use a recording fake.
pub trait PoolBackend: Send + Sync + 'static {
    /// Register (or replace) a connection under `name`.
    fn register(&self, name: &str, config: ConnectionConfig);
    /// Unregister `name`, closing its pool once in-flight queries finish.
    fn unregister(&self, name: &str);
}

/// The backend that talks to the application's `DatabaseManager`.
#[derive(Debug, Default, Clone, Copy)]
pub struct DatabaseManagerBackend;

impl PoolBackend for DatabaseManagerBackend {
    fn register(&self, name: &str, config: ConnectionConfig) {
        laravel::db::manager().add_connection(name, config);
    }

    fn unregister(&self, name: &str) {
        laravel::db::manager().remove_connection(name);
    }
}

#[derive(Debug)]
struct Entry {
    last_used: u64,
    leases: usize,
    family: Option<String>,
    retired: bool,
}

#[derive(Debug, Default)]
struct State {
    tick: u64,
    entries: HashMap<String, Entry>,
    evictions: u64,
}

/// The connection registry. Cheap to clone.
#[derive(Clone)]
pub struct ConnectionRegistry {
    inner: Arc<Inner>,
}

struct Inner {
    state: Mutex<State>,
    backend: Arc<dyn PoolBackend>,
    max_open: usize,
    on_full: OnRegistryFull,
}

impl fmt::Debug for ConnectionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state();
        f.debug_struct("ConnectionRegistry")
            .field("open", &state.entries.len())
            .field("max_open", &self.inner.max_open)
            .finish()
    }
}

impl ConnectionRegistry {
    /// A registry that keeps at most `max_open` pools (at least 1).
    #[must_use]
    pub fn new(backend: Arc<dyn PoolBackend>, max_open: usize, on_full: OnRegistryFull) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                backend,
                max_open: max_open.max(1),
                on_full,
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Lease the connection `name`, registering it with `make()` if it isn't open. Opening may
    /// evict the least recently used idle connection.
    ///
    /// # Errors
    ///
    /// With [`OnRegistryFull::Error`], fails when the registry is full and every open connection
    /// is leased.
    pub fn acquire(
        &self,
        name: &str,
        make: impl FnOnce() -> ConnectionConfig,
    ) -> Result<Lease, TenancyError> {
        self.acquire_with(name, None, make)
    }

    /// [`acquire`](Self::acquire) a variant of the connection `family`, such as one routed to a
    /// set of read replicas. [`forget_family`](Self::forget_family) closes it with the family.
    ///
    /// # Errors
    ///
    /// As [`acquire`](Self::acquire).
    pub fn acquire_variant(
        &self,
        family: &str,
        name: &str,
        make: impl FnOnce() -> ConnectionConfig,
    ) -> Result<Lease, TenancyError> {
        let family = (family != name).then(|| family.to_owned());
        self.acquire_with(name, family, make)
    }

    fn acquire_with(
        &self,
        name: &str,
        family: Option<String>,
        make: impl FnOnce() -> ConnectionConfig,
    ) -> Result<Lease, TenancyError> {
        let mut evict = Vec::new();
        {
            let mut state = self.state();
            state.tick += 1;
            let tick = state.tick;
            if let Some(entry) = state.entries.get_mut(name) {
                entry.leases += 1;
                entry.last_used = tick;
                // A variant that comes back into use (the replicas recovered) stays open.
                entry.retired = false;
                return Ok(self.lease(name));
            }
            while state.entries.len() >= self.inner.max_open {
                let victim = state
                    .entries
                    .iter()
                    .filter(|(_, entry)| entry.leases == 0)
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(name, _)| name.clone());
                match victim {
                    Some(victim) => {
                        state.entries.remove(&victim);
                        state.evictions += 1;
                        evict.push(victim);
                    }
                    None => match self.inner.on_full {
                        OnRegistryFull::Error => {
                            return Err(TenancyError::RegistryFull(state.entries.len()));
                        }
                        OnRegistryFull::Overflow => {
                            tracing::warn!(
                                open = state.entries.len(),
                                max = self.inner.max_open,
                                "tenant connection registry is over capacity: every pool is in use"
                            );
                            break;
                        }
                    },
                }
            }
            state.entries.insert(
                name.to_owned(),
                Entry {
                    last_used: tick,
                    leases: 1,
                    family,
                    retired: false,
                },
            );
        }
        for victim in &evict {
            self.inner.backend.unregister(victim);
        }
        self.inner.backend.register(name, make());
        Ok(self.lease(name))
    }

    fn lease(&self, name: &str) -> Lease {
        Lease {
            registry: self.clone(),
            name: name.to_owned(),
        }
    }

    fn release(&self, name: &str) {
        let close = {
            let mut state = self.state();
            state.tick += 1;
            let tick = state.tick;
            let close = match state.entries.get_mut(name) {
                Some(entry) => {
                    entry.leases = entry.leases.saturating_sub(1);
                    entry.last_used = tick;
                    entry.leases == 0 && entry.retired
                }
                None => false,
            };
            if close {
                state.entries.remove(name);
            }
            close
        };
        if close {
            self.inner.backend.unregister(name);
        }
    }

    /// Close `name` now if it is idle, otherwise as soon as its last lease ends. Returns whether
    /// it was closed now.
    pub fn retire(&self, name: &str) -> bool {
        let removed = {
            let mut state = self.state();
            match state.entries.get_mut(name) {
                Some(entry) if entry.leases == 0 => state.entries.remove(name).is_some(),
                Some(entry) => {
                    entry.retired = true;
                    false
                }
                None => false,
            }
        };
        if removed {
            self.inner.backend.unregister(name);
        }
        removed
    }

    /// [`retire`](Self::retire) `family` and every variant of it. Returns how many were closed
    /// now; the leased ones close when their last lease ends.
    pub fn forget_family(&self, family: &str) -> usize {
        let names: Vec<String> = {
            let state = self.state();
            state
                .entries
                .iter()
                .filter(|(name, entry)| {
                    name.as_str() == family || entry.family.as_deref() == Some(family)
                })
                .map(|(name, _)| name.clone())
                .collect()
        };
        names.iter().filter(|name| self.retire(name)).count()
    }

    /// The open variants of `family` (not the family's own name), sorted.
    #[must_use]
    pub fn variants(&self, family: &str) -> Vec<String> {
        let mut names: Vec<String> = self
            .state()
            .entries
            .iter()
            .filter(|(_, entry)| entry.family.as_deref() == Some(family))
            .map(|(name, _)| name.clone())
            .collect();
        names.sort();
        names
    }

    /// Unregister `name` now, if it is idle. Use after a tenant's database settings change or the
    /// tenant is deleted. Returns whether it was closed.
    pub fn forget(&self, name: &str) -> bool {
        let removed = {
            let mut state = self.state();
            match state.entries.get(name) {
                Some(entry) if entry.leases == 0 => state.entries.remove(name).is_some(),
                _ => false,
            }
        };
        if removed {
            self.inner.backend.unregister(name);
        }
        removed
    }

    /// Unregister every idle connection.
    pub fn flush_idle(&self) -> usize {
        let idle: Vec<String> = {
            let mut state = self.state();
            let idle: Vec<String> = state
                .entries
                .iter()
                .filter(|(_, entry)| entry.leases == 0)
                .map(|(name, _)| name.clone())
                .collect();
            for name in &idle {
                state.entries.remove(name);
            }
            idle
        };
        for name in &idle {
            self.inner.backend.unregister(name);
        }
        idle.len()
    }

    /// How many connections are registered.
    #[must_use]
    pub fn open(&self) -> usize {
        self.state().entries.len()
    }

    /// Whether `name` is registered.
    #[must_use]
    pub fn is_open(&self, name: &str) -> bool {
        self.state().entries.contains_key(name)
    }

    /// How many leases of `name` are alive.
    #[must_use]
    pub fn leases(&self, name: &str) -> usize {
        self.state()
            .entries
            .get(name)
            .map_or(0, |entry| entry.leases)
    }

    /// How many connections were evicted so far.
    #[must_use]
    pub fn evictions(&self) -> u64 {
        self.state().evictions
    }
}

/// Keeps a registered connection from being evicted while alive.
#[derive(Debug)]
pub struct Lease {
    registry: ConnectionRegistry,
    name: String,
}

impl Lease {
    /// The connection name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.registry.release(&self.name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    impl PoolBackend for Recorder {
        fn register(&self, name: &str, _config: ConnectionConfig) {
            self.0.lock().unwrap().push(format!("+{name}"));
        }
        fn unregister(&self, name: &str) {
            self.0.lock().unwrap().push(format!("-{name}"));
        }
    }

    fn config() -> ConnectionConfig {
        ConnectionConfig::new("postgres://localhost/x")
    }

    fn registry(max: usize, on_full: OnRegistryFull) -> (ConnectionRegistry, Arc<Recorder>) {
        let recorder = Arc::new(Recorder::default());
        (
            ConnectionRegistry::new(recorder.clone(), max, on_full),
            recorder,
        )
    }

    #[test]
    fn reuses_open_connections() {
        let (registry, recorder) = registry(2, OnRegistryFull::Overflow);
        let a1 = registry.acquire("a", config).unwrap();
        let a2 = registry.acquire("a", config).unwrap();
        assert_eq!(registry.leases("a"), 2);
        drop((a1, a2));
        assert_eq!(registry.leases("a"), 0);
        assert_eq!(*recorder.0.lock().unwrap(), vec!["+a"]);
    }

    #[test]
    fn evicts_the_least_recently_used_idle_connection() {
        let (registry, recorder) = registry(2, OnRegistryFull::Overflow);
        drop(registry.acquire("a", config).unwrap());
        drop(registry.acquire("b", config).unwrap());
        // Touch `a` so `b` becomes the least recently used.
        drop(registry.acquire("a", config).unwrap());
        drop(registry.acquire("c", config).unwrap());
        assert!(registry.is_open("a"));
        assert!(!registry.is_open("b"));
        assert!(registry.is_open("c"));
        assert_eq!(registry.evictions(), 1);
        assert_eq!(*recorder.0.lock().unwrap(), vec!["+a", "+b", "-b", "+c"]);
    }

    #[test]
    fn never_evicts_leased_connections() {
        let (registry, _) = registry(2, OnRegistryFull::Overflow);
        let a = registry.acquire("a", config).unwrap();
        let b = registry.acquire("b", config).unwrap();
        let c = registry.acquire("c", config).unwrap();
        assert_eq!(
            registry.open(),
            3,
            "overflows instead of evicting leased pools"
        );
        drop((a, b, c));
        drop(registry.acquire("d", config).unwrap());
        assert!(registry.open() <= 3);
        assert!(registry.is_open("d"));
    }

    #[test]
    fn errors_when_full_and_configured_to() {
        let (registry, _) = registry(1, OnRegistryFull::Error);
        let _a = registry.acquire("a", config).unwrap();
        assert!(matches!(
            registry.acquire("b", config),
            Err(TenancyError::RegistryFull(1))
        ));
    }

    #[test]
    fn forget_and_flush_only_touch_idle_connections() {
        let (registry, _) = registry(5, OnRegistryFull::Overflow);
        let a = registry.acquire("a", config).unwrap();
        drop(registry.acquire("b", config).unwrap());
        assert!(!registry.forget("a"));
        assert_eq!(registry.flush_idle(), 1);
        assert!(registry.is_open("a"));
        drop(a);
        assert!(registry.forget("a"));
        assert_eq!(registry.open(), 0);
    }

    #[test]
    fn retired_variants_close_on_their_last_release() {
        let (registry, recorder) = registry(5, OnRegistryFull::Overflow);
        let old = registry.acquire_variant("t_1", "t_1_ra", config).unwrap();
        drop(registry.acquire_variant("t_1", "t_1_rb", config).unwrap());
        assert!(!registry.retire("t_1_ra"), "leased: closes later");
        assert!(registry.is_open("t_1_ra"));
        drop(old);
        assert!(!registry.is_open("t_1_ra"), "closed on its last release");
        assert_eq!(registry.variants("t_1"), ["t_1_rb"]);

        // Coming back into use cancels a retirement.
        let again = registry.acquire_variant("t_1", "t_1_rb", config).unwrap();
        registry.retire("t_1_rb");
        drop(registry.acquire_variant("t_1", "t_1_rb", config).unwrap());
        drop(again);
        assert!(registry.is_open("t_1_rb"));
        assert_eq!(
            *recorder.0.lock().unwrap(),
            vec!["+t_1_ra", "+t_1_rb", "-t_1_ra"]
        );
    }

    #[test]
    fn forget_family_closes_every_variant_and_no_lookalikes() {
        let (registry, _) = registry(10, OnRegistryFull::Overflow);
        drop(registry.acquire("t_1", config).unwrap());
        drop(registry.acquire_variant("t_1", "t_1_ra", config).unwrap());
        let leased = registry.acquire_variant("t_1", "t_1_rb", config).unwrap();
        drop(registry.acquire("t_12", config).unwrap());
        drop(registry.acquire_variant("t_12", "t_12_ra", config).unwrap());
        assert_eq!(registry.forget_family("t_1"), 2);
        assert!(registry.is_open("t_1_rb"), "leased until released");
        drop(leased);
        assert!(!registry.is_open("t_1_rb"));
        assert!(registry.is_open("t_12") && registry.is_open("t_12_ra"));
    }
}
