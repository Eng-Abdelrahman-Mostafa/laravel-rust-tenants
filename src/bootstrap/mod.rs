//! Bootstrappers: the steps that make the application "become" a tenant.
//!
//! [`Tenancy::run`](crate::Tenancy::run) calls every bootstrapper's
//! [`bootstrap`](Bootstrapper::bootstrap) in registration order. Each one records what it set up in
//! the [`Scope`]: a database connection to make the default, a value later code reads (a disk, the
//! config overrides), or state its `revert` needs. Only when **all** of them succeed does the tenant
//! become current. If one fails, the ones that already ran are reverted in reverse order and the
//! tenant never becomes current. When the scoped future ends (normally, with an error, or by
//! panicking) every bootstrapper is reverted, again in reverse order.
//!
//! Built-in bootstrappers keep their state in the scope rather than in globals, so a scope that is
//! dropped mid-flight (a cancelled request) can't leak tenant state into the next request; reverts
//! of cancelled scopes are still run on a background task.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Result;
use crate::model::Tenant;

pub mod database;
pub mod logging;
pub mod overrides;

pub use database::{DatabasePerTenant, Hybrid, RlsMode, RowLevelSecurity, SchemaPerTenant};
pub use logging::LogContext;
pub use overrides::{ConfigOverrides, Overrides};

/// One step of switching into a tenant.
#[async_trait]
pub trait Bootstrapper: Send + Sync + 'static {
    /// A short name used in errors and logs.
    fn name(&self) -> &'static str;

    /// Set the tenant up, recording what was done in `scope`.
    ///
    /// # Errors
    ///
    /// An error aborts tenancy initialization; bootstrappers that already ran are reverted.
    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()>;

    /// Undo `bootstrap`. Runs in reverse registration order, also after a failed initialization
    /// for the bootstrappers that had succeeded. The default does nothing, which is right for
    /// bootstrappers that keep all their state in the scope.
    ///
    /// # Errors
    ///
    /// Errors are logged and reported; the remaining bootstrappers are still reverted.
    async fn revert(&self, tenant: &Tenant, scope: &Scope) -> Result<()> {
        let _ = (tenant, scope);
        Ok(())
    }
}

/// What the bootstrappers of one tenant scope set up.
///
/// Values inserted here are readable from anywhere inside the scope with
/// [`tenancy::scoped::<T>()`](crate::scoped), and are dropped (closing leases, releasing pools)
/// when the scope and every task spawned with [`tenancy::spawn`](crate::spawn) inside it end.
pub struct Scope {
    tenancy: crate::Tenancy,
    connection: Option<String>,
    values: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for Scope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scope")
            .field("connection", &self.connection)
            .field("values", &self.values.len())
            .finish()
    }
}

impl Scope {
    pub(crate) fn new(tenancy: crate::Tenancy) -> Self {
        Self {
            tenancy,
            connection: None,
            values: HashMap::new(),
        }
    }

    /// The tenancy service running this scope, for its configuration and registry.
    #[must_use]
    pub fn tenancy(&self) -> &crate::Tenancy {
        &self.tenancy
    }

    /// Make `name` the default database connection inside the scope.
    pub fn set_connection(&mut self, name: impl Into<String>) {
        self.connection = Some(name.into());
    }

    /// The connection the scope makes the default, if a database bootstrapper set one.
    #[must_use]
    pub fn connection(&self) -> Option<&str> {
        self.connection.as_deref()
    }

    /// Store a value for the scope, replacing any value of the same type.
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        self.values.insert(TypeId::of::<T>(), Arc::new(value));
    }

    /// A value stored with [`insert`](Self::insert).
    #[must_use]
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.values
            .get(&TypeId::of::<T>())
            .and_then(|value| value.downcast_ref())
    }

    /// A shared handle to a stored value.
    #[must_use]
    pub fn get_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.values
            .get(&TypeId::of::<T>())
            .and_then(|value| Arc::clone(value).downcast::<T>().ok())
    }
}
