//! The `Tenancy` service: configuration, bootstrappers, the connection registry, and the
//! `run`/`central` scope API.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, OnceLock};

use futures::FutureExt as _;
use futures::future::Either;
use tracing::Instrument as _;

use crate::bootstrap::{Bootstrapper, Scope};
use crate::config::TenancyConfig;
use crate::context::{self, Frame};
use crate::error::{Result, TenancyError};
use crate::events;
use crate::model::Tenant;
use crate::registry::{ConnectionRegistry, DatabaseManagerBackend, PoolBackend};

/// The tenancy service. Cheap to clone; register one per application (the service provider does).
#[derive(Clone)]
pub struct Tenancy {
    inner: Arc<Inner>,
}

struct Inner {
    config: TenancyConfig,
    schema: crate::migrate::TenantSchema,
    bootstrappers: Vec<Arc<dyn Bootstrapper>>,
    registry: ConnectionRegistry,
    replicas: Arc<crate::replicas::ReplicaMonitor>,
    central_connection: OnceLock<String>,
    default_resolver: OnceLock<Arc<dyn crate::resolver::Resolver>>,
}

impl std::fmt::Debug for Tenancy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tenancy")
            .field("bootstrappers", &self.bootstrapper_names())
            .field("registry", &self.inner.registry)
            .finish_non_exhaustive()
    }
}

static GLOBAL: OnceLock<Tenancy> = OnceLock::new();

/// Builds a [`Tenancy`].
pub struct TenancyBuilder {
    config: TenancyConfig,
    schema: crate::migrate::TenantSchema,
    bootstrappers: Vec<Arc<dyn Bootstrapper>>,
    backend: Option<Arc<dyn PoolBackend>>,
    central_connection: Option<String>,
}

impl std::fmt::Debug for TenancyBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenancyBuilder").finish_non_exhaustive()
    }
}

impl TenancyBuilder {
    /// The configuration being built with.
    #[must_use]
    pub fn config(&self) -> &TenancyConfig {
        &self.config
    }

    /// Append the bootstrappers that match the configured
    /// [`Isolation`](crate::config::Isolation), then [`ConfigOverrides`](crate::bootstrap::ConfigOverrides)
    /// and [`LogContext`](crate::bootstrap::LogContext).
    #[must_use]
    pub fn default_bootstrappers(self) -> Self {
        use crate::bootstrap::{
            ConfigOverrides, DatabasePerTenant, LogContext, RowLevelSecurity, SchemaPerTenant,
        };
        use crate::config::Isolation;
        let builder = match self.config.database.isolation {
            Isolation::Database => self.bootstrapper(DatabasePerTenant::new()),
            Isolation::Schema => self.bootstrapper(SchemaPerTenant::new()),
            Isolation::RowLevelSecurity => self.bootstrapper(RowLevelSecurity::new()),
            Isolation::Hybrid => self.bootstrapper(crate::bootstrap::Hybrid::new()),
            Isolation::None => self,
        };
        builder
            .bootstrapper(ConfigOverrides::new())
            .bootstrapper(LogContext)
    }

    /// Declare a table holding tenant rows in the `tenant_id` column, for hybrid isolation
    /// (parents first). See [`TenantSchema::tenant_table`](crate::migrate::TenantSchema::tenant_table).
    #[must_use]
    pub fn tenant_table(self, table: &str) -> Self {
        self.tenant_table_with_column(table, "tenant_id")
    }

    /// Declare a table holding tenant rows in `column`, for hybrid isolation.
    #[must_use]
    pub fn tenant_table_with_column(mut self, table: &str, column: &str) -> Self {
        self.schema = self.schema.tenant_table(table, column);
        self
    }

    /// Set the tenant migrations.
    #[must_use]
    pub fn tenant_migrations(mut self, migrations: laravel::db::Migrations) -> Self {
        self.schema = self.schema.migrations(migrations);
        self
    }

    /// Add a tenant seeder.
    #[must_use]
    pub fn seeder(
        mut self,
        name: &str,
        seeder: impl Fn() -> crate::migrate::BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.schema = self.schema.seeder(name, seeder);
        self
    }

    /// Add a provisioning hook that every provisioning run (including queued ones) executes
    /// inside the new tenant's scope, after the seeders.
    #[must_use]
    pub fn provision_hook(
        mut self,
        name: &str,
        hook: impl Fn(Arc<Tenant>) -> crate::migrate::BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.schema = self.schema.provision_hook(name, hook);
        self
    }

    /// Register the reverse of a tenant migration, for `tenants:rollback`.
    #[must_use]
    pub fn down(
        mut self,
        migration: &str,
        down: impl Fn(laravel::db::Connection) -> crate::migrate::BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.schema = self.schema.down(migration, down);
        self
    }

    /// Append a bootstrapper. Bootstrappers run in the order they're added.
    #[must_use]
    pub fn bootstrapper(mut self, bootstrapper: impl Bootstrapper) -> Self {
        self.bootstrappers.push(Arc::new(bootstrapper));
        self
    }

    /// Append an already shared bootstrapper.
    #[must_use]
    pub fn bootstrapper_arc(mut self, bootstrapper: Arc<dyn Bootstrapper>) -> Self {
        self.bootstrappers.push(bootstrapper);
        self
    }

    /// Replace the pool backend (tests use a fake).
    #[must_use]
    pub fn pool_backend(mut self, backend: Arc<dyn PoolBackend>) -> Self {
        self.backend = Some(backend);
        self
    }

    /// Fix the central connection name instead of reading it from configuration.
    #[must_use]
    pub fn central_connection(mut self, name: impl Into<String>) -> Self {
        self.central_connection = Some(name.into());
        self
    }

    /// Build the service.
    #[must_use]
    pub fn build(self) -> Tenancy {
        let backend = self
            .backend
            .unwrap_or_else(|| Arc::new(DatabaseManagerBackend));
        let registry = ConnectionRegistry::new(
            backend,
            self.config.database.max_open_pools,
            self.config.database.on_registry_full,
        );
        let central_connection = OnceLock::new();
        if let Some(name) = self
            .central_connection
            .or_else(|| self.config.central_connection.clone())
        {
            let _ = central_connection.set(name);
        }
        let replicas = Arc::new(crate::replicas::ReplicaMonitor::new(
            self.config.replicas.clone(),
            self.config.database.maintenance_database.clone(),
        ));
        Tenancy {
            inner: Arc::new(Inner {
                replicas,
                config: self.config,
                schema: self.schema,
                bootstrappers: self.bootstrappers,
                registry,
                central_connection,
                default_resolver: OnceLock::new(),
            }),
        }
    }
}

impl Tenancy {
    /// Start building a service with `config` and no bootstrappers.
    #[must_use]
    pub fn builder(config: TenancyConfig) -> TenancyBuilder {
        TenancyBuilder {
            config,
            schema: crate::migrate::TenantSchema::default(),
            bootstrappers: Vec::new(),
            backend: None,
            central_connection: None,
        }
    }

    /// The configuration.
    #[must_use]
    pub fn config(&self) -> &TenancyConfig {
        &self.inner.config
    }

    /// The tenant migrations, seeders and downs.
    #[must_use]
    pub fn schema(&self) -> &crate::migrate::TenantSchema {
        &self.inner.schema
    }

    /// Database administration (create/drop tenant databases and schemas).
    #[must_use]
    pub fn admin(&self) -> crate::admin::DatabaseAdmin {
        crate::admin::DatabaseAdmin::new(self.clone())
    }

    /// The connection registry.
    #[must_use]
    pub fn registry(&self) -> &ConnectionRegistry {
        &self.inner.registry
    }

    /// [`run`](Self::run) `work` in `tenant`'s scope, and run it again in a **new** scope when it
    /// fails with an error a failover or a transient condition caused (see
    /// [`tenancy::retry`](crate::retry)). `work` is called once per attempt; before each retry the
    /// cluster is checked, so the next attempt uses the new primary.
    ///
    /// # Errors
    ///
    /// The last attempt's error, or the first error that isn't worth retrying.
    pub async fn run_with_retry<T, F, Fut>(
        &self,
        tenant: impl Into<Arc<Tenant>>,
        retry: crate::retry::Retry,
        mut work: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let tenant = tenant.into();
        let mut attempt = 1;
        loop {
            let outcome = match self.run(Arc::clone(&tenant), work()).await {
                Ok(result) => result,
                Err(error) => Err(error),
            };
            match outcome {
                Ok(value) => return Ok(value),
                Err(error) if attempt < retry.max_attempts() && retry.should_retry(&error) => {
                    tracing::warn!(
                        tenant = %tenant.id,
                        attempt,
                        %error,
                        "tenant work failed with a transient database error; retrying"
                    );
                    tokio::time::sleep(retry.delay(attempt)).await;
                    self.replicas().refresh().await;
                    attempt += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// A snapshot of this process's pools, replica health and cluster state, for dashboards and
    /// alerts. See [`tenancy::metrics`](crate::metrics).
    #[must_use]
    pub fn metrics(&self) -> crate::metrics::Snapshot {
        let registry = self.registry();
        let cluster = self.replicas().cluster();
        crate::metrics::Snapshot {
            pools_open: registry.open(),
            pools_max: self.config().database.max_open_pools,
            pool_evictions: registry.evictions(),
            replicas: self.replicas().statuses(),
            cluster: cluster.statuses(),
            primary: cluster.primary(),
            failover_mode: cluster.settings().mode,
            failover: cluster.counters(),
        }
    }

    /// Read-replica health and routing. See [`tenancy::replicas`](crate::replicas).
    #[must_use]
    pub fn replicas(&self) -> &Arc<crate::replicas::ReplicaMonitor> {
        &self.inner.replicas
    }

    /// [`run`](Self::run) with every read going to the primary, never a replica. Use it where a
    /// lagging replica would be wrong: read-then-write flows, admin tasks, right after
    /// provisioning.
    ///
    /// # Errors
    ///
    /// As [`run`](Self::run).
    pub async fn run_on_primary<F: Future>(
        &self,
        tenant: impl Into<Arc<Tenant>>,
        future: F,
    ) -> Result<F::Output> {
        crate::replicas::on_primary(self.run(tenant, future)).await
    }

    /// The names of the bootstrappers, in order.
    #[must_use]
    pub fn bootstrapper_names(&self) -> Vec<&'static str> {
        self.inner.bootstrappers.iter().map(|b| b.name()).collect()
    }

    /// The name of the connection the central tables live on: the configured one, or the
    /// application's default connection.
    #[must_use]
    pub fn central_connection(&self) -> String {
        self.inner
            .central_connection
            .get_or_init(|| {
                if laravel::context::Context::current().is_some() {
                    laravel::config()
                        .section::<laravel::config::database::Database>()
                        .default
                        .clone()
                } else {
                    "default".to_owned()
                }
            })
            .clone()
    }

    /// A handle to the central connection.
    ///
    /// # Errors
    ///
    /// Fails when the connection isn't defined.
    pub fn central_db(&self) -> Result<laravel::db::Connection> {
        laravel::db::connection(&self.central_connection())
    }

    /// The resolver [`InitializeTenancy`](crate::middleware::InitializeTenancy) uses when none is
    /// given: [`DomainResolver`](crate::resolver::DomainResolver), cached. Shared by every
    /// middleware instance.
    #[must_use]
    pub fn default_resolver(&self) -> Arc<dyn crate::resolver::Resolver> {
        Arc::clone(
            self.inner
                .default_resolver
                .get_or_init(|| crate::middleware::default_resolver(self)),
        )
    }

    /// The tenant/domain repository on the central connection.
    #[must_use]
    pub fn store(&self) -> crate::store::TenantStore {
        crate::store::TenantStore::new(self.clone())
    }

    /// Make this the instance used outside any application context (scripts, plain tests).
    /// Returns `false` if one was already set.
    pub fn set_global(&self) -> bool {
        GLOBAL.set(self.clone()).is_ok()
    }

    /// The instance for the current code: the one of the enclosing tenant scope, else the
    /// application's registered service, else the global one.
    ///
    /// # Errors
    ///
    /// Fails when none is available.
    pub async fn current_instance() -> Result<Tenancy> {
        if let Some(frame) = context::frame() {
            return Ok(frame.tenancy);
        }
        if laravel::context::Context::current().is_some()
            && let Ok(service) = laravel::resolve::<Tenancy>().await
        {
            return Ok((*service).clone());
        }
        GLOBAL.get().cloned().ok_or_else(|| {
            TenancyError::Config(
                "no Tenancy service: register TenancyServiceProvider or call Tenancy::set_global"
                    .into(),
            )
            .into()
        })
    }

    /// Run `future` as `tenant`.
    ///
    /// 1. Dispatches [`TenancyInitialized`](crate::events::TenancyInitialized).
    /// 2. Runs every bootstrapper in order, in central context (no current tenant, central default
    ///    connection), so bootstrappers of a nested scope never see the outer tenant. If one fails, the ones that ran are reverted in reverse
    ///    order and the error is returned; the tenant never becomes current.
    /// 3. Makes the tenant current (task-local) and the scope's connection the default database
    ///    connection, dispatches [`TenancyBootstrapped`](crate::events::TenancyBootstrapped), and
    ///    runs `future` inside a `tenancy` tracing span.
    /// 4. Reverts every bootstrapper in reverse order however `future` ends (a panic is re-raised
    ///    after reverting), then dispatches [`TenancyEnded`](crate::events::TenancyEnded).
    ///
    /// Calls nest: running tenant B inside tenant A bootstraps B independently, and A is current
    /// again as soon as B's future finishes.
    ///
    /// # Errors
    ///
    /// Returns [`TenancyError::BootstrapFailed`] when a bootstrapper fails.
    pub async fn run<F: Future>(
        &self,
        tenant: impl Into<Arc<Tenant>>,
        future: F,
    ) -> Result<F::Output> {
        // Box the caller's future once: the wrappers below then hold a pointer instead of copies
        // of a future that can be large (an S3 or HTTP call), which in debug builds overflowed a
        // 2 MiB worker stack.
        let future = Box::pin(future);
        let tenant = tenant.into();
        events::notify(events::TenancyInitialized {
            tenant_id: tenant.id.clone(),
        })
        .await;

        let scope = Arc::new(self.central(self.bootstrap(&tenant)).await?);
        let frame = Frame {
            tenant: Arc::clone(&tenant),
            scope: Arc::clone(&scope),
            tenancy: self.clone(),
        };
        events::notify(events::TenancyBootstrapped {
            tenant_id: tenant.id.clone(),
        })
        .await;

        let mut guard = RevertOnDrop {
            armed: true,
            tenancy: self.clone(),
            tenant: Arc::clone(&tenant),
            scope: Arc::clone(&scope),
        };
        let span = tracing::info_span!("tenancy", tenant_id = %tenant.id);
        let connection = scope.connection().map(str::to_owned);
        let outcome = AssertUnwindSafe(context::scope_frame(
            Some(frame),
            with_connection(connection, future),
        ))
        .catch_unwind()
        .instrument(span)
        .await;
        guard.armed = false;

        self.central(self.revert(&tenant, &scope, self.inner.bootstrappers.len()))
            .await;
        events::notify(events::TenancyEnded {
            tenant_id: tenant.id.clone(),
        })
        .await;

        match outcome {
            Ok(output) => Ok(output),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// Run `future` in central context: no current tenant, and the central connection as the
    /// default database connection. Whatever was active before is current again afterwards.
    pub async fn central<F: Future>(&self, future: F) -> F::Output {
        let connection = Some(self.central_connection());
        context::scope_frame(None, with_connection(connection, Box::pin(future))).await
    }

    /// Run every bootstrapper, reverting the ones that ran if one fails.
    async fn bootstrap(&self, tenant: &Tenant) -> Result<Scope> {
        let mut scope = Scope::new(self.clone());
        for (index, bootstrapper) in self.inner.bootstrappers.iter().enumerate() {
            if let Err(error) = bootstrapper.bootstrap(tenant, &mut scope).await {
                tracing::error!(
                    bootstrapper = bootstrapper.name(),
                    tenant_id = %tenant.id,
                    %error,
                    "tenancy bootstrapper failed; reverting the ones that ran"
                );
                self.revert(tenant, &scope, index).await;
                return Err(TenancyError::BootstrapFailed {
                    bootstrapper: bootstrapper.name().to_owned(),
                    tenant: tenant.id.to_string(),
                    message: error.to_string(),
                }
                .into());
            }
        }
        Ok(scope)
    }

    /// Revert the first `count` bootstrappers in reverse order, logging failures.
    async fn revert(&self, tenant: &Tenant, scope: &Scope, count: usize) {
        for bootstrapper in self.inner.bootstrappers[..count].iter().rev() {
            if let Err(error) = bootstrapper.revert(tenant, scope).await {
                tracing::error!(
                    bootstrapper = bootstrapper.name(),
                    tenant_id = %tenant.id,
                    %error,
                    "tenancy bootstrapper failed to revert"
                );
                if laravel::context::Context::current().is_some() {
                    laravel::report(error);
                }
            }
        }
    }

    /// Make `tenant` current for the rest of the process. Used by `tenants:run`, whose child
    /// process runs one command for one tenant. The scope is never reverted; the process exits.
    ///
    /// # Errors
    ///
    /// Fails when a bootstrapper fails or a process tenant was already set.
    pub async fn enter_process(&self, tenant: Tenant) -> Result<()> {
        let tenant = Arc::new(tenant);
        let scope = Arc::new(self.bootstrap(&tenant).await?);
        if let Some(connection) = scope.connection() {
            // The child process serves this tenant only, so its default connection becomes the
            // tenant's. Central tables stay reachable through the named central connection.
            let _ = self.central_connection();
            laravel::db::manager().set_default_connection(connection);
        }
        let installed = context::set_process_frame(Frame {
            tenant,
            scope,
            tenancy: self.clone(),
        });
        if installed {
            Ok(())
        } else {
            Err(TenancyError::Config("a process tenant is already set".into()).into())
        }
    }
}

/// Make `connection` the default database connection for `future`, if set and running inside an
/// application (outside one there is no database manager to scope).
pub(crate) fn with_connection<F: Future>(
    connection: Option<String>,
    future: F,
) -> impl Future<Output = F::Output> {
    match connection.filter(|_| laravel::context::Context::current().is_some()) {
        Some(name) => Either::Left(laravel::db::using_connection(name, future)),
        None => Either::Right(future),
    }
}

/// Reverts a scope whose future was dropped before finishing (a cancelled request).
struct RevertOnDrop {
    armed: bool,
    tenancy: Tenancy,
    tenant: Arc<Tenant>,
    scope: Arc<Scope>,
}

impl Drop for RevertOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(tenant_id = %self.tenant.id, "tenant scope dropped outside a runtime; bootstrappers not reverted");
            return;
        };
        let tenancy = self.tenancy.clone();
        let tenant = Arc::clone(&self.tenant);
        let scope = Arc::clone(&self.scope);
        let count = tenancy.inner.bootstrappers.len();
        let revert = async move {
            tenancy
                .central(tenancy.revert(&tenant, &scope, count))
                .await;
        };
        match laravel::context::Context::current() {
            Some(context) => drop(handle.spawn(context.scope(revert))),
            None => drop(handle.spawn(revert)),
        }
    }
}
