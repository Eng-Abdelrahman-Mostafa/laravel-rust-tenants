//! The service provider.

use std::sync::Arc;

use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::config::TenancyConfig;
use crate::error::{Result, TenancyError};
use crate::id::TenantId;
use crate::tenancy::{Tenancy, TenancyBuilder};

/// The environment variable a child process of `tenants:run` reads to run as one tenant.
pub const PROCESS_TENANT_ENV: &str = "TENANCY_TENANT";

type Configure = Arc<dyn Fn(TenancyBuilder) -> TenancyBuilder + Send + Sync>;

/// Registers [`TenancyConfig`] (from the environment), the [`Tenancy`] service, the central
/// migrations and the `tenants:*` commands.
///
/// ```ignore
/// Application::configure()
///     .with_providers([Provider::new(TenancyServiceProvider::new().bootstrappers(|tenancy| {
///         tenancy
///             .bootstrapper(DatabasePerTenant::new())
///             .bootstrapper(ConfigOverrides::new())
///     }))])
/// ```
#[derive(Clone)]
pub struct TenancyServiceProvider {
    configure: Configure,
    migrations: bool,
}

impl std::fmt::Debug for TenancyServiceProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenancyServiceProvider")
            .finish_non_exhaustive()
    }
}

impl Default for TenancyServiceProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl TenancyServiceProvider {
    /// The default bootstrappers for the configured isolation
    /// ([`TenancyBuilder::default_bootstrappers`]).
    #[must_use]
    pub fn new() -> Self {
        Self {
            configure: Arc::new(TenancyBuilder::default_bootstrappers),
            migrations: true,
        }
    }

    /// Configure the service: bootstrappers, tenant migrations, seeders. Replaces the defaults;
    /// start with `.default_bootstrappers()` to keep them.
    #[must_use]
    pub fn bootstrappers(
        mut self,
        configure: impl Fn(TenancyBuilder) -> TenancyBuilder + Send + Sync + 'static,
    ) -> Self {
        self.configure = Arc::new(configure);
        self
    }

    /// Don't register the central migrations (when you copy them into your own migrations).
    #[must_use]
    pub fn without_migrations(mut self) -> Self {
        self.migrations = false;
        self
    }
}

impl ServiceProvider for TenancyServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        if config.get::<TenancyConfig>().is_none() {
            config.set(TenancyConfig::from_env(env));
        }
        if config.get::<laravel::config::cache::Cache>().is_some() {
            crate::cache::define_store(config.section_mut::<laravel::config::cache::Cache>());
        }
        pin_central_stores(config);
    }

    fn register(&self, app: &mut Registrar) {
        let configure = Arc::clone(&self.configure);
        app.singleton(move |container: Container| {
            let configure = Arc::clone(&configure);
            async move {
                let config = container.config().section::<TenancyConfig>().clone();
                Ok(configure(Tenancy::builder(config)).build())
            }
        });
        if self.migrations {
            app.migrations().add(crate::migrations::central());
        }
        crate::cache::register_driver(app);
        crate::commands::register(app);
    }

    async fn boot(&self, app: &Container) -> Result<()> {
        let tenancy = app.resolve::<Tenancy>().await?;
        // Pin the central connection name now, before anything can change the default.
        let _ = tenancy.central_connection();
        refuse_failover_without_postgres(&tenancy)?;
        start_cluster_checks(&tenancy);
        if let Ok(raw) = std::env::var(PROCESS_TENANT_ENV)
            && !raw.is_empty()
        {
            let id = TenantId::parse(tenancy.config().id_kind, &raw)?;
            let tenant = tenancy.store().find_or_fail(&id).await?;
            tenancy.enter_process(tenant).await?;
        }
        Ok(())
    }
}

/// Failover elects, promotes and fences PostgreSQL servers only. Asked for on another database,
/// it would do nothing while the application believes it is protected, so refuse to start.
fn refuse_failover_without_postgres(tenancy: &Tenancy) -> Result<()> {
    let mode = tenancy.config().replicas.failover.mode;
    if mode == crate::config::FailoverMode::Off {
        return Ok(());
    }
    let name = tenancy
        .config()
        .database
        .template_connection
        .clone()
        .unwrap_or_else(|| tenancy.central_connection());
    let Some(template) = laravel::config()
        .section::<laravel::config::database::Database>()
        .connections
        .get(&name)
        .cloned()
    else {
        return Ok(());
    };
    match crate::bootstrap::database::dialect(&template) {
        Ok(crate::bootstrap::database::Dialect::Postgres) | Err(_) => Ok(()),
        Ok(other) => Err(TenancyError::Config(format!(
            "TENANCY_FAILOVER={} needs PostgreSQL, but the connection `{name}` is {}; \
             failover of other databases belongs to their own tooling behind a stable endpoint \
             (set TENANCY_FAILOVER=off)",
            if mode == crate::config::FailoverMode::Auto {
                "auto"
            } else {
                "follow"
            },
            match other {
                crate::bootstrap::database::Dialect::MySql => "MySQL",
                _ => "SQLite",
            }
        ))
        .into()),
    }
}

/// With failover on, check the cluster on a timer, so a dead primary is noticed (and replaced)
/// even when no tenant scope starts: identifying a tenant needs the central database.
fn start_cluster_checks(tenancy: &Tenancy) {
    let settings = &tenancy.config().replicas;
    if settings.failover.mode == crate::config::FailoverMode::Off
        || settings.check_interval.is_zero()
        || laravel::context::Context::current().is_none()
    {
        return;
    }
    tenancy.replicas().cluster().configure(tenancy);
    let interval = settings.check_interval;
    let recheck = settings.failover.recheck_interval;
    let monitor = std::sync::Arc::downgrade(tenancy.replicas());
    laravel::task::spawn(crate::context::scope_frame(None, async move {
        let mut pause = interval;
        loop {
            tokio::time::sleep(pause).await;
            let Some(monitor) = monitor.upgrade() else {
                break;
            };
            monitor.refresh().await;
            // While the primary is failing, check fast so the failover isn't held up.
            pause = if monitor.cluster().is_failing() {
                recheck.min(interval)
            } else {
                interval
            };
        }
    }));
}

/// Point every framework store that keeps its data in a database, and names no connection, at the
/// central connection.
///
/// Inside a tenant scope the default connection is the tenant's, and these stores resolve "the
/// default connection" each time they run. Without this, a job dispatched inside a tenant would be
/// written to the tenant's `jobs` table, which no worker reads, and a database cache lock or
/// session would land in whichever database happened to be the default at that moment. A store
/// that names its own connection is left alone.
fn pin_central_stores(config: &mut Config) {
    let central = config
        .get::<TenancyConfig>()
        .and_then(|tenancy| tenancy.central_connection.clone())
        .or_else(|| {
            config
                .get::<laravel::config::database::Database>()
                .map(|database| database.default.clone())
        });
    let Some(central) = central else {
        return;
    };
    let pin = |slot: &mut Option<String>| {
        if slot.is_none() {
            *slot = Some(central.clone());
        }
    };
    if config.get::<laravel::config::queue::Queue>().is_some() {
        use laravel::config::queue::{ConnectionConfig, FailedJobs};
        let queue = config.section_mut::<laravel::config::queue::Queue>();
        for connection in queue.connections.values_mut() {
            if let ConnectionConfig::Database(database) = connection {
                pin(&mut database.connection);
            }
        }
        if let FailedJobs::Database(failed) = &mut queue.failed {
            pin(&mut failed.connection);
        }
        pin(&mut queue.batches.connection);
    }
    if config.get::<laravel::config::cache::Cache>().is_some() {
        use laravel::config::cache::StoreConfig;
        let cache = config.section_mut::<laravel::config::cache::Cache>();
        for store in cache.stores.values_mut() {
            if let StoreConfig::Database(database) = store {
                pin(&mut database.connection);
                pin(&mut database.lock_connection);
            }
        }
    }
    if config.get::<laravel::config::session::Session>().is_some() {
        let session = config.section_mut::<laravel::config::session::Session>();
        if session.driver == laravel::config::session::Driver::Database {
            pin(&mut session.connection);
        }
    }
    if config
        .get::<laravel::config::features::Features>()
        .is_some()
    {
        let features = config.section_mut::<laravel::config::features::Features>();
        if features.store == laravel::config::features::Store::Database {
            pin(&mut features.connection);
        }
    }
}
