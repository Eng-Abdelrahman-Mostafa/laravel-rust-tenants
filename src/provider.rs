//! The service provider.

use std::sync::Arc;

use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::config::TenancyConfig;
use crate::error::Result;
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
