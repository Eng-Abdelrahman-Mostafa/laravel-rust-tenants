//! Provisioning: one pipeline from "a new tenant" to "a tenant ready to serve", with
//! compensation.
//!
//! The default pipeline is
//!
//! 1. `tenant_row`: insert the tenant and its domains (dispatches `TenantCreating`/`TenantCreated`);
//! 2. `database`: create its database or schema, per the configured isolation, on a dedicated
//!    admin connection (never inside a transaction: `CREATE DATABASE` can't run in one);
//! 3. `migrate`: run the tenant migrations;
//! 4. `seed`: run the tenant seeders;
//! 5. your hooks, in order, each inside the tenant's scope.
//!
//! When a step fails, every completed step is compensated in reverse order (hooks' optional
//! compensations, then dropping the database, then deleting the row) and
//! [`TenancyError::ProvisioningFailed`] reports what was undone and what couldn't be.
//! [`TenantProvisioned`](crate::events::TenantProvisioned) or
//! [`TenantProvisioningFailed`](crate::events::TenantProvisioningFailed) is dispatched at the end.

use std::sync::Arc;

use async_trait::async_trait;

use crate::admin::Created;
use crate::error::{CompensationReport, Result, TenancyError};
use crate::events;
use crate::migrate::BoxFuture;
use crate::model::{DomainKind, Tenant};
use crate::tenancy::Tenancy;

/// The state shared by the steps of one provisioning run.
#[derive(Debug)]
pub struct ProvisionContext {
    /// The tenant. After `tenant_row` its id is final.
    pub tenant: Tenant,
    /// Domains to attach.
    pub domains: Vec<(String, DomainKind, bool)>,
    /// The database or schema the `database` step created.
    pub created: Option<Created>,
    /// The migrations that ran.
    pub migrated: Vec<String>,
}

/// One provisioning step.
#[async_trait]
pub trait ProvisionStep: Send + Sync + 'static {
    /// The step's name, in reports.
    fn name(&self) -> &str;

    /// Do the work.
    ///
    /// # Errors
    ///
    /// An error stops the pipeline and compensates the completed steps.
    async fn run(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()>;

    /// Undo [`run`](Self::run) after a later step failed. Does nothing by default.
    ///
    /// # Errors
    ///
    /// Reported in the [`CompensationReport`]; the remaining compensations still run.
    async fn compensate(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        let _ = (tenancy, context);
        Ok(())
    }
}

struct TenantRow;

#[async_trait]
impl ProvisionStep for TenantRow {
    fn name(&self) -> &str {
        "tenant_row"
    }

    async fn run(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        let store = tenancy.store();
        context.tenant = store.create(context.tenant.clone()).await?;
        for (host, kind, primary) in context.domains.clone() {
            store
                .add_domain(&context.tenant.id, &host, kind, primary)
                .await?;
        }
        Ok(())
    }

    async fn compensate(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        tenancy.store().delete(&context.tenant).await
    }
}

struct Database;

#[async_trait]
impl ProvisionStep for Database {
    fn name(&self) -> &str {
        "database"
    }

    async fn run(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        context.created = tenancy.admin().create_for(&context.tenant).await?;
        Ok(())
    }

    async fn compensate(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        match context.created.take() {
            Some(created) => {
                tenancy
                    .admin()
                    .drop_created(&context.tenant, &created)
                    .await
            }
            None => Ok(()),
        }
    }
}

struct Migrate;

#[async_trait]
impl ProvisionStep for Migrate {
    fn name(&self) -> &str {
        "migrate"
    }

    async fn run(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        // With a shared database the tenant migrations already ran once for everyone.
        if tenancy.schema().migrations.is_none()
            || tenancy.shares_tenant_database()
            || tenancy.is_shared_tenant(&context.tenant)
        {
            return Ok(());
        }
        context.migrated = tenancy.migrate(context.tenant.clone()).await?.migrations;
        Ok(())
    }
}

struct Seed;

#[async_trait]
impl ProvisionStep for Seed {
    fn name(&self) -> &str {
        "seed"
    }

    async fn run(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        if !tenancy.schema().seeders.is_empty() {
            tenancy.seed(context.tenant.clone()).await?;
        }
        Ok(())
    }
}

use crate::migrate::Hook;

struct HookStep {
    name: String,
    run: Hook,
    compensate: Option<Hook>,
}

#[async_trait]
impl ProvisionStep for HookStep {
    fn name(&self) -> &str {
        &self.name
    }

    async fn run(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        let tenant = Arc::new(context.tenant.clone());
        let run = Arc::clone(&self.run);
        tenancy
            .run_on_primary(Arc::clone(&tenant), async move { run(tenant).await })
            .await?
    }

    async fn compensate(&self, tenancy: &Tenancy, context: &mut ProvisionContext) -> Result<()> {
        let Some(compensate) = self.compensate.clone() else {
            return Ok(());
        };
        let tenant = Arc::new(context.tenant.clone());
        tenancy
            .run_on_primary(Arc::clone(&tenant), async move { compensate(tenant).await })
            .await?
    }
}

/// Runs the provisioning pipeline.
#[derive(Clone)]
pub struct Provisioner {
    tenancy: Tenancy,
    steps: Vec<Arc<dyn ProvisionStep>>,
}

impl std::fmt::Debug for Provisioner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.steps.iter().map(|step| step.name().to_owned()))
            .finish()
    }
}

impl Provisioner {
    /// The default pipeline: row, database, migrate, seed, then the hooks registered on the
    /// builder with [`TenancyBuilder::provision_hook`](crate::TenancyBuilder::provision_hook).
    #[must_use]
    pub fn new(tenancy: Tenancy) -> Self {
        let mut steps: Vec<Arc<dyn ProvisionStep>> = vec![
            Arc::new(TenantRow),
            Arc::new(Database),
            Arc::new(Migrate),
            Arc::new(Seed),
        ];
        for (name, hook) in &tenancy.schema().hooks {
            steps.push(Arc::new(HookStep {
                name: name.clone(),
                run: Arc::clone(hook),
                compensate: None,
            }));
        }
        Self { tenancy, steps }
    }

    /// Append a step.
    #[must_use]
    pub fn step(mut self, step: impl ProvisionStep) -> Self {
        self.steps.push(Arc::new(step));
        self
    }

    /// Append a hook that runs inside the new tenant's scope.
    #[must_use]
    pub fn hook(
        mut self,
        name: &str,
        run: impl Fn(Arc<Tenant>) -> BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(Arc::new(HookStep {
            name: name.to_owned(),
            run: Arc::new(run),
            compensate: None,
        }));
        self
    }

    /// Append a hook with a compensation that runs if a later step fails.
    #[must_use]
    pub fn hook_with_compensation(
        mut self,
        name: &str,
        run: impl Fn(Arc<Tenant>) -> BoxFuture<()> + Send + Sync + 'static,
        compensate: impl Fn(Arc<Tenant>) -> BoxFuture<()> + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(Arc::new(HookStep {
            name: name.to_owned(),
            run: Arc::new(run),
            compensate: Some(Arc::new(compensate)),
        }));
        self
    }

    /// The step names, in order.
    #[must_use]
    pub fn step_names(&self) -> Vec<String> {
        self.steps
            .iter()
            .map(|step| step.name().to_owned())
            .collect()
    }

    /// Provision `tenant` with no domains.
    ///
    /// # Errors
    ///
    /// See [`provision_with_domains`](Self::provision_with_domains).
    pub async fn provision(&self, tenant: Tenant) -> Result<Tenant> {
        self.provision_with_domains(tenant, Vec::new()).await
    }

    /// Provision `tenant` and attach `domains` (host, kind, primary).
    ///
    /// # Errors
    ///
    /// Returns [`TenancyError::ProvisioningFailed`] after compensating the completed steps.
    pub async fn provision_with_domains(
        &self,
        tenant: Tenant,
        domains: Vec<(String, DomainKind, bool)>,
    ) -> Result<Tenant> {
        let mut context = ProvisionContext {
            tenant,
            domains,
            created: None,
            migrated: Vec::new(),
        };
        for (index, step) in self.steps.iter().enumerate() {
            if let Err(error) = step.run(&self.tenancy, &mut context).await {
                tracing::error!(step = step.name(), tenant_id = %context.tenant.id, %error, "tenant provisioning failed; compensating");
                let mut report = CompensationReport::default();
                for done in self.steps[..index].iter().rev() {
                    match done.compensate(&self.tenancy, &mut context).await {
                        Ok(()) => report.compensated.push(done.name().to_owned()),
                        Err(compensation) => report
                            .failed
                            .push((done.name().to_owned(), compensation.to_string())),
                    }
                }
                events::notify(events::TenantProvisioningFailed {
                    tenant_id: context.tenant.id.clone(),
                    message: error.to_string(),
                })
                .await;
                return Err(TenancyError::ProvisioningFailed {
                    step: step.name().to_owned(),
                    tenant: context.tenant.id.to_string(),
                    message: error.to_string(),
                    compensation: report,
                }
                .into());
            }
        }
        events::notify(events::TenantProvisioned {
            tenant_id: context.tenant.id.clone(),
        })
        .await;
        Ok(context.tenant)
    }
}

/// A queued job that provisions a tenant with the default pipeline (and the builder's hooks), for
/// sign-up flows that shouldn't wait for `CREATE DATABASE` and migrations.
///
/// ```ignore
/// ProvisionTenant::new(Tenant::new(0).with("name", "Acme"))
///     .domain("acme.example.com", DomainKind::Frontend, true)
///     .dispatch()
///     .await?;
/// ```
///
/// Listen for [`TenantProvisioned`](crate::events::TenantProvisioned) or
/// [`TenantProvisioningFailed`](crate::events::TenantProvisioningFailed) to react. A failed run has
/// already compensated, so a retry starts from scratch.
#[derive(laravel::queue::Queueable)]
pub struct ProvisionTenant {
    /// The tenant to create.
    pub tenant: Tenant,
    /// Domains to attach: host, kind, primary.
    pub domains: Vec<(String, String, bool)>,
}

impl ProvisionTenant {
    /// Provision `tenant` with no domains.
    #[must_use]
    pub fn new(tenant: Tenant) -> Self {
        Self {
            tenant,
            domains: Vec::new(),
        }
    }

    /// Attach a domain.
    #[must_use]
    pub fn domain(mut self, host: &str, kind: DomainKind, primary: bool) -> Self {
        self.domains
            .push((host.to_owned(), kind.as_str().to_owned(), primary));
        self
    }
}

#[laravel::queue::job]
impl ProvisionTenant {
    async fn handle(self) -> Result<()> {
        let tenancy = Tenancy::current_instance().await?;
        let domains = self
            .domains
            .into_iter()
            .map(|(host, kind, primary)| (host, DomainKind::parse(&kind), primary))
            .collect();
        Provisioner::new(tenancy)
            .provision_with_domains(self.tenant, domains)
            .await
            .map(|_| ())
    }
}
