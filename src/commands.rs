//! The `tenants:*` console commands.
//!
//! Every command that acts on tenants takes the same selection flags ([`TenantSelection`]):
//! `--tenant <id>` (repeatable), `--tenants a,b,c`, `--all`, and `--type <type>` to filter. Commands
//! that run per tenant use [`TenantRunner`]: a failing tenant is reported and the others continue
//! (`--stop-on-failure` skips the rest instead), at most `--concurrency` run at once, a summary is
//! printed, and the exit code is non-zero when any tenant failed.

use std::fmt::Write as _;
use std::sync::Arc;

use laravel::console::{Console, clap};
use laravel::container::Registrar;
use serde_json::{Map, Value as Json};

use crate::error::{Result, TenancyError};
use crate::id::TenantId;
use crate::model::{Maintenance, Tenant, keys};
use crate::runner::{Outcome, Status, Summary, TenantRunner};
use crate::tenancy::Tenancy;

/// Register every command.
pub fn register(app: &mut Registrar) {
    let commands = app.commands();
    commands.add::<ListTenants>();
    commands.add::<MigrateTenants>();
    commands.add::<RollbackTenants>();
    commands.add::<SeedTenants>();
    commands.add::<RunForTenants>();
    commands.add::<TenantMaintenance>();
    commands.add::<PurgeTenant>();
    commands.add::<BackupTenants>();
    commands.add::<RestoreTenant>();
    commands.add::<TenantUsage>();
    commands.add::<PromoteTenant>();
    commands.add::<ListReplicas>();
    commands.add::<ClusterStatus>();
    commands.add::<ClusterSwitchover>();
    commands.add::<ClusterRejoin>();
    commands.add::<ClusterAgent>();
    commands.add::<ClusterSetup>();
}

/// Under hybrid isolation, migrate (or roll back) the shared database once, then keep only the
/// dedicated tenants of `tenants` for the per-tenant run.
fn dedicated_only(tenancy: &Tenancy, tenants: Vec<Tenant>, console: &mut Console) -> Vec<Tenant> {
    if !tenancy.is_hybrid() {
        return tenants;
    }
    let (shared, dedicated): (Vec<Tenant>, Vec<Tenant>) = tenants
        .into_iter()
        .partition(|tenant| tenancy.is_shared_tenant(tenant));
    if !shared.is_empty() {
        console.line(format!(
            "{} shared tenants use the shared database's tables",
            shared.len()
        ));
    }
    dedicated
}

/// Which tenants a command acts on.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct TenantSelection {
    /// A tenant id. Repeat for several.
    #[arg(long = "tenant", value_name = "ID")]
    pub tenant: Vec<String>,
    /// Comma-separated tenant ids.
    #[arg(long, value_name = "IDS", value_delimiter = ',')]
    pub tenants: Vec<String>,
    /// Every tenant.
    #[arg(long)]
    pub all: bool,
    /// Only tenants of this type.
    #[arg(long = "type", value_name = "TYPE")]
    pub tenant_type: Option<String>,
}

impl TenantSelection {
    /// The selected tenants, in id order.
    ///
    /// # Errors
    ///
    /// Fails when nothing is selected, an id is invalid or unknown, or on database errors.
    pub async fn resolve(&self, tenancy: &Tenancy) -> Result<Vec<Tenant>> {
        let store = tenancy.store();
        let ids: Vec<&String> = self
            .tenant
            .iter()
            .chain(&self.tenants)
            .filter(|id| !id.trim().is_empty())
            .collect();
        if self.all && !ids.is_empty() {
            return Err(
                TenancyError::Config("use either --all or tenant ids, not both".into()).into(),
            );
        }
        let tenants = if self.all {
            store.all(self.tenant_type.as_deref()).await?
        } else if ids.is_empty() {
            return Err(TenancyError::Config(
                "choose tenants with --tenant, --tenants or --all".into(),
            )
            .into());
        } else {
            let mut tenants = Vec::new();
            for id in ids {
                let id = TenantId::parse(tenancy.config().id_kind, id.trim())?;
                let tenant = store.find_or_fail(&id).await?;
                if tenants.iter().all(|known: &Tenant| known.id != tenant.id) {
                    tenants.push(tenant);
                }
            }
            match &self.tenant_type {
                Some(kind) => tenants
                    .into_iter()
                    .filter(|tenant| tenant.tenant_type.as_deref() == Some(kind))
                    .collect(),
                None => tenants,
            }
        };
        Ok(tenants)
    }
}

/// Options for commands that run per tenant.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct RunOptions {
    /// How many tenants run at once (default: TENANCY_CONCURRENCY, 4).
    #[arg(long, value_name = "N")]
    pub concurrency: Option<usize>,
    /// Skip the remaining tenants after the first failure.
    #[arg(long)]
    pub stop_on_failure: bool,
}

impl RunOptions {
    fn runner(&self, tenancy: &Tenancy) -> TenantRunner {
        let runner = TenantRunner::new(tenancy).stop_on_failure(self.stop_on_failure);
        match self.concurrency {
            Some(n) => runner.concurrency(n),
            None => runner,
        }
    }
}

fn report(console: &mut Console) -> impl FnMut(&Outcome) + '_ {
    |outcome| {
        let elapsed = format!("{:.0?}", outcome.elapsed);
        match &outcome.status {
            Status::Succeeded(message) => {
                console.success(format!("[{}] {message} ({elapsed})", outcome.tenant_id))
            }
            Status::Failed(message) => console.error(format!("[{}] {message}", outcome.tenant_id)),
            Status::Skipped => console.warn(format!("[{}] skipped", outcome.tenant_id)),
        }
    }
}

fn finish(console: &mut Console, summary: &Summary) -> u8 {
    if summary.exit_code() == 0 {
        console.info(summary.line());
    } else {
        console.error(summary.line());
    }
    summary.exit_code()
}

async fn tenancy() -> Result<Tenancy> {
    Tenancy::current_instance().await
}

/// List tenants and their domains.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:list")]
pub struct ListTenants {
    /// Only tenants of this type.
    #[arg(long = "type", value_name = "TYPE")]
    tenant_type: Option<String>,
}

#[laravel::console::command]
impl ListTenants {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let store = tenancy.store();
        let tenants = store.all(self.tenant_type.as_deref()).await?;
        let mut rows = Vec::with_capacity(tenants.len());
        for tenant in &tenants {
            let domains = store.domains(&tenant.id).await?;
            let domains = domains
                .iter()
                .map(|domain| domain.domain.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let maintenance = if tenant.maintenance().is_some() {
                "yes"
            } else {
                ""
            };
            rows.push([
                tenant.id.to_string(),
                tenant.tenant_type.clone().unwrap_or_default(),
                domains,
                maintenance.to_owned(),
            ]);
        }
        console.table(["ID", "Type", "Domains", "Maintenance"], rows);
        console.info(format!("{} tenants", tenants.len()));
        Ok(0)
    }
}

/// Run the tenant migrations.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:migrate")]
pub struct MigrateTenants {
    #[command(flatten)]
    selection: TenantSelection,
    #[command(flatten)]
    options: RunOptions,
}

#[laravel::console::command]
impl MigrateTenants {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        if tenancy.shares_tenant_database() {
            // One shared database: migrate it once, whatever the selection.
            let report = tenancy.migrate_shared().await?;
            console.success(format!(
                "Shared tenant tables: {} migrations ran",
                report.migrations.len()
            ));
            return Ok(0);
        }
        if tenancy.is_hybrid() {
            let report = tenancy.migrate_shared().await?;
            console.success(format!(
                "Shared database: {} migrations ran",
                report.migrations.len()
            ));
        }
        let tenants = self.selection.resolve(&tenancy).await?;
        let tenants = dedicated_only(&tenancy, tenants, console);
        let summary = self
            .options
            .runner(&tenancy)
            .run(
                tenants,
                |tenant| {
                    let tenancy = tenancy.clone();
                    async move {
                        let report = tenancy.migrate(tenant).await?;
                        Ok(match report.migrations.len() {
                            0 => "nothing to migrate".to_owned(),
                            n => format!("{n} migrations ran"),
                        })
                    }
                },
                report(console),
            )
            .await;
        Ok(finish(console, &summary))
    }
}

/// Roll back the tenant migrations (needs a `down` for each one).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:rollback")]
pub struct RollbackTenants {
    #[command(flatten)]
    selection: TenantSelection,
    #[command(flatten)]
    options: RunOptions,
    /// How many batches to roll back.
    #[arg(long, default_value_t = 1)]
    batches: usize,
}

#[laravel::console::command]
impl RollbackTenants {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        if tenancy.shares_tenant_database() {
            let report = tenancy.rollback_shared(self.batches).await?;
            console.success(format!(
                "Shared tenant tables: {} migrations rolled back",
                report.migrations.len()
            ));
            return Ok(0);
        }
        if tenancy.is_hybrid() {
            let report = tenancy.rollback_shared(self.batches).await?;
            console.success(format!(
                "Shared database: {} migrations rolled back",
                report.migrations.len()
            ));
        }
        let tenants = self.selection.resolve(&tenancy).await?;
        let tenants = dedicated_only(&tenancy, tenants, console);
        let batches = self.batches;
        let summary = self
            .options
            .runner(&tenancy)
            .run(
                tenants,
                |tenant| {
                    let tenancy = tenancy.clone();
                    async move {
                        let report = tenancy.rollback(tenant, batches).await?;
                        Ok(format!(
                            "{} migrations rolled back",
                            report.migrations.len()
                        ))
                    }
                },
                report(console),
            )
            .await;
        Ok(finish(console, &summary))
    }
}

/// Run the tenant seeders.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:seed")]
pub struct SeedTenants {
    #[command(flatten)]
    selection: TenantSelection,
    #[command(flatten)]
    options: RunOptions,
}

#[laravel::console::command]
impl SeedTenants {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let tenants = self.selection.resolve(&tenancy).await?;
        let summary = self
            .options
            .runner(&tenancy)
            .run(
                tenants,
                |tenant| {
                    let tenancy = tenancy.clone();
                    async move {
                        let seeded = tenancy.seed(tenant).await?;
                        Ok(format!("{} seeders ran", seeded.len()))
                    }
                },
                report(console),
            )
            .await;
        Ok(finish(console, &summary))
    }
}

/// Run another console command once per tenant.
///
/// Each run is a separate process (`<this binary> --no-interaction <command> <args>`) started with
/// `TENANCY_TENANT=<id>`, so the command runs entirely inside that tenant: the provider enters the
/// tenant at boot, before the command starts.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:run")]
pub struct RunForTenants {
    #[command(flatten)]
    selection: TenantSelection,
    #[command(flatten)]
    options: RunOptions,
    /// Only tenants whose local time (their `timezone`, else UTC) is this `HH:MM` now.
    #[arg(long, value_name = "HH:MM")]
    tenant_time: Option<String>,
    /// Skip a tenant whose previous run of this command is still going (a lock per tenant in the
    /// central cache store).
    #[arg(long)]
    without_overlapping: bool,
    /// The command to run, and its arguments.
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    command: Vec<String>,
}

#[laravel::console::command]
impl RunForTenants {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        if self.without_overlapping
            && let Some((store, driver)) = crate::cache::central_store_unshared()
        {
            // Every run is its own process (the scheduler starts one per minute), so a lock in a
            // per-process store would never be seen by the next run.
            return Err(TenancyError::Config(format!(
                "--without-overlapping needs a cache store that every process shares, but the \
                 central cache store `{store}` uses the `{driver}` driver; use database or redis \
                 (set CACHE_STORE, or TENANCY_CENTRAL_CACHE_STORE)"
            ))
            .into());
        }
        let mut tenants = self.selection.resolve(&tenancy).await?;
        if let Some(at) = &self.tenant_time {
            let mut due = Vec::new();
            for tenant in tenants {
                if crate::schedule::is_local_time(tenant.timezone().as_deref(), at)? {
                    due.push(tenant);
                }
            }
            tenants = due;
            if tenants.is_empty() {
                return Ok(0);
            }
        }
        let exe = std::env::current_exe().map_err(laravel::Error::from)?;
        let without_overlapping = self.without_overlapping;
        let lock_name = format!("run:{}", self.command.join(" "));
        let command = Arc::new(self.command);
        let summary = self
            .options
            .runner(&tenancy)
            .run(
                tenants,
                |tenant| {
                    let exe = exe.clone();
                    let command = Arc::clone(&command);
                    let lock_name =
                        crate::queue::TenantKey::tenant(tenant.id.clone()).scoped(&lock_name);
                    async move {
                        let lock = if without_overlapping {
                            let lock = crate::cache::central()?
                                .lock(&lock_name, std::time::Duration::from_secs(24 * 3600));
                            if !lock.acquire().await? {
                                return Ok("still running from an earlier run; skipped".to_owned());
                            }
                            Some(lock)
                        } else {
                            None
                        };
                        let result = async {
                            let output = tokio::process::Command::new(exe)
                                .arg("--no-interaction")
                                .args(command.iter())
                                .env(crate::provider::PROCESS_TENANT_ENV, tenant.id.to_string())
                                .kill_on_drop(true)
                                .output()
                                .await
                                .map_err(laravel::Error::from)?;
                            let tail = |bytes: &[u8]| {
                                String::from_utf8_lossy(bytes)
                                    .lines()
                                    .rev()
                                    .find(|line| !line.trim().is_empty())
                                    .unwrap_or("")
                                    .trim()
                                    .to_owned()
                            };
                            if output.status.success() {
                                Ok(tail(&output.stdout))
                            } else {
                                let mut message = format!("exited with {}", output.status);
                                let detail = tail(&output.stderr);
                                if !detail.is_empty() {
                                    let _ = write!(message, ": {detail}");
                                }
                                Err(TenancyError::Config(message).into())
                            }
                        }
                        .await;
                        if let Some(lock) = lock {
                            lock.release().await?;
                        }
                        result
                    }
                },
                report(console),
            )
            .await;
        Ok(finish(console, &summary))
    }
}

/// Whether to turn maintenance on or off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Switch {
    /// Turn it on.
    On,
    /// Turn it off.
    Off,
}

/// Put tenants into maintenance mode, or take them out.
///
/// Every route behind `InitializeTenancy` answers 503 for a tenant in maintenance, unless the
/// request carries the bypass secret.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:maintenance")]
pub struct TenantMaintenance {
    /// `on` or `off`.
    #[arg(value_enum)]
    switch: Switch,
    #[command(flatten)]
    selection: TenantSelection,
    /// The message in the 503 response.
    #[arg(long)]
    message: Option<String>,
    /// Seconds for the `Retry-After` header.
    #[arg(long)]
    retry_after: Option<u64>,
    /// A secret that bypasses maintenance (header `X-Tenancy-Bypass` or cookie `tenancy_bypass`).
    #[arg(long)]
    secret: Option<String>,
}

#[laravel::console::command]
impl TenantMaintenance {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let tenants = self.selection.resolve(&tenancy).await?;
        let value = match self.switch {
            Switch::On => serde_json::to_value(Maintenance {
                message: self.message.clone(),
                retry_after: self.retry_after,
                secret: self.secret.clone(),
            })
            .map_err(laravel::Error::from)?,
            Switch::Off => Json::Null,
        };
        let store = tenancy.store();
        for tenant in &tenants {
            let mut patch = Map::new();
            patch.insert(keys::MAINTENANCE.to_owned(), value.clone());
            store.merge_data(&tenant.id, patch).await?;
            console.success(format!(
                "[{}] maintenance {}",
                tenant.id,
                if self.switch == Switch::On {
                    "on"
                } else {
                    "off"
                }
            ));
        }
        Ok(0)
    }
}

/// Delete a tenant and everything it owns, after a preview and a typed confirmation.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:purge")]
pub struct PurgeTenant {
    /// The tenant to purge.
    #[arg(long = "tenant", value_name = "ID")]
    tenant: String,
    /// Show the plan and stop.
    #[arg(long)]
    dry_run: bool,
    /// The tenant id, typed again, for unattended runs.
    #[arg(long, value_name = "ID")]
    confirm: Option<String>,
}

#[laravel::console::command]
impl PurgeTenant {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let id = TenantId::parse(tenancy.config().id_kind, self.tenant.trim())?;
        let tenant = tenancy.store().find_or_fail(&id).await?;
        let plan = crate::purge::preview(&tenancy, &tenant).await?;
        for line in plan.lines() {
            console.line(line);
        }
        if !plan.allowed() {
            console.error("The purge is refused.");
            return Ok(1);
        }
        if self.dry_run {
            console.info("Dry run: nothing was deleted.");
            return Ok(0);
        }
        let confirmation = match self.confirm {
            Some(confirmation) => confirmation,
            None if console.is_interactive() => {
                console
                    .ask(format!(
                        "Type the tenant id ({}) to delete it permanently",
                        plan.confirmation()
                    ))
                    .await?
            }
            None => {
                console.error("Pass --confirm=<tenant id> to purge without a prompt.");
                return Ok(1);
            }
        };
        let report = crate::purge::purge(&tenancy, &plan, &confirmation).await?;
        for step in &report.steps {
            console.line(format!("  {step}"));
        }
        console.success(format!("Tenant {} purged.", plan.tenant.id));
        Ok(0)
    }
}

/// Back up tenants: one dump plus a JSON manifest each, in `--dir`. See
/// [`tenancy::backup`](crate::backup).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:backup")]
pub struct BackupTenants {
    #[command(flatten)]
    selection: TenantSelection,
    /// Where the backups go (created, owner-only, when missing).
    #[arg(long, value_name = "DIR")]
    dir: std::path::PathBuf,
    /// The directory of pg_dump or mysqldump, when they aren't on PATH.
    #[arg(long, value_name = "DIR")]
    bindir: Option<std::path::PathBuf>,
}

#[laravel::console::command]
impl BackupTenants {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let tenants = self.selection.resolve(&tenancy).await?;
        let tools = crate::backup::Tools {
            bindir: self.bindir,
        };
        let mut failed = 0;
        for tenant in &tenants {
            match crate::backup::backup(&tenancy, tenant, &self.dir, &tools).await {
                Ok(manifest) => console.line(format!(
                    "  {}: {} ({} bytes)",
                    tenant.id, manifest.file, manifest.bytes
                )),
                Err(error) => {
                    failed += 1;
                    console.error(format!("  {}: {error}", tenant.id));
                }
            }
        }
        if failed > 0 {
            console.error(format!("{failed} of {} backups failed.", tenants.len()));
            return Ok(1);
        }
        console.success(format!("{} tenants backed up.", tenants.len()));
        Ok(0)
    }
}

/// Restore one tenant from a backup file (its `.json` manifest must sit next to it).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:restore")]
pub struct RestoreTenant {
    /// The tenant to restore into.
    #[arg(long = "tenant", value_name = "ID")]
    tenant: String,
    /// The backup's data file.
    #[arg(long, value_name = "FILE")]
    file: std::path::PathBuf,
    /// Drop the tenant's current tables first. Without it, a tenant with tables is refused.
    #[arg(long)]
    replace: bool,
    /// The directory of pg_restore or mysql, when they aren't on PATH.
    #[arg(long, value_name = "DIR")]
    bindir: Option<std::path::PathBuf>,
}

#[laravel::console::command]
impl RestoreTenant {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let id = TenantId::parse(tenancy.config().id_kind, self.tenant.trim())?;
        let tenant = tenancy.store().find_or_fail(&id).await?;
        let tools = crate::backup::Tools {
            bindir: self.bindir,
        };
        crate::backup::restore(&tenancy, &tenant, &self.file, self.replace, &tools).await?;
        console.success(format!(
            "Tenant {} restored from {}.",
            tenant.id,
            self.file.display()
        ));
        Ok(0)
    }
}

/// Database (and with `--files`, file) usage of tenants, against their quotas.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:usage")]
pub struct TenantUsage {
    #[command(flatten)]
    selection: TenantSelection,
    /// Also count each tenant's files (one size lookup per object in a bucket).
    #[arg(long)]
    files: bool,
    /// Exit with 1 when a tenant is over its quota (for a scheduled check).
    #[arg(long)]
    fail_over_quota: bool,
}

#[laravel::console::command]
impl TenantUsage {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let tenants = self.selection.resolve(&tenancy).await?;
        let bytes = |value: Option<u64>| value.map_or_else(|| "-".to_owned(), |b| b.to_string());
        let mut rows = Vec::with_capacity(tenants.len());
        let mut over = 0;
        for tenant in &tenants {
            let usage = crate::usage::measure(&tenancy, tenant, self.files).await?;
            let exceeded = crate::usage::Quota::of(tenant).check(&usage);
            if !exceeded.is_empty() {
                over += 1;
            }
            rows.push([
                usage.tenant.clone(),
                bytes(usage.database_bytes),
                bytes(usage.storage_bytes),
                bytes(usage.files),
                exceeded
                    .iter()
                    .map(|over| format!("{} > {}", over.resource, over.limit))
                    .collect::<Vec<_>>()
                    .join(", "),
            ]);
        }
        console.table(
            ["ID", "Database bytes", "File bytes", "Files", "Over quota"],
            rows,
        );
        if over > 0 {
            console.warn(format!("{over} tenants are over their quota."));
            if self.fail_over_quota {
                return Ok(1);
            }
        }
        Ok(0)
    }
}

/// Move a shared tenant into a database of its own (hybrid isolation). Running it again resumes
/// an unfinished promotion.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:promote")]
pub struct PromoteTenant {
    /// The tenant to move.
    #[arg(long = "tenant", value_name = "ID")]
    tenant: String,
    /// Seconds to wait after maintenance starts and after the switch, so other processes see
    /// them (default: the resolver cache TTL).
    #[arg(long, value_name = "SECONDS")]
    settle: Option<u64>,
}

#[laravel::console::command]
impl PromoteTenant {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let id = TenantId::parse(tenancy.config().id_kind, self.tenant.trim())?;
        let mut options = crate::hybrid::PromoteOptions::new(&tenancy);
        if let Some(seconds) = self.settle {
            options.settle = std::time::Duration::from_secs(seconds);
        }
        match crate::hybrid::promote(&tenancy, &id, &options).await {
            Ok(report) => {
                for step in &report.steps {
                    console.line(format!("  {step}"));
                }
                console.success(format!("Tenant {id} has its own database."));
                Ok(0)
            }
            Err(error) => {
                console.error(format!(
                    "The promotion stopped: {error}. The tenant stays in maintenance; run the command again to resume."
                ));
                Ok(1)
            }
        }
    }
}

/// Check the read replicas of tenant connections and list their health.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:replicas")]
pub struct ListReplicas {
    /// Show what the processes last shared through the central cache store instead of checking.
    #[arg(long)]
    cached: bool,
    /// Exit with 1 when a replica is down.
    #[arg(long)]
    strict: bool,
}

#[laravel::console::command]
impl ListReplicas {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        use std::collections::BTreeMap;

        let tenancy = tenancy().await?;
        let monitor = tenancy.replicas();
        let base = crate::bootstrap::database::template_config(&tenancy, None)?;
        // Which tenants read from each server: `default` for TENANCY_READ_HOSTS.
        let mut users: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let settings = monitor.settings().clone();
        for entry in &settings.read_hosts {
            if let Some(replica) = crate::replicas::Replica::parse(entry) {
                monitor.track(&base, &replica)?;
                users
                    .entry(replica.key().to_owned())
                    .or_default()
                    .push("default".into());
            }
        }
        for tenant in tenancy.store().all(None).await? {
            if !tenant.data.contains_key(keys::READ_HOSTS) {
                continue;
            }
            for replica in crate::replicas::replicas_of(&settings, &tenant) {
                monitor.track(&base, &replica)?;
                users
                    .entry(replica.key().to_owned())
                    .or_default()
                    .push(tenant.id.to_string());
            }
        }
        if users.is_empty() {
            console.info(
                "No read replicas are configured (TENANCY_READ_HOSTS or data.tenancy_read_hosts).",
            );
            return Ok(0);
        }
        let statuses: Vec<(String, Option<crate::replicas::ReplicaStatus>)> = if self.cached {
            if !monitor.is_shared() {
                console.warn(
                    "The central cache store isn't shared between processes, so there is nothing cached to show; checking now instead.",
                );
                monitor
                    .check()
                    .await
                    .into_iter()
                    .map(|status| (status.replica.clone(), Some(status)))
                    .collect()
            } else {
                monitor.shared_statuses().await
            }
        } else {
            monitor
                .check()
                .await
                .into_iter()
                .map(|status| (status.replica.clone(), Some(status)))
                .collect()
        };
        let mut down = 0;
        let mut rows = Vec::new();
        for (replica, status) in statuses {
            let used_by = users.get(&replica).map(|ids| {
                if ids.len() > 5 {
                    format!("{}, … ({} in all)", ids[..5].join(", "), ids.len())
                } else {
                    ids.join(", ")
                }
            });
            let (state, lag, checked, error) = match &status {
                Some(status) => {
                    if !status.up {
                        down += 1;
                    }
                    (
                        if status.up { "up" } else { "down" }.to_owned(),
                        status
                            .lag_ms
                            .map(|ms| format!("{:.1}s", ms as f64 / 1000.0))
                            .unwrap_or_default(),
                        format!("{:.1}s ago", status.age().as_secs_f64()),
                        status.error.clone().unwrap_or_default(),
                    )
                }
                None => (
                    "unknown".into(),
                    String::new(),
                    "never".into(),
                    String::new(),
                ),
            };
            rows.push([
                replica,
                state,
                lag,
                checked,
                used_by.unwrap_or_default(),
                error,
            ]);
        }
        console.table(
            ["Replica", "Status", "Lag", "Checked", "Used by", "Error"],
            rows,
        );
        let mode = if monitor.is_shared() {
            "shared through the central cache store"
        } else {
            "tracked per process"
        };
        console.info(format!("Health is {mode}."));
        Ok(if self.strict && down > 0 { 1 } else { 0 })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser as _;

    #[test]
    fn run_keeps_its_own_flags_and_passes_the_rest_through() {
        let run = RunForTenants::try_parse_from([
            "tenants:run",
            "--all",
            "--type=school",
            "--tenant-time=08:00",
            "--without-overlapping",
            "reports:send",
            "--force",
            "--all",
        ])
        .unwrap();
        assert!(run.selection.all);
        assert_eq!(run.selection.tenant_type.as_deref(), Some("school"));
        assert_eq!(run.tenant_time.as_deref(), Some("08:00"));
        assert!(run.without_overlapping);
        assert_eq!(run.command, ["reports:send", "--force", "--all"]);
    }

    #[test]
    fn selection_flags_parse() {
        let migrate = MigrateTenants::try_parse_from([
            "tenants:migrate",
            "--tenant",
            "1",
            "--tenant",
            "2",
            "--tenants",
            "3,4",
            "--stop-on-failure",
            "--concurrency",
            "2",
        ])
        .unwrap();
        assert_eq!(migrate.selection.tenant, ["1", "2"]);
        assert_eq!(migrate.selection.tenants, ["3", "4"]);
        assert!(migrate.options.stop_on_failure);
        assert_eq!(migrate.options.concurrency, Some(2));
        let built = crate::schedule::PerTenant::new("reports:send --force")
            .of_type("school")
            .at_tenant_time("08:00")
            .without_overlapping()
            .command_line();
        let args: Vec<&str> = built.split(' ').collect();
        let parsed = RunForTenants::try_parse_from(
            std::iter::once("tenants:run").chain(args.into_iter().skip(1)),
        )
        .unwrap();
        assert_eq!(parsed.command, ["reports:send", "--force"]);
        assert!(parsed.without_overlapping);
    }
}

fn megabytes(bytes: Option<u64>) -> String {
    bytes
        .map(|bytes| format!("{:.1} MB", bytes as f64 / 1_048_576.0))
        .unwrap_or_default()
}

/// Check the cluster's servers and show the primary, each server's role and the last failover.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:cluster")]
pub struct ClusterStatus {
    /// Exit with 1 when there is no primary, a server is down or fenced, or a replica isn't
    /// streaming.
    #[arg(long)]
    strict: bool,
}

#[laravel::console::command]
impl ClusterStatus {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        use crate::cluster::Role;

        let tenancy = tenancy().await?;
        let monitor = tenancy.replicas();
        let cluster = monitor.cluster();
        cluster.configure(&tenancy);
        if cluster.members().is_empty() {
            console.info("There is no cluster: the template connection isn't PostgreSQL on TCP.");
            return Ok(0);
        }
        monitor.check().await;
        let mut trouble = 0;
        let mut primaries = 0;
        let rows: Vec<[String; 7]> = cluster
            .statuses()
            .into_iter()
            .map(|status| {
                match status.role {
                    Role::Primary => primaries += 1,
                    Role::Down | Role::Fenced => trouble += 1,
                    // A replica that isn't streaming serves stale reads and can't be promoted
                    // safely; `hidden` means the role can't see it, not that it's broken.
                    Role::Replica => {
                        if !matches!(status.receiver.as_deref(), Some("streaming" | "hidden")) {
                            trouble += 1;
                        }
                    }
                }
                [
                    status.server,
                    status.role.label().to_owned(),
                    status.timeline.map(|t| t.to_string()).unwrap_or_default(),
                    megabytes(status.position),
                    status.receiver.unwrap_or_default(),
                    if status.read_only { "yes" } else { "" }.to_owned(),
                    status.error.unwrap_or_default(),
                ]
            })
            .collect();
        console.table(
            [
                "Server",
                "Role",
                "Timeline",
                "WAL",
                "Receiver",
                "Read-only",
                "Note",
            ],
            rows,
        );
        let election = cluster.election();
        let mode = match cluster.settings().mode {
            crate::config::FailoverMode::Off => "off",
            crate::config::FailoverMode::Follow => "follow",
            crate::config::FailoverMode::Auto => "auto",
        };
        console.line(format!(
            "Failover: {mode}. Primary: {}.",
            election.primary.as_deref().unwrap_or("none")
        ));
        if let Some(reason) = &election.reason {
            console.line(format!("Last change: {reason}."));
        }
        if primaries == 0 {
            console.warn("No primary answered: writes fail until one does (or one is promoted).");
        }
        Ok(if self.strict && (primaries == 0 || trouble > 0) {
            1
        } else {
            0
        })
    }
}

/// Switch the primary to a replica without losing writes: the current primary turns read-only,
/// the replica replays everything and is promoted, and the others follow it. Writes pause while
/// it runs. The old primary stays fenced until `tenants:cluster:rejoin` runs on its host.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:cluster:switchover")]
pub struct ClusterSwitchover {
    /// The replica to promote, as `host:port` (default: the preferred primary, for failback).
    server: Option<String>,
}

#[laravel::console::command]
impl ClusterSwitchover {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let monitor = tenancy.replicas();
        let cluster = monitor.cluster();
        cluster.configure(&tenancy);
        let shared = monitor.shared_store();
        if shared.is_none() {
            console.warn(
                "The central cache store isn't shared, so other processes learn the new primary on their next check.",
            );
        }
        match cluster
            .switchover(shared.as_ref(), self.server.as_deref())
            .await
        {
            Ok(target) => {
                console.info(format!("{target} is the primary."));
                Ok(0)
            }
            Err(error) => {
                console.error(error);
                Ok(1)
            }
        }
    }
}

/// How `tenants:cluster:rejoin` brings the old primary back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum RejoinMethod {
    /// `pg_rewind`, falling back to a fresh copy.
    Auto,
    /// `pg_rewind` only.
    Rewind,
    /// A fresh copy (`pg_basebackup`) only.
    Clone,
}

impl From<RejoinMethod> for crate::cluster::Rejoin {
    fn from(method: RejoinMethod) -> Self {
        match method {
            RejoinMethod::Auto => Self::Auto,
            RejoinMethod::Rewind => Self::Rewind,
            RejoinMethod::Clone => Self::Clone,
        }
    }
}

/// The elected primary, after a check, if one answers.
async fn answering_primary(tenancy: &Tenancy) -> Option<String> {
    tenancy.replicas().check().await;
    tenancy
        .replicas()
        .cluster()
        .statuses()
        .into_iter()
        .find(|status| status.role == crate::cluster::Role::Primary)
        .map(|status| status.server)
}

/// Run on a fenced old primary's host: stop it, rewind it onto the current primary's timeline
/// with `pg_rewind` (or, when the WAL that needs is gone, replace it with a fresh copy from
/// `pg_basebackup`), and start it as a replica of the current primary. Its `postgresql.conf`,
/// `pg_hba.conf` and `pg_ident.conf` are kept. `tenants:cluster:agent` does this by itself.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:cluster:rejoin")]
pub struct ClusterRejoin {
    /// The old primary's data directory.
    #[arg(long)]
    data_dir: std::path::PathBuf,
    /// Where `pg_ctl`, `pg_rewind` and `pg_basebackup` are (default: `PATH`).
    #[arg(long)]
    bindir: Option<std::path::PathBuf>,
    /// The primary to follow, as `host:port` (default: the elected primary).
    #[arg(long)]
    source: Option<String>,
    /// The server log file (default: `<data-dir>-rejoin.log` next to the data directory).
    #[arg(long)]
    log: Option<std::path::PathBuf>,
    /// `auto` (default) rewinds with `pg_rewind` and takes a fresh copy with `pg_basebackup`
    /// when that can't work (the WAL it needs is gone); `rewind` or `clone` force one.
    #[arg(long, value_enum, default_value = "auto")]
    method: RejoinMethod,
}

#[laravel::console::command]
impl ClusterRejoin {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let cluster = tenancy.replicas().cluster();
        cluster.configure(&tenancy);
        let source = match self.source {
            Some(source) => crate::cluster::normalize(&source, 5432),
            None => match answering_primary(&tenancy).await {
                Some(primary) => primary,
                None => {
                    console.error("No primary answered; pass --source.");
                    return Ok(1);
                }
            },
        };
        let local = crate::cluster::LocalServer {
            data_dir: self.data_dir,
            bindir: self.bindir,
            log: self.log,
        };
        match cluster.rejoin(&local, &source, self.method.into()) {
            Ok(steps) => {
                for step in steps {
                    console.line(step);
                }
                console.line(format!(
                    "Rejoined as a replica of {source}. It serves reads once it streams and has caught up."
                ));
                Ok(0)
            }
            Err(error) => {
                console.error(error);
                Ok(1)
            }
        }
    }
}

/// Keep this host's PostgreSQL server in the cluster, unattended. Run it on every database host
/// (as a service, with the app's environment). Every interval it checks the cluster and:
///
/// - rejoins this server as a replica when it is a fenced old primary (`pg_rewind`, or a fresh
///   copy when the WAL is gone);
/// - starts it when it is stopped: as a replica if it was one, as the primary if it is still the
///   elected primary and no other primary answers, or rejoined when another server took over;
/// - restarts it when it is a replica with settings waiting for a restart.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:cluster:agent")]
pub struct ClusterAgent {
    /// This server, as `host:port`, as the cluster lists it.
    #[arg(long)]
    server: String,
    /// Its data directory.
    #[arg(long)]
    data_dir: std::path::PathBuf,
    /// Where `pg_ctl`, `pg_rewind` and `pg_basebackup` are (default: `PATH`).
    #[arg(long)]
    bindir: Option<std::path::PathBuf>,
    /// The server log file used when it is started (default: next to the data directory).
    #[arg(long)]
    log: Option<std::path::PathBuf>,
    /// Seconds between passes.
    #[arg(long, default_value_t = 5.0)]
    interval: f64,
    /// Run one pass and exit.
    #[arg(long)]
    once: bool,
}

#[laravel::console::command]
impl ClusterAgent {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let cluster = tenancy.replicas().cluster();
        cluster.configure(&tenancy);
        let server = crate::cluster::normalize(&self.server, 5432);
        if !cluster.is_member(&server) {
            console.error(format!(
                "{server} isn't one of the cluster's servers ({}).",
                cluster.members().join(", ")
            ));
            return Ok(1);
        }
        let local = crate::cluster::LocalServer {
            data_dir: self.data_dir,
            bindir: self.bindir,
            log: self.log,
        };
        let interval = std::time::Duration::from_secs_f64(self.interval.max(0.5));
        let mut failed = false;
        loop {
            tenancy.replicas().check().await;
            match cluster.tend(&local, &server) {
                Ok(Some(done)) => console.line(done),
                Ok(None) => {}
                Err(error) => {
                    failed = true;
                    console.error(error);
                }
            }
            if self.once {
                return Ok(u8::from(failed));
            }
            failed = false;
            tokio::time::sleep(interval).await;
        }
    }
}

/// Prepare every server for failover, once, with a superuser as the cluster role: turn on what
/// rewinding and fast failover need, and optionally create a dedicated failover role. Lists the
/// settings that only take effect after a restart.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:cluster:setup")]
pub struct ClusterSetup {
    /// Create (or update) this login role with exactly the rights failover needs.
    #[arg(long)]
    create_role: Option<String>,
    /// Its password (or set `TENANCY_SETUP_ROLE_PASSWORD`).
    #[arg(long)]
    role_password: Option<String>,
}

#[laravel::console::command]
impl ClusterSetup {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        let tenancy = tenancy().await?;
        let cluster = tenancy.replicas().cluster();
        cluster.configure(&tenancy);
        if cluster.members().is_empty() {
            console.error("There is no cluster: the template connection isn't PostgreSQL on TCP.");
            return Ok(1);
        }
        let report = cluster.setup().await;
        let mut failed = false;
        let rows: Vec<[String; 3]> = report
            .into_iter()
            .map(|(server, outcome)| match outcome {
                Ok(pending) => [
                    server,
                    "done".to_owned(),
                    if pending.is_empty() {
                        String::new()
                    } else {
                        format!("restart to apply: {}", pending.join(", "))
                    },
                ],
                Err(error) => {
                    failed = true;
                    [server, "failed".to_owned(), error]
                }
            })
            .collect();
        console.table(["Server", "Settings", "Note"], rows);
        if let Some(role) = &self.create_role {
            let password = self
                .role_password
                .clone()
                .or_else(|| std::env::var("TENANCY_SETUP_ROLE_PASSWORD").ok())
                .filter(|password| !password.is_empty());
            let Some(password) = &password else {
                console
                    .error("--create-role needs --role-password (or TENANCY_SETUP_ROLE_PASSWORD).");
                return Ok(1);
            };
            match cluster.create_role(role, password).await {
                Ok(()) => console.line(format!(
                    "Role {role} is ready. Allow it replication connections in pg_hba.conf on every server, \
                     then set TENANCY_CLUSTER_USERNAME={role} and TENANCY_CLUSTER_PASSWORD."
                )),
                Err(error) => {
                    failed = true;
                    console.error(error);
                }
            }
        }
        console.line(
            "Replicas with settings waiting for a restart are restarted by tenants:cluster:agent; \
             restart the primary in a quiet moment (or switch over, restart, and switch back).",
        );
        Ok(u8::from(failed))
    }
}
