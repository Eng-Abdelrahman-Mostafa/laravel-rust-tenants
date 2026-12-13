//! Test helpers: per-run database names, cleanup of leftovers from crashed runs, a central-only
//! fresh migrate, and [`with_test_tenant`].
//!
//! Every database a test run creates is named `lrt_<...>_<run id>`, where the run id is
//! `<pid>x<random>`. Parallel runs (several `cargo test` processes, or CI shards) never share
//! a database, and [`cleanup_leftovers`] drops only databases whose name matches that exact
//! pattern **and** whose process is gone. Databases of other applications, including ones that
//! start with `tenant`, are never touched.

use std::future::Future;
use std::sync::{Arc, OnceLock};

use crate::config::TenancyConfig;
use crate::error::{Result, TenancyError};
use crate::id::{IdKind, TenantId};
use crate::model::Tenant;
use crate::provision::Provisioner;
use crate::tenancy::Tenancy;

/// The prefix of every database the harness creates.
pub const PREFIX: &str = "lrt_";

/// This process's run id, `<pid>x<6 random base-36 chars>`.
pub fn run_id() -> &'static str {
    static RUN: OnceLock<String> = OnceLock::new();
    RUN.get_or_init(|| {
        const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let random: String = (0..6)
            .map(|_| ALPHABET[rand::random_range(0..ALPHABET.len())] as char)
            .collect();
        format!("{}x{random}", std::process::id())
    })
}

/// The suffix this run appends to tenant database names: `_<run id>`.
#[must_use]
pub fn database_suffix() -> String {
    format!("_{}", run_id())
}

/// A database name for this run: `lrt_<label>_<run id>`.
///
/// # Panics
///
/// Panics when the label isn't a valid identifier fragment.
#[must_use]
pub fn database_name(label: &str) -> String {
    let name = format!("{PREFIX}{label}{}", database_suffix());
    crate::sql::validate_identifier(&name).expect("invalid test database label");
    name
}

/// Point tenant database and schema names at this run and test: `lrt_t<id>_<label>_<run id>`.
///
/// Give every test that provisions tenants its own `label` so tests running in parallel in one
/// process never pick the same database name (big-integer ids restart at 1 in each central
/// database).
///
/// # Panics
///
/// Panics when the label isn't made of ASCII letters, digits and `_`.
pub fn configure(config: &mut TenancyConfig, label: &str) {
    assert!(
        !label.is_empty() && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
        "invalid test label `{label}`"
    );
    config.database.database_prefix = format!("{PREFIX}t");
    config.database.database_suffix = format!("_{label}{}", database_suffix());
    config.database.schema_prefix = format!("{PREFIX}s");
}

/// Parse the pid out of a harness database name, if the name matches the exact pattern
/// `lrt_<label>_<pid>x<6 base-36 chars>`.
#[must_use]
pub fn owner_pid(name: &str) -> Option<u32> {
    let rest = name.strip_prefix(PREFIX)?;
    let (_, run) = rest.rsplit_once('_')?;
    let (pid, random) = run.split_once('x')?;
    let valid_random = random.len() == 6
        && random
            .chars()
            .all(|c| c.is_ascii_digit() || c.is_ascii_lowercase());
    let valid_pid = !pid.is_empty() && pid.chars().all(|c| c.is_ascii_digit());
    (valid_random && valid_pid)
        .then(|| pid.parse().ok())
        .flatten()
}

fn process_alive(pid: u32) -> bool {
    if pid == std::process::id() {
        return true;
    }
    if cfg!(unix) {
        // `kill -0` fails for a live process of another user too ("Operation not permitted"):
        // that process is alive, and its databases must be kept.
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stdout(std::process::Stdio::null())
            .output()
            .is_ok_and(|output| {
                output.status.success()
                    || String::from_utf8_lossy(&output.stderr).contains("not permitted")
            })
    } else {
        // Without a portable liveness check, keep the database.
        true
    }
}

/// Drop databases left behind by test runs whose process has exited. Returns the dropped names.
///
/// # Errors
///
/// Fails on connection errors.
pub async fn cleanup_leftovers(tenancy: &Tenancy) -> Result<Vec<String>> {
    let admin = tenancy.admin();
    let mut dropped = Vec::new();
    for name in admin.databases_with_prefix(PREFIX).await? {
        if let Some(pid) = owner_pid(&name)
            && !process_alive(pid)
        {
            admin.drop_database(&name).await?;
            dropped.push(name);
        }
    }
    Ok(dropped)
}

/// Drop every table on the central connection and run `migrations` on it, without touching any
/// tenant database. Refuses unless the central database is a harness database
/// (`lrt_..._<run id>`) of this run, so it can't wipe a real database by mistake.
///
/// # Errors
///
/// Fails when refused or a migration fails.
pub async fn fresh_central(
    tenancy: &Tenancy,
    migrations: &laravel::db::Migrations,
) -> Result<usize> {
    let connection = tenancy.central_db()?;
    let config = laravel::config()
        .section::<laravel::config::database::Database>()
        .connections
        .get(&tenancy.central_connection())
        .cloned()
        .ok_or_else(|| TenancyError::Config("the central connection isn't defined".into()))?;
    let database = match &config.source {
        laravel::config::database::Source::Url(url) => url
            .split('?')
            .next()
            .and_then(|base| base.rsplit('/').next())
            .map(|name| name.strip_suffix(".sqlite").unwrap_or(name))
            .unwrap_or_default()
            .to_owned(),
        #[cfg(feature = "postgres")]
        laravel::config::database::Source::Postgres(options) => {
            options.database.clone().unwrap_or_default()
        }
        #[cfg(feature = "sqlite")]
        laravel::config::database::Source::Sqlite(options) => options
            .filename
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_default(),
        #[allow(unreachable_patterns)]
        _ => String::new(),
    };
    if !database.ends_with(&database_suffix()) || !database.starts_with(PREFIX) {
        return Err(TenancyError::Refused(format!(
            "fresh_central only runs on this test run's database (`{PREFIX}*{}`), not `{database}`",
            database_suffix()
        ))
        .into());
    }
    for table in connection.schema().tables().await? {
        connection.schema().drop_if_exists(table.name).await?;
    }
    let migrator = laravel_database::db::migrations::Migrator {
        connection,
        migrations,
    };
    tenancy.central(migrator.migrate(|_| {})).await
}

/// A fresh tenant id for tests: a random string or UUID, or `0` (database-assigned) for
/// big-integer ids.
#[must_use]
pub fn fresh_id(kind: IdKind) -> TenantId {
    match kind {
        IdKind::BigInt => TenantId::Int(0),
        IdKind::Uuid => TenantId::new_uuid(),
        IdKind::String => TenantId::Str(format!("t{}", rand::random_range(0..u32::MAX))),
    }
}

/// Provision a throwaway tenant, run `test` inside its scope, then drop its database or schema
/// and delete it, whether `test` succeeded or not. A panic in `test` still tears down (the
/// panic is re-raised afterwards).
///
/// # Errors
///
/// Fails when provisioning or teardown fails.
pub async fn with_test_tenant<F, Fut, T>(tenancy: &Tenancy, test: F) -> Result<T>
where
    F: FnOnce(Arc<Tenant>) -> Fut,
    Fut: Future<Output = T>,
{
    use futures::FutureExt as _;

    let tenant = Provisioner::new(tenancy.clone())
        .provision(Tenant::new(fresh_id(tenancy.config().id_kind)))
        .await?;
    let tenant = Arc::new(tenant);
    let outcome =
        std::panic::AssertUnwindSafe(tenancy.run(Arc::clone(&tenant), test(Arc::clone(&tenant))))
            .catch_unwind()
            .await;
    teardown(tenancy, &tenant).await?;
    match outcome {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// Drop a tenant's database or schema and delete it.
///
/// # Errors
///
/// Fails when the drop or delete fails.
pub async fn teardown(tenancy: &Tenancy, tenant: &Tenant) -> Result<()> {
    use crate::bootstrap::database;
    use crate::config::Isolation;
    let admin = tenancy.admin();
    admin.close_pools(tenant);
    match tenancy.config().database.isolation {
        // A hybrid tenant may have a database (dedicated, or a promotion that stopped half-way).
        Isolation::Database | Isolation::Hybrid => {
            admin
                .drop_database(&database::database_name(tenancy, tenant)?)
                .await?
        }
        Isolation::Schema => {
            admin
                .drop_schema(&database::schema_name(tenancy, tenant)?)
                .await?
        }
        Isolation::RowLevelSecurity | Isolation::None => {}
    }
    tenancy.store().delete(tenant).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_carry_the_run_and_parse_back() {
        let name = database_name("central");
        assert!(name.starts_with("lrt_central_"));
        assert_eq!(owner_pid(&name), Some(std::process::id()));
    }

    #[test]
    fn only_exact_harness_names_match() {
        assert_eq!(owner_pid("lrt_t1_123xabc123"), Some(123));
        assert_eq!(owner_pid("lrt_t_1_99x0a0a0a"), Some(99));
        assert_eq!(owner_pid("tenant_1"), None);
        assert_eq!(owner_pid("tafra_tenant_1_123xabc123"), None);
        assert_eq!(owner_pid("lrt_t1_123xABC123"), None);
        assert_eq!(owner_pid("lrt_t1_123xabc12"), None);
        assert_eq!(owner_pid("lrt_t1_x123abc"), None);
        assert_eq!(owner_pid("lrt_central"), None);
    }
}
