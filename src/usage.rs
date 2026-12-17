//! How much a tenant uses, and quotas on it.
//!
//! [`measure`] reports a tenant's database size and, when asked, its files:
//!
//! | Isolation | Database size |
//! | --- | --- |
//! | Database per tenant (and dedicated hybrid tenants) | `pg_database_size`, MySQL table and index sizes, or the SQLite file with its WAL |
//! | Schema per tenant | the total size of the schema's relations |
//! | RLS, shared hybrid tenants | unknown (`None`): the rows share tables with other tenants |
//!
//! Files are counted on the tenant's disk: a walk of its local directory, or a listing of its
//! bucket or prefix plus one size lookup per object (bounded concurrency, so opt in for large
//! buckets).
//!
//! A [`Quota`] comes from the tenant's `tenancy_quota` data (`{"database_bytes": ..,
//! "storage_bytes": ..}`) or is built in code; [`Quota::check`] says what is over. The package
//! doesn't enforce quotas by itself: call it where you accept uploads or writes, or from a
//! scheduled job, and decide what "over" means for your product.

use std::path::Path;

use futures::StreamExt as _;
use serde::{Deserialize, Serialize};

use crate::bootstrap::database::{self, Dialect};
use crate::config::Isolation;
use crate::error::Result;
use crate::model::Tenant;
use crate::storage::{StorageTarget, TenantDisk};
use crate::tenancy::Tenancy;

/// The tenant data key holding its [`Quota`].
pub const QUOTA_KEY: &str = "tenancy_quota";

/// What a tenant uses.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Usage {
    /// The tenant.
    pub tenant: String,
    /// Its database (or schema) size in bytes; `None` when its rows share tables with others.
    pub database_bytes: Option<u64>,
    /// The size of its files in bytes, when files were measured.
    pub storage_bytes: Option<u64>,
    /// How many files it has, when files were measured.
    pub files: Option<u64>,
}

/// Limits on a tenant's usage. A limit left `None` is unlimited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Quota {
    /// The most bytes its database (or schema) may take.
    pub database_bytes: Option<u64>,
    /// The most bytes its files may take.
    pub storage_bytes: Option<u64>,
}

/// One limit a tenant is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Exceeded {
    /// `database` or `storage`.
    pub resource: &'static str,
    /// What it uses.
    pub used: u64,
    /// Its limit.
    pub limit: u64,
}

impl Quota {
    /// No limits.
    #[must_use]
    pub fn unlimited() -> Self {
        Self::default()
    }

    /// Limit the database size.
    #[must_use]
    pub fn database_bytes(mut self, limit: u64) -> Self {
        self.database_bytes = Some(limit);
        self
    }

    /// Limit the size of the tenant's files.
    #[must_use]
    pub fn storage_bytes(mut self, limit: u64) -> Self {
        self.storage_bytes = Some(limit);
        self
    }

    /// The quota in `tenant`'s data (`tenancy_quota`), or unlimited.
    #[must_use]
    pub fn of(tenant: &Tenant) -> Self {
        tenant.get(QUOTA_KEY).unwrap_or_default()
    }

    /// Store this quota in `tenant`'s data; persist it with the store.
    pub fn apply_to(&self, tenant: &mut Tenant) {
        tenant.set(QUOTA_KEY, self);
    }

    /// The limits `usage` is over. A measurement that wasn't taken is never over.
    #[must_use]
    pub fn check(&self, usage: &Usage) -> Vec<Exceeded> {
        [
            ("database", usage.database_bytes, self.database_bytes),
            ("storage", usage.storage_bytes, self.storage_bytes),
        ]
        .into_iter()
        .filter_map(|(resource, used, limit)| match (used, limit) {
            (Some(used), Some(limit)) if used > limit => Some(Exceeded {
                resource,
                used,
                limit,
            }),
            _ => None,
        })
        .collect()
    }
}

/// Measure `tenant`'s database and, with `files`, its files.
///
/// # Errors
///
/// Fails when the database or the disk can't be reached.
pub async fn measure(tenancy: &Tenancy, tenant: &Tenant, files: bool) -> Result<Usage> {
    let mut usage = Usage {
        tenant: tenant.id.to_string(),
        database_bytes: database_bytes(tenancy, tenant).await?,
        ..Usage::default()
    };
    if files {
        let disk = TenantDisk::for_tenant(tenancy, tenant)?;
        let (count, bytes) = storage(&disk).await?;
        usage.files = Some(count);
        usage.storage_bytes = Some(bytes);
    }
    Ok(usage)
}

async fn database_bytes(tenancy: &Tenancy, tenant: &Tenant) -> Result<Option<u64>> {
    let dedicated = match tenancy.config().database.isolation {
        Isolation::Database => true,
        Isolation::Hybrid => !tenancy.is_shared_tenant(tenant),
        Isolation::Schema => false,
        _ => return Ok(None),
    };
    let template = database::template_config(tenancy, None)?;
    let dialect = database::dialect(&template)?;
    if dialect == Dialect::Sqlite {
        if !dedicated {
            return Ok(None);
        }
        return Ok(Some(sqlite_bytes(&sqlite_file(tenancy, tenant)?)));
    }
    let sql = if dedicated {
        let name = database::database_name(tenancy, tenant)?;
        match dialect {
            Dialect::Postgres => format!(
                "SELECT pg_database_size({})::bigint AS bytes",
                crate::cluster::literal(&name)
            ),
            _ => format!(
                "SELECT CAST(COALESCE(SUM(data_length + index_length), 0) AS SIGNED) AS bytes \
                 FROM information_schema.tables WHERE table_schema = {}",
                crate::cluster::literal(&name)
            ),
        }
    } else {
        let schema = database::schema_name(tenancy, tenant)?;
        format!(
            "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint AS bytes \
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = {} AND c.relkind IN ('r', 'p', 'm')",
            crate::cluster::literal(&schema)
        )
    };
    // Measured from the server's maintenance side, so a dropped tenant database reads as missing
    // rather than opening a pool to it.
    let mut config = template;
    config.max_connections = 1;
    config.read = None;
    config.init_sql = Vec::new();
    let connection = laravel::db::manager().connect(config)?;
    let row = connection
        .query(crate::sql::trusted(sql))
        .select_one()
        .await;
    connection.close().await;
    let bytes = row?
        .map(|row| row.try_get::<Option<i64>>("bytes"))
        .transpose()?
        .flatten()
        .unwrap_or(0);
    Ok(Some(u64::try_from(bytes).unwrap_or(0)))
}

fn sqlite_file(tenancy: &Tenancy, tenant: &Tenant) -> Result<std::path::PathBuf> {
    let config = database::database_connection_config(tenancy, tenant, None)?;
    Ok(match config.source {
        laravel::config::database::Source::Url(url) => {
            let path = url.trim_start_matches("sqlite:").trim_start_matches("//");
            std::path::PathBuf::from(path.split('?').next().unwrap_or(path))
        }
        #[cfg(feature = "sqlite")]
        laravel::config::database::Source::Sqlite(options) => options.filename,
        #[allow(unreachable_patterns)]
        _ => std::path::PathBuf::new(),
    })
}

/// The file plus its WAL: committed rows can live in the WAL until a checkpoint.
fn sqlite_bytes(path: &Path) -> u64 {
    ["", "-wal"]
        .iter()
        .map(|suffix| {
            let mut file = path.as_os_str().to_owned();
            file.push(suffix);
            std::fs::metadata(std::path::PathBuf::from(file)).map_or(0, |meta| meta.len())
        })
        .sum()
}

async fn storage(disk: &TenantDisk) -> Result<(u64, u64)> {
    if let StorageTarget::LocalRoot(root) = disk.target() {
        let root = root.clone();
        return tokio::task::spawn_blocking(move || walk(&root))
            .await
            .map_err(|error| crate::error::TenancyError::Config(error.to_string()).into());
    }
    let files = disk.all_files("").await?;
    let count = files.len() as u64;
    let sizes = futures::stream::iter(files)
        .map(|file| async move { disk.raw().size(&disk.path(&file)?).await })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    let mut bytes = 0u64;
    for size in sizes {
        bytes = bytes.saturating_add(size?);
    }
    Ok((count, bytes))
}

/// Files and bytes under `root`, without following symlinks; missing is empty.
fn walk(root: &Path) -> (u64, u64) {
    let mut pending = vec![root.to_path_buf()];
    let (mut files, mut bytes) = (0u64, 0u64);
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                pending.push(entry.path());
            } else if meta.is_file() {
                files += 1;
                bytes = bytes.saturating_add(meta.len());
            }
        }
    }
    (files, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotas_report_only_what_is_over() {
        let usage = Usage {
            tenant: "1".into(),
            database_bytes: Some(2_000),
            storage_bytes: None,
            files: None,
        };
        let quota = Quota::unlimited().database_bytes(1_000).storage_bytes(10);
        assert_eq!(
            quota.check(&usage),
            [Exceeded {
                resource: "database",
                used: 2_000,
                limit: 1_000
            }]
        );
        assert!(Quota::unlimited().check(&usage).is_empty());
        assert!(
            Quota::unlimited()
                .database_bytes(2_000)
                .check(&usage)
                .is_empty()
        );
    }

    #[test]
    fn quotas_round_trip_through_tenant_data() {
        let mut tenant = Tenant::new(1);
        assert_eq!(Quota::of(&tenant), Quota::unlimited());
        let quota = Quota::unlimited().storage_bytes(5_000_000);
        quota.apply_to(&mut tenant);
        assert_eq!(Quota::of(&tenant), quota);
    }

    #[test]
    fn local_walks_count_nested_files() {
        let root = std::env::temp_dir().join(format!("lrt_usage_walk_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::fs::write(root.join("x"), b"12345").unwrap();
        std::fs::write(root.join("a/b/y"), b"123").unwrap();
        assert_eq!(walk(&root), (2, 8));
        assert_eq!(walk(&root.join("missing")), (0, 0));
        std::fs::remove_dir_all(&root).unwrap();
    }
}
