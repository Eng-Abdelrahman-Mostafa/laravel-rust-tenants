//! Per-tenant file storage.
//!
//! The [`Storage`] bootstrapper gives each tenant scope a [`TenantDisk`]:
//!
//! - **Local** (default): a directory of its own, `<base path>/<local_root>/<id>`.
//! - **S3, shared bucket** (`TenancyConfig::storage.s3_disk`): the template disk's bucket, with
//!   every path under `tenants/<id>/` (below the template disk's own `prefix`, if it has one).
//!   [`TenantDisk`] applies the tenant prefix itself; use its methods, not the raw disk.
//! - **S3, own bucket**: when the tenant's data has `tenancy_storage.bucket`, that bucket.
//!
//! [`disk`] fails outside a tenant scope instead of falling back to some other disk, so code can't
//! silently write into the central disk or into the previous tenant's.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt as _;
use laravel::config::filesystems::{DiskConfig, Filesystems, LocalDisk};
use laravel::storage::{Bytes, Contents, Disk};

use crate::bootstrap::{Bootstrapper, Scope};
use crate::error::{Result, TenancyError};
use crate::model::{Tenant, keys};
use crate::tenancy::Tenancy;

/// Where a tenant's files live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageTarget {
    /// A local directory owned by the tenant.
    LocalRoot(PathBuf),
    /// A prefix in a bucket shared by tenants.
    SharedBucket {
        /// The bucket.
        bucket: String,
        /// The tenant's prefix, without a trailing slash.
        prefix: String,
    },
    /// A bucket of the tenant's own.
    OwnBucket(String),
}

/// Where `tenant`'s files live.
///
/// # Errors
///
/// Fails when the configured S3 template disk is missing or isn't S3.
pub fn target(tenancy: &Tenancy, tenant: &Tenant) -> Result<StorageTarget> {
    let settings = &tenancy.config().storage;
    let fragment = tenant.id.as_identifier_fragment();
    let Some(template) = settings.s3_disk.as_deref() else {
        let base = laravel::config().app.base_path.clone();
        return Ok(StorageTarget::LocalRoot(
            base.join(&settings.local_root).join(fragment),
        ));
    };
    let s3 = s3_template(template)?;
    let own_bucket = tenant
        .data
        .get(keys::STORAGE)
        .and_then(|storage| storage.get("bucket"))
        .and_then(|bucket| bucket.as_str())
        .filter(|bucket| !bucket.is_empty());
    Ok(match own_bucket {
        Some(bucket) => {
            if let Some(reason) = reserved_bucket(tenancy, bucket) {
                return Err(TenancyError::Refused(format!(
                    "tenant {} names the bucket `{bucket}` as its own, but {reason}",
                    tenant.id
                ))
                .into());
            }
            StorageTarget::OwnBucket(bucket.to_owned())
        }
        None => StorageTarget::SharedBucket {
            bucket: s3,
            prefix: format!("{}/{fragment}", settings.shared_prefix.trim_matches('/')),
        },
    })
}

/// Why `bucket` can't be a tenant's own bucket: it is the central bucket, or the bucket of a
/// configured disk (including the shared tenant bucket). `None` when it is free.
#[must_use]
pub fn reserved_bucket(tenancy: &Tenancy, bucket: &str) -> Option<String> {
    if tenancy.config().storage.central_bucket.as_deref() == Some(bucket) {
        return Some("it is the central bucket".into());
    }
    laravel::config()
        .section::<Filesystems>()
        .disks
        .iter()
        .find_map(|(name, disk)| match disk {
            DiskConfig::S3(s3) if s3.bucket == bucket => {
                Some(format!("it is the bucket of the `{name}` disk"))
            }
            _ => None,
        })
}

fn s3_template(name: &str) -> Result<String> {
    match laravel::config().section::<Filesystems>().disks.get(name) {
        Some(DiskConfig::S3(s3)) => Ok(s3.bucket.clone()),
        Some(_) => Err(TenancyError::Config(format!(
            "the tenant storage disk `{name}` isn't an S3 disk"
        ))
        .into()),
        None => Err(TenancyError::Config(format!(
            "the tenant storage disk `{name}` isn't defined"
        ))
        .into()),
    }
}

/// Build the disk for a target.
///
/// # Errors
///
/// Fails when the disk can't be built.
pub fn build(tenancy: &Tenancy, target: &StorageTarget) -> Result<Disk> {
    match target {
        StorageTarget::LocalRoot(root) => laravel::storage::build(LocalDisk::new(root.clone())),
        StorageTarget::SharedBucket { bucket, .. } | StorageTarget::OwnBucket(bucket) => {
            let template = tenancy.config().storage.s3_disk.clone().unwrap_or_default();
            match laravel::config()
                .section::<Filesystems>()
                .disks
                .get(&template)
            {
                Some(DiskConfig::S3(s3)) => {
                    let mut s3 = s3.clone();
                    s3.bucket.clone_from(bucket);
                    // A shared bucket keeps the template's prefix, so tenant prefixes nest under
                    // it; a tenant's own bucket is used from its root.
                    if matches!(target, StorageTarget::OwnBucket(_)) {
                        s3.prefix.clear();
                    }
                    laravel::storage::build(s3)
                }
                _ => Err(TenancyError::Config(format!(
                    "the tenant storage disk `{template}` isn't an S3 disk"
                ))
                .into()),
            }
        }
    }
}

/// A tenant's disk. Every path is relative to the tenant's root or prefix.
#[derive(Debug, Clone)]
pub struct TenantDisk {
    disk: Disk,
    prefix: String,
    target: StorageTarget,
}

impl TenantDisk {
    /// Build the disk of `tenant`.
    ///
    /// # Errors
    ///
    /// Fails when the disk can't be built.
    pub fn for_tenant(tenancy: &Tenancy, tenant: &Tenant) -> Result<Self> {
        let target = target(tenancy, tenant)?;
        let disk = build(tenancy, &target)?;
        let prefix = match &target {
            StorageTarget::SharedBucket { prefix, .. } => prefix.clone(),
            StorageTarget::LocalRoot(_) | StorageTarget::OwnBucket(_) => String::new(),
        };
        Ok(Self {
            disk,
            prefix,
            target,
        })
    }

    /// Where the files live.
    #[must_use]
    pub fn target(&self) -> &StorageTarget {
        &self.target
    }

    /// The full path of a tenant-relative path on the underlying disk.
    ///
    /// # Errors
    ///
    /// Rejects paths that try to leave the tenant's root (`..`).
    pub fn path(&self, path: &str) -> Result<String> {
        join_prefix(&self.prefix, path)
    }

    /// The underlying disk. Paths on it are **not** prefixed; prefer the methods on `TenantDisk`.
    #[must_use]
    pub fn raw(&self) -> &Disk {
        &self.disk
    }

    /// Write a file.
    ///
    /// # Errors
    ///
    /// Fails when the path is invalid or the write fails.
    pub async fn put(&self, path: &str, contents: impl Contents) -> Result<()> {
        self.disk.put(&self.path(path)?, contents).await
    }

    /// Read a file.
    ///
    /// # Errors
    ///
    /// Fails when the file is missing or unreadable.
    pub async fn get(&self, path: &str) -> Result<Bytes> {
        self.disk.get(&self.path(path)?).await
    }

    /// Whether a file exists.
    ///
    /// # Errors
    ///
    /// Fails when the disk can't be read.
    pub async fn exists(&self, path: &str) -> Result<bool> {
        self.disk.exists(&self.path(path)?).await
    }

    /// Delete a file.
    ///
    /// # Errors
    ///
    /// Fails when the delete fails.
    pub async fn delete(&self, path: &str) -> Result<()> {
        self.disk.delete(&self.path(path)?).await
    }

    /// Every file below `path`, tenant-relative.
    ///
    /// # Errors
    ///
    /// Fails when the listing fails.
    pub async fn all_files(&self, path: &str) -> Result<Vec<String>> {
        let full = self.path(path)?;
        let mut files = Vec::new();
        let mut stream = self.disk.all_files(&full);
        while let Some(file) = stream.next().await {
            let file = file?;
            let relative = match file.strip_prefix(&self.prefix) {
                Some(rest) if !self.prefix.is_empty() => rest.trim_start_matches('/').to_owned(),
                _ => file,
            };
            files.push(relative);
        }
        Ok(files)
    }

    /// Delete every file of the tenant. For a local root the directory itself is removed; in a
    /// bucket, only objects under the tenant's prefix (or, for its own bucket, every object).
    ///
    /// # Errors
    ///
    /// Fails when a delete fails.
    pub async fn delete_everything(&self) -> Result<usize> {
        if let StorageTarget::LocalRoot(root) = &self.target {
            let count = self
                .all_files("")
                .await
                .map(|files| files.len())
                .unwrap_or(0);
            if root.exists() {
                std::fs::remove_dir_all(root).map_err(laravel::Error::from)?;
            }
            return Ok(count);
        }
        let files = self.all_files("").await?;
        for file in &files {
            self.delete(file).await?;
        }
        Ok(files.len())
    }
}

fn join_prefix(prefix: &str, path: &str) -> Result<String> {
    let relative = path.trim_start_matches('/');
    if relative.split('/').any(|segment| segment == "..") {
        return Err(TenancyError::Refused(format!("`{path}` leaves the tenant's storage")).into());
    }
    Ok(if prefix.is_empty() {
        relative.to_owned()
    } else if relative.is_empty() {
        prefix.to_owned()
    } else {
        format!("{prefix}/{relative}")
    })
}

/// Puts the tenant's [`TenantDisk`] in the scope.
#[derive(Debug, Clone, Copy, Default)]
pub struct Storage;

#[async_trait]
impl Bootstrapper for Storage {
    fn name(&self) -> &'static str {
        "storage"
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()> {
        let disk = TenantDisk::for_tenant(scope.tenancy(), tenant)?;
        scope.insert(disk);
        Ok(())
    }
}

/// The current tenant's disk.
///
/// # Errors
///
/// Fails outside a tenant scope, or when the [`Storage`] bootstrapper isn't registered. It never
/// falls back to the default disk.
pub fn disk() -> Result<Arc<TenantDisk>> {
    crate::context::scoped::<TenantDisk>().ok_or_else(|| {
        TenancyError::Refused(
            "no tenant disk: not inside a tenant scope, or the Storage bootstrapper isn't registered".into(),
        )
        .into()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_paths_that_leave_the_root() {
        assert_eq!(
            join_prefix("tenants/1", "a/b.txt").unwrap(),
            "tenants/1/a/b.txt"
        );
        assert_eq!(join_prefix("tenants/1", "/a").unwrap(), "tenants/1/a");
        assert_eq!(join_prefix("tenants/1", "").unwrap(), "tenants/1");
        assert_eq!(join_prefix("", "a").unwrap(), "a");
        assert!(join_prefix("tenants/1", "../2/secret").is_err());
        assert!(join_prefix("tenants/1", "a/../../2").is_err());
    }

    #[test]
    fn disk_fails_closed_outside_a_scope() {
        assert!(disk().is_err());
    }
}
