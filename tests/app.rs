//! Application-level tests that need no database: cache, storage, overrides, spawn.

use std::sync::Arc;
use std::time::Duration;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use tenancy::bootstrap::{ConfigOverrides, Overrides};
use tenancy::storage::{Storage, StorageTarget};
use tenancy::{Tenancy, TenancyServiceProvider, Tenant, TenantId};

fn configure() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("CACHE_STORE", "memory"),
            ("QUEUE_CONNECTION", "sync"),
            ("SESSION_DRIVER", "memory"),
            ("TENANCY_STORAGE_ROOT", "target/tenancy-test-storage"),
        ])
        .with_providers(|providers| {
            providers.add(
                TenancyServiceProvider::new()
                    .without_migrations()
                    .bootstrappers(|builder| {
                        builder
                            .bootstrapper(ConfigOverrides::new().map_data("mail.from", "mail_from"))
                            .bootstrapper(Storage)
                    }),
            );
        })
}

#[tokio::test(flavor = "multi_thread")]
async fn tenant_cache_is_isolated_and_flush_is_scoped() {
    let app = configure().create();
    app.scope(async || {
        let tenancy = Tenancy::current_instance().await.unwrap();
        let (acme, globex) = (Arc::new(Tenant::new(1)), Arc::new(Tenant::new(2)));
        let cache = tenancy::cache::tenant().unwrap();
        let ttl = Duration::from_secs(60);

        tenancy
            .run(acme.clone(), cache.put("greeting", "hi acme", ttl))
            .await
            .unwrap()
            .unwrap();
        tenancy
            .run(globex.clone(), cache.put("greeting", "hi globex", ttl))
            .await
            .unwrap()
            .unwrap();
        cache.put("greeting", "hi central", ttl).await.unwrap();

        let read = |tenant: Option<Arc<Tenant>>| {
            let tenancy = tenancy.clone();
            let cache = cache.clone();
            async move {
                match tenant {
                    Some(tenant) => tenancy
                        .run(tenant, cache.get::<String>("greeting"))
                        .await
                        .unwrap()
                        .unwrap(),
                    None => cache.get::<String>("greeting").await.unwrap(),
                }
            }
        };
        assert_eq!(read(Some(acme.clone())).await.as_deref(), Some("hi acme"));
        assert_eq!(
            read(Some(globex.clone())).await.as_deref(),
            Some("hi globex")
        );
        assert_eq!(read(None).await.as_deref(), Some("hi central"));

        // Counters are namespaced too.
        tenancy
            .run(acme.clone(), cache.increment_or_add("hits", 1, ttl))
            .await
            .unwrap()
            .unwrap();
        let hits = tenancy
            .run(globex.clone(), cache.get::<i64>("hits"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hits, None);

        // Flushing inside a tenant only invalidates that tenant.
        tenancy
            .run(acme.clone(), cache.flush())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read(Some(acme.clone())).await, None);
        assert_eq!(
            read(Some(globex.clone())).await.as_deref(),
            Some("hi globex")
        );
        assert_eq!(read(None).await.as_deref(), Some("hi central"));

        // Bumping another tenant's version from central context.
        tenancy::cache::bump_version(Some(&TenantId::Int(2)))
            .await
            .unwrap();
        assert_eq!(read(Some(globex.clone())).await, None);

        // The central store is never namespaced.
        let central = tenancy::cache::central().unwrap();
        tenancy
            .run(acme.clone(), central.put("platform", "shared", ttl))
            .await
            .unwrap()
            .unwrap();
        let shared = tenancy
            .run(globex.clone(), central.get::<String>("platform"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(shared.as_deref(), Some("shared"));

        // Locks are per tenant, and owned.
        let lock = |tenant: Arc<Tenant>| {
            let tenancy = tenancy.clone();
            let cache = cache.clone();
            async move {
                tenancy
                    .run(tenant, async move {
                        let first = cache.lock("job", Duration::from_secs(10));
                        let acquired = first.acquire().await.unwrap();
                        let second = cache
                            .lock("job", Duration::from_secs(10))
                            .acquire()
                            .await
                            .unwrap();
                        let released = first.release().await.unwrap();
                        (acquired, second, released)
                    })
                    .await
                    .unwrap()
            }
        };
        assert_eq!(lock(acme.clone()).await, (true, false, true));
        assert_eq!(lock(globex.clone()).await, (true, false, true));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_and_overrides_follow_the_scope() {
    let app = configure().create();
    app.scope(async || {
        let tenancy = Tenancy::current_instance().await.unwrap();
        let acme = Tenant::new(901).with("mail_from", "acme@example.com").with("timezone", "Africa/Cairo");
        let globex = Tenant::new(902);

        tenancy
            .run(acme.clone(), async {
                let disk = tenancy::storage::disk().unwrap();
                assert!(matches!(disk.target(), StorageTarget::LocalRoot(root) if root.ends_with("target/tenancy-test-storage/901")));
                disk.put("report.txt", "acme").await.unwrap();
                let overrides = tenancy::scoped::<Overrides>().unwrap();
                assert_eq!(overrides.get::<String>("mail.from").as_deref(), Some("acme@example.com"));
                assert_eq!(tenancy::overrides::<String>("mail.from").as_deref(), Some("acme@example.com"));
                assert_eq!(overrides.get::<String>("timezone").as_deref(), Some("Africa/Cairo"));
            })
            .await
            .unwrap();

        tenancy
            .run(globex.clone(), async {
                let disk = tenancy::storage::disk().unwrap();
                assert!(!disk.exists("report.txt").await.unwrap(), "never sees another tenant's files");
                assert!(disk.put("../901/report.txt", "x").await.is_err());
                assert!(tenancy::overrides::<String>("mail.from").is_none());
            })
            .await
            .unwrap();

        // Outside a scope there is no disk and no overrides, never the previous tenant's.
        assert!(tenancy::storage::disk().is_err());
        assert!(tenancy::scoped::<Overrides>().is_none());

        for tenant in [&acme, &globex] {
            tenancy::storage::TenantDisk::for_tenant(&tenancy, tenant).unwrap().delete_everything().await.unwrap();
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn spawn_carries_the_tenant_and_tokio_spawn_does_not() {
    let app = configure().create();
    app.scope(async || {
        let tenancy = Tenancy::current_instance().await.unwrap();
        let (carried, lost) = tenancy
            .run(Tenant::new(5), async {
                let carried = tenancy::spawn(async { tenancy::current_id() })
                    .await
                    .unwrap();
                let lost = tokio::spawn(async { tenancy::current_id() }).await.unwrap();
                (carried, lost)
            })
            .await
            .unwrap();
        assert_eq!(carried, Some(TenantId::Int(5)));
        assert_eq!(lost, None);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_cannot_claim_a_shared_or_central_bucket() {
    use laravel::config::filesystems::{DiskConfig, Filesystems, S3Disk};

    let app = configure()
        .with_envs([
            ("TENANCY_S3_DISK", "tenants_s3"),
            ("TENANCY_CENTRAL_BUCKET", "central-bucket"),
        ])
        .with_config(|config, _| {
            let disks = &mut config.section_mut::<Filesystems>().disks;
            disks.insert(
                "tenants_s3".into(),
                DiskConfig::S3(S3Disk::new("tenant-files", "us-east-1")),
            );
            disks.insert(
                "uploads".into(),
                DiskConfig::S3(S3Disk::new("app-uploads", "us-east-1")),
            );
        })
        .create();
    app.scope(async || {
        let tenancy = Tenancy::current_instance().await.unwrap();
        let target = |tenant: Tenant| tenancy::storage::target(&tenancy, &tenant);
        let with_bucket = |bucket: &str| {
            Tenant::new(3).with("tenancy_storage", serde_json::json!({ "bucket": bucket }))
        };

        assert_eq!(
            target(Tenant::new(3)).unwrap(),
            StorageTarget::SharedBucket {
                bucket: "tenant-files".into(),
                prefix: "tenants/3".into()
            }
        );
        assert_eq!(
            target(with_bucket("acme-own")).unwrap(),
            StorageTarget::OwnBucket("acme-own".into())
        );
        // The shared tenant bucket, another disk's bucket and the central bucket are refused, so a
        // tenant can never read or purge them unprefixed.
        assert!(target(with_bucket("tenant-files")).is_err());
        assert!(target(with_bucket("app-uploads")).is_err());
        assert!(target(with_bucket("central-bucket")).is_err());
    })
    .await;
}
