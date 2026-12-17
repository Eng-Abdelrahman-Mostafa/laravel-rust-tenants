//! Tenant storage against a real S3 server: put/get/delete under the tenant prefix, a tenant's own
//! bucket, the bucket guards, and purge.
//!
//! Needs the `s3` feature, PostgreSQL, and `TENANCY_TEST_S3_ENDPOINT`, `TENANCY_TEST_S3_KEY` and
//! `TENANCY_TEST_S3_SECRET` pointing at a throwaway server (`scripts/test-services.sh up` starts a
//! local MinIO). Buckets are named `lrt-<run id>-*` and removed at the end.

#![cfg(feature = "s3")]

mod common;

use std::process::Command;

use laravel::config::filesystems::{DiskConfig, Filesystems, S3Credentials, S3Disk};
use tenancy::provision::Provisioner;
use tenancy::storage::{Storage, StorageTarget, TenantDisk};
use tenancy::{Tenancy, Tenant};

struct Server {
    endpoint: String,
    key: String,
    secret: String,
}

fn server() -> Option<Server> {
    Some(Server {
        endpoint: common::env("TENANCY_TEST_S3_ENDPOINT")?,
        key: common::env("TENANCY_TEST_S3_KEY")?,
        secret: common::env("TENANCY_TEST_S3_SECRET")?,
    })
}

impl Server {
    /// A signed request with curl, checked from outside the code under test.
    fn curl(&self, method: &str, path: &str) -> String {
        let output = Command::new("curl")
            .args([
                "-sS",
                "-f",
                "-X",
                method,
                "--aws-sigv4",
                "aws:amz:us-east-1:s3",
                "--user",
                &format!("{}:{}", self.key, self.secret),
                &format!("{}/{path}", self.endpoint),
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{method} {path}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    fn create_bucket(&self, bucket: &str) {
        self.curl("PUT", bucket);
    }

    /// Every key in `bucket`.
    fn keys(&self, bucket: &str) -> Vec<String> {
        let xml = self.curl("GET", &format!("{bucket}?list-type=2"));
        let mut keys: Vec<String> = xml
            .split("<Key>")
            .skip(1)
            .filter_map(|rest| rest.split_once("</Key>").map(|(key, _)| key.to_owned()))
            .collect();
        keys.sort();
        keys
    }

    fn bucket_exists(&self, bucket: &str) -> bool {
        Command::new("curl")
            .args([
                "-sS",
                "-f",
                "-I",
                "--aws-sigv4",
                "aws:amz:us-east-1:s3",
                "--user",
                &format!("{}:{}", self.key, self.secret),
                &format!("{}/{bucket}", self.endpoint),
            ])
            .output()
            .is_ok_and(|output| output.status.success())
    }

    fn remove_bucket(&self, bucket: &str) {
        if !self.bucket_exists(bucket) {
            return;
        }
        for key in self.keys(bucket) {
            self.curl("DELETE", &format!("{bucket}/{key}"));
        }
        self.curl("DELETE", bucket);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tenant_files_on_a_real_s3_server() {
    let Some(server) = server() else {
        common::skip("TENANCY_TEST_S3_ENDPOINT isn't set (run scripts/test-services.sh up)");
        return;
    };
    if !common::postgres_available() {
        return;
    }
    let run = tenancy::testing::run_id();
    let shared = format!("lrt-{run}-shared");
    let own = format!("lrt-{run}-own");
    let central = format!("lrt-{run}-central");
    for bucket in [&shared, &own, &central] {
        server.create_bucket(bucket);
    }

    let disk = {
        let mut disk = S3Disk::new(shared.clone(), "us-east-1");
        disk.endpoint = Some(server.endpoint.clone());
        disk.path_style = true;
        disk.credentials = Some(S3Credentials {
            access_key: server.key.clone(),
            secret_key: server.secret.clone(),
            session_token: None,
        });
        disk
    };
    let app = common::configure("s3", |builder| {
        common::default_tenancy(builder).bootstrapper(Storage)
    })
    .with_envs([
        ("TENANCY_S3_DISK", "tenants_s3".to_owned()),
        ("TENANCY_CENTRAL_BUCKET", central.clone()),
    ])
    .with_config(move |config, _| {
        config
            .section_mut::<Filesystems>()
            .disks
            .insert("tenants_s3".into(), DiskConfig::S3(disk.clone()));
    })
    .create();

    let outcome = {
        let server = &server;
        let (shared, own, central) = (shared.clone(), own.clone(), central.clone());
        common::with_central(&app, "s3", async move |tenancy: Tenancy| {
            let provisioner = Provisioner::new(tenancy.clone());
            // Ids 1 and 10: "tenants/1" is a string prefix of "tenants/10".
            let one = provisioner.provision(Tenant::new(1)).await.unwrap();
            let ten = provisioner.provision(Tenant::new(10)).await.unwrap();
            let owner = provisioner
                .provision(
                    Tenant::new(20).with("tenancy_storage", serde_json::json!({ "bucket": own })),
                )
                .await
                .unwrap();

            // Writes through the scope's disk land under the tenant prefix.
            for (tenant, body) in [(&one, "one"), (&ten, "ten")] {
                tenancy
                    .run(tenant.clone(), async move {
                        let disk = tenancy::storage::disk().unwrap();
                        disk.put("docs/a.txt", body.to_owned()).await.unwrap();
                        disk.put("b.txt", body.to_owned()).await.unwrap();
                        assert_eq!(&disk.get("docs/a.txt").await.unwrap()[..], body.as_bytes());
                        assert!(disk.put("../escape.txt", "x").await.is_err());
                    })
                    .await
                    .unwrap();
            }
            assert_eq!(
                server.keys(&shared),
                [
                    "tenants/1/b.txt",
                    "tenants/1/docs/a.txt",
                    "tenants/10/b.txt",
                    "tenants/10/docs/a.txt",
                ]
            );

            // Each tenant sees only its own files, even though "tenants/1" prefixes "tenants/10".
            let disk_one = TenantDisk::for_tenant(&tenancy, &one).unwrap();
            let mut files = disk_one.all_files("").await.unwrap();
            files.sort();
            assert_eq!(files, ["b.txt", "docs/a.txt"]);
            disk_one.delete("b.txt").await.unwrap();
            assert!(!disk_one.exists("b.txt").await.unwrap());
            assert!(
                TenantDisk::for_tenant(&tenancy, &ten)
                    .unwrap()
                    .exists("b.txt")
                    .await
                    .unwrap()
            );

            // A tenant's own bucket is used unprefixed.
            tenancy
                .run(owner.clone(), async {
                    let disk = tenancy::storage::disk().unwrap();
                    assert_eq!(disk.target(), &StorageTarget::OwnBucket(own.clone()));
                    disk.put("report.csv", "1,2").await.unwrap();
                })
                .await
                .unwrap();
            assert_eq!(server.keys(&own), ["report.csv"]);

            // The shared and central buckets can't be claimed as a tenant's own.
            for bucket in [&shared, &central] {
                let thief = Tenant::new(30)
                    .with("tenancy_storage", serde_json::json!({ "bucket": bucket }));
                assert!(
                    TenantDisk::for_tenant(&tenancy, &thief).is_err(),
                    "{bucket}"
                );
            }
            // ...and a second tenant naming an existing tenant's bucket can't be purged with it.
            let mut twin = provisioner.provision(Tenant::new(31)).await.unwrap();
            twin.data.insert(
                "tenancy_storage".into(),
                serde_json::json!({ "bucket": own }),
            );
            tenancy.store().save(&twin).await.unwrap();
            let refused = tenancy::purge::preview(&tenancy, &twin).await.unwrap();
            assert!(!refused.allowed(), "a shared own-bucket must be refused");

            // Purging tenant 1 deletes only tenants/1/*, never tenants/10/*.
            let plan = tenancy::purge::preview(&tenancy, &one).await.unwrap();
            assert!(plan.allowed(), "{:?}", plan.refusals);
            assert_eq!(plan.files, Some(1));
            tenancy::purge::purge(&tenancy, &plan, &one.id.to_string())
                .await
                .unwrap();
            assert_eq!(
                server.keys(&shared),
                ["tenants/10/b.txt", "tenants/10/docs/a.txt"]
            );

            // Purging the owner empties its bucket; the bucket itself is kept.
            // (Give the twin its shared prefix back; the harness tears it down at the end.)
            twin.data.remove("tenancy_storage");
            tenancy.store().save(&twin).await.unwrap();
            let plan = tenancy::purge::preview(&tenancy, &owner).await.unwrap();
            assert!(plan.allowed(), "{:?}", plan.refusals);
            tenancy::purge::purge(&tenancy, &plan, &owner.id.to_string())
                .await
                .unwrap();
            assert!(server.keys(&own).is_empty());
            assert!(server.bucket_exists(&own));
            assert!(
                server.keys(&central).is_empty(),
                "the central bucket is untouched"
            );
        })
    };
    let result = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    for bucket in [&shared, &own, &central] {
        server.remove_bucket(bucket);
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

/// A template disk with its own `prefix` (Laravel Rust's `AWS_PREFIX`): tenants in the shared
/// bucket nest under it, and a tenant's own bucket is still used from its root.
#[tokio::test(flavor = "multi_thread")]
async fn a_prefixed_template_disk() {
    let Some(server) = server() else {
        common::skip("TENANCY_TEST_S3_ENDPOINT isn't set (run scripts/test-services.sh up)");
        return;
    };
    if !common::postgres_available() {
        return;
    }
    let run = tenancy::testing::run_id();
    let shared = format!("lrt-{run}-pshared");
    let own = format!("lrt-{run}-pown");
    for bucket in [&shared, &own] {
        server.create_bucket(bucket);
    }

    let disk = {
        let mut disk = S3Disk::new(shared.clone(), "us-east-1").prefix("app");
        disk.endpoint = Some(server.endpoint.clone());
        disk.path_style = true;
        disk.credentials = Some(S3Credentials {
            access_key: server.key.clone(),
            secret_key: server.secret.clone(),
            session_token: None,
        });
        disk
    };
    let app = common::configure("s3p", |builder| {
        common::default_tenancy(builder).bootstrapper(Storage)
    })
    .with_envs([("TENANCY_S3_DISK", "tenants_s3".to_owned())])
    .with_config(move |config, _| {
        config
            .section_mut::<Filesystems>()
            .disks
            .insert("tenants_s3".into(), DiskConfig::S3(disk.clone()));
    })
    .create();

    let outcome = {
        let server = &server;
        let (shared, own) = (shared.clone(), own.clone());
        common::with_central(&app, "s3p", async move |tenancy: Tenancy| {
            let provisioner = Provisioner::new(tenancy.clone());
            let one = provisioner.provision(Tenant::new(1)).await.unwrap();
            let owner = provisioner
                .provision(
                    Tenant::new(2).with("tenancy_storage", serde_json::json!({ "bucket": own })),
                )
                .await
                .unwrap();
            for tenant in [&one, &owner] {
                tenancy
                    .run(tenant.clone(), async {
                        let disk = tenancy::storage::disk().unwrap();
                        disk.put("a.txt", "x").await.unwrap();
                        assert_eq!(disk.all_files("").await.unwrap(), ["a.txt"]);
                    })
                    .await
                    .unwrap();
            }
            assert_eq!(server.keys(&shared), ["app/tenants/1/a.txt"]);
            assert_eq!(server.keys(&own), ["a.txt"]);

            let plan = tenancy::purge::preview(&tenancy, &one).await.unwrap();
            assert!(plan.allowed(), "{:?}", plan.refusals);
            tenancy::purge::purge(&tenancy, &plan, &one.id.to_string())
                .await
                .unwrap();
            assert!(server.keys(&shared).is_empty());
        })
    };
    let result = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    for bucket in [&shared, &own] {
        server.remove_bucket(bucket);
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
