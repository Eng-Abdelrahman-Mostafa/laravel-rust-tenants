//! Tenant usage and quotas, measured for real on every backend, and the `tenants:usage`,
//! `tenants:backup` and `tenants:restore` commands.

mod common;

use common::Backend;
use laravel::testing::prelude::*;
use tenancy::bootstrap::SchemaPerTenant;
use tenancy::config::{Isolation, TenancyConfig};
use tenancy::provision::Provisioner;
use tenancy::storage::TenantDisk;
use tenancy::usage::{self, Quota};
use tenancy::{Tenancy, Tenant};

async fn fill(rows: usize) -> laravel::Result<()> {
    let connection = tenancy::db::connection()?;
    let sql = match connection.driver() {
        laravel::db::Driver::Postgres => "INSERT INTO notes (body) VALUES ($1)",
        _ => "INSERT INTO notes (body) VALUES (?)",
    };
    let body = "x".repeat(200);
    for _ in 0..rows {
        connection.query(sql).bind(body.clone()).statement().await?;
    }
    Ok(())
}

fn files_root(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("lrt_files_{label}_{}", tenancy::testing::run_id()))
}

async fn measured(backend: Backend) {
    if !backend.available() {
        return;
    }
    let label = format!("us{}", &backend.name()[..2]);
    let root = files_root(&label);
    let app = common::configure_on(backend, &label, common::default_tenancy)
        .with_config({
            let root = root.to_string_lossy().into_owned();
            move |config, _| config.section_mut::<TenancyConfig>().storage.local_root = root.clone()
        })
        .create();
    common::with_central(&app, &label, async |tenancy: Tenancy| {
        let mut acme = Provisioner::new(tenancy.clone())
            .provision(Tenant::new(0))
            .await
            .unwrap();
        let empty = usage::measure(&tenancy, &acme, false).await.unwrap();
        let before = empty
            .database_bytes
            .expect("a dedicated database is measured");
        assert!(before > 0);
        assert_eq!((empty.files, empty.storage_bytes), (None, None));

        tenancy
            .run(acme.clone(), fill(2_000))
            .await
            .unwrap()
            .unwrap();
        let disk = TenantDisk::for_tenant(&tenancy, &acme).unwrap();
        disk.put("reports/q1.txt", "12345").await.unwrap();
        disk.put("logo.png", "123").await.unwrap();

        let full = usage::measure(&tenancy, &acme, true).await.unwrap();
        if backend != Backend::MySql {
            // MySQL's information_schema sizes are cached statistics; the others are exact.
            assert!(
                full.database_bytes.unwrap() > before,
                "{full:?} grew from {before}"
            );
        }
        assert_eq!(full.files, Some(2));
        assert_eq!(full.storage_bytes, Some(8));

        // Quotas live in the tenant's data and only report what is over.
        Quota::unlimited()
            .database_bytes(1)
            .storage_bytes(1_000)
            .apply_to(&mut acme);
        tenancy.store().save(&acme).await.unwrap();
        let acme = tenancy.store().find(&acme.id).await.unwrap().unwrap();
        let over = Quota::of(&acme).check(&full);
        assert_eq!(over.len(), 1);
        assert_eq!(over[0].resource, "database");

        app.command(&format!("tenants:usage --tenant {} --files", acme.id))
            .await
            .assert_successful()
            .assert_output_contains("database > 1");
        app.command(&format!(
            "tenants:usage --tenant {} --fail-over-quota",
            acme.id
        ))
        .await
        .assert_failed();
    })
    .await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_usage() {
    measured(Backend::Postgres).await;
}

#[cfg(feature = "mysql")]
#[tokio::test(flavor = "multi_thread")]
async fn mysql_usage() {
    measured(Backend::MySql).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_usage() {
    measured(Backend::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_usage_counts_only_the_tenants_schema() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("ussc", |builder| {
        builder
            .bootstrapper(SchemaPerTenant::new())
            .tenant_migrations(common::tenant_migrations())
    })
    .with_config(|config, _| {
        config.section_mut::<TenancyConfig>().database.isolation = Isolation::Schema;
    })
    .create();
    common::with_central(&app, "ussc", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex_before = usage::measure(&tenancy, &globex, false)
            .await
            .unwrap()
            .database_bytes
            .unwrap();
        let acme_before = usage::measure(&tenancy, &acme, false)
            .await
            .unwrap()
            .database_bytes
            .unwrap();
        tenancy
            .run(acme.clone(), fill(2_000))
            .await
            .unwrap()
            .unwrap();
        let acme_after = usage::measure(&tenancy, &acme, false)
            .await
            .unwrap()
            .database_bytes
            .unwrap();
        assert!(acme_after > acme_before);
        assert_eq!(
            usage::measure(&tenancy, &globex, false)
                .await
                .unwrap()
                .database_bytes,
            Some(globex_before),
            "globex's schema didn't change"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_and_restore_commands() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("uscl", common::default_tenancy).create();
    let dir = std::env::temp_dir().join(format!("lrt_cli_backup_{}", tenancy::testing::run_id()));
    let bindir = common::env("TENANCY_TEST_PG_BINDIR")
        .map(|dir| format!(" --bindir {dir}"))
        .unwrap_or_default();
    common::with_central(&app, "uscl", async |tenancy: Tenancy| {
        let acme = Provisioner::new(tenancy.clone())
            .provision(Tenant::new(0))
            .await
            .unwrap();
        tenancy.run(acme.clone(), fill(3)).await.unwrap().unwrap();
        app.command(&format!(
            "tenants:backup --tenant {} --dir {}{bindir}",
            acme.id,
            dir.display()
        ))
        .await
        .assert_successful()
        .assert_output_contains(".dump");
        let file = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "dump"))
            .unwrap();
        app.command(&format!(
            "tenants:restore --tenant {} --file {}{bindir}",
            acme.id,
            file.display()
        ))
        .await
        .assert_failed();
        app.command(&format!(
            "tenants:restore --tenant {} --file {} --replace{bindir}",
            acme.id,
            file.display()
        ))
        .await
        .assert_successful();
    })
    .await;
    let _ = std::fs::remove_dir_all(&dir);
}
