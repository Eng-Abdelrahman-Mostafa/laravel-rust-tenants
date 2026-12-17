//! Backing up and restoring one tenant, for real: `pg_dump`/`pg_restore` for PostgreSQL databases
//! and schemas, `mysqldump`/`mysql` for MySQL (`TENANCY_TEST_MYSQL_URL`), `VACUUM INTO` for SQLite.
//! PostgreSQL tools come from `TENANCY_TEST_PG_BINDIR` when it's set, otherwise from `PATH`; they
//! must be at least as new as the server.

mod common;

use common::Backend;
use tenancy::backup::{self, Tools};
use tenancy::bootstrap::SchemaPerTenant;
use tenancy::config::{Isolation, TenancyConfig};
use tenancy::provision::Provisioner;
use tenancy::{Tenancy, Tenant};

async fn add_note(body: &str) -> laravel::Result<()> {
    let connection = tenancy::db::connection()?;
    let sql = match connection.driver() {
        laravel::db::Driver::Postgres => "INSERT INTO notes (body) VALUES ($1)",
        _ => "INSERT INTO notes (body) VALUES (?)",
    };
    connection
        .query(sql)
        .bind(body.to_owned())
        .statement()
        .await
        .map(|_| ())
}

async fn notes() -> Vec<String> {
    tenancy::db::connection()
        .unwrap()
        .query("SELECT body FROM notes ORDER BY id")
        .select()
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get::<String>("body").unwrap())
        .collect()
}

fn tools(backend: Backend) -> Tools {
    let mut tools = Tools::default();
    if backend == Backend::Postgres {
        tools.bindir = common::env("TENANCY_TEST_PG_BINDIR").map(Into::into);
    }
    tools
}

fn backup_dir(label: &str) -> std::path::PathBuf {
    let dir =
        std::env::temp_dir().join(format!("lrt_backup_{label}_{}", tenancy::testing::run_id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[cfg(unix)]
fn mode(path: &std::path::Path) -> u32 {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// A copy of `file`'s manifest next to a garbage data file: a backup that passes every check up
/// to loading.
fn corrupt_copy(file: &std::path::Path) -> std::path::PathBuf {
    let bad = file.with_file_name(format!(
        "corrupt-{}",
        file.file_name().unwrap().to_string_lossy()
    ));
    std::fs::write(&bad, b"this is not a backup").unwrap();
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(backup::manifest_path(file)).unwrap()).unwrap();
    manifest["file"] = bad.file_name().unwrap().to_string_lossy().into();
    std::fs::write(
        backup::manifest_path(&bad),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    bad
}

/// Back up, refuse to restore over live data, restore with `replace`, and copy into another tenant.
async fn database_round_trip(backend: Backend) {
    if !backend.available() {
        return;
    }
    let label = format!("bk{}", &backend.name()[..2]);
    let app = common::configure_on(backend, &label, common::default_tenancy).create();
    let dir = backup_dir(&label);
    let tools = tools(backend);
    common::with_central(&app, &label, async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        tenancy
            .run(acme.clone(), async {
                add_note("first").await.unwrap();
                add_note("second").await.unwrap();
            })
            .await
            .unwrap();

        let manifest = backup::backup(&tenancy, &acme, &dir, &tools)
            .await
            .expect("the backup is taken");
        let file = dir.join(&manifest.file);
        assert_eq!(manifest.tenant, acme.id.to_string());
        assert_eq!(manifest.isolation, "database");
        assert!(manifest.bytes > 0 && file.exists());
        #[cfg(unix)]
        {
            assert_eq!(mode(&file), 0o600, "the dump is private");
            assert_eq!(mode(&backup::manifest_path(&file)), 0o600);
            assert_eq!(mode(&dir), 0o700);
        }

        // Later work, then a restore that would erase it: refused without `replace`.
        tenancy
            .run(acme.clone(), add_note("after the backup"))
            .await
            .unwrap()
            .unwrap();
        let refused = backup::restore(&tenancy, &acme, &file, false, &tools).await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|error| error.to_string().contains("already has tables")),
            "{refused:?}"
        );
        assert_eq!(
            tenancy.run(acme.clone(), notes()).await.unwrap(),
            ["first", "second", "after the backup"]
        );

        backup::restore(&tenancy, &acme, &file, true, &tools)
            .await
            .expect("restored over the tenant's data");
        assert_eq!(
            tenancy.run(acme.clone(), notes()).await.unwrap(),
            ["first", "second"]
        );
        // The restored database takes writes (sequences came back too).
        tenancy
            .run(acme.clone(), add_note("third"))
            .await
            .unwrap()
            .unwrap();

        // A backup that fails to load never costs the tenant its data, even with `replace`.
        let bad = corrupt_copy(&file);
        assert!(
            backup::restore(&tenancy, &acme, &bad, true, &tools)
                .await
                .is_err()
        );
        assert_eq!(
            tenancy.run(acme.clone(), notes()).await.unwrap(),
            ["first", "second", "third"],
            "the failed restore left the tenant as it was"
        );

        // A database backup copies into another tenant.
        backup::restore(&tenancy, &globex, &file, true, &tools)
            .await
            .expect("copied into globex");
        assert_eq!(
            tenancy.run(globex.clone(), notes()).await.unwrap(),
            ["first", "second"]
        );

        // A missing manifest is refused before anything is touched.
        let orphan = dir.join("orphan.dump");
        std::fs::write(&orphan, b"not a dump").unwrap();
        assert!(
            backup::restore(&tenancy, &globex, &orphan, true, &tools)
                .await
                .is_err()
        );
        assert_eq!(
            tenancy.run(globex.clone(), notes()).await.unwrap(),
            ["first", "second"]
        );
    })
    .await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_database_round_trip() {
    database_round_trip(Backend::Postgres).await;
}

#[cfg(feature = "mysql")]
#[tokio::test(flavor = "multi_thread")]
async fn mysql_database_round_trip() {
    database_round_trip(Backend::MySql).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_database_round_trip() {
    database_round_trip(Backend::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_schema_round_trip() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("bksc", |builder| {
        builder
            .bootstrapper(SchemaPerTenant::new())
            .tenant_migrations(common::tenant_migrations())
    })
    .with_config(|config, _| {
        config.section_mut::<TenancyConfig>().database.isolation = Isolation::Schema;
    })
    .create();
    let dir = backup_dir("bksc");
    let tools = tools(Backend::Postgres);
    common::with_central(&app, "bksc", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        tenancy
            .run(acme.clone(), add_note("acme"))
            .await
            .unwrap()
            .unwrap();
        tenancy
            .run(globex.clone(), add_note("globex"))
            .await
            .unwrap()
            .unwrap();

        let manifest = backup::backup(&tenancy, &acme, &dir, &tools).await.unwrap();
        assert_eq!(manifest.isolation, "schema");
        let file = dir.join(&manifest.file);
        tenancy
            .run(acme.clone(), add_note("later"))
            .await
            .unwrap()
            .unwrap();

        assert!(
            backup::restore(&tenancy, &acme, &file, false, &tools)
                .await
                .is_err()
        );
        let bad = corrupt_copy(&file);
        assert!(
            backup::restore(&tenancy, &acme, &bad, true, &tools)
                .await
                .is_err()
        );
        assert_eq!(
            tenancy.run(acme.clone(), notes()).await.unwrap(),
            ["acme", "later"],
            "the failed restore put the schema back"
        );
        backup::restore(&tenancy, &acme, &file, true, &tools)
            .await
            .expect("the schema is restored");
        assert_eq!(tenancy.run(acme.clone(), notes()).await.unwrap(), ["acme"]);
        // Only acme's schema was touched.
        assert_eq!(
            tenancy.run(globex.clone(), notes()).await.unwrap(),
            ["globex"]
        );
        // A schema dump names its schema, so it never restores into another tenant.
        let refused = backup::restore(&tenancy, &globex, &file, true, &tools).await;
        assert!(refused.is_err());
        assert_eq!(
            tenancy.run(globex.clone(), notes()).await.unwrap(),
            ["globex"]
        );
    })
    .await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn tenants_sharing_tables_are_refused() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("bkrl", common::default_tenancy)
        .with_config(|config, _| {
            config.section_mut::<TenancyConfig>().database.isolation = Isolation::RowLevelSecurity;
        })
        .create();
    let dir = backup_dir("bkrl");
    common::with_central(&app, "bkrl", async |tenancy: Tenancy| {
        let error = backup::backup(&tenancy, &Tenant::new(7), &dir, &Tools::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("share tables"), "{error}");
        assert!(!dir.exists(), "nothing was written");
    })
    .await;
}
