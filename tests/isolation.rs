//! Schema-per-tenant and row-level-security isolation against a local PostgreSQL server.

mod common;

use laravel::config::database::{ConnectionConfig, Database};
use tenancy::bootstrap::{RowLevelSecurity, SchemaPerTenant};
use tenancy::config::Isolation;
use tenancy::provision::Provisioner;
use tenancy::{Tenancy, TenancyConfig, Tenant};

laravel::db::migrations!(fn rls_migrations = "tests/fixtures/rls_migrations");

async fn bodies(table: &str) -> Vec<String> {
    tenancy::db::connection()
        .unwrap()
        .query(laravel::db::AssertSqlSafe(format!(
            "SELECT body FROM {table} ORDER BY id"
        )))
        .select()
        .await
        .unwrap()
        .iter()
        .map(|row| row.try_get::<String>("body").unwrap())
        .collect()
}

async fn insert(table: &str, body: &str) -> laravel::Result<()> {
    tenancy::db::connection()?
        .query(laravel::db::AssertSqlSafe(format!(
            "INSERT INTO {table} (body) VALUES ($1)"
        )))
        .bind(body.to_owned())
        .statement()
        .await
        .map(|_| ())
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_per_tenant_isolates() {
    if !common::postgres_available() {
        return;
    }
    let app = common::configure("schema", |builder| {
        builder
            .bootstrapper(SchemaPerTenant::new())
            .tenant_migrations(common::tenant_migrations())
    })
    .with_config(|config, _| {
        config.section_mut::<TenancyConfig>().database.isolation = Isolation::Schema
    })
    .create();
    common::with_central(&app, "schema", async |tenancy: Tenancy| {
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        assert!(
            tenancy
                .admin()
                .schema_exists(&tenancy::bootstrap::database::schema_name(&tenancy, &acme).unwrap())
                .await
                .unwrap()
        );

        tenancy
            .run(acme.clone(), insert("notes", "acme"))
            .await
            .unwrap()
            .unwrap();
        tenancy
            .run(globex.clone(), insert("notes", "globex"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tenancy.run(acme.clone(), bodies("notes")).await.unwrap(),
            ["acme"]
        );
        assert_eq!(
            tenancy.run(globex.clone(), bodies("notes")).await.unwrap(),
            ["globex"]
        );

        // The central schema has no tenant tables, and its search path never includes a tenant's.
        let central = tenancy.central_db().unwrap();
        let has_notes = central
            .query("SELECT to_regclass('public.notes') IS NOT NULL AS present")
            .select_one()
            .await
            .unwrap()
            .unwrap()
            .try_get::<bool>("present")
            .unwrap();
        assert!(!has_notes);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn row_level_security_isolates_and_fails_closed() {
    if !common::postgres_available() {
        return;
    }
    let role = format!("lrt_role_{}", tenancy::testing::run_id());
    let central = tenancy::testing::database_name("rls");
    let role_url = format!(
        "{}/{central}",
        common::server_url()
            .replace("://", &format!("://{role}:lrt-secret@"))
            .replacen(
                &format!("{}@", std::env::var("USER").unwrap_or_default()),
                "",
                1
            )
    );
    let app = common::configure("rls", |builder| {
        builder
            .bootstrapper(RowLevelSecurity::new().template("rls_app"))
            .tenant_migrations(rls_migrations())
    })
    .with_config(move |config, _| {
        config.section_mut::<TenancyConfig>().database.isolation = Isolation::RowLevelSecurity;
        config
            .section_mut::<Database>()
            .connections
            .insert("rls_app".into(), ConnectionConfig::new(role_url));
    })
    .create();
    let role_for_test = role.clone();
    common::with_central(&app, "rls", async move |tenancy: Tenancy| {
        let role = role_for_test;
        let admin = tenancy.central_db().unwrap();
        let run = |sql: String| {
            let admin = admin.clone();
            async move {
                admin
                    .query(laravel::db::AssertSqlSafe(sql))
                    .unprepared()
                    .await
                    .unwrap()
            }
        };
        run(format!(r#"DROP ROLE IF EXISTS "{role}""#)).await;
        run(format!(
            r#"CREATE ROLE "{role}" LOGIN PASSWORD 'lrt-secret' NOSUPERUSER NOBYPASSRLS"#
        ))
        .await;

        tenancy.migrate_shared().await.unwrap();
        run(format!(r#"GRANT USAGE ON SCHEMA public TO "{role}""#)).await;
        run(format!(r#"GRANT SELECT, INSERT ON rls_notes TO "{role}""#)).await;
        run(format!(
            r#"GRANT USAGE ON SEQUENCE rls_notes_id_seq TO "{role}""#
        ))
        .await;

        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();

        tenancy
            .run(acme.clone(), insert("rls_notes", "acme"))
            .await
            .unwrap()
            .unwrap();
        tenancy
            .run(globex.clone(), insert("rls_notes", "globex"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tenancy
                .run(acme.clone(), bodies("rls_notes"))
                .await
                .unwrap(),
            ["acme"]
        );
        assert_eq!(
            tenancy
                .run(globex.clone(), bodies("rls_notes"))
                .await
                .unwrap(),
            ["globex"]
        );

        // tenancy::db::transaction sets the tenant transaction-locally.
        let in_tx = tenancy
            .run(
                acme.clone(),
                tenancy::db::transaction(async |tx| {
                    let row = tx
                        .query("SELECT count(*)::bigint AS n FROM rls_notes")
                        .select_one()
                        .await?
                        .expect("one row");
                    row.try_get::<i64>("n")
                }),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(in_tx, 1);

        // The same role with no tenant set sees nothing and can't write: fail closed.
        let bare = laravel::db::manager().connection("rls_app").unwrap();
        let visible = bare
            .query("SELECT count(*)::bigint AS n FROM rls_notes")
            .select_one()
            .await
            .unwrap()
            .unwrap()
            .try_get::<i64>("n")
            .unwrap();
        assert_eq!(visible, 0);
        assert!(
            bare.query("INSERT INTO rls_notes (body) VALUES ('stray')")
                .statement()
                .await
                .is_err()
        );

        laravel::db::manager().disconnect("rls_app");
        tenancy.registry().flush_idle();
    })
    .await;
    // The role owns nothing once the database is gone.
    let _ = std::process::Command::new("psql")
        .args([
            "-h",
            "127.0.0.1",
            "-d",
            "postgres",
            "-c",
            &format!(r#"DROP ROLE IF EXISTS "{role}""#),
        ])
        .output();
}

#[tokio::test(flavor = "multi_thread")]
async fn transaction_local_rls_sets_the_tenant_only_inside_the_transaction() {
    use tenancy::bootstrap::database::RlsMode;

    if !common::postgres_available() {
        return;
    }
    let role = format!("lrt_roletx_{}", tenancy::testing::run_id());
    let central = tenancy::testing::database_name("rlstx");
    let user = format!("{}@", std::env::var("USER").unwrap_or_default());
    let role_url = format!(
        "{}/{central}",
        common::server_url()
            .replace("://", &format!("://{role}:lrt-secret@"))
            .replacen(&user, "", 1)
    );
    let app = common::configure("rlstx", |builder| {
        builder
            .bootstrapper(RowLevelSecurity::new().mode(RlsMode::TransactionLocal))
            .tenant_migrations(rls_migrations())
    })
    .with_config(move |config, _| {
        config.section_mut::<TenancyConfig>().database.isolation = Isolation::RowLevelSecurity;
        config
            .section_mut::<Database>()
            .connections
            .insert("rls_app".into(), ConnectionConfig::new(role_url));
    })
    .create();
    let role_for_test = role.clone();
    common::with_central(&app, "rlstx", async move |tenancy: Tenancy| {
        let role = role_for_test;
        let admin = tenancy.central_db().unwrap();
        for sql in [
            format!(r#"DROP ROLE IF EXISTS "{role}""#),
            format!(r#"CREATE ROLE "{role}" LOGIN PASSWORD 'lrt-secret' NOSUPERUSER NOBYPASSRLS"#),
        ] {
            admin.query(laravel::db::AssertSqlSafe(sql)).unprepared().await.unwrap();
        }
        tenancy.migrate_shared().await.unwrap();
        for sql in [
            format!(r#"GRANT USAGE ON SCHEMA public TO "{role}""#),
            format!(r#"GRANT SELECT, INSERT ON rls_notes TO "{role}""#),
            format!(r#"GRANT USAGE ON SEQUENCE rls_notes_id_seq TO "{role}""#),
        ] {
            admin.query(laravel::db::AssertSqlSafe(sql)).unprepared().await.unwrap();
        }
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();

        // Every query runs as the unprivileged role.
        let as_role = |tenant: Tenant, body: &'static str| {
            let tenancy = tenancy.clone();
            Box::pin(laravel::db::using_connection("rls_app", async move {
                tenancy
                    .run(tenant, async move {
                        let inserted = tenancy::db::transaction(async |tx| {
                            tx.query("INSERT INTO rls_notes (body) VALUES ($1)").bind(body.to_owned()).statement().await?;
                            let row = tx.query("SELECT count(*)::bigint AS n FROM rls_notes").select_one().await?.expect("row");
                            row.try_get::<i64>("n")
                        })
                        .await
                        .unwrap();
                        // Outside the transaction, on the same pooled connections, there is no tenant.
                        let connection = tenancy::db::connection().unwrap();
                        let bare = connection
                            .query("SELECT count(*)::bigint AS n, coalesce(current_setting('app.tenant_id', true), '') AS setting FROM rls_notes")
                            .select_one()
                            .await
                            .unwrap()
                            .unwrap();
                        (inserted, bare.try_get::<i64>("n").unwrap(), bare.try_get::<String>("setting").unwrap())
                    })
                    .await
                    .unwrap()
            }))
        };
        assert_eq!(as_role(acme.clone(), "acme").await, (1, 0, String::new()));
        assert_eq!(as_role(globex.clone(), "globex").await, (1, 0, String::new()));
        // A second acme row: the transaction sees exactly acme's two.
        assert_eq!(as_role(acme.clone(), "acme again").await.0, 2);

        laravel::db::manager().disconnect("rls_app");
    })
    .await;
    let _ = std::process::Command::new("psql")
        .args([
            "-h",
            "127.0.0.1",
            "-d",
            "postgres",
            "-c",
            &format!(r#"DROP ROLE IF EXISTS "{role}""#),
        ])
        .output();
}
