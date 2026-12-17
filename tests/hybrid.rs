//! Hybrid isolation against a local PostgreSQL server: shared and dedicated tenants side by side,
//! provisioning, the migrate command, promotion (with a failure half-way and a resume) and purges.
//!
//! The application connects as a throwaway `lrt_*` role that is neither a superuser nor
//! `BYPASSRLS` (row-level security would isolate nothing otherwise) and has `CREATEDB`.

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use laravel::config::database::{ConnectionConfig, Database};
use laravel::db::AssertSqlSafe;
use laravel::testing::prelude::*;
use tenancy::bootstrap::Hybrid;
use tenancy::config::{Isolation, Placement};
use tenancy::hybrid::{PromoteOptions, promote, shared_row_counts};
use tenancy::model::keys;
use tenancy::provision::Provisioner;
use tenancy::{Tenancy, TenancyConfig, Tenant};

laravel::db::migrations!(fn hybrid_migrations = "tests/fixtures/hybrid_migrations");

fn psql(sql: &str) {
    let output = common::psql(sql).expect("psql runs");
    assert!(
        output.status.success(),
        "{sql}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The tenant's projects and tasks, as the tenant sees them.
async fn rows() -> (Vec<String>, Vec<String>) {
    let connection = tenancy::db::connection().unwrap();
    let names = |sql: &'static str| {
        let connection = connection.clone();
        async move {
            connection
                .query(sql)
                .select()
                .await
                .unwrap()
                .iter()
                .map(|row| row.try_get::<String>("v").unwrap())
                .collect::<Vec<_>>()
        }
    };
    (
        names("SELECT name AS v FROM hy_projects ORDER BY id").await,
        names("SELECT body AS v FROM hy_tasks ORDER BY id").await,
    )
}

/// Insert a project with one task, as the tenant. The tenant column comes from its default.
async fn add_project(name: &str) -> laravel::Result<i64> {
    let connection = tenancy::db::connection()?;
    let id: i64 = connection
        .query("INSERT INTO hy_projects (name) VALUES ($1) RETURNING id")
        .bind(name.to_owned())
        .select_one()
        .await?
        .expect("a row")
        .try_get("id")?;
    connection
        .query("INSERT INTO hy_tasks (project_id, body) VALUES ($1, $2)")
        .bind(id)
        .bind(format!("{name} task"))
        .statement()
        .await?;
    Ok(id)
}

/// Row counts per tenant in a table, read as the superuser (which sees every row).
async fn per_tenant(connection: &laravel::db::Connection, table: &str) -> BTreeMap<i64, i64> {
    connection
        .query(AssertSqlSafe(format!(
            "SELECT tenant_id, count(*)::bigint AS n FROM {table} GROUP BY tenant_id"
        )))
        .select()
        .await
        .unwrap()
        .iter()
        .map(|row| (row.try_get("tenant_id").unwrap(), row.try_get("n").unwrap()))
        .collect()
}

/// A superuser connection to the tenant's own database.
fn superuser_to(database: &str) -> laravel::db::Connection {
    let mut url = url::Url::parse(&common::server_url()).unwrap();
    url.set_path(&format!("/{database}"));
    let mut config = ConnectionConfig::new(url.to_string());
    config.max_connections = 1;
    laravel::db::manager().connect(config).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn hybrid_places_tenants_promotes_and_purges() {
    if !common::postgres_available() {
        return;
    }
    let role = format!("lrt_hybrid_{}", tenancy::testing::run_id());
    psql(&format!(r#"DROP ROLE IF EXISTS "{role}""#));
    // Dropped when the test ends, passed or failed (the databases it owns are gone by then).
    struct DropRole(String);
    impl Drop for DropRole {
        fn drop(&mut self) {
            let _ = common::psql(&format!(r#"DROP ROLE IF EXISTS "{}""#, self.0));
        }
    }
    let _drop_role = DropRole(role.clone());
    psql(&format!(
        r#"CREATE ROLE "{role}" LOGIN PASSWORD 'lrt-secret' NOSUPERUSER NOBYPASSRLS CREATEDB"#
    ));

    let central = tenancy::testing::database_name("hybrid");
    let role_url = common::server_url_as(&role, "lrt-secret", &central);
    let app = common::configure("hybrid", |builder| {
        builder
            .bootstrapper(Hybrid::new())
            .tenant_migrations(hybrid_migrations())
            .tenant_table("hy_projects")
            .tenant_table("hy_tasks")
    })
    .with_config(move |config, _| {
        let tenancy = config.section_mut::<TenancyConfig>();
        tenancy.database.isolation = Isolation::Hybrid;
        tenancy.database.template_connection = Some("hybrid_app".into());
        config
            .section_mut::<Database>()
            .connections
            .insert("hybrid_app".into(), ConnectionConfig::new(role_url));
    })
    .create();

    let role_in_test = role.clone();
    common::with_central(&app, "hybrid", async |tenancy: Tenancy| {
        let role = role_in_test;
        let admin = tenancy.central_db().unwrap();
        let run = |sql: String| {
            let admin = admin.clone();
            async move { admin.query(AssertSqlSafe(sql)).unprepared().await.unwrap() }
        };

        // tenants:migrate migrates the shared database once (no dedicated tenants yet).
        app.command("tenants:migrate --all")
            .await
            .assert_successful()
            .assert_error_output_contains("Shared database: 2 migrations ran");
        run(format!(
            r#"GRANT ALL ON ALL TABLES IN SCHEMA public TO "{role}""#
        ))
        .await;
        run(format!(
            r#"GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO "{role}""#
        ))
        .await;

        // Two shared tenants and a dedicated one.
        let provisioner = Provisioner::new(tenancy.clone());
        let acme = provisioner.provision(Tenant::new(0)).await.unwrap();
        let globex = provisioner.provision(Tenant::new(0)).await.unwrap();
        let initech = provisioner
            .provision(Tenant::new(0).with_placement(Placement::Dedicated))
            .await
            .unwrap();
        let database_of = |tenant: &Tenant| {
            tenancy::bootstrap::database::database_name(&tenancy, tenant).unwrap()
        };
        let tenant_admin = tenancy.admin();
        assert!(
            !tenant_admin
                .database_exists(&database_of(&acme))
                .await
                .unwrap()
        );
        assert!(
            tenant_admin
                .database_exists(&database_of(&initech))
                .await
                .unwrap()
        );

        // globex first, so acme's ids aren't 1: the copy must keep them and the sequence must
        // move past them.
        for (tenant, name) in [
            (&globex, "globex"),
            (&acme, "acme"),
            (&acme, "acme2"),
            (&initech, "initech"),
        ] {
            tenancy
                .run(tenant.clone(), add_project(name))
                .await
                .unwrap()
                .unwrap();
        }
        let sees = async |tenant: &Tenant| tenancy.run(tenant.clone(), rows()).await.unwrap();
        assert_eq!(
            sees(&acme).await,
            (
                vec!["acme".to_owned(), "acme2".to_owned()],
                vec!["acme task".to_owned(), "acme2 task".to_owned()]
            )
        );
        assert_eq!(sees(&globex).await.0, ["globex"]);
        assert_eq!(sees(&initech).await.0, ["initech"]);

        // Where the rows physically are: shared tenants in the shared tables, the dedicated one
        // only in its own database.
        let id = |tenant: &Tenant| tenant.id.to_string().parse::<i64>().unwrap();
        assert_eq!(
            per_tenant(&admin, "hy_projects").await,
            BTreeMap::from([(id(&acme), 2), (id(&globex), 1)])
        );
        let initech_db = superuser_to(&database_of(&initech));
        assert_eq!(
            per_tenant(&initech_db, "hy_projects").await,
            BTreeMap::from([(id(&initech), 1)])
        );
        initech_db.close().await;

        // Backups: the dedicated tenant's database dumps and restores (as the application's
        // role, through its forced row security); a shared tenant is refused.
        let dir =
            std::env::temp_dir().join(format!("lrt_hybrid_backup_{}", tenancy::testing::run_id()));
        let mut tools = tenancy::backup::Tools::new();
        if let Some(bindir) = common::env("TENANCY_TEST_PG_BINDIR") {
            tools = tools.bindir(bindir);
        }
        let manifest = tenancy::backup::backup(&tenancy, &initech, &dir, &tools)
            .await
            .expect("the dedicated tenant is backed up");
        tenancy
            .run(initech.clone(), add_project("after the backup"))
            .await
            .unwrap()
            .unwrap();
        tenancy::backup::restore(&tenancy, &initech, &dir.join(&manifest.file), true, &tools)
            .await
            .expect("the dedicated tenant is restored");
        assert_eq!(sees(&initech).await.0, ["initech"]);
        let refused = tenancy::backup::backup(&tenancy, &acme, &dir, &tools).await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|error| error.to_string().contains("share tables")),
            "{refused:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);

        // The migrate command runs the shared database and then each dedicated tenant.
        app.command("tenants:migrate --all")
            .await
            .assert_successful()
            .assert_error_output_contains("Shared database: 0 migrations ran")
            .assert_output_contains("2 shared tenants use the shared database's tables")
            .assert_error_output_contains("1 succeeded, 0 failed, 0 skipped");

        // A table with a tenancy policy that isn't declared blocks deleting shared rows.
        run("CREATE TABLE hy_extra (id bigserial PRIMARY KEY, tenant_id bigint)".into()).await;
        run("ALTER TABLE hy_extra ENABLE ROW LEVEL SECURITY".into()).await;
        run("CREATE POLICY tenancy_isolation ON hy_extra USING (true)".into()).await;
        let plan = tenancy::purge::preview(&tenancy, &globex).await.unwrap();
        assert!(!plan.allowed());
        assert!(
            plan.refusals.iter().any(|r| r.contains("hy_extra")),
            "{:?}",
            plan.refusals
        );
        run("DROP TABLE hy_extra".into()).await;

        // Promote acme, failing half-way: nothing of acme's moves, it stays shared and in
        // maintenance, and the promotion is recorded.
        let fast = PromoteOptions {
            settle: Duration::ZERO,
            fail_after_tables: Some(1),
        };
        assert!(promote(&tenancy, &acme.id, &fast).await.is_err());
        let half = tenancy.store().find_or_fail(&acme.id).await.unwrap();
        assert_eq!(tenancy.placement_of(&half), Placement::Shared);
        assert!(half.maintenance().is_some());
        assert!(half.data.contains_key(tenancy::hybrid::PROMOTION_KEY));
        assert_eq!(
            shared_row_counts(&tenancy, &half).await.unwrap(),
            BTreeMap::from([("hy_projects".to_owned(), 2), ("hy_tasks".to_owned(), 2)])
        );

        // Resume: the leftover database is replaced, the rows move, the shared copy goes.
        let options = PromoteOptions {
            settle: Duration::ZERO,
            fail_after_tables: None,
        };
        let report = promote(&tenancy, &acme.id, &options).await.unwrap();
        assert!(
            report
                .steps
                .iter()
                .any(|step| step.contains("left by an earlier attempt")),
            "{:?}",
            report.steps
        );
        assert_eq!(
            report.copied,
            BTreeMap::from([("hy_projects".to_owned(), 2), ("hy_tasks".to_owned(), 2)])
        );
        let acme = tenancy.store().find_or_fail(&acme.id).await.unwrap();
        assert_eq!(tenancy.placement_of(&acme), Placement::Dedicated);
        assert!(acme.maintenance().is_none());
        assert!(!acme.data.contains_key(tenancy::hybrid::PROMOTION_KEY));
        assert_eq!(
            acme.get::<String>(keys::PLACEMENT).as_deref(),
            Some("dedicated")
        );

        // acme's rows are in its own database with their ids, and new inserts work.
        assert_eq!(sees(&acme).await.0, ["acme", "acme2"]);
        tenancy
            .run(acme.clone(), add_project("acme3"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sees(&acme).await.0, ["acme", "acme2", "acme3"]);
        let acme_db = superuser_to(&database_of(&acme));
        assert_eq!(
            per_tenant(&acme_db, "hy_projects").await,
            BTreeMap::from([(id(&acme), 3)])
        );
        acme_db.close().await;
        // Gone from the shared tables; globex is untouched.
        assert_eq!(
            per_tenant(&admin, "hy_projects").await,
            BTreeMap::from([(id(&globex), 1)])
        );
        assert_eq!(
            per_tenant(&admin, "hy_tasks").await,
            BTreeMap::from([(id(&globex), 1)])
        );
        assert_eq!(sees(&globex).await.0, ["globex"]);

        // Promoting again does nothing.
        let again = promote(&tenancy, &acme.id, &options).await.unwrap();
        assert_eq!(again.steps, ["the tenant already has its own database"]);

        // Purging a shared tenant deletes only its shared rows.
        let plan = tenancy::purge::preview(&tenancy, &globex).await.unwrap();
        assert!(plan.allowed(), "{:?}", plan.refusals);
        assert!(plan.database.is_none());
        tenancy::purge::purge(&tenancy, &plan, &globex.id.to_string())
            .await
            .unwrap();
        assert!(per_tenant(&admin, "hy_projects").await.is_empty());
        assert!(tenancy.store().find(&globex.id).await.unwrap().is_none());
        assert_eq!(sees(&acme).await.0, ["acme", "acme2", "acme3"]);

        // Purging a dedicated tenant drops its database.
        let plan = tenancy::purge::preview(&tenancy, &initech).await.unwrap();
        assert!(plan.allowed(), "{:?}", plan.refusals);
        tenancy::purge::purge(&tenancy, &plan, &initech.id.to_string())
            .await
            .unwrap();
        assert!(
            !tenant_admin
                .database_exists(&database_of(&initech))
                .await
                .unwrap()
        );

        laravel::db::manager().disconnect("hybrid_app");
        tenancy.registry().flush_idle();
    })
    .await;
}
