//! String and UUID tenant ids, and custom tenant columns, against every backend: PostgreSQL,
//! MySQL (`TENANCY_TEST_MYSQL_URL`) and SQLite. Each tenant is provisioned for real (its own
//! database named after the id), used, saved and reloaded.

mod common;

use common::Backend;
use tenancy::provision::Provisioner;
use tenancy::{DomainKind, IdKind, Tenancy, Tenant, TenantId};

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

async fn note_count() -> i64 {
    tenancy::db::connection()
        .unwrap()
        .query("SELECT count(*) AS n FROM notes")
        .select_one()
        .await
        .unwrap()
        .unwrap()
        .try_get::<i64>("n")
        .unwrap()
}

async fn ids_and_columns(backend: Backend, kind: IdKind) {
    if !backend.available() {
        return;
    }
    let kind_name = match kind {
        IdKind::String => "string",
        IdKind::Uuid => "uuid",
        IdKind::BigInt => "bigint",
        other => unreachable!("an id kind this test doesn't know: {other:?}"),
    };
    // Short: the harness adds the run to every database name, and a UUID id is 36 characters of a
    // 63-character identifier limit.
    let label = format!("i{}{}", &kind_name[..1], &backend.name()[..1]);
    let app = common::configure_on(backend, &label, common::default_tenancy)
        .with_envs([
            ("TENANCY_ID_KIND", kind_name.to_owned()),
            ("TENANCY_CUSTOM_COLUMNS", "plan".to_owned()),
        ])
        .create();
    common::with_central(&app, &label, async |tenancy: Tenancy| {
        assert_eq!(tenancy.config().id_kind, kind);
        // The custom column is the application's own migration.
        laravel::db::connection(&tenancy.central_connection())
            .unwrap()
            .query("ALTER TABLE tenants ADD COLUMN plan VARCHAR(32)")
            .statement()
            .await
            .unwrap();
        let declared = tenancy.config().custom_columns.clone();

        let mut tenant = match kind {
            IdKind::String => Tenant::new("acme-co"),
            _ => Tenant::new(""),
        };
        tenant.set_column(&declared, "plan", "pro").unwrap();
        let acme = Provisioner::new(tenancy.clone())
            .provision_with_domains(
                tenant,
                vec![(format!("acme-{kind_name}.test"), DomainKind::Frontend, true)],
            )
            .await
            .unwrap();
        match (kind, &acme.id) {
            (IdKind::String, TenantId::Str(id)) => assert_eq!(id, "acme-co"),
            (IdKind::Uuid, TenantId::Str(id)) => {
                assert_eq!(id.len(), 36, "a generated UUID: {id}");
                assert!(TenantId::parse(IdKind::Uuid, id).is_ok());
            }
            other => panic!("unexpected id {other:?}"),
        }

        // Its own database, named after the id, works.
        tenancy
            .run(acme.clone(), async {
                add_note("hello").await.unwrap();
                assert_eq!(note_count().await, 1);
            })
            .await
            .unwrap();

        // Found by id and by domain, with the column; a change to the column is saved.
        let store = tenancy.store();
        let mut found = store.find_or_fail(&acme.id).await.unwrap();
        assert_eq!(found.column::<String>("plan").as_deref(), Some("pro"));
        let by_domain = store
            .find_by_domain(&format!("acme-{kind_name}.test"))
            .await
            .unwrap()
            .expect("found by domain");
        assert_eq!(by_domain.id, acme.id);
        found.set_column(&declared, "plan", "enterprise").unwrap();
        store.save(&found).await.unwrap();
        assert_eq!(
            store
                .find_or_fail(&acme.id)
                .await
                .unwrap()
                .column::<String>("plan")
                .as_deref(),
            Some("enterprise")
        );

        // Ids that could collide as identifiers and undeclared columns are refused.
        if kind == IdKind::String {
            assert!(store.create(Tenant::new("Acme_Co")).await.is_err());
            assert!(store.create(Tenant::new("acme co")).await.is_err());
        } else {
            assert!(store.create(Tenant::new("not-a-uuid")).await.is_err());
        }
        let mut undeclared = Tenant::new(if kind == IdKind::String { "other" } else { "" });
        assert!(undeclared.set_column(&declared, "secret", 1).is_err());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn string_ids_postgres() {
    ids_and_columns(Backend::Postgres, IdKind::String).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uuid_ids_postgres() {
    ids_and_columns(Backend::Postgres, IdKind::Uuid).await;
}

#[cfg(feature = "mysql")]
#[tokio::test(flavor = "multi_thread")]
async fn string_ids_mysql() {
    ids_and_columns(Backend::MySql, IdKind::String).await;
}

#[cfg(feature = "mysql")]
#[tokio::test(flavor = "multi_thread")]
async fn uuid_ids_mysql() {
    ids_and_columns(Backend::MySql, IdKind::Uuid).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn string_ids_sqlite() {
    ids_and_columns(Backend::Sqlite, IdKind::String).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn uuid_ids_sqlite() {
    ids_and_columns(Backend::Sqlite, IdKind::Uuid).await;
}
