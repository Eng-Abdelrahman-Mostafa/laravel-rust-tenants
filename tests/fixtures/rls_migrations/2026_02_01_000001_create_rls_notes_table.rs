use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("rls_notes", |table| {
            table.id();
            table.big_integer("tenant_id");
            table.string("body");
        })
        .await?;
    tenancy::rls::enable(tx, &tenancy::rls::Policy::new("rls_notes")).await
}
