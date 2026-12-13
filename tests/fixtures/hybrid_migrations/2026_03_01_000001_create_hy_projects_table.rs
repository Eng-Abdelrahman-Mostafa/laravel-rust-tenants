use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("hy_projects", |table| {
            table.id();
            table.big_integer("tenant_id");
            table.string("name");
        })
        .await?;
    tenancy::rls::enable(tx, &tenancy::rls::Policy::new("hy_projects")).await
}
