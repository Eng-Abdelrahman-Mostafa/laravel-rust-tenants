use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("synced_users", |table| {
            table.string("global_id").unique();
            table.string("name");
            table.string("email").nullable();
        })
        .await
}
