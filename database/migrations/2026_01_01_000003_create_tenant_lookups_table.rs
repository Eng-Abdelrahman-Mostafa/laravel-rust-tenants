use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    let config = crate::migrations::config();
    let id_kind = config.id_kind;
    tx.schema()
        .create(&config.lookups_table, |table| {
            table.id();
            table.string("source");
            table.string("external_id");
            crate::migrations::tenant_id_column(table, id_kind);
            table.timestamp("created_at").nullable();
            table.unique(["source", "external_id"]);
        })
        .await
}
