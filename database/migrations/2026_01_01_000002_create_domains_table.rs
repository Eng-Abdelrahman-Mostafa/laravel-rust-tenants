use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    let config = crate::migrations::config();
    let id_kind = config.id_kind;
    tx.schema()
        .create(&config.domains_table, |table| {
            table.id();
            table.string("domain").unique();
            crate::migrations::tenant_id_column(table, id_kind);
            table.string("kind").default("frontend");
            table.boolean("is_primary").default(false);
            table.timestamps();
            table.index(["tenant_id", "kind"]);
        })
        .await
}
