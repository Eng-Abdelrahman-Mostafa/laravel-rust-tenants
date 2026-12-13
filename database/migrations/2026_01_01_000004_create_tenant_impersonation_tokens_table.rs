use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    let config = crate::migrations::config();
    let id_kind = config.id_kind;
    tx.schema()
        .create(&config.tokens_table, |table| {
            table.id();
            table.string("token_hash").unique();
            crate::migrations::tenant_id_column(table, id_kind);
            table.string("user_id");
            table.string("guard").nullable();
            table.string("redirect_to").nullable();
            table.string("impersonator").nullable();
            table.timestamp("expires_at");
            table.timestamp("used_at").nullable();
            table.timestamp("created_at").nullable();
        })
        .await
}
