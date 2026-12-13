use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    let config = crate::migrations::config();
    let id_kind = config.id_kind;
    tx.schema()
        .create(&config.tenants_table, |table| {
            match id_kind {
                crate::IdKind::BigInt => {
                    table.id();
                }
                crate::IdKind::String | crate::IdKind::Uuid => {
                    table.string("id").primary();
                }
            }
            table.string("tenant_type").nullable().index();
            table.jsonb("data").nullable();
            table.timestamps();
        })
        .await
}
