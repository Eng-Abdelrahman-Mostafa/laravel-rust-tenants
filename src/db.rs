//! Database helpers that follow the current scope.

use laravel::db::{Connection, Transaction};

use crate::bootstrap::database::RlsTenant;
use crate::error::Result;
use crate::sql::trusted;

/// The current scope's connection: the tenant connection inside a tenant scope (database, schema
/// or RLS session-pool mode), the application's default connection otherwise.
///
/// # Errors
///
/// Fails when the connection isn't registered.
pub fn connection() -> Result<Connection> {
    match crate::context::frame().and_then(|frame| frame.scope.connection().map(ToOwned::to_owned))
    {
        Some(name) => laravel::db::connection(&name),
        None => laravel::db::default_connection(),
    }
}

/// Run `callback` in a transaction on the current scope's connection.
///
/// Under [`RowLevelSecurity`](crate::bootstrap::RowLevelSecurity) the transaction first runs
/// `set_config('<setting>', '<tenant id>', true)`, PostgreSQL's function form of
/// `SET LOCAL app.tenant_id = ...`: the setting lasts exactly as long as the transaction and can't
/// leak to the next user of the pooled connection. This is the only way to query in
/// [`RlsMode::TransactionLocal`](crate::bootstrap::database::RlsMode::TransactionLocal).
///
/// # Errors
///
/// Fails when the transaction or the callback fails; the transaction is rolled back.
pub async fn transaction<T, F>(callback: F) -> Result<T>
where
    F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T>,
{
    let rls = crate::scoped::<RlsTenant>();
    connection()?
        .transaction(async move |tx: &mut Transaction<'_>| {
            if let Some(rls) = rls {
                tx.query(trusted("SELECT set_config($1, $2, true)".to_owned()))
                    .bind(rls.setting.clone())
                    .bind(rls.tenant_id.clone())
                    .statement()
                    .await?;
            }
            callback(tx).await
        })
        .await
}
