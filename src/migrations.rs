//! The central migrations: `tenants`, `domains`, `tenant_lookups` and
//! `tenant_impersonation_tokens`.
//!
//! They read [`TenancyConfig`] for table names and the id kind, so set those before migrating.
//! Add your custom tenant columns in a migration of your own that alters the tenants table, and
//! list them in [`TenancyConfig::custom_columns`].

use crate::config::TenancyConfig;
use crate::id::IdKind;

laravel::db::migrations!(fn central_migrations = "database/migrations");

/// The central migrations, for `app.migrations().add(..)`.
#[must_use]
pub fn central() -> laravel::db::Migrations {
    central_migrations()
}

pub(crate) fn config() -> TenancyConfig {
    laravel::config()
        .get::<TenancyConfig>()
        .cloned()
        .unwrap_or_default()
}

pub(crate) fn tenant_id_column(table: &mut laravel::db::schema::Blueprint, kind: IdKind) {
    match kind {
        IdKind::BigInt => {
            table.big_integer("tenant_id").index();
        }
        IdKind::String | IdKind::Uuid => {
            table.string("tenant_id").index();
        }
    }
}
