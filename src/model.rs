//! The `Tenant` and `Domain` records.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::TenancyError;
use crate::id::TenantId;

/// Keys inside `tenants.data` that the package itself reads. Applications may use any other key.
pub mod keys {
    /// Overrides the generated database name for database-per-tenant.
    pub const DATABASE_NAME: &str = "tenancy_db_name";
    /// Overrides the generated schema name for schema-per-tenant.
    pub const SCHEMA_NAME: &str = "tenancy_schema_name";
    /// Maintenance mode state, an object written by [`Tenant::set_maintenance`](super::Tenant::set_maintenance).
    pub const MAINTENANCE: &str = "tenancy_maintenance";
    /// Per-tenant storage settings (`{"root": ..}` or `{"bucket": .., "region": ..}`).
    pub const STORAGE: &str = "tenancy_storage";
    /// Per-tenant config overrides, an object of `key -> value`.
    pub const OVERRIDES: &str = "tenancy_overrides";
    /// IANA time zone used by tenant-local scheduling and the `timezone` override.
    pub const TIMEZONE: &str = "timezone";
    /// Locale used by the `locale` override.
    pub const LOCALE: &str = "locale";
    /// Where the tenant lives under hybrid isolation: `shared` or `dedicated`.
    pub const PLACEMENT: &str = "tenancy_placement";
    /// The tenant's read replicas, replacing `TENANCY_READ_HOSTS`: a comma-separated string or an
    /// array of strings. Empty: no replicas.
    pub const READ_HOSTS: &str = "tenancy_read_hosts";
}

/// A tenant: an id, an optional type, the application's own extra columns, and a JSON `data`
/// column.
///
/// `data` is a first-class JSON object. Reading and writing it never moves values between
/// columns and `data`, and nothing is silently dropped: [`set`](Self::set) writes `data`,
/// [`set_column`](Self::set_column) writes a declared custom column and fails for an undeclared one.
/// Persist changes with [`TenantStore::save`](crate::store::TenantStore::save), or patch `data`
/// atomically with [`TenantStore::merge_data`](crate::store::TenantStore::merge_data).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Tenant {
    /// The primary key.
    pub id: TenantId,
    /// An optional classification (`school`, `academy`, ...) used by `--type=` selection and
    /// tenant-filtered scheduling.
    pub tenant_type: Option<String>,
    /// The JSON `data` column.
    pub data: Map<String, Value>,
    /// Values of the custom columns declared in [`TenancyConfig::custom_columns`](crate::config::TenancyConfig::custom_columns).
    pub columns: BTreeMap<String, Value>,
}

impl Tenant {
    /// A tenant with an id and nothing else.
    #[must_use]
    pub fn new(id: impl Into<TenantId>) -> Self {
        Self {
            id: id.into(),
            tenant_type: None,
            data: Map::new(),
            columns: BTreeMap::new(),
        }
    }

    /// Builder-style type setter.
    #[must_use]
    pub fn with_type(mut self, tenant_type: impl Into<String>) -> Self {
        self.tenant_type = Some(tenant_type.into());
        self
    }

    /// Builder-style `data` setter.
    #[must_use]
    pub fn with(mut self, key: &str, value: impl Serialize) -> Self {
        self.set(key, value);
        self
    }

    /// Read a `data` key as `T`. Returns `None` when the key is missing or doesn't decode.
    #[must_use]
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.data
            .get(key)
            .and_then(|value| serde_json::from_value(value.clone()).ok())
    }

    /// Write a `data` key. A value that fails to serialize is stored as `null` rather than lost
    /// silently; serialization of plain data types never fails.
    pub fn set(&mut self, key: &str, value: impl Serialize) {
        self.data.insert(
            key.to_owned(),
            serde_json::to_value(value).unwrap_or(Value::Null),
        );
    }

    /// Remove a `data` key, returning its old value.
    pub fn forget(&mut self, key: &str) -> Option<Value> {
        self.data.remove(key)
    }

    /// Read a custom column.
    #[must_use]
    pub fn column<T: DeserializeOwned>(&self, name: &str) -> Option<T> {
        self.columns
            .get(name)
            .and_then(|value| serde_json::from_value(value.clone()).ok())
    }

    /// Write a custom column. The column must be declared in `declared` (the configured custom
    /// columns); writing an undeclared column is an error instead of a silent move into `data`.
    ///
    /// # Errors
    ///
    /// Returns [`TenancyError::Config`] when the column isn't declared.
    pub fn set_column(
        &mut self,
        declared: &[String],
        name: &str,
        value: impl Serialize,
    ) -> Result<(), TenancyError> {
        if !declared.iter().any(|column| column == name) {
            return Err(TenancyError::Config(format!(
                "`{name}` is not a declared tenant column; declare it in TenancyConfig::custom_columns or store it in `data`"
            )));
        }
        self.columns.insert(
            name.to_owned(),
            serde_json::to_value(value).unwrap_or(Value::Null),
        );
        Ok(())
    }

    /// The tenant's maintenance state, if maintenance mode is on.
    #[must_use]
    pub fn maintenance(&self) -> Option<Maintenance> {
        self.get::<Maintenance>(keys::MAINTENANCE)
    }

    /// Turn maintenance mode on (`Some`) or off (`None`) in `data`. Persist with
    /// [`TenantStore::save`](crate::store::TenantStore::save).
    pub fn set_maintenance(&mut self, maintenance: Option<Maintenance>) {
        match maintenance {
            Some(state) => self.set(keys::MAINTENANCE, state),
            None => {
                self.forget(keys::MAINTENANCE);
            }
        }
    }

    /// The tenant's IANA time zone, from `data.timezone`.
    #[must_use]
    pub fn timezone(&self) -> Option<String> {
        self.get::<String>(keys::TIMEZONE)
    }
}

/// Per-tenant maintenance mode state, stored in `data`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Maintenance {
    /// A message shown in the 503 response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Seconds for the `Retry-After` header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<u64>,
    /// A bypass secret. Requests that carry it in the `X-Tenancy-Bypass` header or the
    /// `tenancy_bypass` cookie pass through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>,
}

/// What a domain is used for. Stored as text, so applications can add their own kinds.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DomainKind {
    /// The public, student- or customer-facing site.
    Frontend,
    /// The API host.
    Backend,
    /// The admin panel host.
    Admin,
    /// Any other application-defined kind.
    Custom(String),
}

impl DomainKind {
    /// The stored text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            DomainKind::Frontend => "frontend",
            DomainKind::Backend => "backend",
            DomainKind::Admin => "admin",
            DomainKind::Custom(kind) => kind,
        }
    }

    /// Parse stored text.
    #[must_use]
    pub fn parse(kind: &str) -> Self {
        match kind {
            "frontend" => DomainKind::Frontend,
            "backend" => DomainKind::Backend,
            "admin" => DomainKind::Admin,
            other => DomainKind::Custom(other.to_owned()),
        }
    }
}

impl fmt::Display for DomainKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for DomainKind {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for DomainKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(DomainKind::parse(&String::deserialize(deserializer)?))
    }
}

/// A host name attached to a tenant. A tenant may have several, of different kinds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Domain {
    /// The row id.
    pub id: i64,
    /// The host, lower-cased, without port (`acme.example.com`).
    pub domain: String,
    /// The owning tenant.
    pub tenant_id: TenantId,
    /// What the host is used for.
    pub kind: DomainKind,
    /// Whether this is the tenant's primary host of its kind.
    pub is_primary: bool,
}

/// Normalize a host for storage and lookup: lower-case, no port, no trailing dot.
#[must_use]
pub fn normalize_host(host: &str) -> String {
    let host = host.trim().trim_end_matches('.');
    let host = if host.starts_with('[') {
        host.split(']')
            .next()
            .map_or(host, |h| h.trim_start_matches('['))
    } else {
        host.split(':').next().unwrap_or(host)
    };
    host.to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_round_trips_and_columns_are_declared() {
        let mut tenant = Tenant::new(1).with("plan", "pro");
        assert_eq!(tenant.get::<String>("plan").as_deref(), Some("pro"));
        let declared = vec!["plan_id".to_owned()];
        assert!(tenant.set_column(&declared, "plan_id", 3).is_ok());
        assert!(tenant.set_column(&declared, "undeclared", 3).is_err());
        assert_eq!(tenant.column::<i64>("plan_id"), Some(3));
        // Writing data never touches columns and vice versa.
        assert!(!tenant.data.contains_key("plan_id"));
    }

    #[test]
    fn maintenance_toggles() {
        let mut tenant = Tenant::new(1);
        assert!(tenant.maintenance().is_none());
        tenant.set_maintenance(Some(Maintenance {
            message: Some("Upgrading".into()),
            ..Default::default()
        }));
        assert_eq!(
            tenant.maintenance().unwrap().message.as_deref(),
            Some("Upgrading")
        );
        tenant.set_maintenance(None);
        assert!(tenant.maintenance().is_none());
    }

    #[test]
    fn hosts_are_normalized() {
        assert_eq!(normalize_host("Acme.Example.com:8080"), "acme.example.com");
        assert_eq!(normalize_host("acme.example.com."), "acme.example.com");
        assert_eq!(normalize_host("[::1]:80"), "::1");
    }

    #[test]
    fn domain_kinds_round_trip() {
        for kind in ["frontend", "backend", "admin", "teacher"] {
            assert_eq!(DomainKind::parse(kind).as_str(), kind);
        }
    }
}
