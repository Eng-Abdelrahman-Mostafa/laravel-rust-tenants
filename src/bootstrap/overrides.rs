//! Per-tenant configuration overrides.
//!
//! The framework's configuration is an immutable, application-wide `Arc<Config>`, so a tenant
//! can't change `config().mail` for one request without racing every other request. Instead this
//! bootstrapper resolves the tenant's overrides into the scope, and code that needs a
//! tenant-specific value (a mail "from" address, an SMS sender, a broadcast connection, the time
//! zone, the locale) asks [`tenancy::overrides`](crate::overrides) for it, falling back to the
//! application config. Because the values live in the scope, they are reverted when the scope ends
//! by construction, including when it fails, panics or is cancelled; nothing global is ever
//! mutated.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::bootstrap::{Bootstrapper, Scope};
use crate::error::Result;
use crate::model::{Tenant, keys};

/// The resolved overrides of the current scope.
#[derive(Debug, Clone, Default)]
pub struct Overrides {
    values: BTreeMap<String, Value>,
}

impl Overrides {
    /// An override by key (`mail.from`, `timezone`, ...).
    #[must_use]
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.values
            .get(key)
            .and_then(|value| serde_json::from_value(value.clone()).ok())
    }

    /// Every override.
    #[must_use]
    pub fn all(&self) -> &BTreeMap<String, Value> {
        &self.values
    }
}

type Mapper = Arc<dyn Fn(&Tenant) -> Option<Value> + Send + Sync>;

/// Resolves `data.tenancy_overrides` (an object of `key -> value`), `data.timezone` and
/// `data.locale`, plus any mapped keys, into an [`Overrides`] value in the scope.
#[derive(Clone, Default)]
pub struct ConfigOverrides {
    mapped: Vec<(String, Mapper)>,
}

impl std::fmt::Debug for ConfigOverrides {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigOverrides")
            .field(
                "mapped",
                &self.mapped.iter().map(|(key, _)| key).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl ConfigOverrides {
    /// Only the built-in keys.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Map override `key` from the tenant's `data` key `data_key` (e.g. `("mail.from", "mail_from")`).
    #[must_use]
    pub fn map_data(mut self, key: impl Into<String>, data_key: impl Into<String>) -> Self {
        let data_key = data_key.into();
        self.mapped.push((
            key.into(),
            Arc::new(move |tenant: &Tenant| tenant.data.get(&data_key).cloned()),
        ));
        self
    }

    /// Map override `key` from a custom column.
    #[must_use]
    pub fn map_column(mut self, key: impl Into<String>, column: impl Into<String>) -> Self {
        let column = column.into();
        self.mapped.push((
            key.into(),
            Arc::new(move |tenant: &Tenant| tenant.columns.get(&column).cloned()),
        ));
        self
    }

    /// Map override `key` with a function of the tenant.
    #[must_use]
    pub fn map(
        mut self,
        key: impl Into<String>,
        map: impl Fn(&Tenant) -> Option<Value> + Send + Sync + 'static,
    ) -> Self {
        self.mapped.push((key.into(), Arc::new(map)));
        self
    }

    /// Resolve the overrides of `tenant` without a scope.
    #[must_use]
    pub fn resolve(&self, tenant: &Tenant) -> Overrides {
        let mut values = BTreeMap::new();
        if let Some(Value::Object(object)) = tenant.data.get(keys::OVERRIDES) {
            for (key, value) in object {
                values.insert(key.clone(), value.clone());
            }
        }
        for key in [keys::TIMEZONE, keys::LOCALE] {
            if let Some(value) = tenant.data.get(key) {
                values.insert(key.to_owned(), value.clone());
            }
        }
        for (key, map) in &self.mapped {
            if let Some(value) = map(tenant) {
                values.insert(key.clone(), value);
            }
        }
        Overrides { values }
    }
}

#[async_trait]
impl Bootstrapper for ConfigOverrides {
    fn name(&self) -> &'static str {
        "config_overrides"
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> Result<()> {
        scope.insert(self.resolve(tenant));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolves_data_mapped_and_builtin_keys() {
        let mut tenant = Tenant::new(1)
            .with("timezone", "Africa/Cairo")
            .with("mail_from", "acme@example.com");
        tenant.set(keys::OVERRIDES, json!({ "sms.sender": "ACME" }));
        let overrides = ConfigOverrides::new()
            .map_data("mail.from", "mail_from")
            .resolve(&tenant);
        assert_eq!(
            overrides.get::<String>("timezone").as_deref(),
            Some("Africa/Cairo")
        );
        assert_eq!(
            overrides.get::<String>("mail.from").as_deref(),
            Some("acme@example.com")
        );
        assert_eq!(
            overrides.get::<String>("sms.sender").as_deref(),
            Some("ACME")
        );
        assert_eq!(overrides.get::<String>("locale"), None);
    }
}
