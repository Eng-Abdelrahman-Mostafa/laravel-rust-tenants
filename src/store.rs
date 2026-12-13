//! The central repository of tenants, domains and external-id lookups.
//!
//! Every method runs on the central connection explicitly, so it works the same inside and outside
//! a tenant scope.

use std::collections::BTreeMap;

use laravel::db::{Connection, Driver, Row, Value};
use serde_json::{Map, Value as Json};

use crate::error::{Result, TenancyError};
use crate::events;
use crate::id::{IdKind, TenantId};
use crate::model::{Domain, DomainKind, Tenant, normalize_host};
use crate::sql::{Placeholders, quote_identifier, trusted};
use crate::tenancy::Tenancy;

/// SQL text plus its bindings, built with driver-native placeholders.
pub(crate) struct Statement {
    pub(crate) sql: String,
    pub(crate) bindings: Vec<Value<'static>>,
    placeholders: Placeholders,
}

impl Statement {
    pub(crate) fn new(driver: Driver) -> Self {
        Self {
            sql: String::new(),
            bindings: Vec::new(),
            placeholders: Placeholders::new(driver),
        }
    }

    pub(crate) fn push(&mut self, sql: &str) -> &mut Self {
        self.sql.push_str(sql);
        self
    }

    /// Append a placeholder and its value.
    pub(crate) fn bind(&mut self, value: Value<'static>) -> &mut Self {
        let placeholder = self.placeholders.next_placeholder();
        self.sql.push_str(&placeholder);
        self.bindings.push(value);
        self
    }

    pub(crate) fn query(self, connection: &Connection) -> laravel::db::Query<'static> {
        let mut query = connection.query(trusted(self.sql));
        for value in self.bindings {
            query = query.bind(value);
        }
        query
    }
}

/// Convert to an owned bind value.
pub(crate) fn val<T: Into<Value<'static>>>(value: T) -> Value<'static> {
    value.into()
}

pub(crate) fn id_value(id: &TenantId) -> Value<'static> {
    match id {
        TenantId::Int(id) => val(*id),
        TenantId::Str(id) => val(id.clone()),
    }
}

fn json_value(driver: Driver, value: &Json) -> Value<'static> {
    match driver {
        // SQLite stores JSON as text.
        Driver::Sqlite => val(value.to_string()),
        _ => Value::json(value.clone()),
    }
}

/// Decode a column of unknown type into JSON: text, integer, float, boolean or JSON.
pub(crate) fn decode_any(row: &Row, column: &str) -> Json {
    if let Ok(value) = row.try_get::<Option<String>>(column) {
        return value.map_or(Json::Null, Json::String);
    }
    if let Ok(value) = row.try_get::<Option<i64>>(column) {
        return value.map_or(Json::Null, Json::from);
    }
    if let Ok(value) = row.try_get::<Option<f64>>(column) {
        return value.map_or(Json::Null, Json::from);
    }
    if let Ok(value) = row.try_get::<Option<bool>>(column) {
        return value.map_or(Json::Null, Json::Bool);
    }
    row.try_get::<Option<Json>>(column)
        .ok()
        .flatten()
        .unwrap_or(Json::Null)
}

fn decode_json_object(row: &Row, column: &str) -> Map<String, Json> {
    let value = match row.try_get::<Option<Json>>(column) {
        Ok(value) => value,
        // SQLite returns the JSON as text.
        Err(_) => row
            .try_get::<Option<String>>(column)
            .ok()
            .flatten()
            .and_then(|text| serde_json::from_str(&text).ok()),
    };
    match value {
        Some(Json::Object(object)) => object,
        _ => Map::new(),
    }
}

pub(crate) fn decode_id(row: &Row, column: &str, kind: IdKind) -> Result<TenantId> {
    Ok(match kind {
        IdKind::BigInt => TenantId::Int(row.try_get::<i64>(column)?),
        IdKind::String | IdKind::Uuid => match row.try_get::<String>(column) {
            Ok(id) => TenantId::Str(id),
            // A uuid column on PostgreSQL.
            Err(_) => TenantId::Str(row.try_get::<laravel::str::Uuid>(column)?.to_string()),
        },
    })
}

/// The repository. Get one with [`Tenancy::store`].
#[derive(Debug, Clone)]
pub struct TenantStore {
    tenancy: Tenancy,
}

impl TenantStore {
    pub(crate) fn new(tenancy: Tenancy) -> Self {
        Self { tenancy }
    }

    /// The tenancy service this store belongs to.
    #[must_use]
    pub fn tenancy(&self) -> &Tenancy {
        &self.tenancy
    }

    fn connection(&self) -> Result<Connection> {
        self.tenancy.central_db()
    }

    fn table(&self, driver: Driver, name: &str) -> Result<String> {
        Ok(quote_identifier(driver, name)?)
    }

    fn select_columns(&self, driver: Driver) -> Result<String> {
        let mut columns = vec![
            quote_identifier(driver, "id")?,
            quote_identifier(driver, "tenant_type")?,
            quote_identifier(driver, "data")?,
        ];
        for column in &self.tenancy.config().custom_columns {
            columns.push(quote_identifier(driver, column)?);
        }
        Ok(columns.join(", "))
    }

    fn hydrate(&self, row: &Row) -> Result<Tenant> {
        let config = self.tenancy.config();
        let mut columns = BTreeMap::new();
        for column in &config.custom_columns {
            columns.insert(column.clone(), decode_any(row, column));
        }
        Ok(Tenant {
            id: decode_id(row, "id", config.id_kind)?,
            tenant_type: row.try_get::<Option<String>>("tenant_type")?,
            data: decode_json_object(row, "data"),
            columns,
        })
    }

    /// Find a tenant by id.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn find(&self, id: &TenantId) -> Result<Option<Tenant>> {
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "SELECT {} FROM {} WHERE id = ",
                self.select_columns(driver)?,
                self.table(driver, &self.tenancy.config().tenants_table)?
            ))
            .bind(id_value(id));
        match statement.query(&connection).select_one().await? {
            Some(row) => Ok(Some(self.hydrate(&row)?)),
            None => Ok(None),
        }
    }

    /// Find a tenant by id or fail with [`TenancyError::TenantNotFound`].
    ///
    /// # Errors
    ///
    /// Fails when the tenant doesn't exist.
    pub async fn find_or_fail(&self, id: &TenantId) -> Result<Tenant> {
        self.find(id)
            .await?
            .ok_or_else(|| TenancyError::TenantNotFound(id.to_string()).into())
    }

    /// Every tenant, ordered by id. Pass a type to filter.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn all(&self, tenant_type: Option<&str>) -> Result<Vec<Tenant>> {
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement.push(&format!(
            "SELECT {} FROM {}",
            self.select_columns(driver)?,
            self.table(driver, &self.tenancy.config().tenants_table)?
        ));
        if let Some(tenant_type) = tenant_type {
            statement
                .push(" WHERE tenant_type = ")
                .bind(val(tenant_type.to_owned()));
        }
        statement.push(" ORDER BY id");
        let rows = statement.query(&connection).select().await?;
        rows.iter().map(|row| self.hydrate(row)).collect()
    }

    /// Insert a tenant.
    ///
    /// With big-integer ids, pass `TenantId::Int(0)` to let the database assign one; with UUID ids,
    /// pass an empty string to generate one. Dispatches `TenantCreating` (a listener error aborts)
    /// and `TenantCreated`. Use [`Provisioner`](crate::provision::Provisioner) to also create the
    /// tenant's database and run its migrations.
    ///
    /// # Errors
    ///
    /// Fails when a `TenantCreating` listener fails, the id is invalid, or the insert fails.
    pub async fn create(&self, mut tenant: Tenant) -> Result<Tenant> {
        let config = self.tenancy.config();
        match (&tenant.id, config.id_kind) {
            (TenantId::Str(id), IdKind::Uuid) if id.is_empty() => tenant.id = TenantId::new_uuid(),
            (TenantId::Str(id), kind @ (IdKind::Uuid | IdKind::String)) => {
                tenant.id = TenantId::parse(kind, id)?;
            }
            (TenantId::Int(_), IdKind::BigInt) => {}
            (id, _) => return Err(TenancyError::InvalidTenantId(id.to_string()).into()),
        }
        for column in tenant.columns.keys() {
            if !config.custom_columns.contains(column) {
                return Err(TenancyError::Config(format!(
                    "`{column}` is not a declared tenant column"
                ))
                .into());
            }
        }
        events::dispatch(events::TenantCreating {
            tenant: tenant.clone(),
        })
        .await?;

        let connection = self.connection()?;
        let driver = connection.driver();
        let auto_id = tenant.id == TenantId::Int(0);
        let mut names = Vec::new();
        let mut values = Vec::new();
        if !auto_id {
            names.push(quote_identifier(driver, "id")?);
            values.push(id_value(&tenant.id));
        }
        names.push(quote_identifier(driver, "tenant_type")?);
        values.push(val(tenant.tenant_type.clone()));
        names.push(quote_identifier(driver, "data")?);
        values.push(json_value(driver, &Json::Object(tenant.data.clone())));
        for (column, value) in &tenant.columns {
            names.push(quote_identifier(driver, column)?);
            values.push(column_value(driver, value));
        }
        let mut statement = Statement::new(driver);
        statement.push(&format!(
            "INSERT INTO {} ({}, created_at, updated_at) VALUES (",
            self.table(driver, &config.tenants_table)?,
            names.join(", ")
        ));
        for (index, value) in values.into_iter().enumerate() {
            if index > 0 {
                statement.push(", ");
            }
            statement.bind(value);
        }
        statement.push(", CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)");
        if auto_id && !matches!(driver, Driver::MySql | Driver::MariaDb) {
            statement.push(" RETURNING id");
        }
        if auto_id {
            let id = statement
                .query(&connection)
                .insert_returning_id()
                .await?
                .ok_or_else(|| TenancyError::Config("the database returned no tenant id".into()))?;
            tenant.id = TenantId::Int(id);
        } else {
            statement.query(&connection).insert().await?;
        }
        events::notify(events::TenantCreated {
            tenant: tenant.clone(),
        })
        .await;
        Ok(tenant)
    }

    /// Write the tenant's type, custom columns and whole `data` object.
    ///
    /// # Errors
    ///
    /// Fails when the tenant doesn't exist or a column isn't declared.
    pub async fn save(&self, tenant: &Tenant) -> Result<()> {
        let config = self.tenancy.config();
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "UPDATE {} SET tenant_type = ",
                self.table(driver, &config.tenants_table)?
            ))
            .bind(val(tenant.tenant_type.clone()))
            .push(", data = ")
            .bind(json_value(driver, &Json::Object(tenant.data.clone())));
        for (column, value) in &tenant.columns {
            if !config.custom_columns.contains(column) {
                return Err(TenancyError::Config(format!(
                    "`{column}` is not a declared tenant column"
                ))
                .into());
            }
            statement
                .push(&format!(", {} = ", quote_identifier(driver, column)?))
                .bind(column_value(driver, value));
        }
        statement
            .push(", updated_at = CURRENT_TIMESTAMP WHERE id = ")
            .bind(id_value(&tenant.id));
        if statement.query(&connection).update().await? == 0 {
            return Err(TenancyError::TenantNotFound(tenant.id.to_string()).into());
        }
        crate::resolver::invalidate_tenant(&tenant.id);
        events::notify(events::TenantUpdated {
            tenant: tenant.clone(),
        })
        .await;
        Ok(())
    }

    /// Atomically merge `patch` into the tenant's `data` in the database, without reading it
    /// first. Keys set to `null` are removed. Concurrent patches of different keys don't overwrite
    /// each other, unlike read-modify-[`save`](Self::save).
    ///
    /// # Errors
    ///
    /// Fails when the tenant doesn't exist.
    pub async fn merge_data(&self, id: &TenantId, patch: Map<String, Json>) -> Result<()> {
        let config = self.tenancy.config();
        let connection = self.connection()?;
        let driver = connection.driver();
        let table = self.table(driver, &config.tenants_table)?;
        let mut statement = Statement::new(driver);
        match driver {
            Driver::Postgres => {
                let (removed, set): (Vec<_>, Vec<_>) =
                    patch.into_iter().partition(|(_, value)| value.is_null());
                let set: Map<String, Json> = set.into_iter().collect();
                statement
                    .push(&format!(
                        "UPDATE {table} SET data = (COALESCE(data, '{{}}'::jsonb) || "
                    ))
                    .bind(Value::json(Json::Object(set)))
                    .push("::jsonb)");
                for (key, _) in removed {
                    statement.push(" - ").bind(val(key)).push("::text");
                }
            }
            Driver::MySql | Driver::MariaDb => {
                statement
                    .push(&format!(
                        "UPDATE {table} SET data = JSON_MERGE_PATCH(COALESCE(data, JSON_OBJECT()), "
                    ))
                    .bind(val(Json::Object(patch).to_string()))
                    .push(")");
            }
            Driver::Sqlite => {
                statement
                    .push(&format!(
                        "UPDATE {table} SET data = json_patch(COALESCE(data, '{{}}'), "
                    ))
                    .bind(val(Json::Object(patch).to_string()))
                    .push(")");
            }
        }
        statement
            .push(", updated_at = CURRENT_TIMESTAMP WHERE id = ")
            .bind(id_value(id));
        if statement.query(&connection).update().await? == 0 {
            return Err(TenancyError::TenantNotFound(id.to_string()).into());
        }
        crate::resolver::invalidate_tenant(id);
        Ok(())
    }

    /// Delete the tenant row and its domains and lookups. This does **not** drop its database,
    /// schema, files or cache; use [`purge`](crate::purge) for a full, guarded teardown.
    ///
    /// # Errors
    ///
    /// Fails when a `TenantDeleting` listener fails or the delete fails.
    pub async fn delete(&self, tenant: &Tenant) -> Result<()> {
        events::dispatch(events::TenantDeleting {
            tenant: tenant.clone(),
        })
        .await?;
        self.delete_row(tenant).await
    }

    /// Delete the row, domains and lookups without dispatching `TenantDeleting` (purge dispatched
    /// it before tearing anything down).
    pub(crate) async fn delete_row(&self, tenant: &Tenant) -> Result<()> {
        let config = self.tenancy.config();
        let connection = self.connection()?;
        let driver = connection.driver();
        for table in [&config.domains_table, &config.lookups_table] {
            let mut statement = Statement::new(driver);
            statement
                .push(&format!(
                    "DELETE FROM {} WHERE tenant_id = ",
                    self.table(driver, table)?
                ))
                .bind(id_value(&tenant.id));
            statement.query(&connection).delete().await?;
        }
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "DELETE FROM {} WHERE id = ",
                self.table(driver, &config.tenants_table)?
            ))
            .bind(id_value(&tenant.id));
        statement.query(&connection).delete().await?;
        crate::resolver::invalidate_tenant(&tenant.id);
        events::notify(events::TenantDeleted {
            tenant_id: tenant.id.clone(),
        })
        .await;
        Ok(())
    }

    fn hydrate_domain(&self, row: &Row) -> Result<Domain> {
        Ok(Domain {
            id: row.try_get::<i64>("id")?,
            domain: row.try_get::<String>("domain")?,
            tenant_id: decode_id(row, "tenant_id", self.tenancy.config().id_kind)?,
            kind: DomainKind::parse(&row.try_get::<String>("kind")?),
            is_primary: row.try_get::<bool>("is_primary").unwrap_or_else(|_| {
                // MySQL and SQLite booleans are integers.
                row.try_get::<i64>("is_primary")
                    .is_ok_and(|value| value != 0)
            }),
        })
    }

    /// The tenant's domains, primary first.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn domains(&self, id: &TenantId) -> Result<Vec<Domain>> {
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "SELECT id, domain, tenant_id, kind, is_primary FROM {} WHERE tenant_id = ",
                self.table(driver, &self.tenancy.config().domains_table)?
            ))
            .bind(id_value(id))
            .push(" ORDER BY is_primary DESC, id");
        let rows = statement.query(&connection).select().await?;
        rows.iter().map(|row| self.hydrate_domain(row)).collect()
    }

    /// Attach a host to a tenant.
    ///
    /// # Errors
    ///
    /// Fails with [`TenancyError::DomainTaken`] when another tenant (or this one) already has it,
    /// or when the host is a central domain.
    pub async fn add_domain(
        &self,
        id: &TenantId,
        host: &str,
        kind: DomainKind,
        is_primary: bool,
    ) -> Result<Domain> {
        let host = normalize_host(host);
        if host.is_empty() || self.tenancy.config().is_central_host(&host) {
            return Err(TenancyError::Refused(format!("`{host}` can't be a tenant domain")).into());
        }
        if self.find_domain(&host).await?.is_some() {
            return Err(TenancyError::DomainTaken(host).into());
        }
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "INSERT INTO {} (domain, tenant_id, kind, is_primary, created_at, updated_at) VALUES (",
                self.table(driver, &self.tenancy.config().domains_table)?
            ))
            .bind(val(host.clone()))
            .push(", ")
            .bind(id_value(id))
            .push(", ")
            .bind(val(kind.as_str().to_owned()))
            .push(", ")
            .bind(val(is_primary))
            .push(", CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)");
        if !matches!(driver, Driver::MySql | Driver::MariaDb) {
            statement.push(" RETURNING id");
        }
        let domain_id = statement
            .query(&connection)
            .insert_returning_id()
            .await?
            .unwrap_or_default();
        let domain = Domain {
            id: domain_id,
            domain: host.clone(),
            tenant_id: id.clone(),
            kind,
            is_primary,
        };
        crate::resolver::invalidate_host(&host);
        events::notify(events::DomainCreated {
            domain: domain.clone(),
        })
        .await;
        Ok(domain)
    }

    /// Change a domain's host, kind or primary flag.
    ///
    /// # Errors
    ///
    /// Fails when the domain doesn't exist or the new host is taken.
    pub async fn update_domain(
        &self,
        host: &str,
        new_host: Option<&str>,
        kind: Option<DomainKind>,
        is_primary: Option<bool>,
    ) -> Result<Domain> {
        let host = normalize_host(host);
        let mut domain = self
            .find_domain(&host)
            .await?
            .ok_or_else(|| TenancyError::Refused(format!("`{host}` is not a tenant domain")))?;
        if let Some(new_host) = new_host
            .map(normalize_host)
            .filter(|new_host| *new_host != host)
        {
            if self.tenancy.config().is_central_host(&new_host) {
                return Err(TenancyError::Refused(format!(
                    "`{new_host}` can't be a tenant domain"
                ))
                .into());
            }
            if self.find_domain(&new_host).await?.is_some() {
                return Err(TenancyError::DomainTaken(new_host).into());
            }
            domain.domain = new_host;
        }
        if let Some(kind) = kind {
            domain.kind = kind;
        }
        if let Some(is_primary) = is_primary {
            domain.is_primary = is_primary;
        }
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "UPDATE {} SET domain = ",
                self.table(driver, &self.tenancy.config().domains_table)?
            ))
            .bind(val(domain.domain.clone()))
            .push(", kind = ")
            .bind(val(domain.kind.as_str().to_owned()))
            .push(", is_primary = ")
            .bind(val(domain.is_primary))
            .push(", updated_at = CURRENT_TIMESTAMP WHERE id = ")
            .bind(val(domain.id));
        statement.query(&connection).update().await?;
        crate::resolver::invalidate_host(&host);
        crate::resolver::invalidate_host(&domain.domain);
        events::notify(events::DomainUpdated {
            domain: domain.clone(),
            previous_host: host,
        })
        .await;
        Ok(domain)
    }

    /// Detach a host. Returns whether it existed.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn remove_domain(&self, host: &str) -> Result<bool> {
        let host = normalize_host(host);
        let Some(domain) = self.find_domain(&host).await? else {
            return Ok(false);
        };
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "DELETE FROM {} WHERE id = ",
                self.table(driver, &self.tenancy.config().domains_table)?
            ))
            .bind(val(domain.id));
        statement.query(&connection).delete().await?;
        crate::resolver::invalidate_host(&host);
        events::notify(events::DomainDeleted { domain }).await;
        Ok(true)
    }

    /// The domain record of a host.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn find_domain(&self, host: &str) -> Result<Option<Domain>> {
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "SELECT id, domain, tenant_id, kind, is_primary FROM {} WHERE domain = ",
                self.table(driver, &self.tenancy.config().domains_table)?
            ))
            .bind(val(normalize_host(host)));
        match statement.query(&connection).select_one().await? {
            Some(row) => Ok(Some(self.hydrate_domain(&row)?)),
            None => Ok(None),
        }
    }

    /// The tenant that owns a host.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn find_by_domain(&self, host: &str) -> Result<Option<Tenant>> {
        match self.find_domain(host).await? {
            Some(domain) => self.find(&domain.tenant_id).await,
            None => Ok(None),
        }
    }

    /// Map an external id from `source` (a payment provider's account id, a webhook's workspace
    /// id) to a tenant, replacing an existing mapping.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn set_lookup(&self, source: &str, external_id: &str, id: &TenantId) -> Result<()> {
        self.remove_lookup(source, external_id).await?;
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "INSERT INTO {} (source, external_id, tenant_id, created_at) VALUES (",
                self.table(driver, &self.tenancy.config().lookups_table)?
            ))
            .bind(val(source.to_owned()))
            .push(", ")
            .bind(val(external_id.to_owned()))
            .push(", ")
            .bind(id_value(id))
            .push(", CURRENT_TIMESTAMP)");
        statement.query(&connection).insert().await?;
        crate::resolver::invalidate_key(&lookup_key(source, external_id));
        Ok(())
    }

    /// Remove a lookup mapping. Returns whether it existed.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn remove_lookup(&self, source: &str, external_id: &str) -> Result<bool> {
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "DELETE FROM {} WHERE source = ",
                self.table(driver, &self.tenancy.config().lookups_table)?
            ))
            .bind(val(source.to_owned()))
            .push(" AND external_id = ")
            .bind(val(external_id.to_owned()));
        let removed = statement.query(&connection).delete().await? > 0;
        crate::resolver::invalidate_key(&lookup_key(source, external_id));
        Ok(removed)
    }

    /// The tenant an external id maps to.
    ///
    /// # Errors
    ///
    /// Fails on database errors.
    pub async fn find_by_lookup(&self, source: &str, external_id: &str) -> Result<Option<Tenant>> {
        let connection = self.connection()?;
        let driver = connection.driver();
        let mut statement = Statement::new(driver);
        statement
            .push(&format!(
                "SELECT tenant_id FROM {} WHERE source = ",
                self.table(driver, &self.tenancy.config().lookups_table)?
            ))
            .bind(val(source.to_owned()))
            .push(" AND external_id = ")
            .bind(val(external_id.to_owned()));
        let Some(row) = statement.query(&connection).select_one().await? else {
            return Ok(None);
        };
        let id = decode_id(&row, "tenant_id", self.tenancy.config().id_kind)?;
        self.find(&id).await
    }
}

pub(crate) fn lookup_key(source: &str, external_id: &str) -> String {
    format!("lookup:{source}:{external_id}")
}

fn column_value(driver: Driver, value: &Json) -> Value<'static> {
    match value {
        Json::Null => val(Option::<String>::None),
        Json::Bool(value) => val(*value),
        Json::Number(number) => number
            .as_i64()
            .map(val)
            .or_else(|| number.as_f64().map(val))
            .unwrap_or_else(|| val(number.to_string())),
        Json::String(text) => val(text.clone()),
        Json::Array(_) | Json::Object(_) => json_value(driver, value),
    }
}
