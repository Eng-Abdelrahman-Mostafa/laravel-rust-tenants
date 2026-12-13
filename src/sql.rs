//! Helpers for the dynamic SQL tenancy needs: identifier validation and quoting, literal quoting,
//! and driver-native placeholders.
//!
//! Database, schema, table and column names can't be bound as parameters, so every identifier that
//! reaches SQL text is validated against a strict pattern first and then quoted. Anything that
//! doesn't match is rejected, never escaped "best effort".

use laravel::db::Driver;

use crate::error::TenancyError;

/// The longest identifier accepted. PostgreSQL truncates at 63 bytes, MySQL at 64.
pub const MAX_IDENTIFIER_LEN: usize = 63;

/// Validate an identifier: ASCII letters, digits and `_`, starting with a letter or `_`, at most
/// [`MAX_IDENTIFIER_LEN`] bytes.
///
/// # Errors
///
/// Returns [`TenancyError::InvalidIdentifier`] when the name doesn't match.
pub fn validate_identifier(name: &str) -> Result<&str, TenancyError> {
    let mut chars = name.chars();
    let valid_start = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    let valid_rest = name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid_start && valid_rest && name.len() <= MAX_IDENTIFIER_LEN {
        Ok(name)
    } else {
        Err(TenancyError::InvalidIdentifier(name.to_owned()))
    }
}

/// Validate, then quote an identifier for `driver` (`"name"` or `` `name` ``).
///
/// # Errors
///
/// Returns [`TenancyError::InvalidIdentifier`] when the name doesn't validate.
pub fn quote_identifier(driver: Driver, name: &str) -> Result<String, TenancyError> {
    validate_identifier(name)?;
    Ok(match driver {
        Driver::MySql | Driver::MariaDb => format!("`{name}`"),
        Driver::Postgres | Driver::Sqlite => format!("\"{name}\""),
    })
}

/// Quote a string literal for embedding in trusted SQL (`'it''s'`). Only used where the framework
/// can't bind (connection `initialize` statements). The value must also pass
/// [`validate_literal`]; this function refuses control characters and backslashes outright.
///
/// # Errors
///
/// Returns [`TenancyError::InvalidTenantId`] for values with characters that are never needed in
/// ids or setting values.
pub fn quote_literal(value: &str) -> Result<String, TenancyError> {
    validate_literal(value)?;
    Ok(format!("'{}'", value.replace('\'', "''")))
}

/// Accept only printable ASCII without backslashes and quotes, the alphabet tenant ids and
/// schema names use. Rejecting rather than escaping keeps `standard_conforming_strings` and
/// `NO_BACKSLASH_ESCAPES` differences out of the picture.
///
/// # Errors
///
/// Returns [`TenancyError::InvalidTenantId`] when the value contains anything else.
pub fn validate_literal(value: &str) -> Result<&str, TenancyError> {
    if !value.is_empty()
        && value.len() <= 255
        && value
            .chars()
            .all(|c| c.is_ascii_graphic() && c != '\\' && c != '\'' && c != '"' && c != '`')
    {
        Ok(value)
    } else {
        Err(TenancyError::InvalidTenantId(value.to_owned()))
    }
}

/// Produces the driver's positional placeholders in order: `$1, $2, ..` on PostgreSQL, `?`
/// elsewhere, matching what `Query::bind` expects.
#[derive(Debug)]
pub struct Placeholders {
    driver: Driver,
    next: usize,
}

impl Placeholders {
    /// Placeholders for `driver`, starting at the first.
    #[must_use]
    pub const fn new(driver: Driver) -> Self {
        Self { driver, next: 0 }
    }

    /// The next placeholder.
    pub fn next_placeholder(&mut self) -> String {
        self.next += 1;
        match self.driver {
            Driver::Postgres => format!("${}", self.next),
            Driver::MySql | Driver::MariaDb | Driver::Sqlite => "?".to_owned(),
        }
    }

    /// `n` placeholders joined by `, `.
    pub fn list(&mut self, n: usize) -> String {
        (0..n)
            .map(|_| self.next_placeholder())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Wrap a string that has been assembled only from validated identifiers, quoted literals and
/// placeholders so it can be passed to `Connection::query`.
pub(crate) fn trusted(sql: String) -> laravel::db::AssertSqlSafe<String> {
    laravel::db::AssertSqlSafe(sql)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_validated_strictly() {
        assert!(validate_identifier("tenant_42").is_ok());
        assert!(validate_identifier("_x").is_ok());
        assert!(validate_identifier("42tenant").is_err());
        assert!(validate_identifier("a-b").is_err());
        assert!(validate_identifier("a\"; DROP DATABASE x; --").is_err());
        assert!(validate_identifier("").is_err());
        assert!(validate_identifier(&"a".repeat(64)).is_err());
    }

    #[test]
    fn identifiers_are_quoted_per_driver() {
        assert_eq!(quote_identifier(Driver::Postgres, "t1").unwrap(), "\"t1\"");
        assert_eq!(quote_identifier(Driver::MySql, "t1").unwrap(), "`t1`");
    }

    #[test]
    fn literals_reject_quotes_and_backslashes() {
        assert_eq!(quote_literal("acme-42").unwrap(), "'acme-42'");
        assert!(quote_literal("a'b").is_err());
        assert!(quote_literal("a\\b").is_err());
        assert!(quote_literal("a b").is_err());
    }

    #[test]
    fn placeholders_follow_the_driver() {
        let mut pg = Placeholders::new(Driver::Postgres);
        assert_eq!(pg.list(3), "$1, $2, $3");
        let mut my = Placeholders::new(Driver::MySql);
        assert_eq!(my.list(2), "?, ?");
    }
}
