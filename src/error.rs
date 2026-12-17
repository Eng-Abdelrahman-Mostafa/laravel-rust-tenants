//! Errors raised by the tenancy layer.

use std::fmt;

/// Everything that can go wrong while identifying, bootstrapping, provisioning or tearing down a
/// tenant.
///
/// Messages are written to be safe to show in logs: they never contain connection strings or
/// passwords. Responses sent to clients never include them either; see
/// [`OnFail`](crate::middleware::OnFail).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TenancyError {
    /// No tenant matched the request or the lookup.
    #[error("tenant could not be identified")]
    NotIdentified,
    /// A tenant with this id doesn't exist.
    #[error("tenant `{0}` was not found")]
    TenantNotFound(String),
    /// The domain is already attached to a tenant.
    #[error("domain `{0}` is already in use")]
    DomainTaken(String),
    /// A bootstrapper failed. The bootstrappers that had already run were reverted.
    #[error("bootstrapper `{bootstrapper}` failed for tenant `{tenant}`: {message}")]
    BootstrapFailed {
        /// The bootstrapper's name.
        bootstrapper: String,
        /// The tenant id.
        tenant: String,
        /// The bootstrapper's error.
        message: String,
    },
    /// A provisioning step failed. Completed steps were compensated in reverse order.
    #[error("provisioning step `{step}` failed for tenant `{tenant}`: {message}{compensation}")]
    ProvisioningFailed {
        /// The failed step.
        step: String,
        /// The tenant id.
        tenant: String,
        /// The step's error.
        message: String,
        /// What was undone.
        compensation: CompensationReport,
    },
    /// An identifier (database, schema, table, column name) failed validation.
    #[error("`{0}` is not a valid SQL identifier for tenancy")]
    InvalidIdentifier(String),
    /// A tenant id failed validation for its configured kind.
    #[error("`{0}` is not a valid tenant id")]
    InvalidTenantId(String),
    /// Configuration is missing or inconsistent.
    #[error("tenancy is misconfigured: {0}")]
    Config(String),
    /// A guarded, destructive operation was not confirmed or was refused.
    #[error("refused: {0}")]
    Refused(String),
    /// The connection registry is full and every pool is in use.
    #[error("the tenant connection registry is full ({0} pools open, all in use)")]
    RegistryFull(usize),
    /// A signed value failed verification or expired.
    #[error("invalid or expired signature")]
    InvalidSignature,
    /// A feature is unavailable with the enabled Cargo features or database driver.
    #[error("unsupported: {0}")]
    Unsupported(String),
}

/// Which compensations ran (and which failed) after a failed provisioning step.
#[derive(Debug, Default, Clone)]
#[non_exhaustive]
pub struct CompensationReport {
    /// Steps whose compensation succeeded, in the order they ran.
    pub compensated: Vec<String>,
    /// Steps whose compensation failed, with the error message.
    pub failed: Vec<(String, String)>,
}

impl fmt::Display for CompensationReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.compensated.is_empty() && self.failed.is_empty() {
            return Ok(());
        }
        write!(f, " (compensated: [{}]", self.compensated.join(", "))?;
        if !self.failed.is_empty() {
            let failed: Vec<String> = self
                .failed
                .iter()
                .map(|(step, error)| format!("{step}: {error}"))
                .collect();
            write!(f, "; compensation failed: [{}]", failed.join(", "))?;
        }
        f.write_str(")")
    }
}

/// The crate's result type, using the framework's error so `?` works in handlers and commands.
pub type Result<T, E = laravel::Error> = std::result::Result<T, E>;
