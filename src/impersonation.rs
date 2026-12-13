//! Central → tenant impersonation with one-time tokens.
//!
//! An operator on the central app issues a token for a user of a tenant and is redirected to the
//! tenant's domain, where the token is redeemed once and the app logs that user in:
//!
//! ```ignore
//! // Central admin handler:
//! let token = tenancy::impersonation::issue(&tenancy, &tenant.id, &user_id.to_string(),
//!     Grant::default().impersonator(&admin.email).redirect_to("/dashboard")).await?;
//! Redirect::to(format!("https://{domain}/impersonate/{token}"))
//!
//! // Tenant route, behind InitializeTenancy:
//! async fn impersonate(Params(token): Params<String>, auth: Auth<User>, session: Session) -> laravel::Result<Redirect> {
//!     let redeemed = tenancy::impersonation::redeem(&tenancy, &token).await?;
//!     let user = User::find_or_fail(redeemed.user_id.parse::<i64>()?).await?;
//!     let previous = auth.id().await?.map(|id| id.to_string());
//!     auth.login(&user).await?;
//!     tenancy::impersonation::enter(&session, &redeemed, previous);   // after login: it regenerates the session
//!     Ok(Redirect::to(redeemed.redirect_to.as_deref().unwrap_or("/")))
//! }
//!
//! // Leaving: restore whoever was signed in before (or nobody).
//! async fn stop_impersonating(auth: Auth<User>, session: Session) -> laravel::Result<Redirect> {
//!     let Some(state) = tenancy::impersonation::leave(&session) else { return Ok(Redirect::to("/")) };
//!     auth.logout().await?;
//!     if let Some(id) = state.previous_user_id { auth.login(&User::find_or_fail(id.parse::<i64>()?).await?).await?; }
//!     Ok(Redirect::to(redeemed.redirect_to.as_deref().unwrap_or("/")))
//! }
//! ```
//!
//! Tokens are 256-bit random values; only their SHA-256 is stored. A token works once (the
//! redeeming `UPDATE ... WHERE used_at IS NULL` has a single winner), only before it expires
//! (60 seconds by default), and only on its own tenant: redeeming it in central context or on
//! another tenant's domain is refused without using it up.
//!
//! The framework's `Auth` is generic over the application's user model, so the application performs
//! the log-in and log-out; [`enter`], [`active`] and [`leave`] save and restore the impersonation
//! state (who impersonates, whom, on which tenant, and who was signed in before) in the session.
//! [`active`] ignores state saved on another tenant, so a shared session cookie can't carry an
//! impersonation across tenants.

use std::time::Duration;

use base64::Engine as _;
use sha2::{Digest as _, Sha256};

use crate::error::{Result, TenancyError};
use crate::id::TenantId;
use crate::sql::quote_identifier;
use crate::store::{Statement, decode_id, id_value, val};
use crate::tenancy::Tenancy;

/// The session key of the saved impersonation state.
pub const SESSION_KEY: &str = "tenancy_impersonation";

/// The impersonation state saved in the session.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ImpersonationState {
    /// The tenant it applies to.
    pub tenant_id: TenantId,
    /// The impersonated user.
    pub user_id: String,
    /// Who is impersonating.
    pub impersonator: Option<String>,
    /// Who was signed in before, to restore on [`leave`].
    pub previous_user_id: Option<String>,
}

/// Save the state of a redeemed impersonation, after logging the user in.
pub fn enter(
    session: &laravel::session::Session,
    redeemed: &Impersonation,
    previous_user_id: Option<String>,
) {
    session.put(
        SESSION_KEY,
        ImpersonationState {
            tenant_id: redeemed.tenant_id.clone(),
            user_id: redeemed.user_id.clone(),
            impersonator: redeemed.impersonator.clone(),
            previous_user_id,
        },
    );
}

/// The current impersonation, if one is active **for the current tenant**.
#[must_use]
pub fn active(session: &laravel::session::Session) -> Option<ImpersonationState> {
    let state: ImpersonationState = session.get(SESSION_KEY)?;
    (crate::current_id().as_ref() == Some(&state.tenant_id)).then_some(state)
}

/// End the impersonation: remove the state and return it, so the application can log out and
/// sign `previous_user_id` back in. `None` when none is active for the current tenant (any stale
/// state is removed all the same).
pub fn leave(session: &laravel::session::Session) -> Option<ImpersonationState> {
    let state = active(session);
    session.forget(SESSION_KEY);
    state
}

/// Options of a new token.
#[derive(Debug, Clone)]
pub struct Grant {
    ttl: Duration,
    guard: Option<String>,
    redirect_to: Option<String>,
    impersonator: Option<String>,
}

impl Default for Grant {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(60),
            guard: None,
            redirect_to: None,
            impersonator: None,
        }
    }
}

impl Grant {
    /// How long the token can be redeemed (default 60 seconds).
    #[must_use]
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// The auth guard to log in with.
    #[must_use]
    pub fn guard(mut self, guard: &str) -> Self {
        self.guard = Some(guard.to_owned());
        self
    }

    /// Where to go after logging in. Must be a path on the tenant's domain (`/...`).
    #[must_use]
    pub fn redirect_to(mut self, path: &str) -> Self {
        self.redirect_to = Some(path.to_owned());
        self
    }

    /// Who is impersonating, for audit logs and the session.
    #[must_use]
    pub fn impersonator(mut self, who: &str) -> Self {
        self.impersonator = Some(who.to_owned());
        self
    }
}

/// A redeemed token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Impersonation {
    /// The tenant.
    pub tenant_id: TenantId,
    /// The user to log in, as the application identifies it.
    pub user_id: String,
    /// The guard, if one was named.
    pub guard: Option<String>,
    /// Where to redirect.
    pub redirect_to: Option<String>,
    /// Who is impersonating.
    pub impersonator: Option<String>,
}

fn hash(token: &str) -> String {
    Sha256::digest(token.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn table(tenancy: &Tenancy, driver: laravel::db::Driver) -> Result<String> {
    Ok(quote_identifier(driver, &tenancy.config().tokens_table)?)
}

/// Issue a one-time token to log in as `user_id` of `tenant`.
///
/// # Errors
///
/// Fails when the tenant doesn't exist, the redirect isn't a local path, or on database errors.
pub async fn issue(
    tenancy: &Tenancy,
    tenant: &TenantId,
    user_id: &str,
    grant: Grant,
) -> Result<String> {
    if let Some(path) = &grant.redirect_to
        && (!path.starts_with('/') || path.starts_with("//") || path.contains('\\'))
    {
        return Err(
            TenancyError::Refused(format!("`{path}` isn't a path on the tenant's domain")).into(),
        );
    }
    tenancy.store().find_or_fail(tenant).await?;
    let mut bytes = [0u8; 32];
    rand::fill(&mut bytes);
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let now = laravel::now();
    let ttl = i64::try_from(grant.ttl.as_secs()).unwrap_or(i64::MAX);
    let expires_at = now
        .checked_add(laravel::time::SignedDuration::from_secs(ttl))
        .map_err(laravel::Error::from)?;

    let connection = tenancy.central_db()?;
    let driver = connection.driver();
    let mut statement = Statement::new(driver);
    statement
        .push(&format!(
            "INSERT INTO {} (token_hash, tenant_id, user_id, guard, redirect_to, impersonator, expires_at, created_at) VALUES (",
            table(tenancy, driver)?
        ))
        .bind(val(hash(&token)))
        .push(", ")
        .bind(id_value(tenant))
        .push(", ")
        .bind(val(user_id.to_owned()))
        .push(", ")
        .bind(val(grant.guard))
        .push(", ")
        .bind(val(grant.redirect_to))
        .push(", ")
        .bind(val(grant.impersonator))
        .push(", ")
        .bind(val(expires_at))
        .push(", ")
        .bind(val(now))
        .push(")");
    statement.query(&connection).statement().await?;
    Ok(token)
}

/// Redeem `token` inside the current tenant's scope. Works once.
///
/// # Errors
///
/// Refuses outside a tenant scope, for another tenant's token, and for unknown, used or expired
/// tokens (all with the same message, so tokens can't be probed).
pub async fn redeem(tenancy: &Tenancy, token: &str) -> Result<Impersonation> {
    let current = crate::require()?;
    let invalid = || -> laravel::Error {
        TenancyError::Refused("invalid or expired impersonation token".into()).into()
    };
    let token_hash = hash(token);
    let connection = tenancy.central_db()?;
    let driver = connection.driver();
    let table = table(tenancy, driver)?;

    let mut select = Statement::new(driver);
    select
        .push(&format!(
            "SELECT tenant_id, user_id, guard, redirect_to, impersonator FROM {table} WHERE token_hash = "
        ))
        .bind(val(token_hash.clone()));
    let row = select
        .query(&connection)
        .select_one()
        .await?
        .ok_or_else(invalid)?;
    let grant = Impersonation {
        tenant_id: decode_id(&row, "tenant_id", tenancy.config().id_kind)?,
        user_id: row.try_get::<String>("user_id")?,
        guard: row.try_get::<Option<String>>("guard")?,
        redirect_to: row.try_get::<Option<String>>("redirect_to")?,
        impersonator: row.try_get::<Option<String>>("impersonator")?,
    };
    if grant.tenant_id != current.id {
        return Err(invalid());
    }

    // Single winner: only one UPDATE can flip used_at from NULL.
    let now = laravel::now();
    let mut claim = Statement::new(driver);
    claim
        .push(&format!("UPDATE {table} SET used_at = "))
        .bind(val(now.clone()))
        .push(" WHERE token_hash = ")
        .bind(val(token_hash))
        .push(" AND used_at IS NULL AND expires_at > ")
        .bind(val(now));
    if claim.query(&connection).update().await? != 1 {
        return Err(invalid());
    }
    Ok(grant)
}

/// Delete used and expired tokens. Returns how many were deleted.
///
/// # Errors
///
/// Fails on database errors.
pub async fn prune(tenancy: &Tenancy) -> Result<u64> {
    let connection = tenancy.central_db()?;
    let driver = connection.driver();
    let mut statement = Statement::new(driver);
    statement
        .push(&format!(
            "DELETE FROM {} WHERE used_at IS NOT NULL OR expires_at <= ",
            table(tenancy, driver)?
        ))
        .bind(val(laravel::now()));
    statement.query(&connection).delete().await
}
