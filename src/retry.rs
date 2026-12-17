//! Retrying tenant work that a failover interrupted.
//!
//! A failover fails whatever was running on the old primary, and a request that starts while no
//! primary answers fails after [`TENANCY_FAILOVER_WAIT`](crate::config::FailoverSettings::wait).
//! [`Tenancy::run_with_retry`](crate::Tenancy::run_with_retry) runs the work again in a **new**
//! tenant scope (so it gets the new primary's pool, not the old one's connection) when the error
//! says it is safe to:
//!
//! - **Safe** errors leave nothing behind: the connection was never made or was refused, the pool
//!   was retired or timed out, the server rejected the statement as read-only (a fenced or demoted
//!   primary), is still starting up, or rolled the transaction back (deadlock, serialization
//!   failure). These are retried by default.
//! - **Ambiguous** errors lost the connection while the work was running (the server shut down or
//!   crashed, the socket was reset). If that happened during `COMMIT`, the work may have been
//!   committed. These are retried only with [`Retry::retry_ambiguous`], for work that is
//!   idempotent (an upsert, a write with an idempotency key).
//!
//! Anything else (a constraint violation, a syntax error, your own errors) is returned at once.
//!
//! **What "safe" assumes.** The work is run again from the start, so a retry is only as safe as
//! the work is repeatable. Make it one transaction (`connection.transaction(..)`), so a failure
//! leaves nothing applied, or idempotent. Work that commits a first write and then fails on a
//! second would, retried, run the first write again. Side effects outside the database (an email,
//! a payment call) happen once per attempt.

use std::time::Duration;

use laravel::db::{DatabaseError, ErrorKind};

/// Whether an error may be retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transient {
    /// Nothing was applied; running the work again is safe.
    Safe,
    /// The connection was lost mid-work; it may or may not have been applied.
    Ambiguous,
}

/// How [`Tenancy::run_with_retry`](crate::Tenancy::run_with_retry) retries.
#[derive(Debug, Clone, Copy)]
pub struct Retry {
    attempts: u32,
    backoff: Duration,
    max_backoff: Duration,
    ambiguous: bool,
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            attempts: 5,
            backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(2),
            ambiguous: false,
        }
    }
}

impl Retry {
    /// Up to 5 attempts, waiting 200 ms and doubling up to 2 s, retrying safe errors only.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Run the work at most `attempts` times in all (at least once).
    #[must_use]
    pub fn attempts(mut self, attempts: u32) -> Self {
        self.attempts = attempts.max(1);
        self
    }

    /// Wait `first` before the second attempt, doubling each time up to `max`.
    #[must_use]
    pub fn backoff(mut self, first: Duration, max: Duration) -> Self {
        self.backoff = first;
        self.max_backoff = max.max(first);
        self
    }

    /// Also retry when the connection was lost mid-work, which may run committed work twice. Only
    /// for idempotent work.
    #[must_use]
    pub fn retry_ambiguous(mut self, retry: bool) -> Self {
        self.ambiguous = retry;
        self
    }

    pub(crate) fn max_attempts(&self) -> u32 {
        self.attempts
    }

    /// Whether this policy retries `error` (see [`classify`]).
    #[must_use]
    pub fn retries(&self, error: &laravel::Error) -> bool {
        match classify(error) {
            Some(Transient::Safe) => true,
            Some(Transient::Ambiguous) => self.ambiguous,
            None => false,
        }
    }

    /// The wait before attempt `attempt + 1` (`attempt` counts from 1).
    pub(crate) fn delay(&self, attempt: u32) -> Duration {
        let factor = 2u32.saturating_pow(attempt.saturating_sub(1).min(16));
        self.backoff.saturating_mul(factor).min(self.max_backoff)
    }
}

/// Whether `error` (anywhere in its chain) is a database error that a failover or a transient
/// condition caused, and how safe retrying is.
#[must_use]
pub fn classify(error: &laravel::Error) -> Option<Transient> {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<DatabaseError>())
        .find_map(|database| match database {
            DatabaseError::Database(server) => {
                server_error(server.kind, server.code.as_deref(), &server.message)
            }
            DatabaseError::Io(io) => io_error(io.kind()),
            DatabaseError::PoolTimedOut | DatabaseError::PoolClosed => Some(Transient::Safe),
            _ => None,
        })
}

/// A server error: its normalized kind, SQLSTATE and message.
fn server_error(kind: ErrorKind, code: Option<&str>, message: &str) -> Option<Transient> {
    match code {
        // read_only_sql_transaction: a fenced or demoted primary refused the statement.
        Some("25006") => return Some(Transient::Safe),
        // cannot_connect_now: starting up or in recovery.
        Some("57P03") => return Some(Transient::Safe),
        // sqlclient_unable_to_establish_sqlconnection, rejected connection: nothing ran.
        Some("08001" | "08004") => return Some(Transient::Safe),
        // admin_shutdown, crash_shutdown, and every other connection exception: lost mid-work.
        Some("57P01" | "57P02") => return Some(Transient::Ambiguous),
        Some(code) if code.starts_with("08") => return Some(Transient::Ambiguous),
        _ => {}
    }
    match kind {
        ErrorKind::Deadlock | ErrorKind::SerializationFailure => Some(Transient::Safe),
        ErrorKind::LostConnection if message.contains("read-only") => Some(Transient::Safe),
        ErrorKind::LostConnection => Some(Transient::Ambiguous),
        _ => None,
    }
}

/// An I/O error: refused or unreachable means the connection never existed; anything that cuts
/// an open connection is ambiguous.
fn io_error(kind: std::io::ErrorKind) -> Option<Transient> {
    use std::io::ErrorKind as Io;
    match kind {
        Io::ConnectionRefused
        | Io::HostUnreachable
        | Io::NetworkUnreachable
        | Io::AddrNotAvailable
        | Io::NotConnected => Some(Transient::Safe),
        Io::ConnectionReset
        | Io::ConnectionAborted
        | Io::BrokenPipe
        | Io::UnexpectedEof
        | Io::TimedOut
        | Io::NetworkDown => Some(Transient::Ambiguous),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_errors_by_code_and_kind() {
        let safe = Some(Transient::Safe);
        let ambiguous = Some(Transient::Ambiguous);
        assert_eq!(server_error(ErrorKind::Other, Some("25006"), ""), safe);
        assert_eq!(server_error(ErrorKind::Other, Some("57P03"), ""), safe);
        assert_eq!(server_error(ErrorKind::Other, Some("08001"), ""), safe);
        assert_eq!(server_error(ErrorKind::Other, Some("57P01"), ""), ambiguous);
        assert_eq!(server_error(ErrorKind::Other, Some("08006"), ""), ambiguous);
        assert_eq!(server_error(ErrorKind::Deadlock, Some("40P01"), ""), safe);
        assert_eq!(
            server_error(ErrorKind::SerializationFailure, Some("40001"), ""),
            safe
        );
        assert_eq!(
            server_error(
                ErrorKind::LostConnection,
                None,
                "running with the --read-only option so it cannot execute this statement"
            ),
            safe
        );
        assert_eq!(
            server_error(ErrorKind::LostConnection, None, "gone"),
            ambiguous
        );
        assert_eq!(
            server_error(ErrorKind::UniqueViolation, Some("23505"), ""),
            None
        );
        assert_eq!(
            server_error(ErrorKind::Other, Some("42601"), "syntax"),
            None
        );
    }

    #[test]
    fn io_errors_split_never_connected_from_cut_off() {
        use std::io::ErrorKind as Io;
        assert_eq!(io_error(Io::ConnectionRefused), Some(Transient::Safe));
        assert_eq!(io_error(Io::ConnectionReset), Some(Transient::Ambiguous));
        assert_eq!(io_error(Io::BrokenPipe), Some(Transient::Ambiguous));
        assert_eq!(io_error(Io::PermissionDenied), None);
    }

    #[test]
    fn real_errors_are_found_in_the_chain() {
        let refused = laravel::Error::from(DatabaseError::Io(std::io::Error::from(
            std::io::ErrorKind::ConnectionRefused,
        )));
        assert_eq!(classify(&refused), Some(Transient::Safe));
        assert_eq!(
            classify(&laravel::Error::from(DatabaseError::PoolClosed)),
            Some(Transient::Safe)
        );
        assert_eq!(classify(&laravel::Error::msg("mine")), None);
    }

    #[test]
    fn only_safe_errors_retry_unless_asked() {
        let reset = laravel::Error::from(DatabaseError::Io(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        )));
        assert!(!Retry::new().retries(&reset));
        assert!(Retry::new().retry_ambiguous(true).retries(&reset));
    }

    #[test]
    fn backoff_doubles_up_to_the_cap() {
        let retry = Retry::new().backoff(Duration::from_millis(100), Duration::from_millis(350));
        assert_eq!(retry.delay(1), Duration::from_millis(100));
        assert_eq!(retry.delay(2), Duration::from_millis(200));
        assert_eq!(retry.delay(3), Duration::from_millis(350));
        assert_eq!(retry.delay(40), Duration::from_millis(350));
        assert_eq!(Retry::new().attempts(0).max_attempts(), 1);
    }
}
