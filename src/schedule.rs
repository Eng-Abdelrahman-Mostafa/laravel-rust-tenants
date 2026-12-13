//! Scheduling a command for every tenant.
//!
//! The framework's scheduler runs commands in a fresh process, so a per-tenant task is a scheduled
//! `tenants:run`. [`PerTenant`] builds its command line:
//!
//! ```ignore
//! #[schedule::tasks]
//! fn schedule(schedule: &mut Schedule) {
//!     // Every school tenant, at 08:00 in the tenant's own timezone, never twice at once per tenant.
//!     schedule
//!         .command(&tenancy::schedule::PerTenant::new("reports:send")
//!             .of_type("school")
//!             .at_tenant_time("08:00")
//!             .without_overlapping()
//!             .command_line())
//!         .every_minute();
//! }
//! ```
//!
//! - `of_type` selects tenants by type (`--type`).
//! - `at_tenant_time` runs the command only for tenants whose local time is that minute, using the
//!   tenant's `timezone` (data or column) or UTC; schedule it every minute.
//! - `without_overlapping` takes a lock per tenant and command in the central cache store, so a
//!   slow tenant is skipped next time instead of running twice; the other tenants still run. Use a
//!   shared cache store (database, redis) when several servers run the scheduler.

/// A per-tenant scheduled command.
#[derive(Debug, Clone)]
pub struct PerTenant {
    command: String,
    tenant_type: Option<String>,
    at: Option<String>,
    without_overlapping: bool,
    concurrency: Option<usize>,
}

impl PerTenant {
    /// Run `command` (with its arguments) for every tenant.
    #[must_use]
    pub fn new(command: &str) -> Self {
        Self {
            command: command.to_owned(),
            tenant_type: None,
            at: None,
            without_overlapping: false,
            concurrency: None,
        }
    }

    /// Only tenants of `tenant_type`.
    #[must_use]
    pub fn of_type(mut self, tenant_type: &str) -> Self {
        self.tenant_type = Some(tenant_type.to_owned());
        self
    }

    /// Only when it is `HH:MM` in the tenant's timezone.
    #[must_use]
    pub fn at_tenant_time(mut self, time: &str) -> Self {
        self.at = Some(time.to_owned());
        self
    }

    /// Skip a tenant whose previous run of this command is still going.
    #[must_use]
    pub fn without_overlapping(mut self) -> Self {
        self.without_overlapping = true;
        self
    }

    /// How many tenants run at once.
    #[must_use]
    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = Some(n);
        self
    }

    /// The `tenants:run` command line for `schedule.command(..)`.
    #[must_use]
    pub fn command_line(&self) -> String {
        let mut line = String::from("tenants:run --all");
        if let Some(kind) = &self.tenant_type {
            line.push_str(&format!(" --type={}", quote(kind)));
        }
        if let Some(at) = &self.at {
            line.push_str(&format!(" --tenant-time={}", quote(at)));
        }
        if self.without_overlapping {
            line.push_str(" --without-overlapping");
        }
        if let Some(n) = self.concurrency {
            line.push_str(&format!(" --concurrency={n}"));
        }
        line.push(' ');
        line.push_str(&self.command);
        line
    }
}

fn quote(value: &str) -> String {
    if value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || "-_:.".contains(c))
    {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', r"'\''"))
    }
}

/// Whether the local time in `timezone` (UTC when `None` or unknown) is `HH:MM` now.
///
/// # Errors
///
/// Fails when `at` isn't `HH:MM`.
pub fn is_local_time(timezone: Option<&str>, at: &str) -> crate::Result<bool> {
    is_local_time_at(&laravel::now(), timezone, at)
}

fn is_local_time_at(
    now: &laravel::time::ZonedDateTime,
    timezone: Option<&str>,
    at: &str,
) -> crate::Result<bool> {
    let (hour, minute) = at
        .split_once(':')
        .and_then(|(h, m)| Some((h.parse::<i8>().ok()?, m.parse::<i8>().ok()?)))
        .filter(|(h, m)| (0..24).contains(h) && (0..60).contains(m))
        .ok_or_else(|| crate::TenancyError::Config(format!("`{at}` isn't a HH:MM time")))?;
    let local = timezone
        .and_then(|tz| now.in_tz(tz).ok())
        .or_else(|| now.in_tz("UTC").ok())
        .unwrap_or_else(|| now.clone());
    Ok(local.hour() == hour && local.minute() == minute)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_the_command_line() {
        let line = PerTenant::new("reports:send --force")
            .of_type("school")
            .at_tenant_time("08:00")
            .without_overlapping()
            .concurrency(2)
            .command_line();
        assert_eq!(
            line,
            "tenants:run --all --type=school --tenant-time=08:00 --without-overlapping --concurrency=2 reports:send --force"
        );
        assert_eq!(quote("two words"), "'two words'");
    }

    #[test]
    fn matches_the_tenant_local_minute() {
        let epoch = laravel::time::Timestamp::UNIX_EPOCH.in_tz("UTC").unwrap();
        assert!(is_local_time_at(&epoch, None, "00:00").unwrap());
        assert!(is_local_time_at(&epoch, Some("Africa/Cairo"), "02:00").unwrap());
        assert!(!is_local_time_at(&epoch, Some("Africa/Cairo"), "00:00").unwrap());
        assert!(is_local_time_at(&epoch, Some("Not/AZone"), "00:00").unwrap());
        assert!(is_local_time_at(&epoch, None, "25:00").is_err());
        assert!(is_local_time_at(&epoch, None, "nope").is_err());
    }
}
