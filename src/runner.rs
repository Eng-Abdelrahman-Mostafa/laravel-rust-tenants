//! Run a task for many tenants: failures stay isolated, concurrency is bounded, and a summary
//! decides the exit code.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::{FutureExt as _, StreamExt as _};

use crate::error::Result;
use crate::id::TenantId;
use crate::model::Tenant;
use crate::tenancy::Tenancy;

/// How one tenant's task ended.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Status {
    /// It succeeded, with a short message.
    Succeeded(String),
    /// It returned an error or panicked.
    Failed(String),
    /// It didn't start because an earlier tenant failed and `stop_on_failure` is set.
    Skipped,
}

/// One tenant's result.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Outcome {
    /// The tenant.
    pub tenant_id: TenantId,
    /// How it ended.
    pub status: Status,
    /// How long it took.
    pub elapsed: Duration,
}

/// The results of a run, in completion order.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Summary {
    /// Every tenant's outcome.
    pub outcomes: Vec<Outcome>,
}

impl Summary {
    fn count(&self, matches: impl Fn(&Status) -> bool) -> usize {
        self.outcomes
            .iter()
            .filter(|outcome| matches(&outcome.status))
            .count()
    }

    /// How many succeeded.
    #[must_use]
    pub fn succeeded(&self) -> usize {
        self.count(|status| matches!(status, Status::Succeeded(_)))
    }

    /// How many failed.
    #[must_use]
    pub fn failed(&self) -> usize {
        self.count(|status| matches!(status, Status::Failed(_)))
    }

    /// How many were skipped.
    #[must_use]
    pub fn skipped(&self) -> usize {
        self.count(|status| matches!(status, Status::Skipped))
    }

    /// `0` when nothing failed or was skipped, `1` otherwise.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        u8::from(self.failed() > 0 || self.skipped() > 0)
    }

    /// One line: `3 succeeded, 1 failed, 0 skipped`.
    #[must_use]
    pub fn line(&self) -> String {
        format!(
            "{} succeeded, {} failed, {} skipped",
            self.succeeded(),
            self.failed(),
            self.skipped()
        )
    }
}

/// Runs a task per tenant.
///
/// - Each tenant's failure (an error or a panic) is recorded and the run continues, unless
///   [`stop_on_failure`](Self::stop_on_failure) is set, in which case tenants that haven't
///   started are skipped.
/// - At most [`concurrency`](Self::concurrency) tenants run at once (default: the configured
///   `TENANCY_CONCURRENCY`, 4).
/// - The [`Summary`] gives the exit code: non-zero if anything failed or was skipped.
#[derive(Debug, Clone)]
pub struct TenantRunner {
    concurrency: usize,
    stop_on_failure: bool,
}

impl Default for TenantRunner {
    fn default() -> Self {
        Self {
            concurrency: 4,
            stop_on_failure: false,
        }
    }
}

impl TenantRunner {
    /// A runner using `tenancy`'s configured concurrency.
    #[must_use]
    pub fn new(tenancy: &Tenancy) -> Self {
        Self {
            concurrency: tenancy.config().concurrency.max(1),
            stop_on_failure: false,
        }
    }

    /// Run at most `n` tenants at once (at least 1).
    #[must_use]
    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = n.max(1);
        self
    }

    /// Stop starting new tenants after the first failure.
    #[must_use]
    pub fn stop_on_failure(mut self, stop: bool) -> Self {
        self.stop_on_failure = stop;
        self
    }

    /// Run `task` for every tenant, calling `on_done` as each finishes.
    ///
    /// `task` runs as is; wrap its body in [`Tenancy::run`] to enter the tenant (or use
    /// [`run_in_scope`](Self::run_in_scope)).
    pub async fn run<F, Fut>(
        &self,
        tenants: Vec<Tenant>,
        task: F,
        mut on_done: impl FnMut(&Outcome),
    ) -> Summary
    where
        F: Fn(Tenant) -> Fut,
        Fut: Future<Output = Result<String>>,
    {
        let failed = Arc::new(AtomicBool::new(false));
        let stop_on_failure = self.stop_on_failure;
        let task = &task;
        let mut stream = futures::stream::iter(tenants)
            .map(|tenant| {
                let failed = Arc::clone(&failed);
                async move {
                    let tenant_id = tenant.id.clone();
                    if stop_on_failure && failed.load(Ordering::SeqCst) {
                        return Outcome {
                            tenant_id,
                            status: Status::Skipped,
                            elapsed: Duration::ZERO,
                        };
                    }
                    let started = Instant::now();
                    let status = match AssertUnwindSafe(task(tenant)).catch_unwind().await {
                        Ok(Ok(message)) => Status::Succeeded(message),
                        Ok(Err(error)) => Status::Failed(error.to_string()),
                        Err(panic) => Status::Failed(panic_message(&panic)),
                    };
                    if matches!(status, Status::Failed(_)) {
                        failed.store(true, Ordering::SeqCst);
                    }
                    Outcome {
                        tenant_id,
                        status,
                        elapsed: started.elapsed(),
                    }
                }
            })
            .buffer_unordered(self.concurrency);
        let mut summary = Summary::default();
        while let Some(outcome) = stream.next().await {
            on_done(&outcome);
            summary.outcomes.push(outcome);
        }
        summary
    }

    /// Run `task` inside each tenant's scope.
    pub async fn run_in_scope<F, Fut>(
        &self,
        tenancy: &Tenancy,
        tenants: Vec<Tenant>,
        task: F,
        on_done: impl FnMut(&Outcome),
    ) -> Summary
    where
        F: Fn(Arc<Tenant>) -> Fut,
        Fut: Future<Output = Result<String>>,
    {
        let task = &task;
        self.run(
            tenants,
            |tenant| {
                let tenant = Arc::new(tenant);
                async move {
                    tenancy
                        .run(Arc::clone(&tenant), task(Arc::clone(&tenant)))
                        .await?
                }
            },
            on_done,
        )
        .await
    }
}

fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    let message = panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_owned());
    format!("panicked: {message}")
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn tenants(n: i64) -> Vec<Tenant> {
        (1..=n).map(Tenant::new).collect()
    }

    #[tokio::test]
    async fn isolates_errors_and_panics() {
        let summary = TenantRunner::default()
            .run(
                tenants(5),
                |tenant| async move {
                    match tenant.id {
                        TenantId::Int(2) => Err(laravel::Error::msg("broken")),
                        TenantId::Int(4) => panic!("exploded"),
                        _ => Ok("ok".to_owned()),
                    }
                },
                |_| {},
            )
            .await;
        assert_eq!(
            (summary.succeeded(), summary.failed(), summary.skipped()),
            (3, 2, 0)
        );
        assert_eq!(summary.exit_code(), 1);
        let failed: Vec<_> = summary
            .outcomes
            .iter()
            .filter_map(|outcome| match &outcome.status {
                Status::Failed(message) => Some(message.clone()),
                _ => None,
            })
            .collect();
        assert!(failed.iter().any(|message| message.contains("broken")));
        assert!(
            failed
                .iter()
                .any(|message| message.contains("panicked: exploded"))
        );
    }

    #[tokio::test]
    async fn bounds_concurrency() {
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let summary = TenantRunner::default()
            .concurrency(3)
            .run(
                tenants(12),
                |_| {
                    let running = Arc::clone(&running);
                    let peak = Arc::clone(&peak);
                    async move {
                        let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        running.fetch_sub(1, Ordering::SeqCst);
                        Ok(String::new())
                    }
                },
                |_| {},
            )
            .await;
        assert_eq!(summary.succeeded(), 12);
        assert_eq!(summary.exit_code(), 0);
        assert_eq!(peak.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn stop_on_failure_skips_the_rest() {
        let summary = TenantRunner::default()
            .concurrency(1)
            .stop_on_failure(true)
            .run(
                tenants(4),
                |tenant| async move {
                    if tenant.id == TenantId::Int(2) {
                        Err(laravel::Error::msg("stop"))
                    } else {
                        Ok(String::new())
                    }
                },
                |_| {},
            )
            .await;
        assert_eq!(
            (summary.succeeded(), summary.failed(), summary.skipped()),
            (1, 1, 2)
        );
        assert_eq!(summary.exit_code(), 1);
    }

    #[tokio::test]
    async fn reports_each_outcome_as_it_finishes() {
        let mut seen = Vec::new();
        TenantRunner::default()
            .run(
                tenants(3),
                |_| async { Ok(String::new()) },
                |outcome| seen.push(outcome.tenant_id.clone()),
            )
            .await;
        assert_eq!(seen.len(), 3);
    }
}
