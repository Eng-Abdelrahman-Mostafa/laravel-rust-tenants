//! Tenant context and bootstrapper lifecycle, without a database.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tenancy::{Bootstrapper, Scope, Tenancy, TenancyConfig, Tenant, TenantId};

type Log = Arc<Mutex<Vec<String>>>;

struct Recording {
    name: &'static str,
    log: Log,
    fail: bool,
}

#[async_trait]
impl Bootstrapper for Recording {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn bootstrap(&self, tenant: &Tenant, scope: &mut Scope) -> laravel::Result<()> {
        // The tenant is never current while bootstrappers run.
        assert_eq!(
            tenancy::current_id(),
            None,
            "tenant active before bootstrap finished"
        );
        self.log
            .lock()
            .unwrap()
            .push(format!("+{}:{}", self.name, tenant.id));
        if self.fail {
            return Err(laravel::Error::msg("boom"));
        }
        scope.insert(self.name.to_owned());
        Ok(())
    }

    async fn revert(&self, tenant: &Tenant, _scope: &Scope) -> laravel::Result<()> {
        self.log
            .lock()
            .unwrap()
            .push(format!("-{}:{}", self.name, tenant.id));
        Ok(())
    }
}

fn tenancy(log: &Log, fail_at: Option<usize>) -> Tenancy {
    let mut builder = Tenancy::builder(TenancyConfig::default()).central_connection("central");
    for (index, name) in ["a", "b", "c"].into_iter().enumerate() {
        builder = builder.bootstrapper(Recording {
            name,
            log: log.clone(),
            fail: fail_at == Some(index),
        });
    }
    builder.build()
}

fn take(log: &Log) -> Vec<String> {
    std::mem::take(&mut *log.lock().unwrap())
}

#[tokio::test]
async fn runs_bootstrappers_in_order_and_reverts_in_reverse() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    assert_eq!(tenancy::current_id(), None);
    let seen = tenancy
        .run(Tenant::new(1), async { tenancy::current_id() })
        .await
        .unwrap();
    assert_eq!(seen, Some(TenantId::Int(1)));
    assert_eq!(
        tenancy::current_id(),
        None,
        "context restored after the scope"
    );
    assert_eq!(take(&log), ["+a:1", "+b:1", "+c:1", "-c:1", "-b:1", "-a:1"]);
}

#[tokio::test]
async fn failed_bootstrap_reverts_completed_steps_and_never_activates() {
    let log = Log::default();
    let tenancy = tenancy(&log, Some(2));
    let mut ran = false;
    let result = tenancy.run(Tenant::new(7), async { ran = true }).await;
    let error = result.unwrap_err().to_string();
    assert!(error.contains("bootstrapper `c` failed"), "{error}");
    assert!(!ran, "the scoped future must not run");
    assert_eq!(tenancy::current_id(), None);
    assert_eq!(take(&log), ["+a:7", "+b:7", "+c:7", "-b:7", "-a:7"]);
}

#[tokio::test]
async fn nested_scopes_restore_the_outer_tenant() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    let inner_tenancy = tenancy.clone();
    let seen = tenancy
        .run(Tenant::new(1), async move {
            let outer = tenancy::current_id();
            let inner = inner_tenancy
                .run(Tenant::new(2), async { tenancy::current_id() })
                .await
                .unwrap();
            let central = inner_tenancy.central(async { tenancy::current_id() }).await;
            let after = tenancy::current_id();
            (outer, inner, central, after)
        })
        .await
        .unwrap();
    assert_eq!(
        seen,
        (
            Some(TenantId::Int(1)),
            Some(TenantId::Int(2)),
            None,
            Some(TenantId::Int(1))
        )
    );
    let log = take(&log);
    assert_eq!(log[..3], ["+a:1", "+b:1", "+c:1"]);
    assert_eq!(log[3..9], ["+a:2", "+b:2", "+c:2", "-c:2", "-b:2", "-a:2"]);
    assert_eq!(log[9..], ["-c:1", "-b:1", "-a:1"]);
}

#[tokio::test]
async fn context_is_restored_after_an_error_in_the_scope() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    let output: Result<(), &str> = tenancy
        .run(Tenant::new(3), async { Err("failed") })
        .await
        .unwrap();
    assert!(output.is_err());
    assert_eq!(tenancy::current_id(), None);
    assert_eq!(take(&log).len(), 6);
}

#[tokio::test]
async fn panics_revert_and_propagate() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    let handle = tokio::spawn({
        let tenancy = tenancy.clone();
        async move {
            tenancy
                .run(Tenant::new(4), async {
                    panic!("inside the tenant");
                })
                .await
        }
    });
    assert!(handle.await.unwrap_err().is_panic());
    assert_eq!(take(&log), ["+a:4", "+b:4", "+c:4", "-c:4", "-b:4", "-a:4"]);
}

#[tokio::test]
async fn cancelled_scopes_are_reverted() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    let scope = tenancy.run(Tenant::new(5), tokio::time::sleep(Duration::from_secs(60)));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), scope)
            .await
            .is_err()
    );
    // The revert runs on a spawned task.
    for _ in 0..50 {
        if log.lock().unwrap().len() == 6 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(take(&log), ["+a:5", "+b:5", "+c:5", "-c:5", "-b:5", "-a:5"]);
}

#[tokio::test]
async fn concurrent_scopes_on_one_task_stay_separate() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    let check = |id: i64| {
        let tenancy = tenancy.clone();
        async move {
            tenancy
                .run(Tenant::new(id), async move {
                    for _ in 0..5 {
                        assert_eq!(tenancy::current_id(), Some(TenantId::Int(id)));
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
        }
    };
    tokio::join!(check(1), check(2), check(3));
    assert_eq!(tenancy::current_id(), None);
}

#[tokio::test]
async fn scope_values_are_readable_inside_the_scope_only() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    let value = tenancy
        .run(Tenant::new(1), async {
            tenancy::scoped::<String>().map(|value| (*value).clone())
        })
        .await
        .unwrap();
    // The last bootstrapper inserted "c".
    assert_eq!(value.as_deref(), Some("c"));
    assert!(tenancy::scoped::<String>().is_none());
}

#[tokio::test]
async fn require_fails_centrally() {
    assert!(tenancy::require().is_err());
}

#[tokio::test]
async fn broadcast_channels_and_keys_fail_closed() {
    let log = Log::default();
    let tenancy = tenancy(&log, None);
    // Central context: no tenant channel, and no channel is owned.
    assert!(tenancy::broadcast::channel("orders").is_err());
    assert!(!tenancy::broadcast::owns("7"));
    assert_eq!(
        tenancy::rate_limit::key("login:1.2.3.4"),
        "central:login:1.2.3.4"
    );

    tenancy
        .run(Tenant::new(7), async {
            assert_eq!(
                tenancy::broadcast::channel("orders").unwrap(),
                "tenant.7.orders"
            );
            assert!(tenancy::broadcast::owns("7"));
            assert!(!tenancy::broadcast::owns("8"));
            assert!(!tenancy::broadcast::owns(""));
            assert!(!tenancy::broadcast::owns("7.orders"));
            assert!(tenancy::broadcast::owns_channel(
                "private-tenant.7.orders.1"
            ));
            assert!(!tenancy::broadcast::owns_channel(
                "private-tenant.8.orders.1"
            ));
            assert!(!tenancy::broadcast::owns_channel("private-orders.1"));
            assert_eq!(
                tenancy::rate_limit::key("login:1.2.3.4"),
                "tenant:7:login:1.2.3.4"
            );
        })
        .await
        .unwrap();
}
