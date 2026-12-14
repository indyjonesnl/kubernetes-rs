//! `CachedTokenAuthenticator` records the `authentication_token_cache_*`
//! metrics as `cachedTokenAuthenticator.doAuthenticateToken` does through
//! `stats` (authentication/token/cache/cached_token_authenticator.go:131-215,
//! stats.go:84-120). Upstream has no test for the cache stats, so the cases
//! follow the call sequence: hit, miss + fetch, error fetch, blocked waiters.

use async_trait::async_trait;
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_middleware::authentication_metrics::reset_for_tests;
use kubernetes_rs_middleware::secure_serving::authn::*;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::Mutex;

static LOCK: Mutex<()> = Mutex::const_new(());

fn gauge(name: &str, label: &str, value: &str) -> Option<f64> {
    prometheus::gather()
        .iter()
        .find(|f| f.name() == name)?
        .get_metric()
        .iter()
        .find(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == label && l.value() == value)
        })
        .map(|m| {
            let g = m.get_gauge();
            let c = m.get_counter();
            if g.value() != 0.0 {
                g.value()
            } else {
                c.value()
            }
        })
}

struct Fixed(Result<bool, String>);

#[async_trait]
impl TokenAuthenticator for Fixed {
    async fn authenticate_token(&self, _token: &str) -> AuthResult {
        match &self.0 {
            Ok(true) => Ok(Some(Response {
                audiences: Vec::new(),
                user: UserInfo {
                    username: "u".into(),
                    uid: String::new(),
                    groups: vec![],
                    extra: HashMap::new(),
                },
            })),
            Ok(false) => Ok(None),
            Err(e) => Err(e.clone()),
        }
    }
}

#[tokio::test]
async fn authentication_metrics_wiring_token_cache_hit_miss_and_fetch() {
    let _g = LOCK.lock().await;
    reset_for_tests();
    let a = CachedTokenAuthenticator::new(
        std::sync::Arc::new(Fixed(Ok(true))),
        true,
        Duration::from_secs(60),
        Duration::ZERO,
    );
    assert!(a.authenticate_token("t").await.unwrap().is_some());
    assert!(a.authenticate_token("t").await.unwrap().is_some());
    assert!(a.authenticate_token("t").await.unwrap().is_some());

    let req = "authentication_token_cache_request_total";
    assert_eq!(gauge(req, "status", "miss"), Some(1.0));
    assert_eq!(gauge(req, "status", "hit"), Some(2.0));
    let fetch = "authentication_token_cache_fetch_total";
    assert_eq!(gauge(fetch, "status", "ok"), Some(1.0));
    // Both gauges are back to zero once the request returned.
    let active = "authentication_token_cache_active_fetch_count";
    for s in ["in_flight", "blocked"] {
        assert_eq!(gauge(active, "status", s).unwrap_or(0.0), 0.0, "{s}");
    }
}

#[tokio::test]
async fn authentication_metrics_wiring_token_cache_error_fetch() {
    let _g = LOCK.lock().await;
    reset_for_tests();
    let a = CachedTokenAuthenticator::new(
        std::sync::Arc::new(Fixed(Err("boom".into()))),
        true,
        Duration::from_secs(60),
        Duration::ZERO,
    );
    assert_eq!(a.authenticate_token("t").await.unwrap_err(), "boom");
    // `!ok` without an error is a successful fetch (record.err == nil).
    let b = CachedTokenAuthenticator::new(
        std::sync::Arc::new(Fixed(Ok(false))),
        true,
        Duration::from_secs(60),
        Duration::ZERO,
    );
    assert!(b.authenticate_token("t").await.unwrap().is_none());

    let fetch = "authentication_token_cache_fetch_total";
    assert_eq!(gauge(fetch, "status", "error"), Some(1.0));
    assert_eq!(gauge(fetch, "status", "ok"), Some(1.0));
    assert_eq!(
        gauge("authentication_token_cache_request_total", "status", "miss"),
        Some(2.0)
    );
}

struct Gated(tokio::sync::Semaphore);

#[async_trait]
impl TokenAuthenticator for Gated {
    async fn authenticate_token(&self, _token: &str) -> AuthResult {
        let _p = self.0.acquire().await.unwrap();
        Ok(None)
    }
}

/// Shared lookups: one fetch is in flight and the other callers are blocked on it
/// (TestSharedLookup "actually shared").
#[tokio::test]
async fn authentication_metrics_wiring_token_cache_blocked_waiters() {
    let _g = LOCK.lock().await;
    reset_for_tests();
    let gate = std::sync::Arc::new(Gated(tokio::sync::Semaphore::new(0)));
    let a = std::sync::Arc::new(CachedTokenAuthenticator::new(
        gate.clone(),
        true,
        Duration::from_secs(60),
        Duration::from_secs(60),
    ));
    let mut tasks = vec![];
    for _ in 0..3 {
        let a = a.clone();
        tasks.push(tokio::spawn(async move { a.authenticate_token("t").await }));
    }
    let active = "authentication_token_cache_active_fetch_count";
    for _ in 0..200 {
        if gauge(active, "status", "blocked") == Some(3.0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(gauge(active, "status", "blocked"), Some(3.0));
    assert_eq!(gauge(active, "status", "in_flight"), Some(1.0));
    gate.0.add_permits(1);
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert_eq!(gauge(active, "status", "blocked").unwrap_or(0.0), 0.0);
    assert_eq!(gauge(active, "status", "in_flight").unwrap_or(0.0), 0.0);
    assert_eq!(
        gauge("authentication_token_cache_fetch_total", "status", "ok"),
        Some(1.0)
    );
}
