//! Cases for `tokenSourceImpl.Token` (client_builder_dynamic.go:182-233;
//! cf. client_builder_dynamic_test.go TestNewDynamicClientBuilder).

use async_trait::async_trait;
use kubernetes_rs_controller_manager::controllers::sa_token_source::*;
use std::sync::Mutex;
use std::time::{Duration, Instant};

struct Fake {
    /// Number of leading failures before a token is returned.
    fail_first: usize,
    calls: Mutex<usize>,
    lifetime: Duration,
    echoed: Option<i64>,
}

#[async_trait]
impl ServiceAccountTokenApi for Fake {
    async fn get_or_create_service_account(&self, _: &str, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn create_token(&self, _: &str, _: &str, _: i64) -> Result<TokenRequestResult, String> {
        let mut n = self.calls.lock().unwrap();
        *n += 1;
        if *n <= self.fail_first {
            return Err("boom".into());
        }
        Ok(TokenRequestResult {
            token: "tok".into(),
            lifetime: self.lifetime,
            echoed_expiration: self.echoed,
        })
    }
}

fn fake(fail_first: usize, lifetime: Duration, echoed: Option<i64>) -> Fake {
    Fake {
        fail_first,
        calls: Mutex::new(0),
        lifetime,
        echoed,
    }
}

#[tokio::test(start_paused = true)]
async fn leeway_is_taken_off_the_lifetime() {
    let src = SaTokenSource::new(
        fake(0, Duration::from_secs(3600), Some(3600)),
        "kube-system",
        "deployment-controller",
    );
    let before = Instant::now();
    let t = src.token().await.unwrap();
    // 20% leeway of 3600s => refresh at ~2880s.
    let d = t.expiry - before;
    assert!(
        d >= Duration::from_secs(2879) && d <= Duration::from_secs(2881),
        "{d:?}"
    );
    assert_eq!(t.access_token, "tok");
}

#[tokio::test(start_paused = true)]
async fn short_lifetime_is_pinned_to_ten_minutes() {
    let src = SaTokenSource::new(fake(0, Duration::from_secs(5), Some(5)), "kube-system", "x")
        .with_lifetime(3600, 50);
    let before = Instant::now();
    let t = src.token().await.unwrap();
    let d = t.expiry - before;
    assert!(
        d >= Duration::from_secs(299) && d <= Duration::from_secs(301),
        "{d:?}"
    );
    // The pin only schedules the refresh; the token itself still expires
    // after its real 5s lifetime.
    let v = t.valid_until - before;
    assert!(v <= Duration::from_secs(6), "{v:?}");
}

#[tokio::test(start_paused = true)]
async fn retries_with_backoff_then_gives_up_after_four_steps() {
    let ok = SaTokenSource::new(
        fake(3, Duration::from_secs(3600), Some(3600)),
        "kube-system",
        "x",
    );
    assert!(ok.token().await.is_ok());
    let bad = SaTokenSource::new(
        fake(4, Duration::from_secs(3600), Some(3600)),
        "kube-system",
        "x",
    );
    let err = bad.token().await.unwrap_err();
    assert!(
        err.starts_with("failed to get token for kube-system/x"),
        "{err}"
    );
}

#[tokio::test(start_paused = true)]
async fn missing_echoed_expiration_is_an_error() {
    let src = SaTokenSource::new(fake(0, Duration::from_secs(3600), None), "kube-system", "x");
    assert_eq!(
        src.token().await.unwrap_err(),
        "nil pointer of expiration in token request"
    );
}

#[test]
fn username_matches_serviceaccount_make_username() {
    assert_eq!(
        make_username("kube-system", "job-controller"),
        "system:serviceaccount:kube-system:job-controller"
    );
}
