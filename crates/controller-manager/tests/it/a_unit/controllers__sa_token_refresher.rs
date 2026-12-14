//! The refresher hands the client the token `tokenSourceImpl.Token` produced.

use async_trait::async_trait;
use kubernetes_rs_client::token_source::TokenSource;
use kubernetes_rs_controller_manager::controllers::sa_token_refresher::*;
use kubernetes_rs_controller_manager::controllers::sa_token_source::*;
use std::time::Duration;

struct Api {
    fail: bool,
}

#[async_trait]
impl ServiceAccountTokenApi for Api {
    async fn get_or_create_service_account(&self, _: &str, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn create_token(&self, _: &str, _: &str, _: i64) -> Result<TokenRequestResult, String> {
        if self.fail {
            return Err("boom".into());
        }
        Ok(TokenRequestResult {
            token: "tok-1".into(),
            lifetime: Duration::from_secs(3600),
            echoed_expiration: Some(3600),
        })
    }
}

#[tokio::test]
async fn first_token_is_served_synchronously() {
    let src = SaTokenSource::new(Api { fail: false }, "kube-system", "job-controller");
    let shared = start_refresher(src).await.unwrap();
    assert_eq!(shared.token().unwrap().access_token, "tok-1");
}

#[tokio::test(start_paused = true)]
async fn no_first_token_is_an_error() {
    let src = SaTokenSource::new(Api { fail: true }, "kube-system", "job-controller");
    let err = start_refresher(src).await.err().unwrap();
    assert!(
        err.contains("failed to get token for kube-system/job-controller"),
        "{err}"
    );
}

#[test]
fn set_replaces_the_served_token() {
    let t = |s: &str| SaToken {
        access_token: s.into(),
        expiry: std::time::Instant::now(),
        valid_until: std::time::Instant::now() + Duration::from_secs(60),
    };
    let shared = SharedSaToken::new(t("a"));
    shared.set(t("b"));
    assert_eq!(shared.token().unwrap().access_token, "b");
}

#[test]
fn expired_token_is_an_error() {
    let now = std::time::Instant::now();
    let shared = SharedSaToken::new(SaToken {
        access_token: "a".into(),
        expiry: now,
        valid_until: now,
    });
    assert!(shared.token().unwrap_err().contains("expired"));
}

#[test]
fn stale_but_valid_token_is_still_served() {
    let now = std::time::Instant::now();
    let shared = SharedSaToken::new(SaToken {
        access_token: "a".into(),
        expiry: now,
        valid_until: now + Duration::from_secs(60),
    });
    assert_eq!(shared.token().unwrap().access_token, "a");
}
