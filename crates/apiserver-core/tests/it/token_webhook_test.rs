//! `--authentication-token-webhook-config-file` (config.go:195-201, 402-416):
//! the webhook kubeconfig builds a cached `WebhookTokenAuthenticator` that
//! POSTs a TokenReview of the configured version to the exact URL in the
//! kubeconfig (webhook.go `tokenReviewInterfaceFromConfig`), maps
//! `status.user`, and caches responses for the TTL (`tokencache.New`).
//! Mirrors upstream `TestWebhook` in webhook_test.go.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{extract::State, routing::post, Json, Router};
use kubernetes_rs_apiserver_core::token_webhook::new_webhook_token_authenticator;
use kubernetes_rs_middleware::secure_serving::webhook::Backoff;
use serde_json::{json, Value};

type Seen = Arc<Mutex<Vec<Value>>>;

async fn review(State(seen): State<Seen>, Json(body): Json<Value>) -> Json<Value> {
    let ok = body["spec"]["token"] == "good";
    seen.lock().unwrap().push(body);
    Json(if ok {
        json!({"status": {"authenticated": true, "user": {
            "username": "jane", "uid": "u1", "groups": ["g1"],
            "extra": {"k": ["v"]}}}})
    } else {
        json!({"status": {"authenticated": false}})
    })
}

async fn serve() -> (String, Seen) {
    let seen: Seen = Arc::new(Mutex::new(vec![]));
    let app = Router::new()
        .route("/authenticate", post(review))
        .with_state(seen.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (format!("http://{addr}/authenticate"), seen)
}

fn kubeconfig(dir: &tempfile::TempDir, server: &str) -> String {
    let p = dir.path().join("webhook.kubeconfig");
    std::fs::write(
        &p,
        format!(
            "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster: {{server: \"{server}\"}}\nusers:\n- name: u\n  user: {{}}\ncontexts:\n- name: x\n  context: {{cluster: c, user: u}}\ncurrent-context: x\n"
        ),
    )
    .unwrap();
    p.to_string_lossy().into_owned()
}

#[tokio::test]
async fn posts_tokenreview_to_kubeconfig_url_and_maps_user() {
    let (url, seen) = serve().await;
    let dir = tempfile::tempdir().unwrap();
    let a = new_webhook_token_authenticator(
        &kubeconfig(&dir, &url),
        "v1beta1",
        Duration::from_secs(60),
        Backoff::default_auth_webhook(),
        Vec::new(),
    )
    .unwrap();

    let r = a.authenticate_token("good").await.unwrap().unwrap();
    assert_eq!(r.user.username, "jane");
    assert_eq!(r.user.uid, "u1");
    assert_eq!(r.user.groups, vec!["g1".to_string()]);
    assert_eq!(r.user.extra["k"], vec!["v".to_string()]);
    assert!(a.authenticate_token("bad").await.unwrap().is_none());

    {
        let s = seen.lock().unwrap();
        assert_eq!(s[0]["apiVersion"], "authentication.k8s.io/v1beta1");
        assert_eq!(s[0]["kind"], "TokenReview");
    }
    // Cached for the TTL: a second lookup of the same token does not call out.
    let before = seen.lock().unwrap().len();
    a.authenticate_token("good").await.unwrap().unwrap();
    assert_eq!(seen.lock().unwrap().len(), before);
}

#[tokio::test]
async fn rejects_unsupported_version() {
    let (url, _) = serve().await;
    let dir = tempfile::tempdir().unwrap();
    let e = new_webhook_token_authenticator(
        &kubeconfig(&dir, &url),
        "v2",
        Duration::from_secs(1),
        Backoff::default_auth_webhook(),
        Vec::new(),
    )
    .err()
    .unwrap();
    assert!(
        e.contains("unsupported authentication webhook version \"v2\""),
        "{e}"
    );
}

/// `DefaultShouldRetry` -> `apierrors.SuggestsClientDelay` (errors.go:791-805)
/// reads the answered `Status.details`.
#[tokio::test]
async fn a_status_suggesting_a_delay_is_retried() {
    for (status, want_calls) in [
        (
            json!({"kind": "Status", "status": "Failure", "reason": "ServerTimeout", "details": {}}),
            2,
        ),
        (
            json!({"kind": "Status", "status": "Failure", "reason": "Busy", "details": {"retryAfterSeconds": 1}}),
            2,
        ),
        (
            json!({"kind": "Status", "status": "Failure", "reason": "Busy", "details": {}}),
            1,
        ),
        (
            json!({"kind": "Status", "status": "Failure", "reason": "ServerTimeout"}),
            1,
        ),
    ] {
        let calls = Arc::new(Mutex::new(0));
        let (counter, body) = (calls.clone(), status.clone());
        let app = Router::new().route(
            "/authenticate",
            post(move || async move {
                let mut calls = counter.lock().unwrap();
                *calls += 1;
                if *calls == 1 {
                    (axum::http::StatusCode::BAD_REQUEST, Json(body))
                } else {
                    (axum::http::StatusCode::OK, Json(json!({})))
                }
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/authenticate", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let a = new_webhook_token_authenticator(
            &kubeconfig(&dir, &url),
            "v1",
            Duration::ZERO,
            Backoff {
                duration: Duration::from_millis(1),
                ..Backoff::default_auth_webhook()
            },
            Vec::new(),
        )
        .unwrap();
        let _ = a.authenticate_token("t").await;
        assert_eq!(*calls.lock().unwrap(), want_calls, "{status}");
    }
}
