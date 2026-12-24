//! Admission webhooks are called through client-go's REST client, which
//! repeats a 429 / 5xx answer carrying `Retry-After` (`withRetry.IsNextRetry`
//! and `checkWait`, client-go/rest/with_retry.go) up to `maxRetries` = 10 times
//! (rest/request.go).

use crate::AdmissionWebhookClient;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use kubernetes_rs_common::admission::{
    AdmissionReview, AdmissionReviewRequest, AdmissionReviewResponse,
};
use kubernetes_rs_common::resources::ValidatingWebhook;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// A webhook answering `failure` for the first `failures` calls, then allowing.
async fn server(
    failures: usize,
    failure: StatusCode,
    retry_after: Option<&'static str>,
) -> (String, Arc<AtomicUsize>) {
    use axum::{routing::post, Json, Router};
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let app = Router::new().route(
        "/admit",
        post(move |Json(review): Json<AdmissionReview>| async move {
            if seen.fetch_add(1, Ordering::SeqCst) < failures {
                let mut headers = HeaderMap::new();
                if let Some(v) = retry_after {
                    headers.insert("retry-after", HeaderValue::from_static(v));
                }
                return (failure, headers).into_response();
            }
            let uid = review.request.map(|r| r.uid).unwrap_or_default();
            Json(AdmissionReview::new_response(
                AdmissionReviewResponse::allow(uid),
            ))
            .into_response()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app.into_make_service()).await;
    });
    (format!("http://{addr}/admit"), calls)
}

async fn call(url: &str) -> kubernetes_rs_common::Result<AdmissionReviewResponse> {
    let webhook: ValidatingWebhook = serde_json::from_value(json!({
        "name": "v.example.com",
        "clientConfig": {"url": url},
        "sideEffects": "None",
        "admissionReviewVersions": ["v1"],
        "failurePolicy": "Fail",
    }))
    .unwrap();
    let request: AdmissionReviewRequest = serde_json::from_value(json!({
        "uid": "u1",
        "kind": {"group": "", "version": "v1", "kind": "ConfigMap"},
        "resource": {"group": "", "version": "v1", "resource": "configmaps"},
        "operation": "CREATE",
        "name": "c",
        "namespace": "default",
        "userInfo": {"username": "alice"},
    }))
    .unwrap();
    AdmissionWebhookClient::new()
        .call_validating_webhook(&webhook, &request)
        .await
}

#[tokio::test]
async fn an_answer_with_retry_after_is_repeated() {
    for status in [
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::SERVICE_UNAVAILABLE,
    ] {
        let (url, calls) = server(2, status, Some("0")).await;
        assert!(call(&url).await.unwrap().allowed, "{status}");
        assert_eq!(calls.load(Ordering::SeqCst), 3, "{status}");
    }
}

/// `maxRetries`: the first attempt and ten repeats.
#[tokio::test]
async fn repeats_stop_after_ten() {
    let (url, calls) = server(usize::MAX, StatusCode::TOO_MANY_REQUESTS, Some("0")).await;
    assert!(call(&url).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 11);
}

/// `checkWait`: only 429 and 5xx, and only with a `Retry-After` in seconds.
#[tokio::test]
async fn other_answers_are_not_repeated() {
    for (status, retry_after) in [
        (StatusCode::INTERNAL_SERVER_ERROR, None),
        (StatusCode::FORBIDDEN, Some("0")),
        (StatusCode::SERVICE_UNAVAILABLE, Some("soon")),
    ] {
        let (url, calls) = server(usize::MAX, status, retry_after).await;
        assert!(call(&url).await.is_err(), "{status}");
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{status}");
    }
}

/// `readAndCloseResponseBody` (rest/with_retry.go) reads at most 2 KiB of an
/// answer that is repeated, so one that never ends does not hold up the repeat.
#[tokio::test]
async fn a_repeated_answer_is_not_read_to_the_end() {
    use axum::body::{Body, Bytes};
    use axum::{routing::post, Json, Router};
    let calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new().route(
        "/admit",
        post(move |Json(review): Json<AdmissionReview>| async move {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let endless = futures::stream::repeat_with(|| {
                    Ok::<_, std::io::Error>(Bytes::from_static(&[0; 1024]))
                });
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "0")],
                    Body::from_stream(endless),
                )
                    .into_response();
            }
            let uid = review.request.map(|r| r.uid).unwrap_or_default();
            Json(AdmissionReview::new_response(
                AdmissionReviewResponse::allow(uid),
            ))
            .into_response()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app.into_make_service()).await;
    });
    let url = format!("http://{addr}/admit");
    assert!(call(&url).await.unwrap().allowed);
}
