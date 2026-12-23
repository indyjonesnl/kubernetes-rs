//! `apiserver_watch_events_total`, `apiserver_watch_events_sizes`
//! (apiserver/pkg/endpoints/metrics/metrics.go:172-189, recorded by
//! handlers/watch.go:218-228) and `apiserver_request_body_size_bytes`
//! (endpoints/handlers/metrics/metrics.go:39-49, recorded by
//! handlers/rest.go `limitedReadBodyWithRecordMetric`), driven through the
//! real handler chain.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use kubernetes_rs_api_server::router::build_router;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

fn app() -> axum::Router {
    build_router(Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )))
}

async fn call(app: &axum::Router, method: &str, uri: &str, body: &str) -> (StatusCode, Vec<u8>) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, bytes.to_vec())
}

/// `(count, sum)` of a histogram, or the value of a counter as `(value, 0)`.
fn sample(name: &str, labels: &[(&str, &str)]) -> Option<(u64, f64)> {
    let families = prometheus::default_registry().gather();
    let family = families.iter().find(|f| f.name() == name)?;
    family.get_metric().iter().find_map(|m| {
        let matches = labels.iter().all(|(k, v)| {
            m.get_label()
                .iter()
                .any(|l| l.name() == *k && l.value() == *v)
        });
        matches.then(|| match family.get_field_type() {
            prometheus::proto::MetricType::HISTOGRAM => (
                m.get_histogram().get_sample_count(),
                m.get_histogram().get_sample_sum(),
            ),
            _ => (m.get_counter().value() as u64, 0.0),
        })
    })
}

/// NamespaceLifecycle refuses to create in a namespace that does not exist.
async fn app_with_namespace() -> axum::Router {
    let app = app();
    let namespace = r#"{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"default"}}"#;
    let (status, _) = call(&app, "POST", "/api/v1/namespaces", namespace).await;
    assert_eq!(status, StatusCode::CREATED);
    app
}

const CONFIGMAPS: &str = "/api/v1/namespaces/default/configmaps";

fn body_sizes(verb: &str) -> Option<(u64, f64)> {
    sample(
        "apiserver_request_body_size_bytes",
        &[("group", ""), ("resource", "configmaps"), ("verb", verb)],
    )
}

#[tokio::test]
async fn request_body_sizes_are_recorded_per_verb() {
    let app = app_with_namespace().await;
    let object = r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"a"}}"#;
    let (status, _) = call(&app, "POST", CONFIGMAPS, object).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body_sizes("create"), Some((1, object.len() as f64)));

    let item = format!("{CONFIGMAPS}/a");
    call(&app, "PUT", &item, object).await;
    assert_eq!(body_sizes("update"), Some((1, object.len() as f64)));

    // delete.go:88 records the read of an empty DeleteOptions body as well.
    call(&app, "DELETE", &item, "").await;
    assert_eq!(body_sizes("delete"), Some((1, 0.0)));
    call(&app, "DELETE", CONFIGMAPS, "").await;
    assert_eq!(body_sizes("delete_collection"), Some((1, 0.0)));

    // Reads have no body to record.
    call(&app, "GET", CONFIGMAPS, "").await;
    assert_eq!(body_sizes("get"), None);
    assert_eq!(body_sizes("list"), None);
}

#[tokio::test]
async fn watch_events_are_counted_and_sized() {
    let app = app_with_namespace().await;
    for name in ["a", "b"] {
        let object =
            format!(r#"{{"apiVersion":"v1","kind":"ConfigMap","metadata":{{"name":"{name}"}}}}"#);
        call(&app, "POST", CONFIGMAPS, &object).await;
    }
    let (status, stream) = call(
        &app,
        "GET",
        &format!("{CONFIGMAPS}?watch=true&timeoutSeconds=1"),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let events = stream.iter().filter(|b| **b == b'\n').count() as u64;
    assert!(events >= 2, "{}", String::from_utf8_lossy(&stream));

    let labels = [("group", ""), ("version", "v1"), ("resource", "configmaps")];
    assert_eq!(
        sample("apiserver_watch_events_total", &labels),
        Some((events, 0.0))
    );
    assert_eq!(
        sample("apiserver_watch_events_sizes", &labels),
        Some((events, stream.len() as f64))
    );
}

/// `apiserver_watch_list_duration_seconds` (metrics.go:288-297), observed once
/// the initial-events-end bookmark is sent (handlers/watch.go:298-312).
#[tokio::test]
async fn watch_list_latency_is_recorded_at_the_initial_events_end() {
    let app = app_with_namespace().await;
    let labels = [
        ("group", ""),
        ("version", "v1"),
        ("resource", "configmaps"),
        ("scope", "namespace"),
    ];
    let observed = || sample("apiserver_watch_list_duration_seconds", &labels).map(|s| s.0);

    let watch = format!("{CONFIGMAPS}?watch=true&timeoutSeconds=1");
    call(&app, "GET", &watch, "").await;
    assert!(matches!(observed(), None | Some(0)), "{:?}", observed());

    let watch_list = format!(
        "{watch}&sendInitialEvents=true&allowWatchBookmarks=true&resourceVersionMatch=NotOlderThan"
    );
    let (status, stream) = call(&app, "GET", &watch_list, "").await;
    assert_eq!(status, StatusCode::OK);
    let stream = String::from_utf8_lossy(&stream);
    assert!(stream.contains("k8s.io/initial-events-end"), "{stream}");
    assert_eq!(observed(), Some(1));
}
