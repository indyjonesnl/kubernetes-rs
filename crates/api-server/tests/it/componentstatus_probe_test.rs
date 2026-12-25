//! `GET /api/v1/componentstatuses` probes the scheduler and
//! controller-manager.
//!
//! Upstream: `componentStatusStorage.serversToValidate`
//! (pkg/registry/core/rest/storage_core.go:553-565), `HttpServer.DoServerCheck`
//! (pkg/registry/core/componentstatus/validator.go), `REST.List`/`REST.Get`
//! (rest.go) and `DoHTTPProbe` (pkg/probe/http/http.go).

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    routing::get as route_get,
};
use kubernetes_rs_api_server::{
    handlers::componentstatus::{http_server_check, http_server_check_within},
    router::build_router,
    state::ApiServerState,
};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{memory::MemoryStorage, StorageBackend};
use serde_json::Value;
use tower::ServiceExt;

fn router() -> axum::Router {
    build_router(Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    )))
}

async fn get(uri: &str) -> (StatusCode, Value) {
    let response = router()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn names(list: &Value) -> Vec<&str> {
    list["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["metadata"]["name"].as_str().unwrap())
        .collect()
}

/// Nothing listens on 10257 or 10259 in a test process.
#[tokio::test]
async fn unreachable_components_are_unhealthy() {
    for (name, port) in [("controller-manager", 10257), ("scheduler", 10259)] {
        let (_, status) = get(&format!("/api/v1/componentstatuses/{name}")).await;
        let condition = &status["conditions"][0];
        assert_eq!(condition["status"], "False", "{status}");
        let message = condition["message"].as_str().unwrap_or_default();
        assert_eq!(
            message,
            format!(
                "Get \"https://127.0.0.1:{port}/healthz\": \
                 dial tcp 127.0.0.1:{port}: connect: connection refused"
            ),
            "{status}"
        );
    }
}

#[tokio::test]
async fn unknown_component_is_not_found() {
    let (code, status) = get("/api/v1/componentstatuses/nope").await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert_eq!(status["message"], "componentstatus \"nope\" not found");
}

/// `matchesPredicate` (rest.go): only the generic ObjectMeta fields, and no
/// component has labels.
#[tokio::test]
async fn list_applies_selectors() {
    let (_, list) = get("/api/v1/componentstatuses?fieldSelector=metadata.name%3Dscheduler").await;
    assert_eq!(names(&list), ["scheduler"], "{list}");
    let (_, list) = get("/api/v1/componentstatuses?labelSelector=a%3Db").await;
    assert_eq!(names(&list), Vec::<&str>::new(), "{list}");
}

/// `ToConditionStatus` (rest.go) over the results of `DoHTTPProbe`
/// (pkg/probe/http/http.go): the body of a success, the status code of a
/// failure, `Unknown` for a redirect that is not followed.
#[tokio::test]
async fn probe_results_become_conditions() {
    let app = axum::Router::new()
        .route("/ok", route_get(|| async { "ok" }))
        .route(
            "/bad",
            route_get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
        )
        .route(
            "/moved",
            route_get(|| async { (StatusCode::FOUND, "gone") }),
        )
        .route(
            "/loop",
            route_get(|| async { (StatusCode::FOUND, [(header::LOCATION, "/loop")]) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let absolute = format!("{base}/absolute");
    let location = absolute.clone();
    let app = app.route(
        "/absolute",
        route_get(move || async move { (StatusCode::FOUND, [(header::LOCATION, location)]) }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let probe = |path: &str| {
        let url = format!("{base}{path}");
        async move {
            let c = http_server_check(&url).await;
            (c.status, c.message, c.error)
        }
    };
    let some = |s: &str| Some(s.to_string());
    assert_eq!(probe("/ok").await, ("True".into(), some("ok"), None));
    assert_eq!(
        probe("/bad").await,
        (
            "False".into(),
            some("HTTP probe failed with statuscode: 500"),
            None
        )
    );
    assert_eq!(
        probe("/moved").await,
        (
            "Unknown".into(),
            some("Probe terminated redirects, Response body: gone"),
            None
        )
    );
    assert_eq!(
        probe("/loop").await,
        (
            "False".into(),
            some("Get \"/loop\": stopped after 10 redirects"),
            None
        )
    );
    assert_eq!(
        probe("/absolute").await.1,
        Some(format!("Get \"{absolute}\": stopped after 10 redirects"))
    );
}

/// `Client.do` (net/http/client.go): a `Location` that does not parse fails the
/// request, and a body that outlives `Client.Timeout` is a probe error.
#[tokio::test]
async fn bad_location_and_body_timeout_are_errors() {
    let app = axum::Router::new()
        .route(
            "/bad-location",
            route_get(|| async { (StatusCode::FOUND, [(header::LOCATION, "http://[::1")]) }),
        )
        .route(
            "/stall",
            route_get(|| async {
                Body::from_stream(futures::stream::pending::<Result<String, std::io::Error>>())
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let c = http_server_check(&format!("{base}/bad-location")).await;
    assert_eq!(c.status, "False");
    let message = c.message.unwrap_or_default();
    assert!(
        message.starts_with(&format!(
            "Get \"{base}/bad-location\": failed to parse Location header \"http://[::1\": "
        )),
        "{message}"
    );

    let c =
        http_server_check_within(&format!("{base}/stall"), std::time::Duration::from_secs(1)).await;
    assert_eq!(c.status, "Unknown");
    assert_eq!(
        c.error.as_deref(),
        Some(
            "context deadline exceeded (Client.Timeout or context cancellation while reading body)"
        )
    );
}

/// `Client.do` sets `Referer` to the previous URL on a followed redirect, and
/// reports the refused hop's `Location` (net/http/client.go, `ue.URL = loc`).
#[tokio::test]
async fn redirects_send_a_referer() {
    let app = axum::Router::new()
        .route(
            "/from",
            route_get(|| async { (StatusCode::FOUND, [(header::LOCATION, "/to")]) }),
        )
        .route(
            "/to",
            route_get(|headers: axum::http::HeaderMap| async move {
                headers
                    .get(header::REFERER)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("none")
                    .to_string()
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let c = http_server_check(&format!("{base}/from")).await;
    assert_eq!(c.message, Some(format!("{base}/from")));
}
