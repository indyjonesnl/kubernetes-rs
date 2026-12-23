//! `WithHTTPLogging` (apiserver/pkg/server/config.go:1083,
//! server/httplog/httplog.go:259-300) on the real handler chain.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::Request;
use kubernetes_rs_api_server::router::build_router;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_middleware::secure_serving::http_logging::HttpLogRecord;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

#[tokio::test]
async fn requests_are_logged_at_v3() {
    // `klog.V(3)`: nothing is recorded unless the level is enabled.
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_test_writer()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let app = build_router(Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )));
    let mut req = Request::builder()
        .uri("https://example.test/api/v1/namespaces?limit=1")
        .header("user-agent", "probe/1")
        .header("audit-id", "abc-123")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(ConnectInfo(std::net::SocketAddr::from((
            [10, 0, 0, 7],
            41000,
        ))));
    let resp = app.oneshot(req).await.unwrap();
    let record = resp
        .extensions()
        .get::<HttpLogRecord>()
        .expect("the request was logged");
    assert_eq!(record.verb, "LIST");
    assert_eq!(record.uri, "/api/v1/namespaces?limit=1");
    assert_eq!(record.user_agent, "probe/1");
    assert_eq!(record.audit_id, "abc-123");
    assert_eq!(record.src_ip, "10.0.0.7:41000");
    assert_eq!(record.status, 200);
}

/// `getVerbIfWatch` (metrics.go:793-803) reads `req.URL.Query()`, which
/// decodes keys and values.
#[tokio::test]
async fn the_watch_verb_is_read_from_the_decoded_query() {
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_test_writer()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let app = build_router(Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )));
    for (query, verb) in [("%77atch=true", "WATCH"), ("watch=%30", "LIST")] {
        let req = Request::builder()
            .uri(format!("/api/v1/namespaces?{query}&timeoutSeconds=1"))
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let record = resp.extensions().get::<HttpLogRecord>().unwrap();
        assert_eq!(record.verb, verb, "{query}");
    }
}
