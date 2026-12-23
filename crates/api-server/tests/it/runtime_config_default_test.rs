//! `DefaultAPIResourceConfigSource` (pkg/controlplane/instance.go) is applied
//! with or without `--runtime-config`: beta and alpha versions are served only
//! when the flag enables them.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use kubernetes_rs_api_server::router::build_router;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_api_server::upstream_flags::apply_runtime_config;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_discovery::runtime_config_serves_version;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

async fn get(app: &axum::Router, path: &str) -> (StatusCode, String) {
    let req = Request::builder().uri(path).body(Body::empty()).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// The runtime config is process-wide; nextest runs each test in its own.
#[tokio::test]
async fn beta_versions_are_off_unless_runtime_config_enables_them() {
    const V1: &str = "/apis/certificates.k8s.io/v1";
    const BETA: &str = "/apis/certificates.k8s.io/v1beta1";
    let state = ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"runtime-config-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    let app = build_router(Arc::new(state));

    let served = || runtime_config_serves_version("certificates.k8s.io", "v1beta1");

    apply_runtime_config(&[]).unwrap();
    assert_eq!(get(&app, V1).await.0, StatusCode::OK);
    assert!(!served());
    assert_eq!(get(&app, BETA).await.0, StatusCode::NOT_FOUND);
    let (s, group) = get(&app, "/apis/certificates.k8s.io").await;
    assert_eq!(s, StatusCode::OK);
    assert!(!group.contains("v1beta1"), "{group}");

    // What the beta paths then answer depends on their feature gates.
    apply_runtime_config(&["certificates.k8s.io/v1beta1=true".to_string()]).unwrap();
    assert!(served());
}
