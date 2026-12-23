//! `/apis` content negotiation: `rootAPIsHandler.restfulHandle`
//! (apiserver/pkg/endpoints/discovery/root.go:136-141) writes the APIGroupList
//! through `responsewriters.WriteObjectNegotiated`, so YAML is served when
//! asked for.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use kubernetes_rs_api_server::router::build_router;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

#[tokio::test]
async fn apis_serves_the_group_list_as_yaml() {
    let state = ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"apis-yaml-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    let app = build_router(Arc::new(state));
    for path in ["/apis", "/apis/"] {
        let req = Request::builder()
            .uri(path)
            .header("accept", "application/yaml")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(resp.headers()["content-type"], "application/yaml", "{path}");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(!body.starts_with(b"{"), "{path}: not block YAML");
        let list: serde_json::Value = serde_yaml::from_slice(&body).unwrap();
        assert_eq!(list["kind"], "APIGroupList", "{path}");
        let apps = list["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["name"] == "apps")
            .unwrap_or_else(|| panic!("{path}: no apps group"));
        assert_eq!(
            apps["preferredVersion"]["groupVersion"], "apps/v1",
            "{path}"
        );
        assert_eq!(apps["versions"][0]["version"], "v1", "{path}");
    }
}
