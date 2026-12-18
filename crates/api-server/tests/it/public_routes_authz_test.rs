//! The health, metrics, OIDC and discovery routes run the same filter chain as
//! every other route: what an unauthenticated caller can read is decided by
//! the bootstrap RBAC, not by the route being left outside authentication.
//!
//! Upstream: `DefaultBuildHandlerChain` (`apiserver/pkg/server/config.go`)
//! wraps every handler in `WithAuthentication`/`WithAuthorization`; the
//! bootstrap policy (`plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go`)
//! grants `system:public-info-viewer` (`/healthz`, `/livez`, `/readyz`,
//! `/version`) to `system:authenticated` and `system:unauthenticated`,
//! `system:discovery` (`/api`, `/apis`, `/openapi`, ...) to
//! `system:authenticated` only, `system:monitoring` (`/metrics`) to nobody by
//! default, and `system:service-account-issuer-discovery` (the OIDC documents)
//! to `system:serviceaccounts`.

use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, Method, Request, StatusCode},
};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::{ServiceAccountClaims, TokenManager};
use kubernetes_rs_common::authz::RBACAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::json;
use tower::ServiceExt;

const SECRET: &[u8] = b"test-secret";

async fn router_with_rbac(anonymous: bool) -> (axum::Router, Arc<TokenManager>) {
    let backend = Arc::new(StorageBackend::new_memory());
    kubernetes_rs_apiserver_bootstrap::bootstrap_default_rbac(backend.clone())
        .await
        .unwrap();
    backend
        .create(
            &build_key("serviceaccounts", Some("default"), "tester"),
            &json!({
                "apiVersion": "v1",
                "kind": "ServiceAccount",
                "metadata": { "name": "tester", "namespace": "default", "uid": "sa-uid-1" },
            }),
        )
        .await
        .unwrap();
    let token_manager = Arc::new(TokenManager::new(SECRET));
    let state = ApiServerState::new(
        backend.clone(),
        token_manager.clone(),
        Arc::new(RBACAuthorizer::new(backend)),
        Arc::new(MetricsRegistry::new()),
        false, // skip_auth OFF: the real filter chain
    )
    .with_anonymous_enabled(anonymous);
    (build_router(Arc::new(state)), token_manager)
}

async fn status(router: &axum::Router, path: &str, bearer: Option<&str>) -> StatusCode {
    let mut b = Request::builder().method(Method::GET).uri(path);
    if let Some(t) = bearer {
        b = b.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    router
        .clone()
        .oneshot(b.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}

fn sa_token(tm: &TokenManager) -> String {
    tm.generate_token(ServiceAccountClaims::new(
        "tester".to_string(),
        "default".to_string(),
        "sa-uid-1".to_string(),
        1,
    ))
    .unwrap()
}

/// `system:public-info-viewer` is bound to `system:unauthenticated`: health and
/// version stay readable without credentials.
#[tokio::test]
async fn anonymous_can_read_health_and_version() {
    let (router, _) = router_with_rbac(true).await;
    for path in ["/healthz", "/livez", "/readyz", "/version"] {
        assert_eq!(
            status(&router, path, None).await,
            StatusCode::OK,
            "anonymous GET {path}"
        );
    }
    // The rule lists only the bare paths (policy.go `system:public-info-viewer`:
    // "/livez", "/readyz", "/healthz", "/version", "/version/"); the individual
    // checks need `system:monitoring`, so an anonymous caller gets a 403.
    for path in ["/healthz/ping", "/livez/ping", "/readyz/ping"] {
        assert_eq!(
            status(&router, path, None).await,
            StatusCode::FORBIDDEN,
            "anonymous GET {path}"
        );
    }
}

/// Nothing grants `/metrics` to anonymous callers (`system:monitoring` has no
/// default binding), and `system:discovery` is bound to `system:authenticated`
/// only (policy.go): anonymous discovery, OpenAPI and OIDC are 403.
#[tokio::test]
async fn anonymous_is_forbidden_from_metrics_discovery_and_oidc() {
    let (router, _) = router_with_rbac(true).await;
    for path in [
        "/metrics",
        "/api",
        "/api/v1",
        "/apis",
        "/apis/apps/v1",
        "/openapi/v2",
        "/openapi/v3",
        "/.well-known/openid-configuration",
        "/openid/v1/jwks",
    ] {
        assert_eq!(
            status(&router, path, None).await,
            StatusCode::FORBIDDEN,
            "anonymous GET {path}"
        );
    }
}

/// An authenticated ServiceAccount (`system:authenticated` and
/// `system:serviceaccounts`) reads discovery and the OIDC documents, but still
/// not `/metrics`.
#[tokio::test]
async fn authenticated_service_account_reads_discovery_but_not_metrics() {
    let (router, tm) = router_with_rbac(true).await;
    let token = sa_token(&tm);
    for path in ["/api", "/api/v1", "/apis", "/apis/apps/v1", "/version"] {
        assert_eq!(
            status(&router, path, Some(&token)).await,
            StatusCode::OK,
            "authenticated GET {path}"
        );
    }
    for path in ["/.well-known/openid-configuration", "/openid/v1/jwks"] {
        let s = status(&router, path, Some(&token)).await;
        assert!(
            s != StatusCode::FORBIDDEN && s != StatusCode::UNAUTHORIZED,
            "service-account-issuer-discovery must allow {path}, got {s}"
        );
    }
    assert_eq!(
        status(&router, "/metrics", Some(&token)).await,
        StatusCode::FORBIDDEN
    );
}

/// `--anonymous-auth=false` makes every one of them a 401 for a credential-less
/// request (upstream: the anonymous authenticator is not in the chain).
#[tokio::test]
async fn anonymous_auth_off_makes_every_route_unauthorized() {
    let (router, tm) = router_with_rbac(false).await;
    for path in [
        "/healthz", "/livez", "/readyz", "/version", "/metrics", "/api", "/apis",
    ] {
        assert_eq!(
            status(&router, path, None).await,
            StatusCode::UNAUTHORIZED,
            "unauthenticated GET {path}"
        );
    }
    // A valid token still works.
    assert_eq!(
        status(&router, "/healthz", Some(&sa_token(&tm))).await,
        StatusCode::OK
    );
}
