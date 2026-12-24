//! The proxy subresource must forward ALL HTTP methods to the backend, not
//! just GET/POST/PUT/PATCH/DELETE. The `[sig-network] Proxy version v1` e2e
//! sends OPTIONS (and others) and parses the backend's response; when OPTIONS
//! wasn't a registered method on the proxy route, axum returned 405 and the
//! body was empty ("unexpected end of JSON input"). The routes are now `any()`.
//!
//! We can't stand up a real backend in-process, so we assert the weaker but
//! decisive property: OPTIONS/HEAD are ROUTED to the proxy handler (same
//! outcome as GET) rather than rejected with 405 Method Not Allowed.

use axum::http::StatusCode;
use kubernetes_rs_storage::Storage;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::json;

async fn status_for(method: &str) -> StatusCode {
    let api = TestApiServer::new();
    // Seed a pod so the handler resolves a target; the loopback port 1 has
    // no listener, so the outcome is deterministic and non-405.
    api.storage
        .create(
            &kubernetes_rs_storage::build_key("pods", Some("default"), "agnhost"),
            &json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "agnhost", "namespace": "default"},
                "spec": {"containers": [{"name": "c", "image": "agnhost",
                    "ports": [{"containerPort": 1}]}]},
                "status": {"phase": "Running", "podIP": "192.0.2.1"}
            }),
        )
        .await
        .unwrap();
    let (status, _raw, _body) = api
        .send_raw(
            method,
            "/api/v1/namespaces/default/pods/agnhost/proxy",
            None,
            None,
        )
        .await;
    status
}

#[tokio::test]
async fn proxy_routes_all_methods_not_405() {
    // GET/HEAD on a bare `.../proxy` (no trailing slash) 301-redirect to
    // `.../proxy/`, matching the upstream apiserver (#410). Both are still
    // "routed" — the property this test guards is that no method hits a
    // 405 Method Not Allowed.
    for m in ["GET", "HEAD"] {
        let s = status_for(m).await;
        assert_eq!(
            s,
            StatusCode::MOVED_PERMANENTLY,
            "{m} on a bare proxy path must 301-redirect to the trailing-slash form"
        );
    }
    // The verb-test methods (the e2e sends OPTIONS, which previously wasn't a
    // registered route → 405) are proxied THROUGH to the handler, not
    // redirected. With no backend reachable the handler returns a
    // deterministic non-405 status (and crucially not the GET/HEAD 301).
    for m in ["OPTIONS"] {
        let s = status_for(m).await;
        assert_ne!(
            s,
            StatusCode::METHOD_NOT_ALLOWED,
            "{m} on the proxy subresource must be routed to the handler, not 405"
        );
        assert_ne!(
            s,
            StatusCode::MOVED_PERMANENTLY,
            "{m} must be proxied through, not redirected"
        );
    }
}

/// `nodes/{name}/proxy` is a Connecter like pods and services
/// (pkg/registry/core/node/rest/proxy.go), so the bare and trailing-slash
/// forms are served too (apiserver endpoints/installer.go).
#[tokio::test]
async fn node_proxy_serves_the_bare_and_trailing_slash_paths() {
    let api = TestApiServer::new();
    // The handler looks the node up first: a Status naming it, not the
    // router's empty 404, and no redirect for a node that does not exist.
    for (method, path) in [
        ("GET", "/api/v1/nodes/n1/proxy"),
        ("GET", "/api/v1/nodes/n1/proxy/"),
        ("POST", "/api/v1/nodes/n1/proxy"),
    ] {
        let (status, _, body) = api.send_raw(method, path, None, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
        assert!(body.to_string().contains("n1"), "{method} {path}: {body}");
    }
    api.storage
        .create(
            "/registry/nodes/n1",
            &json!({
                "apiVersion": "v1", "kind": "Node",
                "metadata": {"name": "n1"},
                "status": {"addresses": [{"type": "InternalIP", "address": "10.0.0.1"}]}
            }),
        )
        .await
        .unwrap();
    let (status, _, _) = api
        .send_raw("GET", "/api/v1/nodes/n1/proxy", None, None)
        .await;
    assert_eq!(status, StatusCode::MOVED_PERMANENTLY);
}

/// The 301 is sent by the proxy handler, after `ResourceLocation` succeeded
/// (apimachinery pkg/util/proxy/upgradeaware.go:192-231), so a bare `.../proxy`
/// of a missing object is rejected, not redirected.
#[tokio::test]
async fn bare_proxy_path_of_a_missing_object_is_not_redirected() {
    let api = TestApiServer::new();
    for path in [
        "/api/v1/namespaces/default/pods/absent/proxy",
        "/api/v1/namespaces/default/services/absent/proxy",
    ] {
        for method in ["GET", "HEAD"] {
            let (status, _, _) = api.send_raw(method, path, None, None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
        }
    }
}

/// `tryUpgrade` runs before `proxyRedirectsforRootPath`
/// (util/proxy/upgradeaware.go `ServeHTTP`): an upgrade request is not
/// redirected.
#[tokio::test]
async fn upgrade_request_on_a_bare_proxy_path_is_not_redirected() {
    let api = TestApiServer::new();
    api.storage
        .create(
            &kubernetes_rs_storage::build_key("pods", Some("default"), "agnhost"),
            &json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "agnhost", "namespace": "default"},
                "spec": {"containers": [{"name": "c", "image": "agnhost",
                    "ports": [{"containerPort": 1}]}]},
                "status": {"phase": "Running", "podIP": "192.0.2.1"}
            }),
        )
        .await
        .unwrap();
    let (status, _, _, _) = api
        .send_with_headers(
            "GET",
            "/api/v1/namespaces/default/pods/agnhost/proxy",
            &[("connection", "Upgrade"), ("upgrade", "websocket")],
            None,
        )
        .await;
    assert_ne!(status, StatusCode::MOVED_PERMANENTLY);
}

/// Pods' `ResourceLocation` (pkg/registry/core/pod/strategy.go:583-586): an
/// address that is not global unicast, here the api-server's own loopback, is
/// never dialled.
#[tokio::test]
async fn a_pod_at_a_loopback_address_is_not_dialled() {
    let api = TestApiServer::new();
    api.storage
        .create(
            &kubernetes_rs_storage::build_key("pods", Some("default"), "local"),
            &json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "local", "namespace": "default"},
                "spec": {"containers": [{"name": "c", "image": "agnhost"}]},
                "status": {"phase": "Running", "podIP": "127.0.0.1"}
            }),
        )
        .await
        .unwrap();
    let (status, _, body) = api
        .send_raw(
            "GET",
            "/api/v1/namespaces/default/pods/local:1/proxy/",
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
}
