//! `GET /` and `GET /index.html` list the server's paths
//! (`routes.Index.Install`, apiserver/pkg/server/routes/index.go:50-73).

use kubernetes_rs_api_server::apiservice_registration::{
    APIHandlerManager, AggregatorHandlerManager,
};
use kubernetes_rs_api_server::root_index::{listed_paths, ZpagesInstalled};
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::APIService;
use kubernetes_rs_storage::StorageBackend;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use std::sync::Arc;

async fn raw(s: &TestApiServer, path: &str) -> (u16, axum::http::HeaderMap, String, Value) {
    let (st, headers, bytes, v) = s.send_with_headers("GET", path, &[], None).await;
    (st.as_u16(), headers, String::from_utf8(bytes).unwrap(), v)
}

fn paths(v: &Value) -> Vec<String> {
    v["paths"]
        .as_array()
        .unwrap_or_else(|| panic!("no paths in {v}"))
        .iter()
        .map(|p| p.as_str().unwrap().to_string())
        .collect()
}

/// `IndexLister` answers 200 with `application/json`, and the body is
/// `json.MarshalIndent(RootPaths{Paths}, "", "  ")` over the sorted union.
#[tokio::test]
async fn the_root_lists_the_servers_paths_as_indented_json() {
    let s = TestApiServer::new();
    let (st, headers, body, v) = raw(&s, "/").await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        headers[axum::http::header::CONTENT_TYPE],
        "application/json"
    );
    assert!(
        body.starts_with("{\n  \"paths\": [\n    \"/"),
        "not MarshalIndent output: {body}"
    );
    assert!(!body.ends_with('\n'), "WriteRawJSON adds no newline");

    let p = paths(&v);
    let mut sorted = p.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(p, sorted, "ListedPaths is the sorted set");

    for want in [
        "/api",
        "/api/v1",
        "/apis",
        "/apis/",
        "/apis/apps",
        "/apis/apps/v1",
        "/apis/apiregistration.k8s.io",
        "/apis/apiregistration.k8s.io/v1",
        "/healthz",
        "/healthz/ping",
        "/livez",
        "/livez/ping",
        "/readyz",
        "/readyz/ping",
        "/metrics",
        "/openapi/v2",
        "/openapi/v3",
        "/openapi/v3/",
        "/version",
    ] {
        assert!(p.contains(&want.to_string()), "missing {want}: {p:?}");
    }
    // `UnlistedHandle*` paths and resource paths are not listed.
    for not in [
        "/",
        "/index.html",
        "/debug/pprof",
        "/apis/apps/v1/deployments",
    ] {
        assert!(!p.contains(&not.to_string()), "unexpected {not}");
    }
    // The OIDC web services exist only with a configured issuer.
    assert!(!p.contains(&"/.well-known/openid-configuration".to_string()));
}

#[tokio::test]
async fn index_html_is_the_same_document() {
    let s = TestApiServer::new();
    let (_, _, root, _) = raw(&s, "/").await;
    let (st, _, index, _) = raw(&s, "/index.html").await;
    assert_eq!(st, 200);
    assert_eq!(index, root);
}

/// `IndexLister.ServeHTTP` never looks at the method (index.go:70-73), and
/// both paths are registered with `UnlistedHandle` (:53-56).
#[tokio::test]
async fn the_index_answers_every_method() {
    let s = TestApiServer::new();
    let (_, _, want, _) = raw(&s, "/").await;
    for path in ["/", "/index.html"] {
        for method in ["POST", "PUT", "PATCH", "DELETE", "OPTIONS"] {
            let (st, _, body, _) = s.send_with_headers(method, path, &[], None).await;
            assert_eq!(st.as_u16(), 200, "{method} {path}");
            assert_eq!(String::from_utf8(body).unwrap(), want, "{method} {path}");
        }
    }
}

fn api_service(name: &str, group: &str, version: &str) -> APIService {
    serde_json::from_value(
        json!({"apiVersion": "apiregistration.k8s.io/v1", "kind": "APIService",
        "metadata": {"name": name},
        "spec": {"group": group, "version": version,
                 "groupPriorityMinimum": 100, "versionPriority": 10}}),
    )
    .unwrap()
}

/// The index lists what `AddAPIService` registered with the aggregator's mux
/// (apiserver.go:564-595) until `RemoveAPIService` unregisters it (:609-640),
/// so a CRD or aggregated group shows up.
#[tokio::test]
async fn api_services_add_their_group_and_version_paths() {
    // A local aggregator, not `install_handler_manager`: that one is
    // process-global and would leak into the other tests of this binary.
    let aggregator = AggregatorHandlerManager::new(None);
    let state = Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    ));
    for version in ["v1beta1", "v1alpha1"] {
        aggregator
            .add_api_service(&api_service(
                &format!("{version}.metrics.example.com"),
                "metrics.example.com",
                version,
            ))
            .unwrap();
    }
    let index = || listed_paths(&state, ZpagesInstalled::default(), Some(&aggregator));
    let p = index();
    for want in [
        "/apis/metrics.example.com",
        "/apis/metrics.example.com/v1beta1",
        "/apis/metrics.example.com/v1alpha1",
    ] {
        assert!(p.contains(&want.to_string()), "missing {want}: {p:?}");
    }

    aggregator.remove_api_service("v1beta1.metrics.example.com");
    aggregator.remove_api_service("v1alpha1.metrics.example.com");
    let p = index();
    assert!(
        !p.iter().any(|x| x.starts_with("/apis/metrics.example.com")),
        "{p:?}"
    );
}
