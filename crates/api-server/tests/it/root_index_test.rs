//! `GET /` and `GET /index.html` list the server's paths
//! (`routes.Index.Install`, apiserver/pkg/server/routes/index.go:50-73).

use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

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

async fn seed_api_service(s: &TestApiServer, name: &str, group: &str, version: &str) {
    s.storage
        .create(
            &build_key("apiservices", None::<&str>, name),
            &json!({"apiVersion": "apiregistration.k8s.io/v1", "kind": "APIService",
                    "metadata": {"name": name},
                    "spec": {"group": group, "version": version,
                             "groupPriorityMinimum": 100, "versionPriority": 10}}),
        )
        .await
        .unwrap();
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

/// Every APIService went through `AddAPIService` (apiserver.go:564-595): its
/// `proxyPath` and the `/apis/<group>` discovery path are listed, so a CRD or
/// aggregated group shows up, and the legacy `v1.` one is just `/api`.
#[tokio::test]
async fn api_services_add_their_group_and_version_paths() {
    let s = TestApiServer::new();
    seed_api_service(
        &s,
        "v1beta1.metrics.example.com",
        "metrics.example.com",
        "v1beta1",
    )
    .await;
    seed_api_service(
        &s,
        "v1alpha1.metrics.example.com",
        "metrics.example.com",
        "v1alpha1",
    )
    .await;
    seed_api_service(&s, "v1.", "", "v1").await;
    let (st, _, body, v) = raw(&s, "/").await;
    assert_eq!(st, 200, "{body}");
    let p = paths(&v);
    for want in [
        "/apis/metrics.example.com",
        "/apis/metrics.example.com/v1beta1",
        "/apis/metrics.example.com/v1alpha1",
    ] {
        assert!(p.contains(&want.to_string()), "missing {want}: {p:?}");
    }
    assert_eq!(
        p.iter()
            .filter(|x| x.as_str() == "/apis/metrics.example.com")
            .count(),
        1,
        "a group is listed once however many versions it has"
    );
    // `v1.` registers `/api` only, never `/apis/` + empty group.
    assert!(!p.iter().any(|x| x == "/apis//v1"), "{p:?}");
}
