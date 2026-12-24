//! The deprecated `watch/` paths the installer adds for every watchable
//! resource (`apiserver/pkg/endpoints/installer.go:529-541`, `:568-595`).

use axum::http::StatusCode;
use futures::StreamExt;
use kubernetes_rs_api_server::legacy_watch::rewrite;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use std::time::Duration;

/// The first `ADDED` object name a watch of `uri` delivers.
async fn first_added(server: &TestApiServer, uri: &str) -> String {
    let resp = server.respond("GET", uri, None, None).await;
    assert_eq!(resp.status(), StatusCode::OK, "{uri}");
    let mut body = resp.into_body().into_data_stream();
    let mut buf = String::new();
    let read = async {
        loop {
            if let Some((line, _)) = buf.split_once('\n') {
                return serde_json::from_str::<Value>(line).unwrap();
            }
            let chunk = body.next().await.expect("watch ended").unwrap();
            buf.push_str(&String::from_utf8_lossy(&chunk));
        }
    };
    let event = tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .unwrap_or_else(|_| panic!("no event from {uri}"));
    assert_eq!(event["type"], "ADDED", "{uri}: {event}");
    event["object"]["metadata"]["name"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn create_configmap(server: &TestApiServer, name: &str) {
    let cm = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}});
    let (status, body) = server
        .post("/api/v1/namespaces/default/configmaps", &cm)
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn cluster_wide_and_item_forms_stream() {
    let server = TestApiServer::new();
    create_configmap(&server, "a").await;
    create_configmap(&server, "b").await;

    let all = "/api/v1/watch/configmaps?resourceVersion=0";
    assert_eq!(first_added(&server, all).await, "a");
    let item = "/api/v1/watch/namespaces/default/configmaps/b?resourceVersion=0";
    assert_eq!(first_added(&server, item).await, "b");
}

#[tokio::test]
async fn group_resource_item_form_streams() {
    let server = TestApiServer::new();
    let role = json!({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "ClusterRole",
        "metadata": {"name": "watched"},
        "rules": []
    });
    let (status, body) = server
        .post("/apis/rbac.authorization.k8s.io/v1/clusterroles", &role)
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let uri = "/apis/rbac.authorization.k8s.io/v1/watch/clusterroles/watched?resourceVersion=0";
    assert_eq!(first_added(&server, uri).await, "watched");
}

#[tokio::test]
async fn item_form_rejects_a_selector_for_another_object() {
    let server = TestApiServer::new();
    let uri = "/api/v1/watch/namespaces/default/configmaps/a?fieldSelector=metadata.name%3Db";
    let resp = server.respond("GET", uri, None, None).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

fn rewritten(uri: &str) -> Option<String> {
    rewrite(&uri.parse().unwrap()).map(|r| r.unwrap().to_string())
}

#[test]
fn collection_and_item_forms_are_rewritten() {
    for (from, to) in [
        ("/api/v1/watch/pods", "/api/v1/pods?watch=true"),
        ("/api/v1/watch/namespaces", "/api/v1/namespaces?watch=true"),
        (
            "/api/v1/watch/namespaces/a",
            "/api/v1/namespaces?fieldSelector=metadata.name%3Da&watch=true",
        ),
        (
            "/apis/apps/v1/watch/namespaces/a/deployments?resourceVersion=0&watch=false",
            "/apis/apps/v1/namespaces/a/deployments?resourceVersion=0&watch=true",
        ),
        (
            "/apis/apps/v1/watch/namespaces/a/deployments/d?fieldSelector=",
            "/apis/apps/v1/namespaces/a/deployments?fieldSelector=metadata.name%3Dd&watch=true",
        ),
        (
            "/api/v1/watch/nodes/n?fieldSelector=metadata.name%3Dn",
            "/api/v1/nodes?fieldSelector=metadata.name%3Dn&watch=true",
        ),
    ] {
        assert_eq!(rewritten(from).as_deref(), Some(to), "{from}");
    }
}

#[test]
fn other_paths_are_not_legacy_watches() {
    for path in [
        "/api/v1/pods",
        "/api/v1/watch",
        "/apis/apps/v1/namespaces/a/watch",
        "/api/v1/watch/namespaces/a/status",
        "/api/v1/watch/namespaces/a/pods/p/log",
        "/api/v1/watch/nodes/n/status",
        "/api/v1/watch/componentstatuses",
    ] {
        assert_eq!(rewritten(path), None, "{path}");
    }
}
