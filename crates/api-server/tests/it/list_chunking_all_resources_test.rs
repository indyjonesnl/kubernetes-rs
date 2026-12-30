//! LIST is paged for every resource, by key, as `etcd3.GetList` does
//! (staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go, release-1.35):
//! `limit` bounds the page, `continue` (storage/continue.go) resumes at a key
//! and reads at the first page's revision, `remainingItemCount` is set only
//! for an empty predicate (#7013).

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const SECRETS: &str = "/api/v1/namespaces/default/secrets";
const CONFIGMAPS: &str = "/api/v1/namespaces/default/configmaps";

async fn create(api: &TestApiServer, uri: &str, body: Value) {
    let (status, resp) = api.post(uri, &body).await;
    assert_eq!(status, StatusCode::CREATED, "{resp}");
}

async fn list(api: &TestApiServer, uri: &str) -> Value {
    let (status, body) = api.get(uri).await;
    assert_eq!(status, StatusCode::OK, "GET {uri}: {body}");
    body
}

fn names(body: &Value) -> Vec<String> {
    body["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|i| i["metadata"]["name"].as_str().unwrap().to_string())
        .collect()
}

fn next(body: &Value) -> Option<String> {
    body["metadata"]["continue"]
        .as_str()
        .filter(|c| !c.is_empty())
        .map(str::to_string)
}

fn object(api_version: &str, kind: &str, name: &str) -> Value {
    json!({"apiVersion": api_version, "kind": kind, "metadata": {"name": name}})
}

async fn seed(api: &TestApiServer, uri: &str, kind: &str, wanted: &[&str]) {
    for name in wanted {
        create(api, uri, object("v1", kind, name)).await;
    }
}

#[tokio::test]
async fn secrets_are_listed_in_chunks() {
    let api = TestApiServer::new();
    seed(&api, SECRETS, "Secret", &["e", "c", "a", "d", "b"]).await;

    let first = list(&api, &format!("{SECRETS}?limit=2")).await;
    assert_eq!(names(&first), ["a", "b"]);
    assert_eq!(first["metadata"]["remainingItemCount"], 3);
    let token = next(&first).expect("continue");

    let second = list(&api, &format!("{SECRETS}?limit=2&continue={token}")).await;
    assert_eq!(names(&second), ["c", "d"]);
    assert_eq!(second["metadata"]["remainingItemCount"], 1);
    assert_eq!(
        second["metadata"]["resourceVersion"], first["metadata"]["resourceVersion"],
        "later pages are read at the first page's revision"
    );
    let token = next(&second).expect("continue");

    let last = list(&api, &format!("{SECRETS}?limit=2&continue={token}")).await;
    assert_eq!(names(&last), ["e"]);
    assert_eq!(next(&last), None);
    assert!(last["metadata"].get("remainingItemCount").is_none());
}

/// A token names a key, not a position: deleting what was already returned
/// must not make the next page skip anything.
#[tokio::test]
async fn delete_between_pages_skips_nothing() {
    let api = TestApiServer::new();
    seed(&api, CONFIGMAPS, "ConfigMap", &["a", "b", "c", "d"]).await;

    let first = list(&api, &format!("{CONFIGMAPS}?limit=2")).await;
    assert_eq!(names(&first), ["a", "b"]);
    let token = next(&first).expect("continue");
    let (status, body) = api.delete(&format!("{CONFIGMAPS}/a")).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let second = list(&api, &format!("{CONFIGMAPS}?limit=2&continue={token}")).await;
    assert_eq!(names(&second), ["c", "d"]);
}

/// `ValidateListOptions` (storage/interfaces.go).
#[tokio::test]
async fn continue_refuses_a_resource_version() {
    let api = TestApiServer::new();
    seed(&api, SECRETS, "Secret", &["a", "b"]).await;
    let first = list(&api, &format!("{SECRETS}?limit=1")).await;
    let token = next(&first).expect("continue");

    let (status, body) = api
        .get(&format!("{SECRETS}?resourceVersion=5&continue={token}"))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["message"],
        "specifying resource version is not allowed when using continue"
    );
    // "0" is allowed.
    let second = list(
        &api,
        &format!("{SECRETS}?resourceVersion=0&continue={token}"),
    )
    .await;
    assert_eq!(names(&second), ["b"]);
}

#[tokio::test]
async fn a_bad_continue_token_is_a_bad_request() {
    let api = TestApiServer::new();
    let (status, body) = api.get(&format!("{SECRETS}?continue=%21%21")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .starts_with("invalid continue token: "),
        "{body}"
    );
}

/// The page is filled with matches, and `remainingItemCount` is left out
/// (`PrepareContinueToken`).
#[tokio::test]
async fn a_selector_pages_the_matches_without_a_count() {
    let api = TestApiServer::new();
    for (name, app) in [("a", "x"), ("b", "y"), ("c", "x"), ("d", "x")] {
        let mut cm = object("v1", "ConfigMap", name);
        cm["metadata"]["labels"] = json!({ "app": app });
        create(&api, CONFIGMAPS, cm).await;
    }
    let uri = format!("{CONFIGMAPS}?labelSelector=app%3Dx&limit=2");
    let first = list(&api, &uri).await;
    assert_eq!(names(&first), ["a", "c"]);
    assert!(first["metadata"].get("remainingItemCount").is_none());
    let token = next(&first).expect("continue");
    let second = list(&api, &format!("{uri}&continue={token}")).await;
    assert_eq!(names(&second), ["d"]);
    assert_eq!(next(&second), None);
}

/// Across namespaces the key is `namespace/name`; a Table carries the same
/// list metadata.
#[tokio::test]
async fn cluster_wide_deployments_and_their_table_are_chunked() {
    let api = TestApiServer::new();
    for (ns, name) in [("ns-b", "a"), ("ns-a", "z"), ("ns-a", "b")] {
        create(
            &api,
            &format!("/apis/apps/v1/namespaces/{ns}/deployments"),
            json!({
                "apiVersion": "apps/v1", "kind": "Deployment",
                "metadata": {"name": name},
                "spec": {
                    "selector": {"matchLabels": {"a": "b"}},
                    "template": {
                        "metadata": {"labels": {"a": "b"}},
                        "spec": {"containers": [{"name": "c", "image": "i"}]}
                    }
                }
            }),
        )
        .await;
    }
    let uri = "/apis/apps/v1/deployments";
    let first = list(&api, &format!("{uri}?limit=2")).await;
    assert_eq!(names(&first), ["b", "z"]);
    let token = next(&first).expect("continue");
    let second = list(&api, &format!("{uri}?limit=2&continue={token}")).await;
    assert_eq!(names(&second), ["a"]);

    let (status, _, _, table) = api
        .send_with_headers(
            "GET",
            &format!("{uri}?limit=2"),
            &[("accept", "application/json;as=Table;g=meta.k8s.io;v=v1")],
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{table}");
    assert_eq!(table["kind"], "Table");
    assert_eq!(table["rows"].as_array().unwrap().len(), 2);
    assert_eq!(table["metadata"]["remainingItemCount"], 1, "{table}");
    assert!(next(&table).is_some(), "{table}");
}

#[tokio::test]
async fn events_are_chunked_in_both_groups() {
    let api = TestApiServer::new();
    let events = "/api/v1/namespaces/default/events";
    for name in ["b", "a"] {
        let mut event = object("v1", "Event", name);
        event["involvedObject"] = json!({"kind": "Pod", "namespace": "default", "name": "p"});
        create(&api, events, event).await;
    }
    for uri in [events, "/apis/events.k8s.io/v1/namespaces/default/events"] {
        let first = list(&api, &format!("{uri}?limit=1")).await;
        assert_eq!(names(&first), ["a"], "{uri}");
        let token = next(&first).expect("continue");
        let second = list(&api, &format!("{uri}?limit=1&continue={token}")).await;
        assert_eq!(names(&second), ["b"], "{uri}");
    }
}

#[tokio::test]
async fn custom_resources_are_chunked() {
    let api = TestApiServer::new();
    create(
        &api,
        "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
        json!({
            "apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
            "metadata": {"name": "widgets.chunk.example.com"},
            "spec": {
                "group": "chunk.example.com", "scope": "Namespaced",
                "names": {"plural": "widgets", "kind": "Widget"},
                "versions": [{"name": "v1", "served": true, "storage": true,
                    "schema": {"openAPIV3Schema": {"type": "object"}}}]
            }
        }),
    )
    .await;
    api.wait_crd_established("widgets.chunk.example.com").await;
    let uri = "/apis/chunk.example.com/v1/namespaces/default/widgets";
    for name in ["b", "a"] {
        create(&api, uri, object("chunk.example.com/v1", "Widget", name)).await;
    }
    let first = list(&api, &format!("{uri}?limit=1")).await;
    assert_eq!(names(&first), ["a"]);
    assert_eq!(first["metadata"]["remainingItemCount"], 1);
    let token = next(&first).expect("continue");
    let second = list(&api, &format!("{uri}?limit=1&continue={token}")).await;
    assert_eq!(names(&second), ["b"]);
}

/// `handleCompactedErrorForPaging` (storage/etcd3/errors.go): 410
/// `Expired` with a token that resumes at the latest revision.
#[tokio::test]
async fn a_compacted_token_is_expired_and_resumable() {
    let api = TestApiServer::new();
    seed(&api, SECRETS, "Secret", &["a", "b", "c"]).await;
    let first = list(&api, &format!("{SECRETS}?limit=1")).await;
    let token = next(&first).expect("continue");
    api.storage.compact_to(1_000_000);

    let (status, body) = api
        .get(&format!("{SECRETS}?limit=1&continue={token}"))
        .await;
    assert_eq!(status, StatusCode::GONE, "{body}");
    assert_eq!(body["reason"], "Expired", "{body}");
    let token = next(&body).expect("inconsistent continue token");
    let resumed = list(&api, &format!("{SECRETS}?limit=1&continue={token}")).await;
    assert_eq!(names(&resumed), ["b"]);
}

/// The token resumes right after the last returned key
/// (`PrepareContinueToken`), so a resumed inconsistent list also returns an
/// object created before the next one of the first snapshot.
#[tokio::test]
async fn a_resumed_compacted_list_sees_keys_created_after_the_last_one() {
    let api = TestApiServer::new();
    seed(&api, SECRETS, "Secret", &["a", "c"]).await;
    let first = list(&api, &format!("{SECRETS}?limit=1")).await;
    let token = next(&first).expect("continue");
    api.storage.compact_to(1_000_000);
    seed(&api, SECRETS, "Secret", &["b"]).await;

    let (status, body) = api
        .get(&format!("{SECRETS}?limit=1&continue={token}"))
        .await;
    assert_eq!(status, StatusCode::GONE, "{body}");
    let token = next(&body).expect("inconsistent continue token");
    let resumed = list(&api, &format!("{SECRETS}?limit=1&continue={token}")).await;
    assert_eq!(names(&resumed), ["b"]);
}
