//! `Store.DeleteCollection` lists with the request's `resourceVersion`
//! (pkg/registry/generic/registry/store.go), which
//! `storage.ValidateListOptions` (apiserver/pkg/storage/interfaces.go) reads
//! exactly at: the list always has a limit, `deleteCollectionPageSize`.

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const CMS: &str = "/api/v1/namespaces/default/configmaps";
const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
const WIDGETS: &str = "/apis/stable.example.com/v1/namespaces/default/widgets";

async fn create(state: &TestApiServer, uri: &str, api_version: &str, kind: &str, name: &str) {
    let (code, body) = state
        .post(
            uri,
            &json!({"apiVersion": api_version, "kind": kind, "metadata": {"name": name}}),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
}

async fn list(state: &TestApiServer, uri: &str) -> Value {
    let (code, body) = state.get(uri).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    body
}

fn names(list: &Value) -> Vec<&str> {
    list["items"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|i| i["metadata"]["name"].as_str())
                .collect()
        })
        .unwrap_or_default()
}

/// Create `a`, note the collection's revision, create `b`, then delete the
/// collection with `query` (`{rv}` is that revision). The names left over.
async fn left_after(
    state: &TestApiServer,
    uri: &str,
    gvk: (&str, &str),
    query: &str,
) -> Vec<String> {
    create(state, uri, gvk.0, gvk.1, "a").await;
    let rv = list(state, uri).await["metadata"]["resourceVersion"]
        .as_str()
        .expect("resourceVersion")
        .to_string();
    create(state, uri, gvk.0, gvk.1, "b").await;

    let query = query.replace("{rv}", &rv);
    let (code, body) = state.delete(&format!("{uri}?{query}")).await;
    assert_eq!(code, StatusCode::OK, "{body}");

    let left = list(state, uri).await;
    names(&left).into_iter().map(str::to_string).collect()
}

#[tokio::test]
async fn delete_collection_reads_at_the_resource_version() {
    for query in [
        "resourceVersion={rv}",
        "resourceVersion={rv}&limit=10",
        "resourceVersion={rv}&resourceVersionMatch=Exact",
    ] {
        let state = TestApiServer::new();
        let left = left_after(&state, CMS, ("v1", "ConfigMap"), query).await;
        assert_eq!(left, ["b"], "{query}");
    }
}

#[tokio::test]
async fn delete_collection_reads_the_latest_for_not_older_than_and_zero() {
    for query in [
        "resourceVersion={rv}&resourceVersionMatch=NotOlderThan",
        "resourceVersion=0",
    ] {
        let state = TestApiServer::new();
        let left = left_after(&state, CMS, ("v1", "ConfigMap"), query).await;
        assert!(left.is_empty(), "{query}: {left:?}");
    }
}

/// A `metadata.name` selector reads one key, not recursively
/// (`Store.ListPredicate`), so an empty match pins nothing
/// (`ValidateListOptions`: the legacy case requires `opts.Recursive`).
#[tokio::test]
async fn delete_collection_of_one_name_reads_the_latest_unless_exact() {
    for (query, want) in [
        (
            "fieldSelector=metadata.name%3Db&resourceVersion={rv}",
            vec!["a"],
        ),
        (
            "fieldSelector=metadata.name%3Db&resourceVersion={rv}&resourceVersionMatch=Exact",
            vec!["a", "b"],
        ),
    ] {
        let state = TestApiServer::new();
        let left = left_after(&state, CMS, ("v1", "ConfigMap"), query).await;
        assert_eq!(left, want, "{query}");
    }
}

/// An exact read waits in the watch cache (`waitAndListExactRV`,
/// storage/cacher/watch_cache.go), so a write that reaches the version in
/// time lets the delete through; one that never does is a 504.
#[tokio::test]
async fn delete_collection_waits_for_a_future_exact_resource_version() {
    let state = TestApiServer::new();
    create(&state, CMS, "v1", "ConfigMap", "a").await;
    let rv: u64 = list(&state, CMS).await["metadata"]["resourceVersion"]
        .as_str()
        .and_then(|rv| rv.parse().ok())
        .expect("resourceVersion");
    let exact = |rv: u64| format!("{CMS}?resourceVersion={rv}&resourceVersionMatch=Exact");

    let uri = exact(rv + 1);
    let (deleted, ()) = tokio::join!(state.delete(&uri), async {
        create(&state, CMS, "v1", "ConfigMap", "b").await;
    });
    assert_eq!(deleted.0, StatusCode::OK, "{}", deleted.1);

    let (code, body) = state.delete(&exact(rv + 1000)).await;
    assert_eq!(code, StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert_eq!(body["details"]["retryAfterSeconds"], 1, "{body}");
}

/// etcd answers a single-key exact or legacy read, and every list of events:
/// `ErrFutureRev` / `validateMinimumResourceVersion` (storage/etcd3/store.go),
/// at once and with no retry delay.
#[tokio::test]
async fn delete_collection_does_not_wait_on_an_etcd_read() {
    let events = "/api/v1/namespaces/default/events";
    for uri in [
        format!("{CMS}?fieldSelector=metadata.name%3Da&resourceVersion=100000"),
        format!(
            "{CMS}?fieldSelector=metadata.name%3Da&resourceVersion=100000&resourceVersionMatch=Exact"
        ),
        format!("{events}?resourceVersion=100000&resourceVersionMatch=NotOlderThan"),
    ] {
        let state = TestApiServer::new();
        let (code, body) = state.delete(&uri).await;
        assert_eq!(code, StatusCode::GATEWAY_TIMEOUT, "{uri}: {body}");
        assert!(body["details"]["retryAfterSeconds"].is_null(), "{body}");
    }
}

#[tokio::test]
async fn delete_collection_rejects_an_unparseable_resource_version() {
    let state = TestApiServer::new();
    create(&state, CMS, "v1", "ConfigMap", "a").await;
    let (code, body) = state.delete(&format!("{CMS}?resourceVersion=abc")).await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(names(&list(&state, CMS).await), ["a"]);
}

#[tokio::test]
async fn custom_resource_delete_collection_reads_at_the_resource_version() {
    let state = TestApiServer::new();
    let (code, body) = state
        .post(
            CRDS,
            &json!({
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": "widgets.stable.example.com"},
                "spec": {
                    "group": "stable.example.com",
                    "scope": "Namespaced",
                    "names": {"plural": "widgets", "kind": "Widget"},
                    "versions": [{
                        "name": "v1", "served": true, "storage": true,
                        "schema": {"openAPIV3Schema": {"type": "object"}}
                    }]
                }
            }),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    state
        .wait_crd_established("widgets.stable.example.com")
        .await;

    let left = left_after(
        &state,
        WIDGETS,
        ("stable.example.com/v1", "Widget"),
        "resourceVersion={rv}",
    )
    .await;
    assert_eq!(left, ["b"]);
}
