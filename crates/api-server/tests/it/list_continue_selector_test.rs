//! `etcd3` `GetList` paging with a selector, and the revision
//! `Store.DeleteCollection` reads at
//! (apiserver/pkg/storage/etcd3/store.go, pkg/registry/generic/registry/store.go).

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const CMS: &str = "/api/v1/namespaces/default/configmaps";

async fn create(state: &TestApiServer, name: &str, app: &str) {
    let (code, body) = state
        .post(
            CMS,
            &json!({"apiVersion": "v1", "kind": "ConfigMap",
                    "metadata": {"name": name, "labels": {"app": app}}}),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
}

async fn ok(state: &TestApiServer, uri: &str) -> Value {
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

/// `hasMore` counts the keys etcd has left, matching or not.
#[tokio::test]
async fn a_full_page_with_keys_left_continues_even_if_none_match() {
    let state = TestApiServer::new();
    create(&state, "a", "x").await;
    create(&state, "b", "y").await;

    let first = ok(&state, &format!("{CMS}?limit=1&labelSelector=app%3Dx")).await;
    assert_eq!(names(&first), ["a"], "{first}");
    assert!(first["metadata"]["remainingItemCount"].is_null(), "{first}");
    let token = first["metadata"]["continue"].as_str().expect("continue");

    let next = ok(
        &state,
        &format!("{CMS}?limit=1&labelSelector=app%3Dx&continue={token}"),
    )
    .await;
    assert!(names(&next).is_empty(), "{next}");
    assert!(next["metadata"]["continue"].is_null(), "{next}");
}

#[tokio::test]
async fn no_token_when_the_last_key_read_is_returned_or_the_page_is_not_full() {
    let state = TestApiServer::new();
    create(&state, "a", "y").await;
    create(&state, "b", "x").await;

    for query in [
        "limit=1&labelSelector=app%3Dx",
        "limit=2&labelSelector=app%3Dy",
    ] {
        let list = ok(&state, &format!("{CMS}?{query}")).await;
        assert_eq!(names(&list).len(), 1, "{list}");
        assert!(list["metadata"]["continue"].is_null(), "{query}: {list}");
    }
}

/// `Store.ListPredicate` reads a single key for a `metadata.name` selector
/// (`MatchesSingle`), and only the selected namespace's keys for a
/// `metadata.namespace` one (`MatchesSingleNamespace`).
#[tokio::test]
async fn a_selector_that_narrows_the_keys_read_bounds_has_more() {
    let state = TestApiServer::new();
    create(&state, "a", "x").await;
    create(&state, "b", "x").await;

    for uri in [
        format!("{CMS}?limit=1&fieldSelector=metadata.name%3Da"),
        "/api/v1/configmaps?limit=2&fieldSelector=metadata.namespace%3Ddefault".to_string(),
    ] {
        let list = ok(&state, &uri).await;
        assert!(list["metadata"]["continue"].is_null(), "{uri}: {list}");
    }
}

/// `DeleteCollection` lists through `GetList`, which reads at the continue
/// token's revision (`withRev`).
#[tokio::test]
async fn delete_collection_reads_at_the_continue_tokens_revision() {
    let state = TestApiServer::new();
    create(&state, "a", "x").await;
    create(&state, "b", "x").await;
    let first = ok(&state, &format!("{CMS}?limit=1")).await;
    let token = first["metadata"]["continue"].as_str().expect("continue");
    create(&state, "c", "x").await;

    let (code, deleted) = state.delete(&format!("{CMS}?continue={token}")).await;
    assert_eq!(code, StatusCode::OK, "{deleted}");

    let left = ok(&state, CMS).await;
    assert_eq!(names(&left), ["a", "c"], "{left}");
}
