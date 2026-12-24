//! `etcd3/store.go` `GetList` per-response rules, on the page builder behind
//! `EtcdStorage::list_paginated` (no etcd needed).
use kubernetes_rs_storage::etcd::{build_list_page, RawKv};
use serde_json::Value;

fn kv(key: &str, value: &str) -> RawKv {
    RawKv {
        key: key.to_string(),
        value: value.as_bytes().to_vec(),
        mod_revision: 7,
    }
}

#[test]
fn malformed_object_aborts_the_page() {
    let raw = vec![
        kv("/r/a", r#"{"metadata":{"name":"a"}}"#),
        kv("/r/b", "not json"),
        kv("/r/c", r#"{"metadata":{"name":"c"}}"#),
    ];
    let err = build_list_page::<Value>("/r/", raw, true, 9).unwrap_err();
    assert!(
        kubernetes_rs_storage::codec::is_decode_error(&err),
        "{err:?}"
    );
}

#[test]
fn empty_response_with_more_is_an_error() {
    let err = build_list_page::<Value>("/r/", vec![], true, 9).unwrap_err();
    assert!(err.to_string().contains("no results were found"), "{err}");
}

#[test]
fn empty_response_without_more_is_an_empty_page() {
    let (items, next) = build_list_page::<Value>("/r/", vec![], false, 9).unwrap();
    assert!(items.is_empty() && next.is_none());
}

#[test]
fn token_only_when_more_and_carries_last_key_and_rv() {
    let raw = || vec![kv("/r/a", "{}"), kv("/r/b", "{}")];
    let (items, next) = build_list_page::<Value>("/r/", raw(), true, 9).unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(
        next.unwrap(),
        kubernetes_rs_storage::encode_default_token("b\0", 9)
    );
    let (_, next) = build_list_page::<Value>("/r/", raw(), false, 9).unwrap();
    assert!(next.is_none());
}
