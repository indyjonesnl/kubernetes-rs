//! `storage.PrepareKey` (apiserver/pkg/storage/interfaces.go:395); cases from
//! `etcd3/store_test.go` `TestPrepareKey` and `TestInvalidKeys`, with the
//! resource prefix `/registry/` in place of the test store's path prefix.

use futures::StreamExt;
use kubernetes_rs_storage::{prepare_key, Preconditions, Storage, StorageBackend, RESOURCE_PREFIX};
use serde_json::Value;

#[test]
fn valid_keys() {
    for key in [
        "/registry/pods/foo/bar/baz/a.b.c/",
        "/registry/pods/foo",
        "/registry/pods/foo/bar..baz/",
        "/registry/pods/foo/bar..",
        "/registry/pods/",
    ] {
        let p = prepare_key(RESOURCE_PREFIX, key, false).unwrap();
        assert_eq!(p, key);
        let r = prepare_key(RESOURCE_PREFIX, key, true).unwrap();
        assert!(r.ends_with('/') && r.starts_with(RESOURCE_PREFIX), "{r}");
    }
    assert_eq!(
        prepare_key(RESOURCE_PREFIX, "/registry/pods", true).unwrap(),
        "/registry/pods/"
    );
}

#[test]
fn invalid_keys() {
    for key in [
        "/pods",
        "/registry/pods/foo/bar/../a.b.c/",
        "/registry/pods/..",
        "/registry/pods/../",
        "/registry/pods/.",
        "/registry/pods/./",
        "/registry/pods/foo/./bar/",
        "..",
        "/..",
        "../",
        "../foo/bar",
        ".",
        "/.",
        "./",
        "/./",
        "./bar",
        "",
        "/",
    ] {
        assert!(prepare_key(RESOURCE_PREFIX, key, false).is_err(), "{key:?}");
    }
    let e = prepare_key(RESOURCE_PREFIX, "/foo/bar/../baz", false).unwrap_err();
    assert!(
        e.to_string().contains("invalid key: \"/foo/bar/../baz\""),
        "{e}"
    );
}

#[tokio::test]
async fn every_entry_point_rejects_an_invalid_key() {
    let s = StorageBackend::new_memory();
    let bad = "/registry/pods/../secrets/x";
    let outside = "/pods/x";
    let obj = serde_json::json!({"metadata": {"name": "x"}});
    let patch = serde_json::json!({"metadata": {"labels": {"a": "b"}}});
    let pre = Preconditions::default();
    for key in [bad, outside] {
        let results: Vec<(&str, Option<kubernetes_rs_common::Error>)> = vec![
            ("create", s.create::<Value>(key, &obj).await.err()),
            ("get", s.get::<Value>(key).await.err()),
            ("update", s.update::<Value>(key, &obj).await.err()),
            (
                "create_with_ttl",
                s.create_with_ttl::<Value>(key, &obj, 60).await.err(),
            ),
            (
                "update_with_ttl",
                s.update_with_ttl::<Value>(key, &obj, 60).await.err(),
            ),
            (
                "update_status",
                s.update_status::<Value>(key, &obj).await.err(),
            ),
            (
                "update_status_cas",
                s.update_status_cas::<Value>(key, &obj).await.err(),
            ),
            (
                "patch_strategic_merge",
                s.patch_strategic_merge::<Value>(key, &patch).await.err(),
            ),
            (
                "patch_with_preconditions",
                s.patch_strategic_merge_with_preconditions::<Value>(key, &patch, &pre)
                    .await
                    .err(),
            ),
            ("update_raw", s.update_raw(key, &obj).await.err()),
            ("delete", s.delete(key).await.err()),
            (
                "delete_with_preconditions",
                s.delete_with_preconditions(key, &pre).await.err(),
            ),
            (
                "delete_foreground_with_preconditions",
                s.delete_foreground_with_preconditions(key, &pre)
                    .await
                    .err(),
            ),
            ("delete_gracefully", s.delete_gracefully(key).await.err()),
            ("delete_collection", s.delete_collection(key).await.err()),
            ("list", s.list::<Value>(key).await.err()),
            (
                "list_at_revision",
                s.list_at_revision::<Value>(key, 1).await.err(),
            ),
            (
                "list_paginated",
                s.list_paginated::<Value>(key, 10, None).await.err(),
            ),
            ("watch", s.watch(key).await.err()),
            (
                "watch_from_revision",
                s.watch_from_revision(key, 1).await.err(),
            ),
            ("watch_backend", s.watch_backend(key).await.err()),
        ];
        for (name, err) in results {
            let e = err.unwrap_or_else(|| panic!("{name} accepted invalid key {key:?}"));
            assert!(e.to_string().contains("invalid key"), "{name}: {e}");
        }
    }
}

/// Without the trailing `/` that `prepareKey(key, recursive=true)` adds and
/// hands to the backend (etcd3 store.go:737, :963), `/registry/pods` would
/// prefix-match `/registry/podsecuritypolicies/...`.
#[tokio::test]
async fn recursive_operations_do_not_cross_sibling_prefixes() {
    let s = StorageBackend::new_memory();
    let pod = serde_json::json!({"metadata": {"name": "example"}});
    s.create::<Value>("/registry/pods/example", &pod)
        .await
        .unwrap();
    s.create::<Value>("/registry/podsecuritypolicies/example", &pod)
        .await
        .unwrap();
    let rev = s.current_revision().await.unwrap();

    assert_eq!(s.list::<Value>("/registry/pods").await.unwrap().len(), 1);
    assert_eq!(s.list::<Value>("/registry/pods/").await.unwrap().len(), 1);
    assert_eq!(
        s.list_at_revision::<Value>("/registry/pods", rev)
            .await
            .unwrap()
            .len(),
        1
    );
    let (items, _) = s
        .list_paginated::<Value>("/registry/pods", 10, None)
        .await
        .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(s.stats("/registry/pods").await.unwrap().object_count, 1);

    // watch only sees the pod, not the sibling resource.
    let mut w = s.watch("/registry/pods").await.unwrap();
    s.update::<Value>("/registry/podsecuritypolicies/example", &pod)
        .await
        .unwrap();
    s.update::<Value>("/registry/pods/example", &pod)
        .await
        .unwrap();
    let ev = tokio::time::timeout(std::time::Duration::from_secs(5), w.next())
        .await
        .expect("watch event")
        .expect("stream open")
        .expect("event ok");
    assert!(format!("{ev:?}").contains("pods/example"), "{ev:?}");
    assert!(!format!("{ev:?}").contains("podsecuritypolicies"), "{ev:?}");

    // Direct backends have no collection DELETE (`Ok(false)`, caller falls
    // back to list + per-item delete); it must still neither error nor touch
    // the sibling resource.
    assert!(!s.delete_collection("/registry/pods").await.unwrap());
    assert!(s
        .get::<Value>("/registry/podsecuritypolicies/example")
        .await
        .is_ok());
}
