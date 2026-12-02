//! `storage.PrepareKey` (apiserver/pkg/storage/interfaces.go:395); cases from
//! `etcd3/store_test.go` `TestPrepareKey` and `TestInvalidKeys`, with the
//! resource prefix `/registry/` in place of the test store's path prefix.

use kubernetes_rs_storage::{prepare_key, Storage, StorageBackend, RESOURCE_PREFIX};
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
    let obj = serde_json::json!({"metadata": {"name": "x"}});
    for (name, err) in [
        ("create", s.create::<Value>(bad, &obj).await.err()),
        ("get", s.get::<Value>(bad).await.err()),
        ("update", s.update::<Value>(bad, &obj).await.err()),
        ("delete", s.delete(bad).await.err()),
        ("list", s.list::<Value>(bad).await.err()),
        ("watch", s.watch(bad).await.err()),
    ] {
        let e = err.unwrap_or_else(|| panic!("{name} accepted an invalid key"));
        assert!(e.to_string().contains("invalid key"), "{name}: {e}");
    }
}
