//! A stored scalar or list fails to decode. The codec's universal (YAML)
//! fallback reads `not json` as a string, which upstream's decode into an
//! object rejects (etcd3/store.go `getState`, etcd3/watcher.go `prepareObjs`).
#![cfg(feature = "sqlite")]

use kubernetes_rs_storage::codec::{decode_value, is_decode_error};
use kubernetes_rs_storage::rhino::RhinoStorage;
use kubernetes_rs_storage::Storage;
use rhino::backend::Backend;
use serde_json::Value;

#[test]
fn decode_value_rejects_scalars_and_lists() {
    for stored in [&b"not json"[..], b"42", b"true", b"[1]", b"\"a\""] {
        let err = decode_value(stored).expect_err(&String::from_utf8_lossy(stored));
        assert!(is_decode_error(&err), "{err}");
    }
}

#[test]
fn decode_value_accepts_json_and_yaml_objects() {
    assert_eq!(decode_value(br#" {"a":1}"#).unwrap(), r#" {"a":1}"#);
    assert_eq!(decode_value(b"a: 1\n").unwrap(), r#"{"a":1}"#);
}

/// Upstream decodes these into a typed object without error.
#[test]
fn decode_value_passes_null_through() {
    assert_eq!(decode_value(b"").unwrap(), "null");
    assert_eq!(decode_value(b"null").unwrap(), "null");
}

#[tokio::test]
async fn get_list_and_preconditioned_delete_fail_on_a_non_object_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let key = "/registry/configmaps/default/c1";
    let storage = RhinoStorage::<rhino::SqliteBackend>::new(&db)
        .await
        .unwrap();
    storage.backend.create(key, b"not json", 0).await.unwrap();

    let err = storage.get::<Value>(key).await.expect_err("get");
    assert!(is_decode_error(&err), "{err}");
    let err = storage
        .list::<Value>("/registry/configmaps/")
        .await
        .expect_err("list");
    assert!(is_decode_error(&err), "{err}");
    // The delete with preconditions reads the object first (etcd3/store.go
    // `conditionalDelete`); it must not delete what it cannot decode.
    let err = storage
        .delete_returning_revision(key, &Default::default())
        .await
        .expect_err("delete");
    assert!(is_decode_error(&err), "{err}");
    // The delete did not commit: the value still fails to decode.
    let err = storage.get::<Value>(key).await.expect_err("still there");
    assert!(is_decode_error(&err), "{err}");
}
