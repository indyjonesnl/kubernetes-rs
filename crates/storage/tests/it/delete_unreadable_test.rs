//! A delete reads the value it removes: `conditionalDelete`'s `getState`
//! transforms and decodes it before `OptimisticDelete`
//! (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go`), so a value
//! nothing can read stays, unless the delete ignores store read errors
//! (`DeleteOptions.IgnoreStoreReadError`).

use kubernetes_rs_storage::codec::PROTO_MAGIC;
use kubernetes_rs_storage::corrupt_obj::ignoring_store_read_error;
use kubernetes_rs_storage::Storage;

const KEY: &str = "/registry/configmaps/ns/bad";

/// Malformed values, and valid JSON that is no object (`null` is not listed:
/// upstream decodes it into a typed object).
fn undecodable() -> [Vec<u8>; 5] {
    let mut proto = PROTO_MAGIC.to_vec();
    proto.extend_from_slice(&[0xff; 5]);
    [
        b"{not json".to_vec(),
        proto,
        b"[]".to_vec(),
        br#""not-an-object""#.to_vec(),
        b"5".to_vec(),
    ]
}

/// Needs Docker (soft-skips, as the other etcd tests do).
#[tokio::test]
async fn etcd_delete_keeps_an_undecodable_value() {
    use crate::etcd_list_paginated::start_etcd;
    use kubernetes_rs_storage::etcd::EtcdStorage;
    let Some((_container, url)) = start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();

    for value in undecodable() {
        raw.put(KEY, value.clone(), None).await.unwrap();
        assert!(storage.delete(KEY).await.is_err());
        let resp = raw.get(KEY, None).await.unwrap();
        assert_eq!(resp.kvs().first().map(|kv| kv.value()), Some(&value[..]));

        ignoring_store_read_error(storage.delete(KEY))
            .await
            .unwrap();
        assert!(raw.get(KEY, None).await.unwrap().kvs().is_empty());
    }
    assert!(storage.delete(KEY).await.unwrap_err().is_not_found());
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_delete_keeps_an_undecodable_value() {
    use kubernetes_rs_storage::RhinoStorage;
    use rhino::backend::Backend;
    use serde_json::Value;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let storage = RhinoStorage::new(&db).await.unwrap();
    let raw = rhino::SqliteBackend::new(rhino::SqliteConfig {
        dsn: db,
        ..Default::default()
    })
    .await
    .unwrap();
    raw.start().await.unwrap();

    for value in undecodable() {
        raw.create(KEY, &value, 0).await.unwrap();
        assert!(storage.delete(KEY).await.is_err());
        let (_, kv) = raw.get(KEY, "", 1, 0, false).await.unwrap();
        assert_eq!(kv.map(|kv| kv.value), Some(value));

        ignoring_store_read_error(storage.delete(KEY))
            .await
            .unwrap();
        assert!(storage.get::<Value>(KEY).await.unwrap_err().is_not_found());
    }
    assert!(storage.delete(KEY).await.unwrap_err().is_not_found());
}
