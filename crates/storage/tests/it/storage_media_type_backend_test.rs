//! `--storage-media-type` wired into a backend: objects written under the
//! protobuf media type read back identically, and rows written under either
//! media type stay readable after switching (the decoder sniffs the `k8s\0`
//! magic, `recognizer.go`).
#![cfg(feature = "sqlite")]

use kubernetes_rs_storage::codec::{set_storage_media_type, StorageMediaType};
use kubernetes_rs_storage::{Storage, StorageBackend, StorageConfig};
use serde_json::{json, Value};

#[tokio::test]
async fn rows_stay_readable_across_media_type_switch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("mt.sqlite").to_string_lossy().into_owned();
    let storage = StorageBackend::new(StorageConfig::Sqlite { path })
        .await
        .expect("backend");

    set_storage_media_type(StorageMediaType::Json);
    let cm = |n: &str| {
        json!({"apiVersion":"v1","kind":"ConfigMap",
               "metadata":{"name":n,"namespace":"ns"},"data":{"k":"v"}})
    };
    let _: Value = storage
        .create("/registry/configmaps/ns/j", &cm("j"))
        .await
        .unwrap();
    set_storage_media_type(StorageMediaType::Protobuf);
    let _: Value = storage
        .create("/registry/configmaps/ns/p", &cm("p"))
        .await
        .unwrap();

    // Both rows decode while protobuf is the write type...
    let j: Value = storage.get("/registry/configmaps/ns/j").await.unwrap();
    let p: Value = storage.get("/registry/configmaps/ns/p").await.unwrap();
    assert_eq!(j["data"]["k"], "v");
    assert_eq!(p["data"]["k"], "v");
    // ...and after switching back, in a list as well.
    set_storage_media_type(StorageMediaType::Json);
    let all: Vec<Value> = storage.list("/registry/configmaps/").await.unwrap();
    assert_eq!(all.len(), 2);
}
