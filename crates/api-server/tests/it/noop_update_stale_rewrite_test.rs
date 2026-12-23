//! A no-op update through the API rewrites a value that was stored under a
//! non-primary key (`etcd3/store.go` `GuaranteedUpdate`: the write is skipped
//! only when `!origState.stale && bytes.Equal(data, origState.data)`). That is
//! how `kubectl get -o json | kubectl replace -f -` re-encrypts after a key
//! rotation.
#![cfg(feature = "sqlite")]

use std::collections::HashMap;
use std::sync::Arc;

use axum::http::StatusCode;
use kubernetes_rs_common::storage_value::{
    aes, new_prefix_transformers, Error as TransformError, PrefixTransformer, Transformer,
};
use kubernetes_rs_storage::rhino::RhinoStorage;
use kubernetes_rs_storage::transform::{StaticTransformers, TransformerHandle};
use kubernetes_rs_storage::StorageBackend;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::json;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Row};

const CLASSES: &str = "/apis/scheduling.k8s.io/v1/priorityclasses";

fn gcm(name: &str, key_byte: u8) -> PrefixTransformer {
    let block = aes::new_cipher(&[key_byte; 32]).unwrap();
    PrefixTransformer {
        prefix: format!("{name}:").into_bytes(),
        transformer: aes::new_gcm_transformer(&block).unwrap(),
    }
}

/// Every resource encrypted with `keys`, the first one primary.
fn encrypted(keys: Vec<PrefixTransformer>) -> TransformerHandle {
    let keyed = new_prefix_transformers(Some(TransformError::new("no matching key")), keys);
    let chain: Arc<dyn Transformer> = Arc::from(new_prefix_transformers(
        Some(TransformError::new("no matching prefix found")),
        vec![PrefixTransformer {
            prefix: b"k8s:enc:aesgcm:v1:".to_vec(),
            transformer: keyed,
        }],
    ));
    let overrides = HashMap::from([(("*".to_string(), "*".to_string()), chain)]);
    TransformerHandle::new(Arc::new(StaticTransformers::new(overrides)))
}

async fn api(db: &str, keys: Vec<PrefixTransformer>) -> TestApiServer {
    let storage = RhinoStorage::with_transformers(db, encrypted(keys))
        .await
        .unwrap();
    TestApiServer::builder()
        .backend(Arc::new(StorageBackend::Sqlite(storage)))
        .build()
}

async fn raw_value(db: &str, key: &str) -> Vec<u8> {
    let mut conn = SqliteConnectOptions::new()
        .filename(db)
        .connect()
        .await
        .unwrap();
    sqlx::query("SELECT value FROM kine WHERE name = ? AND deleted = 0 ORDER BY id DESC LIMIT 1")
        .bind(key)
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .get::<Vec<u8>, _>(0)
}

#[tokio::test]
async fn a_noop_replace_after_key_rotation_rewrites_the_object() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let key = "/registry/priorityclasses/high";
    let uri = format!("{CLASSES}/high");

    let old = api(&db, vec![gcm("key1", 1)]).await;
    let (status, body) = old
        .post(
            CLASSES,
            &json!({"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass",
                    "metadata": {"name": "high"}, "value": 1000}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert!(raw_value(&db, key)
        .await
        .starts_with(b"k8s:enc:aesgcm:v1:key1:"));

    let rotated = api(&db, vec![gcm("key2", 2), gcm("key1", 1)]).await;
    let (status, stored) = rotated.get(&uri).await;
    assert_eq!(status, StatusCode::OK, "{stored}");
    let (status, rewritten) = rotated.put(&uri, &stored).await;
    assert_eq!(status, StatusCode::OK, "{rewritten}");
    assert!(raw_value(&db, key)
        .await
        .starts_with(b"k8s:enc:aesgcm:v1:key2:"));

    // Under the primary key now, so the same replace writes nothing.
    let (status, again) = rotated.put(&uri, &rewritten).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(
        again["metadata"]["resourceVersion"],
        rewritten["metadata"]["resourceVersion"]
    );
}
