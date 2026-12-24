//! #3027: a key reaped by rhino's TTL loop must surface as `Deleted` on the
//! in-process bus, and the TTL loop must run without any native `watch()`.
//!
//! Upstream: lease expiry in etcd is an ordinary DELETE watch event
//! (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go` `parseEvent`),
//! and kine emits real delete rows from its TTL loop. With the bus attached
//! `watch()` never reaches the backend, so neither the lazily-started TTL loop
//! nor its deletes were seen.
#![cfg(feature = "sqlite")]

use futures::StreamExt;
use kubernetes_rs_storage::{Storage, StorageBackend, StorageConfig, WatchEvent};
use std::time::Duration;

#[tokio::test]
async fn ttl_expiry_publishes_deleted_on_bus() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("ttl.sqlite").to_string_lossy().into_owned();
    let mut backend = StorageBackend::new(StorageConfig::Sqlite { path })
        .await
        .expect("backend");
    backend.enable_event_bus();

    let key = "/registry/events/default/e1";
    let mut stream = backend.watch("/registry/events/").await.expect("watch");
    let obj = serde_json::json!({"metadata": {"name": "e1", "namespace": "default"}});
    let _: serde_json::Value = backend
        .create_with_ttl(key, &obj, 1)
        .await
        .expect("create_with_ttl");

    let added = stream.next().await.expect("event").expect("ok");
    assert!(matches!(added, WatchEvent::Added(ref k, _) if k == key));

    let deleted = tokio::time::timeout(Duration::from_secs(6), stream.next())
        .await
        .expect("TTL expiry never reached the bus (#3027)")
        .expect("event")
        .expect("ok");
    match deleted {
        WatchEvent::Deleted(ref k, ref prev) => {
            assert_eq!(k, key);
            assert!(prev.contains("\"name\":\"e1\""), "prev carried: {prev}");
        }
        other => panic!("expected Deleted, got {other:?}"),
    }
}

/// An expired value that cannot be decoded ends the subscribers' streams with an
/// error instead of publishing an empty `Deleted` (`etcd3/watcher.go`
/// `prepareObjs`).
#[tokio::test]
async fn ttl_expiry_of_an_undecodable_value_fails_bus_subscribers() {
    use kubernetes_rs_storage::rhino::RhinoStorage;
    use kubernetes_rs_storage::EventBus;
    use rhino::backend::Backend;
    use rhino::SqliteBackend;

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir
        .path()
        .join("ttl-bad.sqlite")
        .to_string_lossy()
        .into_owned();
    let mut storage = RhinoStorage::<SqliteBackend>::new(&path)
        .await
        .expect("backend");
    let bus = EventBus::new(16);
    storage.set_event_bus(bus.clone());
    let mut stream = bus.subscribe("/registry/events/");

    let mut bad = kubernetes_rs_storage::codec::PROTO_MAGIC.to_vec();
    bad.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff]);
    storage
        .backend
        .create("/registry/events/default/bad", &bad, 1)
        .await
        .expect("raw create");

    let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("TTL expiry never reached the bus");
    assert!(matches!(first, Some(Err(_))), "{first:?}");
    let after = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the stream ends after the error");
    assert!(after.is_none(), "{after:?}");
}
