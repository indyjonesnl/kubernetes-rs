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

/// A stored value that carries the protobuf magic but cannot be decoded must
/// end the watch with an error, never reach the consumer as an empty object:
/// upstream's `prepareObjs` returns the decode error and `serialProcessEvents`
/// `sendError`s it (`storage/etcd3/watcher.go`).
#[tokio::test]
async fn watch_reports_undecodable_value_as_error() {
    use futures::StreamExt;
    use kubernetes_rs_storage::rhino::RhinoStorage;
    use rhino::backend::Backend;
    use rhino::SqliteBackend;

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("bad.sqlite").to_string_lossy().into_owned();
    let storage = RhinoStorage::<SqliteBackend>::new(&path)
        .await
        .expect("backend");

    let mut watch = storage.watch("/registry/configmaps/").await.unwrap();

    // Raw write, bypassing the codec: magic followed by bytes that are not a
    // protobuf Unknown envelope.
    let mut bad = kubernetes_rs_storage::codec::PROTO_MAGIC.to_vec();
    bad.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff]);
    storage
        .backend
        .create("/registry/configmaps/ns/bad", &bad, 0)
        .await
        .expect("raw create");

    let first = tokio::time::timeout(std::time::Duration::from_secs(10), watch.next())
        .await
        .expect("watch produced nothing");
    assert!(
        matches!(first, Some(Err(_))),
        "an undecodable value must surface as a watch error, got {first:?}"
    );
    // ...and the watch ends, as upstream's does after sendError.
    assert!(watch.next().await.is_none());
}

/// `EventBus::publish_failure` ends the streams whose prefix covers the key
/// with an error (they relist), and leaves other subscribers alone.
#[tokio::test]
async fn bus_failure_ends_only_covering_subscribers() {
    use futures::StreamExt;
    use kubernetes_rs_storage::{EventBus, WatchEvent};

    let bus = EventBus::new(16);
    let mut cm = bus.subscribe("/registry/configmaps/");
    let mut pods = bus.subscribe("/registry/pods/");

    bus.publish_failure("/registry/configmaps/ns/x", "cannot decode".to_string());
    bus.publish(WatchEvent::Added("/registry/pods/ns/p".into(), "{}".into()));

    assert!(matches!(cm.next().await, Some(Err(_))));
    assert!(cm.next().await.is_none(), "the covering stream must end");
    // The pods subscriber never saw the failure and still gets its event.
    assert!(matches!(pods.next().await, Some(Ok(WatchEvent::Added(..)))));
}

/// A committed delete of a value the codec cannot decode must not publish a
/// fabricated empty Deleted event, and must not leave bus subscribers with
/// stale state: they get a terminal error and relist.
#[tokio::test]
async fn delete_of_undecodable_value_fails_bus_subscribers() {
    use futures::StreamExt;
    use kubernetes_rs_storage::rhino::RhinoStorage;
    use kubernetes_rs_storage::EventBus;
    use rhino::backend::Backend;
    use rhino::SqliteBackend;

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("del.sqlite").to_string_lossy().into_owned();
    let mut storage = RhinoStorage::<SqliteBackend>::new(&path)
        .await
        .expect("backend");
    let bus = EventBus::new(16);
    storage.set_event_bus(bus.clone());
    let mut watch = bus.subscribe("/registry/configmaps/");

    let mut bad = kubernetes_rs_storage::codec::PROTO_MAGIC.to_vec();
    bad.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff]);
    let key = "/registry/configmaps/ns/bad";
    storage
        .backend
        .create(key, &bad, 0)
        .await
        .expect("raw create");

    // Only a delete that ignores store read errors removes such a value
    // (`conditionalDelete`, etcd3/store.go); it succeeds and the row is gone.
    kubernetes_rs_storage::corrupt_obj::ignoring_store_read_error(storage.delete(key))
        .await
        .expect("delete commits");

    let first = tokio::time::timeout(std::time::Duration::from_secs(10), watch.next())
        .await
        .expect("bus subscriber saw nothing");
    assert!(
        matches!(first, Some(Err(_))),
        "subscriber must be told to relist, got {first:?}"
    );
    assert!(watch.next().await.is_none());
}
