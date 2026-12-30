//! `GuaranteedUpdate` retries a lost revision-guarded write for as long as
//! writers move the key (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/
//! store.go`); only the request context ends it. A resourceVersion the write
//! itself names is different: `Store.Update` returns that Conflict from
//! `tryUpdate` (`registry/generic/registry/store.go`).

use kubernetes_rs_common::patch::PatchType;
use kubernetes_rs_common::types::DeletionPropagation;
use kubernetes_rs_common::Error;
use kubernetes_rs_storage::{MemoryStorage, Preconditions, Storage, StorageBackend};
use serde_json::{json, Value};
use std::sync::Arc;

const KEY: &str = "/registry/configmaps/ns/cm";
/// Far more lost writes than the old attempt limits allowed.
const CONFLICTS: usize = 40;

fn config_map() -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "cm", "namespace": "ns", "uid": "u1"}})
}

async fn contended() -> MemoryStorage {
    let s = MemoryStorage::new();
    s.create::<Value>(KEY, &config_map()).await.unwrap();
    s.inject_conflicts(CONFLICTS);
    s
}

fn labels() -> Value {
    json!({"metadata": {"labels": {"a": "b"}}})
}

#[tokio::test]
async fn update_status_outlasts_concurrent_writers() {
    let s = contended().await;
    let mut cm = config_map();
    cm["status"] = json!({"a": "b"});
    let got: Value = s.update_status(KEY, &cm).await.unwrap();
    assert_eq!(got["status"], json!({"a": "b"}));
}

#[tokio::test]
async fn the_backend_update_status_outlasts_concurrent_writers() {
    let memory = Arc::new(contended().await);
    let s = StorageBackend::Memory(memory);
    let mut cm = config_map();
    cm["status"] = json!({"a": "b"});
    let got: Value = s.update_status(KEY, &cm).await.unwrap();
    assert_eq!(got["status"], json!({"a": "b"}));
}

#[tokio::test]
async fn patches_outlast_concurrent_writers() {
    let s = contended().await;
    let got: Value = s.patch_strategic_merge(KEY, &labels()).await.unwrap();
    assert_eq!(got["metadata"]["labels"]["a"], "b");

    s.inject_conflicts(CONFLICTS);
    let got: Value = s
        .patch_status_strategic_merge(KEY, &json!({"status": {"a": "b"}}), &config_map())
        .await
        .unwrap();
    assert_eq!(got["status"], json!({"a": "b"}));

    s.inject_conflicts(CONFLICTS);
    let got = s
        .patch_object(
            KEY,
            &json!({"metadata": {"labels": {"c": "d"}}}),
            PatchType::JsonMergePatch,
        )
        .await
        .unwrap();
    assert_eq!(got["metadata"]["labels"]["c"], "d");
}

#[tokio::test]
async fn apply_outlasts_concurrent_writers() {
    let s = contended().await;
    let applied = json!({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "cm", "namespace": "ns"}, "data": {"a": "b"}});
    let got: Value = s.apply(KEY, &applied, "m", true, None).await.unwrap();
    assert_eq!(got["data"]["a"], "b");
}

#[tokio::test]
async fn delete_outlasts_concurrent_writers() {
    let s = contended().await;
    s.delete_with_propagation(
        KEY,
        &Preconditions::default(),
        Some(DeletionPropagation::Orphan),
    )
    .await
    .unwrap();
    let got: Value = s.get(KEY).await.unwrap();
    assert!(got["metadata"]["deletionTimestamp"].is_string(), "{got}");
}

#[tokio::test]
async fn a_stale_resource_version_in_a_write_is_returned() {
    let s = MemoryStorage::new();
    s.create::<Value>(KEY, &config_map()).await.unwrap();
    let stale = json!({"metadata": {"resourceVersion": "999999"}});

    let err = s.patch_strategic_merge::<Value>(KEY, &stale).await;
    assert!(matches!(err, Err(Error::Conflict(_))), "{err:?}");
    let err = s
        .patch_status_strategic_merge(KEY, &stale, &config_map())
        .await;
    assert!(matches!(err, Err(Error::Conflict(_))), "{err:?}");
    let err = s.patch_object(KEY, &stale, PatchType::JsonMergePatch).await;
    assert!(matches!(err, Err(Error::Conflict(_))), "{err:?}");
}

/// Needs Docker (soft-skips, as the other etcd tests do).
#[tokio::test]
async fn etcd_unversioned_updates_all_win_eventually() {
    use kubernetes_rs_storage::etcd::EtcdStorage;
    let Some((_container, url)) = crate::etcd_list_paginated::start_etcd().await else {
        return;
    };
    let storage = Arc::new(EtcdStorage::new(vec![url]).await.unwrap());
    storage.create::<Value>(KEY, &config_map()).await.unwrap();
    let writers: Vec<_> = (0..48)
        .map(|_| {
            let storage = storage.clone();
            tokio::spawn(async move { storage.update_raw(KEY, &config_map()).await })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap().unwrap();
    }
}

/// `getState` fails `GuaranteedUpdate` on a value it cannot decode, so the
/// write never replaces it. Needs Docker.
#[tokio::test]
async fn etcd_unversioned_updates_refuse_an_unreadable_value() {
    use kubernetes_rs_storage::etcd::EtcdStorage;
    let Some((_container, url)) = crate::etcd_list_paginated::start_etcd().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![url.clone()]).await.unwrap();
    let mut raw = etcd_client::Client::connect([url], None).await.unwrap();
    for garbage in ["not json", "{truncated", ""] {
        raw.put(KEY, garbage, None).await.unwrap();

        let raw_write = storage.update_raw(KEY, &config_map()).await;
        assert!(raw_write.is_err(), "{garbage:?}: {raw_write:?}");
        let typed = storage.update::<Value>(KEY, &config_map()).await;
        assert!(typed.is_err(), "{garbage:?}: {typed:?}");

        let stored = raw.get(KEY, None).await.unwrap();
        assert_eq!(stored.kvs()[0].value(), garbage.as_bytes());
    }
}
