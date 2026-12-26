//! `persistentVolumeClaimRetentionPolicy` is carried out through the claims'
//! ownerReferences; the controller deletes no claim
//! (pkg/controller/statefulset/stateful_pod_control.go,
//! stateful_set_utils.go).

use kubernetes_rs_common::resources::{Event, PersistentVolumeClaim, Pod, StatefulSet};
use kubernetes_rs_common::types::OwnerReference;
use kubernetes_rs_controller_apps::statefulset::StatefulSetController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

fn set(replicas: i32, when_deleted: &str, when_scaled: &str) -> StatefulSet {
    serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {"name": "web", "namespace": "default", "uid": "web-uid"},
        "spec": {
            "replicas": replicas, "serviceName": "web",
            "podManagementPolicy": "Parallel",
            "persistentVolumeClaimRetentionPolicy":
                {"whenDeleted": when_deleted, "whenScaled": when_scaled},
            "selector": {"matchLabels": {"app": "web"}},
            "template": {"metadata": {"labels": {"app": "web"}},
                         "spec": {"containers": [{"name": "c", "image": "nginx"}]}},
            "volumeClaimTemplates": [{"metadata": {"name": "data"},
                "spec": {"accessModes": ["ReadWriteOnce"],
                         "resources": {"requests": {"storage": "1Gi"}}}}]
        }
    }))
    .unwrap()
}

const SET: &str = "/registry/statefulsets/default/web";

async fn create(set: &StatefulSet) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    storage.create(SET, set).await.unwrap();
    storage
}

async fn sync(storage: &Arc<MemoryStorage>) {
    let mut set: StatefulSet = storage.get(SET).await.unwrap();
    StatefulSetController::new(storage.clone())
        .reconcile(&mut set)
        .await
        .unwrap();
}

async fn claim(storage: &MemoryStorage, name: &str) -> PersistentVolumeClaim {
    let key = build_key("persistentvolumeclaims", Some("default"), name);
    storage.get(&key).await.unwrap()
}

/// `(kind, uid)` of the claim's ownerReferences.
async fn owners(storage: &MemoryStorage, name: &str) -> Vec<(String, String)> {
    claim(storage, name)
        .await
        .metadata
        .owner_references
        .unwrap_or_default()
        .into_iter()
        .map(|r| (r.kind, r.uid))
        .collect()
}

async fn pod_uid(storage: &MemoryStorage, name: &str) -> String {
    let key = build_key("pods", Some("default"), name);
    storage.get::<Pod>(&key).await.unwrap().metadata.uid
}

async fn scale(storage: &MemoryStorage, replicas: i32) {
    let mut set: StatefulSet = storage.get(SET).await.unwrap();
    set.spec.replicas = Some(replicas);
    storage.update(SET, &set).await.unwrap();
}

fn controller_ref(kind: &str, name: &str, uid: &str) -> OwnerReference {
    serde_json::from_value(json!({
        "apiVersion": if kind == "Pod" { "v1" } else { "apps/v1" },
        "kind": kind, "name": name, "uid": uid, "controller": true
    }))
    .unwrap()
}

async fn put_claim(storage: &MemoryStorage, name: &str, owner: OwnerReference) {
    let claim: PersistentVolumeClaim = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": name, "namespace": "default", "ownerReferences": [owner]},
        "spec": {"accessModes": ["ReadWriteOnce"]}
    }))
    .unwrap();
    let key = build_key("persistentvolumeclaims", Some("default"), name);
    storage.create(&key, &claim).await.unwrap();
}

#[tokio::test]
async fn a_retained_claim_has_no_owner() {
    let storage = create(&set(1, "Retain", "Retain")).await;
    sync(&storage).await;

    assert!(owners(&storage, "data-web-0").await.is_empty());
    // `getPersistentVolumeClaims` adds the selector's labels.
    let labels = claim(&storage, "data-web-0").await.metadata.labels;
    assert_eq!(labels.unwrap()["app"], "web");
}

#[tokio::test]
async fn when_deleted_the_set_owns_the_claim() {
    let storage = create(&set(1, "Delete", "Retain")).await;
    sync(&storage).await;

    assert_eq!(
        owners(&storage, "data-web-0").await,
        [("StatefulSet".to_string(), "web-uid".to_string())]
    );
}

#[tokio::test]
async fn when_scaled_the_condemned_pod_owns_the_claim() {
    let storage = create(&set(2, "Retain", "Delete")).await;
    sync(&storage).await;
    assert!(owners(&storage, "data-web-1").await.is_empty());
    let uid = pod_uid(&storage, "web-1").await;

    scale(&storage, 1).await;
    sync(&storage).await;

    // The claim is left for the garbage collector.
    assert_eq!(
        owners(&storage, "data-web-1").await,
        [("Pod".to_string(), uid)]
    );
    assert!(owners(&storage, "data-web-0").await.is_empty());
}

/// Claims that an earlier version of this controller gave the set as owner.
#[tokio::test]
async fn a_set_owner_is_removed_under_retain() {
    let storage = create(&set(1, "Retain", "Retain")).await;
    put_claim(
        &storage,
        "data-web-0",
        controller_ref("StatefulSet", "web", "web-uid"),
    )
    .await;
    // The first sync creates the pod; the second sees it.
    sync(&storage).await;
    sync(&storage).await;

    assert!(owners(&storage, "data-web-0").await.is_empty());
}

/// `PodClaimIsStale`: a claim still owned by an earlier pod of that name is on
/// its way out, so the pod waits.
#[tokio::test]
async fn a_stale_claim_blocks_the_pod() {
    let storage = create(&set(1, "Retain", "Delete")).await;
    put_claim(
        &storage,
        "data-web-0",
        controller_ref("Pod", "web-0", "gone-uid"),
    )
    .await;
    sync(&storage).await;

    let key = build_key("pods", Some("default"), "web-0");
    assert!(storage.get::<Pod>(&key).await.is_err(), "no pod");
}

#[tokio::test]
async fn another_controller_of_a_claim_is_reported() {
    let storage = create(&set(1, "Delete", "Retain")).await;
    put_claim(
        &storage,
        "data-web-0",
        controller_ref("Other", "other", "other-uid"),
    )
    .await;
    sync(&storage).await;

    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    assert!(
        events.iter().any(|e| e.reason == "ConflictingController"
            && e.message
                == "PersistentVolumeClaim data-web-0 has a conflicting OwnerReference that \
                    acts as a manging controller, the retention policy is ignored for this claim"),
        "{events:?}"
    );
    assert_eq!(
        owners(&storage, "data-web-0").await,
        [("Other".to_string(), "other-uid".to_string())]
    );
}

fn starting_at(replicas: i32, start: i32, when_scaled: &str) -> StatefulSet {
    let mut set = set(replicas, "Retain", when_scaled);
    set.spec.ordinals = Some(serde_json::from_value(json!({"start": start})).unwrap());
    set
}

async fn pod_names(storage: &MemoryStorage) -> Vec<String> {
    let pods: Vec<Pod> = storage
        .list(&build_prefix("pods", Some("default")))
        .await
        .unwrap();
    let mut names: Vec<String> = pods
        .into_iter()
        .filter(|p| p.metadata.deletion_timestamp.is_none())
        .map(|p| p.metadata.name)
        .collect();
    names.sort();
    names
}

/// `TestStatefulSetControlWithStartOrdinal`, and `podInOrdinalRange` under
/// `whenScaled=Delete`: only a condemned pod owns its claim.
#[tokio::test]
async fn ordinals_start_where_the_spec_says() {
    let storage = create(&starting_at(2, 5, "Delete")).await;
    sync(&storage).await;

    assert_eq!(pod_names(&storage).await, ["web-5", "web-6"]);
    sync(&storage).await;
    assert!(owners(&storage, "data-web-5").await.is_empty());
    assert!(owners(&storage, "data-web-6").await.is_empty());
    let uid = pod_uid(&storage, "web-6").await;

    scale(&storage, 1).await;
    sync(&storage).await;

    assert_eq!(pod_names(&storage).await, ["web-5"]);
    assert!(owners(&storage, "data-web-5").await.is_empty());
    assert_eq!(
        owners(&storage, "data-web-6").await,
        [("Pod".to_string(), uid)]
    );
}

/// Raising the start moves the range: the pod below it is condemned.
#[tokio::test]
async fn a_raised_start_replaces_the_lowest_pod() {
    let storage = create(&starting_at(2, 0, "Retain")).await;
    sync(&storage).await;
    let mut set: StatefulSet = storage.get(SET).await.unwrap();
    set.spec.ordinals = Some(serde_json::from_value(json!({"start": 1})).unwrap());
    storage.update(SET, &set).await.unwrap();

    sync(&storage).await;
    sync(&storage).await;

    assert_eq!(pod_names(&storage).await, ["web-1", "web-2"]);
}

/// With a start ordinal no replica's claim is treated as scaled down, under
/// any of the four policies.
#[tokio::test]
async fn replicas_from_a_start_ordinal_are_in_range() {
    for (when_deleted, when_scaled) in [
        ("Retain", "Retain"),
        ("Retain", "Delete"),
        ("Delete", "Retain"),
        ("Delete", "Delete"),
    ] {
        let mut wanted = set(2, when_deleted, when_scaled);
        wanted.spec.ordinals = Some(serde_json::from_value(json!({"start": 5})).unwrap());
        let storage = create(&wanted).await;
        sync(&storage).await;
        sync(&storage).await;

        let kinds: &[&str] = if when_deleted == "Delete" {
            &["StatefulSet"]
        } else {
            &[]
        };
        for claim_name in ["data-web-5", "data-web-6"] {
            let got = owners(&storage, claim_name).await;
            let got: Vec<&str> = got.iter().map(|(kind, _)| kind.as_str()).collect();
            assert_eq!(got, kinds, "{when_deleted}/{when_scaled} {claim_name}");
        }
    }
}
