//! Port of external-provisioner
//! `pkg/controller/snapshot_finalizer_controller_test.go`.

use kubernetes_rs_controller_csi::csi_provisioner::VOLUME_SNAPSHOTS;
use kubernetes_rs_controller_csi::csi_snapshot_finalizer::{
    sweep_orphaned_finalizers, volume_snapshot_v1_available,
};
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};

const FINALIZER: &str = "provisioner.storage.kubernetes.io/volumesnapshot-as-source-protection";
const OTHER: &str = "snapshot.storage.kubernetes.io/volumesnapshot-bound-protection";

async fn snapshot(storage: &MemoryStorage, namespace: &str, name: &str, finalizers: &[&str]) {
    let key = build_key(VOLUME_SNAPSHOTS, Some(namespace), name);
    storage
        .create(
            &key,
            &json!({
                "apiVersion": "snapshot.storage.k8s.io/v1",
                "kind": "VolumeSnapshot",
                "metadata": {"name": name, "namespace": namespace, "finalizers": finalizers},
                "spec": {"unknownToUs": true},
            }),
        )
        .await
        .unwrap();
}

async fn claim(storage: &MemoryStorage, name: &str, spec: Value, phase: &str) {
    let key = build_key("persistentvolumeclaims", Some("default"), name);
    storage
        .create(
            &key,
            &json!({
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": name, "namespace": "default"},
                "spec": spec,
                "status": {"phase": phase},
            }),
        )
        .await
        .unwrap();
}

async fn stored(storage: &MemoryStorage, namespace: &str, name: &str) -> Value {
    storage
        .get(&build_key(VOLUME_SNAPSHOTS, Some(namespace), name))
        .await
        .unwrap()
}

fn source(api_group: Option<&str>) -> Value {
    json!({"apiGroup": api_group, "kind": "VolumeSnapshot", "name": "snap"})
}

#[tokio::test]
async fn an_orphaned_finalizer_is_removed_and_the_rest_kept() {
    let storage = MemoryStorage::new();
    snapshot(&storage, "default", "snap", &[OTHER, FINALIZER]).await;
    claim(
        &storage,
        "done",
        json!({"dataSource": source(None)}),
        "Bound",
    )
    .await;

    sweep_orphaned_finalizers(&storage).await;

    let s = stored(&storage, "default", "snap").await;
    assert_eq!(s["metadata"]["finalizers"], json!([OTHER]));
    assert_eq!(s["spec"]["unknownToUs"], true);
}

#[tokio::test]
async fn a_pending_claim_keeps_the_finalizer() {
    for field in ["dataSource", "dataSourceRef"] {
        let storage = MemoryStorage::new();
        snapshot(&storage, "default", "snap", &[FINALIZER]).await;
        let spec = json!({ field: source(Some("snapshot.storage.k8s.io")) });
        claim(&storage, "restoring", spec, "Pending").await;

        sweep_orphaned_finalizers(&storage).await;

        let s = stored(&storage, "default", "snap").await;
        assert_eq!(s["metadata"]["finalizers"], json!([FINALIZER]), "{field}");
    }
}

#[tokio::test]
async fn a_pending_claim_of_another_api_group_does_not() {
    let storage = MemoryStorage::new();
    snapshot(&storage, "default", "snap", &[FINALIZER]).await;
    let spec = json!({"dataSource": source(Some("example.com"))});
    claim(&storage, "other", spec, "Pending").await;

    sweep_orphaned_finalizers(&storage).await;

    let s = stored(&storage, "default", "snap").await;
    assert_eq!(s["metadata"]["finalizers"], json!([]));
}

#[tokio::test]
async fn a_cross_namespace_reference_protects_the_referenced_snapshot() {
    let storage = MemoryStorage::new();
    snapshot(&storage, "other", "snap", &[FINALIZER]).await;
    snapshot(&storage, "default", "snap", &[FINALIZER]).await;
    let mut ds = source(Some("snapshot.storage.k8s.io"));
    ds["namespace"] = json!("other");
    claim(
        &storage,
        "restoring",
        json!({ "dataSourceRef": ds }),
        "Pending",
    )
    .await;

    sweep_orphaned_finalizers(&storage).await;

    let kept = stored(&storage, "other", "snap").await;
    assert_eq!(kept["metadata"]["finalizers"], json!([FINALIZER]));
    let swept = stored(&storage, "default", "snap").await;
    assert_eq!(swept["metadata"]["finalizers"], json!([]));
}

#[tokio::test]
async fn the_snapshot_api_is_available_once_its_crd_is_established_and_serves_v1() {
    let storage = MemoryStorage::new();
    assert!(!volume_snapshot_v1_available(&storage).await);
    let key = build_key(
        "customresourcedefinitions",
        None,
        "volumesnapshots.snapshot.storage.k8s.io",
    );
    let mut crd = json!({
        "metadata": {"name": "volumesnapshots.snapshot.storage.k8s.io"},
        "spec": {"versions": [{"name": "v1", "served": true}]},
    });
    storage.create(&key, &crd).await.unwrap();
    assert!(!volume_snapshot_v1_available(&storage).await);
    crd["status"] = json!({"conditions": [{"type": "Established", "status": "True"}]});
    storage.delete(&key).await.unwrap();
    storage.create(&key, &crd).await.unwrap();
    assert!(volume_snapshot_v1_available(&storage).await);
}
