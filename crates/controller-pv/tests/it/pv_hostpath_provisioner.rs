//! In-tree hostPath provisioning (`pv_controller.go` `provisionClaim`,
//! `pkg/volume/hostpath/host_path.go` `hostPathProvisioner`).

use kubernetes_rs_common::resources::{Event, PersistentVolume, PersistentVolumeClaim};
use kubernetes_rs_controller_pv::pv_binder::PVBinderController;
use kubernetes_rs_controller_pv::pv_recycler::RecyclerConfig;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

async fn provision(enabled: bool, class_extra: serde_json::Value) -> Arc<MemoryStorage> {
    provision_with(enabled, true, class_extra).await
}

async fn provision_with(
    enabled: bool,
    dynamic_provisioning: bool,
    class_extra: serde_json::Value,
) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let mut class = json!({
        "apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
        "metadata": {"name": "hp"},
        "provisioner": "kubernetes.io/host-path",
        "volumeBindingMode": "Immediate",
        "reclaimPolicy": "Delete"
    });
    class
        .as_object_mut()
        .unwrap()
        .extend(class_extra.as_object().unwrap().clone());
    storage
        .create(&build_key("storageclasses", None, "hp"), &class)
        .await
        .unwrap();
    let mut claim: PersistentVolumeClaim = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": "c", "namespace": "default", "uid": "uid-1"},
        "spec": {
            "storageClassName": "hp",
            "accessModes": ["ReadWriteOnce"],
            "resources": {"requests": {"storage": "1Gi"}}
        }
    }))
    .unwrap();
    claim = storage
        .create(
            &build_key("persistentvolumeclaims", Some("default"), "c"),
            &claim,
        )
        .await
        .unwrap();

    let config = RecyclerConfig::default().with_host_path_provisioning(enabled);
    let controller = PVBinderController::new(Arc::clone(&storage))
        .with_recycler_config(config)
        .with_dynamic_provisioning(dynamic_provisioning);
    controller.bind_pvc(&mut claim).await.unwrap();
    while controller.operations_running() {
        tokio::task::yield_now().await;
    }
    storage
}

async fn volume(storage: &MemoryStorage) -> Option<PersistentVolume> {
    storage
        .get(&build_key("persistentvolumes", None, "pvc-uid-1"))
        .await
        .ok()
}

async fn event_messages(storage: &MemoryStorage) -> Vec<String> {
    let events: Vec<Event> = storage.list("/registry/events/").await.unwrap();
    events.into_iter().map(|e| e.message).collect()
}

#[tokio::test]
async fn provisions_a_volume_under_tmp() {
    let storage = provision(true, json!({})).await;
    let pv = volume(&storage).await.expect("PV provisioned");
    let path = pv.spec.host_path.as_ref().unwrap().path.clone();
    assert!(path.starts_with("/tmp/hostpath_pv/"), "{path}");
    assert!(std::path::Path::new(&path).is_dir());
    std::fs::remove_dir(&path).unwrap();

    assert_eq!(pv.spec.capacity["storage"], "1Gi");
    assert_eq!(pv.spec.storage_class_name.as_deref(), Some("hp"));
    assert_eq!(pv.spec.claim_ref.unwrap().uid.as_deref(), Some("uid-1"));
    let annotations = pv.metadata.annotations.unwrap();
    assert_eq!(
        annotations["pv.kubernetes.io/provisioned-by"],
        "kubernetes.io/host-path"
    );
    assert_eq!(annotations["pv.kubernetes.io/bound-by-controller"], "yes");
    assert_eq!(
        annotations["kubernetes.io/createdby"],
        "hostpath-dynamic-provisioner"
    );
    assert_eq!(
        pv.metadata.finalizers.unwrap(),
        vec!["kubernetes.io/pv-controller".to_string()]
    );
}

#[tokio::test]
async fn disabled_provisioner_reports_provisioning_failed() {
    let storage = provision(false, json!({})).await;
    assert!(volume(&storage).await.is_none());
    assert!(event_messages(&storage).await.contains(
        &"Failed to create provisioner: provisioning in volume plugin \"kubernetes.io/host-path\" is disabled"
            .to_string()
    ));
}

#[tokio::test]
async fn mount_options_are_refused() {
    let storage = provision(true, json!({"mountOptions": ["ro"]})).await;
    assert!(volume(&storage).await.is_none());
    assert!(event_messages(&storage).await.contains(
        &"Mount options are not supported by the provisioner but StorageClass \"hp\" has mount options [ro]"
            .to_string()
    ));
}

#[tokio::test]
async fn delay_binding_without_selected_node_does_not_provision() {
    let storage = provision(true, json!({"volumeBindingMode": "WaitForFirstConsumer"})).await;
    assert!(volume(&storage).await.is_none());
}

/// `provisionClaim` returns early without `enableDynamicProvisioning`
/// (`pv_controller.go:1575-1577`), even with the hostPath provisioner enabled.
#[tokio::test]
async fn disabled_dynamic_provisioning_does_not_provision() {
    let storage = provision_with(true, false, json!({})).await;
    assert!(volume(&storage).await.is_none());
    assert!(event_messages(&storage).await.is_empty());
}
