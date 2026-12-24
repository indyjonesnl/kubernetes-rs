//! `pkg/controller/volume/persistentvolume/metrics/metrics.go`.

use kubernetes_rs_common::resources::{PersistentVolume, PersistentVolumeClaim};
use kubernetes_rs_controller_pv::pv_binder::PVBinderController;
use kubernetes_rs_controller_pv::pv_recycler::RecyclerConfig;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use prometheus::{Encoder, TextEncoder};
use serde_json::{json, Value};
use std::sync::Arc;

fn scrape() -> String {
    let mut out = Vec::new();
    TextEncoder::new()
        .encode(&prometheus::gather(), &mut out)
        .unwrap();
    String::from_utf8(out).unwrap()
}

#[track_caller]
fn assert_series(line: &str) {
    let text = scrape();
    assert!(
        text.lines().any(|l| l == line),
        "missing {line:?} in:\n{text}"
    );
}

async fn create(storage: &MemoryStorage, key: String, object: Value) {
    storage.create(&key, &object).await.unwrap();
}

async fn create_class(storage: &MemoryStorage, name: &str, provisioner: &str, default: bool) {
    let key = build_key("storageclasses", None, name);
    create(
        storage,
        key,
        json!({
            "apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
            "metadata": {"name": name, "annotations": {
                "storageclass.kubernetes.io/is-default-class": default.to_string()
            }},
            "provisioner": provisioner,
            "volumeBindingMode": "Immediate",
            "reclaimPolicy": "Delete"
        }),
    )
    .await;
}

fn claim(class: Option<&str>) -> Value {
    let mut claim = json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": "c", "namespace": "default", "uid": "uid-1"},
        "spec": {
            "accessModes": ["ReadWriteOnce"],
            "resources": {"requests": {"storage": "1Gi"}}
        }
    });
    if let Some(class) = class {
        claim["spec"]["storageClassName"] = json!(class);
    }
    claim
}

async fn sync_claim(
    controller: &PVBinderController<MemoryStorage>,
    storage: &MemoryStorage,
) -> anyhow::Result<()> {
    let mut claim: PersistentVolumeClaim = storage
        .get(&build_key("persistentvolumeclaims", Some("default"), "c"))
        .await
        .unwrap();
    let result = controller.bind_pvc(&mut claim).await;
    while controller.operations_running() {
        tokio::task::yield_now().await;
    }
    result
}

async fn provisioning(enabled: bool) -> (PVBinderController<MemoryStorage>, Arc<MemoryStorage>) {
    let storage = Arc::new(MemoryStorage::new());
    create_class(&storage, "hp", "kubernetes.io/host-path", false).await;
    let key = build_key("persistentvolumeclaims", Some("default"), "c");
    create(&storage, key, claim(Some("hp"))).await;
    let config = RecyclerConfig::default().with_host_path_provisioning(enabled);
    let controller = PVBinderController::new(Arc::clone(&storage)).with_recycler_config(config);
    (controller, storage)
}

#[tokio::test]
async fn a_failed_provision_counts_an_operation_error() {
    let (controller, storage) = provisioning(false).await;
    sync_claim(&controller, &storage).await.unwrap();
    assert_series(
        "volume_operation_total_errors{operation_name=\"provision\",plugin_name=\"kubernetes.io/host-path\"} 1",
    );
}

#[tokio::test]
async fn binding_the_provisioned_volume_observes_the_latency() {
    let (controller, storage) = provisioning(true).await;
    sync_claim(&controller, &storage).await.unwrap();
    assert!(!scrape().contains("volume_operation_total_seconds_count"));
    sync_claim(&controller, &storage).await.unwrap();
    assert_series(
        "volume_operation_total_seconds_count{operation_name=\"provision\",plugin_name=\"kubernetes.io/host-path\"} 1",
    );
}

/// A released volume of policy Delete, named `pv`.
fn released_volume(provisioner: &str) -> Value {
    json!({
        "apiVersion": "v1", "kind": "PersistentVolume",
        "metadata": {"name": "pv", "uid": "pv-uid", "annotations": {
            "pv.kubernetes.io/provisioned-by": provisioner
        }},
        "spec": {
            "capacity": {"storage": "1Gi"},
            "accessModes": ["ReadWriteOnce"],
            "storageClassName": "sc",
            "persistentVolumeReclaimPolicy": "Delete",
            "claimRef": {"namespace": "default", "name": "gone", "uid": "gone-uid"}
        },
        "status": {"phase": "Released"}
    })
}

async fn reclaim(provisioner: &str) -> PVBinderController<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    create_class(&storage, "sc", "example.com/external", false).await;
    let key = build_key("persistentvolumes", None, "pv");
    create(&storage, key.clone(), released_volume(provisioner)).await;
    let controller = PVBinderController::new(Arc::clone(&storage));
    let pv: PersistentVolume = storage.get(&key).await.unwrap();
    controller.reclaim_volume(&pv).await.unwrap();
    controller
}

#[tokio::test]
async fn a_failed_delete_counts_an_operation_error() {
    reclaim("kubernetes.io/no-such-plugin").await;
    assert_series("volume_operation_total_errors{operation_name=\"delete\",plugin_name=\"N/A\"} 1");
}

/// The latency of a deletion ends when the volume is deleted, and is labelled
/// with the class provisioner when an external deleter does it.
#[tokio::test]
async fn an_external_delete_is_observed_when_the_volume_goes() {
    let controller = reclaim("example.com/external").await;
    assert!(!scrape().contains("volume_operation_total_seconds_count"));
    controller.volume_deleted("pv");
    assert_series(
        "volume_operation_total_seconds_count{operation_name=\"delete\",plugin_name=\"example.com/external\"} 1",
    );
}

#[tokio::test]
async fn assigning_the_default_class_counts_a_retroactive_assignment() {
    let storage = Arc::new(MemoryStorage::new());
    create_class(&storage, "std", "example.com/external", true).await;
    let key = build_key("persistentvolumeclaims", Some("default"), "c");
    create(&storage, key, claim(None)).await;
    let controller = PVBinderController::new(Arc::clone(&storage));
    sync_claim(&controller, &storage).await.unwrap();
    assert_series("retroactive_storageclass_total 1");
}

/// `pvAndPVCCountCollector`, over the running controller's caches. No probed
/// plugin matches a CSI volume, so it counts under "N/A".
#[tokio::test]
async fn volumes_and_claims_are_counted_while_they_exist() {
    let storage = Arc::new(MemoryStorage::new());
    let key = build_key("persistentvolumes", None, "csi");
    create(
        &storage,
        key.clone(),
        json!({
            "apiVersion": "v1", "kind": "PersistentVolume",
            "metadata": {"name": "csi"},
            "spec": {
                "capacity": {"storage": "1Gi"},
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "a",
                "volumeMode": "Block",
                "csi": {"driver": "d.example.com", "volumeHandle": "h"}
            }
        }),
    )
    .await;
    let claim_key = build_key("persistentvolumeclaims", Some("default"), "c");
    create(&storage, claim_key.clone(), claim(Some("b"))).await;
    tokio::spawn(Arc::new(PVBinderController::new(Arc::clone(&storage))).run());

    let series = [
        "pv_collector_total_pv_count{plugin_name=\"N/A\",volume_mode=\"Block\"} 1",
        "pv_collector_unbound_pv_count{storage_class=\"a\"} 1",
        "pv_collector_unbound_pvc_count{namespace=\"default\",storage_class=\"b\",volume_attributes_class=\"\"} 1",
    ];
    wait_until(|text| series.iter().all(|s| text.lines().any(|l| l == *s))).await;

    storage.delete(&key).await.unwrap();
    storage.delete(&claim_key).await.unwrap();
    wait_until(|text| !text.contains("pv_collector_")).await;
}

/// Portworx is probed beside the other plugins (`plugins_providers.go`).
#[tokio::test]
async fn a_portworx_volume_is_counted_under_its_plugin() {
    let storage = Arc::new(MemoryStorage::new());
    let key = build_key("persistentvolumes", None, "px");
    create(
        &storage,
        key,
        json!({
            "apiVersion": "v1", "kind": "PersistentVolume",
            "metadata": {"name": "px"},
            "spec": {
                "capacity": {"storage": "1Gi"},
                "accessModes": ["ReadWriteOnce"],
                "portworxVolume": {"volumeID": "v"}
            }
        }),
    )
    .await;
    tokio::spawn(Arc::new(PVBinderController::new(Arc::clone(&storage))).run());

    let series = "pv_collector_total_pv_count{plugin_name=\"kubernetes.io/portworx-volume\",volume_mode=\"Filesystem\"} 1";
    wait_until(|text| text.lines().any(|l| l == series)).await;
}

async fn wait_until(done: impl Fn(&str) -> bool) {
    let poll = async {
        while !done(&scrape()) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), poll)
        .await
        .unwrap_or_else(|_| panic!("timed out: {}", scrape()));
}
