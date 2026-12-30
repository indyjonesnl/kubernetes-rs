//! An attachable volume is verified as attached only once the node status
//! lists it in `volumesInUse` (`GenerateVerifyControllerAttachedVolumeFunc`,
//! `operation_generator.go`), so it cannot be detached while mounted.

use kubernetes_rs_common::quantity::{Format, Quantity};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet_core::podcertificate::PodManager;
use kubernetes_rs_kubelet_runtime::volume_manager::populator::PodStateProvider;
use kubernetes_rs_kubelet_runtime::volume_manager::VolumeManager;
use kubernetes_rs_kubelet_volume::volume_plugins::csi::get_attachment_name;
use kubernetes_rs_kubelet_volume::volume_plugins::util::types::UniqueVolumeName;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

const DRIVER: &str = "inuse.csi.example.com";
const NODE: &str = "node-inuse";

struct Pods(Pod);

impl PodManager for Pods {
    fn get_pod_by_uid(&self, uid: &str) -> Option<Arc<Pod>> {
        (self.0.metadata.uid == uid).then(|| Arc::new(self.0.clone()))
    }
    fn get_pods(&self) -> Vec<Arc<Pod>> {
        vec![Arc::new(self.0.clone())]
    }
}

struct Running;

impl PodStateProvider for Running {
    fn should_pod_containers_be_terminating(&self, _uid: &str) -> bool {
        false
    }
    fn should_pod_runtime_be_removed(&self, _uid: &str) -> bool {
        false
    }
}

fn volume_name() -> UniqueVolumeName {
    UniqueVolumeName(format!("kubernetes.io/csi/{DRIVER}^vol-1"))
}

fn node(reports_attached: bool) -> serde_json::Value {
    let attached = reports_attached
        .then(|| json!([{"name": volume_name().0, "devicePath": "/dev/from-node-status"}]));
    json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": NODE},
        "status": {"volumesAttached": attached}
    })
}

/// A running volume manager over one pod with an attachable CSI volume whose
/// `VolumeAttachment` reports it attached, once the populator has added it.
async fn fixture(
    node_reports_attached: bool,
) -> (Arc<StorageBackend>, Arc<VolumeManager>, tempfile::TempDir) {
    let storage = Arc::new(StorageBackend::new_memory());
    let attachment = get_attachment_name("vol-1", DRIVER, NODE);
    for (key, object) in [
        (
            build_key("persistentvolumes", None, "pv"),
            json!({
                "apiVersion": "v1", "kind": "PersistentVolume",
                "metadata": {"name": "pv"},
                "spec": {
                    "capacity": {"storage": "1Gi"},
                    "accessModes": ["ReadWriteOnce"],
                    "volumeMode": "Filesystem",
                    "claimRef": {"namespace": "ns", "name": "claim", "uid": "pvc-uid"},
                    "csi": {"driver": DRIVER, "volumeHandle": "vol-1"}
                }
            }),
        ),
        (
            build_key("persistentvolumeclaims", Some("ns"), "claim"),
            json!({
                "apiVersion": "v1", "kind": "PersistentVolumeClaim",
                "metadata": {"name": "claim", "namespace": "ns", "uid": "pvc-uid"},
                "spec": {"volumeName": "pv", "accessModes": ["ReadWriteOnce"]},
                "status": {"phase": "Bound", "capacity": {"storage": "1Gi"}}
            }),
        ),
        (
            build_key("csidrivers", None, DRIVER),
            json!({
                "apiVersion": "storage.k8s.io/v1", "kind": "CSIDriver",
                "metadata": {"name": DRIVER},
                "spec": {"attachRequired": true}
            }),
        ),
        (
            build_key("volumeattachments", None, &attachment),
            json!({
                "apiVersion": "storage.k8s.io/v1", "kind": "VolumeAttachment",
                "metadata": {"name": attachment},
                "spec": {"attacher": DRIVER, "nodeName": NODE,
                    "source": {"persistentVolumeName": "pv"}},
                "status": {"attached": true}
            }),
        ),
        (build_key("nodes", None, NODE), node(node_reports_attached)),
    ] {
        storage.create(&key, &object).await.unwrap();
    }
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": "uid-inuse"},
        "spec": {
            "nodeName": NODE,
            "containers": [{"name": "c", "image": "i",
                "volumeMounts": [{"name": "data", "mountPath": "/d"}]}],
            "volumes": [{"name": "data", "persistentVolumeClaim": {"claimName": "claim"}}]
        }
    }))
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mounter = Arc::new(
        kubernetes_rs_kubelet_runtime::volumes::VolumeManager::new(
            dir.path().display().to_string(),
            Some(storage.clone()),
            kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
        )
        .with_node_name(NODE),
    );
    let manager = Arc::new(VolumeManager::new(
        storage.clone(),
        Arc::new(Pods(pod)),
        Arc::new(Running),
        mounter.clone(),
        mounter.plugin_mgr.clone(),
    ));
    manager.run(|| true);

    manager.run(|| true);
    tokio::time::timeout(Duration::from_secs(10), async {
        while manager
            .desired_state_of_world
            .get_volumes_to_mount()
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the populator adds the volume");
    (storage, manager, dir)
}

async fn wait_until_verified(manager: &VolumeManager, within: Duration) {
    tokio::time::timeout(within, async {
        while !manager.actual_state_of_world.volume_exists(&volume_name()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("verified");
}

#[tokio::test]
async fn an_attachable_volume_waits_until_it_is_reported_in_use() {
    let (_storage, manager, _dir) = fixture(true).await;
    let name = volume_name();
    let verified = || manager.actual_state_of_world.volume_exists(&name);
    // Long enough that a failing operation would have backed off for seconds.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(!verified(), "verified before it was reported in use");

    manager
        .desired_state_of_world
        .mark_volumes_reported_in_use(std::slice::from_ref(&name));
    // No operation ran while it was unreported (`waitForVolumeAttach`,
    // `reconciler_common.go`), so there is no backoff to sit out.
    wait_until_verified(&manager, Duration::from_secs(2)).await;
    assert_eq!(manager.get_volumes_in_use(), vec![name.0.clone()]);
    assert!(manager.reconciler_states_has_been_synced());
}

/// `GenerateVerifyControllerAttachedVolumeFunc`
/// (`operation_generator.go:1452-1477`): attached means listed in
/// `node.status.volumesAttached`, whatever the `VolumeAttachment` says, and
/// the entry's `devicePath` is recorded.
#[tokio::test]
async fn an_attachable_volume_is_attached_once_the_node_status_lists_it() {
    let (storage, manager, _dir) = fixture(false).await;
    let name = volume_name();
    manager
        .desired_state_of_world
        .mark_volumes_reported_in_use(std::slice::from_ref(&name));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !manager.actual_state_of_world.volume_exists(&name),
        "verified although node.status.volumesAttached does not list it"
    );

    storage
        .update(&build_key("nodes", None, NODE), &node(true))
        .await
        .unwrap();
    wait_until_verified(&manager, Duration::from_secs(10)).await;
    let attached = manager.actual_state_of_world.get_attached_volumes();
    assert_eq!(attached[0].device_path, "/dev/from-node-status");
    assert_eq!(
        manager.actual_state_of_world.get_claim_size(&name),
        Some(Quantity::from_value(1 << 30, Format::BinarySI))
    );
}

/// An attachable volume that cannot be checked against
/// `node.status.volumesAttached` is not attached.
#[tokio::test]
async fn an_attachable_volume_is_not_verified_without_an_api_client() {
    let (_storage, manager, _dir) = fixture(true).await;
    let mut volume = manager
        .desired_state_of_world
        .get_volumes_to_mount()
        .remove(0);
    assert!(volume.plugin_is_attachable);
    volume.reported_in_use = true;

    let dir = tempfile::tempdir().unwrap();
    let mounter = kubernetes_rs_kubelet_runtime::volumes::VolumeManager::new(
        dir.path().display().to_string(),
        None,
        kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
    )
    .with_node_name(NODE);
    let err = mounter
        .verify_controller_attached_volume(&volume)
        .await
        .expect_err("verified without reading the node");
    assert!(err.to_string().contains("no API server client"), "{err}");
}

/// `GenerateVerifyControllerAttachedVolumeFunc`
/// (`operation_generator.go:1397-1405`): a volume the cached node does not list
/// is refused before any operation starts, so it is not charged an exponential
/// backoff. The cache holds the kubelet's own node only
/// (`kubelet.go:473-475`).
#[tokio::test]
async fn a_volume_the_cached_node_does_not_list_is_refused_without_backoff() {
    let (storage, manager, _dir) = fixture(false).await;
    // Another node, whose name starts with ours, does list the volume.
    let mut other = node(true);
    other["metadata"]["name"] = json!(format!("{NODE}0"));
    storage
        .create(&build_key("nodes", None, &format!("{NODE}0")), &other)
        .await
        .unwrap();
    let mut volume = manager
        .desired_state_of_world
        .get_volumes_to_mount()
        .remove(0);
    volume.reported_in_use = true;

    let dir = tempfile::tempdir().unwrap();
    let mounter = kubernetes_rs_kubelet_runtime::volumes::VolumeManager::new(
        dir.path().display().to_string(),
        Some(storage.clone()),
        kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
    )
    .with_node_name(NODE);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let err = mounter
        .verify_controller_attached_volume(&volume)
        .await
        .expect_err("verified although the node does not list it");
    assert!(
        err.to_string().contains("is not yet in node's status"),
        "{err}"
    );

    storage
        .update(&build_key("nodes", None, NODE), &node(true))
        .await
        .unwrap();
    // Well inside `initialDurationBeforeRetry` (500ms): a started operation
    // would still be backing off.
    tokio::time::sleep(Duration::from_millis(50)).await;
    mounter
        .verify_controller_attached_volume(&volume)
        .await
        .expect("the refusal charged no backoff");
}
