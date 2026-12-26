//! An attachable volume is verified as attached only once the node status
//! lists it in `volumesInUse` (`GenerateVerifyControllerAttachedVolumeFunc`,
//! `operation_generator.go`), so it cannot be detached while mounted.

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

#[tokio::test]
async fn an_attachable_volume_waits_until_it_is_reported_in_use() {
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
                "status": {"phase": "Bound"}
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
        storage,
        Arc::new(Pods(pod)),
        Arc::new(Running),
        mounter.clone(),
        mounter.plugin_mgr.clone(),
    ));
    manager.run(|| true);

    let name = UniqueVolumeName(format!("kubernetes.io/csi/{DRIVER}^vol-1"));
    let desired = || manager.desired_state_of_world.get_volumes_to_mount();
    let verified = || manager.actual_state_of_world.volume_exists(&name);
    tokio::time::timeout(Duration::from_secs(10), async {
        while desired().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the populator adds the volume");
    // Long enough that a failing operation would have backed off for seconds.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(!verified(), "verified before it was reported in use");

    manager
        .desired_state_of_world
        .mark_volumes_reported_in_use(std::slice::from_ref(&name));
    // No operation ran while it was unreported (`waitForVolumeAttach`,
    // `reconciler_common.go`), so there is no backoff to sit out.
    tokio::time::timeout(Duration::from_secs(2), async {
        while !verified() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("verified once reported in use");
    assert_eq!(manager.get_volumes_in_use(), vec![name.0.clone()]);
    assert!(manager.reconciler_states_has_been_synced());
}
