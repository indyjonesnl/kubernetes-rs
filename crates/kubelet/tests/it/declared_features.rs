//! `NodeDeclaredFeatures` in the kubelet: `status.declaredFeatures`
//! (kubelet_node_declared_features.go) and the admit handler
//! (`NewDeclaredFeaturesAdmitHandler`, pkg/kubelet/lifecycle/handlers.go).

use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::Arc;

async fn kubelet(storage: Arc<StorageBackend>, dir: &std::path::Path) -> Kubelet {
    Kubelet::new(
        "node-test".into(),
        storage,
        10,
        dir.join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap()
}

fn restart_all_pod(name: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "ns", "uid": name},
        "spec": {"nodeName": "node-test", "containers": [{
            "name": "test", "image": "x", "restartPolicy": "Never",
            "restartPolicyRules": [{
                "action": "RestartAllContainers",
                "exitCodes": {"operator": "In", "values": [1]}
            }]
        }]},
        "status": {"phase": "Pending"}
    }))
    .unwrap()
}

async fn declared(storage: &StorageBackend) -> Option<Vec<String>> {
    let node: Node = storage
        .get(&build_key("nodes", None, "node-test"))
        .await
        .unwrap();
    node.status.unwrap().declared_features
}

#[tokio::test]
#[serial_test::serial]
async fn features_are_declared_at_registration_and_kept_by_status_updates() {
    let _gate = with_feature(Feature::NodeDeclaredFeatures, true);
    let _restart = with_feature(Feature::RestartAllContainersOnContainerExits, true);
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = kubelet(storage.clone(), dir.path()).await;
    let want = Some(vec![
        "GuaranteedQoSPodCPUResize".to_string(),
        "RestartAllContainersOnContainerExits".to_string(),
    ]);

    kubelet.register_node().await.unwrap();
    assert_eq!(declared(&storage).await, want);

    // A status update restores what another writer dropped.
    let key = build_key("nodes", None, "node-test");
    let mut node: Node = storage.get(&key).await.unwrap();
    node.status.as_mut().unwrap().declared_features = None;
    storage.update(&key, &node).await.unwrap();
    kubelet.update_node_status().await.unwrap();
    assert_eq!(declared(&storage).await, want);
}

#[tokio::test]
#[serial_test::serial]
async fn nothing_is_declared_with_the_gate_off() {
    let _gate = with_feature(Feature::NodeDeclaredFeatures, false);
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = kubelet(storage.clone(), dir.path()).await;
    kubelet.register_node().await.unwrap();
    assert_eq!(declared(&storage).await, None);
}

#[tokio::test]
#[serial_test::serial]
async fn pod_needing_an_undeclared_feature_is_rejected() {
    let _gate = with_feature(Feature::NodeDeclaredFeatures, true);
    let _restart = with_feature(Feature::RestartAllContainersOnContainerExits, false);
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = kubelet(storage.clone(), dir.path()).await;

    let pod = restart_all_pod("needs");
    let key = build_key("pods", Some("ns"), "needs");
    storage.create(&key, &pod).await.unwrap();
    assert!(!kubelet.admit_pod(&pod).await);

    let status = storage.get::<Pod>(&key).await.unwrap().status.unwrap();
    assert_eq!(status.reason.as_deref(), Some("PodFeatureUnsupported"));
    assert_eq!(
        status.message.as_deref(),
        Some(
            "Pod was rejected: Pod requires node features that are not available: \
             RestartAllContainersOnContainerExits"
        )
    );
}
