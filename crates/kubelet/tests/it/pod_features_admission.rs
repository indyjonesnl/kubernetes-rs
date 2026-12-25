//! The pod features admit handler (#6113), `isPodLevelResourcesSupported`
//! (pkg/kubelet/lifecycle/features_linux.go).

use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::Arc;

fn pod(name: &str, resources: serde_json::Value) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "ns", "uid": name},
        "spec": {"nodeName": "node-test", "resources": resources,
                 "containers": [{"name": "test", "image": "x"}]},
        "status": {"phase": "Pending"}
    }))
    .unwrap()
}

#[tokio::test]
#[serial_test::serial]
async fn pod_level_resources_are_rejected_while_the_gate_is_off() {
    let _gate = with_feature(Feature::PodLevelResources, false);
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
        "node-test".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();

    // Nothing set at the pod level: admitted with the gate off.
    let plain = pod("plain", serde_json::json!({}));
    storage
        .create(&build_key("pods", Some("ns"), "plain"), &plain)
        .await
        .unwrap();
    assert!(kubelet.admit_pod(&plain).await);

    let limited = pod("limited", serde_json::json!({"limits": {"cpu": "1m"}}));
    let key = build_key("pods", Some("ns"), "limited");
    storage.create(&key, &limited).await.unwrap();
    assert!(!kubelet.admit_pod(&limited).await);

    let status = storage.get::<Pod>(&key).await.unwrap().status.unwrap();
    assert_eq!(
        status.reason.as_deref(),
        Some("PodLevelResourcesNotSupported")
    );
    assert_eq!(
        status.message.as_deref(),
        Some("Pod was rejected: PodLevelResources feature gate is disabled")
    );
}
