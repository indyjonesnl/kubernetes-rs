//! The pods the resource and `Pods` metrics are read against: the replica
//! calculator takes its requests and ready count from them.

use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_controller_hpa::hpa_metrics_client::{FakeMetricsClient, PodMetricsInfo};
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};

/// `count` running, ready pods `pod-N` labelled `app=web`, each with one
/// container `app` requesting 100m of cpu, so that a reading of `N` milli is
/// `N`% utilization.
pub async fn seed_pods(storage: &MemoryStorage, count: usize) {
    for i in 0..count {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": format!("pod-{i}"),
                "namespace": "default",
                "labels": {"app": "web"}
            },
            "spec": {"containers": [{
                "name": "app",
                "image": "img",
                "resources": {"requests": {"cpu": "100m"}}
            }]},
            "status": {
                "phase": "Running",
                "startTime": "2020-01-01T00:00:00Z",
                "conditions": [{
                    "type": "Ready",
                    "status": "True",
                    "lastTransitionTime": "2020-01-01T00:00:10Z"
                }]
            }
        }))
        .unwrap();
        let key = build_key("pods", Some("default"), &format!("pod-{i}"));
        storage.create(&key, &pod).await.unwrap();
    }
}

/// The same reading for every pod `seed_pods` can have created.
pub fn readings(value: i64) -> PodMetricsInfo {
    let names: Vec<String> = (0..20).map(|i| format!("pod-{i}")).collect();
    let samples: Vec<(&str, i64)> = names.iter().map(|n| (n.as_str(), value)).collect();
    FakeMetricsClient::pods_info(&samples)
}
