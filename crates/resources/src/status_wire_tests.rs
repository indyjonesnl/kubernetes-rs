//! `status` is a struct, not a pointer, in every upstream type here, so Go
//! writes it whatever its value, and with it the fields that have no
//! `omitempty` (`staging/src/k8s.io/api/{core,apps}/v1/types.go`,
//! `policy/v1/types.go`, `autoscaling/v2/types.go`).

use crate::autoscaling::HorizontalPodAutoscaler;
use crate::node::Node;
use crate::policy::PodDisruptionBudget;
use crate::workloads::{DaemonSet, ReplicaSet, ReplicationController, StatefulSet};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

/// `status` as written for an object decoded from a body with `status`.
fn status_of<T: Serialize + DeserializeOwned>(status: Option<Value>) -> Value {
    let mut body = json!({"apiVersion": "v1", "kind": "K", "metadata": {"name": "x"},
                          "spec": {}});
    if let Some(status) = status {
        body["status"] = status;
    }
    // HPA and PDB require spec fields.
    body["spec"] = json!({"maxReplicas": 1, "scaleTargetRef": {"kind": "D", "name": "d"}});
    let object: T = serde_json::from_value(body).unwrap();
    serde_json::to_value(&object).unwrap()["status"].clone()
}

fn assert_status<T: Serialize + DeserializeOwned>(zero: Value) {
    assert_eq!(status_of::<T>(None), zero, "no status");
    assert_eq!(status_of::<T>(Some(json!({}))), zero, "empty status");
}

#[test]
fn replication_controller_and_replica_set() {
    assert_status::<ReplicationController>(json!({"replicas": 0}));
    assert_status::<ReplicaSet>(json!({"replicas": 0}));
}

#[test]
fn stateful_set() {
    assert_status::<StatefulSet>(json!({"replicas": 0, "availableReplicas": 0}));
}

#[test]
fn daemon_set() {
    assert_status::<DaemonSet>(json!({
        "currentNumberScheduled": 0,
        "desiredNumberScheduled": 0,
        "numberMisscheduled": 0,
        "numberReady": 0,
    }));
}

#[test]
fn horizontal_pod_autoscaler() {
    // `currentReplicas` has `omitempty` in v2, `currentMetrics` does not.
    assert_status::<HorizontalPodAutoscaler>(json!({
        "desiredReplicas": 0,
        "currentMetrics": null,
    }));
}

#[test]
fn pod_disruption_budget() {
    assert_status::<PodDisruptionBudget>(json!({
        "currentHealthy": 0,
        "desiredHealthy": 0,
        "disruptionsAllowed": 0,
        "expectedPods": 0,
    }));
}

#[test]
fn node() {
    let zero = json!({
        "daemonEndpoints": {"kubeletEndpoint": {"Port": 0}},
        "nodeInfo": {
            "architecture": "", "bootID": "", "containerRuntimeVersion": "",
            "kernelVersion": "", "kubeProxyVersion": "", "kubeletVersion": "",
            "machineID": "", "operatingSystem": "", "osImage": "", "systemUUID": "",
        },
    });
    assert_status::<Node>(zero.clone());
    // `daemonEndpoints` and `kubeletEndpoint` are structs too.
    assert_eq!(
        status_of::<Node>(Some(json!({"daemonEndpoints": {}}))),
        zero
    );
}
