//! A pod template stored without the deprecated `serviceAccount` alias is the
//! same template as one stored with it: upstream's internal `core.PodSpec` has
//! only `ServiceAccountName` (pkg/apis/core/v1/conversion.go:349-372).

use kubernetes_rs_common::resources::{
    ControllerRevision, DaemonSet, Deployment, ReplicaSet, StatefulSet,
};
use kubernetes_rs_controller_apps::daemonset::DaemonSetController;
use kubernetes_rs_controller_apps::deployment::DeploymentController;
use kubernetes_rs_controller_apps::stateful_set_revisions::get_patch;
use kubernetes_rs_storage::{build_key, build_prefix, memory::MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

fn template(alias: bool) -> Value {
    let mut t = json!({
        "metadata": {"labels": {"app": "web"}},
        "spec": {"serviceAccountName": "foo", "containers": [{"name": "c", "image": "img"}]}
    });
    if alias {
        t["spec"]["serviceAccount"] = json!("foo");
    }
    t
}

/// `EqualIgnoreHash` (pkg/controller/deployment/util/deployment_util.go): no
/// rollout when only the Deployment's template has gained the alias.
#[tokio::test]
async fn the_alias_does_not_roll_a_deployment() {
    let storage = Arc::new(MemoryStorage::new());
    let selector = json!({"matchLabels": {"app": "web"}});
    let d: Deployment = serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
        "spec": {"replicas": 0, "selector": selector, "template": template(true)}
    }))
    .unwrap();
    let rs: ReplicaSet = serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "ReplicaSet",
        "metadata": {"name": "old", "namespace": "default", "uid": "r1",
            "labels": {"app": "web"},
            "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                "name": "web", "uid": "u1", "controller": true,
                "blockOwnerDeletion": true}]},
        "spec": {"replicas": 0, "selector": selector, "template": template(false)}
    }))
    .unwrap();
    storage
        .create(&build_key("deployments", Some("default"), "web"), &d)
        .await
        .unwrap();
    storage
        .create(&build_key("replicasets", Some("default"), "old"), &rs)
        .await
        .unwrap();

    DeploymentController::new(storage.clone(), 10)
        .reconcile_deployment(&d)
        .await
        .unwrap();

    let all: Vec<ReplicaSet> = storage
        .list(&build_prefix("replicasets", Some("default")))
        .await
        .unwrap();
    assert_eq!(all.len(), 1, "{all:?}");
}

#[tokio::test]
async fn the_alias_does_not_move_a_daemonset_hash() {
    let storage = Arc::new(MemoryStorage::new());
    let mut ds: DaemonSet = serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "DaemonSet",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
        "spec": {"selector": {"matchLabels": {"app": "web"}}, "template": template(false)}
    }))
    .unwrap();
    let key = build_key("daemonsets", Some("default"), "web");
    storage.create(&key, &ds).await.unwrap();
    let controller = DaemonSetController::new(storage.clone());
    controller.reconcile(&mut ds).await.unwrap();

    let mut ds: DaemonSet = storage.get(&key).await.unwrap();
    ds.spec.template = serde_json::from_value(template(true)).unwrap();
    storage.update(&key, &ds).await.unwrap();
    controller.reconcile(&mut ds).await.unwrap();

    let revisions: Vec<ControllerRevision> = storage
        .list(&build_prefix("controllerrevisions", Some("default")))
        .await
        .unwrap();
    assert_eq!(revisions.len(), 1, "{revisions:?}");
}

#[test]
fn the_alias_does_not_move_a_statefulset_revision() {
    let revision = |alias| {
        let set: StatefulSet = serde_json::from_value(json!({
            "apiVersion": "apps/v1", "kind": "StatefulSet",
            "metadata": {"name": "web", "namespace": "default"},
            "spec": {"serviceName": "web", "selector": {"matchLabels": {"app": "web"}},
                     "template": template(alias)}
        }))
        .unwrap();
        get_patch(&set).unwrap()
    };
    assert_eq!(revision(false), revision(true));
}
