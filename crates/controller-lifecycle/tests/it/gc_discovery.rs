//! The collector's resources come from discovery
//! (`GetDeletableResources`, `pkg/controller/garbagecollector/garbagecollector.go:786-817`)
//! and an owner reference is resolved by its `apiVersion`/`kind` and scope
//! (`attemptToDeleteItem` -> `isDangling`, `:383-461`).

use kubernetes_rs_controller_lifecycle::garbage_collector::GarbageCollector;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::{build_key, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

const WIDGETS: &str = "example_com_widgets";

fn owner(api_version: &str, kind: &str, name: &str, uid: &str) -> Value {
    json!([{"apiVersion": api_version, "kind": kind, "name": name, "uid": uid}])
}

fn object(api_version: &str, kind: &str, ns: Option<&str>, name: &str, owners: Value) -> Value {
    let mut v = json!({
        "apiVersion": api_version, "kind": kind,
        "metadata": {"name": name, "uid": format!("{name}-uid")},
    });
    if let Some(ns) = ns {
        v["metadata"]["namespace"] = ns.into();
    }
    if !owners.is_null() {
        v["metadata"]["ownerReferences"] = owners;
    }
    v
}

async fn widget_crd(s: &MemoryStorage) {
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com", "uid": "crd-uid"},
        "spec": {
            "group": "example.com", "scope": "Namespaced",
            "names": {"plural": "widgets", "kind": "Widget"},
            "versions": [{"name": "v1", "served": true, "storage": true}],
        },
        "status": {"acceptedNames":{"plural": "widgets", "kind": "Widget"},"conditions": [{"type": "Established", "status": "True"}]},
    });
    put(
        s,
        "customresourcedefinitions",
        None,
        "widgets.example.com",
        &crd,
    )
    .await;
}

async fn put(s: &MemoryStorage, resource: &str, ns: Option<&str>, name: &str, v: &Value) {
    s.create(&build_key(resource, ns, name), v).await.unwrap();
}

async fn stored(s: &MemoryStorage, resource: &str, ns: Option<&str>, name: &str) -> Option<Value> {
    s.get(&build_key(resource, ns, name)).await.ok()
}

async fn collect(s: &Arc<MemoryStorage>) {
    GarbageCollector::new(s.clone())
        .scan_and_collect()
        .await
        .unwrap();
}

#[tokio::test]
async fn dependent_of_a_deleted_custom_resource_is_collected() {
    let s = Arc::new(MemoryStorage::new());
    widget_crd(&s).await;
    let refs = owner("example.com/v1", "Widget", "w", "gone-uid");
    let cm = object("v1", "ConfigMap", Some("ns"), "c", refs);
    put(&s, "configmaps", Some("ns"), "c", &cm).await;

    collect(&s).await;

    assert!(stored(&s, "configmaps", Some("ns"), "c").await.is_none());
}

#[tokio::test]
async fn custom_resource_of_a_deleted_owner_is_collected() {
    let s = Arc::new(MemoryStorage::new());
    widget_crd(&s).await;
    let refs = owner("v1", "ConfigMap", "gone", "gone-uid");
    let w = object("example.com/v1", "Widget", Some("ns"), "w", refs);
    put(&s, WIDGETS, Some("ns"), "w", &w).await;

    collect(&s).await;

    assert!(stored(&s, WIDGETS, Some("ns"), "w").await.is_none());
}

/// A built-in resource the old fixed list did not name.
#[tokio::test]
async fn role_of_a_deleted_owner_is_collected() {
    let s = Arc::new(MemoryStorage::new());
    let refs = owner("v1", "ConfigMap", "gone", "gone-uid");
    let role = object(
        "rbac.authorization.k8s.io/v1",
        "Role",
        Some("ns"),
        "r",
        refs,
    );
    put(&s, "roles", Some("ns"), "r", &role).await;

    collect(&s).await;

    assert!(stored(&s, "roles", Some("ns"), "r").await.is_none());
}

/// A mirror pod is owned by its Node, which is cluster scoped.
#[tokio::test]
async fn pod_owned_by_an_existing_node_is_kept() {
    let s = Arc::new(MemoryStorage::new());
    let node = object("v1", "Node", None, "n1", Value::Null);
    put(&s, "nodes", None, "n1", &node).await;
    let refs = owner("v1", "Node", "n1", "n1-uid");
    let pod = object("v1", "Pod", Some("kube-system"), "static-n1", refs);
    put(&s, "pods", Some("kube-system"), "static-n1", &pod).await;

    collect(&s).await;

    assert!(stored(&s, "pods", Some("kube-system"), "static-n1")
        .await
        .is_some());
}

/// `isDangling` returns an error, not "dangling", for a namespaced owner of a
/// cluster scoped object (`garbagecollector.go:402-413`).
#[tokio::test]
async fn cluster_scoped_object_with_a_namespaced_owner_is_kept() {
    let s = Arc::new(MemoryStorage::new());
    let refs = owner("v1", "ConfigMap", "c", "c-uid");
    let role = object(
        "rbac.authorization.k8s.io/v1",
        "ClusterRole",
        None,
        "r",
        refs,
    );
    put(&s, "clusterroles", None, "r", &role).await;

    collect(&s).await;

    assert!(stored(&s, "clusterroles", None, "r").await.is_some());
}

/// The collector deletes through the server's deletion lifecycle
/// (`operations.go:51-66`), so a finalizer holds the object.
#[tokio::test]
async fn orphaned_custom_resource_keeps_its_finalizer() {
    let s = Arc::new(MemoryStorage::new());
    widget_crd(&s).await;
    let refs = owner("v1", "ConfigMap", "gone", "gone-uid");
    let mut w = object("example.com/v1", "Widget", Some("ns"), "w", refs);
    w["metadata"]["finalizers"] = json!(["example.com/cleanup"]);
    put(&s, WIDGETS, Some("ns"), "w", &w).await;

    collect(&s).await;

    let w = stored(&s, WIDGETS, Some("ns"), "w").await.expect("kept");
    assert!(w["metadata"]["deletionTimestamp"].is_string());
    assert_eq!(w["metadata"]["finalizers"], json!(["example.com/cleanup"]));
}

/// A custom resource being deleted in the foreground: its dependents are
/// deleted and then the finalizer is removed (`attemptToDeleteItem`,
/// `waitingForDependentsDeletion`, `garbagecollector.go:575-599`).
#[tokio::test]
async fn foreground_deletion_of_a_custom_resource_drains_its_dependents() {
    let s = Arc::new(MemoryStorage::new());
    widget_crd(&s).await;
    let mut w = object("example.com/v1", "Widget", Some("ns"), "w", Value::Null);
    w["metadata"]["finalizers"] = json!(["foregroundDeletion"]);
    w["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z".into();
    put(&s, WIDGETS, Some("ns"), "w", &w).await;
    for name in ["a", "b"] {
        let mut refs = owner("example.com/v1", "Widget", "w", "w-uid");
        refs[0]["blockOwnerDeletion"] = true.into();
        let cm = object("v1", "ConfigMap", Some("ns"), name, refs);
        put(&s, "configmaps", Some("ns"), name, &cm).await;
    }

    collect(&s).await;
    collect(&s).await;

    assert!(stored(&s, "configmaps", Some("ns"), "a").await.is_none());
    assert!(stored(&s, "configmaps", Some("ns"), "b").await.is_none());
    assert!(stored(&s, WIDGETS, Some("ns"), "w").await.is_none());
}

/// With a solid owner as well, the dependent stays and only the reference to
/// the owner waiting for its dependents is removed (`garbagecollector.go:545-574`).
#[tokio::test]
async fn a_dependent_with_a_solid_owner_loses_the_foreground_owner_reference() {
    let s = Arc::new(MemoryStorage::new());
    widget_crd(&s).await;
    let mut w = object("example.com/v1", "Widget", Some("ns"), "w", Value::Null);
    w["metadata"]["finalizers"] = json!(["foregroundDeletion"]);
    w["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z".into();
    put(&s, WIDGETS, Some("ns"), "w", &w).await;
    let solid = object("v1", "ConfigMap", Some("ns"), "solid", Value::Null);
    put(&s, "configmaps", Some("ns"), "solid", &solid).await;
    let refs = json!([
        {"apiVersion": "example.com/v1", "kind": "Widget", "name": "w", "uid": "w-uid"},
        {"apiVersion": "v1", "kind": "ConfigMap", "name": "solid", "uid": "solid-uid"},
    ]);
    let cm = object("v1", "ConfigMap", Some("ns"), "c", refs);
    put(&s, "configmaps", Some("ns"), "c", &cm).await;

    collect(&s).await;

    let c = stored(&s, "configmaps", Some("ns"), "c")
        .await
        .expect("kept");
    assert_eq!(
        c["metadata"]["ownerReferences"],
        owner("v1", "ConfigMap", "solid", "solid-uid")
    );
}

/// A dependent with blocking dependents of its own is deleted in the
/// foreground, so both owners wait for the terminating pod
/// (`garbagecollector.go:575-599`).
#[tokio::test]
async fn foreground_deletion_waits_through_two_levels_for_a_terminating_pod() {
    let s = Arc::new(MemoryStorage::new());
    let mut dep = object("apps/v1", "Deployment", Some("ns"), "d", Value::Null);
    dep["metadata"]["finalizers"] = json!(["foregroundDeletion"]);
    dep["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z".into();
    put(&s, "deployments", Some("ns"), "d", &dep).await;
    let mut refs = owner("apps/v1", "Deployment", "d", "d-uid");
    refs[0]["blockOwnerDeletion"] = true.into();
    let rs = object("apps/v1", "ReplicaSet", Some("ns"), "r", refs);
    put(&s, "replicasets", Some("ns"), "r", &rs).await;
    let mut refs = owner("apps/v1", "ReplicaSet", "r", "r-uid");
    refs[0]["blockOwnerDeletion"] = true.into();
    let mut pod = object("v1", "Pod", Some("ns"), "p", refs);
    pod["spec"] = json!({"nodeName": "n1", "terminationGracePeriodSeconds": 30, "containers": []});
    put(&s, "pods", Some("ns"), "p", &pod).await;

    collect(&s).await;

    let pod = stored(&s, "pods", Some("ns"), "p")
        .await
        .expect("terminating");
    assert!(pod["metadata"]["deletionTimestamp"].is_string());
    assert!(stored(&s, "replicasets", Some("ns"), "r").await.is_some());
    assert!(stored(&s, "deployments", Some("ns"), "d").await.is_some());

    s.delete(&build_key("pods", Some("ns"), "p")).await.unwrap();
    collect(&s).await;
    collect(&s).await;

    assert!(stored(&s, "replicasets", Some("ns"), "r").await.is_none());
    assert!(stored(&s, "deployments", Some("ns"), "d").await.is_none());
}
