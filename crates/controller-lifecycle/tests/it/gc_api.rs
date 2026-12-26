//! `StorageGcApi`: the garbage collector's metadata client and REST mapper over
//! storage. Upstream: `operations.go` (`apiResource`, `getObject`,
//! `deleteObject`) and `patch.go`.

use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_controller_lifecycle::gc_api::StorageGcApi;
use kubernetes_rs_controller_lifecycle::gc_graph::{
    EventType, Graph, GraphChange, ObjectReference,
};
use kubernetes_rs_controller_lifecycle::gc_workers::{
    ApiError, GcApi, GcError, GcWorkers, PatchType, Preconditions, Propagation, WorkQueueItemAction,
};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::{build_key, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

fn api() -> (Arc<MemoryStorage>, StorageGcApi<MemoryStorage>) {
    let storage = Arc::new(MemoryStorage::new());
    (storage.clone(), StorageGcApi::new(storage))
}

fn cm(ns: &str, name: &str, uid: &str, extra: Value) -> Value {
    let mut v = json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": name, "namespace": ns, "uid": uid},
    });
    if let Some(m) = extra.as_object() {
        for (k, x) in m {
            v["metadata"][k] = x.clone();
        }
    }
    v
}

fn id(api_version: &str, kind: &str, ns: &str, name: &str, uid: &str) -> ObjectReference {
    ObjectReference {
        api_version: api_version.into(),
        kind: kind.into(),
        name: name.into(),
        uid: uid.into(),
        namespace: ns.into(),
    }
}

fn pre(uid: &str, rv: Option<&str>) -> Preconditions {
    Preconditions {
        uid: uid.into(),
        resource_version: rv.map(String::from),
    }
}

async fn seed(s: &MemoryStorage, resource: &str, ns: Option<&str>, name: &str, v: &Value) {
    s.create(&build_key(resource, ns, name), v).await.unwrap();
}

#[tokio::test]
async fn scope_comes_from_the_rest_mapping() {
    let (_, api) = api();
    assert!(api.is_namespaced("v1", "ConfigMap").await.unwrap());
    assert!(api.is_namespaced("apps/v1", "Deployment").await.unwrap());
    assert!(!api.is_namespaced("v1", "Node").await.unwrap());
    assert!(!api
        .is_namespaced("rbac.authorization.k8s.io/v1", "ClusterRole")
        .await
        .unwrap());
}

/// `newRESTMappingError(kind, version)`: an unknown kind is the error the
/// workers branch on, with the group-version in the message.
#[tokio::test]
async fn an_unknown_kind_is_a_rest_mapping_error() {
    let (_, api) = api();
    let err = api
        .is_namespaced("example.com/v1", "Widget")
        .await
        .unwrap_err();
    match err {
        GcError::RestMapping { kind, version } => {
            assert_eq!(kind, "Widget");
            assert_eq!(version, "example.com/v1");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn get_returns_the_object_metadata_and_not_found_maps_to_not_found() {
    let (s, api) = api();
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm("ns", "c", "u1", json!({})),
    )
    .await;
    let m = api.get("v1", "ConfigMap", "ns", "c").await.unwrap();
    assert_eq!(m.uid, "u1");
    assert_eq!(m.name, "c");
    let err = api
        .get("v1", "ConfigMap", "ns", "missing")
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::NotFound(_)), "{err:?}");
}

/// Cluster-scoped kinds are stored without a namespace segment.
#[tokio::test]
async fn cluster_scoped_objects_are_read_without_a_namespace() {
    let (s, api) = api();
    seed(
        &s,
        "nodes",
        None,
        "n1",
        &json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1", "uid": "un"}}),
    )
    .await;
    assert_eq!(api.get("v1", "Node", "", "n1").await.unwrap().uid, "un");
}

#[tokio::test]
async fn background_delete_removes_the_object_when_the_uid_matches() {
    let (s, api) = api();
    let key = build_key("configmaps", Some("ns"), "c");
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm("ns", "c", "u1", json!({})),
    )
    .await;
    api.delete(
        &id("v1", "ConfigMap", "ns", "c", "u1"),
        "ns",
        pre("u1", None),
        Some(Propagation::Background),
    )
    .await
    .unwrap();
    assert!(s.get::<Value>(&key).await.is_err());
}

/// `Preconditions{UID}`: an object recreated under the same name is not deleted.
#[tokio::test]
async fn delete_with_a_stale_uid_is_a_conflict_and_leaves_the_object() {
    let (s, api) = api();
    let key = build_key("configmaps", Some("ns"), "c");
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm("ns", "c", "new-uid", json!({})),
    )
    .await;
    let err = api
        .delete(
            &id("v1", "ConfigMap", "ns", "c", "old-uid"),
            "ns",
            pre("old-uid", None),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::Conflict(_)), "{err:?}");
    assert!(s.get::<Value>(&key).await.is_ok());
}

#[tokio::test]
async fn delete_with_a_stale_resource_version_is_a_conflict() {
    let (s, api) = api();
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm("ns", "c", "u1", json!({})),
    )
    .await;
    let err = api
        .delete(
            &id("v1", "ConfigMap", "ns", "c", "u1"),
            "ns",
            pre("u1", Some("1")),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::Conflict(_)), "{err:?}");
}

#[tokio::test]
async fn delete_of_a_missing_object_is_not_found() {
    let (_, api) = api();
    let err = api
        .delete(
            &id("v1", "ConfigMap", "ns", "gone", "u1"),
            "ns",
            pre("u1", None),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::NotFound(_)), "{err:?}");
}

/// Foreground: the registry holds the object behind `foregroundDeletion` with a
/// `deletionTimestamp`; the collector removes the finalizer after the dependents.
#[tokio::test]
async fn foreground_delete_holds_the_object_behind_the_gc_finalizer() {
    let (s, api) = api();
    let key = build_key("configmaps", Some("ns"), "c");
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm("ns", "c", "u1", json!({})),
    )
    .await;
    api.delete(
        &id("v1", "ConfigMap", "ns", "c", "u1"),
        "ns",
        pre("u1", None),
        Some(Propagation::Foreground),
    )
    .await
    .unwrap();
    let live: Value = s.get(&key).await.unwrap();
    assert_eq!(
        live["metadata"]["finalizers"],
        json!(["foregroundDeletion"])
    );
    assert!(live["metadata"]["deletionTimestamp"].is_string());
}

/// Orphan: keep `orphan`, drop `foregroundDeletion`, stamp `deletionTimestamp`
/// (`deletionFinalizersForGarbageCollection`, `store.go:976-1004`).
#[tokio::test]
async fn orphan_delete_swaps_to_the_orphan_finalizer() {
    let (s, api) = api();
    let key = build_key("configmaps", Some("ns"), "c");
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm(
            "ns",
            "c",
            "u1",
            json!({"finalizers": ["foregroundDeletion", "keep.example.com/f"]}),
        ),
    )
    .await;
    api.delete(
        &id("v1", "ConfigMap", "ns", "c", "u1"),
        "ns",
        pre("u1", None),
        Some(Propagation::Orphan),
    )
    .await
    .unwrap();
    let live: Value = s.get(&key).await.unwrap();
    let fins = live["metadata"]["finalizers"].as_array().unwrap();
    assert!(fins.contains(&json!("orphan")));
    assert!(fins.contains(&json!("keep.example.com/f")));
    assert!(!fins.contains(&json!("foregroundDeletion")));
    assert!(live["metadata"]["deletionTimestamp"].is_string());
}

/// The strategic merge patch the collector sends to drop an owner reference:
/// `$patch: delete` on the entry matched by `uid`.
#[tokio::test]
async fn a_strategic_merge_patch_removes_one_owner_reference() {
    let (s, api) = api();
    let key = build_key("configmaps", Some("ns"), "c");
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm(
            "ns",
            "c",
            "u1",
            json!({"ownerReferences": [
                {"apiVersion": "v1", "kind": "ConfigMap", "name": "a", "uid": "owner-a"},
                {"apiVersion": "v1", "kind": "ConfigMap", "name": "b", "uid": "owner-b"},
            ]}),
        ),
    )
    .await;
    let patch = json!({"metadata": {
        "uid": "u1",
        "ownerReferences": [{"$patch": "delete", "uid": "owner-a"}],
    }});
    let meta = api
        .patch(
            &id("v1", "ConfigMap", "ns", "c", "u1"),
            "ns",
            patch,
            PatchType::StrategicMerge,
        )
        .await
        .unwrap();
    let owners = meta.owner_references.unwrap();
    assert_eq!(owners.len(), 1);
    assert_eq!(owners[0].uid, "owner-b");
    let live: Value = s.get(&key).await.unwrap();
    assert_eq!(
        live["metadata"]["ownerReferences"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

/// The `metadata.uid` in the patch is a precondition.
#[tokio::test]
async fn a_patch_for_another_uid_is_a_conflict() {
    let (s, api) = api();
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm("ns", "c", "u1", json!({})),
    )
    .await;
    let err = api
        .patch(
            &id("v1", "ConfigMap", "ns", "c", "u1"),
            "ns",
            json!({"metadata": {"uid": "someone-else", "labels": {"a": "b"}}}),
            PatchType::StrategicMerge,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::Conflict(_)), "{err:?}");
}

/// JSON merge patch, the fallback upstream uses when strategic merge is
/// unsupported: a null removes a key, other keys are kept.
#[tokio::test]
async fn a_json_merge_patch_unblocks_an_owner_reference() {
    let (s, api) = api();
    let key = build_key("configmaps", Some("ns"), "c");
    seed(
        &s,
        "configmaps",
        Some("ns"),
        "c",
        &cm(
            "ns",
            "c",
            "u1",
            json!({"ownerReferences": [
                {"apiVersion": "v1", "kind": "ConfigMap", "name": "a", "uid": "owner-a",
                 "blockOwnerDeletion": true},
            ]}),
        ),
    )
    .await;
    let patch = json!({"metadata": {"ownerReferences": [
        {"apiVersion": "v1", "kind": "ConfigMap", "name": "a", "uid": "owner-a",
         "blockOwnerDeletion": false},
    ]}});
    api.patch(
        &id("v1", "ConfigMap", "ns", "c", "u1"),
        "ns",
        patch,
        PatchType::Merge,
    )
    .await
    .unwrap();
    let live: Value = s.get(&key).await.unwrap();
    assert_eq!(
        live["metadata"]["ownerReferences"][0]["blockOwnerDeletion"],
        json!(false)
    );
}

fn crd(group: &str, plural: &str, kind: &str, scope: &str) -> Value {
    json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": format!("{plural}.{group}")},
        "spec": {
            "group": group, "scope": scope,
            "names": {"plural": plural, "singular": plural, "kind": kind, "listKind": format!("{kind}List")},
            "versions": [{"name": "v1", "served": true, "storage": true}],
        },
        "status": {"acceptedNames":{"plural": plural, "singular": plural, "kind": kind, "listKind": format!("{kind}List")},"conditions": [{"type": "Established", "status": "True"}]},
    })
}

/// `restMapper.Reset()`: a kind maps once its CRD is established, and its
/// objects are stored under `<group>_<plural>`.
#[tokio::test]
async fn a_custom_kind_maps_after_reset_and_reads_its_group_plural_key() {
    let (s, api) = api();
    assert!(api.is_namespaced("example.com/v1", "Widget").await.is_err());
    seed(
        &s,
        "customresourcedefinitions",
        None,
        "widgets.example.com",
        &crd("example.com", "widgets", "Widget", "Namespaced"),
    )
    .await;
    api.reset().await.unwrap();
    assert!(api.is_namespaced("example.com/v1", "Widget").await.unwrap());
    seed(
        &s,
        "example_com_widgets",
        Some("ns"),
        "w1",
        &json!({"apiVersion": "example.com/v1", "kind": "Widget",
                "metadata": {"name": "w1", "namespace": "ns", "uid": "uw"}}),
    )
    .await;
    assert_eq!(
        api.get("example.com/v1", "Widget", "ns", "w1")
            .await
            .unwrap()
            .uid,
        "uw"
    );
    // A cluster-scoped CRD maps as cluster scoped.
    seed(
        &s,
        "customresourcedefinitions",
        None,
        "gadgets.example.com",
        &crd("example.com", "gadgets", "Gadget", "Cluster"),
    )
    .await;
    api.reset().await.unwrap();
    assert!(!api.is_namespaced("example.com/v1", "Gadget").await.unwrap());
}

fn change(api_version: &str, kind: &str, v: &Value) -> GraphChange {
    GraphChange {
        virtual_event: false,
        event_type: EventType::Add,
        api_version: api_version.into(),
        kind: kind.into(),
        meta: serde_json::from_value::<ObjectMeta>(v["metadata"].clone()).unwrap(),
        old_meta: None,
    }
}

fn owned_by(owner_uid: &str, owner_name: &str) -> Value {
    json!({"ownerReferences": [{
        "apiVersion": "v1", "kind": "ConfigMap", "name": owner_name, "uid": owner_uid,
    }]})
}

/// The workers over this client, end to end: a dependent whose only owner no
/// longer exists is collected (`attemptToDeleteItem` -> `isDangling` -> delete).
#[tokio::test]
async fn the_workers_collect_a_dependent_whose_owner_is_gone() {
    let (s, api) = api();
    let dep = cm("ns", "dep", "dep-uid", owned_by("owner-uid", "owner"));
    seed(&s, "configmaps", Some("ns"), "dep", &dep).await;
    let mut graph = Graph::new();
    graph.process_graph_change(&change("v1", "ConfigMap", &dep));
    let workers = GcWorkers::new(graph, api);

    let action = workers.attempt_to_delete_worker("dep-uid").await;

    assert_eq!(action, WorkQueueItemAction::Forget);
    assert!(
        s.get::<Value>(&build_key("configmaps", Some("ns"), "dep"))
            .await
            .is_err(),
        "the dependent of an absent owner must be deleted"
    );
}

/// And an object whose owner still exists, with the same uid, is left alone.
#[tokio::test]
async fn the_workers_keep_a_dependent_whose_owner_exists() {
    let (s, api) = api();
    let owner = cm("ns", "owner", "owner-uid", json!({}));
    let dep = cm("ns", "dep", "dep-uid", owned_by("owner-uid", "owner"));
    seed(&s, "configmaps", Some("ns"), "owner", &owner).await;
    seed(&s, "configmaps", Some("ns"), "dep", &dep).await;
    let mut graph = Graph::new();
    graph.process_graph_change(&change("v1", "ConfigMap", &owner));
    graph.process_graph_change(&change("v1", "ConfigMap", &dep));
    let workers = GcWorkers::new(graph, api);

    workers.attempt_to_delete_worker("dep-uid").await;

    assert!(s
        .get::<Value>(&build_key("configmaps", Some("ns"), "dep"))
        .await
        .is_ok());
}

/// Delete `resource/ns/name` with `policy` and return what is left of it.
async fn delete_and_read(
    resource: &str,
    kind: &str,
    name: &str,
    object: Value,
    policy: Option<Propagation>,
) -> Option<Value> {
    let (s, api) = api();
    seed(&s, resource, Some("ns"), name, &object).await;
    let api_version = object["apiVersion"].as_str().unwrap_or("v1");
    api.delete(
        &id(api_version, kind, "ns", name, "u1"),
        "ns",
        pre("u1", None),
        policy,
    )
    .await
    .unwrap();
    s.get(&build_key(resource, Some("ns"), name)).await.ok()
}

fn pod(node: Option<&str>, meta: Value) -> Value {
    let mut v = cm("ns", "p", "u1", meta);
    v["kind"] = "Pod".into();
    v["spec"] = json!({"terminationGracePeriodSeconds": 30, "containers": []});
    if let Some(node) = node {
        v["spec"]["nodeName"] = node.into();
    }
    v
}

/// `updateForGracefulDeletionAndFinalizers` (store.go:1031-1128): a finalizer
/// holds the object under every policy.
#[tokio::test]
async fn background_delete_honours_a_custom_finalizer() {
    let object = cm(
        "ns",
        "c",
        "u1",
        json!({"finalizers": ["keep.example.com/f"], "generation": 2}),
    );
    let live = delete_and_read(
        "configmaps",
        "ConfigMap",
        "c",
        object,
        Some(Propagation::Background),
    )
    .await
    .expect("held by its finalizer");
    assert_eq!(
        live["metadata"]["finalizers"],
        json!(["keep.example.com/f"])
    );
    assert!(live["metadata"]["deletionTimestamp"].is_string());
    assert_eq!(live["metadata"]["deletionGracePeriodSeconds"], json!(0));
    assert_eq!(live["metadata"]["generation"], json!(3));
}

/// A GC finalizer the policy does not ask for is dropped, and the object goes.
#[tokio::test]
async fn background_delete_drops_a_gc_finalizer_and_removes_the_object() {
    let object = cm(
        "ns",
        "c",
        "u1",
        json!({"finalizers": ["foregroundDeletion"]}),
    );
    let live = delete_and_read(
        "configmaps",
        "ConfigMap",
        "c",
        object,
        Some(Propagation::Background),
    )
    .await;
    assert!(live.is_none(), "{live:?}");
}

/// `podStrategy.CheckGracefulDelete`: a scheduled pod gets its grace period, an
/// unscheduled one none.
#[tokio::test]
async fn background_delete_of_a_pod_is_graceful() {
    let live = delete_and_read(
        "pods",
        "Pod",
        "p",
        pod(Some("n1"), json!({})),
        Some(Propagation::Background),
    )
    .await
    .expect("the kubelet still has to stop it");
    assert!(live["metadata"]["deletionTimestamp"].is_string());
    assert_eq!(live["metadata"]["deletionGracePeriodSeconds"], json!(30));

    let live = delete_and_read(
        "pods",
        "Pod",
        "p",
        pod(None, json!({})),
        Some(Propagation::Background),
    )
    .await;
    assert!(live.is_none(), "{live:?}");
}

/// A pending graceful deletion keeps its finalizers (store.go:1063-1073).
#[tokio::test]
async fn orphan_delete_leaves_a_terminating_pod_alone() {
    let object = pod(
        Some("n1"),
        json!({
            "finalizers": ["foregroundDeletion"],
            "deletionTimestamp": "2026-01-01T00:00:00Z",
            "deletionGracePeriodSeconds": 30,
        }),
    );
    let live = delete_and_read("pods", "Pod", "p", object, Some(Propagation::Orphan))
        .await
        .unwrap();
    assert_eq!(
        live["metadata"]["finalizers"],
        json!(["foregroundDeletion"])
    );
}

/// Only a graceful strategy has a pending deletion (`rest/delete.go:101-106`),
/// so on any other resource a second DELETE changes the GC finalizers.
#[tokio::test]
async fn orphan_delete_changes_the_policy_of_a_non_graceful_resource() {
    let object = cm(
        "ns",
        "c",
        "u1",
        json!({
            "finalizers": ["foregroundDeletion"],
            "deletionTimestamp": "2026-01-01T00:00:00Z",
            "deletionGracePeriodSeconds": 0,
        }),
    );
    let live = delete_and_read(
        "configmaps",
        "ConfigMap",
        "c",
        object,
        Some(Propagation::Orphan),
    )
    .await
    .unwrap();
    assert_eq!(live["metadata"]["finalizers"], json!(["orphan"]));
    assert_eq!(
        live["metadata"]["deletionTimestamp"],
        json!("2026-01-01T00:00:00Z")
    );
}

/// `deletionFinalizersForGarbageCollection` (store.go:976-1004) rebuilds the
/// list, and leaves it as it is when the set does not change.
#[tokio::test]
async fn orphan_delete_rebuilds_the_finalizer_list() {
    for (before, after) in [
        (
            json!(["orphan", "a/f", "foregroundDeletion", "orphan"]),
            json!(["a/f", "orphan"]),
        ),
        (json!(["orphan", "orphan"]), json!(["orphan", "orphan"])),
    ] {
        let live = delete_and_read(
            "configmaps",
            "ConfigMap",
            "c",
            cm("ns", "c", "u1", json!({ "finalizers": before })),
            Some(Propagation::Orphan),
        )
        .await
        .unwrap();
        assert_eq!(live["metadata"]["finalizers"], after);
    }
}

/// `jobStrategy.DefaultGarbageCollectionPolicy` is `OrphanDependents`.
#[tokio::test]
async fn a_delete_without_a_policy_orphans_a_jobs_pods() {
    let mut job = cm("ns", "j", "u1", json!({}));
    job["apiVersion"] = "batch/v1".into();
    job["kind"] = "Job".into();
    let live = delete_and_read("jobs", "Job", "j", job, None)
        .await
        .unwrap();
    assert_eq!(live["metadata"]["finalizers"], json!(["orphan"]));
}

/// The namespace `REST.Delete` (storage/storage.go:138-256) only starts the
/// termination, and keeps the object while `spec.finalizers` remain.
#[tokio::test]
async fn deleting_a_namespace_starts_its_termination() {
    let (s, api) = api();
    let key = build_key("namespaces", None, "a");
    seed(
        &s,
        "namespaces",
        None,
        "a",
        &json!({"apiVersion": "v1", "kind": "Namespace",
                "metadata": {"name": "a", "uid": "u1"},
                "spec": {"finalizers": ["kubernetes"]}, "status": {"phase": "Active"}}),
    )
    .await;
    for _ in 0..2 {
        api.delete(
            &id("v1", "Namespace", "", "a", "u1"),
            "",
            pre("u1", None),
            Some(Propagation::Background),
        )
        .await
        .unwrap();
        let live: Value = s.get(&key).await.expect("spec.finalizers hold it");
        assert_eq!(live["status"]["phase"], json!("Terminating"));
        assert!(live["metadata"]["deletionTimestamp"].is_string());
    }
}

/// `ShouldDeleteDuringUpdate` (store.go:565-586): the collector's last finalizer
/// removal ends a deletion, so an orphaned owner does not linger.
#[tokio::test]
async fn the_orphan_worker_finishes_the_deletion() {
    let (s, api) = api();
    let key = build_key("configmaps", Some("ns"), "owner");
    let owner = cm("ns", "owner", "u1", json!({}));
    seed(&s, "configmaps", Some("ns"), "owner", &owner).await;
    api.delete(
        &id("v1", "ConfigMap", "ns", "owner", "u1"),
        "ns",
        pre("u1", None),
        Some(Propagation::Orphan),
    )
    .await
    .unwrap();
    let deleting: Value = s.get(&key).await.unwrap();
    let mut graph = Graph::new();
    graph.process_graph_change(&change("v1", "ConfigMap", &deleting));
    let workers = GcWorkers::new(graph, api);

    assert_eq!(
        workers.attempt_to_orphan_worker("u1").await,
        WorkQueueItemAction::Forget
    );
    assert!(s.get::<Value>(&key).await.is_err());
}

/// A custom resource answers a strategic merge patch with 415, which sends the
/// collector to its JSON merge patch (`patch.go:73-88`).
#[tokio::test]
async fn a_strategic_merge_patch_of_a_custom_resource_is_unsupported() {
    let (s, api) = api();
    seed(
        &s,
        "customresourcedefinitions",
        None,
        "widgets.example.com",
        &crd("example.com", "widgets", "Widget", "Namespaced"),
    )
    .await;
    api.reset().await.unwrap();
    let err = api
        .patch(
            &id("example.com/v1", "Widget", "ns", "w1", "uw"),
            "ns",
            json!({"metadata": {"uid": "uw"}}),
            PatchType::StrategicMerge,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::UnsupportedMediaType(_)), "{err:?}");
}

/// A cluster-scoped dependent cannot have a namespaced owner: neither the owner
/// lookup (`garbagecollector.go:420-429`) nor `getObject` on the owner's node
/// (`operations.go:87-92`) reaches the client, which would answer NotFound and
/// have the dependent collected.
#[tokio::test]
async fn a_namespaced_owner_of_a_cluster_scoped_object_is_not_looked_up() {
    let (s, api) = api();
    let mut dep = cm("", "dep", "dep-uid", owned_by("owner-uid", "owner"));
    dep["apiVersion"] = "rbac.authorization.k8s.io/v1".into();
    dep["kind"] = "ClusterRole".into();
    seed(&s, "clusterroles", None, "dep", &dep).await;
    let mut graph = Graph::new();
    graph.process_graph_change(&change("rbac.authorization.k8s.io/v1", "ClusterRole", &dep));
    let workers = GcWorkers::new(graph, api);

    for uid in ["dep-uid", "owner-uid"] {
        assert_eq!(
            workers.attempt_to_delete_item(uid).await,
            Err(GcError::NamespacedOwnerOfClusterScopedObject),
            "{uid}"
        );
    }
    assert!(s
        .get::<Value>(&build_key("clusterroles", None, "dep"))
        .await
        .is_ok());
}
