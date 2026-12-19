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
        "status": {"conditions": [{"type": "Established", "status": "True"}]},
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
