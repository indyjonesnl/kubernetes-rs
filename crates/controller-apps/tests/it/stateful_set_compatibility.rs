//! `pkg/controller/statefulset/stateful_set_compatibility_test.go`, with its
//! `testdata` copied unchanged, plus `setMatchesLatestExistingRevision`
//! (stateful_set_control.go:234-259) on stored revisions that predate a default.

use kubernetes_rs_apiserver_defaults::defaults::apply_statefulset_defaults;
use kubernetes_rs_common::resources::{ControllerRevision, StatefulSet};
use kubernetes_rs_common::types::ResourceRequirements;
use kubernetes_rs_controller_apps::stateful_set_revisions::{
    get_stateful_set_revisions, RevisionEqualityCache, StatefulSetRevisions,
};
use kubernetes_rs_storage::{build_prefix, MemoryStorage, Storage};
use std::sync::Arc;

/// `load`: "apply defaulting just as if it was read from etcd".
fn set(json: &str) -> StatefulSet {
    let mut set: StatefulSet = serde_json::from_str(json).unwrap();
    apply_statefulset_defaults(&mut set);
    set
}

fn revision(json: &str) -> ControllerRevision {
    serde_json::from_str(json).unwrap()
}

const SET_133: &str = include_str!("../testdata/statefulset/compatibility_set_1.33.0.json");
const SET_134: &str = include_str!("../testdata/statefulset/compatibility_set_1.34.0.json");
const REVISION_133: &str =
    include_str!("../testdata/statefulset/compatibility_revision_1.33.0.json");
const REVISION_134: &str =
    include_str!("../testdata/statefulset/compatibility_revision_1.34.0.json");

/// A revision stored before any of the pod template's defaults.
fn undefaulted_revision(image: &str) -> ControllerRevision {
    let mut revision = revision(REVISION_134);
    // Not the name the set's own template hashes to.
    revision.metadata.name = "test-old".to_string();
    revision.data = Some(serde_json::json!({"spec": {"template": {
        "$patch": "replace",
        "metadata": {"annotations": {"test": "value"}, "labels": {"app": "foo"}},
        "spec": {"containers": [{"name": "test", "image": image}]},
    }}}));
    revision
}

async fn revisions_of(
    set: &StatefulSet,
    revisions: &[ControllerRevision],
) -> (StatefulSetRevisions, usize) {
    revisions_with_cache(set, revisions, &RevisionEqualityCache::default()).await
}

async fn revisions_with_cache(
    set: &StatefulSet,
    revisions: &[ControllerRevision],
    cache: &RevisionEqualityCache,
) -> (StatefulSetRevisions, usize) {
    let storage = Arc::new(MemoryStorage::new());
    let got = get_stateful_set_revisions(&storage, set, &mut revisions.to_vec(), cache)
        .await
        .unwrap();
    let created: Vec<ControllerRevision> = storage
        .list(&build_prefix("controllerrevisions", Some("default")))
        .await
        .unwrap();
    (got, created.len())
}

/// `TestStatefulSetCompatibility`: no new revision for a set and revisions
/// written by either release.
#[tokio::test]
async fn test_statefulset_compatibility() {
    for (name, set_json, revisions) in [
        ("1.33 set, 1.33 rev", SET_133, vec![REVISION_133]),
        ("1.34 set, 1.34 rev", SET_134, vec![REVISION_134]),
        (
            "1.34 set, 1.33+1.34 rev",
            SET_134,
            vec![REVISION_133, REVISION_134],
        ),
    ] {
        let revisions: Vec<ControllerRevision> = revisions.into_iter().map(revision).collect();
        let (got, created) = revisions_of(&set(set_json), &revisions).await;
        let latest = serde_json::to_value(revisions.last().unwrap()).unwrap();
        assert_eq!(
            serde_json::to_value(&got.current).unwrap(),
            latest,
            "{name}"
        );
        assert_eq!(serde_json::to_value(&got.update).unwrap(), latest, "{name}");
        assert_eq!(created, 0, "{name}");
    }
}

/// The restored set is defaulted before it is compared
/// (stateful_set_control.go:248).
#[tokio::test]
async fn test_revision_without_defaulted_fields_is_kept() {
    let stored = undefaulted_revision("test");
    let (got, created) = revisions_of(&set(SET_134), std::slice::from_ref(&stored)).await;
    assert_eq!(got.update.metadata.name, stored.metadata.name);
    assert_eq!(got.current.metadata.name, stored.metadata.name);
    assert_eq!(created, 0);

    // A real template change still makes a revision.
    let stored = undefaulted_revision("other");
    let (got, created) = revisions_of(&set(SET_134), std::slice::from_ref(&stored)).await;
    assert_ne!(got.update.metadata.name, stored.metadata.name);
    assert_eq!(got.update.revision, stored.revision + 1);
    assert_eq!(created, 1);
}

/// A match is remembered for the set's uid and generation and the revision's
/// resourceVersion (stateful_set_control.go:239-242, :253-256).
#[tokio::test]
async fn test_revision_equality_is_cached() {
    let cache = RevisionEqualityCache::default();
    let stored = undefaulted_revision("test");
    let mut set = set(SET_134);
    revisions_with_cache(&set, std::slice::from_ref(&stored), &cache).await;

    // No real client changes the template and keeps the generation; doing so
    // shows the comparison is skipped.
    set.spec.template.spec.containers[0].image = "other".to_string();
    let (got, created) = revisions_with_cache(&set, std::slice::from_ref(&stored), &cache).await;
    assert_eq!(got.update.metadata.name, stored.metadata.name);
    assert_eq!(created, 0);

    set.metadata.generation = Some(2);
    let (_, created) = revisions_with_cache(&set, std::slice::from_ref(&stored), &cache).await;
    assert_eq!(created, 1);
}

/// Rolling back to a revision that differs only in unset versus empty container
/// resources renumbers it, as `FindEqualRevisions` does on upstream's encoding,
/// which writes both alike (stateful_set_control.go, `getStatefulSetRevisions`).
#[tokio::test]
async fn test_rollback_ignores_empty_versus_unset_resources() {
    let unset: Option<ResourceRequirements> = None;
    let empty = Some(ResourceRequirements {
        limits: None,
        requests: None,
        claims: None,
    });
    for (stored_resources, proposed_resources) in [(&empty, &unset), (&unset, &empty)] {
        let storage = Arc::new(MemoryStorage::new());
        let cache = RevisionEqualityCache::default();
        let mut set = set(SET_134);
        let image = set.spec.template.spec.containers[0].image.clone();
        let mut revisions = Vec::new();

        set.spec.template.spec.containers[0].resources = stored_resources.clone();
        let first = get_stateful_set_revisions(&storage, &set, &mut revisions, &cache)
            .await
            .unwrap()
            .update;
        revisions.push(first.clone());

        set.spec.template.spec.containers[0].image = "other".to_string();
        let second = get_stateful_set_revisions(&storage, &set, &mut revisions, &cache)
            .await
            .unwrap()
            .update;
        revisions.push(second.clone());

        set.spec.template.spec.containers[0].image = image;
        set.spec.template.spec.containers[0].resources = proposed_resources.clone();
        let rolled_back = get_stateful_set_revisions(&storage, &set, &mut revisions, &cache)
            .await
            .unwrap()
            .update;

        assert_eq!(rolled_back.metadata.name, first.metadata.name);
        assert_eq!(rolled_back.revision, second.revision + 1);
        assert_eq!(rolled_back.data, first.data);
        let stored: Vec<ControllerRevision> = storage
            .list(&build_prefix("controllerrevisions", Some("default")))
            .await
            .unwrap();
        assert_eq!(stored.len(), 2);
    }
}
