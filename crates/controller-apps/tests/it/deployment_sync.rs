//! `sync`, `scale` and `cleanupDeployment` (pkg/controller/deployment/sync.go),
//! driven through a sync of a paused Deployment.

use kubernetes_rs_common::resources::{Deployment, ReplicaSet};
use kubernetes_rs_controller_apps::deployment::DeploymentController;
use kubernetes_rs_storage::{build_key, build_prefix, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

const NEW: &str = "2016-05-20T02:00:00Z";
const OLD: &str = "2016-05-20T01:00:00Z";
const OLDER: &str = "2016-05-20T00:00:00Z";

fn deployment(replicas: i32, surge: i32, paused: bool, extra: serde_json::Value) -> Deployment {
    let mut d = json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "foo", "namespace": "default", "uid": "u1", "generation": 2},
        "spec": {"replicas": replicas, "paused": paused,
                 "selector": {"matchLabels": {"foo": "bar"}},
                 "strategy": {"type": "RollingUpdate",
                              "rollingUpdate": {"maxSurge": surge, "maxUnavailable": 0}},
                 "template": {"metadata": {"labels": {"foo": "bar"}},
                              "spec": {"containers": [{"name": "c", "image": "new"}]}}}
    });
    merge(&mut d, extra);
    serde_json::from_value(d).unwrap()
}

fn merge(into: &mut serde_json::Value, from: serde_json::Value) {
    match (into, from) {
        (serde_json::Value::Object(into), serde_json::Value::Object(from)) => {
            for (k, v) in from {
                merge(into.entry(k).or_insert(serde_json::Value::Null), v);
            }
        }
        (into, from) => *into = from,
    }
}

/// A ReplicaSet of `foo` whose annotations are those of a Deployment of
/// `desired` with `max` pods. `image` "new" matches the Deployment's template.
fn replica_set(
    name: &str,
    image: &str,
    replicas: i32,
    annotated: Option<(i32, i32)>,
    created: &str,
) -> ReplicaSet {
    let mut rs: ReplicaSet = serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "ReplicaSet",
        "metadata": {"name": name, "namespace": "default", "uid": name,
                     "creationTimestamp": created, "labels": {"foo": "bar"},
                     "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                         "name": "foo", "uid": "u1", "controller": true}]},
        "spec": {"replicas": replicas, "selector": {"matchLabels": {"foo": "bar"}},
                 "template": {"metadata": {"labels": {"foo": "bar"}},
                              "spec": {"containers": [{"name": "c", "image": image}]}}},
        "status": {"replicas": replicas, "readyReplicas": replicas,
                   "availableReplicas": replicas}
    }))
    .unwrap();
    if let Some((desired, max)) = annotated {
        rs.metadata.annotations = Some(
            [("desired", desired), ("max", max)]
                .map(|(k, v)| {
                    (
                        format!("deployment.kubernetes.io/{k}-replicas"),
                        v.to_string(),
                    )
                })
                .into(),
        );
    }
    rs
}

async fn sync(deployment: &Deployment, replica_sets: &[ReplicaSet]) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let key = build_key("deployments", Some("default"), "foo");
    storage.create(&key, deployment).await.unwrap();
    for rs in replica_sets {
        let key = build_key("replicasets", Some("default"), &rs.metadata.name);
        storage.create(&key, rs).await.unwrap();
    }
    let stored: Deployment = storage.get(&key).await.unwrap();
    DeploymentController::new(storage.clone(), 5)
        .reconcile_deployment(&stored)
        .await
        .unwrap();
    storage
}

async fn get(storage: &MemoryStorage, name: &str) -> ReplicaSet {
    storage
        .get(&build_key("replicasets", Some("default"), name))
        .await
        .unwrap()
}

async fn names(storage: &MemoryStorage) -> Vec<String> {
    let all: Vec<ReplicaSet> = storage
        .list(&build_prefix("replicasets", Some("default")))
        .await
        .unwrap();
    let mut names: Vec<String> = all.into_iter().map(|rs| rs.metadata.name).collect();
    names.sort();
    names
}

fn annotation(rs: &ReplicaSet, name: &str) -> Option<String> {
    rs.metadata.annotations.as_ref()?.get(name).cloned()
}

/// `TestScale` (sync_test.go).
#[tokio::test]
async fn scaling_a_paused_deployment_follows_upstream_test_scale() {
    struct Case {
        name: &'static str,
        was: (i32, i32),
        now: (i32, i32),
        new: Option<(i32, i32)>,
        old: &'static [(&'static str, i32, i32)],
    }
    // (spec.replicas, maxSurge); ReplicaSets as (before, after).
    let case = |name, was, now, new, old| Case {
        name,
        was,
        now,
        new,
        old,
    };
    let cases = [
        case("10 -> 12", (10, 0), (12, 0), Some((10, 12)), &[][..]),
        case("10 -> 5", (10, 0), (5, 0), Some((10, 5)), &[]),
        case(
            "proportional 5 -> 10",
            (5, 0),
            (10, 0),
            Some((2, 4)),
            &[(OLD, 3, 6)],
        ),
        case(
            "proportional 5 -> 3",
            (5, 0),
            (3, 0),
            Some((2, 1)),
            &[(OLD, 3, 2)],
        ),
        case(
            "proportional 9 -> 4",
            (9, 0),
            (4, 0),
            Some((8, 4)),
            &[(OLD, 1, 0)],
        ),
        case(
            "proportional 7 -> 10",
            (7, 0),
            (10, 0),
            Some((2, 3)),
            &[(OLD, 3, 4), (OLDER, 2, 3)],
        ),
        case(
            "proportional 13 -> 8",
            (13, 0),
            (8, 0),
            Some((2, 1)),
            &[(OLD, 8, 5), (OLDER, 3, 2)],
        ),
        case(
            "leftover 3 -> 4",
            (3, 0),
            (4, 0),
            Some((1, 2)),
            &[(OLD, 1, 1), (OLDER, 1, 1)],
        ),
        case(
            "leftover 3 -> 2",
            (3, 0),
            (2, 0),
            Some((1, 1)),
            &[(OLD, 1, 1), (OLDER, 1, 0)],
        ),
        case(
            "no new rs 4 -> 5",
            (4, 0),
            (5, 0),
            None,
            &[(OLD, 2, 3), (OLDER, 2, 2)],
        ),
        case(
            "6 -> 0",
            (6, 0),
            (0, 0),
            Some((3, 0)),
            &[(OLD, 2, 0), (OLDER, 1, 0)],
        ),
        case(
            "0 -> 6",
            (6, 0),
            (6, 0),
            Some((0, 6)),
            &[(OLD, 0, 0), (OLDER, 0, 0)],
        ),
        case(
            "surge pods",
            (10, 2),
            (20, 2),
            Some((6, 11)),
            &[(OLD, 6, 11)],
        ),
        case(
            "surge and size",
            (10, 3),
            (50, 6),
            Some((5, 22)),
            &[(OLD, 8, 34)],
        ),
        case(
            "size and template",
            (10, 0),
            (14, 0),
            None,
            &[(NEW, 7, 10), (OLD, 3, 4)],
        ),
    ];

    for c in cases {
        let annotated = Some((c.was.0, c.was.0 + c.was.1));
        let mut sets = Vec::new();
        if let Some((before, _)) = c.new {
            sets.push(replica_set("new", "new", before, annotated, NEW));
        }
        for (i, (created, before, _)) in c.old.iter().enumerate() {
            let name = format!("old-{i}");
            let image = format!("img-{i}");
            sets.push(replica_set(&name, &image, *before, annotated, created));
        }
        let storage = sync(&deployment(c.now.0, c.now.1, true, json!({})), &sets).await;

        if let Some((_, after)) = c.new {
            assert_eq!(
                get(&storage, "new").await.spec.replicas,
                after,
                "{}: new",
                c.name
            );
        }
        for (i, (_, _, after)) in c.old.iter().enumerate() {
            let got = get(&storage, &format!("old-{i}")).await.spec.replicas;
            assert_eq!(got, *after, "{}: old-{i}", c.name);
        }
        assert_eq!(names(&storage).await.len(), sets.len(), "{}", c.name);
    }
}

/// `scaleReplicaSet` (sync.go) writes the replica annotations with the size.
#[tokio::test]
async fn scaling_records_the_replica_annotations() {
    let sets = [replica_set("new", "new", 4, Some((4, 5)), NEW)];
    let storage = sync(&deployment(6, 1, true, json!({})), &sets).await;
    let rs = get(&storage, "new").await;
    assert_eq!(rs.spec.replicas, 6);
    assert_eq!(
        annotation(&rs, "deployment.kubernetes.io/desired-replicas").as_deref(),
        Some("6")
    );
    assert_eq!(
        annotation(&rs, "deployment.kubernetes.io/max-replicas").as_deref(),
        Some("7")
    );
}

/// Every scaling of the rollout goes through `scaleReplicaSet` too, or the
/// next sync sees a scaling event that did not happen.
#[tokio::test]
async fn rolling_scale_down_records_the_replica_annotations() {
    let sets = [
        replica_set("new", "new", 4, Some((4, 5)), NEW),
        replica_set("old-0", "img", 1, None, OLD),
    ];
    let storage = sync(&deployment(4, 1, false, json!({})), &sets).await;
    let rs = get(&storage, "old-0").await;
    assert_eq!(rs.spec.replicas, 0);
    assert_eq!(
        annotation(&rs, "deployment.kubernetes.io/desired-replicas").as_deref(),
        Some("4")
    );
}

/// `sync` (sync.go) runs `cleanupDeployment` for a paused Deployment unless a
/// rollback is in flight.
#[tokio::test]
async fn a_paused_deployment_is_cleaned_up_unless_rolling_back() {
    let sets = [
        replica_set("new", "new", 2, Some((2, 2)), NEW),
        replica_set("old-0", "a", 0, None, OLD),
        replica_set("old-1", "b", 0, None, OLDER),
    ];
    let limit = json!({"spec": {"revisionHistoryLimit": 1}});
    let storage = sync(&deployment(2, 0, true, limit.clone()), &sets).await;
    assert_eq!(names(&storage).await, ["new", "old-0"]);

    let mut rollback = limit;
    merge(
        &mut rollback,
        json!({"metadata": {"annotations": {"deprecated.deployment.rollback.to": "1"}}}),
    );
    let storage = sync(&deployment(2, 0, true, rollback), &sets).await;
    assert_eq!(names(&storage).await, ["new", "old-0", "old-1"]);
}

/// `TestDeploymentController_cleanupDeployment` (sync_test.go): only a
/// ReplicaSet that is scaled down, observed and not being deleted goes.
#[tokio::test]
async fn cleanup_keeps_replica_sets_that_still_run_or_are_unobserved() {
    let mut running = replica_set("old-1", "b", 0, None, OLDER);
    running.status.as_mut().unwrap().replicas = 1;
    let mut unobserved = replica_set("old-2", "c", 0, None, OLDER);
    unobserved.metadata.generation = Some(2);
    let mut deleting = replica_set("old-3", "d", 0, None, OLDER);
    deleting.metadata.deletion_timestamp = Some(chrono::Utc::now());
    let sets = [
        replica_set("new", "new", 2, Some((2, 2)), NEW),
        replica_set("old-0", "a", 0, None, OLDER),
        running,
        unobserved,
        deleting,
    ];
    let limit = json!({"spec": {"revisionHistoryLimit": 0}});
    let storage = sync(&deployment(2, 0, true, limit), &sets).await;
    assert_eq!(names(&storage).await, ["new", "old-1", "old-2", "old-3"]);
}

/// `HasRevisionHistoryLimit`: without a limit nothing is cleaned up.
#[tokio::test]
async fn cleanup_keeps_everything_without_a_revision_history_limit() {
    let mut sets = vec![replica_set("new", "new", 2, Some((2, 2)), NEW)];
    for i in 0..11 {
        let name = format!("old-{i:02}");
        sets.push(replica_set(&name, &name, 0, None, OLD));
    }
    let storage = sync(&deployment(2, 0, true, json!({})), &sets).await;
    assert_eq!(names(&storage).await.len(), sets.len());
}

/// `MaxUnavailable` (deployment_util.go): `ResolveFenceposts` rounds it down,
/// so a quarter of 10 lets 2 pods be unavailable, not 3.
#[tokio::test]
async fn a_rolling_update_rounds_max_unavailable_down() {
    let quarters = json!({"spec": {"strategy": {"rollingUpdate":
        {"maxSurge": "25%", "maxUnavailable": "25%"}}}});
    let sets = [
        replica_set("new", "new", 3, Some((10, 13)), NEW),
        replica_set("old-0", "img", 10, Some((10, 13)), OLD),
    ];
    let mut new = sets[0].clone();
    new.status = None;
    let storage = sync(&deployment(10, 0, false, quarters), &[new, sets[1].clone()]).await;
    // 13 pods, 8 must stay, the 3 new ones are not available yet.
    assert_eq!(get(&storage, "old-0").await.spec.replicas, 8);
}
