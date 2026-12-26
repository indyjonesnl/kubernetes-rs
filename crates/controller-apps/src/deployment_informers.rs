//! The Deployment controller's ReplicaSet and Pod event handlers, and the
//! progress-deadline requeue: what wakes a Deployment upstream
//! (pkg/controller/deployment/deployment_controller.go and progress.go).

use crate::controller_ref_manager::get_controller_of;
use crate::deployment::DeploymentController;
use crate::deployment_util::{
    deployment_complete, get_deployment_condition, has_progress_deadline, TIMED_OUT_REASON,
};
use chrono::Utc;
use kubernetes_rs_common::resources::{Deployment, DeploymentStatus, Pod, ReplicaSet};
use kubernetes_rs_common::types::{label_selector_as_selector, OwnerReference};
use kubernetes_rs_storage::{build_key, build_prefix, Storage, WatchEvent};
use std::collections::HashMap;
use std::time::Duration;

/// What `updateReplicaSet` reads from the old object. A storage event carries
/// only the new one, so it is remembered here.
#[derive(Clone, PartialEq)]
pub(crate) struct ReplicaSetSeen {
    controller: Option<OwnerReference>,
    labels: Option<HashMap<String, String>>,
}

/// The informer store's old ReplicaSets, by storage key.
pub(crate) type ReplicaSetCache = HashMap<String, ReplicaSetSeen>;

impl ReplicaSetSeen {
    pub(crate) fn of(rs: &ReplicaSet) -> Self {
        Self {
            controller: get_controller_of(&rs.metadata).cloned(),
            labels: rs.metadata.labels.clone(),
        }
    }
}

fn queue_key(deployment: &Deployment) -> String {
    format!(
        "deployments/{}/{}",
        deployment.metadata.namespace.as_deref().unwrap_or(""),
        deployment.metadata.name
    )
}

impl<S: Storage + 'static> DeploymentController<S> {
    /// `addReplicaSet`, `updateReplicaSet` and `deleteReplicaSet`: the queue
    /// keys a ReplicaSet event wakes.
    pub(crate) async fn replicaset_event_keys(
        &self,
        cache: &mut ReplicaSetCache,
        event: &WatchEvent,
    ) -> Vec<String> {
        let (storage_key, value) = match event {
            WatchEvent::Added(k, v) | WatchEvent::Modified(k, v) | WatchEvent::Deleted(k, v) => {
                (k, v)
            }
        };
        let Ok(rs) = serde_json::from_str::<ReplicaSet>(value) else {
            return Vec::new();
        };
        let namespace = rs.metadata.namespace.as_deref().unwrap_or("default");
        let cur = ReplicaSetSeen::of(&rs);
        // `addReplicaSet` has no old object: the initial list may already hold
        // the one being added.
        let old = match event {
            WatchEvent::Added(..) => {
                cache.insert(storage_key.clone(), cur.clone());
                None
            }
            WatchEvent::Modified(..) => cache.insert(storage_key.clone(), cur.clone()),
            WatchEvent::Deleted(..) => {
                cache.remove(storage_key);
                None
            }
        };
        // `addReplicaSet`: one already pending deletion is a delete.
        let deleted = matches!(event, WatchEvent::Deleted(..))
            || (matches!(event, WatchEvent::Added(..)) && rs.metadata.deletion_timestamp.is_some());

        let mut keys = Vec::new();
        // "The ControllerRef was changed. Sync the old controller, if any."
        if let Some(old_ref) = old.as_ref().and_then(|o| o.controller.as_ref()) {
            if cur.controller.as_ref() != Some(old_ref) {
                keys.extend(self.resolve_deployment_ref(namespace, old_ref).await);
            }
        }
        // "If it has a ControllerRef, that's all that matters."
        if let Some(controller_ref) = &cur.controller {
            keys.extend(self.resolve_deployment_ref(namespace, controller_ref).await);
            return keys;
        }
        // "No controller should care about orphans being deleted." An updated
        // orphan matters only when its labels or ControllerRef changed.
        if deleted || old.is_some_and(|o| o == cur) {
            return keys;
        }
        keys.extend(self.deployment_keys_for_orphan(namespace, &rs).await);
        keys
    }

    /// `resolveControllerRef`: Kind, then Get by name, then UID.
    async fn resolve_controller(
        &self,
        namespace: &str,
        controller_ref: &OwnerReference,
    ) -> Option<Deployment> {
        if controller_ref.kind != "Deployment" {
            return None;
        }
        let deployment: Deployment = self
            .storage
            .get(&build_key(
                "deployments",
                Some(namespace),
                &controller_ref.name,
            ))
            .await
            .ok()?;
        (deployment.metadata.uid == controller_ref.uid).then_some(deployment)
    }

    async fn resolve_deployment_ref(
        &self,
        namespace: &str,
        controller_ref: &OwnerReference,
    ) -> Option<String> {
        let deployment = self.resolve_controller(namespace, controller_ref).await?;
        Some(queue_key(&deployment))
    }

    /// `getDeploymentsForReplicaSet` (util.GetDeploymentsForReplicaSet): the
    /// Deployments that may adopt an orphan. An empty selector matches nothing.
    async fn deployment_keys_for_orphan(&self, namespace: &str, rs: &ReplicaSet) -> Vec<String> {
        if rs.metadata.labels.as_ref().is_none_or(HashMap::is_empty) {
            return Vec::new();
        }
        let deployments: Vec<Deployment> = self
            .storage
            .list(&build_prefix("deployments", Some(namespace)))
            .await
            .unwrap_or_default();
        deployments
            .iter()
            .filter(|d| {
                label_selector_as_selector(d.spec.selector.as_ref()).is_ok_and(|selector| {
                    !selector.is_everything() && selector.matches(rs.metadata.labels.as_ref())
                })
            })
            .map(queue_key)
            .collect()
    }

    /// `deletePod`: "will enqueue a Recreate Deployment once all of its pods
    /// have stopped running."
    pub(crate) async fn deleted_pod_key(&self, event: &WatchEvent) -> Option<String> {
        let WatchEvent::Deleted(_, value) = event else {
            return None;
        };
        let pod: Pod = serde_json::from_str(value).ok()?;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        // `getDeploymentForPod`: pod -> ReplicaSet -> Deployment, by UID.
        let pod_ref = get_controller_of(&pod.metadata)?;
        if pod_ref.kind != "ReplicaSet" {
            return None;
        }
        let rs: ReplicaSet = self
            .storage
            .get(&build_key("replicasets", Some(namespace), &pod_ref.name))
            .await
            .ok()?;
        if rs.metadata.uid != pod_ref.uid {
            return None;
        }
        let deployment = self
            .resolve_controller(namespace, get_controller_of(&rs.metadata)?)
            .await?;
        if deployment
            .spec
            .strategy
            .as_ref()
            .is_none_or(|s| s.strategy_type != "Recreate")
        {
            return None;
        }
        // "Sync if this Deployment now has no more Pods."
        let replicasets = self.list_owned_replicasets(&deployment).await.ok()?;
        let selector = label_selector_as_selector(deployment.spec.selector.as_ref()).ok()?;
        let pods: Vec<Pod> = self
            .storage
            .list(&build_prefix("pods", Some(namespace)))
            .await
            .ok()?;
        let has_pods = pods.iter().any(|p| {
            selector.matches(p.metadata.labels.as_ref())
                && get_controller_of(&p.metadata)
                    .is_some_and(|r| replicasets.iter().any(|rs| rs.metadata.uid == r.uid))
        });
        (!has_pods).then(|| queue_key(&deployment))
    }

    /// `requeueStuckDeployment` (progress.go): nothing wakes a Deployment that
    /// makes no progress, so queue a check for its deadline.
    pub(crate) async fn requeue_stuck_deployment(
        &self,
        deployment: &Deployment,
        new_status: &DeploymentStatus,
    ) {
        match time_until_progress_check(deployment, new_status) {
            None => {}
            // "Make it ratelimited so we stay on the safe side."
            Some(after) if after < Duration::from_secs(1) => {
                self.queue.requeue_rate_limited(queue_key(deployment)).await;
            }
            // "Add a second to avoid milliseconds skew in AddAfter."
            Some(after) => {
                self.queue
                    .add_after(queue_key(deployment), after + Duration::from_secs(1))
                    .await;
            }
        }
    }
}

/// The delay `requeueStuckDeployment` computes; `None` when no check is needed,
/// zero when the deadline has passed.
fn time_until_progress_check(
    deployment: &Deployment,
    new_status: &DeploymentStatus,
) -> Option<Duration> {
    if !has_progress_deadline(deployment) {
        return None;
    }
    let current = get_deployment_condition(deployment.status.as_ref()?, "Progressing")?;
    if deployment_complete(deployment, new_status)
        || current.reason.as_deref() == Some(TIMED_OUT_REASON)
    {
        return None;
    }
    let deadline = deployment.spec.progress_deadline_seconds?;
    // A missing time is Go's zero time: long ago.
    let Some(updated) = current.last_update_time else {
        return Some(Duration::ZERO);
    };
    let after = updated + chrono::Duration::seconds(deadline.into()) - Utc::now();
    Some(after.to_std().unwrap_or(Duration::ZERO))
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_storage::MemoryStorage;
    use serde_json::{json, Value};
    use std::sync::Arc;

    fn deployment(strategy: &str) -> Value {
        json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "foo", "namespace": "ns", "uid": "d-uid", "generation": 1},
            "spec": {
                "replicas": 1,
                "strategy": {"type": strategy},
                "selector": {"matchLabels": {"foo": "bar"}},
                "template": {"metadata": {"labels": {"foo": "bar"}},
                             "spec": {"containers": [{"name": "c", "image": "img"}]}}
            }
        })
    }

    fn owner(kind: &str, name: &str, uid: &str) -> Value {
        json!({"apiVersion": "apps/v1", "kind": kind, "name": name, "uid": uid,
               "controller": true})
    }

    fn replicaset(name: &str, owners: Value, labels: Value) -> Value {
        json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": name, "namespace": "ns", "uid": format!("{name}-uid"),
                         "labels": labels, "ownerReferences": owners},
            "spec": {"replicas": 0, "selector": {"matchLabels": {"foo": "bar"}},
                     "template": {"metadata": {"labels": {"foo": "bar"}},
                                  "spec": {"containers": [{"name": "c", "image": "img"}]}}}
        })
    }

    fn pod(name: &str, rs: &str) -> Value {
        json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "ns", "labels": {"foo": "bar"},
                         "ownerReferences": [owner("ReplicaSet", rs, &format!("{rs}-uid"))]},
            "spec": {"containers": [{"name": "c", "image": "img"}]}
        })
    }

    async fn controller(
        objects: &[(&str, Value)],
    ) -> (Arc<MemoryStorage>, DeploymentController<MemoryStorage>) {
        let storage = Arc::new(MemoryStorage::new());
        for (resource, object) in objects {
            let name = object["metadata"]["name"].as_str().unwrap();
            let key = build_key(resource, Some("ns"), name);
            let _: Value = storage.create(&key, object).await.unwrap();
        }
        (storage.clone(), DeploymentController::new(storage, 10))
    }

    fn deleted(object: &Value) -> WatchEvent {
        WatchEvent::Deleted("k".into(), object.to_string())
    }

    /// `TestPodDeletionEnqueuesRecreateDeployment` and its partial-ownership
    /// forms (deployment_controller_test.go).
    #[tokio::test]
    async fn last_deleted_pod_enqueues_a_recreate_deployment() {
        let owned = json!([owner("Deployment", "foo", "d-uid")]);
        let (_, c) = controller(&[
            ("deployments", deployment("Recreate")),
            (
                "replicasets",
                replicaset("foo-1", owned, json!({"foo": "bar"})),
            ),
        ])
        .await;
        let key = c.deleted_pod_key(&deleted(&pod("p1", "foo-1"))).await;
        assert_eq!(key.as_deref(), Some("deployments/ns/foo"));
    }

    /// `TestPodDeletionDoesntEnqueueRecreateDeployment`, and a RollingUpdate
    /// Deployment is never woken by a pod.
    #[tokio::test]
    async fn deleted_pod_is_ignored_while_pods_remain() {
        let owned = json!([owner("Deployment", "foo", "d-uid")]);
        for (strategy, remaining) in [("Recreate", true), ("RollingUpdate", false)] {
            let mut objects = vec![
                ("deployments", deployment(strategy)),
                (
                    "replicasets",
                    replicaset("foo-1", owned.clone(), json!({"foo": "bar"})),
                ),
            ];
            if remaining {
                objects.push(("pods", pod("p2", "foo-1")));
            }
            let (_, c) = controller(&objects).await;
            let key = c.deleted_pod_key(&deleted(&pod("p1", "foo-1"))).await;
            assert_eq!(key, None, "{strategy}");
        }
    }

    /// `TestAddReplicaSetOrphan`, `TestUpdateReplicaSetOrphanWithNewLabels`,
    /// `TestUpdateReplicaSetChangeControllerRef`, `TestUpdateReplicaSetRelease`
    /// and `TestDeleteReplicaSetOrphan`.
    #[tokio::test]
    async fn replicaset_events_wake_the_deployments_upstream_wakes() {
        let (_, c) = controller(&[("deployments", deployment("RollingUpdate"))]).await;
        let mut cache = ReplicaSetCache::new();
        let matching = json!({"foo": "bar"});
        let owned = json!([owner("Deployment", "foo", "d-uid")]);
        let added = |rs: &Value| WatchEvent::Added("k".into(), rs.to_string());
        let modified = |rs: &Value| WatchEvent::Modified("k".into(), rs.to_string());
        let foo = vec!["deployments/ns/foo".to_string()];
        let none = Vec::<String>::new();

        let other = replicaset("rs", Value::Null, json!({"foo": "other"}));
        assert_eq!(
            c.replicaset_event_keys(&mut cache, &added(&other)).await,
            none
        );
        let orphan = replicaset("rs", Value::Null, matching.clone());
        assert_eq!(
            c.replicaset_event_keys(&mut cache, &modified(&orphan))
                .await,
            foo
        );
        // Nothing changed.
        assert_eq!(
            c.replicaset_event_keys(&mut cache, &modified(&orphan))
                .await,
            none
        );
        assert_eq!(
            c.replicaset_event_keys(&mut cache, &deleted(&orphan)).await,
            none
        );
        assert_eq!(
            c.replicaset_event_keys(&mut cache, &added(&orphan)).await,
            foo
        );

        let adopted = replicaset("rs", owned.clone(), matching.clone());
        assert_eq!(
            c.replicaset_event_keys(&mut cache, &modified(&adopted))
                .await,
            foo
        );
        // Released: the old controller, then the orphan's matches.
        let released = c
            .replicaset_event_keys(&mut cache, &modified(&orphan))
            .await;
        assert_eq!(released, [foo.clone(), foo.clone()].concat());

        // An add wakes even when the initial list already cached the object.
        assert_eq!(
            c.replicaset_event_keys(&mut cache, &added(&orphan)).await,
            foo
        );

        // A ControllerRef with another UID resolves to nothing.
        let stale = json!([owner("Deployment", "foo", "gone")]);
        let stale = replicaset("rs2", stale, matching);
        assert_eq!(
            c.replicaset_event_keys(&mut ReplicaSetCache::new(), &added(&stale))
                .await,
            none
        );
    }

    /// `TestRequeueStuckDeployment` (progress_test.go).
    #[test]
    fn requeue_stuck_deployment_delay() {
        let at = |age: i64, reason: &str, deadline: Option<i32>, available: i32| {
            let mut d = deployment("RollingUpdate");
            d["spec"]["replicas"] = json!(3);
            d["spec"]["progressDeadlineSeconds"] = json!(deadline);
            d["status"] = json!({"conditions": [{
                "type": "Progressing", "status": "True", "reason": reason,
                "lastUpdateTime": Utc::now() - chrono::Duration::seconds(age)}]});
            let new_status: DeploymentStatus = serde_json::from_value(json!({
                "observedGeneration": 1, "replicas": 3, "updatedReplicas": 3,
                "availableReplicas": available}))
            .unwrap();
            let d: Deployment = serde_json::from_value(d).unwrap();
            time_until_progress_check(&d, &new_status).map(|t| t.as_secs_f64().round() as u64)
        };
        assert_eq!(at(0, "", None, 2), None);
        assert_eq!(at(0, "", Some(i32::MAX), 2), None);
        assert_eq!(at(0, "", Some(60), 3), None, "complete");
        assert_eq!(at(0, TIMED_OUT_REASON, Some(60), 0), None);
        assert_eq!(at(30, "", Some(60), 1), Some(30));
        assert_eq!(at(59, "", Some(60), 1), Some(1));
        assert_eq!(at(90, "", Some(60), 1), Some(0));
    }
}
