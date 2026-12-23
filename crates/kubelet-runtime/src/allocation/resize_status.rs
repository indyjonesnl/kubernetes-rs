//! Pod resize condition tracker.
//!
//! Port of `pkg/kubelet/status/status_manager.go` (release-1.35):
//! `podResizeConditions` / `List`, `GetPodResizeConditions`,
//! `SetPodResizePendingCondition`, `SetPodResizeInProgressCondition`,
//! `ClearPodResizePendingCondition`, `ClearPodResizeInProgressCondition`,
//! `IsPodResizeDeferred` / `IsPodResizeInfeasible` and
//! `updatedPodResizeCondition` (:1329-1348) and
//! `BackfillPodResizeConditions` (:371-400).
//!
//! Conditions are stored in memory only; `backfill_pod_resize_conditions`
//! restores them from pod status after a kubelet restart.

use crate::allocation::resize_metrics::{POD_IN_PROGRESS_RESIZES, POD_PENDING_RESIZES};
use std::collections::BTreeMap;
use std::sync::Mutex;

use kubernetes_rs_common::resources::{Pod, PodCondition};

/// `v1.PodResizePending`.
pub const POD_RESIZE_PENDING: &str = "PodResizePending";
/// `v1.PodResizeInProgress`.
pub const POD_RESIZE_IN_PROGRESS: &str = "PodResizeInProgress";

/// Field-wise equality of two conditions, mirroring `apiequality.Semantic`
/// on a `*v1.PodCondition` (all fields, including the times).
pub fn conditions_semantically_equal(a: &PodCondition, b: &PodCondition) -> bool {
    a.condition_type == b.condition_type
        && a.status == b.status
        && a.reason == b.reason
        && a.message == b.message
        && a.last_probe_time == b.last_probe_time
        && a.last_transition_time == b.last_transition_time
        && a.observed_generation == b.observed_generation
}

/// Structural equality over two condition lists (length + element-wise).
pub fn conditions_lists_semantically_equal(a: &[PodCondition], b: &[PodCondition]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| conditions_semantically_equal(x, y))
}

/// `updatedPodResizeCondition` (status_manager.go:1329-1348). The last
/// transition time is reset to now whenever the condition is new or the
/// reason changed; otherwise it is preserved.
pub fn updated_pod_resize_condition(
    condition_type: &str,
    old_condition: Option<&PodCondition>,
    reason: &str,
    message: &str,
    observed_generation: i64,
) -> PodCondition {
    let now = chrono::Utc::now();
    let last_transition_time = match old_condition {
        Some(old) if old.reason.as_deref().unwrap_or("") == reason => {
            old.last_transition_time.unwrap_or(now)
        }
        _ => now,
    };
    PodCondition {
        condition_type: condition_type.to_string(),
        status: "True".to_string(),
        reason: (!reason.is_empty()).then(|| reason.to_string()),
        message: (!message.is_empty()).then(|| message.to_string()),
        last_probe_time: Some(now),
        last_transition_time: Some(last_transition_time),
        observed_generation: Some(observed_generation),
    }
}

/// The per-pod pair of resize conditions, mirroring upstream's
/// `podResizeConditions`.
#[derive(Debug, Clone, Default)]
struct PodResizeConditions {
    pending: Option<PodCondition>,
    in_progress: Option<PodCondition>,
}

impl PodResizeConditions {
    /// `List`: pending then in-progress, nils omitted.
    fn list(&self) -> Vec<PodCondition> {
        let mut out = Vec::new();
        if let Some(c) = &self.pending {
            out.push(c.clone());
        }
        if let Some(c) = &self.in_progress {
            out.push(c.clone());
        }
        out
    }
}

/// The subset of resize-condition state the manager needs. `Set`/`Clear`
/// methods mirror `statusManager`'s exact mutation order, including the
/// in-place time fix-up on the comparison side of the in-progress change flag.
pub trait ResizeConditionManager: Send + Sync {
    /// `GetPodResizeConditions`: pending then in-progress, nils omitted.
    fn get_pod_resize_conditions(&self, uid: &str) -> Vec<PodCondition>;
    /// `SetPodResizePendingCondition`: returns whether the condition's reason
    /// or observedGeneration was modified (or the condition is new).
    fn set_pod_resize_pending_condition(
        &self,
        uid: &str,
        reason: &str,
        message: &str,
        observed_generation: i64,
    ) -> bool;
    /// `SetPodResizeInProgressCondition`: returns the observedGeneration of
    /// the condition and whether it was modified.
    fn set_pod_resize_in_progress_condition(
        &self,
        uid: &str,
        reason: &str,
        message: &str,
        observed_generation: i64,
    ) -> (i64, bool);
    /// `ClearPodResizePendingCondition`.
    fn clear_pod_resize_pending_condition(&self, uid: &str);
    /// `ClearPodResizeInProgressCondition`: returns the cleared generation
    /// and true, or (0, false) when nothing was in progress.
    fn clear_pod_resize_in_progress_condition(&self, uid: &str) -> (i64, bool);
    /// The resize half of `deletePodStatus` (status_manager.go:925-931): drop
    /// the pod's entry and recount. Returns whether it had one.
    fn delete_pod_resize_conditions(&self, uid: &str) -> bool;
    /// `BackfillPodResizeConditions`: restore conditions from pod statuses.
    fn backfill_pod_resize_conditions(&self, pods: &[Pod]);
    /// `IsPodResizeDeferred`.
    fn is_pod_resize_deferred(&self, uid: &str) -> bool;
    /// `IsPodResizeInfeasible`.
    fn is_pod_resize_infeasible(&self, uid: &str) -> bool;
}

/// `recordPendingResizeCount` (status_manager.go:1349-1362).
fn record_pending_resize_count(map: &BTreeMap<String, PodResizeConditions>) {
    POD_PENDING_RESIZES.reset();
    for pending in map.values().filter_map(|c| c.pending.as_ref()) {
        let reason = pending.reason.as_deref().unwrap_or("").to_lowercase();
        POD_PENDING_RESIZES.with_label_values(&[&reason]).inc();
    }
}

/// `recordInProgressResizeCount` (status_manager.go:1365-1373).
fn record_in_progress_resize_count(map: &BTreeMap<String, PodResizeConditions>) {
    let count = map.values().filter(|c| c.in_progress.is_some()).count();
    POD_IN_PROGRESS_RESIZES.set(count as i64);
}

/// In-memory resize condition tracker.
#[derive(Default)]
pub struct InMemoryResizeConditionManager {
    conditions: Mutex<BTreeMap<String, PodResizeConditions>>,
}

impl InMemoryResizeConditionManager {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ResizeConditionManager for InMemoryResizeConditionManager {
    fn get_pod_resize_conditions(&self, uid: &str) -> Vec<PodCondition> {
        self.conditions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(uid)
            .map(|c| c.list())
            .unwrap_or_default()
    }

    fn set_pod_resize_pending_condition(
        &self,
        uid: &str,
        reason: &str,
        message: &str,
        observed_generation: i64,
    ) -> bool {
        let mut map = self.conditions.lock().unwrap_or_else(|e| e.into_inner());
        let old = map.get(uid).cloned().unwrap_or_default();
        let previous = old.pending.clone();
        let new_pending = updated_pod_resize_condition(
            POD_RESIZE_PENDING,
            previous.as_ref(),
            reason,
            message,
            observed_generation,
        );
        map.insert(
            uid.to_string(),
            PodResizeConditions {
                pending: Some(new_pending),
                in_progress: old.in_progress,
            },
        );
        match previous {
            None => {
                record_pending_resize_count(&map);
                true
            }
            Some(prev) => {
                prev.reason.as_deref().unwrap_or("") != reason
                    || prev.observed_generation.unwrap_or(0) != observed_generation
            }
        }
    }

    fn set_pod_resize_in_progress_condition(
        &self,
        uid: &str,
        reason: &str,
        message: &str,
        observed_generation: i64,
    ) -> (i64, bool) {
        let mut map = self.conditions.lock().unwrap_or_else(|e| e.into_inner());
        let old = map.get(uid).cloned().unwrap_or_default();
        let previous = old.in_progress.clone();
        let (mut reason, mut message, mut observed_generation) =
            (reason.to_string(), message.to_string(), observed_generation);
        if let Some(c) = previous.as_ref() {
            // Preserve the old reason and message if they exist.
            if reason.is_empty() && message.is_empty() {
                reason = c.reason.clone().unwrap_or_default();
                message = c.message.clone().unwrap_or_default();
            }
            // The observedGeneration is always preserved. To update it, the
            // caller must clear the existing condition first.
            observed_generation = c.observed_generation.unwrap_or(0);
        }
        let new_in_progress = updated_pod_resize_condition(
            POD_RESIZE_IN_PROGRESS,
            previous.as_ref(),
            &reason,
            &message,
            observed_generation,
        );
        map.insert(
            uid.to_string(),
            PodResizeConditions {
                pending: old.pending,
                in_progress: Some(new_in_progress.clone()),
            },
        );
        match previous {
            None => {
                record_in_progress_resize_count(&map);
                (observed_generation, true)
            }
            Some(mut prev) => {
                // Ignore lastProbeTime when comparing conditions.
                prev.last_probe_time = new_in_progress.last_probe_time;
                prev.last_transition_time = new_in_progress.last_transition_time;
                (
                    observed_generation,
                    !conditions_semantically_equal(&prev, &new_in_progress),
                )
            }
        }
    }

    fn clear_pod_resize_pending_condition(&self, uid: &str) {
        let mut map = self.conditions.lock().unwrap_or_else(|e| e.into_inner());
        let Some(old) = map.get(uid).cloned() else {
            return;
        };
        if old.pending.is_none() {
            return;
        }
        map.insert(
            uid.to_string(),
            PodResizeConditions {
                pending: None,
                in_progress: old.in_progress,
            },
        );
        record_pending_resize_count(&map);
    }

    fn clear_pod_resize_in_progress_condition(&self, uid: &str) -> (i64, bool) {
        let mut map = self.conditions.lock().unwrap_or_else(|e| e.into_inner());
        let Some(old) = map.get(uid).cloned() else {
            return (0, false);
        };
        let Some(c) = old.in_progress else {
            return (0, false);
        };
        let generation = c.observed_generation.unwrap_or(0);
        map.insert(
            uid.to_string(),
            PodResizeConditions {
                pending: old.pending,
                in_progress: None,
            },
        );
        record_in_progress_resize_count(&map);
        (generation, true)
    }

    fn delete_pod_resize_conditions(&self, uid: &str) -> bool {
        let mut map = self.conditions.lock().unwrap_or_else(|e| e.into_inner());
        if map.remove(uid).is_none() {
            return false;
        }
        record_in_progress_resize_count(&map);
        record_pending_resize_count(&map);
        true
    }

    fn backfill_pod_resize_conditions(&self, pods: &[Pod]) {
        let mut map = self.conditions.lock().unwrap_or_else(|e| e.into_inner());
        for pod in pods {
            let Some(status) = pod.status.as_ref() else {
                continue;
            };
            let Some(conditions) = status.conditions.as_ref() else {
                continue;
            };
            for condition in conditions {
                let reason = condition.reason.as_deref().unwrap_or("").to_string();
                let message = condition.message.as_deref().unwrap_or("").to_string();
                let observed_generation = condition.observed_generation.unwrap_or(0);
                match condition.condition_type.as_str() {
                    POD_RESIZE_PENDING => {
                        let new = updated_pod_resize_condition(
                            POD_RESIZE_PENDING,
                            None,
                            &reason,
                            &message,
                            observed_generation,
                        );
                        let uid = pod.metadata.uid.clone();
                        let old = map.get(&uid).cloned().unwrap_or_default();
                        map.insert(
                            uid,
                            PodResizeConditions {
                                pending: Some(new),
                                in_progress: old.in_progress,
                            },
                        );
                    }
                    POD_RESIZE_IN_PROGRESS => {
                        let new = updated_pod_resize_condition(
                            POD_RESIZE_IN_PROGRESS,
                            None,
                            &reason,
                            &message,
                            observed_generation,
                        );
                        let uid = pod.metadata.uid.clone();
                        let old = map.get(&uid).cloned().unwrap_or_default();
                        map.insert(
                            uid,
                            PodResizeConditions {
                                pending: old.pending,
                                in_progress: Some(new),
                            },
                        );
                    }
                    _ => {}
                }
            }
        }
        record_pending_resize_count(&map);
        record_in_progress_resize_count(&map);
    }

    fn is_pod_resize_deferred(&self, uid: &str) -> bool {
        self.conditions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(uid)
            .and_then(|c| c.pending.as_ref())
            .is_some_and(|p| p.reason.as_deref() == Some("Deferred"))
    }

    fn is_pod_resize_infeasible(&self, uid: &str) -> bool {
        self.conditions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(uid)
            .and_then(|c| c.pending.as_ref())
            .is_some_and(|p| p.reason.as_deref() == Some("Infeasible"))
    }
}
