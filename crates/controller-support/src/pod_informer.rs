//! The part of a shared pod informer that the ReplicaSet and
//! ReplicationController event handlers depend on: telling an *add* from an
//! *update*, and noticing adds and deletes that happened while the watch was
//! down.
//!
//! Upstream's `ReplicaSetController` never lowers its own expectations. The
//! informer's handlers do, one event at a time
//! (`pkg/controller/replicaset/replica_set.go:addPod :418-455`,
//! `updatePod :458-529`, `deletePod :533-570`), and the informer decides which
//! handler runs by consulting its indexer: an object it already holds is an
//! update (`OnUpdate`), a new one is an add (`OnAdd`)
//! (`staging/src/k8s.io/client-go/tools/cache/controller.go:581-607`,
//! `processDeltas`: `case Sync, Replaced, Added, Updated` calls `OnUpdate` if
//! `clientState.Get` finds the object, else `OnAdd`). When a watch drops, the reflector re-lists and
//! `DeltaFIFO.Replace` turns the difference into adds for pods that appeared
//! and `DeletedFinalStateUnknown` deletes for pods that vanished
//! (`delta_fifo.go:555`, `Replace`), so no creation or deletion is lost to the
//! expectations.
//!
//! kubernetes-rs' controllers consume a raw storage watch with no indexer, so
//! this cache is that indexer, restricted to what the handlers read: per pod,
//! its controller reference (`metav1.GetControllerOf`), a digest of its labels
//! and its resourceVersion. The three handlers themselves are
//! [`PodInformerCache::on_event`] and [`PodInformerCache::replace`], which
//! decide *what* to do; [`apply_pod_observation`] does it against a
//! controller, the part that differs between the ReplicaSet and the
//! ReplicationController (`resolveControllerRef`, `getPodReplicaSets`).

use crate::controller_utils::is_pod_ready;
use crate::job_tracking::has_job_tracking_finalizer;
use futures::StreamExt;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_storage::{build_prefix, Storage, WatchEvent, WorkQueue};
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tracing::{error, warn};

/// `metav1.OwnerReference`, restricted to what `resolveControllerRef` reads
/// (replica_set.go:305-321): the kind, the name to look the controller up by,
/// and the UID that must still match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControllerRef {
    pub kind: String,
    pub name: String,
    pub uid: String,
}

/// One thing a handler does for a pod event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PodEffect {
    /// `addPod` of a controlled live pod: resolve the controller, then
    /// `expectations.CreationObserved` and enqueue it (replica_set.go:426-440).
    ObserveCreation(ControllerRef),
    /// `deletePod` of a controlled pod: resolve the controller, then
    /// `expectations.DeletionObserved(key, PodKey(pod))` and enqueue it
    /// (replica_set.go:533-570).
    ObserveDeletion(ControllerRef),
    /// `enqueueRS` of the controller the reference resolves to
    /// (`updatePod`, :484-514).
    Enqueue(ControllerRef),
    /// `enqueueRSAfter(rs, MinReadySeconds)` of the controller the reference
    /// resolves to, when it has `minReadySeconds > 0`: the pod just became
    /// Ready, so availability is re-checked once `minReadySeconds` have
    /// passed (`updatePod`, :493-515).
    EnqueueAfterMinReady(ControllerRef),
    /// `getPodReplicaSets(pod)` then `enqueueRS` for each: an orphan was
    /// added, or changed, and the controllers that could adopt it are synced
    /// (:441-453, :517-528). Carries the pod's labels.
    EnqueueMatching(HashMap<String, String>),
    /// The Job controller's `deletePod` for a pod it controls
    /// (`job_controller.go:434-488`): unlike `ObserveDeletion` it depends on
    /// whether the Job is finished and on the pod's tracking finalizer. Only
    /// produced for a pod whose controller is a `Job`.
    ObserveTrackedDeletion {
        controller: ControllerRef,
        uid: String,
        has_finalizer: bool,
        /// `deletePod(..., final)`: the pod is gone, not just terminating.
        final_delete: bool,
    },
    /// `finalizerExpectations.finalizerRemovalObserved(key, curPod.UID)` for
    /// the Job the reference resolves to (`updatePod`, :381-387, :408-413).
    /// Only produced for a pod whose controller is a `Job` and whose
    /// tracking finalizer is gone.
    ObserveFinalizerRemoval {
        controller: ControllerRef,
        uid: String,
    },
    /// `enqueueOrphanPod(pod, false)`: a pod without a controller still holds
    /// the Job tracking finalizer (:344-347, :417-420, :458-462).
    ReleaseOrphan,
    /// `recordFinishedPodWithTrackingFinalizer` (tracking_utils.go:135-148):
    /// a finished pod holding the Job tracking finalizer appeared (`added`) or
    /// stopped being one, whoever owns it.
    FinishedTrackedPod { added: bool },
}

/// What a pod event means for the controllers' expectations and queue: the
/// effects, in the order the handler performs them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodObservation {
    pub pod_key: String,
    pub effects: Vec<PodEffect>,
}

/// What the informer's indexer holds about one pod.
#[derive(Debug)]
struct KnownPod {
    /// `metav1.GetControllerOf(pod)`.
    controller: Option<ControllerRef>,
    /// Digest of `pod.Labels`, for `labelChanged` (:467).
    labels: u64,
    /// Digest of `pod.ResourceVersion`, for the "periodic resync" guard
    /// (:459-463). `None` when the pod carries none.
    resource_version: Option<u64>,
    /// `podutil.IsPodReady(pod)`, for the Ready-transition check (:509).
    ready: bool,
    /// `pod.DeletionTimestamp != nil`, for replaying `addPod`'s
    /// "already pending deletion" branch to a handler added later.
    terminating: bool,
    /// `pod.UID` (`finalizerRemovalObserved` is keyed by it).
    uid: String,
    /// `hasJobTrackingFinalizer(pod)`.
    tracking_finalizer: bool,
    /// `isFinishedPodWithTrackingFinalizer(pod)`.
    finished_tracked: bool,
}

/// Pod key ("namespace/name") to what the handlers read of it.
#[derive(Debug, Default)]
pub struct PodInformerCache {
    known: Mutex<HashMap<String, KnownPod>>,
}

fn digest<T: Hash + ?Sized>(value: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn labels_digest(labels: Option<&HashMap<String, String>>) -> u64 {
    let mut pairs: Vec<(&String, &String)> = labels.into_iter().flatten().collect();
    pairs.sort();
    digest(&pairs)
}

/// `metav1.GetControllerOf`: the first owner reference with `controller: true`
/// (`apimachinery/pkg/apis/meta/v1/controller_ref.go`).
fn controller_of(pod: &Pod) -> Option<ControllerRef> {
    pod.metadata
        .owner_references
        .iter()
        .flatten()
        .find(|r| r.controller == Some(true))
        .map(|r| ControllerRef {
            kind: r.kind.clone(),
            name: r.name.clone(),
            uid: r.uid.clone(),
        })
}

fn known_of(pod: &Pod) -> KnownPod {
    KnownPod {
        controller: controller_of(pod),
        labels: labels_digest(pod.metadata.labels.as_ref()),
        resource_version: pod.metadata.resource_version.as_deref().map(digest),
        ready: is_pod_ready(pod),
        terminating: pod.metadata.deletion_timestamp.is_some(),
        uid: pod.metadata.uid.clone(),
        tracking_finalizer: has_job_tracking_finalizer(pod),
        finished_tracked: is_finished_tracked(pod),
    }
}

/// `isFinishedPodWithTrackingFinalizer` (tracking_utils.go:150-155).
fn is_finished_tracked(pod: &Pod) -> bool {
    matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_ref()),
        Some(Phase::Failed | Phase::Succeeded)
    ) && has_job_tracking_finalizer(pod)
}

/// "namespace/name" from a storage key `[/]registry/pods/<ns>/<name>` or
/// `pods/<ns>/<name>`.
pub fn pod_key_from_storage_key(storage_key: &str) -> Option<String> {
    let parts: Vec<&str> = storage_key.trim_start_matches('/').split('/').collect();
    let pods = parts.iter().position(|p| *p == "pods")?;
    match (parts.get(pods + 1), parts.get(pods + 2)) {
        (Some(ns), Some(name)) => Some(format!("{ns}/{name}")),
        _ => None,
    }
}

/// `deletePod` for a pod (replica_set.go:533-570): no controller reference,
/// nothing ("No controller should care about orphans being deleted").
///
/// The Job controller's `deletePod` (job_controller.go:434-488) differs: an
/// orphan still holding the tracking finalizer is released ("But this pod
/// might have belonged to a Job and the GC removed the reference"), and the
/// observation depends on the pod's finalizer and on whether the delete is
/// final, so a pod controlled by a `Job` gets its own effect.
fn delete_pod(
    controller: Option<ControllerRef>,
    uid: &str,
    has_finalizer: bool,
    final_delete: bool,
) -> Option<PodEffect> {
    match controller {
        None => has_finalizer.then_some(PodEffect::ReleaseOrphan),
        Some(controller) if controller.kind == "Job" => Some(PodEffect::ObserveTrackedDeletion {
            controller,
            uid: uid.to_string(),
            has_finalizer,
            final_delete,
        }),
        Some(controller) => Some(PodEffect::ObserveDeletion(controller)),
    }
}

impl PodInformerCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// The informer's handler for a pod that is present: `OnAdd` when the
    /// indexer did not hold it, `OnUpdate` when it did. Updates `known`.
    fn handle_present(
        known: &mut HashMap<String, KnownPod>,
        pod_key: &str,
        pod: &Pod,
    ) -> Vec<PodEffect> {
        let cur = known_of(pod);
        let old = known.insert(pod_key.to_string(), known_of(pod));
        let mut effects = Vec::new();

        // `addPod` and `updatePod` record this before anything else
        // (job_controller.go:321, :364).
        if cur.finished_tracked != old.as_ref().is_some_and(|o| o.finished_tracked) {
            effects.push(PodEffect::FinishedTrackedPod {
                added: cur.finished_tracked,
            });
        }

        let Some(old) = old else {
            // `addPod` (:418-455).
            if pod.metadata.deletion_timestamp.is_some() {
                // "is already pending deletion. Prevent the pod from being a
                // creation observation" (:418-422).
                effects.extend(delete_pod(
                    cur.controller,
                    &cur.uid,
                    cur.tracking_finalizer,
                    false,
                ));
            } else if let Some(controller) = cur.controller {
                // "If it has a ControllerRef, that's all that matters."
                effects.push(PodEffect::ObserveCreation(controller));
            } else {
                // "Otherwise, it's an orphan. Get a list of all matching
                // ReplicaSets and sync them to see if anyone wants to adopt
                // it. DO NOT observe creation because no controller should be
                // waiting for an orphan."
                // The Job controller first "Clean[s] the finalizer"
                // (job_controller.go:344-347).
                if cur.tracking_finalizer {
                    effects.push(PodEffect::ReleaseOrphan);
                }
                effects.push(PodEffect::EnqueueMatching(
                    pod.metadata.labels.clone().unwrap_or_default(),
                ));
            }
            return effects;
        };

        // `updatePod` (:458-529).
        if cur.resource_version.is_some() && cur.resource_version == old.resource_version {
            // "Periodic resync will send update events for all known pods.
            // Two different versions of the same pod will always have
            // different RVs."
            return effects;
        }
        let label_changed = cur.labels != old.labels;
        if pod.metadata.deletion_timestamp.is_some() {
            // A graceful delete first MODIFIES the pod; the controller must
            // not wait for the kubelet's final delete (:468-480).
            effects.extend(delete_pod(
                cur.controller,
                &cur.uid,
                cur.tracking_finalizer,
                false,
            ));
            // The ReplicaSet's `updatePod` also observes the old controller
            // when the labels changed (:468-480); the Job's does not
            // (job_controller.go:370-377).
            if label_changed && old.controller.as_ref().is_none_or(|c| c.kind != "Job") {
                effects.extend(delete_pod(
                    old.controller,
                    &old.uid,
                    old.tracking_finalizer,
                    false,
                ));
            }
            return effects;
        }

        let controller_ref_changed = cur.controller != old.controller;
        // The Job's `updatePod` (job_controller.go:379-413): "Don't check if
        // oldPod has the finalizer, as during ownership transfer finalizers
        // might be re-added and removed again in behalf of the new owner."
        let finalizer_removed = !cur.tracking_finalizer;
        let removal = |controller: &ControllerRef| {
            (finalizer_removed && controller.kind == "Job").then(|| {
                PodEffect::ObserveFinalizerRemoval {
                    controller: controller.clone(),
                    uid: cur.uid.clone(),
                }
            })
        };
        if controller_ref_changed {
            if let Some(old_controller) = old.controller {
                // "The ControllerRef was changed. Sync the old controller, if
                // any."
                effects.extend(removal(&old_controller));
                effects.push(PodEffect::Enqueue(old_controller));
            }
        }
        if let Some(controller) = cur.controller {
            effects.extend(removal(&controller));
            effects.push(PodEffect::Enqueue(controller.clone()));
            // "MinReadySeconds in the Pod will generate an Available
            // condition ... we can fake the update by resyncing the
            // controller MinReadySeconds after the it is requeued because a
            // Pod transitioned to Ready."
            if !old.ready && cur.ready {
                effects.push(PodEffect::EnqueueAfterMinReady(controller));
            }
        } else {
            // The Job's "Otherwise, it's an orphan. Clean the finalizer."
            // (job_controller.go:417-420).
            if cur.tracking_finalizer {
                effects.push(PodEffect::ReleaseOrphan);
            }
            if label_changed || controller_ref_changed {
                // "Otherwise, it's an orphan. If anything changed, sync
                // matching controllers to see if anyone wants to adopt it
                // now."
                effects.push(PodEffect::EnqueueMatching(
                    pod.metadata.labels.clone().unwrap_or_default(),
                ));
            }
        }
        effects
    }

    /// Classify one watch event, updating the cache the way the informer's
    /// indexer would. `None` when the event cannot be attributed to a pod.
    pub fn on_event(&self, event: &WatchEvent) -> Option<PodObservation> {
        let (storage_key, value, deleted) = match event {
            WatchEvent::Added(k, v) | WatchEvent::Modified(k, v) => (k, v, false),
            WatchEvent::Deleted(k, v) => (k, v, true),
        };
        let pod_key = pod_key_from_storage_key(storage_key)?;
        let pod = serde_json::from_str::<Pod>(value).ok();
        let mut known = self.known.lock().unwrap();

        if deleted {
            // The event carries the last known value; fall back to what the
            // cache held (the tombstone) when it cannot be decoded.
            let cached = known.remove(&pod_key);
            let (controller, uid, has_finalizer) = match (&pod, cached) {
                (Some(pod), _) => (
                    controller_of(pod),
                    pod.metadata.uid.clone(),
                    has_job_tracking_finalizer(pod),
                ),
                (None, Some(k)) => (k.controller, k.uid, k.tracking_finalizer),
                (None, None) => (None, String::new(), false),
            };
            // `deletePod(..., final)` (job_controller.go:436-438); a
            // tombstone that is not the pod records nothing.
            let effects = pod
                .as_ref()
                .is_some_and(is_finished_tracked)
                .then_some(PodEffect::FinishedTrackedPod { added: false })
                .into_iter()
                .chain(delete_pod(controller, &uid, has_finalizer, true))
                .collect();
            return Some(PodObservation { pod_key, effects });
        }

        let effects = Self::handle_present(&mut known, &pod_key, &pod?);
        Some(PodObservation { pod_key, effects })
    }

    /// What `AddEventHandler` replays to a handler added after the informer
    /// holds pods: an `addPod` for each held pod. An orphan's
    /// `getPodReplicaSets` enqueue is not replayed (the labels are not kept,
    /// to keep the cache small); the controller's own initial full enqueue
    /// covers it.
    fn held_as_adds(&self) -> Vec<PodObservation> {
        let known = self.known.lock().unwrap();
        known
            .iter()
            .filter_map(|(pod_key, k)| {
                let effect = if k.terminating {
                    delete_pod(k.controller.clone(), &k.uid, k.tracking_finalizer, false)
                } else if let Some(controller) = k.controller.clone() {
                    Some(PodEffect::ObserveCreation(controller))
                } else {
                    // `addPod` of an orphan holding the Job tracking
                    // finalizer (job_controller.go:344-347).
                    k.tracking_finalizer.then_some(PodEffect::ReleaseOrphan)
                };
                let effects: Vec<PodEffect> = k
                    .finished_tracked
                    .then_some(PodEffect::FinishedTrackedPod { added: true })
                    .into_iter()
                    .chain(effect)
                    .collect();
                (!effects.is_empty()).then(|| PodObservation {
                    pod_key: pod_key.clone(),
                    effects,
                })
            })
            .collect()
    }

    /// The reflector's re-list on (re)connect: `DeltaFIFO.Replace`. Pods not
    /// seen before are adds, pods already held are updates, and pods that
    /// disappeared while the watch was down are deletes
    /// (`DeletedFinalStateUnknown`).
    pub fn replace(&self, pods: &[Pod]) -> Vec<PodObservation> {
        let mut observations = Vec::new();
        let mut known = self.known.lock().unwrap();
        let mut present: std::collections::HashSet<String> =
            std::collections::HashSet::with_capacity(pods.len());
        for pod in pods {
            let pod_key = format!(
                "{}/{}",
                pod.metadata.namespace.as_deref().unwrap_or(""),
                pod.metadata.name
            );
            let effects = Self::handle_present(&mut known, &pod_key, pod);
            present.insert(pod_key.clone());
            if !effects.is_empty() {
                observations.push(PodObservation { pod_key, effects });
            }
        }
        let vanished: Vec<String> = known
            .keys()
            .filter(|k| !present.contains(*k))
            .cloned()
            .collect();
        for pod_key in vanished {
            let (controller, uid, has_finalizer) = known
                .remove(&pod_key)
                .map(|k| (k.controller, k.uid, k.tracking_finalizer))
                .unwrap_or_default();
            observations.push(PodObservation {
                pod_key,
                effects: delete_pod(controller, &uid, has_finalizer, true)
                    .into_iter()
                    .collect(),
            });
        }
        observations
    }
}

/// What `resolveControllerRef` returns: upstream hands back the controller
/// object, and the handlers read its name and `Spec.MinReadySeconds`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedController {
    pub name: String,
    /// `rs.Spec.MinReadySeconds` (0 when unset).
    pub min_ready_seconds: i32,
}

/// A handler's read of a controller: `None` when it does not exist, the error
/// when the read itself failed.
pub fn found<T>(read: kubernetes_rs_common::Result<T>) -> kubernetes_rs_common::Result<Option<T>> {
    match read {
        Ok(object) => Ok(Some(object)),
        Err(kubernetes_rs_common::Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The backoff between tries of effects whose read failed: from 5ms, doubling
/// (`DefaultTypedControllerRateLimiter`), up to the reflector's 30s cap
/// (`NewReflectorWithOptions`, client-go tools/cache/reflector.go:282). There
/// is no retry limit: the cache has already recorded the event, so nothing
/// would report a dropped one again.
const READ_RETRY_BASE_DELAY: Duration = Duration::from_millis(5);
const READ_RETRY_MAX_DELAY: Duration = Duration::from_secs(30);

/// The controller-specific half of the pod event handlers.
///
/// Upstream's handlers read the informers' indexers, which cannot fail. Ours
/// read storage, so a failed read is returned as an error and the effect is
/// tried again (kubernetes-rs only; see [`apply_pod_observation`]).
pub trait PodEventTarget: Sync {
    /// The work-queue key prefix: `replicasets` or `replicationcontrollers`.
    fn queue_prefix(&self) -> &'static str;

    /// `resolveControllerRef` (replica_set.go:302-321): the controller
    /// `controller_ref` points at, or `None` when it is of another
    /// kind, no longer exists, or has a different UID.
    fn resolve_controller_ref(
        &self,
        namespace: &str,
        controller_ref: &ControllerRef,
    ) -> impl Future<Output = kubernetes_rs_common::Result<Option<ResolvedController>>> + Send;

    /// `getPodReplicaSets` (replica_set.go:289-300): the names of the
    /// controllers in `namespace` that could adopt a pod with these labels.
    fn pod_controllers(
        &self,
        namespace: &str,
        pod_labels: &HashMap<String, String>,
    ) -> impl Future<Output = kubernetes_rs_common::Result<Vec<String>>> + Send;

    /// `expectations.CreationObserved(key)`.
    fn creation_observed(&self, key: &str);

    /// `expectations.DeletionObserved(key, PodKey(pod))`.
    fn deletion_observed(&self, key: &str, pod_key: &str);

    /// `expectations.CreationObserved(key)` for the pod `pod_key`. Defaults to
    /// the plain count; a controller that tracks WHICH pods it is waiting for
    /// (the DaemonSet controller's per-pod creation set, the Job controller's
    /// created-pod keys) overrides it.
    fn creation_observed_of(&self, key: &str, _pod_key: &str) {
        self.creation_observed(key);
    }

    /// How long after a pod turns Ready the controller is requeued to
    /// re-check availability. `enqueueRSAfter(rs, MinReadySeconds)`
    /// (replica_set.go:511) waits exactly `minReadySeconds`; the DaemonSet
    /// controller adds a second (daemon_controller.go, `updatePod`).
    fn min_ready_requeue_delay(&self, min_ready_seconds: i32) -> Duration {
        Duration::from_secs(min_ready_seconds as u64)
    }

    /// How long a handler's enqueue is delayed: the Job controller's
    /// `enqueueSyncJobBatched` adds `SyncJobBatchPeriod` (job_controller.go:593-600);
    /// the ReplicaSet's `enqueueRS` is immediate.
    fn enqueue_delay(&self) -> Duration {
        Duration::ZERO
    }

    /// `util.IsJobFinished(job)`, for `deletePod` (job_controller.go:468-474).
    fn controller_finished(
        &self,
        _namespace: &str,
        _name: &str,
    ) -> impl Future<Output = kubernetes_rs_common::Result<bool>> + Send {
        async { Ok(false) }
    }

    /// `jm.finalizerExpectations.finalizerRemovalObserved(logger, key, uid)`
    /// (job_controller.go:389-394, :404-411, :484).
    fn finalizer_removal_observed(&self, _key: &str, _uid: &str) {}

    /// `jm.enqueueOrphanPod(pod, false)` (job_controller.go:347, :420, :463,
    /// :471): handle the pod `pod_name` in `namespace`, which holds the
    /// tracking finalizer with no Job able to account for it.
    fn orphan_pod(&self, _namespace: &str, _pod_name: &str) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// The Job controller's `terminated_pods_tracking_finalizer_total`
    /// (tracking_utils.go:135-148).
    fn finished_tracked_pod(&self, _added: bool) {}
}

/// Run the effects of one observation against `target`. Returns the effects
/// not performed because a read failed, for the caller to try again.
pub async fn apply_pod_observation<T: PodEventTarget>(
    target: &T,
    queue: &WorkQueue,
    observation: &PodObservation,
) -> Option<PodObservation> {
    let pod_key = observation.pod_key.as_str();
    let (namespace, pod_name) = pod_key.split_once('/')?;
    let enqueue = |name: &str| format!("{}/{namespace}/{name}", target.queue_prefix());
    let delay = target.enqueue_delay();
    // `enqueueRS` / `enqueueSyncJobBatched`: now, or after the target's batch
    // period.
    let add = |name: String| async move {
        if delay.is_zero() {
            queue.add(name).await;
        } else {
            queue.add_after(name, delay).await;
        }
    };
    let mut failed = Vec::new();
    for effect in &observation.effects {
        // Every read of an effect comes before what it records, so a failed
        // one leaves nothing half done.
        let performed: kubernetes_rs_common::Result<()> = async {
            match effect {
                PodEffect::ObserveCreation(controller_ref) => {
                    if let Some(ResolvedController { name, .. }) = target
                        .resolve_controller_ref(namespace, controller_ref)
                        .await?
                    {
                        target.creation_observed_of(&format!("{namespace}/{name}"), pod_key);
                        add(enqueue(&name)).await;
                    }
                }
                PodEffect::ObserveDeletion(controller_ref) => {
                    if let Some(ResolvedController { name, .. }) = target
                        .resolve_controller_ref(namespace, controller_ref)
                        .await?
                    {
                        target.deletion_observed(&format!("{namespace}/{name}"), pod_key);
                        add(enqueue(&name)).await;
                    }
                }
                PodEffect::Enqueue(controller_ref) => {
                    if let Some(ResolvedController { name, .. }) = target
                        .resolve_controller_ref(namespace, controller_ref)
                        .await?
                    {
                        add(enqueue(&name)).await;
                    }
                }
                PodEffect::EnqueueAfterMinReady(controller_ref) => {
                    if let Some(ResolvedController {
                        name,
                        min_ready_seconds,
                    }) = target
                        .resolve_controller_ref(namespace, controller_ref)
                        .await?
                    {
                        if min_ready_seconds > 0 {
                            queue
                                .add_after(
                                    enqueue(&name),
                                    target.min_ready_requeue_delay(min_ready_seconds),
                                )
                                .await;
                        }
                    }
                }
                PodEffect::ObserveTrackedDeletion {
                    controller,
                    uid,
                    has_finalizer,
                    final_delete,
                } => {
                    // `deletePod` (job_controller.go:434-488).
                    let resolved = target.resolve_controller_ref(namespace, controller).await?;
                    let finished = match &resolved {
                        Some(ResolvedController { name, .. }) => {
                            target.controller_finished(namespace, name).await?
                        }
                        None => false,
                    };
                    let Some(ResolvedController { name, .. }) = resolved.filter(|_| !finished)
                    else {
                        // "syncJob will not remove this finalizer."
                        if *has_finalizer {
                            target.orphan_pod(namespace, pod_name).await;
                        }
                        return Ok(());
                    };
                    let job_key = format!("{namespace}/{name}");
                    target.deletion_observed(&job_key, pod_key);
                    // "Consider the finalizer removed if this is the final delete.
                    // Otherwise, it's an update for the deletion timestamp, then
                    // check finalizer."
                    if *final_delete || !*has_finalizer {
                        target.finalizer_removal_observed(&job_key, uid);
                    }
                    add(enqueue(&name)).await;
                }
                PodEffect::ObserveFinalizerRemoval { controller, uid } => {
                    if let Some(ResolvedController { name, .. }) =
                        target.resolve_controller_ref(namespace, controller).await?
                    {
                        target.finalizer_removal_observed(&format!("{namespace}/{name}"), uid);
                    }
                }
                PodEffect::ReleaseOrphan => target.orphan_pod(namespace, pod_name).await,
                PodEffect::FinishedTrackedPod { added } => target.finished_tracked_pod(*added),
                PodEffect::EnqueueMatching(labels) => {
                    for name in target.pod_controllers(namespace, labels).await? {
                        add(enqueue(&name)).await;
                    }
                }
            }
            Ok(())
        }
        .await;
        if let Err(e) = performed {
            warn!("Error handling an event of pod {pod_key}: {e}");
            failed.push(effect.clone());
        }
    }
    (!failed.is_empty()).then(|| PodObservation {
        pod_key: observation.pod_key.clone(),
        effects: failed,
    })
}

/// One registered `ResourceEventHandler`: a [`PodEventTarget`] and the queue
/// its handlers enqueue onto. Object-safe so one informer can hold targets of
/// different controllers (`PodEventTarget` returns `impl Future`).
trait PodObservationHandler: Send + Sync {
    fn handle<'a>(
        &'a self,
        observation: &'a PodObservation,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

/// Per pod, the observations one handler has not performed yet, oldest first.
/// An entry exists exactly while [`drain_backlog`] runs for that pod.
type Backlog = Arc<Mutex<HashMap<String, VecDeque<PodObservation>>>>;

struct RegisteredTarget<T> {
    target: Arc<T>,
    queue: WorkQueue,
    backlog: Backlog,
}

impl<T: PodEventTarget + Send + Sync + 'static> PodObservationHandler for RegisteredTarget<T> {
    fn handle<'a>(
        &'a self,
        observation: &'a PodObservation,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            // A pod's notifications reach a listener one at a time, in order
            // (`processorListener.run`, shared_informer.go:1052-1086): behind
            // an unperformed one, a newer one waits.
            if let Some(pending) = self.backlog.lock().unwrap().get_mut(&observation.pod_key) {
                // A repeat of the last waiting observation adds nothing.
                // The head does not count: it may be half performed.
                if pending.len() < 2 || pending.back() != Some(observation) {
                    pending.push_back(observation.clone());
                }
                return;
            }
            // Calls of `handle` are serialized by `block_deltas`, so no other
            // one can add this pod's entry while the effects are applied.
            let Some(failed) = apply_pod_observation(&*self.target, &self.queue, observation).await
            else {
                return;
            };
            let pod_key = failed.pod_key.clone();
            self.backlog
                .lock()
                .unwrap()
                .insert(pod_key.clone(), VecDeque::from([failed]));
            // Off the informer's delivery, so other pods and handlers go on.
            tokio::spawn(drain_backlog(
                Arc::clone(&self.target),
                self.queue.clone(),
                Arc::downgrade(&self.backlog),
                pod_key,
            ));
        })
    }
}

/// Perform one pod's backlog in order: the head, whose first try failed, is
/// tried again until it is performed, then the observations that arrived
/// behind it. Ends with the handler's registration.
async fn drain_backlog<T: PodEventTarget + Send>(
    target: Arc<T>,
    queue: WorkQueue,
    backlog: Weak<Mutex<HashMap<String, VecDeque<PodObservation>>>>,
    pod_key: String,
) {
    let mut delay = READ_RETRY_BASE_DELAY;
    let mut head_failed = true;
    loop {
        if head_failed {
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(READ_RETRY_MAX_DELAY);
        }
        let head = {
            let Some(backlog) = backlog.upgrade() else {
                return;
            };
            let mut backlog = backlog.lock().unwrap();
            let head = backlog.get(&pod_key).and_then(|p| p.front().cloned());
            if head.is_none() {
                backlog.remove(&pod_key);
            }
            head
        };
        let Some(head) = head else {
            return;
        };
        let failed = apply_pod_observation(&*target, &queue, &head).await;
        head_failed = failed.is_some();
        let Some(backlog) = backlog.upgrade() else {
            return;
        };
        let mut backlog = backlog.lock().unwrap();
        let Some(pending) = backlog.get_mut(&pod_key) else {
            return;
        };
        match failed {
            Some(failed) => {
                if let Some(head) = pending.front_mut() {
                    *head = failed;
                }
            }
            None => {
                pending.pop_front();
                delay = READ_RETRY_BASE_DELAY;
            }
        }
    }
}

/// The shared pod informer: ONE watch + re-list task owning ONE
/// [`PodInformerCache`], fanning each classified [`PodObservation`] out to
/// every registered [`PodEventTarget`].
///
/// Upstream classifies each delta once against the informer's single indexer
/// (`client-go/tools/cache/controller.go:581-607`, `processDeltas`: the
/// `clientState.Get` hit chooses `OnUpdate`, a miss `OnAdd`) and
/// `sharedIndexInformer.OnAdd`/`OnUpdate` hand the notification to
/// `sharedProcessor.distribute` (`shared_informer.go:863-880`), which delivers
/// it to every listener. Classifying once per controller against a shared
/// cache would instead show the second controller an update where the first
/// saw the add, and the add is what lowers `ControllerExpectations`
/// (replica_set.go:436). Here the cache is consulted exactly once per event,
/// before any target is told.
pub struct SharedPodInformer<S: Storage> {
    storage: Arc<S>,
    interval: Duration,
    cache: PodInformerCache,
    handlers: Mutex<Vec<Arc<dyn PodObservationHandler>>>,
    /// `sharedIndexInformer.blockDeltas` (shared_informer.go:444-446): held
    /// by event distribution and by a late handler's registration + replay.
    block_deltas: tokio::sync::Mutex<()>,
    started: AtomicBool,
}

impl<S: Storage + 'static> SharedPodInformer<S> {
    pub fn new(storage: Arc<S>, interval: Duration) -> Self {
        Self {
            storage,
            interval,
            cache: PodInformerCache::new(),
            handlers: Mutex::new(Vec::new()),
            block_deltas: tokio::sync::Mutex::new(()),
            started: AtomicBool::new(false),
        }
    }

    /// The informer's indexer, for a target driving its own pass.
    pub fn cache(&self) -> &PodInformerCache {
        &self.cache
    }

    /// `AddEventHandler` (`shared_informer.go:656`,
    /// `sharedProcessor.addListener` :821): from now on every observation reaches `target`, enqueuing onto
    /// `queue`. Like upstream, a handler added after the informer holds pods
    /// is told about them: the held pods are replayed to it as adds
    /// (`shared_informer.go:702`: "for _, item := range s.indexer.List()
    /// { listener.add(addNotification{...}) }").
    pub async fn add_event_handler<T: PodEventTarget + Send + Sync + 'static>(
        &self,
        target: Arc<T>,
        queue: WorkQueue,
    ) {
        let handler: Arc<dyn PodObservationHandler> = Arc::new(RegisteredTarget {
            target,
            queue,
            backlog: Backlog::default(),
        });
        // shared_informer.go:698-699: `s.blockDeltas.Lock()` across
        // addListener and the replay, so no delta is distributed in between.
        let _block = self.block_deltas.lock().await;
        for observation in self.cache.held_as_adds() {
            handler.handle(&observation).await;
        }
        self.handlers.lock().unwrap().push(handler);
    }

    /// `sharedProcessor.distribute` (shared_informer.go:863): every listener
    /// gets the notification.
    async fn distribute(&self, observation: &PodObservation) {
        let handlers: Vec<_> = self.handlers.lock().unwrap().clone();
        for handler in handlers {
            handler.handle(observation).await;
        }
    }

    /// One pod watch event: classified once, delivered to every handler.
    pub async fn on_event(&self, event: &WatchEvent) {
        // HandleDeltas (shared_informer.go:717-718): `s.blockDeltas.Lock()`.
        let _block = self.block_deltas.lock().await;
        if let Some(observation) = self.cache.on_event(event) {
            self.distribute(&observation).await;
        }
    }

    /// The reflector's list (`DeltaFIFO.Replace`) delivered to every handler.
    /// `false` when the list failed.
    pub async fn relist(&self) -> bool {
        match self.storage.list::<Pod>(&build_prefix("pods", None)).await {
            Ok(pods) => {
                let _block = self.block_deltas.lock().await;
                for observation in self.cache.replace(&pods) {
                    self.distribute(&observation).await;
                }
                true
            }
            Err(e) => {
                error!("Failed to list pods for the informer re-list: {}", e);
                false
            }
        }
    }

    /// Start the one informer task; later calls are no-ops, so every
    /// controller sharing the informer can call this from its `run()`.
    pub fn start(self: &Arc<Self>) {
        if self.started.swap(true, Ordering::SeqCst) {
            return;
        }
        let informer = Arc::clone(self);
        tokio::spawn(async move { informer.run().await });
    }

    async fn run(&self) {
        loop {
            let mut watch = match self.storage.watch(&build_prefix("pods", None)).await {
                Ok(w) => w,
                Err(e) => {
                    error!(
                        "Failed to establish pod watch: {}, retrying in {:?}",
                        e, self.interval
                    );
                    tokio::time::sleep(self.interval).await;
                    continue;
                }
            };
            // The reflector's list: with the watch established first, nothing
            // that happens from here on is missed, and the pods created or
            // deleted while the previous watch was down are observed now.
            // A failed list is retried before anything is watched
            // (`Reflector.ListAndWatchWithContext`, reflector.go:439-444).
            if !self.relist().await {
                tokio::time::sleep(self.interval).await;
                continue;
            }
            loop {
                match watch.next().await {
                    Some(Ok(event)) => self.on_event(&event).await,
                    Some(Err(e)) => {
                        warn!("Pod watch error: {}, reconnecting", e);
                        break;
                    }
                    None => {
                        warn!("Pod watch stream ended, reconnecting");
                        break;
                    }
                }
            }
        }
    }
}
