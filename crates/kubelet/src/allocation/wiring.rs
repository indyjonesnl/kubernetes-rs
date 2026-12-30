//! Kubelet-side wiring of the allocation manager: the pod-lifecycle hooks
//! upstream runs from `HandlePodAdditions`, `HandlePodUpdates` and
//! `HandlePodRemoves` (pkg/kubelet/kubelet.go:2724-2830, :2941-2976), the
//! `recordResizeOperations` change detector (:2850-2930) and the production
//! collaborators the [`Manager`] is built with.
//!
//! The Rust kubelet has no config-source event stream: the sync loop lists
//! the node's pods every pass and [`PodCache::take_delta`] reports what
//! changed ([`PodDelta`]). [`ResizeLifecycle::handle_delta`] turns that
//! delta into the upstream calls.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::{Container, Pod};

use kubernetes_rs_common::resources::EventType;

use super::actuation::{
    compute_pod_resize_actions, do_pod_resize_action, init_actuated_for_new_pod,
    is_pod_resize_in_progress, set_actuated_container_resources, ContainerResizer,
    ACTUATED_PODS_STATE_FILE,
};
use super::manager::{
    is_resizable_container, request_quantity, to_state_resources, Gates, Manager,
    TRIGGER_REASON_PODS_ADDED, TRIGGER_REASON_PODS_REMOVED, TRIGGER_REASON_POD_RESIZED,
    TRIGGER_REASON_POD_UPDATED,
};
use super::resize_metrics::{register_resize_metrics, CONTAINER_REQUESTED_RESIZES};
use super::resize_status::ResizeConditionManager;
use super::state::{NoopStateCheckpoint, State, StateCheckpoint};
use crate::events::{self, EventSink};
use crate::podcertificate::wiring::PodDelta;

/// The only CPU manager policy the kubelet runs.
pub(crate) const CPU_MANAGER_POLICY: &str = "none";

/// `resizeOperationForResources` (kubelet.go:2927-2941).
fn resize_operation(new: &Quantity, old: &Quantity) -> Option<&'static str> {
    if new.is_zero() && !old.is_zero() {
        return Some("remove");
    }
    if old.is_zero() && !new.is_zero() {
        return Some("add");
    }
    match new.cmp_value(old) {
        std::cmp::Ordering::Less => Some("decrease"),
        std::cmp::Ordering::Greater => Some("increase"),
        std::cmp::Ordering::Equal => None,
    }
}

/// `recordResizeOperations` (kubelet.go:2850-2867): whether the update
/// changes any resizable container's cpu/memory requests or limits
/// (`recordContainerResizeOperations`) or the pod-level resources
/// (`recordPodLevelResourceResizeOperations`). Metrics are not emitted; the
/// request/limit comparison is `resizeOperationForResources != ""`, i.e. any
/// difference in value.
pub fn record_resize_operations(old: &Pod, new: &Pod) -> bool {
    let (Some(old_spec), Some(new_spec)) = (old.spec.as_ref(), new.spec.as_ref()) else {
        // This should never happen.
        return true;
    };

    let limit = |c: &kubernetes_rs_common::resources::Container, name: &str| -> Quantity {
        c.resources
            .as_ref()
            .and_then(|r| r.limits.as_ref())
            .and_then(|m| m.get(name))
            .and_then(|v| Quantity::parse(v.trim()).ok())
            .unwrap_or_else(|| {
                Quantity::from_value(0, kubernetes_rs_common::quantity::Format::DecimalSI)
            })
    };

    let containers = |spec: &'_ kubernetes_rs_common::resources::PodSpec| {
        let init = spec
            .init_containers
            .iter()
            .flatten()
            .map(|c| (c.clone(), true));
        let regular = spec.containers.iter().map(|c| (c.clone(), false));
        init.chain(regular).collect::<Vec<_>>()
    };
    let new_containers = containers(new_spec);
    // `recordContainerResizeOperations` (kubelet.go:2883-2925): every changed
    // request and limit is counted, so no early return.
    let mut has_resize = false;
    for (old_c, is_init) in containers(old_spec) {
        if !is_resizable_container(&old_c, is_init) {
            continue;
        }
        let Some((new_c, _)) = new_containers
            .iter()
            .find(|(c, init)| *init == is_init && c.name == old_c.name)
        else {
            continue;
        };
        if !is_resizable_container(new_c, is_init) {
            continue;
        }
        for name in ["memory", "cpu"] {
            let requests = resize_operation(
                &request_quantity(new_c.resources.as_ref(), name),
                &request_quantity(old_c.resources.as_ref(), name),
            );
            let limits = resize_operation(&limit(new_c, name), &limit(&old_c, name));
            for (requirement, operation) in [("requests", requests), ("limits", limits)] {
                if let Some(operation) = operation {
                    has_resize = true;
                    CONTAINER_REQUESTED_RESIZES
                        .with_label_values(&[name, requirement, operation])
                        .inc();
                }
            }
        }
    }

    // recordPodLevelResourceResizeOperations
    has_resize
        || old_spec.resources.as_ref().map(to_state_resources)
            != new_spec.resources.as_ref().map(to_state_resources)
}

/// The kubelet's handle on the allocation manager and its status-manager
/// half, plus the hooks that feed pod changes into them.
pub struct ResizeLifecycle {
    pub manager: Arc<Manager>,
    pub conditions: Arc<dyn ResizeConditionManager>,
    /// `kubeGenericRuntimeManager.actuatedState`: what the runtime was last
    /// told (checkpointed as `actuated_pods_state`).
    pub actuated: Arc<dyn State>,
    recorder: Arc<dyn EventSink>,
    /// Wakes a pod's worker (`SetPodWatchCondition` after a resize action).
    pod_workers: crate::kubelet::PodWorkerSenders,
    gates: Gates,
}

impl ResizeLifecycle {
    pub fn new(
        manager: Arc<Manager>,
        conditions: Arc<dyn ResizeConditionManager>,
        actuated: Arc<dyn State>,
        recorder: Arc<dyn EventSink>,
        pod_workers: crate::kubelet::PodWorkerSenders,
        gates: Gates,
    ) -> Self {
        Self {
            manager,
            conditions,
            actuated,
            recorder,
            pod_workers,
            gates,
        }
    }

    /// `features.InPlacePodVerticalScaling`.
    pub fn enabled(&self) -> bool {
        self.gates.in_place_pod_vertical_scaling
    }

    /// `podWorkers.UpdatePodSyncStatus`-style wake of the pod's worker.
    fn wake(&self, pod: &Pod) {
        if let Some(tx) = self
            .pod_workers
            .lock()
            .unwrap()
            .get(pod.metadata.name.as_str())
        {
            let _ = tx.try_send(());
        }
    }

    /// The pod the pod worker syncs: its allocated resources, not the
    /// desired ones (`podWorkers.UpdatePod`, pod_workers.go:983).
    pub fn allocated_pod(&self, pod: &Pod) -> Pod {
        if !self.gates.in_place_pod_vertical_scaling {
            return pod.clone();
        }
        self.manager.update_pod_from_allocation(pod).0
    }

    /// `UpdateActuatedPodLevelResources`' new-pod arm (kubelet.go:2107): a pod
    /// whose containers have not started gets the actuated record
    /// initialised. A pod that is already running with no record (a kubelet
    /// upgrade) is left alone: the missing record is treated as zero values
    /// and the next resize check issues one idempotent update.
    pub fn init_actuated_if_new(&self, allocated_pod: &Pod) {
        if !self.gates.in_place_pod_vertical_scaling {
            return;
        }
        let started = allocated_pod.status.as_ref().is_some_and(|s| {
            s.container_statuses.iter().flatten().any(|c| {
                c.state
                    .as_ref()
                    .is_some_and(|st| st.running.is_some() || st.terminated.is_some())
            })
        });
        if !started {
            init_actuated_for_new_pod(self.actuated.as_ref(), allocated_pod);
        }
    }

    /// `setActuatedContainerResources` for a container about to be started
    /// (`startContainer`, kuberuntime_container.go).
    pub fn record_actuated(
        &self,
        allocated_pod: &Pod,
        container: &Container,
    ) -> Result<(), String> {
        if !self.gates.in_place_pod_vertical_scaling {
            return Ok(());
        }
        set_actuated_container_resources(
            self.actuated.as_ref(),
            &allocated_pod.metadata.uid,
            container,
        )
        .map_err(|e| e.to_string())
    }

    /// The resize half of `syncPod` + the runtime's `SyncPod` step 5
    /// (kubelet.go:1987-1996, :2160-2172; kuberuntime_manager.go:1635-1641):
    ///
    /// 1. while a running container's actuated resources differ from the
    ///    allocated ones the resize is in progress; once they match the
    ///    in-progress condition is cleared and `ResizeCompleted` emitted;
    /// 2. the actions that bring the runtime to the allocated resources are
    ///    computed and applied; a failure sets the in-progress condition to
    ///    `Error` and emits `ResizeError`.
    ///
    /// Containers whose `RestartContainer` policy requires a restart are killed
    /// first (`SyncPod` step 3 precedes the resize of step 5); their names are
    /// returned for the caller to start again.
    /// A failed kill ends the sync there, as upstream's `return` does.
    pub async fn sync_pod_resize(
        &self,
        allocated_pod: &Pod,
        running: &HashSet<String>,
        container_ids: &HashMap<String, String>,
        resizer: &dyn ContainerResizer,
    ) -> Result<Vec<String>, String> {
        if !self.gates.in_place_pod_vertical_scaling {
            return Ok(Vec::new());
        }
        let uid = allocated_pod.metadata.uid.as_str();
        let generation = allocated_pod.metadata.generation.unwrap_or(0);

        if is_pod_resize_in_progress(allocated_pod, running, self.actuated.as_ref()) {
            self.conditions
                .set_pod_resize_in_progress_condition(uid, "", "", generation);
        } else if let (generation, true) =
            self.conditions.clear_pod_resize_in_progress_condition(uid)
        {
            // (Allocated == Actual) => clear the resize in-progress status.
            let msg = events::pod_resize_completed_msg(allocated_pod, generation);
            events::emit_resize_event(
                self.recorder.as_ref(),
                allocated_pod,
                EventType::Normal,
                events::RESIZE_COMPLETED,
                &msg,
            )
            .await;
        }

        let (allowed, _, _) = self
            .manager
            .is_in_place_pod_vertical_scaling_allowed_for(allocated_pod);
        let mut actions = compute_pod_resize_actions(
            allocated_pod,
            allowed,
            running,
            container_ids,
            self.actuated.as_ref(),
        );
        if actions.is_empty() {
            return Ok(Vec::new());
        }
        let restart = std::mem::take(&mut actions.restart);
        for name in &restart {
            let id = container_ids.get(name).map(String::as_str);
            if let Err(error) = resizer
                .kill_container_for_resize(allocated_pod, name, id)
                .await
            {
                tracing::error!(pod = %allocated_pod.metadata.name, container = %name, %error,
                    "killContainer for pod failed");
                self.wake(allocated_pod);
                return Err(error);
            }
        }
        let result =
            do_pod_resize_action(self.actuated.as_ref(), resizer, allocated_pod, &mut actions)
                .await;
        // Always re-sync: even after an error the resize may have been
        // partially actuated (`SetPodWatchCondition`, :937).
        self.wake(allocated_pod);
        if let Err(message) = result {
            // If the condition already exists, the observedGeneration does not get updated.
            let (generation, updated) = self
                .conditions
                .set_pod_resize_in_progress_condition(uid, "Error", &message, generation);
            if updated {
                let msg = events::pod_resize_error_msg(allocated_pod, generation, &message);
                events::emit_resize_event(
                    self.recorder.as_ref(),
                    allocated_pod,
                    EventType::Warning,
                    events::RESIZE_ERROR,
                    &msg,
                )
                .await;
            }
        }
        Ok(restart)
    }

    /// `HandlePodReconcile`'s resize tail (kubelet.go:3000-3020, :3055): with
    /// pending resizes, a status-only update that shrank the pod's cpu or
    /// memory requests (computed over the allocated pods with status
    /// resources) frees room, so retry.
    pub async fn handle_pod_reconciled(&self, old: &Pod, new: &Pod) {
        if !self.gates.in_place_pod_vertical_scaling || !self.manager.has_pending_resizes() {
            return;
        }
        use kubernetes_rs_common::quota::aggregate_container_resources_opts as agg;
        let allocated_old = self.manager.update_pod_from_allocation(old).0;
        let allocated_new = self.manager.update_pod_from_allocation(new).0;
        let request = |p: &Pod, name: &str| {
            agg(p, true, None, true)
                .get(name)
                .map(|q| q.milli_value())
                .unwrap_or(0)
        };
        if request(&allocated_new, "memory") < request(&allocated_old, "memory")
            || request(&allocated_new, "cpu") < request(&allocated_old, "cpu")
        {
            self.manager
                .retry_pending_resizes(TRIGGER_REASON_POD_RESIZED)
                .await;
        }
    }

    /// `HandlePodAdditions`' resize tail (kubelet.go:2761-2792): after every
    /// new pod has an allocation, backfill the resize conditions from the
    /// pods' statuses, queue every pod whose spec differs from its allocation
    /// and retry once.
    ///
    /// A pod with no checkpointed allocation that is already running was
    /// admitted by a previous kubelet; `AddPod` would checkpoint it as-is, so
    /// that is done here (admission stays in
    /// `Kubelet::can_admit_pod`, which checkpoints on admit).
    pub async fn handle_pods_added(&self, added: &[Arc<Pod>]) {
        if !self.gates.in_place_pod_vertical_scaling || added.is_empty() {
            return;
        }
        let mut pending: Vec<&Pod> = Vec::new();
        for pod in added {
            // `if !IsPodTerminationRequested && !IsPodPhaseTerminal(...)`
            // (kubelet.go:2742): `AddPod` and `UpdatePodFromAllocation` only
            // run for a pod that is not already terminal, so a terminal pod
            // with a stale checkpoint is never queued for a resize. (The
            // conditions are still backfilled for every added pod below, as
            // upstream does after the loop, :2780.) The pod worker's
            // termination-requested state is not visible here.
            if crate::lifecycle::phase_is_terminal(
                pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            ) {
                continue;
            }
            if self.manager.update_pod_from_allocation(pod).1 {
                pending.push(pod);
                continue;
            }
            if is_running(pod) {
                self.record_admitted(pod);
            }
        }
        let all: Vec<Pod> = added.iter().map(|p| (**p).clone()).collect();
        self.conditions.backfill_pod_resize_conditions(&all);
        for pod in &pending {
            self.manager.push_pending_resize(&pod.metadata.uid);
        }
        if !pending.is_empty() {
            self.manager
                .retry_pending_resizes(TRIGGER_REASON_PODS_ADDED)
                .await;
        }
    }

    /// `HandlePodUpdates`' resize branch (kubelet.go:2811-2824).
    pub async fn handle_pod_updated(&self, old: &Pod, new: &Pod) {
        if !self.gates.in_place_pod_vertical_scaling {
            return;
        }
        if !record_resize_operations(old, new) {
            // A status-only update (`HandlePodReconcile`).
            self.handle_pod_reconciled(old, new).await;
            return;
        }
        if self.manager.update_pod_from_allocation(new).1 {
            self.manager.push_pending_resize(&new.metadata.uid);
            self.manager
                .retry_pending_resizes(TRIGGER_REASON_POD_UPDATED)
                .await;
        } else {
            // A pending resize has been reverted.
            self.conditions
                .clear_pod_resize_pending_condition(&new.metadata.uid);
        }
    }

    /// `HandlePodRemoves`' resize half (kubelet.go:2950, :2973-2976).
    pub async fn handle_pods_removed(&self, removed: &[Arc<Pod>]) {
        if removed.is_empty() {
            return;
        }
        for pod in removed {
            self.manager.remove_pod(&pod.metadata.uid);
            if let Err(e) = self.actuated.remove_pod(&pod.metadata.uid) {
                tracing::error!(pod_uid = %pod.metadata.uid, error = %e, "Failed to remove pod from actuated state");
            }
            // `deletePodStatus` (status_manager.go:925-931).
            self.conditions
                .delete_pod_resize_conditions(&pod.metadata.uid);
        }
        if self.gates.in_place_pod_vertical_scaling {
            self.manager
                .retry_pending_resizes(TRIGGER_REASON_PODS_REMOVED)
                .await;
        }
    }

    /// One sync pass's worth of config-source events, in upstream's order:
    /// removals, additions (with the backfill and retry once all pods are
    /// added), then updates.
    pub async fn handle_delta(&self, delta: &PodDelta) {
        self.handle_pods_removed(&delta.removed).await;
        self.handle_pods_added(&delta.added).await;
        for (old, new) in &delta.updated {
            self.handle_pod_updated(old, new).await;
        }
    }

    /// The checkpointing half of `AddPod` (allocation_manager.go:527-551) for a
    /// pod `Kubelet::can_admit_pod` just admitted: record the admitted
    /// resources unless the pod already has an allocation (a resize in
    /// flight keeps its allocated values).
    pub fn record_admitted(&self, pod: &Pod) {
        if !self.gates.in_place_pod_vertical_scaling {
            return;
        }
        if self.manager.has_allocation(&pod.metadata.uid) {
            return;
        }
        if let Err(e) = self.manager.set_allocated_resources(pod) {
            tracing::error!(pod = %pod.metadata.name, error = %e, "SetPodAllocation failed");
        }
    }

    /// `determinePodResizeStatus` (kubelet_pods.go:1874-1885): the resize
    /// conditions to publish. Without InPlacePodVerticalScaling there are
    /// none; a terminal pod clears both and publishes none.
    pub fn resize_conditions_for_status(
        &self,
        uid: &str,
        pod_is_terminal: bool,
    ) -> Vec<kubernetes_rs_common::resources::PodCondition> {
        if !self.gates.in_place_pod_vertical_scaling {
            return Vec::new();
        }
        if pod_is_terminal {
            self.conditions.clear_pod_resize_in_progress_condition(uid);
            self.conditions.clear_pod_resize_pending_condition(uid);
            return Vec::new();
        }
        self.conditions.get_pod_resize_conditions(uid)
    }

    /// Drops allocations of pods no longer on the node (the startup
    /// `RemoveOrphanedPods` pass, kubelet.go `cleanupOrphanedPodDirs`'
    /// counterpart for the allocation checkpoint).
    pub fn remove_orphans(&self, remaining: &HashSet<String>) {
        self.manager.remove_orphaned_pods(remaining);
    }
}

fn is_running(pod: &Pod) -> bool {
    use kubernetes_rs_common::types::Phase;
    matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_ref()),
        Some(Phase::Running)
    )
}

/// The inputs [`build_resize_lifecycle`] wires the manager to.
pub struct ResizeWiring<S: kubernetes_rs_storage::Storage + ?Sized + 'static> {
    /// `--root-dir`: the allocation checkpoint lives directly under it
    /// (`allocation.NewManager(klet.getRootDir(), ...)`, kubelet.go:693).
    pub root_dir: std::path::PathBuf,
    /// Node allocatable, the `nodeAllocatableAbsolute` `canResizePod` fits
    /// against.
    pub node_allocatable: std::collections::HashMap<String, String>,
    pub pod_cache: Arc<crate::podcertificate::wiring::PodCache>,
    pub storage: Arc<S>,
    /// `kubeDeps.Recorder`. `None` records through a recorder over `storage`.
    pub event_recorder: Option<Arc<crate::events::SharedEventRecorder<S>>>,
    /// `podWorkers`: `triggerPodSync` signals the pod's worker.
    pub pod_workers: crate::kubelet::PodWorkerSenders,
    /// `sourcesReady.AllReady()`: the first sync pass listed every pod.
    pub pods_synced: Arc<std::sync::atomic::AtomicBool>,
}

/// `NewManager` plus the setters `NewMainKubelet` calls on it
/// (kubelet.go:693-736, :813, :1107): the checkpointed manager with the
/// production collaborators, and the in-memory status-manager half.
pub fn build_resize_lifecycle<S: kubernetes_rs_storage::Storage + ?Sized + 'static>(
    w: ResizeWiring<S>,
) -> Result<ResizeLifecycle, String> {
    use kubernetes_rs_common::types::Phase;

    use super::manager::{ResizeConfig, ResizeDeps, SwapBehavior};
    use super::resize_status::InMemoryResizeConditionManager;

    let gates = Gates::from_feature_gates();
    if gates.in_place_pod_vertical_scaling {
        register_resize_metrics();
    }
    let mut manager = Manager::try_new(&w.root_dir, gates)?;

    use kubernetes_rs_common::feature_gates as fg;
    manager.set_resize_config(ResizeConfig {
        // `cm.NodeConfig` defaults: the kubelet runs neither the static CPU
        // manager nor the Static memory manager.
        cpu_manager_policy: CPU_MANAGER_POLICY.to_string(),
        memory_manager_policy: "None".to_string(),
        node_allocatable_absolute: w
            .node_allocatable
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), Quantity::parse(v).ok()?)))
            .collect(),
        in_place_pod_vertical_scaling_exclusive_cpus: fg::enabled(
            fg::Feature::InPlacePodVerticalScalingExclusiveCPUs,
        ),
        in_place_pod_vertical_scaling_exclusive_memory: fg::enabled(
            fg::Feature::InPlacePodVerticalScalingExclusiveMemory,
        ),
        memory_manager: fg::enabled(fg::Feature::MemoryManager),
    });

    let conditions: Arc<dyn ResizeConditionManager> =
        Arc::new(InMemoryResizeConditionManager::new());
    let cache = w.pod_cache.clone();
    let active_cache = w.pod_cache.clone();
    let workers = w.pod_workers.clone();
    let synced = w.pods_synced.clone();
    // `kubeDeps.Recorder`: the kubelet's shared recorder when it has one, so
    // resize events use the event client.
    let recorder: Arc<dyn EventSink> = match &w.event_recorder {
        Some(shared) => shared.clone(),
        None => Arc::new(crate::events::RecorderEventSink(Arc::new(
            kubernetes_rs_storage::EventRecorder::new(w.storage.clone()).queued(),
        ))),
    };
    let actuated: Arc<dyn State> = if gates.in_place_pod_vertical_scaling {
        Arc::new(StateCheckpoint::new(&w.root_dir, ACTUATED_PODS_STATE_FILE)?)
    } else {
        Arc::new(NoopStateCheckpoint)
    };
    manager.set_resize_dependencies(ResizeDeps {
        status_manager: Some(conditions.clone()),
        recorder: Some(recorder.clone()),
        // `triggerPodSync` = `podWorkers.UpdatePod(SyncPodSync)`: wake the
        // pod's worker.
        trigger_pod_sync: Some(Arc::new(move |pod: &Pod| {
            if let Some(tx) = workers.lock().unwrap().get(pod.metadata.name.as_str()) {
                let _ = tx.try_send(());
            }
        })),
        // `GetActivePods`: node pods that are neither terminal nor deleted.
        get_active_pods: Some(Arc::new(move || {
            active_cache
                .get_pods_snapshot()
                .into_iter()
                .filter(|p| {
                    p.metadata.deletion_timestamp.is_none()
                        && !matches!(
                            p.status.as_ref().and_then(|s| s.phase.as_ref()),
                            Some(Phase::Failed) | Some(Phase::Succeeded)
                        )
                })
                .collect()
        })),
        get_pod_by_uid: Some(Arc::new(move |uid: &str| {
            crate::podcertificate::PodManager::get_pod_by_uid(&*cache, uid).map(|p| (*p).clone())
        })),
        sources_ready: Some(Arc::new(move || {
            synced.load(std::sync::atomic::Ordering::SeqCst)
        })),
        // `GetContainerSwapBehavior`: upstream defaults `memorySwap.swapBehavior`
        // to NoSwap and this kubelet has no swap configuration, so every
        // container is NoSwap until the config surface lands.
        swap_behavior: Some(Arc::new(|_, _| SwapBehavior::NoSwap)),
    });

    Ok(ResizeLifecycle::new(
        Arc::new(manager),
        conditions,
        actuated,
        recorder,
        w.pod_workers.clone(),
        gates,
    ))
}
