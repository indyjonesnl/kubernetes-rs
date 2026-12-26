use crate::controller_ref_manager::{
    get_controller_of, recheck_deletion_timestamp, CanAdoptFn, ControllerKind,
    ControllerRefManager, PatchControl, StoragePatchControl,
};
use crate::stateful_set_revisions::{
    apply_revision, get_stateful_set_revisions, list_revisions, truncate_history,
    RevisionEqualityCache, StatefulSetRevisions, STATEFUL_SET_REVISION_LABEL,
};
use crate::stateful_set_utils::{
    claim_retention_policy, get_ordinal, get_persistent_volume_claim_name, get_pod_name,
    get_start_ordinal, has_stale_pod_ref, has_unexpected_controller, is_claim_owner_up_to_date,
    is_member_of, pod_in_ordinal_range, sort_ascending_ordinal_by, sort_descending_ordinal_by,
    update_claim_owner_ref_for_set_and_pod,
};
use anyhow::Result;
use futures::StreamExt;
use kubernetes_rs_common::resources::{
    EventType, PersistentVolumeClaim, Pod, PodStatus, StatefulSet, StatefulSetStatus,
};
use kubernetes_rs_common::types::{
    label_selector_as_selector, ObjectMeta, OwnerReference, Phase, Selector, TypeMeta,
};
use kubernetes_rs_controller_core::resync_period;
use kubernetes_rs_controller_core::worker_pool::spawn_workers;
use kubernetes_rs_controller_support::controller_utils::find_min_next_pod_availability_check;
use kubernetes_rs_controller_support::pod_creation::slow_start_batches_capped;
use kubernetes_rs_controller_support::pod_informer::{
    found, ControllerRef, PodEventTarget, ResolvedController, SharedPodInformer,
};
use kubernetes_rs_storage::{
    build_key, build_prefix, extract_key, EventRecorder, Storage, WorkQueue,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time;
use tracing::{debug, error, info, warn};

/// `slowStartBatch` initial size for the StatefulSet controller's burst paths
/// (pkg/controller/statefulset/stateful_set_control.go:544, `slowStartBatch(1, ...)`).
const SLOW_START_INITIAL_BATCH_SIZE: usize = 1;

/// `MaxBatchSize` (pkg/controller/statefulset/stateful_set_control.go:42).
const MAX_BATCH_SIZE: usize = 500;

/// Upstream `ConcurrentStatefulSetSyncs` default, workers launched by `Run`
/// (pkg/controller/statefulset/config/v1alpha1/defaults.go:34;
/// pkg/controller/statefulset/stateful_set.go:193-196).
const CONCURRENT_STATEFULSET_SYNCS: usize = 5;

/// The labels `updateIdentity` adds to a set's pod
/// (pkg/controller/statefulset/stateful_set_utils.go:445-454): the pod name
/// (`StatefulSetPodNameLabel`) and ordinal (`PodIndexLabel`). Every other label
/// is the template's, as `GetPodFromTemplate` copies them.
fn insert_identity_labels(
    labels: &mut std::collections::HashMap<String, String>,
    pod_name: &str,
    ordinal: i32,
) {
    labels.insert(
        "statefulset.kubernetes.io/pod-name".to_string(),
        pod_name.to_string(),
    );
    labels.insert(
        "apps.kubernetes.io/pod-index".to_string(),
        ordinal.to_string(),
    );
}

pub struct StatefulSetController<S: Storage> {
    pub storage: Arc<S>,
    /// The shared pod informer whose `addPod`/`updatePod`/`deletePod`
    /// handlers this controller registers (stateful_set.go:127-141,
    /// `podInformer.Informer().AddEventHandler`).
    pub pod_informer: Arc<SharedPodInformer<S>>,
    pub(crate) recorder: EventRecorder<S>,
    /// `defaultStatefulSetControl.revisionEqualityCache`.
    revision_equality_cache: RevisionEqualityCache,
    /// Workers draining the queue (`--concurrent-*-syncs`).
    workers: usize,
    queue: WorkQueue,
}

impl<S: Storage> StatefulSetController<S> {
    /// Set the worker count of `run`.
    pub fn with_workers(mut self, workers: usize) -> Self {
        self.workers = workers;
        self
    }
}

impl<S: Storage + 'static> StatefulSetController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        let pod_informer = Arc::new(SharedPodInformer::new(
            storage.clone(),
            Duration::from_secs(5),
        ));
        Self::with_pod_informer(storage, pod_informer)
    }

    /// A controller whose pod handlers hang off `pod_informer`, the one
    /// informer the binary shares between controllers.
    pub fn with_pod_informer(storage: Arc<S>, pod_informer: Arc<SharedPodInformer<S>>) -> Self {
        Self {
            workers: CONCURRENT_STATEFULSET_SYNCS,
            recorder: EventRecorder::new(storage.clone()),
            revision_equality_cache: RevisionEqualityCache::default(),
            storage,
            pod_informer,
            queue: WorkQueue::named("statefulset"),
        }
    }

    /// `ssc.queue`.
    pub fn queue(&self) -> &WorkQueue {
        &self.queue
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        info!("Starting StatefulSetController (watch-based)");
        let retry_interval = Duration::from_secs(5);

        let queue = self.queue.clone();

        // Upstream starts `workers` goroutines over one queue (stateful_set.go:193-196).
        spawn_workers(self.workers, &queue, |worker_queue| {
            let worker_self = Arc::clone(&self);
            async move {
                worker_self.worker(worker_queue).await;
            }
        });

        // Pod events come from the shared pod informer, as upstream's
        // `podInformer.Informer().AddEventHandler` (stateful_set.go:127-141).
        self.pod_informer
            .add_event_handler(Arc::clone(&self), queue.clone())
            .await;
        self.pod_informer.start();

        loop {
            // Watch for changes to StatefulSets
            let prefix = "/registry/statefulsets/";
            let watch_result = self.storage.watch(prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    error!(
                        "Failed to establish watch: {}, retrying in {:?}",
                        e, retry_interval
                    );
                    time::sleep(retry_interval).await;
                    continue;
                }
            };

            // Listed once the watch is established, so nothing written in
            // between is missed (the reflector's list-then-watch).
            self.enqueue_all(&queue).await;

            // Informer resync only (`ResyncPeriod`,
            // cmd/kube-controller-manager/app/controllermanager.go).
            let mut resync = tokio::time::interval(resync_period());
            resync.tick().await; // consume first immediate tick

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                queue.add(key).await;
                            }
                            Some(Err(e)) => {
                                warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = resync.tick() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
            // Watch broke — loop back to re-establish
        }
    }
    async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let parts: Vec<&str> = key.splitn(3, '/').collect();
            let (ns, name) = match parts.len() {
                3 => (parts[1], parts[2]),
                _ => {
                    queue.done(&key).await;
                    continue;
                }
            };
            let storage_key = build_key("statefulsets", Some(ns), name);
            match self.storage.get::<StatefulSet>(&storage_key).await {
                Ok(resource) => {
                    let mut resource = resource;
                    match self.reconcile(&mut resource).await {
                        Ok(()) => queue.forget(&key).await,
                        Err(e) => {
                            error!("Failed to reconcile {}: {}", key, e);
                            queue.requeue_rate_limited(key.clone()).await;
                        }
                    }
                }
                Err(kubernetes_rs_common::Error::NotFound(_)) => {
                    // Resource was deleted — nothing to reconcile
                    queue.forget(&key).await;
                }
                // `stateful_set.go sync`: only NotFound means deleted; any other
                // read error is returned and the key requeued.
                Err(e) => {
                    error!("Failed to get {}: {}", key, e);
                    queue.requeue_rate_limited(key.clone()).await;
                }
            }
            queue.done(&key).await;
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self
            .storage
            .list::<StatefulSet>("/registry/statefulsets/")
            .await
        {
            Ok(items) => {
                for item in &items {
                    let key = {
                        let ns = item.metadata.namespace.as_deref().unwrap_or("");
                        format!("statefulsets/{}/{}", ns, item.metadata.name)
                    };
                    queue.add(key).await;
                }
            }
            Err(e) => {
                error!("Failed to list statefulsets for enqueue: {}", e);
            }
        }
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        let statefulsets: Vec<StatefulSet> = self.storage.list("/registry/statefulsets/").await?;

        for mut statefulset in statefulsets {
            if let Err(e) = self.reconcile(&mut statefulset).await {
                error!(
                    "Failed to reconcile StatefulSet {}: {}",
                    statefulset.metadata.name, e
                );
            }
        }

        Ok(())
    }

    /// `canAdoptFunc` (stateful_set.go:350-361): re-read the set before
    /// adopting anything, and deny it once deleted or replaced.
    fn can_adopt_fn(&self, set: &StatefulSet) -> CanAdoptFn {
        let storage = self.storage.clone();
        let namespace = set.metadata.namespace.clone().unwrap_or_default();
        let name = set.metadata.name.clone();
        let uid = set.metadata.uid.clone();
        recheck_deletion_timestamp(move || {
            let (storage, namespace, name, uid) = (
                storage.clone(),
                namespace.clone(),
                name.clone(),
                uid.clone(),
            );
            async move {
                let key = build_key("statefulsets", Some(&namespace), &name);
                let fresh: StatefulSet = storage.get(&key).await?;
                if fresh.metadata.uid != uid {
                    return Err(kubernetes_rs_common::Error::Internal(format!(
                        "original StatefulSet {namespace}/{name} is gone: got uid {}, wanted {uid}",
                        fresh.metadata.uid
                    )));
                }
                Ok(fresh.metadata)
            }
        })
    }

    fn ref_manager(
        &self,
        set: &StatefulSet,
        selector: &Selector,
        resource: Arc<dyn PatchControl>,
    ) -> ControllerRefManager {
        ControllerRefManager::new(
            resource,
            set.metadata.clone(),
            selector.clone(),
            ControllerKind {
                api_version: "apps/v1".to_string(),
                kind: "StatefulSet".to_string(),
            },
            Some(self.can_adopt_fn(set)),
            Vec::new(),
        )
    }

    /// `getPodsForStatefulSet` (stateful_set.go:333-346): adopt the orphans
    /// that match the selector and are members by name, release owned pods
    /// that no longer are, and return the pods the set controls.
    async fn claim_pods(
        &self,
        set: &StatefulSet,
        selector: &Selector,
        all_pods: Vec<Pod>,
    ) -> kubernetes_rs_common::Result<Vec<Pod>> {
        let manager = self.ref_manager(
            set,
            selector,
            Arc::new(StoragePatchControl::<S, Pod>::new(
                self.storage.clone(),
                "pods",
            )),
        );
        let is_member = |pod: &ObjectMeta| is_member_of(&set.metadata.name, &pod.name);
        let (claimed, err) = manager
            .claim_objects(&all_pods, |p| &p.metadata, &[&is_member])
            .await;
        if let Some(e) = err {
            return Err(e);
        }
        Ok(claimed
            .into_iter()
            .map(|p| {
                let mut p = p.clone();
                if get_controller_of(&p.metadata).is_none() {
                    // Adopted: reflect the patch the manager sent.
                    p.metadata
                        .owner_references
                        .get_or_insert_with(Vec::new)
                        .push(OwnerReference {
                            api_version: "apps/v1".to_string(),
                            kind: "StatefulSet".to_string(),
                            name: set.metadata.name.clone(),
                            uid: set.metadata.uid.clone(),
                            controller: Some(true),
                            block_owner_deletion: Some(true),
                        });
                }
                p
            })
            .collect())
    }

    /// `adoptOrphanRevisions` (stateful_set.go:363-383) over
    /// `ListControllerRevisions` (controller_history.go:204-219).
    async fn adopt_orphan_revisions(
        &self,
        set: &StatefulSet,
        selector: &Selector,
    ) -> kubernetes_rs_common::Result<()> {
        let namespace = set.metadata.namespace.as_deref().unwrap_or("");
        let revisions: Vec<serde_json::Value> = self
            .storage
            .list(&build_prefix("controllerrevisions", Some(namespace)))
            .await?;
        let orphans: Vec<ObjectMeta> = revisions
            .into_iter()
            .filter_map(|mut r| serde_json::from_value(r["metadata"].take()).ok())
            .filter(|m: &ObjectMeta| {
                selector.matches(m.labels.as_ref()) && get_controller_of(m).is_none()
            })
            .collect();
        if orphans.is_empty() {
            return Ok(());
        }
        let manager = self
            .ref_manager(
                set,
                selector,
                Arc::new(StoragePatchControl::<S, serde_json::Value>::new(
                    self.storage.clone(),
                    "controllerrevisions",
                )),
            )
            .with_controllee_kind("ControllerRevision");
        manager.can_adopt().await?;
        for orphan in &orphans {
            manager.adopt_object(orphan).await?;
        }
        Ok(())
    }

    pub async fn reconcile(&self, statefulset: &mut StatefulSet) -> Result<()> {
        let name = &statefulset.metadata.name;
        let namespace = statefulset.metadata.namespace.as_ref().unwrap();

        // Skip reconciliation for StatefulSets being deleted — GC handles pod cleanup
        if statefulset.metadata.is_being_deleted() {
            return Ok(());
        }

        debug!("Reconciling StatefulSet {}/{}", namespace, name);

        let desired_replicas = statefulset.spec.replicas.unwrap_or(1);

        // `sync` (stateful_set.go:491-505): an invalid selector is not
        // retried; orphaned revisions are adopted before pods are claimed.
        let selector = match label_selector_as_selector(statefulset.spec.selector.as_ref()) {
            Ok(selector) => selector,
            Err(e) => {
                error!(
                    "error converting StatefulSet {}/{} selector: {}",
                    namespace, name, e
                );
                return Ok(());
            }
        };
        self.adopt_orphan_revisions(statefulset, &selector).await?;

        // `UpdateStatefulSet`: the current and update revisions, and the set
        // as each of them describes it.
        let mut revisions = list_revisions(self.storage.as_ref(), statefulset, &selector).await?;
        let StatefulSetRevisions {
            current,
            update,
            collision_count,
        } = get_stateful_set_revisions(
            &self.storage,
            statefulset,
            &mut revisions,
            &self.revision_equality_cache,
        )
        .await?;
        let current_set = apply_revision(statefulset, &current)?;
        let update_set = apply_revision(statefulset, &update)?;
        let current_revision = current.metadata.name.clone();
        let update_revision = update.metadata.name.clone();

        // Get current pods for this StatefulSet
        let pod_prefix = format!("/registry/pods/{}/", namespace);
        let all_pods: Vec<Pod> = self.storage.list(&pod_prefix).await?;
        let statefulset_pods = self.claim_pods(statefulset, &selector, all_pods).await?;

        // K8s processReplica(): delete Failed/Succeeded pods so they get recreated.
        // This matches K8s behavior where the StatefulSet controller deletes completed
        // pods and recreates them on the next sync cycle.
        let mut active_pods = Vec::new();
        // The first failed pod delete: no further pod is touched, the status is
        // still written, and the error is returned so the key is requeued
        // (`updateStatefulSet`, `performUpdate` in stateful_set_control.go).
        let mut pod_error: Option<anyhow::Error> = None;
        for pod in statefulset_pods {
            let is_terminal = matches!(
                pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                Some(Phase::Failed) | Some(Phase::Succeeded)
            );
            if pod_error.is_none() && is_terminal && pod.metadata.deletion_timestamp.is_none() {
                // Delete the terminal pod so it gets recreated. Issue a DELETE
                // rather than writing deletionTimestamp: that field is
                // immutable on update, so an api-server that enforces it
                // rejects the write and the replica is never replaced.
                // Upstream deletes a Failed/Succeeded replica the same way,
                // with default DeleteOptions
                // (pkg/controller/statefulset/stateful_set_control.go:428 ->
                // DeleteStatefulPod).
                let pod_key = build_key("pods", Some(namespace), &pod.metadata.name);
                if let Err(e) = self
                    .delete_stateful_pod(statefulset, namespace, &pod.metadata.name)
                    .await
                {
                    error!("failed to delete terminal pod {}: {}", pod_key, e);
                    pod_error = Some(e.into());
                } else {
                    info!(
                        "StatefulSet {}/{}: deleted terminal pod {} (phase: {:?})",
                        namespace,
                        name,
                        pod.metadata.name,
                        pod.status.as_ref().and_then(|s| s.phase.as_ref())
                    );
                }
                // Deliberately NOT kept below: this pod has just been asked to go
                // away, and upstream ends the sync here anyway (see below).
            } else {
                // Everything else stays — INCLUDING a terminal pod that is already
                // terminating. Dropping those was the second half of the
                // scale-down cascade (#1821): once the kubelet killed `ss-2` its
                // phase went Failed while its deletionTimestamp was set, so it
                // vanished from this list, `ss-1` became the head of the condemned
                // list, and the next reconcile deleted it — then `ss-0`. All three
                // pods got "Killing: Stopping container webserver" on the same
                // second and `[sig-apps] StatefulSet ... Scaling should happen in
                // predictable order` timed out on the ordered DELETED events.
                //
                // Upstream never drops them: `processReplica`
                // (pkg/controller/statefulset/stateful_set_control.go:426-434)
                // returns `shouldExit = true` for a Failed/Succeeded replica
                // whether or not it already carries a deletionTimestamp, so the
                // sync ends before the condemned loop runs at all; and the
                // condemned loop itself blocks on `isTerminating` (:510-518).
                // Keeping the pod visible is what lets that guard fire.
                active_pods.push(pod);
            }
        }
        let mut statefulset_pods = active_pods;

        // Sort pods by ordinal index
        sort_ascending_ordinal_by(&mut statefulset_pods, |pod| &pod.metadata.name);

        // Count only non-terminating pods as current replicas.
        // Terminating pods (deletion_timestamp set) should not prevent scale-up
        // to recreate them with the new template.
        let current_replicas = statefulset_pods
            .iter()
            .filter(|p| p.metadata.deletion_timestamp.is_none())
            .count() as i32;

        // `updateStatefulSet`: the pods in [start, end] are the replicas, the
        // other members are condemned.
        let start_ordinal = get_start_ordinal(statefulset);
        let in_range_replicas = statefulset_pods
            .iter()
            .filter(|p| p.metadata.deletion_timestamp.is_none())
            .filter(|p| pod_in_ordinal_range(statefulset, &p.metadata.name))
            .count() as i32;
        let has_condemned = statefulset_pods
            .iter()
            .any(|p| !pod_in_ordinal_range(statefulset, &p.metadata.name));

        debug!(
            "StatefulSet {}/{}: desired={}, current={}",
            namespace, name, desired_replicas, current_replicas
        );

        let is_ordered_ready = statefulset
            .spec
            .pod_management_policy
            .as_ref()
            .map(|p| p == "OrderedReady")
            .unwrap_or(true);

        // Extract partition for rolling update — pods below partition use current (old) template
        let partition = statefulset
            .spec
            .update_strategy
            .as_ref()
            .and_then(|s| s.rolling_update.as_ref())
            .and_then(|ru| ru.partition)
            .unwrap_or(0);

        // `processReplica`'s claim invariants, then `fixPodClaim` over the
        // condemned pods: a claim has its ownerReferences before its pod goes.
        self.sync_claims(statefulset, &statefulset_pods, is_ordered_ready)
            .await?;

        // Scale up or down
        if pod_error.is_none() && in_range_replicas < desired_replicas {
            // Scale up: create any missing pods in ordinal order.
            // During rolling updates, gaps can appear at any ordinal (not just at the end),
            // so we check every ordinal of the range.
            for i in start_ordinal..start_ordinal.saturating_add(desired_replicas) {
                let pod_name = get_pod_name(name, i);
                let pod_key = build_key("pods", Some(namespace), &pod_name);
                // `processReplica` (stateful_set_control.go): an existing pod
                // is not created again; a terminating one is waited for under
                // monotonic (OrderedReady) management.
                if let Ok(pod) = self.storage.get::<Pod>(&pod_key).await {
                    if pod.metadata.deletion_timestamp.is_some() && is_ordered_ready {
                        break;
                    }
                    continue;
                }
                // For OrderedReady policy, check that the previous pod is Ready before
                // creating the next one. If it's not ready, halt scaling.
                if is_ordered_ready && i > start_ordinal {
                    let prev_pod_name = get_pod_name(name, i - 1);
                    let prev_pod_key = build_key("pods", Some(namespace), &prev_pod_name);
                    match self.storage.get::<Pod>(&prev_pod_key).await {
                        Ok(prev_pod) => {
                            let is_ready = prev_pod
                                .status
                                .as_ref()
                                .and_then(|s| s.conditions.as_ref())
                                .map(|conditions| {
                                    conditions
                                        .iter()
                                        .any(|c| c.condition_type == "Ready" && c.status == "True")
                                })
                                .unwrap_or(false);

                            if !is_ready {
                                info!(
                                    "StatefulSet {}: pod {} not ready, halting scale-up",
                                    name, prev_pod_name
                                );
                                break;
                            }
                        }
                        Err(_) => {
                            // Previous pod doesn't exist yet
                            info!(
                                "StatefulSet {}: pod {} not found, halting scale-up",
                                name, prev_pod_name
                            );
                            break;
                        }
                    }
                }

                // "If a pod has a stale PVC, no more work can be done this
                // round."
                if self.pod_claim_is_stale(statefulset, i, namespace).await? {
                    break;
                }

                // Ensure PVCs exist for this ordinal before creating the pod
                self.ensure_pvcs_for_ordinal(statefulset, i, namespace)
                    .await?;
                // `newVersionedStatefulSetPod`
                // (stateful_set_utils.go): pods the rollout has not reached
                // are created from the current revision. The type is only
                // checked without `rollingUpdate`: upstream's condition is
                // `type && nil-case || non-nil-case` (`&&` binds first).
                let strategy = statefulset.spec.update_strategy.as_ref();
                let rolling_update = strategy.and_then(|s| s.rolling_update.as_ref());
                let use_current = match rolling_update {
                    Some(rolling_update) => {
                        i - start_ordinal < rolling_update.partition.unwrap_or(0)
                    }
                    None => {
                        strategy.and_then(|s| s.strategy_type.as_deref()) == Some("RollingUpdate")
                            && i - start_ordinal
                                < statefulset
                                    .status
                                    .as_ref()
                                    .and_then(|s| s.current_replicas)
                                    .unwrap_or(0)
                    }
                };
                let (set, revision) = if use_current {
                    (&current_set, &current_revision)
                } else {
                    (&update_set, &update_revision)
                };
                self.create_pod(set, i, namespace, revision).await?;
                info!("Created pod {}-{}", name, i);
                // "Set PVC policy as much as is possible at this point."
                let pod_key = build_key("pods", Some(namespace), &pod_name);
                let pod: Pod = self.storage.get(&pod_key).await?;
                self.update_pod_claims_for_retention_policy(statefulset, &pod)
                    .await?;
            }
        } else if pod_error.is_none() && has_condemned {
            // Scale down following K8s processCondemned() logic:
            // Pods outside the ordinal range are "condemned" (to be deleted).
            // Process them in REVERSE ordinal order (highest first).
            // For OrderedReady policy, enforce:
            //   - If any pod is terminating, BLOCK (wait for it)
            //   - Find the first unhealthy pod (lowest ordinal, any pod not Running+Ready)
            //   - A condemned pod can only be deleted if:
            //     a) It IS Running and Ready, OR
            //     b) It IS the firstUnhealthyPod (the one with lowest ordinal among unhealthy)
            //   - Delete at most ONE pod per reconcile cycle

            // Find the first unhealthy pod across ALL pods (lowest ordinal first)
            let first_unhealthy_name = if is_ordered_ready {
                statefulset_pods.iter().find_map(|p| {
                    let is_ready = p
                        .status
                        .as_ref()
                        .and_then(|s| s.conditions.as_ref())
                        .map(|conds| {
                            conds
                                .iter()
                                .any(|c| c.condition_type == "Ready" && c.status == "True")
                        })
                        .unwrap_or(false);
                    let is_running = matches!(
                        p.status.as_ref().and_then(|s| s.phase.as_ref()),
                        Some(Phase::Running)
                    );
                    if (!is_ready || !is_running) && p.metadata.deletion_timestamp.is_none() {
                        Some(p.metadata.name.clone())
                    } else {
                        None
                    }
                })
            } else {
                None
            };

            // Process condemned pods in reverse ordinal order
            let mut condemned: Vec<&Pod> = statefulset_pods
                .iter()
                .filter(|p| !pod_in_ordinal_range(statefulset, &p.metadata.name))
                .collect();
            sort_descending_ordinal_by(&mut condemned, |p| &p.metadata.name);

            // Upstream `processCondemned`
            // (pkg/controller/statefulset/stateful_set_control.go:508-535) and
            // `runForAll` (:537-549):
            //
            // * monotonic (OrderedReady): `shouldExit = true` from EVERY branch, and
            //   `runForAll` stops on the first one. Exactly ONE condemned pod is
            //   processed per sync, whatever the outcome: blocked, skipped,
            //   deleted, or failed to delete. A terminating pod blocks (:510-518).
            //   (This used to fall through to the next, lower ordinal when the
            //   freshly-read pod was already terminating, the delete errored or
            //   the pod was gone; against a vanilla api-server the reconcile list
            //   is a moment stale, so a 3->0 scale-down killed all three pods in
            //   one second, out of order (#1821).)
            // * Parallel (burst, `!monotonic`): `processCondemned` returns
            //   `(false, nil)` for a terminating pod so the batch keeps going, and
            //   `runForAll` runs `slowStartBatch(1, len(condemned), fn)` over ALL
            //   condemned pods (#1822). A failing batch stops the rest and the
            //   errors are aggregated (:351-356).
            //
            // No expectations here: upstream's StatefulSet controller has none,
            // and the re-read below keeps a stale list from re-deleting a pod.
            if is_ordered_ready {
                if let Some(pod) = condemned.first() {
                    let blocked = Self::condemned_blocked(pod, true, first_unhealthy_name.as_ref());
                    if let Err(e) = self
                        .delete_condemned_pod(
                            statefulset,
                            namespace,
                            pod,
                            blocked,
                            current_replicas,
                            desired_replicas,
                        )
                        .await
                    {
                        error!("failed to delete pod {}: {}", pod.metadata.name, e);
                        pod_error = Some(e);
                    }
                }
            } else {
                // `processCondemned` skips (not blocks) a terminating pod.
                let targets: Vec<&Pod> = condemned
                    .iter()
                    .copied()
                    .filter(|p| p.metadata.deletion_timestamp.is_none())
                    .collect();
                let mut next = 0usize;
                for batch in slow_start_batches_capped(
                    targets.len(),
                    SLOW_START_INITIAL_BATCH_SIZE,
                    MAX_BATCH_SIZE,
                ) {
                    let results =
                        futures::future::join_all(targets[next..next + batch].iter().map(|pod| {
                            self.delete_condemned_pod(
                                statefulset,
                                namespace,
                                pod,
                                false,
                                current_replicas,
                                desired_replicas,
                            )
                        }))
                        .await;
                    next += batch;
                    let mut errors: Vec<anyhow::Error> =
                        results.into_iter().filter_map(|r| r.err()).collect();
                    if !errors.is_empty() {
                        error!(
                            "StatefulSet {}/{}: {} condemned pod delete(s) failed, stopping the batch: {}",
                            namespace,
                            name,
                            errors.len(),
                            errors
                                .iter()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>()
                                .join("; ")
                        );
                        pod_error = Some(errors.swap_remove(0));
                        break;
                    }
                }
            }
        }

        // Rolling update: if replica count matches but pods have old revision, delete one at a time.
        // The controller will recreate them with the new template on the next reconcile.
        // Skip if updateStrategy is OnDelete (user must manually delete pods to trigger update).
        let update_strategy = statefulset
            .spec
            .update_strategy
            .as_ref()
            .and_then(|s| s.strategy_type.as_deref())
            .unwrap_or("RollingUpdate");

        if pod_error.is_none()
            && current_replicas == desired_replicas
            && desired_replicas > 0
            && update_strategy == "RollingUpdate"
        {
            debug!(
                "StatefulSet {}/{}: rolling update check, update_revision={}",
                namespace, name, update_revision
            );

            // Check pods in reverse order for rolling update.
            // Only update pods with ordinal >= partition.
            // For each pod: if it has a stale revision AND is Ready (or at least Running),
            // delete it so it gets recreated with the new template.
            // If the most recently deleted pod's replacement is not yet Ready, wait before
            // deleting the next one.
            let mut deleted_one = false;
            let min_ready_seconds_for_update =
                statefulset.spec.min_ready_seconds.unwrap_or(0).max(0);
            for pod in statefulset_pods.iter().rev() {
                let ordinal = get_ordinal(&pod.metadata.name);

                // Only replicas from `start + partition` up are updated.
                if !pod_in_ordinal_range(statefulset, &pod.metadata.name)
                    || ordinal - start_ordinal < partition
                {
                    continue;
                }

                let pod_revision = pod
                    .metadata
                    .labels
                    .as_ref()
                    .and_then(|l| l.get("controller-revision-hash"))
                    .map(|s| s.as_str())
                    .unwrap_or("");
                debug!(
                    "StatefulSet {}/{}: pod {} revision={} vs update_revision={}",
                    namespace, name, pod.metadata.name, pod_revision, update_revision
                );
                if pod_revision != update_revision {
                    // Check if this pod is at least Running or Ready — don't delete pods
                    // that haven't even started yet (prevents cascading deletions during initial creation)
                    let pod_phase = pod.status.as_ref().and_then(|s| s.phase.as_ref());
                    let pod_is_active =
                        matches!(pod_phase, Some(Phase::Running) | Some(Phase::Pending));
                    let pod_is_ready = pod
                        .status
                        .as_ref()
                        .and_then(|s| s.conditions.as_ref())
                        .map(|c| {
                            c.iter()
                                .any(|cond| cond.condition_type == "Ready" && cond.status == "True")
                        })
                        .unwrap_or(false);

                    // Delete pods with stale revision using graceful termination
                    // (set deletionTimestamp instead of direct delete, so the kubelet
                    // can perform cleanup and the pod gets properly recreated).
                    // Empty revision means newly created — skip those.
                    if !pod_revision.is_empty() && (pod_is_ready || pod_is_active) {
                        let pod_key = format!("/registry/pods/{}/{}", namespace, pod.metadata.name);
                        if pod.metadata.deletion_timestamp.is_none() {
                            // Same as scale-down: DELETE, never stamp. Upstream
                            // rolls pods by deleting them
                            // (stateful_set_control.go:721 ->
                            // DeleteStatefulPod) and recreating at the new
                            // revision.
                            if let Err(e) = self
                                .delete_stateful_pod(statefulset, namespace, &pod.metadata.name)
                                .await
                            {
                                error!("failed to delete pod {} for update: {}", pod_key, e);
                                pod_error = Some(e.into());
                            } else {
                                info!(
                                    "Rolling update: deleted pod {} (old revision {}, update revision {})",
                                    pod.metadata.name, pod_revision, update_revision
                                );
                            }
                        }
                        deleted_one = true;
                        break; // Delete one at a time for OrderedReady rolling updates
                    }
                }
                // Upstream, still inside the same ordinal loop
                // (pkg/controller/statefulset/stateful_set_control.go:743-749,
                // `updateStatefulSet`): "wait for unavailable Pods on update".
                // A pod already at the update revision that is terminating or
                // not yet available (`isUnavailable`,
                // stateful_set_utils.go:491) ends the sync, so the next lower
                // ordinal is never replaced while this replacement is coming up.
                // (MaxUnavailableStatefulSet is Beta default-off in 1.35, so
                // maxUnavailable is always 1.)
                if pod_revision == update_revision
                    && (pod.metadata.deletion_timestamp.is_some()
                        || !Self::is_pod_available(pod, min_ready_seconds_for_update))
                {
                    debug!(
                        "StatefulSet {}/{}: waiting for pod {} to become available",
                        namespace, name, pod.metadata.name
                    );
                    break;
                }
            }
            let _ = deleted_one;
        }

        // Re-fetch and recount pods after create/delete operations to get accurate status
        let pod_prefix = format!("/registry/pods/{}/", namespace);
        let all_pods_after: Vec<Pod> = self.storage.list(&pod_prefix).await?;

        let statefulset_pods_after = self
            .claim_pods(statefulset, &selector, all_pods_after)
            .await?;

        // K8s computeReplicaStatus() counts differently per field:
        // - replicas: isCreated(pod) — includes terminating pods
        // - readyReplicas: isRunningAndReady(pod) — Running + Ready condition
        // - availableReplicas: isRunningAndAvailable(pod, minReadySeconds)
        // - currentReplicas/updatedReplicas: isCreated && !isTerminating && revision match
        // See: pkg/controller/statefulset/stateful_set_control.go:370-399
        let is_created =
            |pod: &&Pod| -> bool { pod.status.as_ref().and_then(|s| s.phase.as_ref()).is_some() };
        let is_terminating = |pod: &&Pod| -> bool { pod.metadata.deletion_timestamp.is_some() };
        let is_running_and_ready = |pod: &&Pod| -> bool {
            matches!(
                pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                Some(Phase::Running)
            ) && pod
                .status
                .as_ref()
                .and_then(|s| s.conditions.as_ref())
                .is_some_and(|conditions| {
                    conditions
                        .iter()
                        .any(|c| c.condition_type == "Ready" && c.status == "True")
                })
        };
        let is_ready = |pod: &&Pod| -> bool {
            // K8s isRunningAndReady excludes terminating pods so that a pod
            // marked for graceful deletion drops out of readyReplicas
            // immediately. Conformance tests for SS eviction/scale-down rely
            // on this — see pkg/controller/statefulset/stateful_set_utils.go.
            !is_terminating(pod) && is_running_and_ready(pod)
        };

        // replicas = created pods excluding those being terminated.
        // K8s historically counted all created pods, but conformance tests for
        // StatefulSet eviction/scale-down observe replicas decrement as soon as
        // deletionTimestamp is set (graceful termination), not only when the
        // pod is fully removed. Counting terminating pods here causes the
        // scale-down test to flap on `status.replicas` and the eviction tests
        // to fail on PDB recalculation timing.
        let final_current_replicas = statefulset_pods_after
            .iter()
            .filter(|p| is_created(p) && !is_terminating(p))
            .count() as i32;
        // readyReplicas = Running + Ready (non-terminating implied by Running phase)
        let final_ready_pods = statefulset_pods_after
            .iter()
            .filter(|p| is_ready(p))
            .count() as i32;
        // availableReplicas = pods that have been Ready for at least
        // `spec.minReadySeconds`. K8s computes this via IsPodAvailable
        // (pkg/api/v1/pod/util.go), which looks at the Ready condition's
        // `lastTransitionTime` and checks whether the elapsed wall-clock
        // duration meets the threshold. When `minReadySeconds` is zero (the
        // default) every ready pod is immediately available.
        let min_ready_seconds = statefulset.spec.min_ready_seconds.unwrap_or(0).max(0);
        let now = chrono::Utc::now();
        let is_available = |pod: &&Pod| -> bool {
            if !is_ready(pod) {
                return false;
            }
            if min_ready_seconds == 0 {
                return true;
            }
            let ready_since = pod
                .status
                .as_ref()
                .and_then(|s| s.conditions.as_ref())
                .and_then(|conds| {
                    conds
                        .iter()
                        .find(|c| c.condition_type == "Ready" && c.status == "True")
                        .and_then(|c| c.last_transition_time)
                });
            match ready_since {
                Some(ts) => now.signed_duration_since(ts).num_seconds() >= min_ready_seconds as i64,
                // No transition timestamp means we can't prove the pod has met
                // the threshold yet — treat as not-available.
                None => false,
            }
        };
        let final_available_pods = statefulset_pods_after
            .iter()
            .filter(|p| is_available(p))
            .count() as i32;

        // K8s: currentReplicas/updatedReplicas only count isCreated && !isTerminating pods
        let updated_count = statefulset_pods_after
            .iter()
            .filter(|pod| {
                is_created(pod)
                    && !is_terminating(pod)
                    && pod
                        .metadata
                        .labels
                        .as_ref()
                        .and_then(|l| l.get("controller-revision-hash"))
                        .map(|h| h == &update_revision)
                        .unwrap_or(false)
            })
            .count() as i32;

        let current_rev_count = statefulset_pods_after
            .iter()
            .filter(|pod| {
                is_created(pod)
                    && !is_terminating(pod)
                    && pod
                        .metadata
                        .labels
                        .as_ref()
                        .and_then(|l| l.get("controller-revision-hash"))
                        .map(|h| h == &current_revision)
                        .unwrap_or(false)
            })
            .count() as i32;

        // `completeRollingUpdate` (stateful_set_control.go): the current
        // revision moves only once every replica is updated and ready.
        let complete = statefulset
            .spec
            .update_strategy
            .as_ref()
            .and_then(|s| s.strategy_type.as_deref())
            .unwrap_or("RollingUpdate")
            == "RollingUpdate"
            && updated_count == desired_replicas
            // `status.ReadyReplicas` and `status.Replicas` as
            // `computeReplicaStatus` counts them, terminating pods included.
            && statefulset_pods_after
                .iter()
                .filter(|p| is_running_and_ready(p))
                .count() as i32
                == desired_replicas
            && statefulset_pods_after
                .iter()
                .filter(|p| is_created(p))
                .count() as i32
                == desired_replicas;
        let (current_revision, current_rev_count) = if complete {
            (update_revision.clone(), updated_count)
        } else {
            (current_revision.clone(), current_rev_count)
        };

        // Preserve existing conditions of unknown types — the StatefulSet controller
        // doesn't manage any condition types itself, so keep ALL existing conditions.
        // This prevents overwriting conditions set via PUT /status (e.g. "StatusUpdate"
        // condition from conformance tests).
        let existing_conditions = statefulset
            .status
            .as_ref()
            .and_then(|s| s.conditions.clone());

        let new_status = Some(StatefulSetStatus {
            replicas: final_current_replicas,
            ready_replicas: Some(final_ready_pods),
            current_replicas: Some(current_rev_count),
            updated_replicas: Some(updated_count),
            available_replicas: Some(final_available_pods),
            collision_count: Some(collision_count),
            observed_generation: statefulset.metadata.generation,
            current_revision: Some(current_revision),
            update_revision: Some(update_revision),
            conditions: existing_conditions,
        });

        // Only write status if it actually changed to avoid unnecessary storage writes
        // that trigger watch events and cause feedback loops
        if statefulset.status != new_status {
            statefulset.status = new_status;
            let key = format!("/registry/statefulsets/{}/{}", namespace, name);
            // Status subresource (a full-object PUT strips `.status` through
            // the api-server), conditional on the resourceVersion of the
            // StatefulSet this sync read: upstream `updateStatefulSetStatus`
            // (pkg/controller/statefulset/stateful_set_control.go) writes
            // through `statusUpdater.UpdateStatefulSetStatus` -> `UpdateStatus`
            // on the set it was handed. A Conflict propagates so the worker
            // requeues rate-limited (#2153).
            self.storage.update_status_cas(&key, statefulset).await?;
        }

        let truncated = truncate_history(
            self.storage.as_ref(),
            statefulset,
            &statefulset_pods_after,
            &revisions,
            &current,
            &update,
        )
        .await;
        if let Some(e) = pod_error {
            return Err(e);
        }
        truncated?;

        // `syncStatefulSet` (stateful_set.go:525-536): plan the next
        // availability check.
        if min_ready_seconds > 0 && final_ready_pods != final_available_pods {
            let pods: Vec<&Pod> = statefulset_pods_after.iter().collect();
            let delay = find_min_next_pod_availability_check(
                &pods,
                min_ready_seconds,
                now,
                chrono::Utc::now(),
            )
            .unwrap_or(Duration::from_secs(min_ready_seconds as u64));
            let key = format!(
                "statefulsets/{}/{}",
                statefulset.metadata.namespace.as_deref().unwrap_or(""),
                statefulset.metadata.name
            );
            self.queue.add_after(key, delay).await;
        }

        Ok(())
    }

    /// Whether `processCondemned` (stateful_set_control.go:508-535) refuses to
    /// delete this condemned pod right now. A terminating pod blocks only under
    /// `monotonic`; the Ready/first-unhealthy gates are monotonic-only too.
    /// `isRunningAndAvailable` (stateful_set_utils.go:461 ->
    /// `podutil.IsPodAvailable`): Ready, and Ready for at least
    /// `minReadySeconds`.
    fn is_pod_available(pod: &Pod, min_ready_seconds: i32) -> bool {
        let ready_since = pod
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .and_then(|conds| {
                conds
                    .iter()
                    .find(|c| c.condition_type == "Ready" && c.status == "True")
            });
        let Some(cond) = ready_since else {
            return false;
        };
        if min_ready_seconds == 0 {
            return true;
        }
        match cond.last_transition_time {
            Some(ts) => {
                chrono::Utc::now().signed_duration_since(ts).num_seconds()
                    >= min_ready_seconds as i64
            }
            None => false,
        }
    }

    fn condemned_blocked(
        pod: &Pod,
        monotonic: bool,
        first_unhealthy_name: Option<&String>,
    ) -> bool {
        if pod.metadata.deletion_timestamp.is_some() {
            return monotonic;
        }
        if !monotonic {
            return false;
        }
        let is_ready = pod
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .map(|conds| {
                conds
                    .iter()
                    .any(|c| c.condition_type == "Ready" && c.status == "True")
            })
            .unwrap_or(false);
        let is_running = matches!(
            pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Running)
        );
        // Can only delete if Ready+Running OR the firstUnhealthyPod.
        !(is_ready && is_running) && first_unhealthy_name != Some(&pod.metadata.name)
    }

    /// `DeleteStatefulPod` for one condemned pod
    /// (pkg/controller/statefulset/stateful_pod_control.go:97).
    ///
    /// The re-read is a safety net against a stale list (never re-delete a pod
    /// that is already terminating). It must NOT steer control flow.
    async fn delete_condemned_pod(
        &self,
        statefulset: &StatefulSet,
        namespace: &str,
        pod: &Pod,
        blocked: bool,
        current_replicas: i32,
        desired_replicas: i32,
    ) -> Result<()> {
        if blocked {
            debug!(
                "StatefulSet pod {}/{}: scale-down blocked (terminating, or waiting on an unhealthy lower pod)",
                namespace, pod.metadata.name
            );
            return Ok(());
        }
        let pod_key = build_key("pods", Some(namespace), &pod.metadata.name);
        match self.storage.get::<Pod>(&pod_key).await {
            Ok(pod_to_delete) => {
                if pod_to_delete.metadata.deletion_timestamp.is_none() {
                    // DELETE the pod; do NOT write deletionTimestamp (it is
                    // immutable on update; an api-server rejects us stamping it).
                    // The graceful variant keeps terminationGracePeriodSeconds.
                    self.delete_stateful_pod(statefulset, namespace, &pod.metadata.name)
                        .await?;
                    info!(
                        "Scale down: deleted pod {} ({} -> {})",
                        pod.metadata.name, current_replicas, desired_replicas
                    );
                }
            }
            Err(_) => {
                info!("Scale down: pod {} already gone", pod.metadata.name);
            }
        }
        Ok(())
    }

    fn volume_claim_template_volumes(
        statefulset: &StatefulSet,
        ordinal: i32,
    ) -> Vec<kubernetes_rs_common::resources::Volume> {
        let Some(templates) = statefulset.spec.volume_claim_templates.as_ref() else {
            return Vec::new();
        };
        templates
            .iter()
            .filter_map(|t| {
                let claim_name = get_persistent_volume_claim_name(
                    &statefulset.metadata.name,
                    &t.metadata.name,
                    ordinal,
                );
                serde_json::from_value(serde_json::json!({
                    "name": t.metadata.name,
                    "persistentVolumeClaim": {"claimName": claim_name},
                }))
                .ok()
            })
            .collect()
    }

    /// Return the name of the cluster's default StorageClass (the one annotated
    /// `storageclass.kubernetes.io/is-default-class=true`, or the beta variant),
    /// if any. Used to default `volumeClaimTemplate` PVCs that don't set a
    /// `storageClassName`, matching the api-server's DefaultStorageClass
    /// admission. `namespace` is accepted only for log context.
    async fn default_storage_class_name(&self, namespace: &str) -> Option<String> {
        let storage_classes: Vec<kubernetes_rs_common::resources::StorageClass> = self
            .storage
            .list("/registry/storageclasses/")
            .await
            .unwrap_or_default();
        for sc in storage_classes {
            if let Some(annotations) = &sc.metadata.annotations {
                if annotations.get("storageclass.kubernetes.io/is-default-class")
                    == Some(&"true".to_string())
                    || annotations.get("storageclass.beta.kubernetes.io/is-default-class")
                        == Some(&"true".to_string())
                {
                    info!(
                        "Defaulting StatefulSet PVC in {} to storage class '{}'",
                        namespace, sc.metadata.name
                    );
                    return Some(sc.metadata.name.clone());
                }
            }
        }
        None
    }

    async fn ensure_pvcs_for_ordinal(
        &self,
        statefulset: &StatefulSet,
        ordinal: i32,
        namespace: &str,
    ) -> Result<()> {
        let pod_name = get_pod_name(&statefulset.metadata.name, ordinal);
        let mut errors: Vec<String> = Vec::new();
        if let Some(ref templates) = statefulset.spec.volume_claim_templates {
            for template in templates {
                let pvc_name = get_persistent_volume_claim_name(
                    &statefulset.metadata.name,
                    &template.metadata.name,
                    ordinal,
                );
                let key = build_key("persistentvolumeclaims", Some(namespace), &pvc_name);

                match self.storage.get::<PersistentVolumeClaim>(&key).await {
                    Ok(pvc) => {
                        if pvc.metadata.deletion_timestamp.is_some() {
                            errors.push(format!("pvc {pvc_name} is being deleted"));
                        }
                        continue;
                    }
                    Err(kubernetes_rs_common::Error::NotFound(_)) => {}
                    Err(e) => {
                        errors.push(format!("failed to retrieve PVC {pvc_name}: {e}"));
                        self.record_claim_event(
                            statefulset,
                            &pod_name,
                            &pvc_name,
                            Some(&e.to_string()),
                        )
                        .await;
                        continue;
                    }
                }

                // Create PVC from template
                let mut pvc_metadata =
                    ObjectMeta::new(&pvc_name).with_namespace(namespace.to_string());

                // Copy labels and annotations from template metadata
                // `getPersistentVolumeClaims`: plus the selector's labels, and
                // no owner (the retention policy decides that).
                pvc_metadata.labels = template.metadata.labels.clone();
                if let Some(match_labels) = statefulset
                    .spec
                    .selector
                    .as_ref()
                    .and_then(|s| s.match_labels.clone())
                {
                    pvc_metadata
                        .labels
                        .get_or_insert_with(Default::default)
                        .extend(match_labels);
                }
                if let Some(ref tmpl_annotations) = template.metadata.annotations {
                    pvc_metadata.annotations = Some(tmpl_annotations.clone());
                }

                // Apply DefaultStorageClass defaulting. The api-server runs this
                // admission on PVCs created via the REST handler, but the
                // StatefulSet controller writes volumeClaimTemplate PVCs straight
                // to storage — so without this the PVC keeps the template's unset
                // storageClassName, the dynamic provisioner never claims it, the
                // PVC never binds, and the pod starts with the volume unmounted
                // (StatefulSet pods then never become Ready). Mirrors
                // api-server `admission::set_default_storage_class`.
                let mut pvc_spec = template.spec.clone();
                if pvc_spec.storage_class_name.is_none() {
                    if let Some(default_sc) = self.default_storage_class_name(namespace).await {
                        pvc_spec.storage_class_name = Some(default_sc);
                    }
                }

                let pvc = PersistentVolumeClaim {
                    type_meta: TypeMeta {
                        kind: "PersistentVolumeClaim".to_string(),
                        api_version: "v1".to_string(),
                    },
                    metadata: pvc_metadata,
                    spec: pvc_spec,
                    status: None,
                };

                match self.storage.create(&key, &pvc).await {
                    Ok(_) => {
                        info!(
                            "Created PVC {} for StatefulSet {}/{}",
                            pvc_name, namespace, statefulset.metadata.name
                        );
                        self.record_claim_event(statefulset, &pod_name, &pvc_name, None)
                            .await;
                    }
                    Err(e) => {
                        errors.push(format!("failed to create PVC {pvc_name}: {e}"));
                        if !matches!(e, kubernetes_rs_common::Error::AlreadyExists(_)) {
                            self.record_claim_event(
                                statefulset,
                                &pod_name,
                                &pvc_name,
                                Some(&e.to_string()),
                            )
                            .await;
                        }
                    }
                }
            }
        }
        if errors.is_empty() {
            return Ok(());
        }
        // `utilerrors.NewAggregate`, then `CreateStatefulPod` reports the pod.
        let error = match errors.as_slice() {
            [only] => only.clone(),
            _ => format!("[{}]", errors.join(", ")),
        };
        self.record_pod_event("Create", statefulset, &pod_name, Some(&error))
            .await;
        Err(anyhow::anyhow!(error))
    }

    /// The claims of the pod named `pod_name`, in template order; a claim that
    /// does not exist yet is left out.
    async fn pod_claims(
        &self,
        set: &StatefulSet,
        pod_name: &str,
        namespace: &str,
    ) -> Result<Vec<PersistentVolumeClaim>> {
        let mut claims = Vec::new();
        for template in set.spec.volume_claim_templates.iter().flatten() {
            let claim_name = get_persistent_volume_claim_name(
                &set.metadata.name,
                &template.metadata.name,
                get_ordinal(pod_name),
            );
            let key = build_key("persistentvolumeclaims", Some(namespace), &claim_name);
            match self.storage.get::<PersistentVolumeClaim>(&key).await {
                Ok(claim) => claims.push(claim),
                Err(kubernetes_rs_common::Error::NotFound(_)) => {}
                Err(e) => {
                    return Err(anyhow::anyhow!(
                        "Could not retrieve claim {claim_name} for {pod_name} when checking PVC \
                         deletion policy: {e}"
                    ))
                }
            }
        }
        Ok(claims)
    }

    /// `PodClaimIsStale`, for the pod about to be created: under
    /// `whenScaled=Delete` a claim still owned by an earlier pod of that name
    /// is about to be collected. The new pod has no UID yet, so any reference
    /// to its name is stale.
    async fn pod_claim_is_stale(
        &self,
        set: &StatefulSet,
        ordinal: i32,
        namespace: &str,
    ) -> Result<bool> {
        if !claim_retention_policy(set).1 {
            return Ok(false);
        }
        let mut pod = ObjectMeta::new(get_pod_name(&set.metadata.name, ordinal));
        pod.uid = String::new();
        let claims = self.pod_claims(set, &pod.name, namespace).await?;
        Ok(claims.iter().any(|claim| has_stale_pod_ref(claim, &pod)))
    }

    /// `UpdatePodClaimForRetentionPolicy`, writing only the claims that
    /// `isClaimOwnerUpToDate` rejects.
    async fn update_pod_claims_for_retention_policy(
        &self,
        set: &StatefulSet,
        pod: &Pod,
    ) -> Result<()> {
        let namespace = set.metadata.namespace.as_deref().unwrap_or_default();
        let in_range = pod_in_ordinal_range(set, &pod.metadata.name);
        let result: Result<()> = async {
            for mut claim in self.pod_claims(set, &pod.metadata.name, namespace).await? {
                let claim_name = claim.metadata.name.clone();
                if has_unexpected_controller(&claim, set, pod) {
                    let message = format!(
                        "PersistentVolumeClaim {claim_name} has a conflicting OwnerReference \
                         that acts as a manging controller, the retention policy is ignored for \
                         this claim"
                    );
                    self.record_set_event(
                        set,
                        EventType::Warning,
                        "ConflictingController",
                        &message,
                    )
                    .await;
                }
                if is_claim_owner_up_to_date(&claim, set, pod, in_range) {
                    continue;
                }
                update_claim_owner_ref_for_set_and_pod(&mut claim, set, pod, in_range);
                let key = build_key("persistentvolumeclaims", Some(namespace), &claim_name);
                self.storage.update(&key, &claim).await.map_err(|e| {
                    anyhow::anyhow!(
                        "could not update claim {claim_name} for delete policy ownerRefs: {e}"
                    )
                })?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = &result {
            self.record_pod_event("Update", set, &pod.metadata.name, Some(&e.to_string()))
                .await;
        }
        result
    }

    /// The claim half of `processReplica` for the pods that exist, then
    /// `fixPodClaim` for the condemned ones (stateful_set_control.go). Under
    /// monotonic management the first unhealthy replica ends the walk, as
    /// upstream's does, before any condemned pod.
    async fn sync_claims(&self, set: &StatefulSet, pods: &[Pod], monotonic: bool) -> Result<()> {
        if set
            .spec
            .volume_claim_templates
            .as_ref()
            .is_none_or(|t| t.is_empty())
        {
            return Ok(());
        }
        let namespace = set.metadata.namespace.as_deref().unwrap_or_default();
        let (replicas, condemned): (Vec<&Pod>, Vec<&Pod>) = pods
            .iter()
            .partition(|p| pod_in_ordinal_range(set, &p.metadata.name));
        let min_ready_seconds = set.spec.min_ready_seconds.unwrap_or(0);
        for (ordinal, pod) in (get_start_ordinal(set)..).zip(replicas) {
            let pending = matches!(
                pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                None | Some(Phase::Pending)
            );
            if pending {
                // `createMissingPersistentVolumeClaims`.
                self.ensure_pvcs_for_ordinal(set, get_ordinal(&pod.metadata.name), namespace)
                    .await?;
                self.update_pod_claims_for_retention_policy(set, pod)
                    .await?;
            }
            if monotonic
                && (get_ordinal(&pod.metadata.name) != ordinal
                    || pod.metadata.deletion_timestamp.is_some()
                    || !matches!(
                        pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                        Some(Phase::Running)
                    )
                    || !Self::is_pod_available(pod, min_ready_seconds))
            {
                return Ok(());
            }
            self.update_pod_claims_for_retention_policy(set, pod)
                .await?;
        }
        for pod in condemned {
            self.update_pod_claims_for_retention_policy(set, pod)
                .await?;
        }
        Ok(())
    }

    async fn create_pod(
        &self,
        statefulset: &StatefulSet,
        ordinal: i32,
        namespace: &str,
        revision: &str,
    ) -> Result<()> {
        let statefulset_name = &statefulset.metadata.name;
        let pod_name = get_pod_name(statefulset_name, ordinal);

        // Create pod from template
        let template = &statefulset.spec.template;
        let mut labels = template
            .metadata
            .as_ref()
            .and_then(|m| m.labels.clone())
            .unwrap_or_default();
        insert_identity_labels(&mut labels, &pod_name, ordinal);
        labels.insert(
            STATEFUL_SET_REVISION_LABEL.to_string(),
            revision.to_string(),
        );

        let mut metadata = kubernetes_rs_common::types::ObjectMeta::new(pod_name.clone())
            .with_namespace(namespace.to_string())
            .with_labels(labels)
            .with_owner_reference(OwnerReference {
                api_version: "apps/v1".to_string(),
                kind: "StatefulSet".to_string(),
                name: statefulset_name.clone(),
                uid: statefulset.metadata.uid.clone(),
                controller: Some(true),
                block_owner_deletion: Some(true),
            });

        if let Some(template_meta) = &template.metadata {
            if let Some(ref annotations) = template_meta.annotations {
                metadata.annotations = Some(annotations.clone());
            }
            metadata.finalizers = template_meta.finalizers.clone();
        }

        // Stamp `pod.spec.subdomain` from `statefulset.spec.serviceName` and
        // `pod.spec.hostname` from the pod name so the headless governing
        // Service generates per-pod DNS A records under
        // `<pod>.<serviceName>.<ns>.svc.cluster.local`.
        // Mirrors upstream initIdentity() in
        // pkg/controller/statefulset/stateful_set_utils.go.
        let mut pod_spec = template.spec.clone();
        pod_spec.hostname = Some(pod_name.clone());
        // Unconditional: an empty serviceName clears the template's subdomain.
        pod_spec.subdomain =
            Some(statefulset.spec.service_name.clone()).filter(|name| !name.is_empty());

        // Inject a persistentVolumeClaim pod volume per volumeClaimTemplate so the
        // template's volumeMounts have a backing volume (mirrors updateStorage).
        let pvc_volumes = Self::volume_claim_template_volumes(statefulset, ordinal);
        if !pvc_volumes.is_empty() {
            let vols = pod_spec.volumes.get_or_insert_with(Vec::new);
            for v in pvc_volumes {
                if !vols.iter().any(|existing| existing.name == v.name) {
                    vols.push(v);
                }
            }
        }

        // Propagate the SA's imagePullSecrets (#1084) — controllers bypass the
        // api-server admission path that normally does this.
        kubernetes_rs_controller_support::controller_helpers::propagate_sa_image_pull_secrets(
            &*self.storage,
            namespace,
            &mut pod_spec,
        )
        .await;

        // DefaultTolerationSeconds admission (#442): controllers bypass the
        // api-server admission path that adds these NoExecute tolerations.
        kubernetes_rs_common::tolerations::add_default_tolerations(&mut pod_spec);

        let pod = Pod {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata,
            spec: Some(pod_spec),
            status: Some(PodStatus {
                phase: Some(Phase::Pending),
                message: None,
                reason: None,
                pod_ip: None,
                host_ip: None,
                conditions: None,
                container_statuses: None,
                init_container_statuses: None,
                ephemeral_container_statuses: None,
                resize: None,
                resource_claim_statuses: None,
                observed_generation: None,
                host_i_ps: None,
                pod_i_ps: None,
                nominated_node_name: None,
                qos_class: None,
                start_time: None,
                ..Default::default()
            }),
        };

        let key = format!("/registry/pods/{}/{}", namespace, pod_name);
        self.create_stateful_pod(statefulset, &key, &pod).await
    }

    /// The pod half of `CreateStatefulPod`: an existing pod is not reported.
    async fn create_stateful_pod(
        &self,
        statefulset: &StatefulSet,
        key: &str,
        pod: &Pod,
    ) -> Result<()> {
        let name = &pod.metadata.name;
        match self.storage.create(key, pod).await {
            Ok(_) => {
                self.record_pod_event("Create", statefulset, name, None)
                    .await;
                Ok(())
            }
            // `CreateStatefulPod` returns it without an event.
            Err(e @ kubernetes_rs_common::Error::AlreadyExists(_)) => Err(e.into()),
            Err(e) => {
                self.record_pod_event("Create", statefulset, name, Some(&e.to_string()))
                    .await;
                Err(e.into())
            }
        }
    }
}

/// The StatefulSet half of the pod event handlers (stateful_set.go:202-310,
/// `resolveControllerRef` :408, `getStatefulSetsForPod` :387). StatefulSets
/// keep no expectations, so the creation/deletion hooks have nothing to lower.
impl<S: Storage + 'static> PodEventTarget for StatefulSetController<S> {
    fn queue_prefix(&self) -> &'static str {
        "statefulsets"
    }

    /// "We can't look up by UID, so look up by Name and then verify UID.
    /// Don't even try to look up by Name if it's the wrong Kind."
    async fn resolve_controller_ref(
        &self,
        namespace: &str,
        controller_ref: &ControllerRef,
    ) -> kubernetes_rs_common::Result<Option<ResolvedController>> {
        if controller_ref.kind != "StatefulSet" {
            return Ok(None);
        }
        let Some(set) = found::<StatefulSet>(
            self.storage
                .get(&build_key(
                    "statefulsets",
                    Some(namespace),
                    &controller_ref.name,
                ))
                .await,
        )?
        else {
            return Ok(None);
        };
        Ok(
            (set.metadata.uid == controller_ref.uid).then(|| ResolvedController {
                name: set.metadata.name.clone(),
                min_ready_seconds: set.spec.min_ready_seconds.unwrap_or(0),
            }),
        )
    }

    /// `StatefulSetLister.GetPodStatefulSets` (client-go
    /// `listers/apps/v1/statefulset_expansion.go:39-80`): a pod without
    /// labels matches none; an invalid selector does not match; an empty
    /// selector matches nothing.
    async fn pod_controllers(
        &self,
        namespace: &str,
        pod_labels: &HashMap<String, String>,
    ) -> kubernetes_rs_common::Result<Vec<String>> {
        if pod_labels.is_empty() {
            return Ok(Vec::new());
        }
        let sets = self
            .storage
            .list::<StatefulSet>(&build_prefix("statefulsets", Some(namespace)))
            .await?;
        Ok(sets
            .into_iter()
            .filter(|set| {
                matches!(
                    label_selector_as_selector(set.spec.selector.as_ref()),
                    Ok(selector @ Selector::Requirements(_)) if selector.matches(Some(pod_labels))
                )
            })
            .map(|set| set.metadata.name)
            .collect())
    }

    fn creation_observed(&self, _key: &str) {}

    fn deletion_observed(&self, _key: &str, _pod_key: &str) {}
}
