use crate::gc_monitors::GroupResource;
use crate::resource_quota_monitor::{
    builtin_resources, matches_resource, monitored_resources, storage_segment, MonitoredResource,
    MONITOR_SYNC_PERIOD,
};
use anyhow::Result;
use chrono::Utc;
use kubernetes_rs_common::feature_gates::{enabled, Feature};
use kubernetes_rs_common::quantity::{Format, Quantity};
use kubernetes_rs_common::quota;
use kubernetes_rs_common::resources::dra::{DeviceClass, ResourceClaim};
use kubernetes_rs_common::resources::{Pod, ResourceQuota, ResourceQuotaStatus, Service};
use kubernetes_rs_controller_core::worker_pool::spawn_workers;
use kubernetes_rs_storage::{build_key, build_prefix, extract_key, Storage, WorkQueue};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info};

/// Compute keys the pod evaluator tracks, each defaulted to zero before the
/// per-pod sum so `status.used` reports `"0"` rather than omitting the key.
///
/// Upstream seeds the same set from the quota's own hard keys — `Resources` in
/// `UsageStatsOptions`, defaulted in `generic.CalculateUsageStats` — and then
/// masks the result back down to them. The mask in `reconcile_quota` does the
/// trimming here, so this list only has to cover what the evaluator can charge.
const QUOTA_COMPUTE_KEYS: &[&str] = &[
    "pods",
    "count/pods",
    "cpu",
    "requests.cpu",
    "limits.cpu",
    "memory",
    "requests.memory",
    "limits.memory",
    "ephemeral-storage",
    "requests.ephemeral-storage",
    "limits.ephemeral-storage",
];

/// One monitor's events, tagged with its resource index and ending in a `None`
/// marker.
///
/// A `WatchStream` is a `futures::stream::unfold`, which panics when polled
/// after it returned `Poll::Ready(None)` (#1775: that killed the controller and
/// froze every `status.used`). `chain` drops an exhausted stream instead of
/// polling it again.
pub fn monitor_events(
    index: usize,
    watch: kubernetes_rs_storage::WatchStream,
) -> futures::stream::BoxStream<
    'static,
    (
        usize,
        Option<kubernetes_rs_common::Result<kubernetes_rs_storage::WatchEvent>>,
    ),
> {
    use futures::StreamExt;

    watch
        .map(move |ev| (index, Some(ev)))
        .chain(futures::stream::once(async move { (index, None) }))
        .boxed()
}

/// The resources of each container status and init container status, by name.
type StatusResources = [HashMap<String, serde_json::Value>; 2];

fn status_resources(pod: &Pod) -> StatusResources {
    let Some(status) = pod.status.as_ref() else {
        return Default::default();
    };
    [&status.container_statuses, &status.init_container_statuses].map(|statuses| {
        statuses
            .iter()
            .flatten()
            .map(|c| {
                let resources = serde_json::to_value(&c.resources).unwrap_or_default();
                (c.name.clone(), resources)
            })
            .collect()
    })
}

/// `hasResourcesChanged` (pkg/quota/v1/install/update_filter.go:63-77): a
/// container present in both has other resources.
fn resources_changed(old: &StatusResources, new: &StatusResources) -> bool {
    old.iter().zip(new).any(|(old, new)| {
        old.iter()
            .any(|(name, r)| new.get(name).is_some_and(|n| n != r))
    })
}

/// What the quota monitor remembers about an object between watch events, in
/// place of the informer's `oldObj`.
#[derive(Default)]
pub struct ReplenishFilter {
    /// pod key -> (still charged, quota-terminating, status resources)
    pods: HashMap<String, (bool, bool, StatusResources)>,
    /// service key -> quota service type ("", "NodePort", "LoadBalancer")
    services: HashMap<String, &'static str>,
}

impl ReplenishFilter {
    /// Whether a watch event should re-enqueue the namespace's quotas.
    ///
    /// Port of `QuotaMonitor.controllerFor`
    /// (pkg/controller/resourcequota/resource_quota_monitor.go:146-172), which
    /// registers an UpdateFunc and a DeleteFunc and NO AddFunc, and of
    /// `DefaultUpdateFilter` (pkg/quota/v1/install/update_filter.go:31-60).
    /// A create is already charged by quota admission, which writes
    /// `status.used` before the object lands; recomputing right after a create
    /// can read the quota with an in-flight charge, list the objects before the
    /// new one is stored and CAS-erase the charge, letting a later create past
    /// the hard limit (#2812: 3 pods under `pods=2`).
    ///
    /// Updates are only replenishing events when:
    /// * pods: the quota scope changed (`IsTerminating`), a container status's
    ///   resources changed (`InPlacePodVerticalScaling`), or the pod stopped
    ///   being charged
    ///   (`QuotaV1Pod(old) && !QuotaV1Pod(new)`);
    /// * services: `GetQuotaServiceType` changed;
    /// * PVCs: always. `RequiresQuotaReplenish`
    ///   (core/persistent_volume_claims.go:276-290) compares the pointers
    ///   `AllocatedResources.Storage()` returns, which always differ, and its
    ///   gate `RecoverVolumeExpansionFailure` is locked on since 1.34;
    /// * configmaps, secrets and the rest: never (the filter returns false).
    ///
    /// An update for an object never seen before (no `oldObj`) enqueues.
    pub fn should_replenish(&mut self, ev: &kubernetes_rs_storage::WatchEvent) -> bool {
        use kubernetes_rs_storage::WatchEvent;
        let key = extract_key(ev);
        let kind = key.split('/').next().unwrap_or("");
        match (kind, ev) {
            (_, WatchEvent::Deleted(..)) => {
                self.pods.remove(&key);
                self.services.remove(&key);
                true
            }
            ("pods", WatchEvent::Added(_, v) | WatchEvent::Modified(_, v)) => {
                let is_add = matches!(ev, WatchEvent::Added(..));
                let Ok(pod) = serde_json::from_str::<Pod>(v) else {
                    return !is_add;
                };
                let new = (
                    quota::is_quota_charged(&pod, Utc::now()),
                    quota::is_terminating(&pod),
                    status_resources(&pod),
                );
                let old = self.pods.insert(key, new.clone());
                if is_add {
                    return false;
                }
                match old {
                    None => true,
                    Some(o) => {
                        (enabled(Feature::InPlacePodVerticalScaling)
                            && resources_changed(&o.2, &new.2))
                            || o.1 != new.1
                            || (o.0 && !new.0)
                    }
                }
            }
            ("services", WatchEvent::Added(_, v) | WatchEvent::Modified(_, v)) => {
                let is_add = matches!(ev, WatchEvent::Added(..));
                let Ok(svc) = serde_json::from_str::<Service>(v) else {
                    return !is_add;
                };
                let new = match svc.spec.service_type {
                    Some(kubernetes_rs_common::resources::ServiceType::NodePort) => "NodePort",
                    Some(kubernetes_rs_common::resources::ServiceType::LoadBalancer) => {
                        "LoadBalancer"
                    }
                    _ => "",
                };
                let old = self.services.insert(key, new);
                !is_add && old.is_none_or(|o| o != new)
            }
            ("persistentvolumeclaims", WatchEvent::Modified(..)) => true,
            _ => false,
        }
    }
}

/// Workers draining this controller's queue: upstream `ConcurrentResourceQuotaSyncs` default,
/// pkg/controller/resourcequota/config/v1alpha1/defaults.go:37-38, launched at cmd/kube-controller-manager/app/core.go:621.
const CONCURRENT_RESOURCE_QUOTA_SYNCS: usize = 5;

/// Upstream `--resource-quota-sync-period` default,
/// pkg/controller/resourcequota/config/v1alpha1/defaults.go:31-33.
const RESOURCE_QUOTA_SYNC_PERIOD: Duration = Duration::from_secs(5 * 60);

/// The monitors' events, merged: the index of the monitored resource and its
/// event, `None` once that watch ended. As upstream's `resourceChanges` queue
/// (resource_quota_monitor.go:146-172), but over watches.
type MonitorEvents = futures::stream::SelectAll<
    futures::stream::BoxStream<
        'static,
        (
            usize,
            Option<kubernetes_rs_common::Result<kubernetes_rs_storage::WatchEvent>>,
        ),
    >,
>;

/// The next tick of an optional timer; pending forever without one.
async fn next_tick(timer: &mut Option<tokio::time::Interval>) {
    match timer {
        Some(timer) => {
            timer.tick().await;
        }
        None => std::future::pending().await,
    }
}

/// ResourceQuotaController tracks resource usage per namespace and enforces quota limits.
/// It:
/// 1. Watches ResourceQuotas across all namespaces
/// 2. Calculates current resource usage (pods, cpu, memory, etc.)
/// 3. Updates ResourceQuota status with used vs hard limits
pub struct ResourceQuotaController<S: Storage> {
    storage: Arc<S>,
    /// Workers draining the queue (`--concurrent-*-syncs`).
    workers: usize,
    /// How often every quota is recalculated (`--resource-quota-sync-period`);
    /// `None` disables it.
    resync_period: Option<Duration>,
}

impl<S: Storage> ResourceQuotaController<S> {
    /// Set the worker count of `run`.
    pub fn with_workers(mut self, workers: usize) -> Self {
        self.workers = workers;
        self
    }

    /// Set the full recalculation period; `None` disables it, as a
    /// non-positive `--resource-quota-sync-period` does upstream
    /// (resource_quota_controller.go:328-332).
    pub fn with_resync_period(mut self, period: Option<Duration>) -> Self {
        self.resync_period = period;
        self
    }
}

impl<S: Storage + 'static> ResourceQuotaController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            workers: CONCURRENT_RESOURCE_QUOTA_SYNCS,
            resync_period: Some(RESOURCE_QUOTA_SYNC_PERIOD),
        }
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        use futures::StreamExt;

        info!("Starting ResourceQuota controller");

        let queue = WorkQueue::named("resourcequota_primary");

        // Upstream launches `ConcurrentResourceQuotaSyncs` workers over one shared queue
        // (`for i := 0; i < workers; i++ { go wait.UntilWithContext(ctx, worker, time.Second) }`);
        // a key in flight is never handed to a second worker.
        spawn_workers(self.workers, &queue, |worker_queue| {
            let worker_self = Arc::clone(&self);
            async move {
                worker_self.worker(worker_queue).await;
            }
        });

        // What is monitored, kept across reconnects and failed discoveries.
        let mut resources = builtin_resources();

        loop {
            let prefix = build_prefix("resourcequotas", None);
            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    error!("Failed to establish watch: {}, retrying", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            // A monitor per quotable resource: a deletion (or a charge-changing
            // update) re-enqueues the namespace's quotas that track it.
            if let Ok(discovered) = monitored_resources(self.storage.as_ref(), &resources).await {
                resources = discovered;
            }
            let (mut monitors, started) = self.start_monitors(&resources).await;

            // List after watching, so no change falls between the two.
            self.enqueue_all(&queue).await;

            let mut filter = ReplenishFilter::default();
            // `wait.UntilWithContext(ctx, rq.enqueueAll, rq.resyncPeriod())`,
            // the immediate run being the one above.
            let mut resync = self.resync_period.map(|period| {
                tokio::time::interval_at(tokio::time::Instant::now() + period, period)
            });
            let mut sync = tokio::time::interval_at(
                tokio::time::Instant::now() + MONITOR_SYNC_PERIOD,
                MONITOR_SYNC_PERIOD,
            );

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
                                tracing::warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    Some((index, event)) = monitors.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                if filter.should_replenish(&ev) {
                                    let resource = &resources[index].group_resource;
                                    self.replenish_quota(&queue, resource, &extract_key(&ev))
                                        .await;
                                }
                            }
                            // Reconnect all watches rather than run on with
                            // one missing.
                            Some(Err(e)) => {
                                let segment = &resources[index].segment;
                                tracing::warn!("{segment} watch error: {e}, reconnecting");
                                watch_broken = true;
                            }
                            None => {
                                let segment = &resources[index].segment;
                                tracing::warn!("{segment} watch ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = next_tick(&mut resync) => {
                        self.enqueue_all(&queue).await;
                    }
                    // `rq.Sync`: follow the resources discovery reports.
                    _ = sync.tick() => {
                        watch_broken = started < resources.len()
                            || monitored_resources(self.storage.as_ref(), &resources)
                                .await
                                .is_ok_and(|discovered| discovered != resources);
                    }
                }
            }
        }
    }

    /// `QuotaMonitor.SyncMonitors` + `StartMonitors`: the merged watches, and
    /// how many of the resources are watched.
    async fn start_monitors(&self, resources: &[MonitoredResource]) -> (MonitorEvents, usize) {
        let mut monitors = MonitorEvents::new();
        for (index, resource) in resources.iter().enumerate() {
            match self
                .storage
                .watch(&build_prefix(&resource.segment, None))
                .await
            {
                Ok(watch) => monitors.push(monitor_events(index, watch)),
                Err(e) => error!("couldn't start monitor for {}: {e}", resource.segment),
            }
        }
        let started = monitors.len();
        (monitors, started)
    }

    /// The monitors' replenishment function for a watch event, resolving the
    /// resource from its storage key.
    pub async fn enqueue_quotas_for_event(
        &self,
        queue: &WorkQueue,
        event: &kubernetes_rs_storage::WatchEvent,
    ) {
        let key = extract_key(event);
        let segment = key.split('/').next().unwrap_or("");
        let builtins = builtin_resources();
        let resources = monitored_resources(self.storage.as_ref(), &builtins)
            .await
            .unwrap_or(builtins);
        if let Some(resource) = resources.iter().find(|r| r.segment == segment) {
            self.replenish_quota(queue, &resource.group_resource, &key)
                .await;
        }
    }

    /// `replenishQuota` (resource_quota_controller.go:418-449): enqueue the
    /// quotas of the object's namespace that track its resource.
    async fn replenish_quota(&self, queue: &WorkQueue, resource: &GroupResource, key: &str) {
        // Key format: "{resource_type}/{namespace}/{name}"
        let Some(ns) = key.split('/').nth(1) else {
            return;
        };
        let Ok(quotas) = self
            .storage
            .list::<ResourceQuota>(&build_prefix("resourcequotas", Some(ns)))
            .await
        else {
            return;
        };
        for q in &quotas {
            if self.tracks(q, resource).await {
                queue
                    .add(format!("resourcequotas/{}/{}", ns, q.metadata.name))
                    .await;
            }
        }
    }

    /// Whether the evaluator of `resource` matches any of `status.hard`.
    async fn tracks(&self, quota: &ResourceQuota, resource: &GroupResource) -> bool {
        let hard_keys: Vec<String> = quota
            .status
            .as_ref()
            .and_then(|s| s.hard.as_ref())
            .map(|h| h.keys().cloned().collect())
            .unwrap_or_default();
        if hard_keys
            .iter()
            .any(|k| matches_resource(&resource.group, &resource.resource, k))
        {
            return true;
        }
        // `claimEvaluator.MatchingResources` also matches the extended
        // resources its DeviceClass mapping knows.
        if resource.group != "resource.k8s.io" || resource.resource != "resourceclaims" {
            return false;
        }
        self.extended_resource_mapping(&hard_keys)
            .await
            .ok()
            .flatten()
            .is_some_and(|m| hard_keys.iter().any(|k| m.matches_resource_name(k)))
    }

    /// Main reconciliation loop - syncs all resource quotas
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
            let storage_key = build_key("resourcequotas", Some(ns), name);
            match self.storage.get::<ResourceQuota>(&storage_key).await {
                Ok(resource) => match self.reconcile_quota(&resource).await {
                    Ok(()) => queue.forget(&key).await,
                    Err(e) => {
                        error!("Failed to reconcile {}: {}", key, e);
                        queue.requeue_rate_limited(key.clone()).await;
                    }
                },
                Err(kubernetes_rs_common::Error::NotFound(_)) => {
                    // Resource was deleted — nothing to reconcile
                    queue.forget(&key).await;
                }
                // `resource_quota_controller.go syncResourceQuotaFromKey`: only NotFound means deleted; any other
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
            .list::<ResourceQuota>("/registry/resourcequotas/")
            .await
        {
            Ok(items) => {
                for item in &items {
                    let key = {
                        let ns = item.metadata.namespace.as_deref().unwrap_or("");
                        format!("resourcequotas/{}/{}", ns, item.metadata.name)
                    };
                    queue.add(key).await;
                }
            }
            Err(e) => {
                error!("Failed to list resourcequotas for enqueue: {}", e);
            }
        }
    }

    /// Reconcile a single ResourceQuota by namespace + name.
    ///
    /// Re-reads the quota from storage (so the recompute always sees fresh
    /// state, including the deletion of tracked objects since the last
    /// reconcile) and recomputes `.status.used`. This is the per-key entry
    /// point used by the controller's worker loop and by integration tests.
    pub async fn reconcile_one(&self, namespace: &str, name: &str) -> Result<()> {
        let key = build_key("resourcequotas", Some(namespace), name);
        let quota: ResourceQuota = self.storage.get(&key).await?;
        self.reconcile_quota(&quota).await
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        debug!("Starting resource quota reconciliation");

        // List all resource quotas across all namespaces
        let quotas: Vec<ResourceQuota> = self
            .storage
            .list(&build_prefix("resourcequotas", None))
            .await?;

        for quota in quotas {
            if let Err(e) = self.reconcile_quota(&quota).await {
                error!(
                    "Failed to reconcile quota {}/{}: {}",
                    quota
                        .metadata
                        .namespace
                        .as_ref()
                        .unwrap_or(&"default".to_string()),
                    &quota.metadata.name,
                    e
                );
            }
        }

        Ok(())
    }

    /// Reconcile a single resource quota
    pub async fn reconcile_quota(&self, quota: &ResourceQuota) -> Result<()> {
        let namespace = quota
            .metadata
            .namespace
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("ResourceQuota has no namespace"))?;
        let quota_name = &quota.metadata.name;

        debug!("Reconciling quota {}/{}", namespace, quota_name);

        // Collect the set of resource names tracked by this quota
        let hard_keys: Vec<String> = quota
            .spec
            .hard
            .as_ref()
            .map(|h| h.keys().cloned().collect())
            .unwrap_or_default();

        // Calculate current resource usage in the namespace, respecting scopes
        let scopes = quota.spec.scopes.as_deref().unwrap_or(&[]);
        let scope_selector = quota.spec.scope_selector.as_ref();
        let mut used = self
            .calculate_usage(namespace, scopes, scope_selector, &hard_keys)
            .await?;

        // `status.used` reports exactly the quota's own hard keys: every one of
        // them (defaulted to "0" when nothing charges it) and nothing else.
        // Upstream does both — the zero default in `generic.CalculateUsageStats`
        // and `used = quota.Mask(used, hardResources)` in `syncResourceQuota` —
        // so a key the evaluator happens to compute but the quota does not
        // constrain must not leak into the status.
        if let Some(hard) = &quota.spec.hard {
            for key in hard.keys() {
                used.entry(key.clone()).or_insert_with(|| "0".to_string());
            }
            used.retain(|key, _| hard.contains_key(key));
        }

        // Build the desired status
        let new_status = Some(ResourceQuotaStatus {
            hard: quota.spec.hard.clone(),
            used: Some(used),
        });

        // Only write if status actually changed to avoid unnecessary storage writes
        // that cause resourceVersion conflicts with concurrent test PATCH operations
        if quota.status != new_status {
            let key = build_key("resourcequotas", Some(namespace), quota_name);
            // Write the status SUBRESOURCE only, conditional on the
            // resourceVersion of the quota this reconcile read (#2153):
            // upstream `syncResourceQuota`
            // (pkg/controller/resourcequota/resource_quota_controller.go) calls
            // `UpdateStatus` on a copy of the quota it computed usage for. The
            // status is derived from a possibly stale list snapshot, so a quota
            // changed since conflicts and the worker requeues it rate-limited,
            // rather than writing usage computed against the old spec. Only
            // `.status` is ever applied, so a stale spec can never be written
            // back (the update+delete conformance flake, #268).
            let mut desired = quota.clone();
            desired.status = new_status;
            match self.storage.update_status_cas(&key, &desired).await {
                Ok(_) => debug!("Updated quota {}/{} status", namespace, quota_name),
                // Deleted concurrently (e.g. a DeleteCollection racing this
                // reconcile): nothing to update, and update_status never
                // re-creates, so the quota stays deleted (no resurrection).
                Err(kubernetes_rs_common::Error::NotFound(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }

        Ok(())
    }

    /// Whether a pod matches every scope of the quota: the scope half of
    /// `generic.CalculateUsageStats` (`staging/src/k8s.io/apiserver/pkg/quota/
    /// v1/generic/evaluator.go`) through `podMatchesScopeFunc`
    /// (`pkg/quota/v1/evaluator/core/pods.go:331-356`), which the api-server's
    /// quota admission shares (`kubernetes_rs_common::quota`), so admission and
    /// this controller agree on which pods a scoped quota covers.
    pub fn pod_matches_scopes(
        pod: &Pod,
        scopes: &[String],
        scope_selector: Option<&kubernetes_rs_common::resources::ScopeSelector>,
    ) -> bool {
        let spec = kubernetes_rs_common::resources::ResourceQuotaSpec {
            hard: None,
            scopes: Some(scopes.to_vec()),
            scope_selector: scope_selector.cloned(),
        };
        quota::pod_matches_quota_scopes(pod, &spec)
    }

    /// Calculate resource usage in a namespace, respecting quota scopes.
    /// Only counts resources that appear in `hard_keys` to avoid unnecessary work.
    pub async fn calculate_usage(
        &self,
        namespace: &str,
        scopes: &[String],
        scope_selector: Option<&kubernetes_rs_common::resources::ScopeSelector>,
        hard_keys: &[String],
    ) -> Result<HashMap<String, String>> {
        let mut usage = HashMap::new();

        // Determine which resource categories we need
        let needs_pods = hard_keys.iter().any(|k| {
            k == "pods"
                || k.starts_with("requests.")
                || k.starts_with("limits.")
                || k == "cpu"
                || k == "memory"
                || k.starts_with("count/pods")
        });
        let needs_services = hard_keys.iter().any(|k| {
            k == "services"
                || k == "count/services"
                || k == "services.nodeports"
                || k == "services.loadbalancers"
        });
        let needs_configmaps = hard_keys
            .iter()
            .any(|k| k == "configmaps" || k == "count/configmaps");
        let needs_secrets = hard_keys
            .iter()
            .any(|k| k == "secrets" || k == "count/secrets");
        let needs_replicasets = hard_keys.iter().any(|k| {
            k == "count/replicasets" || k == "count/replicasets.apps" || k == "replicasets"
        });
        let needs_pvcs = hard_keys
            .iter()
            .any(|k| quota::pvc_matches_resource_name(k));
        let needs_rcs = hard_keys
            .iter()
            .any(|k| k == "replicationcontrollers" || k == "count/replicationcontrollers");
        let needs_rqs = hard_keys
            .iter()
            .any(|k| k == "resourcequotas" || k == "count/resourcequotas");

        // Sum the pod evaluator's usage over the scope-matched pods.
        if needs_pods {
            // Sum each scope-matched pod's quota footprint as a `ResourceList`
            // of `Quantity`. Upstream `generic.CalculateUsageStats` does exactly
            // this — filter by scope, then `quota.Add` each pod's `Usage` —
            // and never reduces to an integer in between
            // (`staging/src/k8s.io/apiserver/pkg/quota/v1/generic/evaluator.go`).
            //
            // `pod_usage` decides both which keys a pod is charged under
            // (`podComputeUsageHelper`) and whether the compute keys are
            // charged at all (`QuotaV1Pod`): a terminal pod contributes only
            // `count/pods`, and a *terminating* pod keeps its charge until its
            // deletion grace period elapses.
            let pod_prefix = format!("/registry/pods/{}/", namespace);
            let all_pods: Vec<Pod> = self.storage.list(&pod_prefix).await?;
            let now = Utc::now();
            let mut totals = quota::ResourceList::new();
            for pod in all_pods
                .iter()
                .filter(|p| Self::pod_matches_scopes(p, scopes, scope_selector))
            {
                totals = quota::add(&totals, &quota::pod_usage(pod, now));
            }

            // Default every compute key this evaluator tracks to zero, matching
            // upstream `CalculateUsageStats`, which seeds `result.Used` with a
            // zero `Quantity` for each requested resource before summing
            // (`generic/evaluator.go`). `status.used` must report `"0"` for a
            // hard key with no usage, not omit it.
            let zero = Quantity::from_value(0, Format::DecimalSI);
            for key in QUOTA_COMPUTE_KEYS {
                totals.entry((*key).to_string()).or_insert(zero);
            }

            usage.extend(quota::to_string_map(&totals));
        }

        // Count services and service subtypes
        if needs_services {
            let svc_prefix = format!("/registry/services/{}/", namespace);
            let services: Vec<Service> = self.storage.list(&svc_prefix).await.unwrap_or_default();
            usage.insert("count/services".to_string(), services.len().to_string());
            usage.insert("services".to_string(), services.len().to_string());

            // Node ports, counted per port as upstream `serviceEvaluator.Usage`
            // does (`pkg/quota/v1/evaluator/core/services.go:117-147`): every
            // port of a NodePort Service, and of a LoadBalancer unless
            // `allocateLoadBalancerNodePorts` is false, when only the ports
            // with an explicit node port count (`portsWithNodePorts`).
            let nodeport_count: usize = services
                .iter()
                .map(|s| match s.spec.service_type {
                    Some(kubernetes_rs_common::resources::ServiceType::NodePort) => {
                        s.spec.ports.len()
                    }
                    Some(kubernetes_rs_common::resources::ServiceType::LoadBalancer) => {
                        if s.spec.allocate_load_balancer_node_ports == Some(false) {
                            s.spec
                                .ports
                                .iter()
                                .filter(|p| p.node_port.is_some_and(|n| n != 0))
                                .count()
                        } else {
                            s.spec.ports.len()
                        }
                    }
                    _ => 0,
                })
                .sum();
            usage.insert("services.nodeports".to_string(), nodeport_count.to_string());

            // Count LoadBalancer services
            let lb_count = services
                .iter()
                .filter(|s| {
                    matches!(
                        s.spec.service_type,
                        Some(kubernetes_rs_common::resources::ServiceType::LoadBalancer)
                    )
                })
                .count();
            usage.insert("services.loadbalancers".to_string(), lb_count.to_string());
        }

        if needs_configmaps {
            let count_prefix = format!("/registry/configmaps/{}/", namespace);
            let configmaps: Vec<serde_json::Value> =
                self.storage.list(&count_prefix).await.unwrap_or_default();
            usage.insert("count/configmaps".to_string(), configmaps.len().to_string());
            usage.insert("configmaps".to_string(), configmaps.len().to_string());
        }

        if needs_secrets {
            let secret_prefix = format!("/registry/secrets/{}/", namespace);
            let secrets: Vec<serde_json::Value> =
                self.storage.list(&secret_prefix).await.unwrap_or_default();
            usage.insert("count/secrets".to_string(), secrets.len().to_string());
            usage.insert("secrets".to_string(), secrets.len().to_string());
        }

        if needs_replicasets {
            let rs_prefix = format!("/registry/replicasets/{}/", namespace);
            let replicasets: Vec<serde_json::Value> =
                self.storage.list(&rs_prefix).await.unwrap_or_default();
            let rs_count = replicasets.len().to_string();
            usage.insert("count/replicasets".to_string(), rs_count.clone());
            usage.insert("count/replicasets.apps".to_string(), rs_count.clone());
            usage.insert("replicasets".to_string(), rs_count);
        }

        if needs_pvcs {
            // `pvcEvaluator.UsageStats` (persistent_volume_claims.go:226-232):
            // `CalculateUsageStats` seeds every tracked key with zero, then
            // adds each scope-matching claim's `Usage` - the same
            // `pvc_usage` quota admission charges, so `status.used` carries
            // `requests.storage` and the per-class keys admission reads.
            // `pvcMatchesScopeFunc` (:293-309) matches only the
            // VolumeAttributesClass scope, so any other scope matches no
            // claim; `CalculateUsageStats` (generic/evaluator.go:185-229)
            // ANDs every `spec.scopes` entry (as `Exists`) and every
            // `scopeSelector` expression.
            let zero = Quantity::from_value(0, Format::DecimalSI);
            let mut totals = quota::ResourceList::new();
            for key in hard_keys
                .iter()
                .filter(|k| quota::pvc_matches_resource_name(k))
            {
                totals.insert(key.clone(), zero);
            }
            let spec = kubernetes_rs_common::resources::ResourceQuotaSpec {
                hard: None,
                scopes: Some(scopes.to_vec()),
                scope_selector: scope_selector.cloned(),
            };
            let selectors = quota::scope_selectors_from_quota(&spec);
            let pvc_prefix = format!("/registry/persistentvolumeclaims/{}/", namespace);
            let pvcs: Vec<kubernetes_rs_common::resources::PersistentVolumeClaim> =
                self.storage.list(&pvc_prefix).await.unwrap_or_default();
            // An erroring scope function ends the walk with what has been
            // summed so far (evaluator.go:203-205, `return result, nil`).
            'claims: for pvc in &pvcs {
                let mut matches_scopes = true;
                for selector in &selectors {
                    match quota::pvc_matches_scope(selector, pvc) {
                        Ok(m) => matches_scopes = matches_scopes && m,
                        Err(_) => break 'claims,
                    }
                }
                if matches_scopes {
                    totals = quota::add(&totals, &quota::pvc_usage(pvc));
                }
            }
            usage.extend(quota::to_string_map(&totals));
        }

        // `claimEvaluator`'s DeviceClass mapping, only while
        // `DRAExtendedResource` is on (registry.go:52-58).
        let mapping = self.extended_resource_mapping(hard_keys).await?;
        let claim_key = |k: &str| {
            quota::resource_claim_matches_resource_name(k)
                || mapping.as_ref().is_some_and(|m| m.matches_resource_name(k))
        };
        if hard_keys.iter().any(|k| claim_key(k)) {
            // `claimEvaluator.UsageStats` (resource_claims.go): zero for every
            // tracked key, plus each claim's `Usage`. `MatchesNoScopeFunc`
            // makes a scoped quota match no claim.
            let zero = Quantity::from_value(0, Format::DecimalSI);
            let mut totals: quota::ResourceList = hard_keys
                .iter()
                .filter(|k| claim_key(k))
                .map(|k| (k.clone(), zero))
                .collect();
            let spec = kubernetes_rs_common::resources::ResourceQuotaSpec {
                hard: None,
                scopes: Some(scopes.to_vec()),
                scope_selector: scope_selector.cloned(),
            };
            if quota::scope_selectors_from_quota(&spec).is_empty() {
                let prefix = format!("/registry/resourceclaims/{}/", namespace);
                let claims: Vec<ResourceClaim> =
                    self.storage.list(&prefix).await.unwrap_or_default();
                for claim in &claims {
                    let mut claim_usage = quota::resource_claim_usage(claim);
                    if let Some(mapping) = &mapping {
                        let pod_usage = self.verified_pod_usage(namespace, claim).await;
                        quota::add_extended_resource_quota(
                            &mut claim_usage,
                            mapping,
                            pod_usage.as_ref(),
                        );
                    }
                    totals = quota::add(&totals, &claim_usage);
                }
            }
            // A pod may already be charged under an extended resource key:
            // `quota.CalculateUsage` adds the evaluators' usage up.
            let pods = quota::parse_resource_list(&usage);
            let both = quota::mask(&pods, &quota::resource_names(&totals));
            usage.extend(quota::to_string_map(&quota::add(&totals, &both)));
        }

        if needs_rcs {
            let rc_prefix = format!("/registry/replicationcontrollers/{}/", namespace);
            let rcs: Vec<serde_json::Value> =
                self.storage.list(&rc_prefix).await.unwrap_or_default();
            usage.insert("replicationcontrollers".to_string(), rcs.len().to_string());
            usage.insert(
                "count/replicationcontrollers".to_string(),
                rcs.len().to_string(),
            );
        }

        if needs_rqs {
            let rq_prefix = format!("/registry/resourcequotas/{}/", namespace);
            let rqs: Vec<serde_json::Value> =
                self.storage.list(&rq_prefix).await.unwrap_or_default();
            usage.insert("resourcequotas".to_string(), rqs.len().to_string());
            usage.insert("count/resourcequotas".to_string(), rqs.len().to_string());
        }

        // Any other `count/<resource>[.<group>]`: the object-count evaluator
        // quota admission falls back to for a resource without its own
        // (`generic.NewObjectCountEvaluator`, apiserver/pkg/quota/v1/generic/
        // evaluator.go:325-340, used by plugin/resourcequota/controller.go:
        // 667-674). Its usage is one per object in the namespace.
        for key in hard_keys {
            let Some(name) = key.strip_prefix("count/") else {
                continue;
            };
            if usage.contains_key(key) {
                continue;
            }
            let n = self.count_objects(namespace, name).await?;
            usage.insert(key.clone(), n.to_string());
        }

        Ok(usage)
    }

    /// The `DRAExtendedResource` DeviceClass mapping, if the gate is on and
    /// a hard key could need it.
    async fn extended_resource_mapping(
        &self,
        hard_keys: &[String],
    ) -> Result<Option<quota::ExtendedResourceMapping>> {
        if !enabled(Feature::DRAExtendedResource)
            || !hard_keys
                .iter()
                .any(|k| k.starts_with(quota::REQUESTS_PREFIX))
        {
            return Ok(None);
        }
        let classes: Vec<DeviceClass> = self
            .storage
            .list(&build_prefix("deviceclasses", None))
            .await?;
        Ok(Some(quota::ExtendedResourceMapping::new(&classes)))
    }

    /// `claimEvaluator.getVerifiedPodUsage` (resource_claims.go:207-252).
    async fn verified_pod_usage(
        &self,
        namespace: &str,
        claim: &ResourceClaim,
    ) -> Option<quota::ResourceList> {
        let owner = quota::extended_resource_claim_pod(claim)?;
        let key = build_key("pods", Some(namespace), &owner.name);
        let pod: Pod = self.storage.get(&key).await.ok()?;
        quota::verified_pod_usage(claim, &pod, Utc::now())
    }

    /// The number of `<resource>[.<group>]` objects in `namespace`, under the
    /// one segment the resource is stored under. A second prefix would count
    /// an object twice over the api-server, which serves it under both. A list
    /// that fails leaves `status.used` as it was.
    async fn count_objects(&self, namespace: &str, name: &str) -> Result<usize> {
        let (resource, group) = name.split_once('.').unwrap_or((name, ""));
        let prefix = build_prefix(&storage_segment(group, resource), Some(namespace));
        let items: Vec<serde_json::Value> = self.storage.list(&prefix).await?;
        Ok(items.len())
    }
}
