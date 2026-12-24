use crate::hpa_events::{metric_failure, metric_name};
use crate::hpa_monitor::{self, Action, ErrorKind};
use crate::hpa_pod_grouping as grp_defaults;
use anyhow::Result;
use chrono::Utc;
use kubernetes_rs_common::resources::autoscaling::ResourceMetricStatus;
use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_common::resources::EventType;
use kubernetes_rs_common::resources::{
    Deployment, HorizontalPodAutoscaler, HorizontalPodAutoscalerCondition,
    HorizontalPodAutoscalerStatus, MetricSpec, MetricStatus, MetricValueStatus, ReplicaSet,
    StatefulSet,
};
use kubernetes_rs_common::types::{label_selector_as_selector, Selector};
use kubernetes_rs_controller_core::worker_pool::spawn_workers;
use kubernetes_rs_storage::{
    build_key, build_prefix, extract_key, EventRecorder, Storage, WatchEvent, WorkQueue,
};
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use crate::hpa_metrics_client::{
    format_milli_quantity, FakeMetricsClient, HttpMetricsClient, HttpMetricsConfig, MetricsClient,
    PodMetricsInfo,
};
use crate::hpa_replica_calculator as calc;
use crate::hpa_selector::{HpaSelectors, SelectorError};

/// Workers draining this controller's queue: upstream `ConcurrentHorizontalPodAutoscalerSyncs` default,
/// pkg/controller/podautoscaler/config/v1alpha1/defaults.go:37-38, launched at cmd/kube-controller-manager/app/autoscaling.go:103.
const CONCURRENT_HPA_SYNCS: usize = 5;

pub struct HorizontalPodAutoscalerController<S: Storage> {
    storage: Arc<S>,
    pub(crate) recorder: EventRecorder<S>,
    metrics_client: Arc<dyn MetricsClient>,
    /// Per-HPA scale-event history feeding `spec.behavior` rate policies.
    scale_events: crate::hpa_behavior::ScaleEventStore,
    /// `hpaSelectors`: which HPA selects which pods.
    pub(crate) selectors: HpaSelectors,
    /// Per-HPA recommendation history feeding `spec.behavior`
    /// stabilizationWindowSeconds.
    recommendations: crate::hpa_behavior::RecommendationStore,
    /// `--horizontal-pod-autoscaler-tolerance` (options/hpacontroller.go:41;
    /// default 0.1): the controller-wide tolerance, overridden per direction
    /// by `spec.behavior.{scaleUp,scaleDown}.tolerance` (`tolerancesForHpa`).
    tolerance: f64,
    /// `--horizontal-pod-autoscaler-downscale-stabilization` (default 5m,
    /// `HorizontalPodAutoscalerDownscaleStabilizationWindow`).
    downscale_stabilization: chrono::Duration,
    /// `--horizontal-pod-autoscaler-sync-period` (default 15s): the resync tick.
    sync_period: std::time::Duration,
    /// `--horizontal-pod-autoscaler-cpu-initialization-period` (default 5m).
    cpu_initialization_period: chrono::Duration,
    /// `--horizontal-pod-autoscaler-initial-readiness-delay` (default 30s).
    initial_readiness_delay: chrono::Duration,
    /// Workers draining the queue (`--concurrent-*-syncs`).
    workers: usize,
}

impl<S: Storage> HorizontalPodAutoscalerController<S> {
    /// Set the worker count of `run`.
    pub fn with_workers(mut self, workers: usize) -> Self {
        self.workers = workers;
        self
    }
}

impl<S: Storage + 'static> HorizontalPodAutoscalerController<S> {
    /// Default-config constructor — builds an `HttpMetricsClient` from
    /// `HttpMetricsConfig::default()`. Binaries thread explicit config via
    /// `with_config`, so this is only used by tests.
    pub fn new(storage: Arc<S>) -> Self {
        Self::with_config(storage, HttpMetricsConfig::default())
    }

    pub fn with_config(storage: Arc<S>, cfg: HttpMetricsConfig) -> Self {
        let metrics_client: Arc<dyn MetricsClient> = match HttpMetricsClient::new(cfg) {
            Ok(c) => Arc::new(c),
            Err(e) => {
                warn!("HPA metrics client unavailable ({e:#}); metric fetches will fail");
                Arc::new(FakeMetricsClient::new())
            }
        };
        hpa_monitor::register_metrics();
        Self {
            workers: CONCURRENT_HPA_SYNCS,
            recorder: EventRecorder::new(Arc::clone(&storage)),
            storage,
            metrics_client,
            scale_events: Default::default(),
            selectors: Default::default(),
            recommendations: Default::default(),
            tolerance: calc::TOLERANCE,
            downscale_stabilization: chrono::Duration::minutes(5),
            sync_period: std::time::Duration::from_secs(15),
            cpu_initialization_period: grp_defaults::cpu_initialization_period(),
            initial_readiness_delay: grp_defaults::initial_readiness_delay(),
        }
    }

    /// Set the controller-wide `--horizontal-pod-autoscaler-tolerance`.
    pub fn with_tolerance(mut self, tolerance: f64) -> Self {
        self.tolerance = tolerance;
        self
    }

    /// Set `--horizontal-pod-autoscaler-sync-period`.
    pub fn with_sync_period(mut self, sync_period: std::time::Duration) -> Self {
        self.sync_period = sync_period;
        self
    }

    /// Set `--horizontal-pod-autoscaler-downscale-stabilization`,
    /// `--horizontal-pod-autoscaler-cpu-initialization-period` and
    /// `--horizontal-pod-autoscaler-initial-readiness-delay`.
    pub fn with_timing(
        mut self,
        downscale_stabilization: std::time::Duration,
        cpu_initialization_period: std::time::Duration,
        initial_readiness_delay: std::time::Duration,
    ) -> Self {
        let c = |d: std::time::Duration| chrono::Duration::from_std(d).unwrap_or_default();
        self.downscale_stabilization = c(downscale_stabilization);
        self.cpu_initialization_period = c(cpu_initialization_period);
        self.initial_readiness_delay = c(initial_readiness_delay);
        self
    }

    /// Test/explicit constructor — inject any MetricsClient.
    pub fn with_metrics_client(storage: Arc<S>, metrics_client: Arc<dyn MetricsClient>) -> Self {
        hpa_monitor::register_metrics();
        Self {
            workers: CONCURRENT_HPA_SYNCS,
            recorder: EventRecorder::new(Arc::clone(&storage)),
            storage,
            metrics_client,
            scale_events: Default::default(),
            selectors: Default::default(),
            recommendations: Default::default(),
            tolerance: calc::TOLERANCE,
            downscale_stabilization: chrono::Duration::minutes(5),
            sync_period: std::time::Duration::from_secs(15),
            cpu_initialization_period: grp_defaults::cpu_initialization_period(),
            initial_readiness_delay: grp_defaults::initial_readiness_delay(),
        }
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        use futures::StreamExt;

        info!("Starting HorizontalPodAutoscaler controller");

        // `NewDefaultHPARateLimiter(resyncPeriod)` (horizontal.go:156-161,
        // rate_limiters.go:53-57): every enqueue and requeue below is
        // `AddRateLimited`, delayed by the sync period.
        let queue =
            WorkQueue::named_with_fixed_interval("horizontalpodautoscaler", self.sync_period);

        // Upstream launches `ConcurrentHorizontalPodAutoscalerSyncs` workers over one shared queue
        // (`for i := 0; i < workers; i++ { go wait.UntilWithContext(ctx, worker, time.Second) }`);
        // a key in flight is never handed to a second worker.
        spawn_workers(self.workers, &queue, |worker_queue| {
            let worker_self = Arc::clone(&self);
            async move {
                worker_self.worker(worker_queue).await;
            }
        });

        loop {
            self.enqueue_all(&queue).await;

            let prefix = build_prefix("horizontalpodautoscalers", None);
            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    error!("Failed to establish watch: {}, retrying", e);
                    tokio::time::sleep(tokio::time::Duration::from_secs(15)).await;
                    continue;
                }
            };

            // `AddEventHandlerWithResyncPeriod(..., resyncPeriod)` (horizontal.go:172-178):
            // client-go disables the resync for a zero period, and the fixed
            // rate limiter requeues immediately, so zero never reaches an
            // interval API (`tokio::time::interval` panics on a zero period).
            let mut resync = (!self.sync_period.is_zero()).then(|| {
                tokio::time::interval_at(
                    tokio::time::Instant::now() + self.sync_period,
                    self.sync_period,
                )
            });

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                if matches!(ev, WatchEvent::Deleted(..)) {
                                    // `deleteHPA`: `a.queue.Forget(key)` (horizontal.go:263).
                                    queue.forget(&key).await;
                                    if let [_, ns, name] = *key.splitn(3, '/').collect::<Vec<_>>() {
                                        self.selectors.delete(ns, name);
                                    }
                                } else {
                                    // `enqueueHPA`: `a.queue.AddRateLimited(key)` (:241).
                                    if let [_, ns, name] = *key.splitn(3, '/').collect::<Vec<_>>() {
                                        self.selectors.register(ns, name);
                                    }
                                    queue.requeue_rate_limited(key).await;
                                }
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
                    _ = async { resync.as_mut().expect("guarded").tick().await }, if resync.is_some() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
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
            let storage_key = build_key("horizontalpodautoscalers", Some(ns), name);
            match self
                .storage
                .get::<HorizontalPodAutoscaler>(&storage_key)
                .await
            {
                Ok(resource) => {
                    if let Err(e) = self.reconcile_hpa(&resource).await {
                        error!("Failed to reconcile {}: {}", key, e);
                    }
                    // `processNextWorkItem` (horizontal.go:285-302): after every
                    // reconcile, success or not, an HPA that still exists is
                    // `AddRateLimited` so it is processed every sync period.
                    queue.requeue_rate_limited(key.clone()).await;
                }
                Err(_) => {
                    // Resource was deleted — nothing to reconcile
                    self.selectors.delete(ns, name);
                    queue.forget(&key).await;
                }
            }
            queue.done(&key).await;
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self
            .storage
            .list::<HorizontalPodAutoscaler>("/registry/horizontalpodautoscalers/")
            .await
        {
            Ok(items) => {
                for item in &items {
                    let key = {
                        let ns = item.metadata.namespace.as_deref().unwrap_or("");
                        format!("horizontalpodautoscalers/{}/{}", ns, item.metadata.name)
                    };
                    // `enqueueHPA` -> `AddRateLimited` (horizontal.go:241).
                    let ns = item.metadata.namespace.as_deref().unwrap_or("");
                    self.selectors.register(ns, &item.metadata.name);
                    queue.requeue_rate_limited(key).await;
                }
            }
            Err(e) => {
                error!("Failed to list horizontalpodautoscalers for enqueue: {}", e);
            }
        }
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        debug!("Reconciling all HorizontalPodAutoscalers");

        // Get all HPAs across all namespaces
        let prefix = build_prefix("horizontalpodautoscalers", None);
        let hpas: Vec<HorizontalPodAutoscaler> = self.storage.list(&prefix).await?;

        for hpa in &hpas {
            let ns = hpa.metadata.namespace.as_deref().unwrap_or("default");
            self.selectors.register(ns, &hpa.metadata.name);
        }
        for hpa in hpas {
            if let Err(e) = self.reconcile_hpa(&hpa).await {
                warn!(
                    "Failed to reconcile HPA {}/{}: {}",
                    hpa.metadata.namespace.as_deref().unwrap_or("default"),
                    hpa.metadata.name,
                    e
                );
            }
        }

        Ok(())
    }

    /// One `reconcileAutoscaler`, observed as its deferred
    /// `ObserveReconciliationResult` does (horizontal.go:761-773).
    async fn reconcile_hpa(&self, hpa: &HorizontalPodAutoscaler) -> Result<()> {
        let start = std::time::Instant::now();
        let mut outcome = Outcome::default();
        let result = self.sync_hpa(hpa, &mut outcome).await;
        if result.is_err() && outcome.error == ErrorKind::None {
            outcome.error = ErrorKind::Internal;
        }
        hpa_monitor::observe_reconciliation(outcome.action, outcome.error, start.elapsed());
        result
    }

    async fn sync_hpa(&self, hpa: &HorizontalPodAutoscaler, outcome: &mut Outcome) -> Result<()> {
        let namespace = hpa.metadata.namespace.as_deref().unwrap_or("default");
        debug!("Reconciling HPA: {}/{}", namespace, hpa.metadata.name);

        let target_ref = &hpa.spec.scale_target_ref;
        debug!(
            "HPA {} targets {}/{} - min: {:?}, max: {}",
            hpa.metadata.name,
            target_ref.kind,
            target_ref.name,
            hpa.spec.min_replicas,
            hpa.spec.max_replicas
        );

        // 1. Get current replica count from target resource. An apiVersion
        // `schema.ParseGroupVersion` refuses is `errSpec` (horizontal.go:786-789).
        let api_version = target_ref.api_version.as_deref().unwrap_or_default();
        let scale = if api_version.matches('/').count() > 1 {
            outcome.error = ErrorKind::Spec;
            Err(anyhow::anyhow!(
                "unexpected GroupVersion string: {api_version}"
            ))
        } else {
            self.get_current_replicas(namespace, target_ref).await
        };
        let current_replicas = match scale {
            Ok(replicas) => replicas,
            Err(e) => {
                warn!(
                    "Failed to get current replicas for HPA {}/{}: {}",
                    namespace, hpa.metadata.name, e
                );
                if outcome.error == ErrorKind::None {
                    outcome.error = ErrorKind::Internal;
                }
                self.record_hpa_event(hpa, EventType::Warning, "FailedGetScale", &e.to_string())
                    .await;
                // Update status with error condition
                self.update_hpa_status_with_error(
                    hpa,
                    &format!("Failed to get target: {}", e),
                    None,
                )
                .await?;
                return Ok(());
            }
        };

        debug!(
            "Current replicas for {}/{}: {}",
            namespace, target_ref.name, current_replicas
        );

        // 2. Calculate desired replica count based on metrics
        let (desired_replicas, metric_statuses, rescale_reason) = match self
            .compute_desired_replicas(hpa, current_replicas, namespace, &mut outcome.error)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                warn!(
                    "Failed to calculate desired replicas for HPA {}/{}: {}",
                    namespace, hpa.metadata.name, e
                );
                self.record_hpa_event(
                    hpa,
                    EventType::Warning,
                    "FailedComputeMetricsReplicas",
                    &e.to_string(),
                )
                .await;
                // All the metrics failing is wrapped with `%v`, so it is not
                // `errSpec` any more (horizontal.go:866).
                outcome.error = ErrorKind::Internal;
                // Update status with error condition
                self.update_hpa_status_with_error(
                    hpa,
                    &format!("Failed to compute replicas: {}", e),
                    e.downcast_ref::<SelectorError>(),
                )
                .await?;
                return Ok(());
            }
        };

        debug!(
            "Desired replicas for {}/{}: {}",
            namespace, target_ref.name, desired_replicas
        );

        // 3. If desired replicas differ from current, scale the target
        if desired_replicas != current_replicas {
            info!(
                "Scaling {}/{} from {} to {} replicas",
                namespace, target_ref.name, current_replicas, desired_replicas
            );

            if let Err(e) = self
                .scale_target(namespace, target_ref, desired_replicas)
                .await
            {
                outcome.error = ErrorKind::Internal;
                error!(
                    "Failed to scale target for HPA {}/{}: {}",
                    namespace, hpa.metadata.name, e
                );
                self.record_hpa_event(
                    hpa,
                    EventType::Warning,
                    "FailedRescale",
                    &format!("New size: {desired_replicas}; reason: {rescale_reason}; error: {e}"),
                )
                .await;
                self.update_hpa_status_with_error(hpa, &format!("Failed to scale: {}", e), None)
                    .await?;
                return Ok(());
            }

            outcome.action = Action::between(current_replicas, desired_replicas);
            self.record_hpa_event(
                hpa,
                EventType::Normal,
                "SuccessfulRescale",
                &format!("New size: {desired_replicas}; reason: {rescale_reason}"),
            )
            .await;

            // Record the scale event so spec.behavior period windows rate-limit
            // subsequent reconciles (upstream storeScaleEvent).
            if let Some(behavior) = hpa.spec.behavior.as_ref() {
                let key = format!("{}/{}", namespace, hpa.metadata.name);
                self.scale_events.record(
                    &key,
                    behavior,
                    current_replicas,
                    desired_replicas,
                    Utc::now(),
                );
            }
        }

        hpa_monitor::observe_desired_replicas(namespace, &hpa.metadata.name, desired_replicas);

        // 4. Update HPA status
        self.update_hpa_status_success(hpa, current_replicas, desired_replicas, metric_statuses)
            .await?;

        Ok(())
    }

    /// Get current replica count from the target resource
    pub async fn get_current_replicas(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
    ) -> Result<i32> {
        match target_ref.kind.as_str() {
            "Deployment" => {
                let key = build_key("deployments", Some(namespace), &target_ref.name);
                let deployment: Deployment = self.storage.get(&key).await?;
                Ok(deployment.spec.replicas.unwrap_or(1))
            }
            "ReplicaSet" => {
                let key = build_key("replicasets", Some(namespace), &target_ref.name);
                let replicaset: ReplicaSet = self.storage.get(&key).await?;
                Ok(replicaset.spec.replicas)
            }
            "StatefulSet" => {
                let key = build_key("statefulsets", Some(namespace), &target_ref.name);
                let statefulset: StatefulSet = self.storage.get(&key).await?;
                Ok(statefulset.spec.replicas.unwrap_or(1))
            }
            _ => Err(anyhow::anyhow!(
                "Unsupported scale target kind: {}",
                target_ref.kind
            )),
        }
    }

    /// `scale.Status.Replicas` of the target.
    async fn get_status_replicas(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
    ) -> Result<i32> {
        let name = &target_ref.name;
        let replicas = match target_ref.kind.as_str() {
            "Deployment" => {
                let key = build_key("deployments", Some(namespace), name);
                let deployment: Deployment = self.storage.get(&key).await?;
                deployment.status.and_then(|s| s.replicas)
            }
            "ReplicaSet" => {
                let key = build_key("replicasets", Some(namespace), name);
                let replicaset: ReplicaSet = self.storage.get(&key).await?;
                replicaset.status.map(|s| s.replicas)
            }
            "StatefulSet" => {
                let key = build_key("statefulsets", Some(namespace), name);
                let statefulset: StatefulSet = self.storage.get(&key).await?;
                statefulset.status.map(|s| s.replicas)
            }
            other => anyhow::bail!("Unsupported scale target kind: {other}"),
        };
        Ok(replicas.unwrap_or(0))
    }

    /// Scale the target resource to the desired replica count
    pub async fn scale_target(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
        desired_replicas: i32,
    ) -> Result<()> {
        let resource = match target_ref.kind.as_str() {
            "Deployment" => "deployments",
            "ReplicaSet" => "replicasets",
            "StatefulSet" => "statefulsets",
            _ => {
                return Err(anyhow::anyhow!(
                    "Unsupported scale target kind: {}",
                    target_ref.kind
                ));
            }
        };
        let key = build_key(resource, Some(namespace), &target_ref.name);
        self.storage.update_scale(&key, desired_replicas).await?;
        info!(
            "Scaled {} {}/{} to {} replicas",
            target_ref.kind, namespace, target_ref.name, desired_replicas
        );
        Ok(())
    }

    /// `podLister.Pods(namespace).List(selector)`.
    async fn list_pods_for_selector(
        &self,
        namespace: &str,
        selector: &kubernetes_rs_common::types::LabelSelector,
    ) -> Result<Vec<Pod>> {
        let unlistable = |e: &dyn std::fmt::Display| {
            anyhow::anyhow!("unable to get pods while calculating replica count: {e}")
        };
        let selector = label_selector_as_selector(Some(selector)).map_err(|e| unlistable(&e))?;
        self.list_pods(namespace, &selector).await
    }

    pub(crate) async fn list_pods(&self, namespace: &str, selector: &Selector) -> Result<Vec<Pod>> {
        let unlistable = |e: &dyn std::fmt::Display| {
            anyhow::anyhow!("unable to get pods while calculating replica count: {e}")
        };
        let pods: Vec<Pod> = self
            .storage
            .list(&build_prefix("pods", Some(namespace)))
            .await
            .map_err(|e| unlistable(&e))?;
        Ok(pods
            .into_iter()
            .filter(|p| selector.matches(p.metadata.labels.as_ref()))
            .collect())
    }

    fn readiness_windows(&self) -> calc::ReadinessWindows {
        calc::ReadinessWindows {
            cpu_initialization_period: self.cpu_initialization_period,
            delay_of_initial_readiness_status: self.initial_readiness_delay,
        }
    }

    /// `computeStatusForResourceMetricGeneric` (horizontal.go:606-650): the
    /// proposal and `status.current` of a `Resource` or `ContainerResource`
    /// metric. An `averageValue` target compares the raw usage
    /// (`GetRawResourceReplicas`), whatever the pods request.
    #[allow(clippy::too_many_arguments)]
    async fn resource_metric_replicas(
        &self,
        resource: &str,
        container: Option<&str>,
        target: &kubernetes_rs_common::resources::MetricTarget,
        info: PodMetricsInfo,
        current_replicas: i32,
        namespace: &str,
        selector: &kubernetes_rs_common::types::LabelSelector,
        tolerances: calc::Tolerances,
    ) -> Result<(i32, MetricValueStatus)> {
        let windows = self.readiness_windows();
        if target.average_value.is_some() {
            let target = parse_target_avg(target)?;
            let pods = self.list_pods_for_selector(namespace, selector).await?;
            let (replicas, usage) = calc::calc_plain_metric_replicas(
                info,
                &pods,
                current_replicas,
                target,
                resource,
                tolerances,
                windows,
            )?;
            let current = MetricValueStatus {
                value: None,
                average_value: Some(resource_quantity(resource, usage)),
                average_utilization: None,
            };
            return Ok((replicas, current));
        }
        let Some(utilization) = target.average_utilization else {
            anyhow::bail!(
                "invalid resource metric source: neither an average utilization target nor an average value (usage) target was set"
            );
        };
        let pods = self.list_pods_for_selector(namespace, selector).await?;
        let (replicas, percentage, usage) = calc::get_resource_replicas(
            info,
            &pods,
            current_replicas,
            utilization,
            resource,
            container,
            tolerances,
            windows,
        )?;
        let current = MetricValueStatus {
            value: None,
            average_value: Some(resource_quantity(resource, usage)),
            average_utilization: Some(percentage),
        };
        Ok((replicas, current))
    }

    /// The target's selector, as the HPA reads it from the target's scale
    /// (`scale.Status.Selector`). `validateAndParseSelector`
    /// (podautoscaler/horizontal.go:392-420) refuses an empty selector with
    /// `SelectorRequired` ("selector is required") rather than going on: a nil
    /// selector is `labels.Nothing()` and `{}` is `labels.Everything()`, and both
    /// render as "" in the scale, so neither may select the namespace's pods.
    async fn target_selector(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
    ) -> Result<kubernetes_rs_common::types::LabelSelector> {
        let selector = self.scale_selector(namespace, target_ref).await?;
        let rendered = match &selector {
            Some(selector) => selector.as_selector_string().map_err(|e| {
                anyhow::anyhow!(
                    "couldn't convert selector into a corresponding internal selector object: {e}"
                )
            })?,
            None => String::new(),
        };
        match selector {
            Some(selector) if !rendered.is_empty() => Ok(selector),
            _ => Err(anyhow::anyhow!("selector is required")),
        }
    }

    /// `scale.Status.Selector` of the target.
    async fn scale_selector(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
    ) -> Result<Option<kubernetes_rs_common::types::LabelSelector>> {
        use kubernetes_rs_common::types::LabelSelector;
        // `scaleForResourceMappings` / `GetScale` failing is an error before any
        // selector is read (podautoscaler/horizontal.go:807-815, "failed to query
        // scale subresource"): an unreadable target must not become an empty
        // selector, which would select every pod.
        let kind = target_ref.kind.as_str();
        let name = &target_ref.name;
        let unreadable = |e: &dyn std::fmt::Display| {
            anyhow::anyhow!("failed to query scale subresource for {kind}/{name}: {e}")
        };
        let selector: Option<LabelSelector> = match kind {
            "Deployment" => {
                let key = build_key("deployments", Some(namespace), name);
                self.storage
                    .get::<Deployment>(&key)
                    .await
                    .map_err(|e| unreadable(&e))?
                    .spec
                    .selector
            }
            "ReplicaSet" => {
                let key = build_key("replicasets", Some(namespace), name);
                self.storage
                    .get::<ReplicaSet>(&key)
                    .await
                    .map_err(|e| unreadable(&e))?
                    .spec
                    .selector
            }
            "StatefulSet" => {
                let key = build_key("statefulsets", Some(namespace), name);
                self.storage
                    .get::<StatefulSet>(&key)
                    .await
                    .map_err(|e| unreadable(&e))?
                    .spec
                    .selector
            }
            // `a.mapper.RESTMappings(targetGK)` failing (horizontal.go:797-805):
            // the HPA cannot get the target's scale, it does not fall back to
            // an empty selector, which would select every pod. Only these three
            // kinds are scalable here (`get_current_replicas` / `scale_target`
            // refuse the rest too).
            other => {
                return Err(anyhow::anyhow!(
                    "unable to determine resource for scale target reference: unsupported scale target kind: {other}"
                ))
            }
        };
        Ok(selector)
    }

    /// Calculate desired replica count based on metrics
    /// Implements the HPA algorithm: desiredReplicas = ceil[currentReplicas * (currentMetricValue / targetMetricValue)]
    pub async fn calculate_desired_replicas(
        &self,
        hpa: &HorizontalPodAutoscaler,
        current_replicas: i32,
        namespace: &str,
    ) -> Result<(i32, Vec<MetricStatus>)> {
        let (desired, statuses, _) = self
            .compute_desired_replicas(hpa, current_replicas, namespace, &mut ErrorKind::None)
            .await?;
        Ok((desired, statuses))
    }

    /// [`Self::calculate_desired_replicas`] plus `rescaleReason`
    /// (horizontal.go:823-900). `partial_error` is set when some metrics failed
    /// but the others still decide.
    async fn compute_desired_replicas(
        &self,
        hpa: &HorizontalPodAutoscaler,
        current_replicas: i32,
        namespace: &str,
        partial_error: &mut ErrorKind,
    ) -> Result<(i32, Vec<MetricStatus>, String)> {
        let min_replicas = hpa.spec.min_replicas.unwrap_or(1);
        let max_replicas = hpa.spec.max_replicas;
        let key = format!("{}/{}", namespace, hpa.metadata.name);
        // `recordInitialRecommendation`: the count first observed takes part in
        // the downscale stabilization window.
        self.recommendations
            .record_initial(&key, current_replicas, Utc::now());

        // `reconcileAutoscaler`: scaled to zero, or outside the bounds, no
        // metric is consulted.
        if current_replicas == 0 && min_replicas != 0 {
            return Ok((0, Vec::new(), String::new()));
        }
        if current_replicas > max_replicas {
            let reason = "Current number of replicas above Spec.MaxReplicas";
            return Ok((max_replicas, Vec::new(), reason.to_string()));
        }
        if current_replicas < min_replicas {
            let reason = "Current number of replicas below Spec.MinReplicas";
            return Ok((min_replicas, Vec::new(), reason.to_string()));
        }
        // `computeReplicasForMetrics` (:316-319) refuses the selector before
        // any metric is read.
        let selector = self
            .scale_selector(namespace, &hpa.spec.scale_target_ref)
            .await?;
        self.validate_selector(hpa, namespace, selector.as_ref())
            .await?;
        let metrics = match &hpa.spec.metrics {
            Some(m) if !m.is_empty() => m,
            _ => return Ok((current_replicas, Vec::new(), String::new())),
        };

        // `computeReplicasForMetrics`: the highest proposal wins. An invalid
        // metric is skipped unless all are, or the rest would scale down.
        let mut proposal = 0;
        let mut proposal_metric = String::new();
        // `statuses[i]` belongs to `metrics[i]`; a failed metric leaves its
        // slot empty.
        let mut statuses = vec![
            MetricStatus {
                metric_type: String::new(),
                resource: None,
                pods: None,
                object: None,
                external: None,
                container_resource: None,
            };
            metrics.len()
        ];
        let mut invalid = 0;
        let mut first_error = None;
        for (i, metric) in metrics.iter().enumerate() {
            // `computeReplicasForMetric`'s deferred
            // `ObserveMetricComputationResult` (horizontal.go:445-463).
            let start = std::time::Instant::now();
            let computed = self
                .calculate_replicas_for_metric(metric, current_replicas, namespace, hpa)
                .await;
            let (action, error) = match &computed {
                Ok((proposal, _)) => {
                    let current = hpa.status.as_ref().map_or(0, |s| s.current_replicas);
                    (Action::between(current, *proposal), ErrorKind::None)
                }
                Err(_) => (Action::None, metric_error_kind(metric)),
            };
            hpa_monitor::observe_metric_computation(
                action,
                error,
                start.elapsed(),
                &metric.metric_type,
            );
            match computed {
                Ok((desired, status)) => {
                    if proposal == 0 || desired > proposal {
                        proposal = desired;
                        proposal_metric = metric_name(metric);
                    }
                    statuses[i] = status;
                }
                Err(e) => {
                    let (reason, message, prefix) = metric_failure(metric, &e);
                    self.record_hpa_event(hpa, EventType::Warning, reason, &message)
                        .await;
                    invalid += 1;
                    // The first error is wrapped with `%v` (horizontal.go:348),
                    // so the reconcile never sees `errSpec`.
                    *partial_error = ErrorKind::Internal;
                    first_error.get_or_insert_with(|| {
                        if prefix.is_empty() {
                            anyhow::anyhow!("{message}")
                        } else {
                            anyhow::anyhow!("{prefix}: {message}")
                        }
                    });
                }
            }
        }
        if let Some(e) = first_error {
            let e = anyhow::anyhow!(
                "invalid metrics ({invalid} invalid out of {}), first error is: {e}",
                metrics.len()
            );
            if invalid >= metrics.len() || proposal < current_replicas {
                return Err(e);
            }
            warn!("HPA {key}: {e}");
        }
        // Apply spec.behavior scale-rate policies (Pods/Percent, selectPolicy,
        // periodSeconds history) before the final min/max clamp; mirrors
        // upstream normalizeDesiredReplicasWithBehaviors. Without behavior, the
        // plain clamp is unchanged.
        use crate::hpa_behavior as bhv;
        let rated = if let Some(behavior) = hpa.spec.behavior.as_ref() {
            let now = Utc::now();

            // 1. Stabilize against the recommendation history (upstream
            // stabilizeRecommendationWithBehaviors): hold at a recent high
            // during a transient dip / recent low during a spike. Record the
            // *unstabilized* recommendation, then prune to the longer window.
            let up_w = behavior
                .scale_up
                .as_ref()
                .and_then(|r| r.stabilization_window_seconds)
                .unwrap_or(0);
            let down_w = behavior
                .scale_down
                .as_ref()
                .and_then(|r| r.stabilization_window_seconds)
                .unwrap_or(self.downscale_stabilization.num_seconds() as i32);
            let recs = self.recommendations.snapshot(&key);
            let stabilized =
                bhv::stabilize_recommendation(current_replicas, proposal, up_w, down_w, &recs, now);
            self.recommendations
                .record(&key, proposal, up_w.max(down_w), now);

            // 2. Rate-limit the stabilized recommendation per the scale policies.
            let events = self.scale_events.snapshot(&key);
            bhv::convert_with_behavior_rate(
                current_replicas,
                stabilized,
                min_replicas,
                max_replicas,
                behavior,
                &events,
                now,
            )
        } else {
            // No spec.behavior: upstream normalizeDesiredReplicas ->
            // stabilizeRecommendation over the downscale stabilization window.
            let now = Utc::now();
            let recs = self.recommendations.snapshot(&key);
            let stabilized = bhv::stabilize_recommendation_default(
                proposal,
                self.downscale_stabilization,
                &recs,
                now,
            );
            self.recommendations.record(
                &key,
                proposal,
                self.downscale_stabilization.num_seconds() as i32,
                now,
            );
            // `calculateScaleUpLimit`: max(2 * current, 4) in one step.
            stabilized.min(current_replicas.saturating_mul(2).max(4))
        };
        let bounded = rated.max(min_replicas).min(max_replicas);
        let reason = if proposal > current_replicas {
            format!("{proposal_metric} above target")
        } else if proposal < current_replicas {
            "All metrics below target".to_string()
        } else {
            String::new()
        };
        Ok((bounded, statuses, reason))
    }

    /// Calculate desired replicas + status for a single metric.
    pub async fn calculate_replicas_for_metric(
        &self,
        metric: &MetricSpec,
        current_replicas: i32,
        namespace: &str,
        hpa: &HorizontalPodAutoscaler,
    ) -> Result<(i32, MetricStatus)> {
        let selector = self
            .target_selector(namespace, &hpa.spec.scale_target_ref)
            .await?;
        // horizontal.go tolerancesForHpa (--horizontal-pod-autoscaler-tolerance
        // default 0.1, overridden by spec.behavior.{scaleUp,scaleDown}.tolerance).
        let tolerances = calc::tolerances_for_hpa(hpa.spec.behavior.as_ref(), self.tolerance);
        match metric.metric_type.as_str() {
            "Resource" => {
                let r = metric
                    .resource
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Resource metric without resource field"))?;
                let info = self
                    .metrics_client
                    .get_resource_metric(&r.name, namespace, &selector)
                    .await?;
                let (replicas, current) = self
                    .resource_metric_replicas(
                        &r.name,
                        None,
                        &r.target,
                        info,
                        current_replicas,
                        namespace,
                        &selector,
                        tolerances,
                    )
                    .await?;
                let status = MetricStatus {
                    metric_type: "Resource".into(),
                    resource: Some(ResourceMetricStatus {
                        name: r.name.clone(),
                        current,
                    }),
                    pods: None,
                    object: None,
                    external: None,
                    container_resource: None,
                };
                Ok((replicas, status))
            }
            "ContainerResource" => {
                let cr = metric.container_resource.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("ContainerResource metric without containerResource field")
                })?;
                let info = self
                    .metrics_client
                    .get_container_resource_metric(&cr.name, &cr.container, namespace, &selector)
                    .await?;
                let (replicas, current) = self
                    .resource_metric_replicas(
                        &cr.name,
                        Some(&cr.container),
                        &cr.target,
                        info,
                        current_replicas,
                        namespace,
                        &selector,
                        tolerances,
                    )
                    .await?;
                let status = MetricStatus {
                    metric_type: "ContainerResource".into(),
                    resource: None,
                    pods: None,
                    object: None,
                    external: None,
                    container_resource: Some(
                        kubernetes_rs_common::resources::ContainerResourceMetricStatus {
                            name: cr.name.clone(),
                            container: cr.container.clone(),
                            current,
                        },
                    ),
                };
                Ok((replicas, status))
            }
            "Pods" => {
                let p = metric
                    .pods
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Pods metric without pods field"))?;
                let target = parse_target_avg(&p.target)?;
                // horizontal.go:478-482: LabelSelectorAsSelector(spec.Pods.Metric.Selector).
                let metric_selector = p
                    .metric
                    .selector
                    .as_ref()
                    .map(|s| s.as_selector_string())
                    .transpose()
                    .map_err(|e| anyhow::anyhow!("failed to get pods metric value: {e}"))?
                    .unwrap_or_default();
                let (info, _timestamp) = self
                    .metrics_client
                    .get_raw_metric(&p.metric.name, namespace, &selector, &metric_selector)
                    .await
                    // replica_calculator.go:185 `GetMetricReplicas`.
                    .map_err(|e| anyhow::anyhow!("unable to get metric {}: {e}", p.metric.name))?;
                let pods = self.list_pods_for_selector(namespace, &selector).await?;
                let (replicas, avg) = calc::calc_plain_metric_replicas(
                    info,
                    &pods,
                    current_replicas,
                    target,
                    "",
                    tolerances,
                    self.readiness_windows(),
                )?;
                let status = MetricStatus {
                    metric_type: "Pods".into(),
                    resource: None,
                    pods: Some(kubernetes_rs_common::resources::PodsMetricStatus {
                        metric: p.metric.clone(),
                        current: MetricValueStatus {
                            value: None,
                            average_value: Some(format_milli_quantity(avg)),
                            average_utilization: None,
                        },
                    }),
                    object: None,
                    external: None,
                    container_resource: None,
                };
                Ok((replicas, status))
            }
            "Object" => {
                let o = metric
                    .object
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Object metric without object field"))?;
                // horizontal.go:468-472: LabelSelectorAsSelector(spec.Object.Metric.Selector).
                let metric_selector = o
                    .metric
                    .selector
                    .as_ref()
                    .map(|s| s.as_selector_string())
                    .transpose()
                    .map_err(|e| anyhow::anyhow!("failed to get object metric value: {e}"))?
                    .unwrap_or_default();
                let (value, _) = self
                    .metrics_client
                    .get_object_metric(
                        &o.metric.name,
                        namespace,
                        &o.described_object,
                        &metric_selector,
                    )
                    .await
                    // replica_calculator.go:272 `GetObjectMetricReplicas`
                    // (the message order is upstream's).
                    .map_err(|e| {
                        anyhow::anyhow!(
                            "unable to get metric {}: {} on {} {}/{e}",
                            o.metric.name,
                            o.described_object.kind,
                            namespace,
                            o.described_object.name
                        )
                    })?;
                // `computeStatusForObjectMetric` (horizontal.go:556-579).
                let t = &o.target;
                let (replicas, current) = if t.target_type == "Value" && t.value.is_some() {
                    let target = parse_target_value(t)?;
                    let pods = self.list_pods_for_selector(namespace, &selector).await?;
                    let (replicas, usage) = calc::get_object_metric_replicas(
                        value,
                        current_replicas,
                        target,
                        tolerances,
                        &pods,
                    )?;
                    (replicas, milli_value(Some(usage), None))
                } else if t.target_type == "AverageValue" && t.average_value.is_some() {
                    let target = parse_target_avg(t)?;
                    let status_replicas = self
                        .get_status_replicas(namespace, &hpa.spec.scale_target_ref)
                        .await?;
                    let (replicas, usage) = calc::get_object_per_pod_metric_replicas(
                        value,
                        status_replicas,
                        target,
                        tolerances,
                    );
                    (replicas, milli_value(None, Some(usage)))
                } else {
                    anyhow::bail!(
                        "invalid object metric source: neither a value target nor an average value target was set"
                    );
                };
                let status = MetricStatus {
                    metric_type: "Object".into(),
                    resource: None,
                    pods: None,
                    object: Some(kubernetes_rs_common::resources::ObjectMetricStatus {
                        metric: o.metric.clone(),
                        described_object: o.described_object.clone(),
                        current,
                    }),
                    external: None,
                    container_resource: None,
                };
                Ok((replicas, status))
            }
            "External" => {
                let e = metric
                    .external
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("External metric without external field"))?;
                // replica_calculator.go:355-358: LabelSelectorAsSelector(metricSelector).
                let metric_selector = e
                    .metric
                    .selector
                    .as_ref()
                    .map(|s| s.as_selector_string())
                    .transpose()
                    .map_err(|e| anyhow::anyhow!("{e}"))?
                    .unwrap_or_default();
                let (values, _) = self
                    .metrics_client
                    .get_external_metric(&e.metric.name, namespace, &metric_selector)
                    .await
                    // replica_calculator.go:361 `GetExternalMetricReplicas`.
                    .map_err(|err| {
                        anyhow::anyhow!(
                            "unable to get external metric {}/{}/{}: {err}",
                            namespace,
                            e.metric.name,
                            go_label_selector_string(e.metric.selector.as_ref())
                        )
                    })?;
                // `computeStatusForExternalMetric` (horizontal.go:705-748).
                let (replicas, current) = if e.target.average_value.is_some() {
                    let target = parse_target_avg(&e.target)?;
                    let status_replicas = self
                        .get_status_replicas(namespace, &hpa.spec.scale_target_ref)
                        .await?;
                    let (replicas, usage) = calc::get_external_per_pod_metric_replicas(
                        &values,
                        status_replicas,
                        target,
                        tolerances,
                    );
                    (replicas, milli_value(None, Some(usage)))
                } else if e.target.value.is_some() {
                    let target = parse_target_value(&e.target)?;
                    let pods = self.list_pods_for_selector(namespace, &selector).await?;
                    let (replicas, usage) = calc::get_external_metric_replicas(
                        &values,
                        current_replicas,
                        target,
                        tolerances,
                        &pods,
                    )?;
                    (replicas, milli_value(Some(usage), None))
                } else {
                    anyhow::bail!(
                        "invalid external metric source: neither a value target nor an average value target was set"
                    );
                };
                let status = MetricStatus {
                    metric_type: "External".into(),
                    resource: None,
                    pods: None,
                    object: None,
                    external: Some(kubernetes_rs_common::resources::ExternalMetricStatus {
                        metric: e.metric.clone(),
                        current,
                    }),
                    container_resource: None,
                };
                Ok((replicas, status))
            }
            other => anyhow::bail!("unsupported metric type: {other}"),
        }
    }

    /// Update HPA status with success
    async fn update_hpa_status_success(
        &self,
        hpa: &HorizontalPodAutoscaler,
        current_replicas: i32,
        desired_replicas: i32,
        metric_statuses: Vec<MetricStatus>,
    ) -> Result<()> {
        let namespace = hpa.metadata.namespace.as_deref().unwrap_or("default");
        let key = build_key(
            "horizontalpodautoscalers",
            Some(namespace),
            &hpa.metadata.name,
        );

        let mut updated_hpa = hpa.clone();

        let current_metrics = if metric_statuses.is_empty() {
            None
        } else {
            Some(metric_statuses)
        };

        // Build conditions
        let now = Utc::now();
        let mut conditions = vec![
            HorizontalPodAutoscalerCondition {
                condition_type: "AbleToScale".to_string(),
                status: "True".to_string(),
                last_transition_time: Some(now),
                reason: Some("ReadyForNewScale".to_string()),
                message: Some(
                    "the HPA controller was able to get the target's current scale".to_string(),
                ),
            },
            HorizontalPodAutoscalerCondition {
                condition_type: "ScalingActive".to_string(),
                status: "True".to_string(),
                last_transition_time: Some(now),
                reason: Some("ValidMetricFound".to_string()),
                message: Some(
                    "the HPA was able to successfully calculate a replica count from the metrics"
                        .to_string(),
                ),
            },
        ];

        // Add ScalingLimited condition if at min/max
        let min_replicas = hpa.spec.min_replicas.unwrap_or(1);
        let max_replicas = hpa.spec.max_replicas;
        if current_replicas == 0 && min_replicas != 0 {
            let active = &mut conditions[1];
            active.status = "False".to_string();
            active.reason = Some("ScalingDisabled".to_string());
            active.message = Some(
                "scaling is disabled since the replica count of the target is zero".to_string(),
            );
        }
        if desired_replicas >= max_replicas {
            conditions.push(HorizontalPodAutoscalerCondition {
                condition_type: "ScalingLimited".to_string(),
                status: "True".to_string(),
                last_transition_time: Some(now),
                reason: Some("TooManyReplicas".to_string()),
                message: Some(format!(
                    "the desired replica count is more than the maximum replica count of {}",
                    max_replicas
                )),
            });
        } else if desired_replicas <= min_replicas {
            conditions.push(HorizontalPodAutoscalerCondition {
                condition_type: "ScalingLimited".to_string(),
                status: "True".to_string(),
                last_transition_time: Some(now),
                reason: Some("TooFewReplicas".to_string()),
                message: Some(format!(
                    "the desired replica count is less than the minimum replica count of {}",
                    min_replicas
                )),
            });
        } else {
            conditions.push(HorizontalPodAutoscalerCondition {
                condition_type: "ScalingLimited".to_string(),
                status: "False".to_string(),
                last_transition_time: Some(now),
                reason: Some("DesiredWithinRange".to_string()),
                message: Some(
                    "the desired replica count is within the acceptable range".to_string(),
                ),
            });
        }

        let last_scale_time = if current_replicas != desired_replicas {
            Some(Utc::now())
        } else {
            hpa.status.as_ref().and_then(|s| s.last_scale_time)
        };

        // K8s convention: condition.last_transition_time updates ONLY when the
        // condition's .status field actually transitions (e.g. False -> True).
        // Without this preservation we'd stamp Utc::now() every reconcile and
        // produce a MODIFIED watch event every interval, even when nothing
        // changed — a controller-side hot-loop source.
        let prev_conditions = hpa
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        for new_cond in conditions.iter_mut() {
            if let Some(prev) = prev_conditions
                .iter()
                .find(|p| p.condition_type == new_cond.condition_type)
            {
                if prev.status == new_cond.status {
                    new_cond.last_transition_time = prev.last_transition_time;
                }
            }
        }

        updated_hpa.status = Some(HorizontalPodAutoscalerStatus {
            observed_generation: None, // Would need generation tracking in ObjectMeta
            last_scale_time,
            current_replicas,
            desired_replicas,
            current_metrics,
            conditions: Some(conditions),
        });

        // Skip the write when nothing actually changed. Compare via canonical
        // JSON so optional field ordering doesn't trigger spurious updates.
        let old_status_json = serde_json::to_value(hpa.status.as_ref()).ok();
        let new_status_json = serde_json::to_value(updated_hpa.status.as_ref()).ok();
        if old_status_json == new_status_json {
            debug!(
                "HPA {}/{} status unchanged — skipping write",
                namespace, hpa.metadata.name
            );
            return Ok(());
        }

        // Status subresource write (a full-object PUT strips `.status`,
        // #1723), conditional on the resourceVersion of the HPA this sync read:
        // upstream `updateStatus` (pkg/controller/podautoscaler/horizontal.go)
        // is `UpdateStatus` on `hpa.DeepCopy()`. A Conflict propagates so the
        // worker requeues rate-limited (#2153).
        self.update_status(&key, &updated_hpa).await?;
        debug!("Updated HPA status: {}/{}", namespace, hpa.metadata.name);

        Ok(())
    }

    /// `updateStatus` (horizontal.go:1445-1455).
    async fn update_status(&self, key: &str, hpa: &HorizontalPodAutoscaler) -> Result<()> {
        if let Err(e) = self.storage.update_status_cas(key, hpa).await {
            self.record_hpa_event(
                hpa,
                EventType::Warning,
                "FailedUpdateStatus",
                &e.to_string(),
            )
            .await;
            return Err(e.into());
        }
        Ok(())
    }

    /// Update HPA status with error condition
    async fn update_hpa_status_with_error(
        &self,
        hpa: &HorizontalPodAutoscaler,
        error_msg: &str,
        selector_error: Option<&SelectorError>,
    ) -> Result<()> {
        let namespace = hpa.metadata.namespace.as_deref().unwrap_or("default");
        let key = build_key(
            "horizontalpodautoscalers",
            Some(namespace),
            &hpa.metadata.name,
        );

        let mut updated_hpa = hpa.clone();
        let now = Utc::now();

        let current_replicas = hpa.status.as_ref().map(|s| s.current_replicas).unwrap_or(0);

        let mut conditions = vec![
            HorizontalPodAutoscalerCondition {
                condition_type: "AbleToScale".to_string(),
                status: "False".to_string(),
                last_transition_time: Some(now),
                reason: Some("FailedGetScale".to_string()),
                message: Some(error_msg.to_string()),
            },
            HorizontalPodAutoscalerCondition {
                condition_type: "ScalingActive".to_string(),
                status: "False".to_string(),
                last_transition_time: Some(now),
                reason: Some("FailedComputeMetricsReplicas".to_string()),
                message: Some(error_msg.to_string()),
            },
        ];

        // The scale was read: only `ScalingActive` reports a refused selector.
        if let Some(refused) = selector_error {
            let able = &mut conditions[0];
            able.status = "True".to_string();
            able.reason = Some("SucceededGetScale".to_string());
            able.message =
                Some("the HPA controller was able to get the target's current scale".to_string());
            conditions[1].reason = Some(refused.reason.to_string());
            conditions[1].message = Some(refused.condition.clone());
        }

        updated_hpa.status = Some(HorizontalPodAutoscalerStatus {
            observed_generation: None,
            last_scale_time: hpa.status.as_ref().and_then(|s| s.last_scale_time),
            current_replicas,
            desired_replicas: current_replicas,
            current_metrics: None,
            conditions: Some(with_conditions(hpa, conditions)),
        });

        // Same conditional status write as the success path (#2153).
        self.update_status(&key, &updated_hpa).await?;
        debug!(
            "Updated HPA status with error: {}/{}",
            namespace, hpa.metadata.name
        );

        Ok(())
    }
}

/// `setConditionInList` (horizontal.go:1485-1512) for each of `updates` over
/// the HPA's conditions: the others are kept, and `lastTransitionTime` moves
/// only when the status does.
fn with_conditions(
    hpa: &HorizontalPodAutoscaler,
    updates: Vec<HorizontalPodAutoscalerCondition>,
) -> Vec<HorizontalPodAutoscalerCondition> {
    let mut conditions = hpa
        .status
        .as_ref()
        .and_then(|s| s.conditions.clone())
        .unwrap_or_default();
    for mut update in updates {
        match conditions
            .iter_mut()
            .find(|c| c.condition_type == update.condition_type)
        {
            Some(existing) => {
                if existing.status == update.status {
                    update.last_transition_time = existing.last_transition_time;
                }
                *existing = update;
            }
            None => conditions.push(update),
        }
    }
    conditions
}

/// `fmt.Sprintf("%+v", *metav1.LabelSelector)`: the generated `String()`
/// (apimachinery/pkg/apis/meta/v1/generated.pb.go:3157-3194).
pub fn go_label_selector_string(
    sel: Option<&kubernetes_rs_common::types::LabelSelector>,
) -> String {
    let Some(sel) = sel else {
        return "nil".to_string();
    };
    let mut exprs = String::from("[]LabelSelectorRequirement{");
    for r in sel.match_expressions.iter().flatten() {
        exprs.push_str(&format!(
            "LabelSelectorRequirement{{Key:{},Operator:{},Values:[{}],}},",
            r.key,
            r.operator,
            r.values.as_deref().unwrap_or_default().join(" ")
        ));
    }
    exprs.push('}');
    let mut labels: Vec<_> = sel.match_labels.iter().flatten().collect();
    labels.sort();
    let mut map = String::from("map[string]string{");
    for (k, v) in labels {
        map.push_str(&format!("{k}: {v},"));
    }
    map.push('}');
    format!("&LabelSelector{{MatchLabels:{map},MatchExpressions:{exprs},}}")
}

/// `buildQuantity` (horizontal.go:653-661).
fn resource_quantity(resource: &str, milli: i64) -> String {
    use kubernetes_rs_common::quantity::{Format, Quantity};
    let format = if resource == "memory" {
        Format::BinarySI
    } else {
        Format::DecimalSI
    };
    Quantity::from_milli_value(milli, format).canonical_string()
}

/// `Target.AverageValue.MilliValue()` (horizontal.go:468,476,727).
fn parse_target_avg(t: &kubernetes_rs_common::resources::MetricTarget) -> Result<i64> {
    t.average_value
        .as_ref()
        .and_then(|s| crate::hpa_metrics_client::parse_milli(s))
        .ok_or_else(|| anyhow::anyhow!("metric target missing/invalid averageValue"))
}

fn parse_target_value(t: &kubernetes_rs_common::resources::MetricTarget) -> Result<i64> {
    t.value
        .as_ref()
        .and_then(|s| crate::hpa_metrics_client::parse_milli(s))
        .ok_or_else(|| anyhow::anyhow!("metric target missing/invalid value"))
}

/// `status.current` of an `Object` or `External` metric.
fn milli_value(value: Option<i64>, average_value: Option<i64>) -> MetricValueStatus {
    MetricValueStatus {
        value: value.map(format_milli_quantity),
        average_value: average_value.map(format_milli_quantity),
        average_utilization: None,
    }
}

/// What one reconcile did, as the `action` and `error` labels.
#[derive(Default)]
struct Outcome {
    action: Action,
    error: ErrorKind,
}

/// `errSpec` marks a metric source type the controller does not know
/// (horizontal.go:504); every other failure is internal.
fn metric_error_kind(metric: &MetricSpec) -> ErrorKind {
    match metric.metric_type.as_str() {
        "Object" | "Pods" | "External" | "Resource" | "ContainerResource" => ErrorKind::Internal,
        _ => ErrorKind::Spec,
    }
}
