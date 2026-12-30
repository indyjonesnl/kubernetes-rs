use crate::hpa_events::{metric_failure, metric_name};
use crate::hpa_monitor::{self, Action, ErrorKind};
use crate::hpa_pod_grouping as grp_defaults;
use anyhow::Result;
use chrono::Utc;
use kubernetes_rs_common::label_selector::LabelSelector;
use kubernetes_rs_common::resources::autoscaling::ResourceMetricStatus;
use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_common::resources::EventType;
use kubernetes_rs_common::resources::{
    HorizontalPodAutoscaler, HorizontalPodAutoscalerCondition, HorizontalPodAutoscalerStatus,
    MetricSpec, MetricStatus, MetricValueStatus,
};
use kubernetes_rs_controller_core::worker_pool::spawn_workers;
use kubernetes_rs_storage::{
    build_key, build_prefix, extract_key, EventRecorder, ScaleResource, Storage, WatchEvent,
    WorkQueue,
};
use serde_json::Value;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use crate::hpa_metrics_client::{
    format_milli_quantity, FakeMetricsClient, HttpMetricsClient, HttpMetricsConfig, MetricsClient,
    PodMetricsInfo,
};
use crate::hpa_replica_calculator as calc;
use crate::hpa_selector::{selects, HpaSelectors, SelectorError};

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
                Err(kubernetes_rs_common::Error::NotFound(_)) => {
                    // Resource was deleted — nothing to reconcile
                    self.selectors.delete(ns, name);
                    queue.forget(&key).await;
                }
                // `horizontal.go reconcileKey`: only NotFound means deleted; any other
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
            Err(ScaleError::new(
                "invalid API version in scale target reference",
                format!("unexpected GroupVersion string: {api_version}"),
            ))
        } else {
            self.read_scale(namespace, target_ref).await
        };
        // `reconcileAutoscaler` works on a copy of the status: each
        // `setCondition` keeps the conditions it does not touch.
        let mut conditions = hpa
            .status
            .as_ref()
            .and_then(|s| s.conditions.clone())
            .unwrap_or_default();
        let mut scale = match scale {
            Ok(scale) => scale,
            Err(e) => {
                warn!(
                    "Failed to get current replicas for HPA {}/{}: {}",
                    namespace, hpa.metadata.name, e
                );
                if outcome.error == ErrorKind::None {
                    outcome.error = ErrorKind::Internal;
                }
                self.record_hpa_event(hpa, EventType::Warning, "FailedGetScale", &e.cause)
                    .await;
                set_condition(
                    &mut conditions,
                    "AbleToScale",
                    "False",
                    "FailedGetScale",
                    format!(
                        "the HPA controller was unable to get the target's current scale: {}",
                        e.cause
                    ),
                );
                let mut status = hpa.status.clone().unwrap_or_default();
                status.conditions = Some(conditions);
                self.update_status_if_needed(hpa, status).await?;
                return Ok(());
            }
        };

        let current_replicas = replicas_of(&scale.object["spec"]);
        debug!(
            "Current replicas for {}/{}: {}",
            namespace, target_ref.name, current_replicas
        );

        set_condition(
            &mut conditions,
            "AbleToScale",
            "True",
            "SucceededGetScale",
            "the HPA controller was able to get the target's current scale",
        );

        // 2. Calculate desired replica count based on metrics
        let mut metric_statuses = Vec::new();
        let (desired_replicas, rescale_reason) = match self
            .compute_desired_replicas(
                hpa,
                &scale.object,
                current_replicas,
                namespace,
                &mut outcome.error,
                &mut conditions,
                &mut metric_statuses,
            )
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
                // `setCurrentReplicasAndMetricsInStatus` (horizontal.go:1413):
                // the desired count stays.
                let desired = hpa.status.as_ref().map_or(0, |s| s.desired_replicas);
                let status =
                    new_status(hpa, current_replicas, desired, metric_statuses, conditions);
                self.update_status_if_needed(hpa, status).await?;
                return Ok(());
            }
        };

        debug!(
            "Desired replicas for {}/{}: {}",
            namespace, target_ref.name, desired_replicas
        );

        // 3. If desired replicas differ from current, scale the target
        let rescale = desired_replicas != current_replicas;
        if rescale {
            info!(
                "Scaling {}/{} from {} to {} replicas",
                namespace, target_ref.name, current_replicas, desired_replicas
            );

            if let Err(e) = self
                .write_scale(namespace, &target_ref.name, &mut scale, desired_replicas)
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
                set_condition(
                    &mut conditions,
                    "AbleToScale",
                    "False",
                    "FailedUpdateScale",
                    format!("the HPA controller was unable to update the target scale: {e}"),
                );
                let desired = hpa.status.as_ref().map_or(0, |s| s.desired_replicas);
                let status =
                    new_status(hpa, current_replicas, desired, metric_statuses, conditions);
                self.update_status_if_needed(hpa, status).await?;
                return Ok(());
            }

            set_condition(
                &mut conditions,
                "AbleToScale",
                "True",
                "SucceededRescale",
                format!(
                    "the HPA controller was able to update the target scale to {desired_replicas}"
                ),
            );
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

        // 4. Update HPA status (`setStatus`, horizontal.go:1420-1433)
        let mut status = new_status(
            hpa,
            current_replicas,
            desired_replicas,
            metric_statuses,
            conditions,
        );
        if rescale {
            status.last_scale_time = Some(Utc::now());
        }
        self.update_status_if_needed(hpa, status).await?;

        Ok(())
    }

    /// `mapper.RESTMappings(targetGK)` then `scaleForResourceMappings`
    /// (horizontal.go:793-815, :1389-1410): the target's scale from the first
    /// mapping that serves it, else the first mapping's error.
    async fn read_scale(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
    ) -> std::result::Result<TargetScale, ScaleError> {
        let api_version = target_ref.api_version.as_deref().unwrap_or_default();
        let group = api_version.split_once('/').map_or("", |(group, _)| group);
        let mappings = self
            .storage
            .scale_mappings(group, &target_ref.kind)
            .await
            .map_err(|e| {
                ScaleError::new("unable to determine resource for scale target reference", e)
            })?;
        let mut first_error = None;
        for resource in mappings {
            match self
                .storage
                .get_scale(&resource, namespace, &target_ref.name)
                .await
            {
                Ok(object) => return Ok(TargetScale { resource, object }),
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
        }
        let reference = format!("{}/{namespace}/{}", target_ref.kind, target_ref.name);
        Err(ScaleError::new(
            &format!("failed to query scale subresource for {reference}"),
            first_error.map_or_else(|| "unrecognized resource".into(), |e| e.to_string()),
        ))
    }

    /// `Scales(ns).Update` of the scale read for this sync, under
    /// `retry.RetryOnConflict(retry.DefaultRetry)` (horizontal.go:896-922,
    /// client-go util/retry/util.go): a failed write re-reads the scale, and a
    /// conflict is tried again, five times in all, 10ms apart.
    async fn write_scale(
        &self,
        namespace: &str,
        name: &str,
        scale: &mut TargetScale,
        desired_replicas: i32,
    ) -> Result<()> {
        const STEPS: u32 = 5;
        let mut step = 1;
        loop {
            scale.object["spec"]["replicas"] = desired_replicas.into();
            let Err(update_error) = self
                .storage
                .update_scale(&scale.resource, namespace, name, &scale.object)
                .await
            else {
                return Ok(());
            };
            match self
                .storage
                .get_scale(&scale.resource, namespace, name)
                .await
            {
                Ok(latest) => scale.object = latest,
                Err(e) => {
                    error!("error getting latest scale for {name} during conflict retry: {e}")
                }
            }
            let conflict = matches!(update_error, kubernetes_rs_common::Error::Conflict(_));
            if !conflict || step >= STEPS {
                return Err(update_error.into());
            }
            step += 1;
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// `scale.Spec.Replicas` of the target.
    pub async fn get_current_replicas(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
    ) -> Result<i32> {
        let scale = self.read_scale(namespace, target_ref).await?;
        // `omitempty`: a Scale with no replicas has zero.
        Ok(replicas_of(&scale.object["spec"]))
    }

    /// Scale the target resource to the desired replica count
    pub async fn scale_target(
        &self,
        namespace: &str,
        target_ref: &kubernetes_rs_common::resources::CrossVersionObjectReference,
        desired_replicas: i32,
    ) -> Result<()> {
        let mut scale = self.read_scale(namespace, target_ref).await?;
        self.write_scale(namespace, &target_ref.name, &mut scale, desired_replicas)
            .await?;
        info!(
            "Scaled {} {}/{} to {} replicas",
            target_ref.kind, namespace, target_ref.name, desired_replicas
        );
        Ok(())
    }

    /// `podLister.Pods(namespace).List(selector)`.
    pub(crate) async fn list_pods(
        &self,
        namespace: &str,
        selector: &LabelSelector,
    ) -> Result<Vec<Pod>> {
        let pods: Vec<Pod> = self
            .storage
            .list(&build_prefix("pods", Some(namespace)))
            .await
            .map_err(|e| {
                anyhow::anyhow!("unable to get pods while calculating replica count: {e}")
            })?;
        Ok(pods.into_iter().filter(|p| selects(selector, p)).collect())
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
        selector: &LabelSelector,
        tolerances: calc::Tolerances,
    ) -> Result<(i32, MetricValueStatus)> {
        let windows = self.readiness_windows();
        if target.average_value.is_some() {
            let target = parse_target_avg(target)?;
            let pods = self.list_pods(namespace, selector).await?;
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
        let pods = self.list_pods(namespace, selector).await?;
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

    /// Calculate desired replica count based on metrics
    /// Implements the HPA algorithm: desiredReplicas = ceil[currentReplicas * (currentMetricValue / targetMetricValue)]
    pub async fn calculate_desired_replicas(
        &self,
        hpa: &HorizontalPodAutoscaler,
        current_replicas: i32,
        namespace: &str,
    ) -> Result<(i32, Vec<MetricStatus>)> {
        let scale = self
            .read_scale(namespace, &hpa.spec.scale_target_ref)
            .await?;
        let mut statuses = Vec::new();
        let (desired, _) = self
            .compute_desired_replicas(
                hpa,
                &scale.object,
                current_replicas,
                namespace,
                &mut ErrorKind::None,
                &mut Vec::new(),
                &mut statuses,
            )
            .await?;
        Ok((desired, statuses))
    }

    /// [`Self::calculate_desired_replicas`] plus `rescaleReason`
    /// (horizontal.go:823-900). `partial_error` is set when some metrics failed
    /// but the others still decide.
    #[allow(clippy::too_many_arguments)]
    async fn compute_desired_replicas(
        &self,
        hpa: &HorizontalPodAutoscaler,
        scale: &Value,
        current_replicas: i32,
        namespace: &str,
        partial_error: &mut ErrorKind,
        conditions: &mut Vec<HorizontalPodAutoscalerCondition>,
        statuses: &mut Vec<MetricStatus>,
    ) -> Result<(i32, String)> {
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
            set_condition(
                conditions,
                "ScalingActive",
                "False",
                "ScalingDisabled",
                "scaling is disabled since the replica count of the target is zero",
            );
            return Ok((0, String::new()));
        }
        if current_replicas > max_replicas {
            let reason = "Current number of replicas above Spec.MaxReplicas";
            return Ok((max_replicas, reason.to_string()));
        }
        if current_replicas < min_replicas {
            let reason = "Current number of replicas below Spec.MinReplicas";
            return Ok((min_replicas, reason.to_string()));
        }
        // `computeReplicasForMetrics` (:316-319) refuses the selector before
        // any metric is read.
        let selector = self
            .validate_selector(hpa, namespace, selector_of(scale))
            .await
            .inspect_err(|e| {
                if let Some(refused) = e.downcast_ref::<SelectorError>() {
                    set_condition(
                        conditions,
                        "ScalingActive",
                        "False",
                        refused.reason,
                        refused.condition.clone(),
                    );
                }
            })?;
        let metrics = match &hpa.spec.metrics {
            Some(m) if !m.is_empty() => m,
            _ => return Ok((current_replicas, String::new())),
        };

        // `computeReplicasForMetrics`: the highest proposal wins. An invalid
        // metric is skipped unless all are, or the rest would scale down.
        let mut proposal = 0;
        let mut proposal_metric = String::new();
        // `statuses[i]` belongs to `metrics[i]`; a failed metric leaves its
        // slot empty.
        *statuses = vec![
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
        // The first invalid metric's `ScalingActive` reason and message.
        let mut invalid_condition = None;
        for (i, metric) in metrics.iter().enumerate() {
            // `computeReplicasForMetric`'s deferred
            // `ObserveMetricComputationResult` (horizontal.go:445-463).
            let start = std::time::Instant::now();
            let computed = self
                .replicas_for_metric(metric, scale, &selector, current_replicas, namespace, hpa)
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
                    invalid_condition.get_or_insert_with(|| {
                        let message =
                            format!("the HPA was unable to compute the replica count: {message}");
                        (reason, message)
                    });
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
                if let Some((reason, message)) = invalid_condition {
                    set_condition(conditions, "ScalingActive", "False", reason, message);
                }
                return Err(e);
            }
            warn!("HPA {key}: {e}");
        }
        set_condition(
            conditions,
            "ScalingActive",
            "True",
            "ValidMetricFound",
            format!(
                "the HPA was able to successfully calculate a replica count from {proposal_metric}"
            ),
        );
        // `normalizeDesiredReplicas` / `...WithBehaviors`
        // (horizontal.go:1003-1065).
        use crate::hpa_behavior as bhv;
        let now = Utc::now();
        let recs = self.recommendations.snapshot(&key);
        let (stabilized, stabilized_reason) = if let Some(behavior) = hpa.spec.behavior.as_ref() {
            // Stabilize against the recommendation history: hold at a recent
            // high during a transient dip / recent low during a spike. Record
            // the *unstabilized* recommendation, then prune to the longer
            // window.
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
            let stabilized =
                bhv::stabilize_recommendation(current_replicas, proposal, up_w, down_w, &recs, now);
            self.recommendations
                .record(&key, proposal, up_w.max(down_w), now);
            let reason = if proposal >= current_replicas {
                (
                    "ScaleUpStabilized",
                    "recent recommendations were lower than current one, applying the lowest recent recommendation",
                )
            } else {
                SCALE_DOWN_STABILIZED
            };
            (stabilized, reason)
        } else {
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
            (stabilized, SCALE_DOWN_STABILIZED)
        };
        let (reason, message) = if stabilized != proposal {
            stabilized_reason
        } else {
            ("ReadyForNewScale", "recommended size matches current size")
        };
        set_condition(conditions, "AbleToScale", "True", reason, message);
        let (desired, reason, message) = match hpa.spec.behavior.as_ref() {
            // Rate-limit the stabilized recommendation per the scale policies.
            Some(behavior) => bhv::convert_with_behavior_rate(
                current_replicas,
                stabilized,
                min_replicas,
                max_replicas,
                behavior,
                &self.scale_events.snapshot(&key),
                now,
            ),
            None => {
                bhv::convert_with_rules(current_replicas, stabilized, min_replicas, max_replicas)
            }
        };
        let limited = if desired == stabilized {
            "False"
        } else {
            "True"
        };
        set_condition(conditions, "ScalingLimited", limited, reason, message);
        let reason = if proposal > current_replicas {
            format!("{proposal_metric} above target")
        } else if proposal < current_replicas {
            "All metrics below target".to_string()
        } else {
            String::new()
        };
        Ok((desired, reason))
    }

    /// Calculate desired replicas + status for a single metric.
    pub async fn calculate_replicas_for_metric(
        &self,
        metric: &MetricSpec,
        current_replicas: i32,
        namespace: &str,
        hpa: &HorizontalPodAutoscaler,
    ) -> Result<(i32, MetricStatus)> {
        let scale = self
            .read_scale(namespace, &hpa.spec.scale_target_ref)
            .await?;
        let selector = parse_scale_selector(selector_of(&scale.object))?;
        self.replicas_for_metric(
            metric,
            &scale.object,
            &selector,
            current_replicas,
            namespace,
            hpa,
        )
        .await
    }

    /// `computeReplicasForMetric` against the scale read for this sync.
    async fn replicas_for_metric(
        &self,
        metric: &MetricSpec,
        scale: &Value,
        selector: &LabelSelector,
        current_replicas: i32,
        namespace: &str,
        hpa: &HorizontalPodAutoscaler,
    ) -> Result<(i32, MetricStatus)> {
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
                    .get_resource_metric(&r.name, namespace, selector)
                    .await?;
                let (replicas, current) = self
                    .resource_metric_replicas(
                        &r.name,
                        None,
                        &r.target,
                        info,
                        current_replicas,
                        namespace,
                        selector,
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
                    .get_container_resource_metric(&cr.name, &cr.container, namespace, selector)
                    .await?;
                let (replicas, current) = self
                    .resource_metric_replicas(
                        &cr.name,
                        Some(&cr.container),
                        &cr.target,
                        info,
                        current_replicas,
                        namespace,
                        selector,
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
                    .get_raw_metric(&p.metric.name, namespace, selector, &metric_selector)
                    .await
                    // replica_calculator.go:185 `GetMetricReplicas`.
                    .map_err(|e| anyhow::anyhow!("unable to get metric {}: {e}", p.metric.name))?;
                let pods = self.list_pods(namespace, selector).await?;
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
                    let pods = self.list_pods(namespace, selector).await?;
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
                    let status_replicas = replicas_of(&scale["status"]);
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
                    let status_replicas = replicas_of(&scale["status"]);
                    let (replicas, usage) = calc::get_external_per_pod_metric_replicas(
                        &values,
                        status_replicas,
                        target,
                        tolerances,
                    );
                    (replicas, milli_value(None, Some(usage)))
                } else if e.target.value.is_some() {
                    let target = parse_target_value(&e.target)?;
                    let pods = self.list_pods(namespace, selector).await?;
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

    /// `updateStatusIfNeeded` (horizontal.go:1435-1442). The write is a status
    /// update conditional on the resourceVersion this sync read, so a Conflict
    /// propagates and the worker requeues rate-limited (#2153).
    async fn update_status_if_needed(
        &self,
        hpa: &HorizontalPodAutoscaler,
        status: HorizontalPodAutoscalerStatus,
    ) -> Result<()> {
        // Compared as canonical JSON, so an absent and an empty field agree.
        if serde_json::to_value(hpa.status.as_ref()).ok()
            == serde_json::to_value(Some(&status)).ok()
        {
            return Ok(());
        }
        let namespace = hpa.metadata.namespace.as_deref().unwrap_or("default");
        let key = build_key(
            "horizontalpodautoscalers",
            Some(namespace),
            &hpa.metadata.name,
        );
        let mut updated_hpa = hpa.clone();
        updated_hpa.status = Some(status);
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
}

const SCALE_DOWN_STABILIZED: (&str, &str) = (
    "ScaleDownStabilized",
    "recent recommendations were higher than current one, applying the highest recent recommendation",
);

/// The status `setStatus` (horizontal.go:1420-1433) builds, keeping
/// `lastScaleTime`.
fn new_status(
    hpa: &HorizontalPodAutoscaler,
    current_replicas: i32,
    desired_replicas: i32,
    metric_statuses: Vec<MetricStatus>,
    conditions: Vec<HorizontalPodAutoscalerCondition>,
) -> HorizontalPodAutoscalerStatus {
    HorizontalPodAutoscalerStatus {
        observed_generation: None,
        last_scale_time: hpa.status.as_ref().and_then(|s| s.last_scale_time),
        current_replicas,
        desired_replicas,
        current_metrics: (!metric_statuses.is_empty()).then_some(metric_statuses),
        conditions: Some(conditions),
    }
}

/// `setConditionInList` (horizontal.go:1485-1512): `lastTransitionTime` moves
/// only when the status does.
fn set_condition(
    conditions: &mut Vec<HorizontalPodAutoscalerCondition>,
    condition_type: &str,
    status: &str,
    reason: &str,
    message: impl Into<String>,
) {
    let index = conditions
        .iter()
        .position(|c| c.condition_type == condition_type)
        .unwrap_or_else(|| {
            conditions.push(HorizontalPodAutoscalerCondition {
                condition_type: condition_type.to_string(),
                status: String::new(),
                last_transition_time: None,
                reason: None,
                message: None,
            });
            conditions.len() - 1
        });
    let condition = &mut conditions[index];
    if condition.status != status {
        condition.last_transition_time = Some(Utc::now());
    }
    condition.status = status.to_string();
    condition.reason = Some(reason.to_string());
    condition.message = Some(message.into());
}

/// The scale of a target, and the mapping that served it.
struct TargetScale {
    resource: ScaleResource,
    object: Value,
}

/// A target whose scale cannot be read: `cause` is the event's message,
/// `message` the reconcile's error (horizontal.go:797-815).
#[derive(Debug)]
struct ScaleError {
    cause: String,
    message: String,
}

impl ScaleError {
    fn new(context: &str, cause: impl std::fmt::Display) -> Self {
        let cause = cause.to_string();
        let message = format!("{context}: {cause}");
        Self { cause, message }
    }
}

impl std::fmt::Display for ScaleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ScaleError {}

/// `Replicas` of a Scale's spec or status, an `int32` (`omitempty`, so zero
/// when absent).
fn replicas_of(part: &Value) -> i32 {
    part["replicas"].as_i64().unwrap_or(0) as i32
}

/// `scale.Status.Selector`.
fn selector_of(scale: &Value) -> &str {
    scale["status"]["selector"].as_str().unwrap_or_default()
}

/// `validateAndParseSelector`'s parse (horizontal.go:398-411), for a caller
/// with no HPA sync to record the refusal in.
fn parse_scale_selector(selector: &str) -> Result<LabelSelector> {
    if selector.is_empty() {
        anyhow::bail!("selector is required");
    }
    LabelSelector::parse(selector).map_err(|e| {
        anyhow::anyhow!(
            "couldn't convert selector into a corresponding internal selector object: {e}"
        )
    })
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
