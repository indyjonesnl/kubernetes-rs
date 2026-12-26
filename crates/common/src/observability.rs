use prometheus::{
    Counter, CounterVec, Gauge, GaugeVec, Histogram, HistogramOpts, HistogramVec, Opts, Registry,
};
use std::sync::Arc;

/// Metrics for the API server
pub struct ApiServerMetrics {
    /// Total number of API requests
    pub requests_total: CounterVec,

    /// Request duration in seconds
    pub request_duration_seconds: HistogramVec,

    /// Active API requests
    pub requests_active: Gauge,

    /// Total number of errors
    pub errors_total: CounterVec,

    /// API server info
    pub info: Counter,
}

impl ApiServerMetrics {
    pub fn new(registry: &Registry) -> Result<Self, prometheus::Error> {
        let requests_total = CounterVec::new(
            Opts::new("api_requests_total", "Total number of API requests")
                .namespace("kubernetes_rs"),
            &["method", "path", "status"],
        )?;

        let request_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "api_request_duration_seconds",
                "API request duration in seconds",
            )
            .namespace("kubernetes_rs")
            .buckets(vec![
                0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
            ]),
            &["method", "path"],
        )?;

        let requests_active = Gauge::new("api_requests_active", "Number of active API requests")?;

        let errors_total = CounterVec::new(
            Opts::new("api_errors_total", "Total number of API errors").namespace("kubernetes_rs"),
            &["type"],
        )?;

        let info = Counter::new("api_server_info", "API server information")?;

        registry.register(Box::new(requests_total.clone()))?;
        registry.register(Box::new(request_duration_seconds.clone()))?;
        registry.register(Box::new(requests_active.clone()))?;
        registry.register(Box::new(errors_total.clone()))?;
        registry.register(Box::new(info.clone()))?;

        Ok(Self {
            requests_total,
            request_duration_seconds,
            requests_active,
            errors_total,
            info,
        })
    }
}

/// Metrics for the scheduler
pub struct SchedulerMetrics {
    /// Total number of scheduling attempts
    pub scheduling_attempts_total: CounterVec,

    /// Scheduling duration in seconds
    pub scheduling_duration_seconds: Histogram,

    /// Number of pending pods
    pub pending_pods: Gauge,

    /// Number of scheduled pods
    pub scheduled_pods_total: Counter,

    /// Number of scheduling failures
    pub scheduling_failures_total: CounterVec,
}

impl SchedulerMetrics {
    pub fn new(registry: &Registry) -> Result<Self, prometheus::Error> {
        let scheduling_attempts_total = CounterVec::new(
            Opts::new(
                "scheduling_attempts_total",
                "Total number of scheduling attempts",
            )
            .namespace("kubernetes_rs"),
            &["result"],
        )?;

        let scheduling_duration_seconds = Histogram::with_opts(
            HistogramOpts::new(
                "scheduling_duration_seconds",
                "Scheduling duration in seconds",
            )
            .namespace("kubernetes_rs")
            .buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]),
        )?;

        let pending_pods = Gauge::new("pending_pods", "Number of pending pods")?;

        let scheduled_pods_total =
            Counter::new("scheduled_pods_total", "Total number of scheduled pods")?;

        let scheduling_failures_total = CounterVec::new(
            Opts::new(
                "scheduling_failures_total",
                "Total number of scheduling failures",
            )
            .namespace("kubernetes_rs"),
            &["reason"],
        )?;

        registry.register(Box::new(scheduling_attempts_total.clone()))?;
        registry.register(Box::new(scheduling_duration_seconds.clone()))?;
        registry.register(Box::new(pending_pods.clone()))?;
        registry.register(Box::new(scheduled_pods_total.clone()))?;
        registry.register(Box::new(scheduling_failures_total.clone()))?;

        Ok(Self {
            scheduling_attempts_total,
            scheduling_duration_seconds,
            pending_pods,
            scheduled_pods_total,
            scheduling_failures_total,
        })
    }
}

/// Metrics for the kubelet
pub struct KubeletMetrics {
    /// Total number of containers started
    pub containers_started_total: CounterVec,

    /// Total number of container failures
    pub container_failures_total: CounterVec,

    /// Number of running containers
    pub containers_running: Gauge,

    /// Container start duration in seconds
    pub container_start_duration_seconds: Histogram,

    /// Node capacity
    pub node_capacity: GaugeVec,

    /// Node allocatable resources
    pub node_allocatable: GaugeVec,
}

impl KubeletMetrics {
    pub fn new(registry: &Registry) -> Result<Self, prometheus::Error> {
        let containers_started_total = CounterVec::new(
            Opts::new(
                "containers_started_total",
                "Total number of containers started",
            )
            .namespace("kubernetes_rs"),
            &["container", "pod", "namespace"],
        )?;

        let container_failures_total = CounterVec::new(
            Opts::new(
                "container_failures_total",
                "Total number of container failures",
            )
            .namespace("kubernetes_rs"),
            &["container", "pod", "namespace", "reason"],
        )?;

        let containers_running = Gauge::new("containers_running", "Number of running containers")?;

        let container_start_duration_seconds = Histogram::with_opts(
            HistogramOpts::new(
                "container_start_duration_seconds",
                "Container start duration in seconds",
            )
            .namespace("kubernetes_rs")
            .buckets(vec![0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0]),
        )?;

        let node_capacity = GaugeVec::new(
            Opts::new("node_capacity", "Node capacity").namespace("kubernetes_rs"),
            &["resource"],
        )?;

        let node_allocatable = GaugeVec::new(
            Opts::new("node_allocatable", "Node allocatable resources").namespace("kubernetes_rs"),
            &["resource"],
        )?;

        registry.register(Box::new(containers_started_total.clone()))?;
        registry.register(Box::new(container_failures_total.clone()))?;
        registry.register(Box::new(containers_running.clone()))?;
        registry.register(Box::new(container_start_duration_seconds.clone()))?;
        registry.register(Box::new(node_capacity.clone()))?;
        registry.register(Box::new(node_allocatable.clone()))?;

        Ok(Self {
            containers_started_total,
            container_failures_total,
            containers_running,
            container_start_duration_seconds,
            node_capacity,
            node_allocatable,
        })
    }
}

/// Metrics for etcd storage
pub struct StorageMetrics {
    /// Total number of storage operations
    pub operations_total: CounterVec,

    /// Storage operation duration in seconds
    pub operation_duration_seconds: HistogramVec,

    /// Total number of storage errors
    pub errors_total: CounterVec,

    /// Number of stored objects by type
    pub objects_count: GaugeVec,
}

impl StorageMetrics {
    pub fn new(registry: &Registry) -> Result<Self, prometheus::Error> {
        let operations_total = CounterVec::new(
            Opts::new(
                "storage_operations_total",
                "Total number of storage operations",
            )
            .namespace("kubernetes_rs"),
            &["operation", "resource_type"],
        )?;

        let operation_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "storage_operation_duration_seconds",
                "Storage operation duration in seconds",
            )
            .namespace("kubernetes_rs")
            .buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]),
            &["operation", "resource_type"],
        )?;

        let errors_total = CounterVec::new(
            Opts::new("storage_errors_total", "Total number of storage errors")
                .namespace("kubernetes_rs"),
            &["operation", "resource_type"],
        )?;

        let objects_count = GaugeVec::new(
            Opts::new("storage_objects_count", "Number of stored objects")
                .namespace("kubernetes_rs"),
            &["resource_type", "namespace"],
        )?;

        registry.register(Box::new(operations_total.clone()))?;
        registry.register(Box::new(operation_duration_seconds.clone()))?;
        registry.register(Box::new(errors_total.clone()))?;
        registry.register(Box::new(objects_count.clone()))?;

        Ok(Self {
            operations_total,
            operation_duration_seconds,
            errors_total,
            objects_count,
        })
    }
}

type ResetHook = Box<dyn Fn() + Send + Sync>;

static RESETTABLES: std::sync::Mutex<Vec<ResetHook>> = std::sync::Mutex::new(Vec::new());

/// Register a process-global metric (one registered in
/// `prometheus::default_registry()`, this port's `legacyregistry`) so that
/// `DELETE /metrics` resets it. Upstream's registry tracks every `Resettable`
/// metric registered through it (`kubeRegistry.resettables`); the prometheus
/// crate cannot enumerate a registry's collectors, so owners opt in.
pub fn register_resettable(hook: impl Fn() + Send + Sync + 'static) {
    RESETTABLES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(Box::new(hook));
}

/// Hook for [`register_tracked`]: a labelled `*Vec` metric records its reset
/// hook (the only kind upstream's `Resettable` covers); unlabelled counters,
/// gauges and histograms do nothing, so they survive `DELETE /metrics`.
pub trait TrackReset {
    fn track_reset(&self) {}
}

impl<T: prometheus::core::MetricVecBuilder + 'static> TrackReset
    for prometheus::core::MetricVec<T>
{
    fn track_reset(&self) {
        let tracked = self.clone();
        register_resettable(move || tracked.reset());
    }
}

impl<P: prometheus::core::Atomic> TrackReset for prometheus::core::GenericCounter<P> {}
impl<P: prometheus::core::Atomic> TrackReset for prometheus::core::GenericGauge<P> {}
impl TrackReset for prometheus::Histogram {}

/// `legacyregistry.MustRegister`: registers `collector` in `registry` and, for
/// a labelled metric, tracks its `Reset` for `DELETE /metrics`, as
/// `kubeRegistry.Register` appends every `Resettable` to `kr.resettables`
/// (component-base/metrics/registry.go:325-345). Use it for everything put in
/// the process-global registry.
pub fn register_tracked<C>(registry: &Registry, collector: &C) -> prometheus::Result<()>
where
    C: prometheus::core::Collector + TrackReset + Clone + 'static,
{
    registry.register(Box::new(collector.clone()))?;
    // The hook list is process-wide, so only the process-global registry
    // (`legacyregistry`) joins it; a private registry's vectors are reset by
    // their owner (`MetricsRegistry::reset`) and must not be retained here or
    // reset by an unrelated `DELETE /metrics`.
    if std::ptr::eq(registry, prometheus::default_registry()) {
        collector.track_reset();
    }
    Ok(())
}

/// Alias kept for the labelled-metric call sites.
pub use register_tracked as register_vec;

/// Reset the process-global metrics, for a `legacyregistry` whose other
/// registries are reset by their owners.
pub fn reset_registered() {
    for hook in RESETTABLES.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        hook();
    }
}

/// Global metrics registry
pub struct MetricsRegistry {
    pub registry: Registry,
    pub api_server: Option<Arc<ApiServerMetrics>>,
    pub scheduler: Option<Arc<SchedulerMetrics>>,
    pub kubelet: Option<Arc<KubeletMetrics>>,
    pub storage: Option<Arc<StorageMetrics>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self {
            registry: Registry::new(),
            api_server: None,
            scheduler: None,
            kubelet: None,
            storage: None,
        }
    }

    pub fn with_api_server_metrics(mut self) -> Result<Self, prometheus::Error> {
        let metrics = Arc::new(ApiServerMetrics::new(&self.registry)?);
        self.api_server = Some(metrics);
        Ok(self)
    }

    pub fn with_scheduler_metrics(mut self) -> Result<Self, prometheus::Error> {
        let metrics = Arc::new(SchedulerMetrics::new(&self.registry)?);
        self.scheduler = Some(metrics);
        Ok(self)
    }

    pub fn with_kubelet_metrics(mut self) -> Result<Self, prometheus::Error> {
        let metrics = Arc::new(KubeletMetrics::new(&self.registry)?);
        self.kubelet = Some(metrics);
        Ok(self)
    }

    /// Invoke Reset on every resettable (labelled `*Vec`) metric, as
    /// `kubeRegistry.Reset` does for `kr.resettables`
    /// (k8s.io/component-base/metrics/registry.go:395-402); unlabelled
    /// counters/gauges are not `Resettable` upstream either. Also runs the
    /// process-global hooks added with [`register_resettable`].
    pub fn reset(&self) {
        if let Some(m) = &self.api_server {
            m.requests_total.reset();
            m.request_duration_seconds.reset();
            m.errors_total.reset();
        }
        if let Some(m) = &self.scheduler {
            m.scheduling_attempts_total.reset();
            m.scheduling_failures_total.reset();
        }
        if let Some(m) = &self.kubelet {
            m.containers_started_total.reset();
            m.container_failures_total.reset();
            m.node_capacity.reset();
            m.node_allocatable.reset();
        }
        if let Some(m) = &self.storage {
            m.operations_total.reset();
            m.operation_duration_seconds.reset();
            m.errors_total.reset();
            m.objects_count.reset();
        }
        reset_registered();
    }

    /// This registry and the process-global one, as one `legacyregistry`.
    pub fn families(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.families_with(Vec::new())
    }

    /// [`Self::families`] plus the ones a custom collector built for this
    /// scrape alone (`StableCollector`, component-base/metrics/collector.go).
    fn families_with(
        &self,
        collected: Vec<prometheus::proto::MetricFamily>,
    ) -> Vec<prometheus::proto::MetricFamily> {
        let mut metric_families = self.registry.gather();
        metric_families.extend(collected);
        // `prometheus::default_registry()` is this port's `legacyregistry`
        // (k8s.io/component-base/metrics/legacyregistry): the process-global
        // registry components such as the kubelet's volume manager register
        // into (e.g. `registerSELinuxMetrics`) and `/metrics` serves.
        metric_families.extend(prometheus::default_registry().gather());
        metric_families.sort_by(|a, b| a.name().cmp(b.name()));
        metric_families
    }

    /// Get metrics in Prometheus text format
    pub fn gather(&self) -> String {
        self.gather_with(Vec::new())
    }

    /// [`Self::gather`] with this scrape's own families.
    pub fn gather_with(&self, collected: Vec<prometheus::proto::MetricFamily>) -> String {
        use prometheus::Encoder;
        let encoder = prometheus::TextEncoder::new();
        let mut buffer = Vec::new();
        // `--disabled-metrics` applies to every registry.
        let families = self.families_with(collected);
        let families = crate::metrics_options::enabled_families(&families);
        encoder.encode(&families, &mut buffer).unwrap();
        String::from_utf8(buffer).unwrap()
    }
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod disabled_metrics_tests {
    use super::*;

    /// `--disabled-metrics` (component-base/metrics/registry.go:138-143)
    /// removes a family from the `/metrics` this registry serves.
    #[test]
    fn gather_leaves_out_disabled_metrics() {
        let off = prometheus::IntCounter::new("gather_disabled_off_total", "help").unwrap();
        let on = prometheus::IntCounter::new("gather_disabled_on_total", "help").unwrap();
        prometheus::default_registry()
            .register(Box::new(off))
            .unwrap();
        prometheus::default_registry()
            .register(Box::new(on))
            .unwrap();
        crate::metrics_options::set_disabled_metric("gather_disabled_off_total");
        let body = MetricsRegistry::new().gather();
        assert!(!body.contains("gather_disabled_off_total"), "{body}");
        assert!(body.contains("gather_disabled_on_total"), "{body}");
    }
}
