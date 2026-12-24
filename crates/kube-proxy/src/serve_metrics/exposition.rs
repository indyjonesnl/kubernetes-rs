//! SLI routes and legacy-registry exposition from server.go:466,474.
use axum::{
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use kubernetes_rs_common::promhttp;
use prometheus::{
    GaugeVec, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
};
use std::sync::OnceLock;

struct Metrics {
    slis: Registry,
    healthcheck: GaugeVec,
    healthchecks_total: IntCounterVec,
    process_start: GaugeVec,
    healthz: IntCounterVec,
    livez: IntCounterVec,
    started: i64,
    scrapes: IntCounterVec,
    in_flight: IntGauge,
    _instrumentation: Registry,
}

fn metrics() -> &'static Metrics {
    static METRICS: OnceLock<Metrics> = OnceLock::new();
    METRICS.get_or_init(|| {
        // slis/metrics.go:33-58: these health checks have a separate registry.
        let slis = Registry::new();
        let healthcheck = GaugeVec::new(
            Opts::new(
                "kubernetes_healthcheck",
                "[STABLE] This metric records the result of a single healthcheck.",
            ),
            &["name", "type"],
        )
        .expect("static SLI gauge definition");
        let healthchecks_total = IntCounterVec::new(
            Opts::new(
                "kubernetes_healthchecks_total",
                "[STABLE] This metric records the results of all healthcheck.",
            ),
            &["name", "type", "status"],
        )
        .expect("static SLI counter definition");
        let process_start = GaugeVec::new(
            Opts::new(
                "process_start_time_seconds",
                "[ALPHA] Start time of the process since unix epoch in seconds.",
            ),
            &[],
        )
        .expect("static process gauge definition");
        for collector in [
            Box::new(healthcheck.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(healthchecks_total.clone()),
            Box::new(process_start.clone()),
        ] {
            slis.register(collector).expect("unique SLI metric names");
        }
        let started = chrono::Utc::now().timestamp();
        // processstarttime_others.go:29-40 and procfs/proc_stat.go:218-223:
        // use boot time plus process start ticks/100, falling back to now
        // only when procfs cannot be read (processstarttime.go:37-40).
        let process_started = process_start_time().unwrap_or(started as f64);
        process_start
            .with_label_values(&[] as &[&str])
            .set(process_started);
        // pkg/proxy/metrics/metrics.go:231-250,324-325: response counters live
        // in the legacy registry, not the SLI registry.
        let healthz = IntCounterVec::new(
            Opts::new(
                "kubeproxy_proxy_healthz_total",
                "[ALPHA] Cumulative proxy healthz HTTP status",
            ),
            &["code"],
        )
        .expect("static proxy health counter");
        let livez = IntCounterVec::new(
            Opts::new(
                "kubeproxy_proxy_livez_total",
                "[ALPHA] Cumulative proxy livez HTTP status",
            ),
            &["code"],
        )
        .expect("static proxy live counter");
        kubernetes_rs_common::observability::register_tracked(
            prometheus::default_registry(),
            &healthz,
        )
        .expect("proxy health metrics registered once");
        kubernetes_rs_common::observability::register_tracked(
            prometheus::default_registry(),
            &livez,
        )
        .expect("proxy live metrics registered once");
        // legacyregistry/registry.go:63-65 registers scrape instrumentation
        // with Prometheus.DefaultRegisterer, a distinct registry from the
        // legacy gatherer. These counters are not returned by /metrics.
        // promhttp/http.go:286-320 initializes 200/500/503 and in-flight.
        let instrumentation = Registry::new();
        let scrapes = IntCounterVec::new(
            Opts::new(
                "promhttp_metric_handler_requests_total",
                "Total number of scrapes by HTTP status code.",
            ),
            &["code"],
        )
        .expect("static scrape counter");
        for code in ["200", "500", "503"] {
            scrapes.with_label_values(&[code]);
        }
        let in_flight = IntGauge::new(
            "promhttp_metric_handler_requests_in_flight",
            "Current number of scrapes being served.",
        )
        .expect("static in-flight gauge");
        instrumentation
            .register(Box::new(scrapes.clone()))
            .expect("unique scrape counter");
        instrumentation
            .register(Box::new(in_flight.clone()))
            .expect("unique scrape gauge");
        Metrics {
            slis,
            healthcheck,
            healthchecks_total,
            process_start,
            healthz,
            livez,
            started,
            scrapes,
            in_flight,
            _instrumentation: instrumentation,
        }
    })
}

fn process_start_time() -> Option<f64> {
    let process = std::fs::read_to_string("/proc/self/stat").ok()?;
    let (_, fields) = process.rsplit_once(')')?;
    let ticks: f64 = fields.split_whitespace().nth(19)?.parse().ok()?;
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let boot: f64 = stat
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .parse()
        .ok()?;
    Some(boot + ticks / 100.0)
}

struct InFlight<'a>(Option<&'a IntGauge>);
impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if let Some(gauge) = self.0 {
            gauge.dec();
        }
    }
}

pub(super) fn initialize() {
    let _ = metrics();
}

/// The kube-proxy collectors of pkg/proxy/metrics/metrics.go:38-322
/// (subsystem `kubeproxy`). Recording hooks use these handles. The two
/// nfacct collectors (metrics.go:147,278) are `NfacctCollector`s.
pub struct KubeProxyMetrics {
    pub sync_proxy_rules_latency: HistogramVec,
    pub sync_full_proxy_rules_latency: HistogramVec,
    pub sync_partial_proxy_rules_latency: HistogramVec,
    pub sync_proxy_rules_last_timestamp: GaugeVec,
    pub network_programming_latency: HistogramVec,
    pub endpoint_changes_pending: IntGauge,
    pub endpoint_changes_total: IntCounter,
    pub service_changes_pending: IntGauge,
    pub service_changes_total: IntCounter,
    pub iptables_restore_failures_total: IntCounterVec,
    pub iptables_partial_restore_failures_total: IntCounterVec,
    pub iptables_rules_total: GaugeVec,
    pub iptables_rules_last_sync: GaugeVec,
    pub nftables_sync_failures_total: IntCounterVec,
    pub nftables_cleanup_failures_total: IntCounterVec,
    pub sync_proxy_rules_last_queued_timestamp: GaugeVec,
    pub sync_proxy_rules_no_local_endpoints_total: GaugeVec,
    pub reconcile_conntrack_flows_latency: HistogramVec,
    pub reconcile_conntrack_flows_deleted_entries_total: IntCounterVec,
}

const ALPHA: &str = "[ALPHA] ";

fn opts(name: &str, help: &str) -> Opts {
    Opts::new(name, format!("{ALPHA}{help}"))
}

fn histogram(name: &str, help: &str, buckets: Vec<f64>) -> HistogramVec {
    HistogramVec::new(
        HistogramOpts::new(name, format!("{ALPHA}{help}")).buckets(buckets),
        &["ip_family"],
    )
    .expect("static histogram definition")
}

fn counter_vec(name: &str, help: &str) -> IntCounterVec {
    IntCounterVec::new(opts(name, help), &["ip_family"]).expect("static counter definition")
}

fn gauge_vec(name: &str, help: &str, labels: &[&str]) -> GaugeVec {
    GaugeVec::new(opts(name, help), labels).expect("static gauge definition")
}

/// metrics.go:38-322 definitions.
pub fn kube_proxy_metrics() -> &'static KubeProxyMetrics {
    static M: OnceLock<KubeProxyMetrics> = OnceLock::new();
    M.get_or_init(|| {
        // metrics.ExponentialBuckets(0.001, 2, 15)
        let exp = || prometheus::exponential_buckets(0.001, 2.0, 15).expect("static buckets");
        // metrics.go:92-101 MergeBuckets of four LinearBuckets.
        let mut programming = Vec::new();
        for (start, width, count) in [
            (0.25, 0.25, 2),
            (1.0, 1.0, 59),
            (60.0, 5.0, 12),
            (120.0, 30.0, 7),
        ] {
            programming
                .extend(prometheus::linear_buckets(start, width, count).expect("static buckets"));
        }
        KubeProxyMetrics {
            sync_proxy_rules_latency: histogram(
                "kubeproxy_sync_proxy_rules_duration_seconds",
                "SyncProxyRules latency in seconds",
                exp(),
            ),
            sync_full_proxy_rules_latency: histogram(
                "kubeproxy_sync_full_proxy_rules_duration_seconds",
                "SyncProxyRules latency in seconds for full resyncs",
                exp(),
            ),
            sync_partial_proxy_rules_latency: histogram(
                "kubeproxy_sync_partial_proxy_rules_duration_seconds",
                "SyncProxyRules latency in seconds for partial resyncs",
                exp(),
            ),
            sync_proxy_rules_last_timestamp: gauge_vec(
                "kubeproxy_sync_proxy_rules_last_timestamp_seconds",
                "The last time proxy rules were successfully synced",
                &["ip_family"],
            ),
            network_programming_latency: histogram(
                "kubeproxy_network_programming_duration_seconds",
                "In Cluster Network Programming Latency in seconds",
                programming,
            ),
            endpoint_changes_pending: IntGauge::with_opts(opts(
                "kubeproxy_sync_proxy_rules_endpoint_changes_pending",
                "Pending proxy rules Endpoint changes",
            ))
            .expect("static gauge definition"),
            endpoint_changes_total: IntCounter::with_opts(opts(
                "kubeproxy_sync_proxy_rules_endpoint_changes_total",
                "Cumulative proxy rules Endpoint changes",
            ))
            .expect("static counter definition"),
            service_changes_pending: IntGauge::with_opts(opts(
                "kubeproxy_sync_proxy_rules_service_changes_pending",
                "Pending proxy rules Service changes",
            ))
            .expect("static gauge definition"),
            service_changes_total: IntCounter::with_opts(opts(
                "kubeproxy_sync_proxy_rules_service_changes_total",
                "Cumulative proxy rules Service changes",
            ))
            .expect("static counter definition"),
            iptables_restore_failures_total: counter_vec(
                "kubeproxy_sync_proxy_rules_iptables_restore_failures_total",
                "Cumulative proxy iptables restore failures",
            ),
            iptables_partial_restore_failures_total: counter_vec(
                "kubeproxy_sync_proxy_rules_iptables_partial_restore_failures_total",
                "Cumulative proxy iptables partial restore failures",
            ),
            iptables_rules_total: gauge_vec(
                "kubeproxy_sync_proxy_rules_iptables_total",
                "Total number of iptables rules owned by kube-proxy",
                &["table", "ip_family"],
            ),
            iptables_rules_last_sync: gauge_vec(
                "kubeproxy_sync_proxy_rules_iptables_last",
                "Number of iptables rules written by kube-proxy in last sync",
                &["table", "ip_family"],
            ),
            nftables_sync_failures_total: counter_vec(
                "kubeproxy_sync_proxy_rules_nftables_sync_failures_total",
                "Cumulative proxy nftables sync failures",
            ),
            nftables_cleanup_failures_total: counter_vec(
                "kubeproxy_sync_proxy_rules_nftables_cleanup_failures_total",
                "Cumulative proxy nftables cleanup failures",
            ),
            sync_proxy_rules_last_queued_timestamp: gauge_vec(
                "kubeproxy_sync_proxy_rules_last_queued_timestamp_seconds",
                "The last time a sync of proxy rules was queued",
                &["ip_family"],
            ),
            sync_proxy_rules_no_local_endpoints_total: gauge_vec(
                "kubeproxy_sync_proxy_rules_no_local_endpoints_total",
                "Number of services with a Local traffic policy and no endpoints",
                &["traffic_policy", "ip_family"],
            ),
            reconcile_conntrack_flows_latency: histogram(
                "kubeproxy_conntrack_reconciler_sync_duration_seconds",
                "ReconcileConntrackFlowsLatency latency in seconds",
                exp(),
            ),
            reconcile_conntrack_flows_deleted_entries_total: counter_vec(
                "kubeproxy_conntrack_reconciler_deleted_entries_total",
                "Cumulative conntrack flows deleted by conntrack reconciler",
            ),
        }
    })
}

/// `nfacctMetricCollector` (metrics.go:389): the packet count of one nfacct
/// counter, read on every scrape.
struct NfacctCollector {
    client: std::sync::Mutex<Box<dyn crate::nfacct::Interface>>,
    counter: &'static str,
    /// The description, and the sample of the scrape in progress.
    template: IntCounter,
}

impl NfacctCollector {
    fn new(
        client: Box<dyn crate::nfacct::Interface>,
        counter: &'static str,
        name: &str,
        help: &str,
    ) -> Self {
        Self {
            client: std::sync::Mutex::new(client),
            counter,
            template: IntCounter::with_opts(opts(name, help)).expect("static counter definition"),
        }
    }
}

impl prometheus::core::Collector for NfacctCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.template.desc()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let mut client = self.client.lock().unwrap_or_else(|e| e.into_inner());
        match client.get(self.counter) {
            Ok(counter) => {
                // The client lock also serialises these two.
                self.template.reset();
                self.template.inc_by(counter.packets);
                self.template.collect()
            }
            Err(e) => {
                tracing::error!(
                    "failed to collect nfacct counter, counter={}: {e}",
                    self.counter
                );
                Vec::new()
            }
        }
    }
}

/// metrics.go:333-340: the collectors of the two nfacct counters the iptables
/// rules feed; none on a kernel without nfacct (`newNFAcctMetricCollector`,
/// :376-387).
fn register_nfacct_collectors(registry: &Registry) {
    for (counter, name, help) in [
        (
            crate::nfacct::CT_STATE_INVALID_DROPPED_COUNTER,
            "kubeproxy_iptables_ct_state_invalid_dropped_packets_total",
            "packets dropped by iptables to work around conntrack problems",
        ),
        (
            crate::nfacct::LOCALHOST_NODEPORT_ACCEPTED_COUNTER,
            "kubeproxy_iptables_localhost_nodeports_accepted_packets_total",
            "Number of packets accepted on nodeports of loopback interface",
        ),
    ] {
        match crate::nfacct::new() {
            Ok(client) => registry
                .register(Box::new(NfacctCollector::new(
                    Box::new(client),
                    counter,
                    name,
                    help,
                )))
                .expect("kube-proxy metrics registered once"),
            Err(e) => tracing::error!("failed to initialize nfacct client: {e}"),
        }
    }
}

/// metrics.go:309-358 `RegisterMetrics(mode)`: register the collectors for
/// `mode` in the legacy registry, once per process. The healthz/livez
/// counters (also registered there) are registered by [`metrics`].
/// `Gauge.SetToCurrentTime`: seconds since the Unix epoch.
pub fn set_to_current_time(gauge: &prometheus::Gauge) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or_default();
    gauge.set(now);
}

pub fn register_metrics(mode: &str) {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let m = kube_proxy_metrics();
        let reg = prometheus::default_registry();
        macro_rules! add {
            ($c:expr) => {
                kubernetes_rs_common::observability::register_tracked(reg, $c)
                    .expect("kube-proxy metrics registered once")
            };
        }
        // Core kube-proxy metrics for all backends (:314-325).
        add!(&m.sync_proxy_rules_latency);
        add!(&m.sync_proxy_rules_last_queued_timestamp);
        add!(&m.sync_proxy_rules_last_timestamp);
        add!(&m.endpoint_changes_pending);
        add!(&m.endpoint_changes_total);
        add!(&m.service_changes_pending);
        add!(&m.service_changes_total);
        add!(&m.network_programming_latency);
        add!(&m.sync_proxy_rules_no_local_endpoints_total);
        let conntrack = || {
            add!(&m.reconcile_conntrack_flows_latency);
            add!(&m.reconcile_conntrack_flows_deleted_entries_total);
        };
        match mode {
            "iptables" => {
                register_nfacct_collectors(reg);
                add!(&m.sync_full_proxy_rules_latency);
                add!(&m.sync_partial_proxy_rules_latency);
                add!(&m.iptables_restore_failures_total);
                add!(&m.iptables_partial_restore_failures_total);
                add!(&m.iptables_rules_total);
                add!(&m.iptables_rules_last_sync);
                conntrack();
            }
            "ipvs" => {
                add!(&m.iptables_restore_failures_total);
                conntrack();
            }
            "nftables" => {
                add!(&m.sync_full_proxy_rules_latency);
                add!(&m.sync_partial_proxy_rules_latency);
                add!(&m.nftables_sync_failures_total);
                add!(&m.nftables_cleanup_failures_total);
                conntrack();
            }
            // kernelspace: no winkernel-specific metrics.
            _ => {}
        }
    });
}

/// slis/metrics.go:66-73: successful root health checks record a gauge and count.
pub(super) fn observe_ping() {
    let metrics = metrics();
    metrics
        .healthcheck
        .with_label_values(&["ping", "healthz"])
        .set(1.0);
    metrics
        .healthchecks_total
        .with_label_values(&["ping", "healthz", "success"])
        .inc();
}

/// proxy_health.go:229-235,256-261: count each handler's returned HTTP code.
pub(super) fn observe_proxy_probe(healthz: bool, code: &str) {
    let metrics = metrics();
    let counter = if healthz {
        &metrics.healthz
    } else {
        &metrics.livez
    };
    counter.with_label_values(&[code]).inc();
}

// Port of vendor/github.com/munnerz/goautoneg/autoneg.go:98-165. Sort accept
// clauses by quality and specificity; expfmt falls back to text regardless of q.
pub(super) fn render(headers: HeaderMap, slis: bool, method: Method) -> Response {
    let metrics = metrics();
    // component-base/metrics/http.go:77-85 and registry.go:396-401:
    // DELETE resets every resettable collector in the SLI registry only.
    if slis && method == Method::DELETE {
        metrics.healthcheck.reset();
        metrics.healthchecks_total.reset();
        metrics.process_start.reset();
        return (
            [("Content-Type", "text/plain; charset=utf-8")],
            "metrics reset\n",
        )
            .into_response();
    }
    // promhttp.InstrumentHandlerInFlight defers decrement even on panic.
    let _in_flight = if slis {
        InFlight(None)
    } else {
        metrics.in_flight.inc();
        InFlight(Some(&metrics.in_flight))
    };
    let families = if slis {
        metrics.slis.gather()
    } else {
        prometheus::default_registry().gather()
    };
    let accept = headers
        .get("accept")
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default();
    let result = promhttp::encode(&families, accept);
    // promhttp/http.go:157-158: process-start header is independent of format.
    let response = match result {
        Ok((content_type, mut body)) => {
            let compressed = promhttp::wants_gzip(
                headers
                    .get_all("accept-encoding")
                    .iter()
                    .filter_map(|h| h.to_str().ok()),
            );
            if compressed {
                body = promhttp::gzip(&body);
            }
            let mut response = (
                [
                    ("Content-Type", content_type),
                    ("Process-Start-Time-Unix", metrics.started.to_string()),
                ],
                body,
            )
                .into_response();
            if compressed {
                response.headers_mut().insert(
                    "Content-Encoding",
                    axum::http::HeaderValue::from_static("gzip"),
                );
            }
            response
        }
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("An error has occurred while serving metrics:\n\n{error}\n"),
        )
            .into_response(),
    };
    // InstrumentHandlerCounter updates only after serving the response.
    if !slis {
        metrics
            .scrapes
            .with_label_values(&[response.status().as_str()])
            .inc();
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nfacct::{Counter, Error, Interface};

    struct OneCounter(Option<u64>);

    impl Interface for OneCounter {
        fn ensure(&mut self, _: &str) -> Result<(), Error> {
            Ok(())
        }
        fn add(&mut self, _: &str) -> Result<(), Error> {
            Ok(())
        }
        fn get(&mut self, name: &str) -> Result<Counter, Error> {
            let packets = self.0.ok_or(Error::ObjectNotFound)?;
            Ok(Counter {
                name: name.to_string(),
                packets,
                bytes: 100,
            })
        }
        fn list(&mut self) -> (Vec<Counter>, Result<(), Error>) {
            (Vec::new(), Ok(()))
        }
    }

    /// metrics.go:389-420 `nfacctMetricCollector`: the packet count as a
    /// counter, and no sample when it cannot be read.
    #[test]
    fn nfacct_collector_reports_the_packet_count() {
        let registry = Registry::new();
        for (name, packets) in [("read_total", Some(7)), ("missing_total", None)] {
            registry
                .register(Box::new(NfacctCollector::new(
                    Box::new(OneCounter(packets)),
                    "counter",
                    name,
                    "help",
                )))
                .unwrap();
        }
        let families = registry.gather();
        assert_eq!(families.len(), 1, "{families:?}");
        assert_eq!(families[0].name(), "read_total");
        assert_eq!(families[0].help(), "[ALPHA] help");
        assert_eq!(families[0].get_metric()[0].get_counter().value(), 7.0);
    }

    // legacyregistry/registry.go:63-65 and promhttp/http.go:286-320:
    // count legacy scrapes, but don't instrument the separate SLI handler.
    #[test]
    #[serial_test::serial]
    fn legacy_scrapes_are_instrumented_separately() {
        let metrics = metrics();
        let before = metrics.scrapes.with_label_values(&["200"]).get();
        assert_eq!(render(HeaderMap::new(), false, Method::GET).status(), 200);
        assert_eq!(
            metrics.scrapes.with_label_values(&["200"]).get(),
            before + 1
        );
        assert_eq!(metrics.in_flight.get(), 0);
        assert_eq!(render(HeaderMap::new(), true, Method::GET).status(), 200);
        assert_eq!(
            metrics.scrapes.with_label_values(&["200"]).get(),
            before + 1
        );
        assert!(metrics
            ._instrumentation
            .gather()
            .iter()
            .any(|family| family.name() == "promhttp_metric_handler_requests_total"));
    }
}
