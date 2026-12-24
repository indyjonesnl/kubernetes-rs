//! The series every component's `legacyregistry` carries, registered in the
//! process default registry (this port's `legacyregistry`):
//!
//! - the process collector (`component-base/metrics/legacyregistry/registry.go:39`,
//!   client_golang `process_collector{,_procfsenabled}.go`);
//! - `kubernetes_build_info` (`metrics/prometheus/version/metrics.go`);
//! - `kubernetes_feature_enabled` (`metrics/prometheus/feature/metrics.go`);
//! - the leader election series (`metrics/prometheus/clientgo/leaderelection/metrics.go`).
//!
//! `go_*` has no counterpart: there is no Go runtime.

use crate::observability::register_tracked;
use prometheus::core::{Collector, Desc};
use prometheus::{proto::MetricFamily, Counter, Gauge, GaugeVec, IntCounterVec, Opts};
use std::sync::{LazyLock, Once};

/// `init()` of `legacyregistry` and of `metrics/prometheus/version`: registers
/// the process collector and `kubernetes_build_info`. Every component's main
/// calls it; later calls (the all-in-one binary) do nothing.
pub fn register() {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        prometheus::default_registry()
            .register(Box::new(ProcessCollector::new()))
            .expect("process collector registered once");
        record_build_info();
    });
}

fn record_build_info() {
    let labels = [
        "major",
        "minor",
        "git_version",
        "git_commit",
        "git_tree_state",
        "build_date",
        "go_version",
        "compiler",
        "platform",
    ];
    let build_info = GaugeVec::new(
        Opts::new(
            "kubernetes_build_info",
            "[ALPHA] A metric with a constant '1' value labeled by major, minor, git version, \
             git commit, git tree state, build date, Go version, and compiler from which \
             Kubernetes was built, and platform on which it is running.",
        ),
        &labels,
    )
    .expect("valid kubernetes_build_info opts");
    register_tracked(prometheus::default_registry(), &build_info)
        .expect("kubernetes_build_info registered once");
    let info = crate::compatibility::base_version_get();
    build_info
        .with_label_values(&[
            &info.major,
            &info.minor,
            &info.git_version,
            &info.git_commit,
            &info.git_tree_state,
            &info.build_date,
            &info.go_version,
            &info.compiler,
            &info.platform,
        ])
        .set(1.0);
}

static FEATURE_INFO: LazyLock<GaugeVec> = LazyLock::new(|| {
    let g = GaugeVec::new(
        Opts::new(
            "kubernetes_feature_enabled",
            "[BETA] This metric records the data about the stage and enablement of a k8s \
             feature.",
        ),
        &["name", "stage"],
    )
    .expect("valid kubernetes_feature_enabled opts");
    register_tracked(prometheus::default_registry(), &g)
        .expect("kubernetes_feature_enabled registered once");
    g
});

/// `featureGate.AddMetrics` (featuregate/feature_gate.go:925-929): one series
/// per known gate. Call after `--feature-gates` has been applied.
pub fn add_feature_metrics() {
    for (name, stage, enabled) in crate::feature_gates::all_gates() {
        FEATURE_INFO
            .with_label_values(&[name, stage])
            .set(f64::from(u8::from(enabled)));
    }
}

static LEADER_STATUS: LazyLock<GaugeVec> = LazyLock::new(|| {
    let g = GaugeVec::new(
        Opts::new(
            "leader_election_master_status",
            "[ALPHA] Gauge of if the reporting system is master of the relevant lease, 0 \
             indicates backup, 1 indicates master. 'name' is the string used to identify the \
             lease. Please make sure to group by name.",
        ),
        &["name"],
    )
    .expect("valid leader_election_master_status opts");
    register_tracked(prometheus::default_registry(), &g)
        .expect("leader_election_master_status registered once");
    g
});

static LEADER_SLOWPATH: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let c = IntCounterVec::new(
        Opts::new(
            "leader_election_slowpath_total",
            "[ALPHA] Total number of slow path exercised in renewing leader leases. 'name' is \
             the string used to identify the lease. Please make sure to group by name.",
        ),
        &["name"],
    )
    .expect("valid leader_election_slowpath_total opts");
    register_tracked(prometheus::default_registry(), &c)
        .expect("leader_election_slowpath_total registered once");
    c
});

/// `leaderAdapter.On` / `Off`.
pub(crate) fn set_leader_status(name: &str, leading: bool) {
    LEADER_STATUS
        .with_label_values(&[name])
        .set(f64::from(u8::from(leading)));
}

/// `leaderAdapter.SlowpathExercised`.
pub(crate) fn leader_slowpath_exercised(name: &str) {
    LEADER_SLOWPATH.with_label_values(&[name]).inc();
}

const PROCESS_METRICS: [(&str, &str, bool); 9] = [
    (
        "process_cpu_seconds_total",
        "Total user and system CPU time spent in seconds.",
        true,
    ),
    (
        "process_open_fds",
        "Number of open file descriptors.",
        false,
    ),
    (
        "process_max_fds",
        "Maximum number of open file descriptors.",
        false,
    ),
    (
        "process_virtual_memory_bytes",
        "Virtual memory size in bytes.",
        false,
    ),
    (
        "process_virtual_memory_max_bytes",
        "Maximum amount of virtual memory available in bytes.",
        false,
    ),
    (
        "process_resident_memory_bytes",
        "Resident memory size in bytes.",
        false,
    ),
    (
        "process_start_time_seconds",
        "Start time of the process since unix epoch in seconds.",
        false,
    ),
    (
        "process_network_receive_bytes_total",
        "Number of bytes received by the process over the network.",
        true,
    ),
    (
        "process_network_transmit_bytes_total",
        "Number of bytes sent by the process over the network.",
        true,
    ),
];

/// `processCollector`: reads `/proc/self` at every scrape. A value that cannot
/// be read is left out of that scrape.
struct ProcessCollector {
    descs: Vec<Desc>,
}

impl ProcessCollector {
    fn new() -> Self {
        let descs = PROCESS_METRICS
            .iter()
            .map(|(name, help, _)| {
                Desc::new(
                    (*name).to_string(),
                    (*help).to_string(),
                    Vec::new(),
                    Default::default(),
                )
                .expect("valid process metric desc")
            })
            .collect();
        Self { descs }
    }
}

impl Collector for ProcessCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let values = process_values();
        PROCESS_METRICS
            .iter()
            .zip(values)
            .filter_map(|(&(name, help, counter), value)| {
                let value = value?;
                let mut families = if counter {
                    let c = Counter::new(name, help).ok()?;
                    c.inc_by(value);
                    c.collect()
                } else {
                    let g = Gauge::new(name, help).ok()?;
                    g.set(value);
                    g.collect()
                };
                families.pop()
            })
            .collect()
    }
}

/// The values of [`PROCESS_METRICS`], in its order.
fn process_values() -> [Option<f64>; 9] {
    let read = |path: &str| std::fs::read_to_string(path).unwrap_or_default();
    let stat = read("/proc/self/stat");
    // Field 3 onwards; the command name before it may hold spaces.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map(|(_, rest)| rest.split_whitespace().collect())
        .unwrap_or_default();
    let field = |i: usize| fields.get(i).and_then(|v| v.parse::<f64>().ok());
    // procfs `userHZ`.
    let cpu = field(11).zip(field(12)).map(|(u, s)| (u + s) / 100.0);
    // SAFETY: sysconf only reads a system constant.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as f64;
    let limits = read("/proc/self/limits");
    let netstat = read("/proc/self/net/netstat");
    [
        cpu,
        std::fs::read_dir("/proc/self/fd")
            .ok()
            .map(|d| d.count() as f64),
        soft_limit(&limits, "Max open files"),
        field(20),
        soft_limit(&limits, "Max address space"),
        field(21).map(|pages| pages * page_size),
        crate::slis::process_start_time(),
        ip_ext(&netstat, "InOctets"),
        ip_ext(&netstat, "OutOctets"),
    ]
}

/// The soft limit of a `/proc/<pid>/limits` row; `unlimited` is the largest
/// `uint64`, as procfs parses it.
fn soft_limit(limits: &str, name: &str) -> Option<f64> {
    let value = limits
        .lines()
        .find_map(|line| line.strip_prefix(name))?
        .split_whitespace()
        .next()?;
    if value == "unlimited" {
        return Some(u64::MAX as f64);
    }
    value.parse().ok()
}

/// A counter of the `IpExt:` header and value line pair of
/// `/proc/<pid>/net/netstat`.
fn ip_ext(netstat: &str, name: &str) -> Option<f64> {
    let mut lines = netstat.lines().filter_map(|l| l.strip_prefix("IpExt:"));
    let header = lines.next()?;
    let values = lines.next()?;
    let index = header.split_whitespace().position(|h| h == name)?;
    values.split_whitespace().nth(index)?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn family(name: &str) -> MetricFamily {
        prometheus::default_registry()
            .gather()
            .into_iter()
            .find(|f| f.name() == name)
            .unwrap_or_else(|| panic!("{name} is not exposed"))
    }

    #[test]
    fn register_exposes_the_process_collector_and_build_info() {
        register();
        register();
        for (name, _, counter) in PROCESS_METRICS {
            let exposed = family(name);
            let metric = &exposed.get_metric()[0];
            let value = if counter {
                metric.get_counter().value()
            } else {
                metric.get_gauge().value()
            };
            assert!(value >= 0.0, "{name} = {value}");
        }
        assert!(
            family("process_resident_memory_bytes").get_metric()[0]
                .get_gauge()
                .value()
                > 0.0
        );
        let build = family("kubernetes_build_info");
        let labels: std::collections::HashMap<_, _> = build.get_metric()[0]
            .get_label()
            .iter()
            .map(|l| (l.name(), l.value()))
            .collect();
        assert_eq!(labels["git_version"], "v1.35.0");
        assert_eq!(labels.len(), 9);
        assert_eq!(build.get_metric()[0].get_gauge().value(), 1.0);
    }

    #[test]
    fn feature_metrics_carry_stage_and_enablement() {
        add_feature_metrics();
        let family = family("kubernetes_feature_enabled");
        let series = |name: &str| {
            family
                .get_metric()
                .iter()
                .find(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "name" && l.value() == name)
                })
                .map(|m| {
                    let stage = m
                        .get_label()
                        .iter()
                        .find(|l| l.name() == "stage")
                        .unwrap()
                        .value()
                        .to_string();
                    (stage, m.get_gauge().value())
                })
        };
        // featuregate specials are known gates, off by default.
        assert_eq!(series("AllAlpha"), Some(("ALPHA".to_string(), 0.0)));
        assert_eq!(series("AllBeta"), Some(("BETA".to_string(), 0.0)));
        // A GA stage is the empty string (feature_gate.go:137).
        assert!(family.get_metric().iter().any(|m| m
            .get_label()
            .iter()
            .any(|l| l.name() == "stage" && l.value() == "")));
    }

    #[test]
    fn proc_rows_parse() {
        let limits = "Max open files            1024                 4096                 files\n\
                      Max address space         unlimited            unlimited            bytes\n";
        assert_eq!(soft_limit(limits, "Max open files"), Some(1024.0));
        assert_eq!(
            soft_limit(limits, "Max address space"),
            Some(u64::MAX as f64)
        );
        let netstat = "TcpExt: A\nTcpExt: 1\nIpExt: InNoRoutes InOctets OutOctets\n\
                       IpExt: 0 12 34\n";
        assert_eq!(ip_ext(netstat, "InOctets"), Some(12.0));
        assert_eq!(ip_ext(netstat, "OutOctets"), Some(34.0));
    }
}
