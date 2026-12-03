//! The kubelet's `/metrics/cadvisor` endpoint, served from CRI metrics
//! plus the machine metrics from `server_machine_metrics`.
//!
//! Ports `pkg/kubelet/metrics/collectors/cri_metrics.go`
//! (`criMetricsCollector`: `NewCRIMetricsCollector`, `CollectWithStability`,
//! `criDescToProm`, `criMetricToProm`, `criTypeToProm`) and its registration
//! in `pkg/kubelet/server/server.go` `InstallDefaultHandlers`
//! (`PodAndContainerStatsFromCRI` branch, `cadvisorMetricsPath`), which fetches
//! the descriptors with CRI `ListMetricDescriptors` and the samples with CRI
//! `ListPodSandboxMetrics`. The `machine_*` metrics are the `machineCollector`
//! (`NewPrometheusMachineCollector`) registered in the same registry:
//! `pkg/kubelet/server/server.go` `InstallAuthNotRequiredHandlers`
//! (machine metrics are registered before the CRI collector and served
//! together with it).
//!
//! Deliberate deviations (this kubelet has no cAdvisor):
//! - Upstream's default (`PodAndContainerStatsFromCRI` is alpha, off) serves
//!   cAdvisor's `NewPrometheusCollector`; here the CRI branch is the only one.
//! - Upstream fetches descriptors once at registration and never retries on
//!   error; here they are fetched on the first scrape that succeeds, so a
//!   runtime that was not ready at startup does not empty the endpoint forever.
//! - The machine metrics are served from the machine info read once at router
//!   build time, as upstream serves `Kubelet.GetCachedMachineInfo`
//!   (see `server_machine_metrics.rs`).
//! - Gather ordering follows the Prometheus registry: families sorted by name,
//!   series sorted by label values, machine and CRI families in the same
//!   sorted stream.
//!
//! Machine-metric series are emitted regardless of CRI success, matching
//! the upstream registry where the machine collector runs independently.
//! The machine families are documented in `server_machine_metrics.rs`.

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use kubernetes_rs_cri::{v1, CriClient};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;
use tokio::sync::Mutex;

use crate::machine_info::MachineInfo;
use crate::server_machine_metrics::machine_families;
use crate::server_resource_metrics::escape_label;

/// Paths this module serves, for `/statusz` `RegisteredHandlePaths()`.
pub const PATHS: [&str; 1] = ["/metrics/cadvisor"];

/// `metrics.Desc` built by `criDescToProm`: label keys are variable labels.
#[derive(Debug, Clone, PartialEq)]
pub struct Desc {
    pub name: String,
    pub help: String,
    pub label_keys: Vec<String>,
}

/// `criMetricsCollector`.
#[derive(Debug, Clone, Default)]
pub struct CriMetricsCollector {
    descriptors: HashMap<String, Desc>,
}

/// `criDescToProm`.
fn cri_desc_to_prom(m: &v1::MetricDescriptor) -> Desc {
    Desc {
        name: m.name.clone(),
        help: m.help.clone(),
        label_keys: m.label_keys.clone(),
    }
}

fn escape_help(h: &str) -> String {
    h.replace('\\', "\\\\").replace('\n', "\\n")
}

type Series<'a> = (&'a Desc, &'static str, Vec<String>, String);

/// A metric family, regardless of its source (CRI or machine metrics).
struct Family<'a> {
    help: &'a str,
    kind: &'static str,
    /// Series keyed by their (label value) tuple, for ordering and dedup.
    series: BTreeMap<Vec<String>, String>,
}

impl Family<'_> {
    fn render(&self, out: &mut String, name: &str) {
        let _ = writeln!(out, "# HELP {name} {}", escape_help(self.help));
        let _ = writeln!(out, "# TYPE {name} {}", self.kind);
        for line in self.series.values() {
            out.push_str(line);
            out.push('\n');
        }
    }
}

impl CriMetricsCollector {
    /// The success path of `NewCRIMetricsCollector`: one descriptor per name.
    pub fn new(descs: &[v1::MetricDescriptor]) -> Self {
        Self {
            descriptors: descs
                .iter()
                .map(|d| (d.name.clone(), cri_desc_to_prom(d)))
                .collect(),
        }
    }

    /// `criMetricToProm` plus the text exposition of the const metric;
    /// `None` where Go returns an error.
    fn metric_to_prom(&self, m: &v1::Metric) -> Option<Series<'_>> {
        // Descriptor not present in pre-populated list of descriptors.
        let desc = self.descriptors.get(&m.name)?;
        let kind = match v1::MetricType::try_from(m.metric_type).ok()? {
            v1::MetricType::Counter => "counter",
            v1::MetricType::Gauge => "gauge",
        };
        // `NewConstMetric` fails on a label key/value count mismatch.
        if desc.label_keys.len() != m.label_values.len() {
            tracing::error!(
                "Error getting CRI prometheus metric descriptor={} \
                 (expected {} label values, got {})",
                desc.name,
                desc.label_keys.len(),
                m.label_values.len()
            );
            return None;
        }
        let value = m.value.as_ref().map(|v| v.value).unwrap_or(0) as f64;
        let mut line = desc.name.clone();
        if !desc.label_keys.is_empty() {
            line.push('{');
            for (i, (k, v)) in desc.label_keys.iter().zip(&m.label_values).enumerate() {
                if i > 0 {
                    line.push(',');
                }
                let _ = write!(line, "{k}=\"{}\"", escape_label(v));
            }
            line.push('}');
        }
        let _ = write!(line, " {value}");
        // Timestamp 0 means the runtime did not cache the result
        // (`NewLazyMetricWithTimestamp` only otherwise).
        if m.timestamp != 0 {
            let _ = write!(line, " {}", m.timestamp / 1_000_000);
        }
        Some((desc, kind, m.label_values.clone(), line))
    }

    fn cri_families<'a>(
        &'a self,
        pod_metrics: &[v1::PodSandboxMetrics],
    ) -> BTreeMap<String, Family<'a>> {
        let mut fams: BTreeMap<String, Family<'_>> = BTreeMap::new();
        let all = pod_metrics.iter().flat_map(|p| {
            p.metrics
                .iter()
                .chain(p.container_metrics.iter().flat_map(|c| c.metrics.iter()))
        });
        for m in all {
            if let Some((desc, kind, key, line)) = self.metric_to_prom(m) {
                fams.entry(desc.name.clone())
                    .or_insert_with(|| Family {
                        help: desc.help.as_str(),
                        kind,
                        series: BTreeMap::new(),
                    })
                    .series
                    .insert(key, line);
            }
        }
        fams
    }

    /// `CollectWithStability` followed by the registry's text exposition.
    pub fn render(&self, pod_metrics: &[v1::PodSandboxMetrics]) -> String {
        let fams = self.cri_families(pod_metrics);
        render_family_map(fams)
    }
}

fn render_family_map(fams: BTreeMap<String, Family<'_>>) -> String {
    let mut out = String::new();
    for (name, fam) in fams {
        fam.render(&mut out, &name);
    }
    out
}

/// The `/metrics/cadvisor` exposition: machine families and CRI families in
/// one sorted stream (as the upstream `compbasemetrics` registry renders).
///
/// `cri` may be `None` or `Some`; machine families are emitted either way so
/// that machine metrics survive a runtime that is not up yet.
pub fn render_with_machine<'a>(
    machine_info: Option<&MachineInfo>,
    cri: Option<&'a CriMetricsCollector>,
    pod_metrics: &[v1::PodSandboxMetrics],
) -> String {
    let mut merged: BTreeMap<String, Family<'a>> = BTreeMap::new();
    for (name, fam) in machine_families(machine_info) {
        merged.insert(
            name.to_string(),
            Family {
                help: fam.help,
                kind: fam.kind,
                series: fam
                    .lines
                    .iter()
                    .enumerate()
                    .map(|(i, l)| (vec![i.to_string()], l.clone()))
                    .collect(),
            },
        );
    }
    if let Some(collector) = cri {
        for (name, fam) in collector.cri_families(pod_metrics) {
            merged.entry(name).or_insert(fam);
        }
    }
    render_family_map(merged)
}

struct State {
    cri: Option<CriClient>,
    machine_info: Option<MachineInfo>,
    collector: Mutex<Option<Arc<CriMetricsCollector>>>,
}

async fn handle(state: Arc<State>) -> Response {
    let body = match state.cri.clone() {
        Some(mut cri) => scrape(&state, &mut cri).await,
        None => render_with_machine(state.machine_info.as_ref(), None, &[]),
    };
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

async fn scrape(state: &State, cri: &mut CriClient) -> String {
    let machine = state.machine_info.as_ref();
    let timeout = Some(cri.request_timeout());
    let collector = {
        let mut guard = state.collector.lock().await;
        if guard.is_none() {
            let req =
                kubernetes_rs_cri::with_deadline(v1::ListMetricDescriptorsRequest {}, timeout);
            match kubernetes_rs_cri::instrument_operation(
                "list_metric_descriptors",
                cri.runtime().list_metric_descriptors(req),
            )
            .await
            {
                Ok(r) => {
                    *guard = Some(Arc::new(CriMetricsCollector::new(
                        &r.into_inner().descriptors,
                    )))
                }
                Err(e) => tracing::error!("Error reading MetricDescriptors: {e}"),
            }
        }
        guard.clone()
    };
    let Some(collector) = collector else {
        // The runtime could not be queried yet: machine metrics are still
        // served (the machine collector does not depend on the CRI).
        return render_with_machine(machine, None, &[]);
    };
    let req = kubernetes_rs_cri::with_deadline(v1::ListPodSandboxMetricsRequest {}, timeout);
    match kubernetes_rs_cri::instrument_operation(
        "list_podsandbox_metrics",
        cri.runtime().list_pod_sandbox_metrics(req),
    )
    .await
    {
        Ok(r) => render_with_machine(machine, Some(&collector), &r.into_inner().pod_metrics),
        Err(e) => {
            tracing::error!("Failed to get pod metrics: {e}");
            render_with_machine(machine, Some(&collector), &[])
        }
    }
}

/// Route for `/metrics/cadvisor`.
pub fn router(cri: Option<CriClient>, machine_info: Option<MachineInfo>) -> Router {
    let state = Arc::new(State {
        cri,
        machine_info,
        collector: Mutex::new(None),
    });
    Router::new().route(
        "/metrics/cadvisor",
        any(move || {
            let state = state.clone();
            async move { handle(state).await }
        }),
    )
}
