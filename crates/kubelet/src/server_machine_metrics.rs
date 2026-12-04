//! The `machine_*` metrics served on `/metrics/cadvisor`.
//!
//! Ports cadvisor's `metrics/prometheus_machine.go`
//! (`NewPrometheusMachineCollector`, `Collect`, `collectMachineInfo`,
//! `getMemoryByType`), registered in the same `compbasemetrics.NewKubeRegistry()`
//! as the CRI metrics collector (`pkg/kubelet/server/server.go`
//! `InstallAuthNotRequiredHandlers`). The set is the default one of Kubernetes
//! v1.35: the kubelet's `includedMetrics` (`pkg/kubelet/cadvisor/cadvisor_linux.go`
//! :87-97) does not contain `CPUTopologyMetrics`, so the NUMA topology families
//! (`machine_cpu_cache_capacity_bytes`, `machine_thread_siblings_count`,
//! `machine_node_*`) are not registered upstream either.
//!
//! - `machine_cpu_physical_cores`, `machine_cpu_cores`, `machine_cpu_sockets`,
//!   `machine_memory_bytes`, `machine_swap_bytes`,
//!   `machine_nvm_avg_power_budget_watts`: one series each.
//! - `machine_dimm_count`, `machine_dimm_capacity_bytes` (label `type`): only
//!   when `MemoryByType` is non-empty (`condition`).
//! - `machine_nvm_capacity` (label `mode`: `memory_mode`, `app_direct_mode`).
//! - `machine_scrape_error`: its own gauge, *without* the base labels
//!   (`prometheus.NewGauge` with no variable labels); set to 1 and the only
//!   output when machine info cannot be obtained.
//!
//! Every other series carries the base labels `machine_id`, `system_uuid`,
//! `boot_id` (`baseLabelsNames`). The sample timestamp is
//! `MachineInfo.Timestamp` (`prometheus.NewMetricWithTimestamp`), which the
//! kubelet clears before caching (`kubelet.go:679`), so none is emitted.
//!
//! The machine info is read once and served from that cache on every scrape:
//! the kubelet's `prometheusHostAdapter.GetMachineInfo` returns
//! `Kubelet.GetCachedMachineInfo` (`pkg/kubelet/kubelet_getters.go:457`), which
//! `NewMainKubelet` sets once from `cadvisor.MachineInfo()`
//! (`pkg/kubelet/kubelet.go:673-680`) and never refreshes. Where that read
//! fails the kubelet does not start; here the endpoint keeps serving and
//! reports `machine_scrape_error 1`.
//!
//! Not read: NVM (cAdvisor built without libipmctl returns the zero
//! `NVMInfo`, `nvm/machine_no_libipmctl.go`), so the NVM series are 0.

use crate::machine_info::MachineInfo;
use crate::server_resource_metrics::escape_label;
use std::collections::BTreeMap;
use std::fmt::Write as _;

/// A machine family: name, help, kind, and the rendered series lines.
pub struct MachineFamily {
    pub help: &'static str,
    pub kind: &'static str,
    /// Rendered series lines, in emission order (sorted by label values).
    pub lines: Vec<String>,
}

fn scrape_error_help() -> &'static str {
    "1 if there was an error while getting machine metrics, 0 otherwise."
}

/// `expfmt` `writeFloat` (client_golang `text_create.go`): Go's
/// `strconv.FormatFloat(f, 'g', -1, 64)` — shortest digits, exponent form when
/// the decimal exponent is below -4 or at least 6 (`2.147483648e+09`).
fn go_float(v: f64) -> String {
    let e = format!("{v:e}");
    let (mantissa, exp) = e.split_once('e').unwrap_or((&e, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    if (-4..6).contains(&exp) {
        return format!("{v}");
    }
    format!(
        "{mantissa}e{}{:02}",
        if exp < 0 { '-' } else { '+' },
        exp.abs()
    )
}

fn series(
    name: &'static str,
    info: &MachineInfo,
    extra: Option<(&'static str, &str)>,
    value: f64,
) -> String {
    let mut line = String::from(name);
    let mut labels: Vec<(&str, &str)> = vec![
        ("machine_id", info.machine_id.as_str()),
        ("system_uuid", info.system_uuid.as_str()),
        ("boot_id", info.boot_id.as_str()),
    ];
    labels.extend(extra);
    line.push('{');
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            line.push(',');
        }
        let _ = write!(line, "{k}=\"{}\"", escape_label(v));
    }
    line.push('}');
    // `NewMetricWithTimestamp`: the sample carries `MachineInfo.Timestamp`
    // (milliseconds) unless it is zero.
    let _ = write!(line, " {}", go_float(value));
    if info.timestamp_ms != 0 {
        let _ = write!(line, " {}", info.timestamp_ms);
    }
    line
}

/// Renders the `machine_*` families as an ordered map (sorted by family name).
///
/// When `machine_info` is `None` the error gauge is emitted with value 1 and
/// no metric families — matching `collectMachineInfo`, which sets the error
/// gauge and returns before emitting any metric.
pub fn machine_families(
    machine_info: Option<&MachineInfo>,
) -> BTreeMap<&'static str, MachineFamily> {
    let mut families: BTreeMap<&'static str, MachineFamily> = BTreeMap::new();

    families.insert(
        "machine_scrape_error",
        MachineFamily {
            help: scrape_error_help(),
            kind: "gauge",
            lines: vec![match machine_info {
                Some(_) => "machine_scrape_error 0".to_string(),
                None => "machine_scrape_error 1".to_string(),
            }],
        },
    );

    let Some(info) = machine_info else {
        return families;
    };
    let mut add = |name: &'static str, help: &'static str, lines: Vec<String>| {
        families.insert(
            name,
            MachineFamily {
                help,
                kind: "gauge",
                lines,
            },
        );
    };
    add(
        "machine_cpu_physical_cores",
        "Number of physical CPU cores.",
        vec![series(
            "machine_cpu_physical_cores",
            info,
            None,
            info.num_physical_cores as f64,
        )],
    );
    add(
        "machine_cpu_cores",
        "Number of logical CPU cores.",
        vec![series(
            "machine_cpu_cores",
            info,
            None,
            info.num_cores as f64,
        )],
    );
    add(
        "machine_cpu_sockets",
        "Number of CPU sockets.",
        vec![series(
            "machine_cpu_sockets",
            info,
            None,
            info.num_sockets as f64,
        )],
    );
    add(
        "machine_memory_bytes",
        "Amount of memory installed on the machine.",
        vec![series(
            "machine_memory_bytes",
            info,
            None,
            info.memory_capacity as f64,
        )],
    );
    add(
        "machine_swap_bytes",
        "Amount of swap memory available on the machine.",
        vec![series(
            "machine_swap_bytes",
            info,
            None,
            info.swap_capacity as f64,
        )],
    );
    // `condition: len(machineInfo.MemoryByType) != 0`; BTreeMap order is the
    // registry's label-value order.
    if !info.memory_by_type.is_empty() {
        add(
            "machine_dimm_count",
            "Number of RAM DIMM (all types memory modules) value labeled by dimm type.",
            info.memory_by_type
                .iter()
                .map(|(t, m)| {
                    series(
                        "machine_dimm_count",
                        info,
                        Some(("type", t)),
                        m.dimm_count as f64,
                    )
                })
                .collect(),
        );
        add(
            "machine_dimm_capacity_bytes",
            "Total RAM DIMM capacity (all types memory modules) value labeled by dimm type.",
            info.memory_by_type
                .iter()
                .map(|(t, m)| {
                    series(
                        "machine_dimm_capacity_bytes",
                        info,
                        Some(("type", t)),
                        m.capacity as f64,
                    )
                })
                .collect(),
        );
    }
    add(
        "machine_nvm_capacity",
        "NVM capacity value labeled by NVM mode (memory mode or app direct mode).",
        vec![
            series(
                "machine_nvm_capacity",
                info,
                Some(("mode", "app_direct_mode")),
                info.nvm_info.app_direct_mode_capacity as f64,
            ),
            series(
                "machine_nvm_capacity",
                info,
                Some(("mode", "memory_mode")),
                info.nvm_info.memory_mode_capacity as f64,
            ),
        ],
    );
    add(
        "machine_nvm_avg_power_budget_watts",
        "NVM power budget.",
        vec![series(
            "machine_nvm_avg_power_budget_watts",
            info,
            None,
            info.nvm_info.avg_power_budget as f64,
        )],
    );

    families
}

fn escape_help(h: &str) -> String {
    h.replace('\\', "\\\\").replace('\n', "\\n")
}

/// The full text-format exposition of all `machine_*` families, sorted by
/// family name (as the prometheus registry renders).
pub fn render_machine_metrics(machine_info: Option<&MachineInfo>) -> String {
    let mut out = String::new();
    for (name, fam) in machine_families(machine_info) {
        let _ = writeln!(out, "# HELP {name} {}", escape_help(fam.help));
        let _ = writeln!(out, "# TYPE {name} {}", fam.kind);
        for line in &fam.lines {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}
