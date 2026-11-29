//! The `machine_*` metrics served on `/metrics/cadvisor`.
//!
//! Ports cadvisor's `metrics/prometheus_machine.go`
//! (`NewPrometheusMachineCollector`, `Collect`, `getMemoryByType`) for the
//! base (non-topology) metric set of Kubernetes v1.35, registered in the
//! same `compbasemetrics.NewKubeRegistry()` as the CRI metrics collector
//! (`pkg/kubelet/server/server.go` `InstallAuthNotRequiredHandlers`,
//! `machineCollector`):
//!
//! - `machine_cpu_cores`  (NumCores)
//! - `machine_memory_bytes`  (MemoryCapacity)
//! - `machine_swap_bytes`  (SwapCapacity)
//! - `machine_scrape_error`  (gauge; 1 when machine info could not be read)
//!
//! Every series carries the base labels `machine_id`, `system_uuid`,
//! `boot_id` (`baseLabelsNames`), following the collect path of upstream,
//! which is what the text exposition actually shows.
//!
//! Deliberate deviations:
//! - `machine_cpu_physical_cores` / `machine_cpu_sockets` are not served:
//!   upstream reads them from `/proc/cpuinfo` (`GetPhysicalCores` /
//!   `GetSockets`), which this kubelet does not parse yet.
//! - `machine_dimm_count` / `machine_dimm_capacity_bytes` are not served:
//!   upstream reads `MemoryByType` from the EDAC memory controllers
//!   (`GetMachineMemoryByType`), which this kubelet does not read.
//! - `machine_nvm_capacity` / `machine_nvm_avg_power_budget_watts` are not
//!   served: upstream reads NVM info (`nvm.GetInfo`), which this kubelet
//!   does not read.
//! - The `CPUTopologyMetrics` set (`machine_cpu_cache_capacity_bytes`,
//!   `machine_thread_siblings_count`, `machine_node_memory_capacity_bytes`,
//!   `machine_node_hugepages_count`, `machine_node_distance`) is not served:
//!   it requires NUMA topology, which this kubelet does not read.
//! - No timestamps are emitted (upstream stamps each series with
//!   `machineInfo.Timestamp`; the rendered output is otherwise identical).

use crate::machine_info::MachineInfo;
use crate::server_resource_metrics::escape_label;
use std::collections::BTreeMap;
use std::fmt::Write as _;

/// A machine family: name, help, kind, and the rendered series lines.
pub struct MachineFamily {
    pub help: &'static str,
    pub kind: &'static str,
    /// Rendered series lines, in emission order.
    pub lines: Vec<String>,
}

fn scrape_error_help() -> &'static str {
    "1 if there was an error while getting machine metrics, 0 otherwise."
}

fn base_labels(info: &MachineInfo) -> Vec<(&'static str, &str)> {
    vec![
        ("machine_id", info.machine_id.as_str()),
        ("system_uuid", info.system_uuid.as_str()),
        ("boot_id", info.boot_id.as_str()),
    ]
}

fn machine_line(name: &'static str, info: &MachineInfo, value: f64) -> String {
    let mut line = String::from(name);
    let labels = base_labels(info);
    line.push('{');
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            line.push(',');
        }
        let _ = write!(line, "{k}=\"{}\"", escape_label(v));
    }
    line.push('}');
    let _ = write!(line, " {value}");
    line
}

/// Renders the `machine_*` families as an ordered map (sorted by family name).
///
/// When `machine_info` is `None` the error gauge is emitted with value 1 and
/// no metric families — matching the collect path of upstream, which sets
/// the error gauge and returns before emitting any metric.
pub fn machine_families(
    machine_info: Option<&MachineInfo>,
) -> BTreeMap<&'static str, MachineFamily> {
    let mut families: BTreeMap<&'static str, MachineFamily> = BTreeMap::new();

    let scrape_error = MachineFamily {
        help: scrape_error_help(),
        kind: "gauge",
        lines: vec![match machine_info {
            Some(_) => "machine_scrape_error 0".to_string(),
            None => "machine_scrape_error 1".to_string(),
        }],
    };
    families.insert("machine_scrape_error", scrape_error);

    if let Some(info) = machine_info {
        families.insert(
            "machine_cpu_cores",
            MachineFamily {
                help: "Number of logical CPU cores.",
                kind: "gauge",
                lines: vec![machine_line(
                    "machine_cpu_cores",
                    info,
                    info.num_cores as f64,
                )],
            },
        );
        families.insert(
            "machine_memory_bytes",
            MachineFamily {
                help: "Amount of memory installed on the machine.",
                kind: "gauge",
                lines: vec![machine_line(
                    "machine_memory_bytes",
                    info,
                    info.memory_capacity as f64,
                )],
            },
        );
        families.insert(
            "machine_swap_bytes",
            MachineFamily {
                help: "Amount of swap memory available on the machine.",
                kind: "gauge",
                lines: vec![machine_line(
                    "machine_swap_bytes",
                    info,
                    info.swap_capacity as f64,
                )],
            },
        );
    }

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
