//! The CRI stats source selection of `criStatsProvider.listPodStats`.
//!
//! Ports `pkg/kubelet/stats/cri_stats_provider.go` `listPodStats` (:163-190):
//! with `PodAndContainerStatsFromCRI` on, the stats come strictly from CRI
//! `ListPodSandboxStats` (`listPodStatsStrictlyFromCRI`, :257-261); if the
//! runtime answers `Unimplemented` the call falls back to the partially-CRI
//! path, whose CRI input is `ListContainerStats` with an empty filter
//! (`listPodStatsPartiallyFromCRI`, :193-198). Any other error is a legitimate
//! failure and is returned as is.
//!
//! [`list_pod_stats`] ports `listPodStatsStrictlyFromCRI` (:257-288) and
//! `listPodStatsPartiallyFromCRI` (:193-255, without its cAdvisor merge) with
//! their helpers: `buildPodStats` (:587), `makeContainerStats` (:736),
//! `getFsInfo` (:564), `addPodCPUMemoryStats` / `addSwapStats` /
//! `addIOStats` (:627-725, the sum over containers), `addCRIPod*Stats`
//! (`cri_stats_provider_linux.go:60-130`), `getPodAndContainerMaps` with
//! `removeTerminatedPods` / `removeTerminatedContainers` (:476, :1052,
//! :1089), and `makePodStorageStats` / `calcEphemeralStorage`
//! (`stats/helper.go:420-500`). The host filesystem side is
//! [`crate::host_stats_provider`].
//!
//! Also ported: `makePSIStats` (:929) and the `KubeletPSI` IO/PSI parts.
//!
//! Not ported (tracked in #5539): the cAdvisor merge of the partial path
//! (pod network and process stats, pod cgroup CPU/memory) and the
//! `cpuUsageCache` fallback for `UsageNanoCores`.
//!
//! Deliberate deviation: the fallback is logged at `debug` (upstream
//! `logger.V(5)`).

use std::collections::HashMap;

use chrono::{DateTime, TimeZone, Utc};
use kubernetes_rs_cri::{v1, CriClient, CriError};
use serde::Serialize;
use tonic::Code;
use tracing::{debug, error};

use crate::host_stats_provider::HostStats;
use crate::server_stats::VolumeStats;

/// Raw CRI stats for the pods of a node, by the path that produced them.
#[derive(Debug, Clone, PartialEq)]
pub enum CriStats {
    /// `ListPodSandboxStats` (strictly from CRI).
    PodSandbox(Vec<v1::PodSandboxStats>),
    /// `ListContainerStats` (partially from CRI).
    Container(Vec<v1::ContainerStats>),
}

/// True for the `status.FromError` + `codes.Unimplemented` check
/// (`cri_stats_provider.go:178-181`); a non-gRPC error is not a fallback case.
pub fn is_unimplemented(err: &CriError) -> bool {
    matches!(err, CriError::Rpc { source, .. } if source.code() == Code::Unimplemented)
}

/// Fetch the CRI stats `listPodStats` builds its result from.
/// `from_cri` is the `PodAndContainerStatsFromCRI` feature gate.
pub async fn list_cri_stats(cri: &mut CriClient, from_cri: bool) -> Result<CriStats, CriError> {
    if from_cri {
        match cri
            .list_pod_sandbox_stats(Some(v1::PodSandboxStatsFilter::default()))
            .await
        {
            Ok(stats) => return Ok(CriStats::PodSandbox(stats)),
            Err(e) if is_unimplemented(&e) => debug!(
                err = %e,
                "CRI implementation must be updated to support ListPodSandboxStats if \\
                 PodAndContainerStatsFromCRI is enabled; falling back to ListContainerStats"
            ),
            Err(e) => return Err(e),
        }
    }
    let stats = cri
        .list_container_stats(Some(v1::ContainerStatsFilter::default()))
        .await?;
    Ok(CriStats::Container(stats))
}

/// `statsapi.PodReference` (`stats/v1alpha1/types.go`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize)]
pub struct PodReference {
    pub name: String,
    pub namespace: String,
    pub uid: String,
}

/// `statsapi.CPUStats`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CpuStats {
    pub time: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage_nano_cores: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage_core_nano_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub psi: Option<PsiStats>,
}

/// `statsapi.PSIData`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct PsiData {
    pub total: u64,
    pub avg10: f64,
    pub avg60: f64,
    pub avg300: f64,
}

/// `statsapi.PSIStats`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct PsiStats {
    pub full: PsiData,
    pub some: PsiData,
}

/// `statsapi.IOStats`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct IoStats {
    pub time: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub psi: Option<PsiStats>,
}

/// `statsapi.FsStats` (`stats/v1alpha1/types.go:369-391`).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FsStats {
    pub time: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub available_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capacity_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub used_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inodes_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inodes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inodes_used: Option<u64>,
}

/// `statsapi.MemoryStats`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryStats {
    pub time: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub available_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub working_set_bytes: Option<u64>,
    #[serde(rename = "rssBytes", skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_faults: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub major_page_faults: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub psi: Option<PsiStats>,
}

/// `statsapi.SwapStats`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SwapStats {
    pub time: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub swap_usage_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub swap_available_bytes: Option<u64>,
}

/// `statsapi.InterfaceStats`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InterfaceStats {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rx_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rx_errors: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_errors: Option<u64>,
}

/// `statsapi.NetworkStats` (the embedded `InterfaceStats` is flattened).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkStats {
    pub time: Option<DateTime<Utc>>,
    #[serde(flatten)]
    pub interface: InterfaceStats,
    pub interfaces: Vec<InterfaceStats>,
}

/// `statsapi.ProcessStats`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessStats {
    #[serde(rename = "process_count", skip_serializing_if = "Option::is_none")]
    pub process_count: Option<u64>,
}

/// `statsapi.ContainerStats`, limited to the CRI-derived fields.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContainerStats {
    pub name: String,
    pub start_time: Option<DateTime<Utc>>,
    pub cpu: CpuStats,
    pub memory: MemoryStats,
    pub swap: SwapStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub io: Option<IoStats>,
    pub rootfs: FsStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logs: Option<FsStats>,
}

/// `statsapi.PodStats`, limited to the CRI-derived fields. `volume` is
/// attached by the caller from the fs resource analyzer.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PodStats {
    pub pod_ref: PodReference,
    pub start_time: Option<DateTime<Utc>>,
    /// `Containers []ContainerStats json:"containers"` (no `omitempty`): a nil
    /// slice is `null` on the wire. `buildPodStats` leaves it nil; it becomes a
    /// list only once a container is appended (`ps.Containers = append(...)`).
    pub containers: Option<Vec<ContainerStats>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu: Option<CpuStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<MemoryStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<NetworkStats>,
    #[serde(rename = "process_stats", skip_serializing_if = "Option::is_none")]
    pub process_stats: Option<ProcessStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub io: Option<IoStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub swap: Option<SwapStats>,
    #[serde(rename = "ephemeral-storage", skip_serializing_if = "Option::is_none")]
    pub ephemeral_storage: Option<FsStats>,
}

/// `time.Unix(0, nanos)`.
fn unix_nanos(nanos: i64) -> Option<DateTime<Utc>> {
    Some(Utc.timestamp_nanos(nanos))
}

/// `valueOfUInt64Value`.
fn value_of(v: &Option<v1::UInt64Value>) -> Option<u64> {
    v.as_ref().map(|v| v.value)
}

/// `KubeletPSI` feature gate.
pub(crate) fn psi_enabled() -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled("KubeletPSI").unwrap_or(false)
}

/// `makePSIStats` (`cri_stats_provider.go:929-954`): nil unless `KubeletPSI`
/// is on and the runtime reported PSI.
fn make_psi_stats(stats: &Option<v1::PsiStats>) -> Option<PsiStats> {
    let stats = stats.as_ref().filter(|_| psi_enabled())?;
    let data = |d: &Option<v1::PsiData>| {
        d.as_ref()
            .map(|d| PsiData {
                total: d.total,
                avg10: d.avg10,
                avg60: d.avg60,
                avg300: d.avg300,
            })
            .unwrap_or_default()
    };
    Some(PsiStats {
        full: data(&stats.full),
        some: data(&stats.some),
    })
}

/// `buildPodStats` (`cri_stats_provider.go:587`): the summary start time is
/// the sandbox creation time.
pub fn build_pod_stats(sandbox: &v1::PodSandbox) -> PodStats {
    let meta = sandbox.metadata.clone().unwrap_or_default();
    PodStats {
        pod_ref: PodReference {
            name: meta.name,
            uid: meta.uid,
            namespace: meta.namespace,
        },
        start_time: unix_nanos(sandbox.created_at),
        ..Default::default()
    }
}

/// The CRI-reported fields of `makeContainerStats` (`:736-830`);
/// [`add_container_host_stats`] adds the rest. `UsageNanoCores` is the
/// CRI-reported value; upstream's `cpuUsageCache` fallback is not ported.
pub fn make_container_stats(
    stats: &v1::ContainerStats,
    container: &v1::Container,
) -> ContainerStats {
    let now = Utc::now();
    let mut result = ContainerStats {
        name: stats
            .attributes
            .as_ref()
            .and_then(|a| a.metadata.as_ref())
            .map(|m| m.name.clone())
            .unwrap_or_default(),
        start_time: unix_nanos(container.created_at),
        ..Default::default()
    };
    match &stats.cpu {
        Some(cpu) => {
            result.cpu.time = unix_nanos(cpu.timestamp);
            result.cpu.usage_core_nano_seconds = value_of(&cpu.usage_core_nano_seconds);
            result.cpu.usage_nano_cores = value_of(&cpu.usage_nano_cores);
            result.cpu.psi = make_psi_stats(&cpu.psi);
        }
        None => {
            result.cpu.time = Some(now);
            result.cpu.usage_core_nano_seconds = Some(0);
            result.cpu.usage_nano_cores = Some(0);
        }
    }
    match &stats.memory {
        Some(mem) => {
            result.memory.time = unix_nanos(mem.timestamp);
            result.memory.working_set_bytes = value_of(&mem.working_set_bytes);
            result.memory.usage_bytes = value_of(&mem.usage_bytes);
            result.memory.rss_bytes = value_of(&mem.rss_bytes);
            result.memory.psi = make_psi_stats(&mem.psi);
        }
        None => {
            result.memory.time = Some(now);
            result.memory.working_set_bytes = Some(0);
            result.memory.usage_bytes = Some(0);
            result.memory.rss_bytes = Some(0);
        }
    }
    match &stats.swap {
        Some(swap) => {
            result.swap.time = unix_nanos(swap.timestamp);
            result.swap.swap_usage_bytes = value_of(&swap.swap_usage_bytes);
            result.swap.swap_available_bytes = value_of(&swap.swap_available_bytes);
        }
        None => {
            result.swap.time = Some(now);
            result.swap.swap_usage_bytes = Some(0);
            result.swap.swap_available_bytes = Some(0);
        }
    }
    if psi_enabled() {
        result.io = Some(match &stats.io {
            Some(io) => IoStats {
                time: unix_nanos(io.timestamp),
                psi: make_psi_stats(&io.psi),
            },
            None => IoStats {
                time: Some(now),
                psi: None,
            },
        });
    }
    if let Some(layer) = &stats.writable_layer {
        result.rootfs.time = unix_nanos(layer.timestamp);
        result.rootfs.used_bytes = value_of(&layer.used_bytes);
        result.rootfs.inodes_used = value_of(&layer.inodes_used);
    }
    result
}

fn interface_to_summary(iface: &v1::NetworkInterfaceUsage) -> InterfaceStats {
    InterfaceStats {
        name: iface.name.clone(),
        rx_bytes: value_of(&iface.rx_bytes),
        rx_errors: value_of(&iface.rx_errors),
        tx_bytes: value_of(&iface.tx_bytes),
        tx_errors: value_of(&iface.tx_errors),
    }
}

/// The host side of `makeContainerStats` (`:831-852`): the capacity of the
/// filesystem holding the writable layer, and the container log usage.
fn add_container_host_stats(
    result: &mut ContainerStats,
    stats: &v1::ContainerStats,
    sandbox: &v1::PodSandbox,
    container: &v1::Container,
    host: &HostStats,
) -> Result<(), CriError> {
    if let Some(fs_id) = stats.writable_layer.as_ref().and_then(|l| l.fs_id.as_ref()) {
        let info = host.fs_info(&fs_id.mountpoint).map_err(|e| {
            CriError::Invalid(format!(
                "get filesystem info: Failed to get the info of the filesystem with mountpoint: {e}"
            ))
        })?;
        if let Some(info) = info {
            result.rootfs.available_bytes = info.available_bytes;
            result.rootfs.capacity_bytes = info.capacity_bytes;
            result.rootfs.inodes_free = info.inodes_free;
            result.rootfs.inodes = info.inodes;
        }
    }
    let pod = sandbox.metadata.clone().unwrap_or_default();
    let name = container
        .metadata
        .as_ref()
        .map(|m| m.name.as_str())
        .unwrap_or_default();
    match host.container_log_stats(&pod.namespace, &pod.name, &pod.uid, name) {
        Ok(logs) => result.logs = Some(logs),
        Err(e) => error!(container = name, err = %e, "Unable to fetch container log stats"),
    }
    Ok(())
}

/// `addPodCPUMemoryStats` (`:627-676`), `addSwapStats` (`:678-701`) and
/// `addIOStats` (`:703-725`) without a cAdvisor pod cgroup: the pod is the
/// sum of its containers.
fn add_container_sums(ps: &mut PodStats, cs: &ContainerStats) {
    let add = |total: Option<u64>, v: Option<u64>| Some(total.unwrap_or(0) + v.unwrap_or(0));
    let cpu = ps.cpu.get_or_insert_with(CpuStats::default);
    cpu.time = cs.cpu.time;
    cpu.usage_core_nano_seconds = add(cpu.usage_core_nano_seconds, cs.cpu.usage_core_nano_seconds);
    cpu.usage_nano_cores = add(cpu.usage_nano_cores, cs.cpu.usage_nano_cores);

    let m = &cs.memory;
    let memory = ps.memory.get_or_insert_with(MemoryStats::default);
    memory.time = m.time;
    memory.available_bytes = add(memory.available_bytes, m.available_bytes);
    memory.usage_bytes = add(memory.usage_bytes, m.usage_bytes);
    memory.working_set_bytes = add(memory.working_set_bytes, m.working_set_bytes);
    memory.rss_bytes = add(memory.rss_bytes, m.rss_bytes);
    memory.page_faults = add(memory.page_faults, m.page_faults);
    memory.major_page_faults = add(memory.major_page_faults, m.major_page_faults);

    let swap = ps.swap.get_or_insert_with(|| SwapStats {
        time: cs.swap.time,
        ..Default::default()
    });
    swap.swap_available_bytes = add(swap.swap_available_bytes, cs.swap.swap_available_bytes);
    swap.swap_usage_bytes = add(swap.swap_usage_bytes, cs.swap.swap_usage_bytes);

    if let Some(io) = &cs.io {
        ps.io.get_or_insert(IoStats {
            time: io.time,
            psi: None,
        });
    }
}

fn add_usage(total: Option<u64>, v: Option<u64>) -> Option<u64> {
    match (total, v) {
        (Some(a), Some(b)) => Some(a + b),
        (a, b) => a.or(b),
    }
}

/// `calcEphemeralStorage` (`stats/helper.go:420-454`) with
/// `addContainerUsage` (`:456-470`) for the CRI stats provider.
pub fn calc_ephemeral_storage(
    containers: &[ContainerStats],
    volumes: &[VolumeStats],
    root_fs: &FsStats,
    pod_logs: Option<&FsStats>,
    etc_hosts: Option<&FsStats>,
) -> FsStats {
    let mut result = FsStats {
        used_bytes: None,
        inodes_used: None,
        ..root_fs.clone()
    };
    let mut add = |time: Option<DateTime<Utc>>, bytes: Option<u64>, inodes: Option<u64>| {
        result.used_bytes = add_usage(result.used_bytes, bytes);
        result.inodes_used = add_usage(result.inodes_used, inodes);
        result.time = result.time.max(time);
    };
    for c in containers {
        add(c.rootfs.time, c.rootfs.used_bytes, c.rootfs.inodes_used);
        if let Some(logs) = &c.logs {
            add(logs.time, logs.used_bytes, logs.inodes_used);
        }
    }
    for v in volumes {
        add(v.time, v.used_bytes, v.inodes_used);
    }
    for fs in [pod_logs, etc_hosts].into_iter().flatten() {
        add(fs.time, fs.used_bytes, fs.inodes_used);
    }
    result
}

/// `makePodStorageStats` (`stats/helper.go:474-500`). `ephemeral_volumes` are
/// the resource analyzer's; the caller attaches the summary's `volume` list.
fn make_pod_storage_stats(ps: &mut PodStats, ephemeral_volumes: &[VolumeStats], host: &HostStats) {
    let r = &ps.pod_ref;
    let logs = host
        .pod_log_stats(&r.namespace, &r.name, &r.uid)
        .map_err(|e| debug!(pod = %r.name, err = %e, "Unable to fetch pod log stats"))
        .ok();
    let etc_hosts = host
        .etc_hosts_stats(&r.uid)
        .map_err(|e| debug!(pod = %r.name, err = %e, "Unable to fetch pod etc hosts stats"))
        .ok()
        .flatten();
    ps.ephemeral_storage = Some(calc_ephemeral_storage(
        ps.containers.as_deref().unwrap_or_default(),
        ephemeral_volumes,
        host.root_fs(),
        logs.as_ref(),
        etc_hosts.as_ref(),
    ));
}

/// `addCRIPodMemoryStats` (`cri_stats_provider_linux.go:75-90`).
pub fn add_cri_pod_memory_stats(ps: &mut PodStats, sandbox_stats: &v1::PodSandboxStats) {
    let Some(mem) = sandbox_stats.linux.as_ref().and_then(|l| l.memory.as_ref()) else {
        return;
    };
    ps.memory = Some(MemoryStats {
        time: unix_nanos(mem.timestamp),
        available_bytes: value_of(&mem.available_bytes),
        usage_bytes: value_of(&mem.usage_bytes),
        working_set_bytes: value_of(&mem.working_set_bytes),
        rss_bytes: value_of(&mem.rss_bytes),
        page_faults: value_of(&mem.page_faults),
        major_page_faults: value_of(&mem.major_page_faults),
        psi: make_psi_stats(&mem.psi),
    });
}

/// `addCRIPodCPUStats` (`cri_stats_provider_linux.go:92-105`).
pub fn add_cri_pod_cpu_stats(ps: &mut PodStats, sandbox_stats: &v1::PodSandboxStats) {
    let Some(cpu) = sandbox_stats.linux.as_ref().and_then(|l| l.cpu.as_ref()) else {
        return;
    };
    ps.cpu = Some(CpuStats {
        time: unix_nanos(cpu.timestamp),
        usage_nano_cores: value_of(&cpu.usage_nano_cores),
        usage_core_nano_seconds: value_of(&cpu.usage_core_nano_seconds),
        psi: make_psi_stats(&cpu.psi),
    });
}

/// `addCRIPodNetworkStats` + `addCRIPodMemoryStats` + `addCRIPodCPUStats` +
/// `addCRIPodProcessStats` (`cri_stats_provider_linux.go:60-130`); each is a
/// no-op when the corresponding CRI field is absent.
pub fn add_cri_pod_stats(ps: &mut PodStats, sandbox_stats: &v1::PodSandboxStats) {
    let Some(linux) = sandbox_stats.linux.as_ref() else {
        return;
    };
    if let Some(net) = &linux.network {
        ps.network = Some(NetworkStats {
            time: unix_nanos(net.timestamp),
            interface: net
                .default_interface
                .as_ref()
                .map(interface_to_summary)
                .unwrap_or_default(),
            interfaces: net.interfaces.iter().map(interface_to_summary).collect(),
        });
    }
    add_cri_pod_memory_stats(ps, sandbox_stats);
    add_cri_pod_cpu_stats(ps, sandbox_stats);
    if let Some(process) = &linux.process {
        ps.process_stats = Some(ProcessStats {
            process_count: value_of(&process.process_count),
        });
    }
    // `addCRIPodIOStats` (`cri_stats_provider_linux.go:107-119`).
    if psi_enabled() {
        if let Some(io) = &linux.io {
            ps.io = Some(IoStats {
                time: unix_nanos(io.timestamp),
                psi: make_psi_stats(&io.psi),
            });
        }
    }
}

/// `removeTerminatedPods` (`:1052-1087`): per (name, namespace) keep the
/// READY sandboxes, or the newest one if none is ready.
fn remove_terminated_pods(mut pods: Vec<v1::PodSandbox>) -> Vec<v1::PodSandbox> {
    pods.sort_by_key(|p| p.created_at);
    let mut groups: HashMap<(String, String), Vec<v1::PodSandbox>> = HashMap::new();
    for pod in pods {
        let meta = pod.metadata.clone().unwrap_or_default();
        groups
            .entry((meta.name, meta.namespace))
            .or_default()
            .push(pod);
    }
    let mut result = Vec::new();
    for mut refs in groups.into_values() {
        if refs.len() == 1 {
            result.extend(refs);
            continue;
        }
        let ready: Vec<_> = refs
            .iter()
            .filter(|p| p.state == v1::PodSandboxState::SandboxReady as i32)
            .cloned()
            .collect();
        if ready.is_empty() {
            result.extend(refs.pop());
        } else {
            result.extend(ready);
        }
    }
    result
}

/// `removeTerminatedContainers` (`:1089-1112`): only running containers are
/// used for usage calculations.
fn remove_terminated_containers(containers: Vec<v1::Container>) -> Vec<v1::Container> {
    containers
        .into_iter()
        .filter(|c| c.state == v1::ContainerState::ContainerRunning as i32)
        .collect()
}

/// `getPodAndContainerMaps` (`:476-501`): (containerMap, podSandboxMap).
async fn get_pod_and_container_maps(
    cri: &mut CriClient,
) -> Result<
    (
        HashMap<String, v1::Container>,
        HashMap<String, v1::PodSandbox>,
    ),
    CriError,
> {
    let containers = cri
        .list_containers(Some(v1::ContainerFilter::default()))
        .await?;
    let sandboxes = cri
        .list_pod_sandbox(Some(v1::PodSandboxFilter::default()))
        .await?;
    let sandboxes = remove_terminated_pods(sandboxes);
    let containers = remove_terminated_containers(containers);
    Ok((
        containers.into_iter().map(|c| (c.id.clone(), c)).collect(),
        sandboxes.into_iter().map(|s| (s.id.clone(), s)).collect(),
    ))
}

/// `listPodStatsStrictlyFromCRI` (`:257-288`): one `PodStats` per sandbox
/// that CRI returned stats for and that is in the sandbox map.
pub fn pod_stats_strictly_from_cri(
    sandbox_stats: &[v1::PodSandboxStats],
    containers: &HashMap<String, v1::Container>,
    sandboxes: &HashMap<String, v1::PodSandbox>,
    host: &HostStats,
    ephemeral_volumes: &(dyn Fn(&str) -> Vec<VolumeStats> + Sync),
) -> Result<Vec<PodStats>, CriError> {
    let mut out = Vec::with_capacity(sandboxes.len());
    for stat in sandbox_stats {
        let Some(attrs) = stat.attributes.as_ref() else {
            debug!("Unable to find CRI stats for sandbox");
            continue;
        };
        let Some(sandbox) = sandboxes.get(&attrs.id) else {
            continue;
        };
        let mut ps = build_pod_stats(sandbox);
        // `addCRIPodContainerStats` (`cri_stats_provider_linux.go:36-58`).
        for cstat in stat.linux.iter().flat_map(|l| l.containers.iter()) {
            let Some(container) = cstat
                .attributes
                .as_ref()
                .and_then(|a| containers.get(&a.id))
            else {
                continue;
            };
            let mut cs = make_container_stats(cstat, container);
            add_container_host_stats(&mut cs, cstat, sandbox, container, host)?;
            ps.containers.get_or_insert_with(Vec::new).push(cs);
        }
        add_cri_pod_stats(&mut ps, stat);
        let volumes = ephemeral_volumes(&ps.pod_ref.uid);
        make_pod_storage_stats(&mut ps, &volumes, host);
        out.push(ps);
    }
    Ok(out)
}

/// `listPodStatsPartiallyFromCRI` (`:193-255`) without cAdvisor: the pods of
/// the running containers in `ListContainerStats`.
pub fn pod_stats_partially_from_cri(
    container_stats: &[v1::ContainerStats],
    containers: &HashMap<String, v1::Container>,
    sandboxes: &HashMap<String, v1::PodSandbox>,
    host: &HostStats,
    ephemeral_volumes: &(dyn Fn(&str) -> Vec<VolumeStats> + Sync),
) -> Result<Vec<PodStats>, CriError> {
    let mut pods: HashMap<&str, PodStats> = HashMap::new();
    for stat in container_stats {
        let Some(container) = stat.attributes.as_ref().and_then(|a| containers.get(&a.id)) else {
            continue;
        };
        let Some(sandbox) = sandboxes.get(&container.pod_sandbox_id) else {
            continue;
        };
        let ps = pods
            .entry(&container.pod_sandbox_id)
            .or_insert_with(|| build_pod_stats(sandbox));
        let mut cs = make_container_stats(stat, container);
        add_container_host_stats(&mut cs, stat, sandbox, container, host)?;
        add_container_sums(ps, &cs);
        ps.containers.get_or_insert_with(Vec::new).push(cs);
    }
    Ok(pods
        .into_values()
        .map(|mut ps| {
            let volumes = ephemeral_volumes(&ps.pod_ref.uid);
            make_pod_storage_stats(&mut ps, &volumes, host);
            ps
        })
        .collect())
}

/// `criStatsProvider.ListPodCPUAndMemoryStats` (`cri_stats_provider.go:382-474`)
/// for the `PodAndContainerStatsFromCRI` path: one `PodStats` per sandbox in
/// `ListPodSandboxStats` with only pod CPU and memory (`addCRIPodCPUStats`,
/// `addCRIPodMemoryStats`); it does not reuse `listPodStatsStrictlyFromCRI`.
/// `Ok(None)` for gate off or `Unimplemented`, where upstream falls back to
/// the cAdvisor-merging path (not ported, #5539). Other CRI errors are returned.
pub async fn list_pod_cpu_and_memory_stats(
    cri: &mut CriClient,
    from_cri: bool,
) -> Result<Option<Vec<PodStats>>, CriError> {
    if !from_cri {
        return Ok(None);
    }
    let (_containers, sandboxes) = get_pod_and_container_maps(cri).await?;
    match list_cri_stats(cri, true).await? {
        CriStats::PodSandbox(stats) => {
            let mut out = Vec::with_capacity(sandboxes.len());
            for stat in &stats {
                let Some(sandbox) = stat.attributes.as_ref().and_then(|a| sandboxes.get(&a.id))
                else {
                    continue;
                };
                let mut ps = build_pod_stats(sandbox);
                add_cri_pod_cpu_stats(&mut ps, stat);
                add_cri_pod_memory_stats(&mut ps, stat);
                out.push(ps);
            }
            Ok(Some(out))
        }
        CriStats::Container(_) => Ok(None),
    }
}

/// `criStatsProvider.ImageFsStats` (`:503-540`): the first image filesystem
/// the runtime reports. Upstream returns it as the container filesystem too.
pub async fn image_fs_stats(cri: &mut CriClient) -> Result<FsStats, CriError> {
    let response = cri.image_fs_info().await?;
    let Some(fs) = response.image_filesystems.first() else {
        return Err(CriError::Invalid(
            "imageFs information is unavailable".to_string(),
        ));
    };
    let mut stats = FsStats {
        time: unix_nanos(fs.timestamp),
        used_bytes: Some(value_of(&fs.used_bytes).unwrap_or_default()),
        inodes_used: value_of(&fs.inodes_used),
        ..Default::default()
    };
    let info = match &fs.fs_id {
        Some(id) => crate::host_stats_provider::dir_fs_info(&id.mountpoint)
            .map_err(|e| {
                CriError::Invalid(format!(
                    "get filesystem info: Failed to get the info of the filesystem with mountpoint: {e}"
                ))
            })?,
        None => None,
    };
    if let Some(info) = info {
        stats.available_bytes = info.available_bytes;
        stats.capacity_bytes = info.capacity_bytes;
        stats.inodes_free = info.inodes_free;
        stats.inodes = info.inodes;
    }
    Ok(stats)
}

/// `criStatsProvider.listPodStats` (`:163-190`): strictly from CRI with the
/// gate on, else (or on `Unimplemented`) partially from CRI.
pub async fn list_pod_stats(
    cri: &mut CriClient,
    from_cri: bool,
    host: &HostStats,
    ephemeral_volumes: &(dyn Fn(&str) -> Vec<VolumeStats> + Sync),
) -> Result<Vec<PodStats>, CriError> {
    let (containers, sandboxes) = get_pod_and_container_maps(cri).await?;
    match list_cri_stats(cri, from_cri).await? {
        CriStats::PodSandbox(stats) => {
            pod_stats_strictly_from_cri(&stats, &containers, &sandboxes, host, ephemeral_volumes)
        }
        CriStats::Container(stats) => {
            pod_stats_partially_from_cri(&stats, &containers, &sandboxes, host, ephemeral_volumes)
        }
    }
}
