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
//! [`list_pod_stats`] also ports `listPodStatsStrictlyFromCRI` (:257-288) and
//! its helpers for the CRI-derived parts of `statsapi.PodStats`: `buildPodStats`
//! (:587), `makeContainerStats` (:736, the CPU/memory/swap part),
//! `addCRIPodNetworkStats`, `addCRIPodMemoryStats`, `addCRIPodCPUStats` and
//! `addCRIPodProcessStats` (`cri_stats_provider_linux.go:60-130`), and
//! `getPodAndContainerMaps` with `removeTerminatedPods` /
//! `removeTerminatedContainers` (:476, :1052, :1089).
//!
//! Also ported: `makePSIStats` (:929), `addCRIPodIOStats` and the `KubeletPSI`
//! IO/PSI parts of `makeContainerStats`, plus the CRI-reported writable-layer
//! fields of the container rootfs (`used`/`inodesUsed`/time).
//!
//! Not ported yet (tracked in #5539): rootfs capacity/available (cAdvisor
//! `FsInfo`), container log stats, ephemeral-storage stats
//! (`makePodStorageStats` beyond the volume list the caller attaches), the
//! `cpuUsageCache` fallback for `UsageNanoCores`, and the partially-CRI
//! path's cAdvisor merge.
//!
//! Deliberate deviation: the fallback is logged at `debug` (upstream
//! `logger.V(5)`), and there is no cAdvisor to merge with in the fallback path.

use std::collections::HashMap;

use chrono::{DateTime, TimeZone, Utc};
use kubernetes_rs_cri::{v1, CriClient, CriError};
use serde::Serialize;
use tonic::Code;
use tracing::debug;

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

/// `statsapi.FsStats`, limited to the CRI-derived writable-layer fields.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FsStats {
    pub time: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub used_bytes: Option<u64>,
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
fn psi_enabled() -> bool {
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

/// `makeContainerStats` (`:736-854`) without the rootfs and log stats
/// (cAdvisor / host filesystem backed). `UsageNanoCores` is the CRI-reported
/// value; upstream's `cpuUsageCache` fallback is a later slice.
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
) -> Vec<PodStats> {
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
            ps.containers
                .get_or_insert_with(Vec::new)
                .push(make_container_stats(cstat, container));
        }
        add_cri_pod_stats(&mut ps, stat);
        out.push(ps);
    }
    out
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

/// `criStatsProvider.listPodStats` for the strictly-from-CRI path. Returns
/// `Ok(None)` when the stats are not available strictly from CRI (gate off,
/// or the runtime answered `Unimplemented` and upstream would fall back to
/// the cAdvisor-merging partial path, which this kubelet does not have).
pub async fn list_pod_stats(
    cri: &mut CriClient,
    from_cri: bool,
) -> Result<Option<Vec<PodStats>>, CriError> {
    if !from_cri {
        return Ok(None);
    }
    let (containers, sandboxes) = get_pod_and_container_maps(cri).await?;
    match list_cri_stats(cri, true).await? {
        CriStats::PodSandbox(stats) => Ok(Some(pod_stats_strictly_from_cri(
            &stats,
            &containers,
            &sandboxes,
        ))),
        CriStats::Container(_) => Ok(None),
    }
}
