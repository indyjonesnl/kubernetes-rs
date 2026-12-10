//! Port of `pkg/kubelet/util/swap/swap_util.go`: whether the kernel accepts
//! the tmpfs `noswap` mount option (`IsTmpfsNoswapOptionSupported`).
//!
//! Deviation: `utilkernel.GetVersion` / `version.ParseGeneric` and
//! `inuserns.RunningInUserNS` are small local helpers over the same files
//! (`/proc/sys/kernel/osrelease`, `/proc/self/uid_map`).
//!
//! Also holds the container swap limit calculation of
//! `pkg/kubelet/kuberuntime/kuberuntime_container_linux.go`
//! (`configureContainerSwapResources`, `GetContainerSwapBehavior`,
//! `swapConfigurationHelper`, `calcSwapForBurstablePods`) as pure functions
//! over an explicit [`SwapEnvironment`].

use std::sync::OnceLock;
use tracing::{error, info};

use kubernetes_rs_common::qos::{get_pod_qos, QoSClass};
use kubernetes_rs_common::resources::pod::{Container, Pod};
use kubernetes_rs_cri::v1;

use crate::cri_runtime::translate::parse_memory_bytes;
use crate::eviction::is_critical_pod;
use crate::volume_plugins::empty_dir::Mount;

/// `TmpfsNoswapOption`.
pub const TMPFS_NOSWAP_OPTION: &str = "noswap";
/// `utilkernel.TmpfsNoswapSupportKernelVersion` (`pkg/util/kernel/constants.go:47`).
pub const TMPFS_NOSWAP_SUPPORT_KERNEL_VERSION: &str = "6.4";

/// `version.ParseGeneric(s)`: the leading dotted run of numbers
/// (`^\s*v?([0-9]+(?:\.[0-9]+)*)(.*)*$`); anything after it is ignored.
pub fn parse_generic_version(s: &str) -> Option<Vec<u64>> {
    let s = s.trim_start();
    let s = s.strip_prefix('v').unwrap_or(s);
    let end = s
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(s.len());
    let mut parts = Vec::new();
    for p in s[..end].split('.') {
        if p.is_empty() {
            // "6." is not `[0-9]+(\.[0-9]+)*` followed by anything: the run
            // stops before the dangling dot.
            break;
        }
        parts.push(p.parse::<u64>().ok()?);
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts)
    }
}

/// `Version.AtLeast`: component-wise comparison, missing components are 0.
pub fn version_at_least(v: &[u64], min: &[u64]) -> bool {
    let n = v.len().max(min.len());
    for i in 0..n {
        let (a, b) = (
            v.get(i).copied().unwrap_or(0),
            min.get(i).copied().unwrap_or(0),
        );
        if a != b {
            return a > b;
        }
    }
    true
}

/// `utilkernel.GetVersion`: `/proc/sys/kernel/osrelease`.
fn kernel_version() -> Result<Vec<u64>, String> {
    let raw = std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map_err(|e| format!("failed to read os-release file: {e}"))?;
    parse_generic_version(raw.trim()).ok_or_else(|| "failed to parse kernel version".to_string())
}

/// `inuserns.RunningInUserNS` over the content of `/proc/self/uid_map`: true
/// unless the map is the single identity range `0 0 4294967295`. An unreadable
/// map means "not in a user namespace".
pub fn running_in_user_ns_from(uid_map: Option<&str>) -> bool {
    let Some(content) = uid_map else {
        return false;
    };
    let lines: Vec<Vec<&str>> = content
        .lines()
        .map(|l| l.split_whitespace().collect::<Vec<_>>())
        .filter(|f| !f.is_empty())
        .collect();
    !(lines.len() == 1 && lines[0] == ["0", "0", "4294967295"])
}

/// The helper closure of `IsTmpfsNoswapOptionSupported`, uncached.
fn is_tmpfs_noswap_option_supported_helper(mounter: &dyn Mount, mount_path: &str) -> bool {
    if running_in_user_ns_from(
        std::fs::read_to_string("/proc/self/uid_map")
            .ok()
            .as_deref(),
    ) {
        // Turning off swap in unprivileged tmpfs mounts unsupported
        // https://github.com/torvalds/linux/blob/v6.8/mm/shmem.c#L4004-L4011
        // https://github.com/kubernetes/kubernetes/issues/125137
        info!("Running under a user namespace - tmpfs noswap is not supported");
        return false;
    }

    let kernel = match kernel_version() {
        Ok(v) => v,
        Err(e) => {
            error!("cannot determine kernel version, unable to determine is tmpfs noswap is supported: {e}");
            return false;
        }
    };
    let min = parse_generic_version(TMPFS_NOSWAP_SUPPORT_KERNEL_VERSION).expect("static version");
    if version_at_least(&kernel, &min) {
        return true;
    }

    if mount_path.is_empty() {
        error!("mount path is empty, falling back to /tmp");
    }
    let base = if mount_path.is_empty() {
        std::env::temp_dir()
    } else {
        std::path::PathBuf::from(mount_path)
    };
    // os.MkdirTemp(mountPath, "tmpfs-noswap-test-")
    let dir = match tempfile_in(&base) {
        Ok(d) => d,
        Err(e) => {
            info!(
                "error creating dir to test if tmpfs noswap is enabled. Assuming not supported: mount path {}: {e}",
                base.display()
            );
            return false;
        }
    };
    let target = dir.to_string_lossy().into_owned();
    let supported = match mounter.mount_sensitive_without_systemd(
        "tmpfs",
        &target,
        "tmpfs",
        &[TMPFS_NOSWAP_OPTION.to_string()],
    ) {
        Err(e) => {
            info!("error mounting tmpfs with the noswap option. Assuming not supported: {e}");
            false
        }
        Ok(()) => {
            if let Err(e) = mounter.unmount(&target) {
                error!("error unmounting test tmpfs dir {target}: {e}");
            }
            true
        }
    };
    if let Err(e) = std::fs::remove_dir_all(&dir) {
        error!("error removing test tmpfs dir {target}: {e}");
    }
    supported
}

/// `os.MkdirTemp(dir, "tmpfs-noswap-test-")`.
fn tempfile_in(base: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    std::fs::create_dir_all(base)?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    for i in 0..100u32 {
        let p = base.join(format!(
            "tmpfs-noswap-test-{}{}",
            nanos.wrapping_add(i),
            std::process::id()
        ));
        match std::fs::create_dir(&p) {
            Ok(()) => return Ok(p),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists))
}

static TMPFS_NOSWAP_OPTION_SUPPORTED: OnceLock<bool> = OnceLock::new();

/// `IsTmpfsNoswapOptionSupported`: probed once per process
/// (`tmpfsNoswapOptionAvailabilityOnce`).
pub fn is_tmpfs_noswap_option_supported(mounter: &dyn Mount, mount_path: &str) -> bool {
    *TMPFS_NOSWAP_OPTION_SUPPORTED
        .get_or_init(|| is_tmpfs_noswap_option_supported_helper(mounter, mount_path))
}

/// `types.SwapBehavior` (`pkg/kubelet/types/swap.go`). The kubelet
/// configuration's `memorySwap.swapBehavior` ("" | "NoSwap" | "LimitedSwap").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwapBehavior {
    NoSwap,
    LimitedSwap,
}

impl SwapBehavior {
    /// Anything but `LimitedSwap` (including the empty default) behaves as
    /// `NoSwap`, as in `GetContainerSwapBehavior`/`configureContainerSwapResources`.
    pub fn from_config(s: &str) -> Self {
        if s == "LimitedSwap" {
            SwapBehavior::LimitedSwap
        } else {
            SwapBehavior::NoSwap
        }
    }
}

/// `Cgroup2MaxSwapFilename` (`pkg/kubelet/cm/cgroup_manager_linux.go`).
pub const CGROUP2_MAX_SWAP_FILENAME: &str = "memory.swap.max";

/// The inputs `kubeGenericRuntimeManager` reads for swap configuration:
/// `memorySwapBehavior`, `getSwapControllerAvailable()`,
/// `isCgroup2UnifiedMode()` and `machineInfo.{MemoryCapacity,SwapCapacity}`.
///
/// Deviation: the `NodeSwap` feature gate is GA and locked on in 1.35, so
/// `GetContainerSwapBehavior`'s gate check is not modelled.
#[derive(Debug, Clone, Copy)]
pub struct SwapEnvironment {
    pub behavior: SwapBehavior,
    pub swap_controller_available: bool,
    pub cgroup2_unified: bool,
    pub memory_capacity: u64,
    pub swap_capacity: u64,
}

/// `libcontainercgroups.IsCgroup2UnifiedMode`: `/sys/fs/cgroup` is a cgroup2
/// filesystem (`CGROUP2_SUPER_MAGIC`).
pub fn is_cgroup2_unified_mode() -> bool {
    const CGROUP2_SUPER_MAGIC: i64 = 0x6367_7270;
    match rustix::fs::statfs("/sys/fs/cgroup") {
        #[allow(clippy::unnecessary_cast)]
        Ok(st) => st.f_type as i64 == CGROUP2_SUPER_MAGIC,
        Err(_) => false,
    }
}

/// The cgroup v2 path from `/proc/self/cgroup` content: the `0::<path>` line
/// (`ParseCgroupFile`'s `cm[""]`).
fn cgroup2_path_from(proc_self_cgroup: &str) -> Option<&str> {
    proc_self_cgroup.lines().find_map(|l| l.strip_prefix("0::"))
}

/// `checkSwapControllerAvailability`
/// (`kuberuntime_container_linux.go:422`): the memsw limit file exists
/// (cgroup v1) or `memory.swap.max` exists in the kubelet's own cgroup
/// (cgroup v2; it is absent from the cgroup root).
fn check_swap_controller_availability() -> bool {
    let path = if is_cgroup2_unified_mode() {
        let Ok(content) = std::fs::read_to_string("/proc/self/cgroup") else {
            return false;
        };
        let Some(cg) = cgroup2_path_from(&content) else {
            return false;
        };
        std::path::Path::new("/sys/fs/cgroup")
            .join(cg.trim_start_matches('/'))
            .join(CGROUP2_MAX_SWAP_FILENAME)
    } else {
        std::path::PathBuf::from("/sys/fs/cgroup/memory/memory.memsw.limit_in_bytes")
    };
    path.exists()
}

/// `initSwapControllerAvailabilityCheck`: `sync.OnceValue` over
/// [`check_swap_controller_availability`].
pub fn swap_controller_available() -> bool {
    static AVAILABLE: OnceLock<bool> = OnceLock::new();
    *AVAILABLE.get_or_init(check_swap_controller_availability)
}

/// `calcSwapForBurstablePods`: the swap limit is
/// `(containerMemoryRequest / nodeTotalMemory) * totalPodsSwapAvailable`
/// (KEP-2400).
pub fn calc_swap_for_burstable_pods(
    container_memory_request: i64,
    node_total_memory: i64,
    total_pods_swap_available: i64,
) -> Result<i64, String> {
    if node_total_memory <= 0 {
        return Err("total node memory is 0".to_string());
    }
    if container_memory_request > node_total_memory {
        return Err(format!(
            "container request {container_memory_request} is larger than total node memory {node_total_memory}"
        ));
    }
    let proportion = container_memory_request as f64 / node_total_memory as f64;
    Ok((proportion * total_pods_swap_available as f64) as i64)
}

fn container_memory(container: &Container, limits: bool) -> i64 {
    container
        .resources
        .as_ref()
        .and_then(|r| {
            if limits {
                r.limits.as_ref()
            } else {
                r.requests.as_ref()
            }
        })
        .and_then(|m| m.get("memory"))
        .and_then(|q| parse_memory_bytes(q))
        .unwrap_or(0)
}

/// `GetContainerSwapBehavior`: `LimitedSwap` only for a non-critical Burstable
/// pod's container that requests memory and whose request differs from its
/// limit, with the swap controller available on cgroup v2.
pub fn get_container_swap_behavior(
    env: &SwapEnvironment,
    pod: &Pod,
    container: &Container,
) -> SwapBehavior {
    if env.behavior != SwapBehavior::LimitedSwap {
        return SwapBehavior::NoSwap;
    }
    if !env.swap_controller_available || !env.cgroup2_unified || is_critical_pod(pod) {
        return SwapBehavior::NoSwap;
    }
    let request = container_memory(container, false);
    let limit = container_memory(container, true);
    let does_not_request_memory = request == 0 && limit == 0;
    if get_pod_qos(pod) != QoSClass::Burstable || does_not_request_memory || request == limit {
        return SwapBehavior::NoSwap;
    }
    SwapBehavior::LimitedSwap
}

/// `swapConfigurationHelper.configureSwap`: cgroup v2 only.
fn configure_swap(env: &SwapEnvironment, lcr: &mut v1::LinuxContainerResources, swap: i64) {
    if !env.cgroup2_unified {
        tracing::error!("Swap configuration under cgroup v1 is unexpected");
        return;
    }
    lcr.unified
        .insert(CGROUP2_MAX_SWAP_FILENAME.to_string(), swap.to_string());
}

/// `swapConfigurationHelper.ConfigureNoSwap`.
fn configure_no_swap(env: &SwapEnvironment, lcr: &mut v1::LinuxContainerResources) {
    if !env.cgroup2_unified {
        if env.swap_controller_available {
            // memorySwapLimit = total permitted memory+swap; equal to the
            // memory limit means no swap above it.
            lcr.memory_swap_limit_in_bytes = lcr.memory_limit_in_bytes;
        }
        return;
    }
    configure_swap(env, lcr, 0);
}

/// `configureContainerSwapResources`: nothing is configured when the swap
/// controller is unavailable.
pub fn configure_container_swap_resources(
    env: &SwapEnvironment,
    lcr: &mut v1::LinuxContainerResources,
    pod: &Pod,
    container: &Container,
) {
    if !env.swap_controller_available {
        return;
    }
    match get_container_swap_behavior(env, pod, container) {
        SwapBehavior::LimitedSwap => {
            // `ConfigureLimitedSwap`
            let request = container_memory(container, false);
            match calc_swap_for_burstable_pods(
                request,
                env.memory_capacity as i64,
                env.swap_capacity as i64,
            ) {
                Ok(limit) => configure_swap(env, lcr, limit),
                Err(e) => {
                    tracing::error!(
                        "Cannot calculate swap allocation amount; disallowing swap: {e}"
                    );
                    configure_no_swap(env, lcr);
                }
            }
        }
        SwapBehavior::NoSwap => configure_no_swap(env, lcr),
    }
}

#[cfg(test)]
mod swap_tests {
    use super::*;
    use serde_json::json;

    const GI: i64 = 1 << 30;

    fn pod(c1: serde_json::Value, c2: serde_json::Value, priority: Option<i32>) -> Pod {
        serde_json::from_value(json!({
            "metadata": {"name": "foo", "namespace": "bar", "uid": "12345678"},
            "spec": {
                "priority": priority,
                "containers": [
                    {"name": "c1", "resources": c1},
                    {"name": "c2", "resources": c2},
                ]
            }
        }))
        .unwrap()
    }

    fn mem(req: &str) -> serde_json::Value {
        json!({"requests": {"memory": req}})
    }

    fn env(behavior: &str, v2: bool, avail: bool) -> SwapEnvironment {
        SwapEnvironment {
            behavior: SwapBehavior::from_config(behavior),
            swap_controller_available: avail,
            cgroup2_unified: v2,
            memory_capacity: 40 * GI as u64,
            swap_capacity: 5 * GI as u64,
        }
    }

    fn gen(env: &SwapEnvironment, pod: &Pod, i: usize) -> v1::LinuxContainerResources {
        let mut lcr = v1::LinuxContainerResources::default();
        configure_container_swap_resources(
            env,
            &mut lcr,
            pod,
            &pod.spec.as_ref().unwrap().containers[i],
        );
        lcr
    }

    fn expected(req: i64) -> i64 {
        calc_swap_for_burstable_pods(req, 40 * GI, 5 * GI).unwrap()
    }

    #[test]
    fn calc_swap() {
        assert_eq!(
            calc_swap_for_burstable_pods(GI, 40 * GI, 5 * GI),
            Ok(5 * GI / 40)
        );
        assert!(calc_swap_for_burstable_pods(1, 0, 1).is_err());
        assert!(calc_swap_for_burstable_pods(2, 1, 1).is_err());
    }

    #[test]
    fn burstable_v2_limited_swap_allocates_proportionally() {
        let p = pod(mem("1Gi"), mem("2Gi"), None);
        let e = env("LimitedSwap", true, true);
        assert_eq!(
            gen(&e, &p, 0).unified[CGROUP2_MAX_SWAP_FILENAME],
            expected(GI).to_string()
        );
        assert_eq!(
            gen(&e, &p, 1).unified[CGROUP2_MAX_SWAP_FILENAME],
            expected(2 * GI).to_string()
        );
    }

    #[test]
    fn burstable_container_without_requests_or_guaranteed_container_gets_no_swap() {
        let e = env("LimitedSwap", true, true);
        let p = pod(mem("1Gi"), json!({}), None);
        assert_eq!(
            gen(&e, &p, 0).unified[CGROUP2_MAX_SWAP_FILENAME],
            expected(GI).to_string()
        );
        assert_eq!(gen(&e, &p, 1).unified[CGROUP2_MAX_SWAP_FILENAME], "0");
        let g = json!({"requests": {"memory": "2Gi"}, "limits": {"memory": "2Gi"}});
        let p = pod(mem("1Gi"), g, None);
        assert_eq!(gen(&e, &p, 1).unified[CGROUP2_MAX_SWAP_FILENAME], "0");
    }

    #[test]
    fn no_swap_cases_v2() {
        let burst = pod(mem("1Gi"), mem("2Gi"), None);
        // Default behavior and explicit NoSwap.
        for b in ["", "NoSwap"] {
            assert_eq!(
                gen(&env(b, true, true), &burst, 0).unified[CGROUP2_MAX_SWAP_FILENAME],
                "0"
            );
        }
        // BestEffort and Guaranteed pods.
        let be = pod(json!({}), json!({}), None);
        assert_eq!(
            gen(&env("LimitedSwap", true, true), &be, 0).unified[CGROUP2_MAX_SWAP_FILENAME],
            "0"
        );
        let g = json!({
            "requests": {"memory": "1Gi", "cpu": "1"},
            "limits": {"memory": "1Gi", "cpu": "1"}
        });
        let gp = pod(g.clone(), g, None);
        assert_eq!(
            gen(&env("LimitedSwap", true, true), &gp, 0).unified[CGROUP2_MAX_SWAP_FILENAME],
            "0"
        );
        // Critical pod.
        let crit = pod(mem("1Gi"), mem("2Gi"), Some(2_000_000_000));
        assert_eq!(
            gen(&env("LimitedSwap", true, true), &crit, 0).unified[CGROUP2_MAX_SWAP_FILENAME],
            "0"
        );
    }

    #[test]
    fn cgroup_v1_never_gets_swap() {
        let burst = pod(mem("1Gi"), mem("2Gi"), None);
        let mut lcr = v1::LinuxContainerResources {
            memory_limit_in_bytes: 7 * GI,
            ..Default::default()
        };
        let e = env("LimitedSwap", false, true);
        configure_container_swap_resources(
            &e,
            &mut lcr,
            &burst,
            &burst.spec.as_ref().unwrap().containers[0],
        );
        assert_eq!(lcr.memory_swap_limit_in_bytes, lcr.memory_limit_in_bytes);
        assert!(lcr.unified.is_empty());
    }

    #[test]
    fn swap_controller_unavailable_configures_nothing() {
        let burst = pod(mem("1Gi"), mem("2Gi"), None);
        for v2 in [false, true] {
            let r = gen(&env("LimitedSwap", v2, false), &burst, 0);
            assert_eq!(r.memory_swap_limit_in_bytes, 0);
            assert!(!r.unified.contains_key(CGROUP2_MAX_SWAP_FILENAME));
        }
    }
}
/// `isSwapOnAccordingToProcSwaps` (swap_util.go:~110): swap is on when
/// `/proc/swaps` has more than its table-header line.
pub fn is_swap_on_according_to_proc_swaps(proc_swaps_content: &str) -> bool {
    let trimmed = proc_swaps_content.trim();
    let is_swap_on = trimmed.split('\n').count() > 1;
    if is_swap_on {
        info!(contents = %trimmed, "Swap is on");
    }
    is_swap_on
}

/// `IsSwapOn` (swap_util.go:128): reads `/proc/swaps`; a missing file means
/// swap is off.
pub fn is_swap_on() -> std::io::Result<bool> {
    match std::fs::read_to_string("/proc/swaps") {
        Ok(c) => Ok(is_swap_on_according_to_proc_swaps(&c)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            info!(
                path = "/proc/swaps",
                "File does not exist, assuming that swap is disabled"
            );
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

/// The `failSwapOn` check of `NewContainerManager`
/// (pkg/kubelet/cm/container_manager_linux.go:210-224).
pub fn check_fail_swap_on(fail_swap_on: bool, swap_on: bool) -> Result<(), String> {
    if swap_on && fail_swap_on {
        return Err(
            "running with swap on is not supported, please disable swap or set --fail-swap-on flag to false"
                .to_string(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod swap_on_tests {
    use super::*;

    /// `TestIsSwapEnabled` (swap_util_test.go:26).
    #[test]
    fn is_swap_enabled() {
        let cases = [
            ("empty", "", false),
            (
                "with swap enabled, one partition",
                "\nFilename\t\t\t\tType\t\tSize\t\tUsed\t\tPriority\n/dev/dm-1               partition\t33554428\t0\t\t-2\n",
                true,
            ),
            (
                "with swap enabled, 2 partitions",
                "\nFilename\t\t\t\tType\t\tSize\t\tUsed\t\tPriority\n/dev/dm-1               partition\t33554428\t0\t\t-2\n/dev/zram0              partition\t8388604\t\t0\t\t100\n",
                true,
            ),
            ("empty lines", "\n\n", false),
        ];
        for (name, content, want) in cases {
            assert_eq!(is_swap_on_according_to_proc_swaps(content), want, "{name}");
        }
    }

    #[test]
    fn fail_swap_on_check() {
        assert!(check_fail_swap_on(true, true).is_err());
        assert!(check_fail_swap_on(true, false).is_ok());
        assert!(check_fail_swap_on(false, true).is_ok());
        assert_eq!(
            check_fail_swap_on(true, true).unwrap_err(),
            "running with swap on is not supported, please disable swap or set --fail-swap-on flag to false"
        );
    }
}
