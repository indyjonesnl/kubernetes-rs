//! Machine information for node status: CPU, memory, hugepages, identifiers,
//! kernel and OS image, architecture.
//!
//! Ported from:
//! - `pkg/kubelet/nodestatus/setters.go`: `MachineInfo` :195 (capacity, pods
//!   capacity with `podsPerCore`, allocatable = capacity minus reservation,
//!   hugepages subtracted from allocatable memory), `VersionInfo` :342
//!   (kernel, OS image), `GoRuntime` :422 (OS, architecture).
//! - `pkg/kubelet/cadvisor/util.go`: `CapacityFromMachineInfo`.
//! - google/cadvisor (vendored in `../kubernetes/vendor`): `machine/info.go`
//!   `Info`, `getInfoFromFiles`; `machine/machine.go`
//!   `GetMachineMemoryCapacity`, `GetMachineSwapCapacity`, `parseCapacity`;
//!   `machine/operatingsystem_unix.go` `getOperatingSystem`;
//!   `utils/sysinfo/sysinfo.go` `GetHugePagesInfo`, `GetNodesInfo`,
//!   `getCPUTopology`, `getCoresInfo`; `utils/sysfs/sysfs.go`
//!   `GetSystemUUID`, `IsCPUOnline`.
//!
//! Every path is read below a `root` so tests can fake `/proc`, `/sys` and
//! `/etc`; production passes `/`. The kubelet wires this into
//! NodeStatus via [`NodeCapacityInfo`] (see `Kubelet::node_capacity_info`).
//!
//! Simplifications against cadvisor: NUMA/cache/disk/network topology and the
//! cloud-provider probes are not read (node status does not use them), and
//! `NumCores` counts the online CPUs that expose a `core_id` and
//! `physical_package_id`, which is what `getCoresInfo` sums over the nodes.

use kubernetes_rs_common::quantity::{Format, Quantity};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// The `--max-pods` default (`v1beta1/defaults.go:194-195`). The kubelet has
/// no `podsPerCore` config field today, so `pods_per_core` is `0`.
pub const MAX_PODS_DEFAULT: i64 = 110;

/// `cadvisorapi.HugePagesInfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HugePagesInfo {
    /// Page size in kB.
    pub page_size: u64,
    pub num_pages: u64,
}

/// The node's allocatable as the downward-API defaults read it. Upstream's
/// `defaultPodLimitsForDownwardAPI` reads `node.Status.Allocatable` on every
/// use (kubelet_resources.go:43-47), so the kubelet refreshes this handle on
/// each node-status sync and consumers take a snapshot when they need it.
pub type SharedAllocatable = std::sync::Arc<std::sync::RwLock<HashMap<String, String>>>;

/// A [`SharedAllocatable`] seeded with `map`.
pub fn shared_allocatable(map: HashMap<String, String>) -> SharedAllocatable {
    std::sync::Arc::new(std::sync::RwLock::new(map))
}

/// `cadvisorapi.MemoryInfo`: one memory module type's total capacity and
/// DIMM count (EDAC).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemoryInfo {
    /// Bytes.
    pub capacity: u64,
    pub dimm_count: u64,
}

/// `cadvisorapi.NVMInfo`. cAdvisor built without libipmctl (the kubelet's
/// build) returns the zero value (`nvm/machine_no_libipmctl.go` `GetInfo`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NvmInfo {
    pub memory_mode_capacity: u64,
    pub app_direct_mode_capacity: u64,
    pub avg_power_budget: u64,
}

/// The part of `cadvisorapi.MachineInfo` node status and the `machine_*`
/// metrics read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MachineInfo {
    /// `MachineInfo.Timestamp` (info.go:128): when the info was read, as Unix
    /// milliseconds (the unit the Prometheus text format stamps samples in).
    pub timestamp_ms: i64,
    pub num_cores: u64,
    /// `NumPhysicalCores` (`GetPhysicalCores`).
    pub num_physical_cores: u64,
    /// `NumSockets` (`GetSockets`).
    pub num_sockets: u64,
    /// `MemoryByType` (`GetMachineMemoryByType`), keyed by DIMM memory type.
    pub memory_by_type: std::collections::BTreeMap<String, MemoryInfo>,
    pub nvm_info: NvmInfo,
    /// Bytes.
    pub memory_capacity: u64,
    /// Bytes.
    pub swap_capacity: u64,
    pub huge_pages: Vec<HugePagesInfo>,
    pub machine_id: String,
    pub system_uuid: String,
    pub boot_id: String,
}

/// `cadvisorapiv1.VersionInfo` as `VersionInfo` copies it onto the node.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VersionInfo {
    pub kernel_version: String,
    pub container_os_version: String,
}

fn at(root: &Path, p: &str) -> PathBuf {
    root.join(p.trim_start_matches('/'))
}

/// `parseCapacity` (machine.go:229-243): `<key>: N kB` as bytes.
fn parse_capacity(meminfo: &str, key: &str) -> Result<u64, String> {
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix(key).and_then(|r| r.strip_prefix(':')) {
            let rest = rest.trim();
            if let Some(n) = rest.strip_suffix(" kB") {
                let kb: u64 = n.trim().parse().map_err(|e| format!("{e}"))?;
                return Ok(kb * 1024);
            }
        }
    }
    Err(format!("failed to match regexp in output: {meminfo:?}"))
}

/// `getInfoFromFiles` (info.go:43-55): the first readable file, trimmed.
fn info_from_files(root: &Path, files: &[&str]) -> String {
    files
        .iter()
        .find_map(|f| std::fs::read_to_string(at(root, f)).ok())
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// `realSysFs.GetSystemUUID` (sysfs.go:442-454), the x86/ppc/s390x sources.
fn system_uuid(root: &Path) -> String {
    let trim_nul = |s: String| s.trim_end_matches('\0').trim().to_string();
    if let Ok(s) = std::fs::read_to_string(at(root, "/sys/class/dmi/id/product_uuid")) {
        return s.trim().to_string();
    }
    for p in ["/proc/device-tree/system-id", "/proc/device-tree/vm,uuid"] {
        if let Ok(s) = std::fs::read_to_string(at(root, p)) {
            return trim_nul(s);
        }
    }
    std::fs::read_to_string(at(root, "/etc/machine-id"))
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// `GetHugePagesInfo` (sysinfo.go:165-201): `hugepages-<N>kB/nr_hugepages`.
/// A missing directory is not an error (huge pages can be disabled).
fn huge_pages(root: &Path) -> Result<Vec<HugePagesInfo>, String> {
    huge_pages_in(&at(root, "/sys/kernel/mm/hugepages"))
}

/// [`huge_pages`] for any `hugepages` directory (also `node*/hugepages`).
fn huge_pages_in(dir: &Path) -> Result<Vec<HugePagesInfo>, String> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return Ok(vec![]);
    };
    let mut names: Vec<String> = rd
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    let mut out = Vec::new();
    for name in names {
        let Some(size) = name.split('-').nth(1).and_then(|s| s.strip_suffix("kB")) else {
            continue;
        };
        let page_size: u64 = size.parse().map_err(|e| format!("{e}"))?;
        let nr = std::fs::read_to_string(dir.join(&name).join("nr_hugepages"))
            .map_err(|e| e.to_string())?;
        let num_pages: u64 = nr
            .split_whitespace()
            .next()
            .and_then(|t| t.parse().ok())
            .ok_or_else(|| {
                format!("could not parse file nr_hugepage for {name}, contents {nr:?}")
            })?;
        out.push(HugePagesInfo {
            page_size,
            num_pages,
        });
    }
    Ok(out)
}

/// `isCPUOnline` (sysfs.go:503-546) for one CPU id.
fn cpu_in_online_list(list: &str, cpu: u64) -> Result<bool, String> {
    if list.is_empty() {
        return Err("online found to be empty".into());
    }
    for s in list.trim().split(',') {
        let parts: Vec<&str> = s.splitn(3, '-').collect();
        let u16p = |x: &str| x.parse::<u16>().map_err(|e| e.to_string());
        match parts.len() {
            3 => return Err("invalid values in online".into()),
            2 => {
                let (min, max) = (u16p(parts[0])?, u16p(parts[1])?);
                if min > max {
                    return Err("invalid values in online".into());
                }
                if cpu >= min as u64 && cpu <= max as u64 {
                    return Ok(true);
                }
            }
            _ => {
                if u16p(s)? as u64 == cpu {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// `IsCPUOnline` (sysfs.go:456-501): without `/sys/devices/system/cpu/online`
/// (no hotplug) every CPU is online; an unreadable or malformed file makes
/// every CPU offline.
fn is_cpu_online(root: &Path, cpu: u64) -> bool {
    let path = at(root, "/sys/devices/system/cpu/online");
    match std::fs::metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return true,
        _ => {}
    }
    std::fs::read_to_string(&path)
        .map_err(|e| e.to_string())
        .and_then(|c| cpu_in_online_list(&c, cpu))
        .unwrap_or(false)
}

/// Sorted `<dir>/<prefix>*[0-9]` entries (`filepath.Glob`).
fn glob_digits(dir: &Path, prefix: &str) -> Vec<(String, PathBuf)> {
    let mut v: Vec<(String, PathBuf)> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter_map(|e| {
                    let n = e.file_name().to_string_lossy().into_owned();
                    (n.starts_with(prefix) && n.ends_with(|c: char| c.is_ascii_digit()))
                        .then(|| (n, e.path()))
                })
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

/// Reads a sysfs id file: `Ok(None)` when it does not exist (cadvisor skips
/// the CPU), `Err` for any other read error or a value `strconv.Atoi` rejects.
fn read_topology_id(path: &Path) -> Result<Option<i64>, String> {
    match std::fs::read_to_string(path) {
        Ok(s) => s
            .trim()
            .parse::<i64>()
            .map(Some)
            .map_err(|e| format!("{path:?}: {e}")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}

/// `getCoresInfo` (sysinfo.go:432-508), returning the number of logical CPUs
/// (the sum of core thread counts). The directory name must be `cpu<digits>`
/// (`cpuDirRegExp`); offline CPUs and CPUs lacking `core_id` or
/// `physical_package_id` are skipped; a malformed value is an error.
fn cores_info_threads(root: &Path, cpu_dirs: &[(String, PathBuf)]) -> Result<u64, String> {
    let mut threads = 0;
    for (name, dir) in cpu_dirs {
        let id: u64 = name
            .strip_prefix("cpu")
            .filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|d| d.parse().ok())
            .ok_or_else(|| format!("unexpected format of CPU directory: {dir:?}"))?;
        if !is_cpu_online(root, id) {
            continue;
        }
        if read_topology_id(&dir.join("topology/core_id"))?.is_none() {
            continue;
        }
        if read_topology_id(&dir.join("topology/physical_package_id"))?.is_none() {
            continue;
        }
        threads += 1;
    }
    Ok(threads)
}

/// `GetNodesInfo` (sysinfo.go:204-289): the logical CPU count, with every
/// error that function returns. With NUMA node directories each node needs a
/// well-formed `meminfo` (when present), `hugepages` and `distance`; without
/// them `getCPUTopology` (:291-309) is used and, when no CPU has a
/// `physical_package_id`, the count is simply the number of CPU directories.
fn num_cores(root: &Path) -> Result<u64, String> {
    let nodes = glob_digits(&at(root, "/sys/devices/system/node"), "node");
    if nodes.is_empty() {
        let cpus = glob_digits(&at(root, "/sys/devices/system/cpu"), "cpu");
        if cpus.is_empty() {
            return Err("Any CPU is not available, cpusPath: /sys/devices/system/cpu".into());
        }
        let mut by_package = std::collections::BTreeMap::<i64, Vec<(String, PathBuf)>>::new();
        for cpu in &cpus {
            if let Some(pkg) = read_topology_id(&cpu.1.join("topology/physical_package_id"))? {
                by_package.entry(pkg).or_default().push(cpu.clone());
            }
        }
        if by_package.is_empty() {
            return Ok(cpus.len() as u64);
        }
        for dirs in by_package.values() {
            cores_info_threads(root, dirs)?;
        }
        return Ok(cpus.len() as u64);
    }
    let mut total = 0;
    for (name, dir) in &nodes {
        // `node/node(\d*)` then Atoi: the suffix must be all digits.
        let digits = name.strip_prefix("node").unwrap_or("");
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("failed to match regexp, str: {dir:?}"));
        }
        let cpus = glob_digits(dir, "cpu");
        if !cpus.is_empty() {
            total += cores_info_threads(root, &cpus)?;
        }
        if let Ok(raw) = std::fs::read_to_string(dir.join("meminfo")) {
            let raw = raw.trim();
            let ok = raw.find("MemTotal:").is_some_and(|i| {
                let rest = raw[i + "MemTotal:".len()..].trim_start();
                let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
                !digits.is_empty()
                    && rest[digits.len()..].starts_with(" kB")
                    && digits.parse::<u64>().is_ok()
            });
            if !ok {
                return Err(format!("failed to match regexp in output: {raw:?}"));
            }
        }
        huge_pages_in(&dir.join("hugepages"))?;
        if let Ok(raw) = std::fs::read_to_string(dir.join("distance")) {
            for d in raw.trim().split(' ') {
                d.parse::<u64>()
                    .map_err(|_| format!("cannot convert {d} to int"))?;
            }
        }
    }
    Ok(total)
}

/// `getUniqueMatchesCount` (machine.go:244-251) for the `^<key>\s*:\s*[0-9]+$`
/// regexps (`coreRegExp`, `nodeRegExp`): the number of distinct matching
/// `/proc/cpuinfo` lines.
fn unique_cpuinfo_matches(cpuinfo: &str, key: &str) -> usize {
    cpuinfo
        .lines()
        .filter(|l| {
            l.strip_prefix(key)
                .map(|r| r.trim_start())
                .and_then(|r| r.strip_prefix(':'))
                .map(|r| r.trim_start())
                .is_some_and(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_digit()))
        })
        .collect::<std::collections::HashSet<_>>()
        .len()
}

/// `GetUniqueCPUPropertyCount` (sysfs.go:550-600): the distinct
/// `<property>_<physical_package_id>` of the online `cpu<N>` directories; a
/// missing topology file counts as 0.
fn unique_cpu_property_count(root: &Path, property: &str) -> usize {
    let cpu_dir = at(root, "/sys/devices/system/cpu");
    // `isCPUOnline` (sysfs.go:503-548): a missing file means every CPU is
    // online (`os.IsNotExist`); an unreadable, empty or malformed list makes
    // the CPU's state unknown and the CPU is skipped.
    let online = std::fs::read_to_string(cpu_dir.join("online"));
    let is_online = |id: u64| -> bool {
        let list = match &online {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return true,
            Err(_) => return false,
            Ok(s) => s.trim(),
        };
        if list.is_empty() {
            return false;
        }
        for part in list.split(',') {
            let bounds: Vec<&str> = part.splitn(3, '-').collect();
            match bounds.as_slice() {
                [a, b] => match (a.parse::<u16>(), b.parse::<u16>()) {
                    (Ok(a), Ok(b)) if a <= b => {
                        if (a as u64) <= id && id <= b as u64 {
                            return true;
                        }
                    }
                    _ => return false,
                },
                [a] => match a.parse::<u16>() {
                    Ok(v) => {
                        if v as u64 == id {
                            return true;
                        }
                    }
                    Err(_) => return false,
                },
                _ => return false,
            }
        }
        false
    };
    let read = |p: PathBuf| {
        std::fs::read_to_string(p)
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| "0".to_string())
    };
    let Ok(rd) = std::fs::read_dir(&cpu_dir) else {
        return 0;
    };
    let mut uniques = std::collections::HashSet::new();
    for e in rd.filter_map(|e| e.ok()) {
        let name = e.file_name().to_string_lossy().into_owned();
        // pathPattern `cpu*[0-9]`.
        let Some(id) = name
            .strip_prefix("cpu")
            .filter(|n| n.ends_with(|c: char| c.is_ascii_digit()))
            .and_then(|n| {
                n.trim_start_matches(|c: char| !c.is_ascii_digit())
                    .parse::<u64>()
                    .ok()
            })
        else {
            continue;
        };
        if !is_online(id) {
            continue;
        }
        let topo = e.path().join("topology");
        uniques.insert(format!(
            "{}_{}",
            read(topo.join(property)),
            read(topo.join("physical_package_id"))
        ));
    }
    uniques.len()
}

/// `GetPhysicalCores` (machine.go:72-84): unique `core id` lines of
/// `/proc/cpuinfo`, else the sysfs `core_id` count.
fn physical_cores(root: &Path, cpuinfo: &str) -> u64 {
    let n = unique_cpuinfo_matches(cpuinfo, "core id");
    if n != 0 {
        return n as u64;
    }
    unique_cpu_property_count(root, "core_id") as u64
}

/// `GetSockets` (machine.go:86-98): unique `physical id` lines of
/// `/proc/cpuinfo`, else the sysfs `physical_package_id` count.
fn sockets(root: &Path, cpuinfo: &str) -> u64 {
    let n = unique_cpuinfo_matches(cpuinfo, "physical id");
    if n != 0 {
        return n as u64;
    }
    unique_cpu_property_count(root, "physical_package_id") as u64
}

/// `GetMachineMemoryByType` (machine.go:154-200): EDAC `mc<N>/dimm<N>` memory
/// type and size (MB). A missing EDAC directory (e.g. ARM) is not an error.
fn memory_by_type(root: &Path) -> Result<std::collections::BTreeMap<String, MemoryInfo>, String> {
    let mut memory = std::collections::BTreeMap::new();
    let edac = at(root, "/sys/devices/system/edac/mc");
    let Ok(controllers) = std::fs::read_dir(&edac) else {
        return Ok(memory);
    };
    let is_numbered = |name: &str, prefix: &str| {
        // `mc[0-9]+` / `dimm[0-9]+` (unanchored MatchString).
        name.match_indices(prefix).any(|(i, _)| {
            name[i + prefix.len()..]
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit())
        })
    };
    for c in controllers.filter_map(|e| e.ok()) {
        if !is_numbered(&c.file_name().to_string_lossy(), "mc") {
            continue;
        }
        let dimms = std::fs::read_dir(c.path()).map_err(|e| e.to_string())?;
        for d in dimms.filter_map(|e| e.ok()) {
            if !is_numbered(&d.file_name().to_string_lossy(), "dimm") {
                continue;
            }
            let ty = std::fs::read_to_string(d.path().join("dimm_mem_type"))
                .map_err(|e| e.to_string())?
                .trim()
                .to_string();
            let size: i64 = std::fs::read_to_string(d.path().join("size"))
                .map_err(|e| e.to_string())?
                .trim()
                .parse()
                .map_err(|e| format!("{e}"))?;
            let m = memory.entry(ty).or_insert_with(MemoryInfo::default);
            m.capacity += (size * 1024 * 1024) as u64;
            m.dimm_count += 1;
        }
    }
    Ok(memory)
}

/// `machine.Info` (info.go:57-160), the fields node status and the machine
/// metrics read.
pub fn read_machine_info(root: &Path) -> Result<MachineInfo, String> {
    let cpuinfo = std::fs::read_to_string(at(root, "/proc/cpuinfo")).map_err(|e| e.to_string())?;
    let meminfo = std::fs::read_to_string(at(root, "/proc/meminfo")).map_err(|e| e.to_string())?;
    Ok(MachineInfo {
        // `machineInfo.Timestamp = time.Time{}` (kubelet.go:679, "avoid
        // collector collects it as a timestamped metric", PR #95210/#97006):
        // the kubelet caches the info with the timestamp cleared.
        timestamp_ms: 0,
        num_physical_cores: physical_cores(root, &cpuinfo),
        num_sockets: sockets(root, &cpuinfo),
        memory_by_type: memory_by_type(root)?,
        nvm_info: NvmInfo::default(),
        // `GetTopology` errors are logged and leave NumCores at 0 (info.go:112-
        // 115); they do not fail the machine info.
        num_cores: num_cores(root).unwrap_or_else(|e| {
            tracing::error!("Failed to get topology information: {e}");
            0
        }),
        memory_capacity: parse_capacity(&meminfo, "MemTotal")?,
        swap_capacity: parse_capacity(&meminfo, "SwapTotal")?,
        huge_pages: huge_pages(root)?,
        machine_id: info_from_files(root, &["/etc/machine-id", "/var/lib/dbus/machine-id"]),
        system_uuid: system_uuid(root),
        boot_id: info_from_files(root, &["/proc/sys/kernel/random/boot_id"]),
    })
}

/// `machine.KernelVersion` (info.go:170-179: `uname` release).
fn kernel_version(root: &Path) -> String {
    std::fs::read_to_string(at(root, "/proc/sys/kernel/osrelease"))
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "Unknown".into())
}

/// `getOperatingSystem` (operatingsystem_unix.go): `PRETTY_NAME` of
/// `/etc/os-release`, else `/usr/lib/os-release`; "Linux" when it has none;
/// "Unknown" when neither file can be read (`ContainerOsVersion`).
fn container_os_version(root: &Path) -> String {
    let text = std::fs::read_to_string(at(root, "/etc/os-release"))
        .or_else(|_| std::fs::read_to_string(at(root, "/usr/lib/os-release")));
    let Ok(text) = text else {
        return "Unknown".into();
    };
    text.lines()
        .find_map(|l| l.strip_prefix("PRETTY_NAME="))
        .map(|v| v.trim_matches('"').to_string())
        .unwrap_or_else(|| "Linux".into())
}

/// The `VersionInfo` setter's source (`cadvisor.VersionInfo`).
pub fn read_version_info(root: &Path) -> VersionInfo {
    VersionInfo {
        kernel_version: kernel_version(root),
        container_os_version: container_os_version(root),
    }
}

/// `goruntime.GOARCH` for this build: Rust's `ARCH` names mapped to Go's.
pub fn go_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "x86" => "386",
        "aarch64" => "arm64",
        "powerpc64" => "ppc64",
        "powerpc64le" => "ppc64le",
        other => other,
    }
}

/// `goruntime.GOOS`.
pub fn go_os() -> &'static str {
    std::env::consts::OS
}

/// `HugePageResourceName` (v1helper): `hugepages-<size quantity>`.
pub fn huge_page_resource_name(page_size_kb: u64) -> String {
    let q = Quantity::from_value((page_size_kb * 1024) as i64, Format::BinarySI);
    format!("hugepages-{}", q.canonical_string())
}

/// `CapacityFromMachineInfo` (cadvisor/util.go:41-60) plus the `pods` entry
/// of `MachineInfo` (setters.go:239-246): `podsPerCore > 0` caps pods at
/// `min(numCores * podsPerCore, maxPods)`.
pub fn capacity_from_machine_info(
    info: &MachineInfo,
    max_pods: i64,
    pods_per_core: i64,
) -> HashMap<String, String> {
    let mut c = HashMap::new();
    c.insert(
        "cpu".to_string(),
        Quantity::from_milli_value((info.num_cores * 1000) as i64, Format::DecimalSI)
            .canonical_string(),
    );
    c.insert(
        "memory".to_string(),
        Quantity::from_value(info.memory_capacity as i64, Format::BinarySI).canonical_string(),
    );
    for hp in &info.huge_pages {
        let bytes = (hp.page_size * 1024 * hp.num_pages) as i64;
        c.insert(
            huge_page_resource_name(hp.page_size),
            Quantity::from_value(bytes, Format::BinarySI).canonical_string(),
        );
    }
    let pods = if pods_per_core > 0 {
        (info.num_cores as i64 * pods_per_core).min(max_pods)
    } else {
        max_pods
    };
    c.insert(
        "pods".to_string(),
        Quantity::from_value(pods, Format::DecimalSI).canonical_string(),
    );
    c
}

/// The capacity when machine info cannot be read (setters.go:216-222): cpu 0,
/// memory 0Gi, pods `maxPods`.
pub fn capacity_without_machine_info(max_pods: i64) -> HashMap<String, String> {
    HashMap::from([
        ("cpu".to_string(), "0".to_string()),
        ("memory".to_string(), "0".to_string()),
        (
            "pods".to_string(),
            Quantity::from_value(max_pods, Format::DecimalSI).canonical_string(),
        ),
    ])
}

/// `EphemeralStorageCapacityFromFsInfo` for the capacity of `path`'s
/// filesystem, in bytes (`statfs`: blocks x block size).
pub fn ephemeral_storage_capacity(path: &Path) -> std::io::Result<String> {
    let st = rustix::fs::statvfs(path)?;
    let bytes = st.f_blocks.saturating_mul(st.f_frsize);
    Ok(Quantity::from_value(bytes as i64, Format::BinarySI).canonical_string())
}

/// The allocatable half of `MachineInfo` (setters.go:297-337): capacity minus
/// the node-allocatable reservation, never negative, and every huge page
/// reservation also removed from allocatable memory.
pub fn allocatable_from_capacity(
    capacity: &HashMap<String, String>,
    reservation: &HashMap<String, String>,
) -> HashMap<String, String> {
    let q =
        |s: &str| Quantity::parse(s).unwrap_or_else(|_| Quantity::from_value(0, Format::DecimalSI));
    let clamp = |v: Quantity| -> Quantity {
        if v.is_negative() {
            Quantity::from_value(0, v.format())
        } else {
            v
        }
    };
    let mut out: HashMap<String, String> = HashMap::new();
    for (k, v) in capacity {
        let mut value = q(v);
        if let Some(res) = reservation.get(k) {
            value = value.sub(&q(res)).unwrap_or(value);
        }
        out.insert(k.clone(), clamp(value).canonical_string());
    }
    for (k, v) in capacity {
        if k.starts_with("hugepages-") {
            let mem = q(out.get("memory").map_or("0", String::as_str));
            let left = clamp(mem.sub(&q(v)).unwrap_or(mem));
            out.insert("memory".to_string(), left.canonical_string());
        }
    }
    out
}

/// The machine-derived node capacity, allocatable and identity inputs,
/// read once at startup (upstream's `machineInfoFunc` cache); [`set_machine_info`]
/// applies them to the Node on every sync.
///
/// `capacity` is `status.capacity` — `capacity_from_machine_info` plus
/// `ephemeral-storage` from the root filesystem (`ContainerManager.GetCapacity`,
/// `nodestatus/setters.go` `MachineInfo` setter, `setters.go:194-276`).
/// `allocatable` is capacity minus (empty) node-allocatable reservation,
/// with huge pages taken out of allocatable memory — see
/// [`allocatable_from_capacity`].
///
/// Upstream's error branch (machine info unreadable) sets cpu 0 / memory 0 /
/// pods `maxPods` and does NOT set `ephemeral-storage`, so the Ready condition
/// reports the missing key. The identity fields then stay empty; they are
/// never invented.
#[derive(Debug, Clone, Default)]
pub struct NodeCapacityInfo {
    /// `status.capacity`.
    pub capacity: HashMap<String, String>,
    /// `status.allocatable`.
    pub allocatable: HashMap<String, String>,
    /// The `MachineInfo` behind the identity fields; `None` when unreadable.
    pub machine_info: Option<MachineInfo>,
    /// Kernel/OS-image inputs at build time (the `VersionInfo` setter re-reads
    /// them from `root` on every sync).
    pub version_info: VersionInfo,
    /// The machine root the readers use (`/` in production). `None` pins the
    /// built `ephemeral-storage` and version info (test fixtures).
    pub root: Option<std::path::PathBuf>,
}

impl NodeCapacityInfo {
    /// Derive the capacity/allocatable pair and the identity inputs from the
    /// machine at `root` (`/` in production). `root` is also the `statvfs`
    /// source for `ephemeral-storage`, matching upstream's rootfs read
    /// (`ContainerManager.GetCapacity` -> `cadvisorInterface.RootFsInfo`).
    ///
    /// `max_pods` is the `--max-pods` default (`110`,
    /// `v1beta1/defaults.go:194-195`); `pods_per_core` is `0` because the
    /// kubelet has no `podsPerCore` config field today.
    pub fn build(root: &Path, max_pods: i64, pods_per_core: i64) -> Self {
        let machine_info = read_machine_info(root).ok();
        let version_info = read_version_info(root);
        let capacity = match &machine_info {
            Some(info) => {
                let mut cap = capacity_from_machine_info(info, max_pods, pods_per_core);
                if let Ok(s) = ephemeral_storage_capacity(root) {
                    cap.insert("ephemeral-storage".to_string(), s);
                }
                cap
            }
            None => capacity_without_machine_info(max_pods),
        };
        let allocatable = allocatable_from_capacity(&capacity, &HashMap::new());
        Self {
            capacity,
            allocatable,
            machine_info,
            version_info,
            root: Some(root.to_path_buf()),
        }
    }
}

/// `nodestatus.MachineInfo` (setters.go:194-291) minus the device-plugin and
/// reservation inputs this kubelet does not have. Runs on EVERY node-status
/// sync. `info.machine_info` is the startup cache (`GetCachedMachineInfo`:
/// "machine info can't change without a reboot"); `ephemeral-storage` is
/// re-read each time (`capacityFunc`, :258-263). Capacity is updated in
/// place, never replaced, so extended resources survive (:207-211).
///
/// Unreadable machine info takes upstream's error branch (:220-226): cpu 0,
/// memory 0, pods `maxPods`, and the identity fields are left alone (empty on
/// a new node). Returns the new boot ID when it differs from a non-empty
/// recorded one, for the `NodeRebooted` event (:243-253).
pub fn set_machine_info(
    status: &mut kubernetes_rs_common::resources::NodeStatus,
    info: &NodeCapacityInfo,
    max_pods: i64,
    pods_per_core: i64,
    local_storage_capacity_isolation: bool,
) -> Option<String> {
    let capacity = status.capacity.get_or_insert_with(HashMap::new);
    let node_info = status.node_info.get_or_insert_with(Default::default);
    let Some(machine) = &info.machine_info else {
        capacity.extend(capacity_without_machine_info(max_pods));
        return None;
    };
    node_info.machine_id = machine.machine_id.clone();
    node_info.system_uuid = machine.system_uuid.clone();
    capacity.extend(capacity_from_machine_info(machine, max_pods, pods_per_core));
    let rebooted = (!node_info.boot_id.is_empty() && node_info.boot_id != machine.boot_id)
        .then(|| machine.boot_id.clone());
    node_info.boot_id = machine.boot_id.clone();
    // `GetCapacity(localStorageCapacityIsolation)` carries no ephemeral
    // storage without isolation (cm/container_manager_linux.go).
    let ephemeral = match &info.root {
        _ if !local_storage_capacity_isolation => None,
        Some(root) => ephemeral_storage_capacity(root).ok(),
        None => info.capacity.get("ephemeral-storage").cloned(),
    };
    if let Some(v) = ephemeral {
        capacity.insert("ephemeral-storage".to_string(), v);
    }
    // NodeSwap is GA in 1.35 (setters.go:286-290).
    if machine.swap_capacity != 0 {
        node_info.swap = Some(kubernetes_rs_common::resources::node::NodeSwapStatus {
            capacity: Some(machine.swap_capacity as i64),
        });
    }
    rebooted
}

/// `nodestatus.VersionInfo` (setters.go:341-376): kernel and OS image are
/// read fresh on every sync (`cadvisor.VersionInfo` is uncached), then the
/// runtime and kubelet versions.
pub fn set_version_info(
    node_info: &mut kubernetes_rs_common::resources::NodeSystemInfo,
    version: &VersionInfo,
    container_runtime_version: &str,
    kubelet_version: &str,
    kube_proxy_version: &str,
) {
    node_info.kernel_version = version.kernel_version.clone();
    node_info.os_image = version.container_os_version.clone();
    node_info.container_runtime_version = container_runtime_version.to_string();
    node_info.kubelet_version = kubelet_version.to_string();
    node_info.kube_proxy_version = kube_proxy_version.to_string();
}

/// `nodestatus.GoRuntime` (setters.go:422-428).
pub fn set_go_runtime(node_info: &mut kubernetes_rs_common::resources::NodeSystemInfo) {
    node_info.operating_system = go_os().to_string();
    node_info.architecture = go_arch().to_string();
}
