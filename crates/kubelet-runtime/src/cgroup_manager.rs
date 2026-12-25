//! The cgroup v2, `cgroupfs` driver `CgroupManager` and the pod level
//! `podContainerManagerImpl`.
//!
//! Ported from `pkg/kubelet/cm/cgroup_manager_linux.go` (`cgroupCommon`:
//! `Create`, `Update`, `Destroy`, `Pids`, `ReduceCPULimits`, `toResources`,
//! `maybeSetHugetlb`), `cgroup_v2_manager_linux.go` (`Validate`, `Exists`,
//! `MemoryUsage`, `GetCgroupConfig`), `pod_container_manager_linux.go`
//! (`EnsureExists`, `Destroy`, `GetAllPodsFromCgroups`) and the parts of
//! `opencontainers/cgroups` `fs2` those call (`CreateCgroupPath`, `Set`,
//! `RemovePath`).
//!
//! Not ported: the `systemd` driver (transient units over D-Bus) and cgroup
//! v1. Nothing calls this module yet: the QoS container manager and the sync
//! loop wiring are the next slices of #4865.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use kubernetes_rs_common::resources::Pod;
pub use kubernetes_rs_kubelet_core::cm_helpers::ResourceConfig;
use kubernetes_rs_kubelet_core::cm_helpers::{resource_config_for_pod, MIN_SHARES};
use tracing::{error, info, warn};

use crate::cgroup_name::{cpu_weight_to_cpu_shares, get_cpu_weight, CgroupName, QosContainersInfo};
use crate::cpuset::Cpuset;

/// `cmutil.CgroupRoot`.
pub const CGROUP_ROOT: &str = "/sys/fs/cgroup";
/// The controllers the kubelet uses (`getSupportedUnifiedControllers`).
const KUBELET_CONTROLLERS: [&str; 5] = ["cpu", "cpuset", "memory", "hugetlb", "pids"];
const SUBTREE_CONTROL: &str = "cgroup.subtree_control";

/// `CgroupConfig` (`cm/types.go`), with the `PidsLimit` the pod container
/// manager adds to the resource parameters.
#[derive(Debug, Clone, Default)]
pub struct CgroupConfig {
    pub name: CgroupName,
    pub resources: ResourceConfig,
    pub pids_limit: Option<i64>,
    /// `ResourceConfig.CPUSet`; empty is unset.
    pub cpu_set: Cpuset,
}

/// The cgroup v2 manager for the `cgroupfs` driver.
#[derive(Debug, Clone)]
pub struct CgroupManager {
    root: PathBuf,
    huge_page_sizes: Vec<i64>,
    /// `cgroups.TestMode`: interface files are created on write.
    create_files: bool,
}

/// `HugePageUnitSizeFromByteSize` / `units.CustomSize`: `2MB`, `1GB`.
fn huge_page_unit_size(mut bytes: i64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut unit = 0;
    while bytes >= 1024 && unit < UNITS.len() - 1 {
        bytes /= 1024;
        unit += 1;
    }
    format!("{bytes}{}", UNITS[unit])
}

/// `numToStr` (`fs2/memory.go`): 0 is unset, -1 is `max`.
fn num_to_str(value: i64) -> Option<String> {
    match value {
        0 => None,
        -1 => Some("max".to_string()),
        v => Some(v.to_string()),
    }
}

fn read_trimmed(dir: &Path, file: &str) -> io::Result<String> {
    Ok(std::fs::read_to_string(dir.join(file))?.trim().to_string())
}

/// `fscommon.GetCgroupParamUint`: `max` is `MaxUint64`.
fn read_uint(dir: &Path, file: &str) -> io::Result<u64> {
    let value = read_trimmed(dir, file)?;
    if value == "max" {
        return Ok(u64::MAX);
    }
    value.parse().map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unable to parse {file} {value:?}: {e}"),
        )
    })
}

fn read_controllers(dir: &Path) -> io::Result<BTreeSet<String>> {
    Ok(read_trimmed(dir, "cgroup.controllers")?
        .split_whitespace()
        .map(str::to_string)
        .collect())
}

/// `rmdir` (`opencontainers/cgroups/utils.go:229-250`).
fn rmdir(path: &Path, retry: bool) -> io::Result<()> {
    let mut delay = Duration::from_millis(1);
    let mut tries = 10;
    loop {
        match std::fs::remove_dir(path) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) if retry && tries > 0 && e.kind() == io::ErrorKind::ResourceBusy => {
                std::thread::sleep(delay);
                delay *= 2;
                tries -= 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// `RemovePath`: sub-cgroups first.
fn remove_path(path: &Path) -> io::Result<()> {
    if rmdir(path, false).is_ok() {
        return Ok(());
    }
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            remove_path(&entry.path())?;
        }
    }
    rmdir(path, true)
}

/// The pids of `dir` and every cgroup below it (`cgroupCommon.Pids`).
fn collect_pids(dir: &Path, pids: &mut BTreeSet<i32>) {
    match std::fs::read_to_string(dir.join("cgroup.procs")) {
        Ok(procs) => pids.extend(procs.lines().filter_map(|l| l.trim().parse::<i32>().ok())),
        Err(e) => info!("error reading procs of cgroup {}: {e}", dir.display()),
    }
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            collect_pids(&entry.path(), pids);
        }
    }
}

impl CgroupManager {
    /// `huge_page_sizes` are the page sizes of the node in bytes.
    pub fn new(root: impl Into<PathBuf>, huge_page_sizes: Vec<i64>) -> Self {
        Self {
            root: root.into(),
            huge_page_sizes,
            create_files: false,
        }
    }

    /// `cgroups.TestMode`, for a cgroup tree on an ordinary filesystem.
    pub fn with_created_files(mut self) -> Self {
        self.create_files = true;
        self
    }

    /// The huge page sizes of the node in bytes.
    pub(crate) fn huge_page_sizes(&self) -> &[i64] {
        &self.huge_page_sizes
    }

    /// `cgroupCommon.Name` of the `cgroupfs` driver, under the mount point.
    pub fn path(&self, name: &CgroupName) -> PathBuf {
        self.root.join(name.to_cgroupfs().trim_start_matches('/'))
    }

    fn write(&self, dir: &Path, file: &str, value: &str) -> io::Result<()> {
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(self.create_files)
            .open(dir.join(file))
            .and_then(|mut f| f.write_all(value.as_bytes()))
            .map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("failed to write {value:?} to {file}: {e}"),
                )
            })
    }

    /// `Validate`: every controller the kubelet uses and the kernel offers is
    /// enabled on the cgroup.
    pub fn validate(&self, name: &CgroupName) -> io::Result<()> {
        let available = read_controllers(&self.root)?;
        let enabled = read_controllers(&self.path(name)).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("could not read controllers for cgroup {name:?}: {e}"),
            )
        })?;
        let missing: Vec<_> = KUBELET_CONTROLLERS
            .into_iter()
            .filter(|c| available.contains(*c) && !enabled.contains(*c))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        Err(io::Error::other(format!(
            "cgroup {name:?} has some missing controllers: {}",
            missing.join(", ")
        )))
    }

    pub fn exists(&self, name: &CgroupName) -> bool {
        self.validate(name).is_ok()
    }

    /// `CreateCgroupPath` (`fs2/create.go`): make each directory and enable
    /// every controller on its ancestors. A created directory is removed
    /// again on failure.
    fn create_path(&self, name: &CgroupName, resources: &CgroupConfig) -> io::Result<()> {
        let mut created = Vec::new();
        let result = self.create_components(name, resources, &mut created);
        if result.is_err() {
            for dir in created.iter().rev() {
                let _ = std::fs::remove_dir(dir);
            }
        }
        result
    }

    fn create_components(
        &self,
        name: &CgroupName,
        config: &CgroupConfig,
        created: &mut Vec<PathBuf>,
    ) -> io::Result<()> {
        let enable: Vec<String> = read_controllers(&self.root)?
            .into_iter()
            .map(|c| format!("+{c}"))
            .collect();
        let relative = name.to_cgroupfs();
        let components: Vec<&str> = relative.split('/').filter(|c| !c.is_empty()).collect();
        let r = &config.resources;
        // `containsDomainController`: what `toResources` sets, so hugepage
        // limits only count where the controller is there to take them.
        let sets_huge_tlb = read_controllers(&self.root)?.contains("hugetlb")
            && (!self.huge_page_sizes.is_empty() || !r.huge_page_limit.is_empty());
        let has_domain_controller = r.memory.is_some_and(|m| m != 0)
            || r.cpu_shares.is_some()
            || r.cpu_quota.is_some_and(|q| q != 0)
            || r.cpu_period.is_some_and(|p| p != 0)
            || sets_huge_tlb;

        let mut current = self.root.clone();
        for i in 0..=components.len() {
            if i > 0 {
                current.push(components[i - 1]);
                match std::fs::create_dir(&current) {
                    Ok(()) => created.push(current.clone()),
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(e),
                }
                let cg_type = read_trimmed(&current, "cgroup.type").unwrap_or_default();
                match cg_type.as_str() {
                    "domain invalid" if has_domain_controller => {
                        return Err(io::Error::other(format!(
                            "cannot enter cgroupv2 {current:?} with domain controllers -- it is in an invalid state"
                        )));
                    }
                    "domain invalid" => {
                        let _ = self.write(&current, "cgroup.type", "threaded");
                    }
                    "domain threaded" | "threaded" if has_domain_controller => {
                        return Err(io::Error::other(format!(
                            "cannot enter cgroupv2 {current:?} with domain controllers -- it is in {cg_type} mode"
                        )));
                    }
                    _ => {}
                }
            }
            if i < components.len()
                && self
                    .write(&current, SUBTREE_CONTROL, &enable.join(" "))
                    .is_err()
            {
                // Try one by one; a controller that cannot be enabled
                // surfaces when its values are written.
                for controller in &enable {
                    let _ = self.write(&current, SUBTREE_CONTROL, controller);
                }
            }
        }
        Ok(())
    }

    /// `manager.Set(toResources(..))`: `setPids`, `setMemory`, `setCPU`,
    /// `setCpuset`, `setHugeTlb` and `setUnified` of `fs2`.
    fn set(&self, dir: &Path, config: &CgroupConfig) -> io::Result<()> {
        let r = &config.resources;
        if let Some(value) = config.pids_limit.and_then(num_to_str) {
            self.write(dir, "pids.max", &value)?;
        }

        let memory = r.memory.unwrap_or(0);
        if memory == -1 {
            // `ConvertMemorySwapToCgroupV2Value(0, -1)` is `max`; a kernel
            // without swap accounting has no file for it.
            match self.write(dir, "memory.swap.max", "max") {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        if let Some(value) = num_to_str(memory) {
            self.write(dir, "memory.max", &value)?;
        }

        let weight = get_cpu_weight(r.cpu_shares);
        if weight != 0 {
            self.write(dir, "cpu.weight", &weight.to_string())?;
        }
        let quota = r.cpu_quota.unwrap_or(0);
        let period = r.cpu_period.unwrap_or(0);
        if quota != 0 || period != 0 {
            let quota = if quota > 0 {
                quota.to_string()
            } else {
                "max".to_string()
            };
            let period = if period == 0 { 100_000 } else { period };
            self.write(dir, "cpu.max", &format!("{quota} {period}"))?;
        }

        if !config.cpu_set.is_empty() {
            self.write(dir, "cpuset.cpus", &config.cpu_set.to_string())?;
        }

        // `maybeSetHugetlb`: a page size without a limit is limited to 0.
        if read_controllers(&self.root)?.contains("hugetlb") {
            let mut limits: BTreeMap<i64, i64> =
                self.huge_page_sizes.iter().map(|s| (*s, 0)).collect();
            limits.extend(r.huge_page_limit.iter().map(|(k, v)| (*k, *v)));
            let mut skip_reserved = false;
            for (size, limit) in limits {
                let prefix = format!("hugetlb.{}", huge_page_unit_size(size));
                self.write(dir, &format!("{prefix}.max"), &limit.to_string())?;
                if skip_reserved {
                    continue;
                }
                match self.write(dir, &format!("{prefix}.rsvd.max"), &limit.to_string()) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => skip_reserved = true,
                    other => other?,
                }
            }
        }

        for (file, value) in &r.unified {
            if file.contains('/') {
                return Err(io::Error::other(format!(
                    "unified resource {file:?} must be a file name (no slashes)"
                )));
            }
            for line in value.lines() {
                self.write(dir, file, line)?;
            }
        }
        Ok(())
    }

    /// `Create`: a failure to set the values is logged, not returned.
    pub fn create(&self, config: &CgroupConfig) -> io::Result<()> {
        self.create_path(&config.name, config)?;
        if let Err(e) = self.set(&self.path(&config.name), config) {
            error!("cgroup manager.Set failed: {e}");
        }
        Ok(())
    }

    /// `Update`.
    pub fn update(&self, config: &CgroupConfig) -> io::Result<()> {
        self.set(&self.path(&config.name), config)
    }

    /// `Destroy`.
    pub fn destroy(&self, name: &CgroupName) -> io::Result<()> {
        remove_path(&self.path(name)).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("unable to destroy cgroup paths for cgroup {name:?} : {e}"),
            )
        })
    }

    /// `Pids`: ascending.
    pub fn pids(&self, name: &CgroupName) -> Vec<i32> {
        let dir = self.path(name);
        let mut pids = BTreeSet::new();
        if dir.is_dir() {
            collect_pids(&dir, &mut pids);
        }
        pids.into_iter().collect()
    }

    /// `ReduceCPULimits`.
    pub fn reduce_cpu_limits(&self, name: &CgroupName) -> io::Result<()> {
        self.update(&CgroupConfig {
            name: name.clone(),
            resources: ResourceConfig {
                cpu_shares: Some(MIN_SHARES),
                ..Default::default()
            },
            pids_limit: None,
            cpu_set: Cpuset::default(),
        })
    }

    /// `MemoryUsage`.
    pub fn memory_usage(&self, name: &CgroupName) -> io::Result<u64> {
        read_uint(&self.path(name), "memory.current")
    }

    /// `getCgroupCPUConfig`: shares, quota (-1 is `max`) and period.
    pub fn cpu_config(&self, name: &CgroupName) -> io::Result<ResourceConfig> {
        let dir = self.path(name);
        let max = read_trimmed(&dir, "cpu.max")?;
        let invalid = |what: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("failed to correctly parse content of cpu.max file ('{max}'): {what}"),
            )
        };
        let (quota, period) = max.split_once(' ').ok_or_else(|| invalid("fields"))?;
        let quota = match quota {
            "max" => -1,
            q => q.parse().map_err(|_| invalid("quota"))?,
        };
        let period = period.parse().map_err(|_| invalid("period"))?;
        let weight = read_uint(&dir, "cpu.weight")?;
        Ok(ResourceConfig {
            cpu_shares: Some(cpu_weight_to_cpu_shares(weight)),
            cpu_quota: Some(quota),
            cpu_period: Some(period),
            ..Default::default()
        })
    }

    /// `readCgroupMemoryConfig`: `max` reads as -1, as Go's conversion of
    /// `MaxUint64`.
    pub fn memory_config(&self, name: &CgroupName) -> io::Result<ResourceConfig> {
        let limit = read_uint(&self.path(name), "memory.max")?;
        Ok(ResourceConfig {
            memory: Some(limit as i64),
            ..Default::default()
        })
    }
}

/// `podContainerManagerImpl`, for `cgroupsPerQOS`.
#[derive(Debug, Clone)]
pub struct PodContainerManager {
    pub qos_containers: QosContainersInfo,
    pub cgroup_manager: CgroupManager,
    /// `podPidsLimit`; not positive is unlimited.
    pub pod_pids_limit: i64,
    pub enforce_cpu_limits: bool,
    pub cpu_cfs_quota_period: u64,
}

impl PodContainerManager {
    /// `GetPodContainerName`.
    pub fn pod_container_name(&self, pod: &Pod) -> io::Result<CgroupName> {
        self.qos_containers
            .pod_container_name(pod, false)
            .map(|(name, _)| name)
            .map_err(io::Error::other)
    }

    pub fn exists(&self, pod: &Pod) -> bool {
        self.pod_container_name(pod)
            .is_ok_and(|name| self.cgroup_manager.exists(&name))
    }

    /// `EnsureExists`: create the pod cgroup unless it is there.
    pub fn ensure_exists(&self, pod: &Pod) -> io::Result<()> {
        if self.exists(pod) {
            return Ok(());
        }
        let gate = |name| kubernetes_rs_common::feature_gates::gate_enabled(name).unwrap_or(false);
        let name = self.pod_container_name(pod)?;
        let config = CgroupConfig {
            resources: resource_config_for_pod(
                pod,
                self.enforce_cpu_limits,
                self.cpu_cfs_quota_period,
                gate("MemoryQoS"),
                gate("CustomCPUCFSQuotaPeriod"),
            ),
            pids_limit: (self.pod_pids_limit > 0).then_some(self.pod_pids_limit),
            cpu_set: Cpuset::default(),
            name,
        };
        self.cgroup_manager.create(&config).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("failed to create container for {:?} : {e}", config.name),
            )
        })
    }

    /// `tryKillingCgroupProcesses`: up to five passes over the pids that
    /// could not be killed.
    fn try_killing_cgroup_processes(&self, name: &CgroupName) -> io::Result<()> {
        let mut pids = self.cgroup_manager.pids(name);
        let mut last_error = None;
        for _ in 0..5 {
            pids.retain(|pid| match kill(*pid) {
                Ok(()) => false,
                Err(e) => {
                    warn!("failed to kill process {pid} from cgroup {name:?}: {e}");
                    last_error = Some(e);
                    true
                }
            });
            if pids.is_empty() {
                return Ok(());
            }
        }
        Err(last_error.unwrap_or_else(|| io::Error::other("processes left in cgroup")))
    }

    /// `Destroy`: kill what is left in the pod cgroup, then remove it.
    pub fn destroy(&self, pod_cgroup: &CgroupName) -> io::Result<()> {
        self.try_killing_cgroup_processes(pod_cgroup).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "failed to kill all the processes attached to the {pod_cgroup:?} cgroups : {e}"
                ),
            )
        })?;
        self.cgroup_manager.destroy(pod_cgroup)
    }

    /// `GetAllPodsFromCgroups`: pod UID to pod cgroup.
    pub fn all_pods_from_cgroups(&self) -> io::Result<BTreeMap<String, CgroupName>> {
        let mut found = BTreeMap::new();
        let qos = &self.qos_containers;
        for parent in [&qos.best_effort, &qos.burstable, &qos.guaranteed] {
            let entries = match std::fs::read_dir(self.cgroup_manager.path(parent)) {
                Ok(entries) => entries,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            for entry in entries {
                let entry = entry?;
                if !entry.file_type()?.is_dir() {
                    continue;
                }
                let base = entry.file_name().to_string_lossy().into_owned();
                if !base.contains("pod") {
                    continue;
                }
                let parts: Vec<&str> = base.split("pod").collect();
                let [_, uid] = parts[..] else {
                    info!("ignored unexpected cgroup {base:?}: it is not a pod");
                    continue;
                };
                let mut name = parent.clone();
                name.0.push(base.clone());
                found.insert(uid.to_string(), name);
            }
        }
        Ok(found)
    }
}

/// `killOnePid`: a process that is already gone is not an error.
fn kill(pid: i32) -> io::Result<()> {
    // SAFETY: `kill` takes no pointers.
    if pid > 0 && unsafe { libc::kill(pid, libc::SIGKILL) } != 0 {
        let e = io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ESRCH) {
            return Err(e);
        }
    }
    Ok(())
}
