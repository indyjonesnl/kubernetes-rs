//! The node's CPU, memory and swap stats: the root cgroup `/` as cAdvisor
//! reports it to `GetCgroupStats("/")` / `GetCgroupCPUAndMemoryStats("/")`
//! (`pkg/kubelet/stats/provider.go`), converted as
//! `cadvisorInfoToCPUandMemoryStats` / `cadvisorInfoToSwapStats` /
//! `cadvisorInfoToIOStats` do (`pkg/kubelet/stats/helper.go`).
//!
//! The reading side is cAdvisor's: the raw handler's root spec (the memory and
//! swap limits are the machine's capacity, `container/raw/handler.go`) over
//! libcontainer's cgroup stats (`opencontainers/cgroups/fs2`, whose root
//! cgroup has no `memory.current`: `rootStatsFromMeminfo`).

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, DurationRound, Utc};

use crate::cri_stats_provider::{CpuStats, IoStats, MemoryStats, PsiStats, SwapStats};

/// The host's cgroup filesystem.
pub const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// `defaultHousekeepingInterval` (`pkg/kubelet/cadvisor/cadvisor_linux.go`):
/// how often the CPU usage rate is sampled.
pub const HOUSEKEEPING_INTERVAL: Duration = Duration::from_secs(10);

/// The root cgroup's `statsapi.ContainerStats`, without the filesystem fields.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RootStats {
    pub time: DateTime<Utc>,
    pub start_time: Option<DateTime<Utc>>,
    pub cpu: CpuStats,
    pub memory: MemoryStats,
    pub swap: SwapStats,
    /// Only with `KubeletPSI`.
    pub io: Option<IoStats>,
}

fn is_v2(cgroup_root: &Path) -> bool {
    cgroup_root.join("cgroup.controllers").exists()
}

fn context(path: &Path, e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("{}: {e}", path.display()))
}

fn read(path: &Path) -> io::Result<String> {
    std::fs::read_to_string(path).map_err(|e| context(path, e))
}

fn number(path: &Path) -> io::Result<u64> {
    read(path)?.trim().parse().map_err(|e| context(path, e))
}

/// The `key value` lines of a flat keyed file.
fn flat_keyed(path: &Path) -> io::Result<HashMap<String, u64>> {
    Ok(read(path)?
        .lines()
        .filter_map(|l| {
            let (key, value) = l.split_once(' ')?;
            Some((key.to_string(), value.trim().parse().ok()?))
        })
        .collect())
}

/// The cumulative CPU time of the root cgroup, in nanoseconds.
pub fn cpu_usage_core_nanos(cgroup_root: &Path) -> io::Result<u64> {
    if !is_v2(cgroup_root) {
        return number(&cgroup_root.join("cpuacct/cpuacct.usage"));
    }
    let path = cgroup_root.join("cpu.stat");
    flat_keyed(&path)?
        .get("usage_usec")
        .map(|usec| usec.saturating_mul(1000))
        .ok_or_else(|| context(&path, "no usage_usec"))
}

/// A `Key:   value kB` line of `/proc/meminfo`, in bytes.
fn meminfo_bytes(meminfo: &str, key: &str) -> Option<u64> {
    meminfo
        .lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse::<u64>().ok())
        .map(|kb| kb * 1024)
}

/// `statPSI` (`fs2/psi.go`) then `cadvisorPSIToStatsPSI`: a missing file, or a
/// kernel without PSI, leaves the zero value.
fn psi_stats(path: &Path) -> PsiStats {
    let mut stats = PsiStats::default();
    for line in std::fs::read_to_string(path).unwrap_or_default().lines() {
        let mut fields = line.split_whitespace();
        let data = match fields.next() {
            Some("some") => &mut stats.some,
            Some("full") => &mut stats.full,
            _ => continue,
        };
        for (key, value) in fields.filter_map(|f| f.split_once('=')) {
            match key {
                "avg10" => data.avg10 = value.parse().unwrap_or_default(),
                "avg60" => data.avg60 = value.parse().unwrap_or_default(),
                "avg300" => data.avg300 = value.parse().unwrap_or_default(),
                "total" => data.total = value.parse().unwrap_or_default(),
                _ => {}
            }
        }
    }
    stats
}

/// The root spec's creation time (`GetSpec`, `container/common/helpers.go`):
/// the oldest modification time of the cgroup directory and its events file,
/// no earlier than the boot time truncated to the minute.
fn creation_time(cgroup_root: &Path, proc_root: &Path) -> Option<DateTime<Utc>> {
    let (dir, marker) = if is_v2(cgroup_root) {
        (cgroup_root.to_path_buf(), "cgroup.events")
    } else {
        (cgroup_root.join("memory"), "cgroup.clone_children")
    };
    let modified = |p: &Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
    let oldest = [modified(&dir), modified(&dir.join(marker))]
        .into_iter()
        .flatten()
        .min()
        .map(DateTime::<Utc>::from)?;
    let boot = crate::pidlimit::boot_time(proc_root)
        .and_then(|b| b.duration_trunc(chrono::Duration::minutes(1)).ok());
    Some(boot.map_or(oldest, |b| oldest.max(b)))
}

/// Read the root cgroup. `psi` is the `KubeletPSI` gate.
/// `usage_nano_cores` is zero until a [`CpuUsageSampler`] has a rate.
pub fn root_cgroup_stats(cgroup_root: &Path, proc_root: &Path, psi: bool) -> io::Result<RootStats> {
    let now = Utc::now();
    let v2 = is_v2(cgroup_root);
    let psi = |file: &str| (psi && v2).then(|| psi_stats(&cgroup_root.join(file)));
    let cpu = CpuStats {
        time: Some(now),
        usage_nano_cores: Some(0),
        usage_core_nano_seconds: Some(cpu_usage_core_nanos(cgroup_root)?),
        psi: psi("cpu.pressure"),
    };

    let meminfo = read(&proc_root.join("meminfo"))?;
    let machine = |key: &str| {
        meminfo_bytes(&meminfo, key)
            .ok_or_else(|| context(&proc_root.join("meminfo"), format!("no {key}")))
    };
    let capacity = machine("MemTotal")?;
    let swap_capacity = machine("SwapTotal")?;

    let memory_dir = if v2 {
        cgroup_root.to_path_buf()
    } else {
        cgroup_root.join("memory")
    };
    let stat = flat_keyed(&memory_dir.join("memory.stat"))?;
    let value = |key: &str| stat.get(key).copied().unwrap_or_default();
    let (usage, swap, rss, inactive_file) = if !v2 {
        (
            number(&memory_dir.join("memory.usage_in_bytes"))?,
            value("total_swap"),
            value("total_rss"),
            value("total_inactive_file"),
        )
    } else if memory_dir.join("memory.current").exists() {
        (
            number(&memory_dir.join("memory.current"))?,
            // Absent without swap accounting.
            number(&memory_dir.join("memory.swap.current")).unwrap_or_default(),
            value("anon"),
            value("inactive_file"),
        )
    } else {
        // `rootStatsFromMeminfo` (`vendor/github.com/opencontainers/cgroups/fs2/memory.go`):
        // only swap comes from `/proc/meminfo`; usage is `anon` + `file`, as
        // cgroup v1's `usage_in_bytes` counts it, not `MemTotal` - `MemFree`.
        (
            value("anon") + value("file"),
            swap_capacity.saturating_sub(machine("SwapFree")?),
            value("anon"),
            value("inactive_file"),
        )
    };
    let working_set = usage.saturating_sub(inactive_file);

    Ok(RootStats {
        time: now,
        start_time: creation_time(cgroup_root, proc_root),
        cpu,
        memory: MemoryStats {
            time: Some(now),
            available_bytes: Some(capacity.saturating_sub(working_set)),
            usage_bytes: Some(usage),
            working_set_bytes: Some(working_set),
            rss_bytes: Some(rss),
            page_faults: Some(value("pgfault")),
            major_page_faults: Some(value("pgmajfault")),
            psi: psi("memory.pressure"),
        },
        swap: SwapStats {
            time: Some(now),
            swap_usage_bytes: Some(swap),
            swap_available_bytes: Some(swap_capacity.saturating_sub(swap)),
        },
        io: psi("io.pressure").map(|psi| IoStats {
            time: Some(now),
            psi: Some(psi),
        }),
    })
}

#[derive(Debug, Default)]
struct CpuSamples {
    last: Option<(Instant, u64)>,
    rate: Option<u64>,
}

/// cAdvisor's `InstCpuStats` (`info/v2/conversion.go`) over the last two
/// housekeeping samples.
#[derive(Debug, Default)]
pub struct CpuUsageSampler {
    state: Mutex<CpuSamples>,
}

impl CpuUsageSampler {
    /// Add the cumulative usage read at `at`.
    pub fn add(&self, at: Instant, usage_core_nanos: u64) {
        let mut state = self.state.lock().unwrap();
        state.rate = state.last.and_then(|(last_at, last)| {
            let nanos = at.checked_duration_since(last_at)?.as_nanos();
            let used = usage_core_nanos.checked_sub(last)?;
            (nanos > 0).then(|| (used as f64 / nanos as f64 * 1e9) as u64)
        });
        state.last = Some((at, usage_core_nanos));
    }

    /// The rate between the last two samples; `None` before the second one.
    pub fn usage_nano_cores(&self) -> Option<u64> {
        self.state.lock().unwrap().rate
    }

    /// Sample the root cgroup every [`HOUSEKEEPING_INTERVAL`].
    pub fn start(self: Arc<Self>, cgroup_root: PathBuf) {
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(HOUSEKEEPING_INTERVAL);
            loop {
                tick.tick().await;
                match cpu_usage_core_nanos(&cgroup_root) {
                    Ok(usage) => self.add(Instant::now(), usage),
                    Err(e) => tracing::debug!(error = %e, "failed to sample the root cgroup"),
                }
            }
        });
    }
}

/// The `memory.available` observation of the node, `(available, capacity)`:
/// `makeMemoryAvailableSignalObservation` (pkg/kubelet/eviction/helpers.go)
/// takes the root cgroup's available bytes, and their sum with the working set
/// as capacity. `None` when the cgroup cannot be read.
pub fn memory_available_observation(cgroup_root: &Path, proc_root: &Path) -> Option<(u64, u64)> {
    let memory = root_cgroup_stats(cgroup_root, proc_root, false)
        .inspect_err(
            |error| tracing::warn!(%error, "Eviction manager: failed to get root cgroup stats"),
        )
        .ok()?
        .memory;
    let available = memory.available_bytes?;
    Some((available, available + memory.working_set_bytes?))
}
