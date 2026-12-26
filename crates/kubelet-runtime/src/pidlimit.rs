//! Port of `pkg/kubelet/stats/pidlimit/pidlimit_linux.go`.

use std::path::Path;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Serialize, Serializer};

/// `statsapi.RlimitStats`: the node's task limit and task count.
#[derive(Debug, Clone, Serialize)]
pub struct RlimitStats {
    #[serde(serialize_with = "meta_time")]
    pub time: DateTime<Utc>,
    #[serde(rename = "maxpid", skip_serializing_if = "Option::is_none")]
    pub max_pid: Option<i64>,
    #[serde(rename = "curproc", skip_serializing_if = "Option::is_none")]
    pub running_processes: Option<i64>,
}

/// `metav1.Time` in JSON: RFC 3339 to the second.
pub fn meta_time<S: Serializer>(time: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&time.to_rfc3339_opts(SecondsFormat::Secs, true))
}

/// `pidlimit.Stats`, reading below `proc_root` (`/proc`). `pid_max` and
/// `threads-max` both bound the number of tasks, so the lower one counts.
pub fn stats(proc_root: &Path) -> RlimitStats {
    let max_pid = ["sys/kernel/pid_max", "sys/kernel/threads-max"]
        .iter()
        .filter_map(|file| std::fs::read_to_string(proc_root.join(file)).ok())
        .filter_map(|content| content.strip_suffix('\n')?.parse::<i64>().ok())
        .min();
    // `/proc/loadavg` first: `sysinfo(2)` truncates counts above 65538
    // (kubernetes#107107).
    let running_processes = running_task_count(proc_root).or_else(sysinfo_procs);
    RlimitStats {
        time: Utc::now(),
        max_pid,
        running_processes,
    }
}

/// `runningTaskCount`: the total in the fourth field of
/// `1.36 3.49 4.53 2/3518 3715089`.
fn running_task_count(proc_root: &Path) -> Option<i64> {
    let content = std::fs::read_to_string(proc_root.join("loadavg")).ok()?;
    let fields: Vec<&str> = content.split_whitespace().collect();
    if fields.len() < 5 {
        return None;
    }
    let (_, total) = fields[3].split_once('/')?;
    total.parse().ok()
}

#[cfg(target_os = "linux")]
fn sysinfo_2() -> Option<libc::sysinfo> {
    // SAFETY: `sysinfo` only writes to the zeroed struct it is given.
    unsafe {
        let mut info: libc::sysinfo = std::mem::zeroed();
        (libc::sysinfo(&mut info) == 0).then_some(info)
    }
}

#[cfg(target_os = "linux")]
fn sysinfo_procs() -> Option<i64> {
    sysinfo_2().map(|info| i64::from(info.procs))
}

#[cfg(target_os = "linux")]
fn sysinfo_uptime() -> Option<i64> {
    // `c_long`: 32 bits on 32-bit targets.
    #[allow(clippy::unnecessary_cast)]
    sysinfo_2().map(|info| info.uptime as i64)
}

#[cfg(not(target_os = "linux"))]
fn sysinfo_procs() -> Option<i64> {
    None
}

#[cfg(not(target_os = "linux"))]
fn sysinfo_uptime() -> Option<i64> {
    None
}

/// `util.GetBootTime` (`pkg/kubelet/util/boottime_util_linux.go`): `btime` of
/// `proc_root/stat`, else now minus `sysinfo(2)`'s uptime.
pub fn boot_time(proc_root: &Path) -> Option<DateTime<Utc>> {
    let from_stat = || {
        let content = std::fs::read_to_string(proc_root.join("stat")).ok()?;
        let mut fields = content.split_whitespace().skip_while(|f| *f != "btime");
        DateTime::from_timestamp(fields.nth(1)?.parse().ok()?, 0)
    };
    from_stat().or_else(|| DateTime::from_timestamp(Utc::now().timestamp() - sysinfo_uptime()?, 0))
}
