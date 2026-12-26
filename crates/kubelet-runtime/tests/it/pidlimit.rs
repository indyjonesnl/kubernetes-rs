//! `pkg/kubelet/stats/pidlimit/pidlimit_linux.go` and
//! `pkg/kubelet/util/boottime_util_linux.go`, on a fake `/proc`.

use std::path::Path;
use std::time::Duration;

use kubernetes_rs_kubelet_runtime::eviction::{
    get_node_stats, pid_observation, EvictionManager, EvictionSignal, EvictionThreshold,
    EvictionValue,
};
use kubernetes_rs_kubelet_runtime::pidlimit::{boot_time, stats};

fn proc_root(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("sys/kernel")).unwrap();
    for (name, content) in files {
        std::fs::write(dir.path().join(name), content).unwrap();
    }
    dir
}

/// The limit is the lower of `pid_max` and `threads-max`; the count is the
/// number of tasks in `loadavg`, threads included.
#[test]
fn rlimit_takes_the_lower_limit_and_counts_tasks() {
    let proc = proc_root(&[
        ("sys/kernel/pid_max", "4194304\n"),
        ("sys/kernel/threads-max", "63000\n"),
        ("loadavg", "1.36 3.49 4.53 2/3518 3715089\n"),
    ]);
    let got = stats(proc.path());
    assert_eq!(got.max_pid, Some(63000));
    assert_eq!(got.running_processes, Some(3518));
}

/// One unreadable limit leaves the other; with neither there is no limit, and
/// without `loadavg` the count comes from `sysinfo(2)`.
#[test]
fn rlimit_without_some_files() {
    let proc = proc_root(&[("sys/kernel/pid_max", "32768\n"), ("loadavg", "bad\n")]);
    let got = stats(proc.path());
    assert_eq!(got.max_pid, Some(32768));
    assert!(got.running_processes.unwrap() > 0);
    assert_eq!(stats(Path::new("/nonexistent")).max_pid, None);
}

#[test]
fn boot_time_is_btime() {
    let proc = proc_root(&[("stat", "cpu 1 2 3\nbtime 1700000000\nprocesses 5\n")]);
    assert_eq!(boot_time(proc.path()).unwrap().timestamp(), 1_700_000_000);
    // `sysinfo(2)` uptime when `/proc/stat` cannot be read.
    assert!(boot_time(Path::new("/nonexistent")).unwrap() < chrono::Utc::now());
}

/// `makeSignalObservations`: `pid.available` is read from the node rlimit.
#[test]
fn pid_available_signal_reads_the_rlimit() {
    let dir = tempfile::tempdir().unwrap();
    let got = get_node_stats(dir.path());
    let want = stats(Path::new("/proc"));
    assert_eq!(got.pid.unwrap().1, want.max_pid.unwrap());
}

/// `makeSignalObservations`: without both `MaxPID` and `NumOfRunningProcesses`
/// there is no `pid.available` observation, so its threshold is skipped.
#[test]
fn pid_signal_needs_a_limit_and_a_count() {
    let mut rlimit = stats(Path::new("/proc"));
    (rlimit.max_pid, rlimit.running_processes) = (Some(100), Some(99));
    assert_eq!(pid_observation(&rlimit), Some((1, 100)));

    let mut manager = EvictionManager::with_config(
        vec![EvictionThreshold {
            signal: EvictionSignal::PidAvailable,
            hard: Some(EvictionValue::Percentage(10.0)),
            soft: None,
            grace_period: None,
        }],
        Duration::from_secs(0),
    );
    let dir = tempfile::tempdir().unwrap();
    let mut node = get_node_stats(dir.path());
    for (max_pid, running) in [(None, Some(99)), (Some(100), None), (None, None)] {
        (rlimit.max_pid, rlimit.running_processes) = (max_pid, running);
        node.pid = pid_observation(&rlimit);
        assert_eq!(node.pid, None);
        assert!(manager.check_eviction_needed(&node).is_empty());
    }

    node.pid = Some((1, 100));
    assert_eq!(
        manager.check_eviction_needed(&node),
        [EvictionSignal::PidAvailable]
    );
}

/// `makeSignalObservations`: `pid.available` is signed, so more tasks than the
/// limit is a negative observation, below a `pid.available<0` threshold.
#[test]
fn pid_available_is_negative_above_the_limit() {
    let mut rlimit = stats(Path::new("/proc"));
    (rlimit.max_pid, rlimit.running_processes) = (Some(100), Some(110));
    let dir = tempfile::tempdir().unwrap();
    let mut node = get_node_stats(dir.path());
    node.pid = pid_observation(&rlimit);
    assert_eq!(node.pid, Some((-10, 100)));

    let mut manager = EvictionManager::with_config(
        vec![EvictionThreshold {
            signal: EvictionSignal::PidAvailable,
            hard: Some(EvictionValue::bytes(0)),
            soft: None,
            grace_period: None,
        }],
        Duration::from_secs(0),
    );
    assert_eq!(
        manager.check_eviction_needed(&node),
        [EvictionSignal::PidAvailable]
    );
}
