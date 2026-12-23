//! Memory-cgroup threshold notifications for the eviction manager.
//!
//! Ports `pkg/kubelet/eviction/threshold_notifier_linux.go`
//! (`NewCgroupNotifier`, `linuxCgroupNotifier`, `disabledThresholdNotifier`),
//! `memory_threshold_notifier_others.go` (`linuxMemoryThresholdNotifier`,
//! `NewMemoryThresholdNotifier`, `UpdateThreshold`, `Start`, `Description`),
//! `memory_threshold_notifier.go` (`notifierRefreshInterval`,
//! `CgroupNotifierFactory`) and the `CgroupNotifier` / `NotifierFactory` /
//! `ThresholdNotifier` interfaces of `types.go`.
//!
//! Upstream 1.35 has no cgroup v2 variant: on a unified hierarchy
//! `NewCgroupNotifier` returns a no-op `disabledThresholdNotifier`
//! (kubernetes/kubernetes#106331). We do the same.
//!
//! The cgroup-file interaction lives behind [`NotifierFactory`] /
//! [`CgroupNotifier`] so tests can substitute a fake, as upstream does with
//! its mockery mocks.

use std::fs::File;
use std::io::{self, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;

use crate::eviction::{EvictionSignal, EvictionThreshold, EvictionValue};

/// `notifierRefreshInterval`: also the epoll wait timeout, so a stopped
/// notifier notices within this long.
pub const NOTIFIER_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// `memoryUsageAttribute`.
pub const MEMORY_USAGE_ATTRIBUTE: &str = "memory.usage_in_bytes";

/// `eventSize`: bytes returned by a successful eventfd read.
const EVENT_SIZE: usize = 8;
/// `numFdEvents`: events recorded per epoll_wait.
const NUM_FD_EVENTS: usize = 6;
/// `CGROUP2_SUPER_MAGIC`, what `IsCgroup2UnifiedMode` checks via statfs.
const CGROUP2_SUPER_MAGIC: i64 = 0x6367_7270;

/// `CgroupNotifier`: generates events from cgroup events.
pub trait CgroupNotifier: Send + Sync {
    /// Block, sending one `()` on `event_tx` per event, until [`stop`] is
    /// called or an error occurs. Run it on a dedicated thread.
    ///
    /// [`stop`]: CgroupNotifier::stop
    fn start(&self, event_tx: mpsc::Sender<()>);
    /// Stop notifying; file descriptors are released once `start` returns.
    fn stop(&self);
}

/// `NotifierFactory`: creates [`CgroupNotifier`]s.
pub trait NotifierFactory: Send + Sync {
    /// Notify when `threshold` on `attribute` in the cgroup at `path` is
    /// crossed.
    fn new_cgroup_notifier(
        &self,
        path: &str,
        attribute: &str,
        threshold: i64,
    ) -> io::Result<Arc<dyn CgroupNotifier>>;
}

/// `CgroupNotifierFactory`: the kernel-backed factory.
#[derive(Debug, Default, Clone, Copy)]
pub struct CgroupNotifierFactory;

impl NotifierFactory for CgroupNotifierFactory {
    fn new_cgroup_notifier(
        &self,
        path: &str,
        attribute: &str,
        threshold: i64,
    ) -> io::Result<Arc<dyn CgroupNotifier>> {
        new_cgroup_notifier(path, attribute, threshold)
    }
}

/// `disabledThresholdNotifier`: performs no-ops.
struct DisabledThresholdNotifier;

impl CgroupNotifier for DisabledThresholdNotifier {
    fn start(&self, _event_tx: mpsc::Sender<()>) {}
    fn stop(&self) {}
}

/// `IsCgroup2UnifiedMode`.
fn is_cgroup2_unified_mode() -> bool {
    // f_type's width differs per target (i64 on x86_64, u32 on aarch64).
    #[allow(clippy::unnecessary_cast)]
    rustix::fs::statfs("/sys/fs/cgroup")
        .map(|s| s.f_type as i64 == CGROUP2_SUPER_MAGIC)
        .unwrap_or(false)
}

/// `NewCgroupNotifier`.
pub fn new_cgroup_notifier(
    path: &str,
    attribute: &str,
    threshold: i64,
) -> io::Result<Arc<dyn CgroupNotifier>> {
    if is_cgroup2_unified_mode() {
        return Ok(Arc::new(DisabledThresholdNotifier));
    }
    new_v1_cgroup_notifier(path, attribute, threshold)
}

/// The cgroup v1 body of `NewCgroupNotifier`: register an eventfd on
/// `<path>/cgroup.event_control` for `<path>/<attribute>` at `threshold`.
fn new_v1_cgroup_notifier(
    path: &str,
    attribute: &str,
    threshold: i64,
) -> io::Result<Arc<dyn CgroupNotifier>> {
    // O_CLOEXEC is std's default for opened files.
    let watch = File::open(Path::new(path).join(attribute))?;
    let mut control = std::fs::OpenOptions::new()
        .write(true)
        .open(Path::new(path).join("cgroup.event_control"))?;

    let eventfd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if eventfd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: eventfd just returned a fresh descriptor we own.
    let eventfd = unsafe { OwnedFd::from_raw_fd(eventfd) };
    let epfd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if epfd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: epoll_create1 just returned a fresh descriptor we own.
    let epfd = unsafe { OwnedFd::from_raw_fd(epfd) };

    let config = format!(
        "{} {} {}",
        eventfd.as_raw_fd(),
        watch.as_raw_fd(),
        threshold
    );
    control.write_all(config.as_bytes())?;

    Ok(Arc::new(LinuxCgroupNotifier {
        eventfd,
        epfd,
        stop: AtomicBool::new(false),
    }))
}

/// `linuxCgroupNotifier`. Unlike upstream, `stop` does not close the
/// descriptors under a concurrent `epoll_wait`; they close on drop, after the
/// `start` loop has released its reference.
struct LinuxCgroupNotifier {
    eventfd: OwnedFd,
    epfd: OwnedFd,
    stop: AtomicBool,
}

impl CgroupNotifier for LinuxCgroupNotifier {
    fn start(&self, event_tx: mpsc::Sender<()>) {
        let mut ev = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: self.eventfd.as_raw_fd() as u64,
        };
        let rc = unsafe {
            libc::epoll_ctl(
                self.epfd.as_raw_fd(),
                libc::EPOLL_CTL_ADD,
                self.eventfd.as_raw_fd(),
                &mut ev,
            )
        };
        if rc != 0 {
            tracing::info!(
                "Eviction manager: error adding epoll eventfd: {}",
                io::Error::last_os_error()
            );
            return;
        }
        let mut buf = [0u8; EVENT_SIZE];
        while !self.stop.load(Ordering::SeqCst) {
            match self.wait(NOTIFIER_REFRESH_INTERVAL) {
                Err(e) => {
                    tracing::info!("Eviction manager: error while waiting for memcg events: {e}");
                    return;
                }
                // Timeout: expected if the threshold was not crossed.
                Ok(false) => continue,
                Ok(true) => {}
            }
            // Consume the event from the eventfd.
            let n =
                unsafe { libc::read(self.eventfd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            if n < 0 {
                tracing::info!(
                    "Eviction manager: error reading memcg events: {}",
                    io::Error::last_os_error()
                );
                return;
            }
            if event_tx.blocking_send(()).is_err() {
                return;
            }
        }
    }

    fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

impl LinuxCgroupNotifier {
    /// `wait`: true if the consumer should read from the eventfd.
    fn wait(&self, timeout: Duration) -> io::Result<bool> {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; NUM_FD_EVENTS + 1];
        let n = unsafe {
            libc::epoll_wait(
                self.epfd.as_raw_fd(),
                events.as_mut_ptr(),
                events.len() as i32,
                timeout.as_millis() as i32,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            // Interrupt: ignore.
            return if err.raw_os_error() == Some(libc::EINTR) {
                Ok(false)
            } else {
                Err(err)
            };
        }
        let n = n as usize;
        if n == 0 {
            return Ok(false);
        }
        if n > NUM_FD_EVENTS {
            return Err(io::Error::other(
                "epoll_wait returned more events than we know what to do with",
            ));
        }
        let wake = (libc::EPOLLHUP | libc::EPOLLERR | libc::EPOLLIN) as u32;
        // EPOLLHUP/EPOLLERR are treated as a wakeup; the read picks up errors.
        Ok(events[..n]
            .iter()
            .any(|e| e.u64 == self.eventfd.as_raw_fd() as u64 && e.events & wake != 0))
    }
}

/// Subset of `statsapi.MemoryStats` that `UpdateThreshold` reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryStats {
    pub usage_bytes: Option<u64>,
    pub working_set_bytes: Option<u64>,
    pub available_bytes: Option<u64>,
}

/// Subset of `statsapi.Summary`: `Node.Memory` and the `pods` system
/// container's memory (`statsapi.SystemContainerPods`); `None` models the
/// container being absent from `Node.SystemContainers`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemorySummary {
    pub node_memory: Option<MemoryStats>,
    pub pods_container_memory: Option<MemoryStats>,
}

/// The parts of `evictionapi.Threshold` the memory notifier uses.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryThreshold {
    /// `Signal == SignalAllocatableMemoryAvailable` (else `memory.available`).
    pub allocatable: bool,
    /// `GracePeriod == 0` (`isHardEvictionThreshold`).
    pub hard: bool,
    pub value: EvictionValue,
}

impl MemoryThreshold {
    /// `evictionapi.GetThresholdQuantity(..).Value()`.
    fn quantity(&self, capacity: i64) -> i64 {
        self.value
            .threshold_quantity(capacity)
            .value()
            .clamp(0, i128::from(i64::MAX)) as i64
    }
}

/// `ThresholdNotifier`.
pub trait ThresholdNotifier: Send + Sync {
    /// Run the handler whenever the cgroup notifier reports an event.
    fn start(&self) -> impl std::future::Future<Output = ()> + Send;
    /// Re-arm the memcg threshold from recent metrics.
    fn update_threshold(&self, summary: &MemorySummary) -> Result<(), String>;
    /// Human-readable description.
    fn description(&self) -> String;
}

/// `linuxMemoryThresholdNotifier`.
pub struct MemoryThresholdNotifier {
    threshold: MemoryThreshold,
    cgroup_path: String,
    events_tx: mpsc::Sender<()>,
    events_rx: Mutex<Option<mpsc::Receiver<()>>>,
    factory: Arc<dyn NotifierFactory>,
    handler: Arc<dyn Fn(String) + Send + Sync>,
    notifier: Mutex<Option<Arc<dyn CgroupNotifier>>>,
}

/// The memory thresholds `Start` creates notifiers for
/// (eviction_manager.go:195-207). One upstream threshold carries one value;
/// ours pairs hard and soft, so each yields its own.
pub fn memory_thresholds(thresholds: &[EvictionThreshold]) -> Vec<MemoryThreshold> {
    thresholds
        .iter()
        .filter(|t| {
            matches!(
                t.signal,
                EvictionSignal::MemoryAvailable | EvictionSignal::AllocatableMemoryAvailable
            )
        })
        .flat_map(|t| {
            let allocatable = t.signal == EvictionSignal::AllocatableMemoryAvailable;
            [(true, &t.hard), (false, &t.soft)].map(|(hard, value)| (allocatable, hard, value))
        })
        .filter_map(|(allocatable, hard, value)| {
            value.as_ref().map(|value| MemoryThreshold {
                allocatable,
                hard,
                value: value.clone(),
            })
        })
        .collect()
}

/// Root cgroup memory as cadvisor reports it for `Node.Memory`
/// (stats/helper.go `cadvisorInfoToMemoryStats`): the working set is usage
/// less `total_inactive_file`, available is the machine's capacity less that.
pub fn root_memory_stats(memory_cgroup: &Path, capacity: u64) -> MemoryStats {
    let read = |file: &str| std::fs::read_to_string(memory_cgroup.join(file)).ok();
    let usage = read(MEMORY_USAGE_ATTRIBUTE).and_then(|v| v.trim().parse::<u64>().ok());
    let inactive = read("memory.stat").and_then(|stat| {
        stat.lines()
            .find_map(|l| l.strip_prefix("total_inactive_file "))
            .and_then(|v| v.trim().parse::<u64>().ok())
    });
    let working_set = usage
        .zip(inactive)
        .map(|(usage, inactive)| usage.saturating_sub(inactive));
    MemoryStats {
        usage_bytes: usage,
        working_set_bytes: working_set,
        available_bytes: working_set.map(|w| capacity.saturating_sub(w)),
    }
}

/// The "pods" system container's memory (stats/helper.go
/// `cadvisorInfoToMemoryStats`): `available` is the cgroup's limit less the
/// working set, and unset when the limit is "unlimited" (`isMemoryUnlimited`).
/// `cgroup` is a cgroup v1 memory or v2 directory.
pub fn cgroup_memory_stats(cgroup: &Path) -> MemoryStats {
    let read = |file: &str| std::fs::read_to_string(cgroup.join(file)).ok();
    let number = |file: &str| read(file).and_then(|v| v.trim().parse::<u64>().ok());
    let v2 = cgroup.join("memory.current").exists();
    let (usage, limit, inactive_key) = if v2 {
        // "max" does not parse: unlimited.
        (
            number("memory.current"),
            number("memory.max"),
            "inactive_file ",
        )
    } else {
        (
            number(MEMORY_USAGE_ATTRIBUTE),
            number("memory.limit_in_bytes"),
            "total_inactive_file ",
        )
    };
    let inactive = read("memory.stat").and_then(|stat| {
        stat.lines()
            .find_map(|l| l.strip_prefix(inactive_key))
            .and_then(|v| v.trim().parse::<u64>().ok())
    });
    let working_set = usage
        .zip(inactive)
        .map(|(usage, inactive)| usage.saturating_sub(inactive));
    MemoryStats {
        usage_bytes: usage,
        working_set_bytes: working_set,
        available_bytes: limit
            .filter(|limit| *limit <= 1 << 62)
            .zip(working_set)
            .map(|(limit, used)| limit.saturating_sub(used)),
    }
}

/// `memory cgroup mount point` lookup: first cgroup v1 mount in
/// `/proc/self/mountinfo` text whose super options include `memory`
/// (what `cm.GetCgroupSubsystems().MountPoints["memory"]` yields).
pub fn memory_cgroup_mount_point(mountinfo: &str) -> Option<String> {
    mountinfo.lines().find_map(|line| {
        let (pre, post) = line.split_once(" - ")?;
        let mut post = post.split(' ');
        if post.next()? != "cgroup" {
            return None;
        }
        post.next()?; // mount source
        if !post.next()?.split(',').any(|o| o == "memory") {
            return None;
        }
        pre.split(' ').nth(4).map(str::to_string)
    })
}

impl MemoryThresholdNotifier {
    /// `NewMemoryThresholdNotifier`. [`update_threshold`] must be called once
    /// before the threshold is active.
    ///
    /// [`update_threshold`]: ThresholdNotifier::update_threshold
    pub fn new(
        threshold: MemoryThreshold,
        cgroup_root: &str,
        factory: Arc<dyn NotifierFactory>,
        handler: Arc<dyn Fn(String) + Send + Sync>,
    ) -> Result<Self, String> {
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")
            .map_err(|e| format!("reading mountinfo: {e}"))?;
        let mut cgpath = memory_cgroup_mount_point(&mountinfo)
            .filter(|p| !p.is_empty())
            .ok_or_else(|| "memory cgroup mount point not found".to_string())?;
        if threshold.allocatable {
            // Allocatable thresholds watch the allocatable cgroup.
            cgpath.push_str(cgroup_root);
        }
        Ok(Self::with_cgroup_path(threshold, cgpath, factory, handler))
    }

    /// Construct with an explicit cgroup path (tests: `newTestMemoryThresholdNotifier`).
    pub fn with_cgroup_path(
        threshold: MemoryThreshold,
        cgroup_path: String,
        factory: Arc<dyn NotifierFactory>,
        handler: Arc<dyn Fn(String) + Send + Sync>,
    ) -> Self {
        let (events_tx, events_rx) = mpsc::channel(1);
        Self {
            threshold,
            cgroup_path,
            events_tx,
            events_rx: Mutex::new(Some(events_rx)),
            factory,
            handler,
            notifier: Mutex::new(None),
        }
    }
}

impl ThresholdNotifier for MemoryThresholdNotifier {
    fn update_threshold(&self, summary: &MemorySummary) -> Result<(), String> {
        let stats = if self.threshold.allocatable {
            summary
                .pods_container_memory
                .ok_or_else(|| "system container \"pods\" not found in metrics".to_string())?
        } else {
            summary.node_memory.unwrap_or_default()
        };
        let (Some(usage), Some(working_set), Some(available)) = (
            stats.usage_bytes,
            stats.working_set_bytes,
            stats.available_bytes,
        ) else {
            return Err(format!(
                "summary was incomplete.  Expected MemoryStats and all subfields to be non-nil, but got {stats:?}"
            ));
        };
        // Set threshold on usage to capacity - eviction_hard + inactive_file,
        // since we want to be notified when working_set = capacity - eviction_hard.
        let inactive_file = usage as i64 - working_set as i64;
        let capacity = available as i64 + working_set as i64;
        let memcg_threshold = capacity - self.threshold.quantity(capacity) + inactive_file;
        tracing::debug!(
            "Eviction manager: setting notifier to capacity notifier={} capacity={}",
            self.description(),
            memcg_threshold
        );
        let mut slot = self.notifier.lock().unwrap();
        if let Some(old) = slot.take() {
            old.stop();
        }
        let new = self
            .factory
            .new_cgroup_notifier(&self.cgroup_path, MEMORY_USAGE_ATTRIBUTE, memcg_threshold)
            .map_err(|e| e.to_string())?;
        *slot = Some(new.clone());
        let tx = self.events_tx.clone();
        std::thread::spawn(move || new.start(tx));
        Ok(())
    }

    async fn start(&self) {
        tracing::info!(
            "Eviction manager: created memoryThresholdNotifier notifier={}",
            self.description()
        );
        let Some(mut rx) = self.events_rx.lock().unwrap().take() else {
            return;
        };
        while rx.recv().await.is_some() {
            (self.handler)(format!("eviction manager: {} crossed", self.description()));
        }
    }

    fn description(&self) -> String {
        let hard = if self.threshold.hard {
            "hard "
        } else {
            "soft "
        };
        let allocatable = if self.threshold.allocatable {
            "allocatable "
        } else {
            ""
        };
        format!("{hard}{allocatable}memory eviction threshold")
    }
}
