//! Port of `pkg/kubelet/util/node_startup_latency_tracker.go` and the boot
//! time of `pkg/kubelet/util/boottime_util_linux.go`, with the five
//! `kubelet_node_startup_*_duration_seconds` gauges
//! (`pkg/kubelet/metrics/metrics.go:960-1003`).

use std::sync::{LazyLock, Mutex, Once};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prometheus::{Gauge, Opts};

fn gauge(name: &str, help: &str) -> Gauge {
    Gauge::with_opts(Opts::new(name, format!("[ALPHA] {help}")).subsystem("kubelet"))
        .expect("static metric opts are valid")
}

/// `NodeStartupPreKubeletDuration`.
pub static NODE_STARTUP_PRE_KUBELET_DURATION: LazyLock<Gauge> = LazyLock::new(|| {
    gauge(
        "node_startup_pre_kubelet_duration_seconds",
        "Duration in seconds of node startup before kubelet starts.",
    )
});

/// `NodeStartupPreRegistrationDuration`.
pub static NODE_STARTUP_PRE_REGISTRATION_DURATION: LazyLock<Gauge> = LazyLock::new(|| {
    gauge(
        "node_startup_pre_registration_duration_seconds",
        "Duration in seconds of node startup before registration.",
    )
});

/// `NodeStartupRegistrationDuration`.
pub static NODE_STARTUP_REGISTRATION_DURATION: LazyLock<Gauge> = LazyLock::new(|| {
    gauge(
        "node_startup_registration_duration_seconds",
        "Duration in seconds of node startup during registration.",
    )
});

/// `NodeStartupPostRegistrationDuration`.
pub static NODE_STARTUP_POST_REGISTRATION_DURATION: LazyLock<Gauge> = LazyLock::new(|| {
    gauge(
        "node_startup_post_registration_duration_seconds",
        "Duration in seconds of node startup after registration.",
    )
});

/// `NodeStartupDuration`.
pub static NODE_STARTUP_DURATION: LazyLock<Gauge> = LazyLock::new(|| {
    gauge(
        "node_startup_duration_seconds",
        "Duration in seconds of node startup in total.",
    )
});

/// `legacyregistry.MustRegister` of the five gauges (`metrics.go:1212-1216`).
fn register_metrics() {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        for gauge in [
            &NODE_STARTUP_PRE_KUBELET_DURATION,
            &NODE_STARTUP_PRE_REGISTRATION_DURATION,
            &NODE_STARTUP_REGISTRATION_DURATION,
            &NODE_STARTUP_POST_REGISTRATION_DURATION,
            &NODE_STARTUP_DURATION,
        ] {
            prometheus::default_registry()
                .register(Box::new((**gauge).clone()))
                .expect("node startup gauge registered once");
        }
    });
}

/// One reading of the clock. As a Go `time.Time`, it has a wall reading, to
/// compare with the boot time, and a monotonic one for in-process durations.
#[derive(Clone, Copy)]
pub struct Time {
    pub wall: SystemTime,
    pub monotonic: Instant,
}

impl Time {
    pub fn now() -> Self {
        Self {
            wall: SystemTime::now(),
            monotonic: Instant::now(),
        }
    }

    fn since(self, earlier: Time) -> f64 {
        self.monotonic
            .duration_since(earlier.monotonic)
            .as_secs_f64()
    }
}

/// `time.Time.Sub(bootTime)`, negative if the wall clock was set back.
fn since_boot(time: Time, boot: SystemTime) -> f64 {
    match time.wall.duration_since(boot) {
        Ok(d) => d.as_secs_f64(),
        Err(e) => -e.duration().as_secs_f64(),
    }
}

/// `GetBootTime`: `btime` of `/proc/stat`, else `sysinfo(2)`.
fn boot_time() -> Option<SystemTime> {
    std::fs::read_to_string("/proc/stat")
        .ok()
        .and_then(|stat| boot_time_from_proc_stat(&stat))
        .or_else(boot_time_from_sysinfo)
}

/// The field after `btime` (`getBootTimeWithProcStat`).
pub fn boot_time_from_proc_stat(stat: &str) -> Option<SystemTime> {
    let mut fields = stat.split_whitespace();
    fields.find(|f| *f == "btime")?;
    let seconds = fields.next()?.parse().ok()?;
    Some(UNIX_EPOCH + Duration::from_secs(seconds))
}

#[cfg(target_os = "linux")]
fn boot_time_from_sysinfo() -> Option<SystemTime> {
    // SAFETY: `sysinfo` only writes the struct passed to it, and all-zero is a
    // valid value of it.
    let mut info: libc::sysinfo = unsafe { std::mem::zeroed() };
    if unsafe { libc::sysinfo(&mut info) } != 0 {
        return None;
    }
    let uptime = Duration::from_secs(u64::try_from(info.uptime).ok()?);
    SystemTime::now().checked_sub(uptime)
}

#[cfg(not(target_os = "linux"))]
fn boot_time_from_sysinfo() -> Option<SystemTime> {
    None
}

#[derive(Default)]
struct Events {
    first_registration_attempt: Option<Time>,
    first_registered_new_node: Option<Time>,
    first_node_ready: Option<Time>,
}

/// `basicNodeStartupLatencyTracker`.
pub struct NodeStartupLatencyTracker {
    boot_time: Option<SystemTime>,
    kubelet_start_time: Time,
    events: Mutex<Events>,
    clock: Box<dyn Fn() -> Time + Send + Sync>,
}

impl Default for NodeStartupLatencyTracker {
    /// `NewNodeStartupLatencyTracker`.
    fn default() -> Self {
        Self::with_clock(boot_time(), Box::new(Time::now))
    }
}

impl NodeStartupLatencyTracker {
    /// A tracker of a kubelet starting at `clock()`.
    pub fn with_clock(
        boot_time: Option<SystemTime>,
        clock: Box<dyn Fn() -> Time + Send + Sync>,
    ) -> Self {
        register_metrics();
        Self {
            boot_time,
            kubelet_start_time: clock(),
            events: Mutex::default(),
            clock,
        }
    }

    /// May be called across kubelet restarts.
    pub fn record_attempt_register_node(&self) {
        let mut events = self.events.lock().unwrap();
        events
            .first_registration_attempt
            .get_or_insert_with(&self.clock);
    }

    /// Not to be called across kubelet restarts: only for a node object this
    /// kubelet created.
    pub fn record_registered_new_node(&self) {
        let mut events = self.events.lock().unwrap();
        let (Some(attempt), None) = (
            events.first_registration_attempt,
            events.first_registered_new_node,
        ) else {
            return;
        };
        let now = (self.clock)();
        events.first_registered_new_node = Some(now);
        let start = self.kubelet_start_time;
        if let Some(boot) = self.boot_time {
            NODE_STARTUP_PRE_KUBELET_DURATION.set(since_boot(start, boot));
        }
        NODE_STARTUP_PRE_REGISTRATION_DURATION.set(attempt.since(start));
        NODE_STARTUP_REGISTRATION_DURATION.set(now.since(attempt));
    }

    /// May be called across kubelet restarts.
    pub fn record_node_ready(&self) {
        let mut events = self.events.lock().unwrap();
        let (Some(registered), None) = (events.first_registered_new_node, events.first_node_ready)
        else {
            return;
        };
        let now = (self.clock)();
        events.first_node_ready = Some(now);
        NODE_STARTUP_POST_REGISTRATION_DURATION.set(now.since(registered));
        if let Some(boot) = self.boot_time {
            NODE_STARTUP_DURATION.set(since_boot(now, boot));
        }
    }
}
