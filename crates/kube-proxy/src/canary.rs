//! KUBE-PROXY-CANARY: detect an iptables flush and trigger a full resync.
//!
//! Port of `iptables.runner.Monitor` (pkg/util/iptables/iptables.go:591-641),
//! started by `NewProxier` (pkg/proxy/iptables/proxier.go:315):
//! `go ipt.Monitor(kubeProxyCanaryChain, [mangle, nat, filter],
//! proxier.forceSyncProxyRules, syncPeriod, wait.NeverStop)`.
//!
//! The monitor keeps an empty `KUBE-PROXY-CANARY` chain in each table. When
//! something flushes iptables (firewalld reload, `iptables -F`, another agent)
//! the canary vanishes with the rest of the rules, and the monitor calls the
//! reload function so the proxier rewrites every rule.

use anyhow::Result;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// `kubeProxyCanaryChain` (proxier.go:77).
pub const KUBE_PROXY_CANARY_CHAIN: &str = "KUBE-PROXY-CANARY";

/// Tables monitored (proxier.go:315: mangle, nat, filter). The first table is
/// the one polled for the canary's disappearance.
pub const CANARY_TABLES: [&str; 3] = ["mangle", "nat", "filter"];

/// `iptablesFlushTimeout` / `iptablesFlushPollTime` (iptables.go:585-588).
const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
const FLUSH_POLL: Duration = Duration::from_millis(100);

/// `iptablesStatusResourceProblem` (iptables.go:800): iptables exited 4, "ran
/// into a resource problem and was unable to attempt the request", e.g. it
/// timed out on the xtables lock.
pub const IPTABLES_STATUS_RESOURCE_PROBLEM: i32 = 4;

/// Marker error for `isResourceError`.
#[derive(Debug)]
pub struct ResourceError(pub String);

impl std::fmt::Display for ResourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ResourceError {}

/// `isResourceError` (iptables.go:805-810).
pub fn is_resource_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<ResourceError>().is_some()
}

// Note: upstream wraps the ExitError with `%w` in ChainExists and then
// type-asserts it directly in isResourceError, which cannot see through the
// wrapper, so its exit-4 branch never fires in 1.35. We implement the
// documented behaviour (exit 4 is a resource error: log and keep polling).

/// The slice of the iptables runner `Monitor` needs.
pub trait CanaryChains: Send + Sync {
    /// `EnsureChain`.
    fn ensure_chain(&self, table: &str, chain: &str) -> Result<()>;
    /// `ChainExists` (iptables.go:641-655): `Ok(true)` when listing the chain
    /// succeeds, any other failure is an `Err`. An `Err` that is a
    /// [`ResourceError`] (iptables exit status 4, `isResourceError`,
    /// iptables.go:800-810) means "could not check"; every other `Err` (and
    /// `Ok(false)`) means the chain is absent.
    fn chain_exists(&self, table: &str, chain: &str) -> Result<bool>;
    /// `DeleteChain`.
    fn delete_chain(&self, table: &str, chain: &str) -> Result<()>;
}

/// `Monitor`: blocks until `stop` is set. Intended for a dedicated thread.
pub fn monitor(ops: &dyn CanaryChains, reload: &dyn Fn(), interval: Duration, stop: &AtomicBool) {
    monitor_with(ops, reload, interval, FLUSH_TIMEOUT, FLUSH_POLL, stop)
}

fn sleep_unless_stopped(d: Duration, stop: &AtomicBool) -> bool {
    let end = Instant::now() + d;
    while Instant::now() < end {
        if stop.load(Ordering::Relaxed) {
            return true;
        }
        std::thread::sleep(
            FLUSH_POLL
                .min(end - Instant::now())
                .max(Duration::from_millis(1)),
        );
    }
    stop.load(Ordering::Relaxed)
}

pub(crate) fn monitor_with(
    ops: &dyn CanaryChains,
    reload: &dyn Fn(),
    interval: Duration,
    flush_timeout: Duration,
    flush_poll: Duration,
    stop: &AtomicBool,
) {
    let chain = KUBE_PROXY_CANARY_CHAIN;
    loop {
        // PollImmediateUntil: (re)create the canaries in every table.
        loop {
            let ok = CANARY_TABLES
                .iter()
                .all(|table| match ops.ensure_chain(table, chain) {
                    Ok(()) => true,
                    Err(e) => {
                        tracing::error!(%table, %chain, "Could not set up iptables canary: {e}");
                        false
                    }
                });
            if ok {
                break;
            }
            if sleep_unless_stopped(interval, stop) {
                delete_all(ops);
                return;
            }
        }

        // PollUntil: wait for stop or for the canary in the first table to go.
        loop {
            if sleep_unless_stopped(interval, stop) {
                delete_all(ops);
                return;
            }
            // iptables.go:606-610: exists -> keep polling; resource error ->
            // log and keep polling; anything else counts as "canary deleted".
            match ops.chain_exists(CANARY_TABLES[0], chain) {
                Ok(true) => continue,
                Err(e) if is_resource_error(&e) => {
                    tracing::error!(table = CANARY_TABLES[0], %chain, "Could not check for iptables canary: {e}");
                    continue;
                }
                Ok(false) | Err(_) => {}
            }
            tracing::debug!(table = CANARY_TABLES[0], %chain, "IPTables canary deleted");
            // Wait for the other canaries to be deleted too before reloading,
            // so we don't start reloading too soon.
            let deadline = Instant::now() + flush_timeout;
            let mut consistent = false;
            loop {
                // iptables.go:616: `exists || isResourceError(err)` means the
                // flush has not reached this table yet.
                if CANARY_TABLES[1..]
                    .iter()
                    .all(|t| match ops.chain_exists(t, chain) {
                        Ok(exists) => !exists,
                        Err(e) => !is_resource_error(&e),
                    })
                {
                    consistent = true;
                    break;
                }
                if Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(flush_poll);
            }
            if !consistent {
                tracing::info!("Inconsistent iptables state detected");
            }
            break;
        }

        tracing::debug!("Reloading after iptables flush");
        reload();
    }
}

fn delete_all(ops: &dyn CanaryChains) {
    for table in CANARY_TABLES {
        let _ = ops.delete_chain(table, KUBE_PROXY_CANARY_CHAIN);
    }
}

/// `forceSyncProxyRules` (proxier.go:724-730): set `needFullSync`, then run
/// `syncProxyRules` right away. Here `force` is `needFullSync` and the sync
/// runs on the sync worker, woken at once through `queue` (the
/// `RECONCILE_ALL_SENTINEL` key the watch loop also uses), so there is no wait
/// for the periodic resync. The flag is set before the wake-up so the worker
/// can never see the key without it. Called from the monitor thread.
pub fn force_sync_reload(
    force: Arc<AtomicBool>,
    queue: kubernetes_rs_storage::WorkQueue,
    handle: tokio::runtime::Handle,
) -> impl Fn() + Send + 'static {
    move || {
        force.store(true, Ordering::SeqCst);
        let queue = queue.clone();
        handle.spawn(async move {
            queue
                .add(kubernetes_rs_storage::RECONCILE_ALL_SENTINEL.into())
                .await
        });
    }
}

/// Start [`monitor`] on its own thread. Dropping the returned guard sets the
/// stop flag (the thread then removes the canaries and exits).
pub fn spawn_monitor(
    ops: Arc<dyn CanaryChains>,
    reload: impl Fn() + Send + 'static,
    interval: Duration,
) -> MonitorGuard {
    let stop = Arc::new(AtomicBool::new(false));
    let t_stop = Arc::clone(&stop);
    std::thread::Builder::new()
        .name("iptables-canary".into())
        .spawn(move || monitor(ops.as_ref(), &reload, interval, &t_stop))
        .expect("spawn iptables canary monitor");
    MonitorGuard { stop }
}

pub struct MonitorGuard {
    stop: Arc<AtomicBool>,
}

impl Drop for MonitorGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Fake {
        chains: Mutex<HashSet<(String, String)>>,
    }

    impl Fake {
        fn flush(&self) {
            self.chains.lock().unwrap().clear();
        }
        fn count(&self) -> usize {
            self.chains.lock().unwrap().len()
        }
    }

    impl CanaryChains for Fake {
        fn ensure_chain(&self, t: &str, c: &str) -> Result<()> {
            self.chains.lock().unwrap().insert((t.into(), c.into()));
            Ok(())
        }
        fn chain_exists(&self, t: &str, c: &str) -> Result<bool> {
            Ok(self.chains.lock().unwrap().contains(&(t.into(), c.into())))
        }
        fn delete_chain(&self, t: &str, c: &str) -> Result<()> {
            self.chains.lock().unwrap().remove(&(t.into(), c.into()));
            Ok(())
        }
    }

    fn wait(cond: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(10);
        while !cond() {
            assert!(Instant::now() < end, "timed out");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Canaries are created, a flush triggers exactly one reload, and the
    /// canaries are recreated afterwards.
    #[test]
    fn flush_triggers_reload_and_canaries_return() {
        let ops = Arc::new(Fake::default());
        let reloads = Arc::new(Mutex::new(0u32));
        let r = Arc::clone(&reloads);
        let guard = spawn_monitor(
            ops.clone(),
            move || *r.lock().unwrap() += 1,
            Duration::from_millis(10),
        );
        wait(|| ops.count() == CANARY_TABLES.len());
        assert_eq!(*reloads.lock().unwrap(), 0);

        ops.flush();
        wait(|| *reloads.lock().unwrap() == 1);
        wait(|| ops.count() == CANARY_TABLES.len());
        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(*reloads.lock().unwrap(), 1, "no spurious reloads");

        drop(guard);
        wait(|| ops.count() == 0);
    }

    /// Fake whose `chain_exists` errors for one table (isResourceError).
    struct ErrFake {
        inner: Fake,
        err_table: &'static str,
        err: AtomicBool,
    }
    impl CanaryChains for ErrFake {
        fn ensure_chain(&self, t: &str, c: &str) -> Result<()> {
            self.inner.ensure_chain(t, c)
        }
        fn chain_exists(&self, t: &str, c: &str) -> Result<bool> {
            if t == self.err_table && self.err.load(Ordering::SeqCst) {
                return Err(ResourceError("resource problem".into()).into());
            }
            self.inner.chain_exists(t, c)
        }
        fn delete_chain(&self, t: &str, c: &str) -> Result<()> {
            self.inner.delete_chain(t, c)
        }
    }

    /// iptables.go:606-609: a resource error while checking the canary is not
    /// a flush; once it clears and the chain is really gone, reload happens.
    #[test]
    fn resource_error_is_not_a_flush() {
        let ops = Arc::new(ErrFake {
            inner: Fake::default(),
            err_table: "mangle",
            err: AtomicBool::new(true),
        });
        let reloads = Arc::new(Mutex::new(0u32));
        let r = Arc::clone(&reloads);
        let guard = spawn_monitor(
            ops.clone(),
            move || *r.lock().unwrap() += 1,
            Duration::from_millis(10),
        );
        wait(|| ops.inner.count() == CANARY_TABLES.len());
        ops.inner.flush();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(*reloads.lock().unwrap(), 0, "error must not trigger reload");
        ops.err.store(false, Ordering::SeqCst);
        wait(|| *reloads.lock().unwrap() == 1);
        drop(guard);
    }

    /// iptables.go:612-625: only the first table's canary is gone and the
    /// others never follow; after iptablesFlushTimeout the monitor logs
    /// "Inconsistent iptables state detected" and still reloads, once.
    #[test]
    fn partial_flush_reloads_after_timeout() {
        let ops = Fake::default();
        let reloads = Mutex::new(0u32);
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                monitor_with(
                    &ops,
                    &|| {
                        *reloads.lock().unwrap() += 1;
                        stop.store(true, Ordering::Relaxed);
                    },
                    Duration::from_millis(10),
                    Duration::from_millis(80),
                    Duration::from_millis(5),
                    &stop,
                )
            });
            wait(|| ops.count() == CANARY_TABLES.len());
            let started = Instant::now();
            ops.delete_chain(CANARY_TABLES[0], KUBE_PROXY_CANARY_CHAIN)
                .unwrap();
            wait(|| *reloads.lock().unwrap() == 1);
            assert!(started.elapsed() >= Duration::from_millis(80));
        });
        assert_eq!(*reloads.lock().unwrap(), 1);
    }

    /// forceSyncProxyRules syncs immediately: the reload sets the flag and the
    /// sync worker's queue holds the reconcile key without any periodic tick.
    #[tokio::test]
    async fn force_reload_requests_immediate_sync() {
        let force = Arc::new(AtomicBool::new(false));
        let queue = kubernetes_rs_storage::WorkQueue::new();
        let reload = force_sync_reload(
            Arc::clone(&force),
            queue.clone(),
            tokio::runtime::Handle::current(),
        );
        // The monitor calls the reload from its own thread.
        std::thread::spawn(reload).join().unwrap();
        let key = tokio::time::timeout(Duration::from_secs(2), queue.get())
            .await
            .expect("sync was not requested immediately");
        assert_eq!(
            key.as_deref(),
            Some(kubernetes_rs_storage::RECONCILE_ALL_SENTINEL)
        );
        assert!(force.load(Ordering::SeqCst));
    }

    /// Fake whose `chain_exists` can fail with a plain or a resource error per
    /// table.
    #[derive(Default)]
    struct ModeFake {
        inner: Fake,
        plain_err: Mutex<HashSet<String>>,
        resource_err: Mutex<HashSet<String>>,
    }
    impl CanaryChains for ModeFake {
        fn ensure_chain(&self, t: &str, c: &str) -> Result<()> {
            self.inner.ensure_chain(t, c)
        }
        fn chain_exists(&self, t: &str, c: &str) -> Result<bool> {
            if self.resource_err.lock().unwrap().contains(t) {
                return Err(ResourceError("exit status 4".into()).into());
            }
            if self.plain_err.lock().unwrap().contains(t) {
                anyhow::bail!("exit status 2");
            }
            self.inner.chain_exists(t, c)
        }
        fn delete_chain(&self, t: &str, c: &str) -> Result<()> {
            self.inner.delete_chain(t, c)
        }
    }

    fn run_monitor(
        ops: &ModeFake,
        flush_timeout: Duration,
        setup: impl FnOnce(),
    ) -> (u32, Duration) {
        let reloads = Mutex::new(0u32);
        let stop = AtomicBool::new(false);
        let mut elapsed = Duration::ZERO;
        std::thread::scope(|s| {
            s.spawn(|| {
                monitor_with(
                    ops,
                    &|| {
                        *reloads.lock().unwrap() += 1;
                        stop.store(true, Ordering::Relaxed);
                    },
                    Duration::from_millis(10),
                    flush_timeout,
                    Duration::from_millis(5),
                    &stop,
                )
            });
            wait(|| ops.inner.count() == CANARY_TABLES.len());
            let started = Instant::now();
            setup();
            let end = Instant::now() + Duration::from_millis(600);
            while *reloads.lock().unwrap() == 0 && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(5));
            }
            elapsed = started.elapsed();
            stop.store(true, Ordering::Relaxed);
        });
        let n = *reloads.lock().unwrap();
        (n, elapsed)
    }

    /// iptables.go:606-610: a non-resource error on the first table is not
    /// "exists" and not a resource error, so the canary counts as deleted.
    #[test]
    fn non_resource_error_on_first_table_counts_as_flush() {
        let ops = ModeFake::default();
        let (n, _) = run_monitor(&ops, Duration::from_millis(50), || {
            ops.plain_err.lock().unwrap().insert("mangle".into());
        });
        assert_eq!(n, 1);
    }

    /// Exit status 4 on the first table keeps polling: no reload.
    #[test]
    fn resource_error_on_first_table_keeps_polling() {
        let ops = ModeFake::default();
        let (n, _) = run_monitor(&ops, Duration::from_millis(50), || {
            ops.resource_err.lock().unwrap().insert("mangle".into());
        });
        assert_eq!(n, 0);
    }

    /// iptables.go:616: a non-resource error on a secondary table counts as
    /// absent, so the monitor reloads without waiting out the flush timeout.
    #[test]
    fn non_resource_error_on_secondary_table_counts_as_absent() {
        let ops = ModeFake::default();
        let (n, elapsed) = run_monitor(&ops, Duration::from_secs(5), || {
            ops.inner
                .delete_chain("mangle", KUBE_PROXY_CANARY_CHAIN)
                .unwrap();
            ops.plain_err.lock().unwrap().insert("nat".into());
            ops.inner
                .delete_chain("filter", KUBE_PROXY_CANARY_CHAIN)
                .unwrap();
        });
        assert_eq!(n, 1);
        assert!(elapsed < Duration::from_secs(2), "did not wait for timeout");
    }

    /// A resource error on a secondary table means "not yet": the monitor waits
    /// out iptablesFlushTimeout before reloading.
    #[test]
    fn resource_error_on_secondary_table_waits_for_timeout() {
        let ops = ModeFake::default();
        let (n, elapsed) = run_monitor(&ops, Duration::from_millis(200), || {
            ops.inner
                .delete_chain("mangle", KUBE_PROXY_CANARY_CHAIN)
                .unwrap();
            ops.resource_err.lock().unwrap().insert("nat".into());
        });
        assert_eq!(n, 1);
        assert!(elapsed >= Duration::from_millis(200));
    }
}
