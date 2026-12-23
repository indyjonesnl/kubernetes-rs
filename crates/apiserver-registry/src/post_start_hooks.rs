//! Post-start hook registry: the per-hook `poststarthook/<name>` health check
//! and the "a failed hook is fatal" rule.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/server/hooks.go`:
//! - `AddPostStartHook` (:83) registers a `postStartHookHealthz` check named
//!   `"poststarthook/" + name` (:109);
//! - `postStartHookHealthz.Check` (:239-246) fails with "not finished" until
//!   the hook's `done` channel is closed;
//! - `runPostStartHook` (:195-208): a hook that returns an error is
//!   `klog.Fatalf("PostStartHook %q failed: %v", ...)` (:204) -- the server
//!   is killed and `done` is never closed. There is no "stay up but not
//!   ready" mode: the check only reports failure while the hook is running.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// `klog.Fatalf` exits with status 255 (k8s.io/klog/v2 `fatalf` -> `exit(255)`).
pub const FATAL_EXIT_CODE: i32 = 255;

/// Registered hooks and whether each has finished (`done` closed upstream).
#[derive(Default)]
pub struct PostStartHooks {
    hooks: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    boot_checks: Mutex<BTreeMap<String, BootCheck>>,
    /// `--livez-grace-period` (`GenericAPIServer.livezGracePeriod`).
    livez_grace_period: Mutex<Duration>,
    /// `delayedLivezCheck.startCheck` (healthz.go) by check name.
    livez_checks_start: Mutex<BTreeMap<String, Instant>>,
}

/// A `healthz.NamedCheck` added by `AddBootSequenceHealthChecks`.
type BootCheck = Box<dyn Fn() -> Result<(), String> + Send + Sync>;

fn state(done: &AtomicBool) -> Result<(), &'static str> {
    if done.load(Ordering::SeqCst) {
        Ok(())
    } else {
        Err("not finished")
    }
}

impl PostStartHooks {
    pub fn new() -> Self {
        Self::default()
    }

    /// The `--livez-grace-period` for checks registered from now on.
    pub fn set_livez_grace_period(&self, period: Duration) {
        *self.livez_grace_period.lock().unwrap() = period;
    }

    /// `delayedHealthCheck`: the period runs from the check's registration.
    fn delay_on_livez(&self, check: String) {
        let period = *self.livez_grace_period.lock().unwrap();
        let now = Instant::now();
        let start = now.checked_add(period).unwrap_or(now);
        self.livez_checks_start.lock().unwrap().insert(check, start);
    }

    /// Whether `delayedLivezCheck.Check` still reports `check` healthy.
    pub fn in_livez_grace_period(&self, check: &str) -> bool {
        self.livez_checks_start
            .lock()
            .unwrap()
            .get(check)
            .is_some_and(|start| Instant::now() < *start)
    }

    /// `AddPostStartHook`: register the hook (unfinished); returns its `done` flag.
    pub fn register(&self, name: &str) -> Arc<AtomicBool> {
        self.delay_on_livez(format!("poststarthook/{name}"));
        let done = Arc::new(AtomicBool::new(false));
        self.hooks
            .lock()
            .unwrap()
            .insert(name.to_string(), done.clone());
        done
    }

    /// `AddBootSequenceHealthChecks`: a named check (no `poststarthook/` prefix).
    pub fn register_boot_check(
        &self,
        name: &str,
        check: impl Fn() -> Result<(), String> + Send + Sync + 'static,
    ) {
        self.delay_on_livez(name.to_string());
        self.boot_checks
            .lock()
            .unwrap()
            .insert(name.to_string(), Box::new(check));
    }

    /// All boot-sequence checks as `(name, result)`.
    pub fn boot_checks(&self) -> Vec<(String, Result<(), String>)> {
        self.boot_checks
            .lock()
            .unwrap()
            .iter()
            .map(|(n, c)| (n.clone(), c()))
            .collect()
    }

    /// `postStartHookHealthz.Check` for one hook; `None` if not registered.
    pub fn check(&self, name: &str) -> Option<Result<(), &'static str>> {
        self.hooks.lock().unwrap().get(name).map(|d| state(d))
    }

    /// All checks as `("poststarthook/<name>", result)`.
    pub fn checks(&self) -> Vec<(String, Result<(), &'static str>)> {
        self.hooks
            .lock()
            .unwrap()
            .iter()
            .map(|(n, d)| (format!("poststarthook/{n}"), state(d)))
            .collect()
    }
}

/// The process-wide registry consulted by `/readyz` and `/healthz/poststarthook/*`.
pub fn global() -> &'static PostStartHooks {
    static G: OnceLock<PostStartHooks> = OnceLock::new();
    G.get_or_init(PostStartHooks::new)
}

/// `runPostStartHook` against `registry`: run `hook`; on `Ok` mark it done, on
/// `Err` call `on_fatal(name, error)` (upstream `klog.Fatalf`) and leave it
/// unfinished.
pub fn spawn_hook_with<F, E>(
    registry: &PostStartHooks,
    name: &str,
    hook: F,
    on_fatal: impl FnOnce(&str, &E) + Send + 'static,
) -> tokio::task::JoinHandle<()>
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: Send + 'static,
{
    let done = registry.register(name);
    let name = name.to_string();
    tokio::spawn(async move {
        match hook.await {
            Ok(()) => done.store(true, Ordering::SeqCst),
            Err(e) => on_fatal(&name, &e),
        }
    })
}

/// Production runner: registers on the global registry; a failed hook kills
/// the process (`klog.Fatalf`, hooks.go:204).
pub fn spawn_hook<F, E>(name: &str, hook: F) -> tokio::task::JoinHandle<()>
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: std::fmt::Display + Send + 'static,
{
    spawn_hook_with(global(), name, hook, |name, e| {
        tracing::error!("PostStartHook {name:?} failed: {e}");
        // klog.Fatalf flushes before exiting.
        kubernetes_rs_common::tracing::flush_and_exit(
            kubernetes_rs_common::tracing::EXIT_FLUSH_TIMEOUT,
            FATAL_EXIT_CODE,
        );
    })
}

/// A hook that only starts background work and returns nil -- the shape of
/// `bootstrap-controller` (instance.go:360-363), `apiservice-status-*`
/// (apiserver.go:339-343, :361-366), `start-apiextensions-controllers`
/// (apiserver.go:228-261) and `start-cluster-authentication-info-controller`
/// (server.go:249-271). `start` runs, then the hook is marked done; it can
/// never be fatal (it returns `nil`).
pub fn spawn_starting_hook_with(
    registry: &PostStartHooks,
    name: &str,
    start: impl FnOnce() + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    spawn_hook_with(
        registry,
        name,
        async move {
            start();
            Ok::<(), std::convert::Infallible>(())
        },
        |_, e| match *e {},
    )
}

/// [`spawn_starting_hook_with`] on the global registry.
pub fn spawn_starting_hook(
    name: &str,
    start: impl FnOnce() + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    spawn_starting_hook_with(global(), name, start)
}

/// `genericApiServerHookName` (staging/src/k8s.io/apiserver/pkg/server/config.go:900).
pub const GENERIC_APISERVER_START_INFORMERS_HOOK: &str = "generic-apiserver-start-informers";
/// `NewInformerSyncHealthz(...).Name()` (server/healthz/healthz.go `informerSync`),
/// added with `AddReadyzChecks` (config.go:912-917).
pub const INFORMER_SYNC_CHECK: &str = "informer-sync";
/// server/options/admission.go:169 `AddPostStartHook`.
pub const ADMISSION_INITIALIZER_HOOK: &str = "start-apiserver-admission-initializer";
/// `maxInFlightFilterHookName` (server/config.go:949-958).
pub const MAX_IN_FLIGHT_FILTER_HOOK: &str = "max-in-flight-filter";

/// `start-kube-aggregator-informers` (kube-aggregator/pkg/apiserver/
/// apiserver.go:316-320): `informerFactory.Start(stop)` and
/// `c.GenericConfig.SharedInformerFactory.Start(stop)`, then returns nil, so it
/// finishes at once and is never fatal. The aggregator's APIService informers
/// are watch-driven loops here (`autoregister`, `apiservice_registration`) and
/// there is no shared informer factory to start, so the hook is registered
/// (for `/healthz/poststarthook/<name>`) with nothing to start. Deliberate
/// deviation, as for `generic-apiserver-start-informers`.
pub const AGGREGATOR_INFORMERS_HOOK: &str = "start-kube-aggregator-informers";

/// Register [`AGGREGATOR_INFORMERS_HOOK`] on `registry`.
pub fn register_aggregator_informers_hook(registry: &PostStartHooks) {
    spawn_starting_hook_with(registry, AGGREGATOR_INFORMERS_HOOK, || {});
}

/// `start-apiextensions-informers` (apiextensions-apiserver/pkg/apiserver/
/// apiserver.go:224-227): `s.Informers.Start(stop)`, then returns nil, so it
/// finishes at once and is never fatal. The CRD informer is a storage-backed
/// loop here (`crd-informer-synced`, the CRD controllers' watch), with no
/// informer factory to start. Registered before
/// `start-apiextensions-controllers`, as upstream. Deliberate deviation, as
/// for [`AGGREGATOR_INFORMERS_HOOK`].
pub const APIEXTENSIONS_INFORMERS_HOOK: &str = "start-apiextensions-informers";

/// Register [`APIEXTENSIONS_INFORMERS_HOOK`] on `registry`.
pub fn register_apiextensions_informers_hook(registry: &PostStartHooks) {
    spawn_starting_hook_with(registry, APIEXTENSIONS_INFORMERS_HOOK, || {});
}

/// `apiextensions-apiserver/pkg/apiserver/apiserver.go:228`.
pub const APIEXTENSIONS_CONTROLLERS_HOOK: &str = "start-apiextensions-controllers";
/// `apiextensions-apiserver/pkg/apiserver/apiserver.go:263`.
pub const CRD_INFORMER_SYNCED_HOOK: &str = "crd-informer-synced";
