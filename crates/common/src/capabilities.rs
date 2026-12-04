//! Process-wide system capabilities — analogue of upstream
//! `pkg/capabilities/capabilities.go`.
//!
//! Upstream kube-apiserver calls `capabilities.Setup(opts.AllowPrivileged,
//! opts.MaxConnectionBytesPerSec)` once at startup
//! (`cmd/kube-apiserver/app/server.go:212`); consumers read the result via
//! `capabilities.Get()`. `Get()` returns the default (no privileged
//! containers) when nothing was set, exactly like upstream's `Capabilities`
//! zero value with the `once` guard.
//!
//! `Initialize` runs once per process (`sync.Once`); later calls are ignored.
//! Tests reset the registry with `ResetForTest` and call `Setup` again.
//!
//! kubernetes-rs wires the `--allow-privileged` flag;
//! `PerConnectionBandwidthLimitBytesPerSec` and `PrivilegedSources` are not
//! implemented and are not exposed here.

use std::sync::Mutex;

/// The set of system capabilities available within the process. A struct so
/// the shape matches upstream `capabilities.Capabilities` (only the fields we
/// implement are present).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Capabilities {
    /// `--allow-privileged` (cmd/kube-apiserver/app/options/options.go:107).
    /// Default `false` upstream; kube-apiserver must refuse to start such
    /// containers when unset.
    pub allow_privileged: bool,
}

/// `capInstance` (capabilities.go:49-53): the `sync.Once` is `initialized`.
struct Instance {
    initialized: bool,
    capabilities: Option<Capabilities>,
}

static INSTANCE: Mutex<Instance> = Mutex::new(Instance {
    initialized: false,
    capabilities: None,
});

/// `capabilities.Initialize` (capabilities.go:56-61): "This can only be done
/// once per binary, subsequent calls are ignored."
fn initialize(inst: &mut Instance, c: Capabilities) {
    if !inst.initialized {
        inst.initialized = true;
        inst.capabilities = Some(c);
    }
}

/// `capabilities.Setup(allowPrivileged, _)` (capabilities.go:64-70), called
/// once from the binary's startup (`cmd/kube-apiserver/app/server.go:212`).
/// Once-only: after the first call (or the first [`get`]) it is ignored.
pub fn setup(allow_privileged: bool) {
    initialize(
        &mut INSTANCE.lock().unwrap(),
        Capabilities { allow_privileged },
    );
}

/// `capabilities.Get()` (capabilities.go:84-98): a read-only copy of the
/// system capabilities; initializes the default (`AllowPrivileged: false`)
/// when nothing was set.
pub fn get() -> Capabilities {
    let mut inst = INSTANCE.lock().unwrap();
    if inst.capabilities.is_none() {
        initialize(&mut inst, Capabilities::default());
    }
    inst.capabilities.unwrap_or_default()
}

/// `capabilities.ResetForTest()` (capabilities.go:73-79) — clears the state
/// and the once-guard. Test-only; never call outside tests.
pub fn reset_for_test() {
    let mut inst = INSTANCE.lock().unwrap();
    inst.capabilities = None;
    inst.initialized = false;
}

/// RAII guard for the upstream test pattern
/// `capabilities.ResetForTest(); capabilities.Setup(v, 0);
/// defer capabilities.ResetForTest()`. Created via [`with_allow_privileged`].
#[must_use = "the guard resets the capabilities when dropped"]
pub struct AllowPrivilegedGuard;

impl Drop for AllowPrivilegedGuard {
    fn drop(&mut self) {
        reset_for_test();
    }
}

/// `ResetForTest` then `Setup(value)`; the guard `ResetForTest`s on drop.
pub fn with_allow_privileged(value: bool) -> AllowPrivilegedGuard {
    reset_for_test();
    setup(value);
    AllowPrivilegedGuard
}
