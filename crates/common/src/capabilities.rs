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
//! kubernetes-rs wires the `--allow-privileged` flag;
//! `PerConnectionBandwidthLimitBytesPerSec` and `PrivilegedSources` are not
//! implemented and are not exposed here.

use std::sync::RwLock;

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

static STATE: RwLock<Option<Capabilities>> = RwLock::new(None);

/// `capabilities.Get()` — a read-only copy of the system capabilities.
/// Returns the default (`AllowPrivileged: false`) when nothing was set,
/// mirroring upstream.
pub fn get() -> Capabilities {
    STATE.read().unwrap().unwrap_or_default()
}

/// `capabilities.Setup(allowPrivileged, _)` — the single supported call.
/// `allow_privileged` is the flag value (`--allow-privileged`, upstream
/// default `false`). Unlike upstream's once-only `Initialize` (which ignores
/// repeated calls), this overwrites the previous value, so tests can flip
/// the flag either way; it is called once from the binary's startup path
/// and by tests.
pub fn set_allow_privileged(allow_privileged: bool) {
    *STATE.write().unwrap() = Some(Capabilities { allow_privileged });
}

/// `capabilities.ResetForTest()` — clears the global state so the next
/// [`get`] returns the default. Test-only; never call outside tests.
pub fn reset_for_test() {
    *STATE.write().unwrap() = None;
}

/// RAII guard that restores the previous `allow_privileged` value on drop.
/// Created via [`with_allow_privileged`].
#[must_use = "the guard restores the previous value when dropped"]
pub struct AllowPrivilegedGuard {
    previous: bool,
}

impl Drop for AllowPrivilegedGuard {
    fn drop(&mut self) {
        set_allow_privileged(self.previous);
    }
}

/// Set `allow_privileged` to `value` and return a guard that restores the
/// previous value on drop. Mirrors the `feature_gates::with_feature` test
/// helper.
pub fn with_allow_privileged(value: bool) -> AllowPrivilegedGuard {
    let previous = get().allow_privileged;
    set_allow_privileged(value);
    AllowPrivilegedGuard { previous }
}
