//! Unit tests for the process-wide capabilities registry
//! (`crates/common/src/capabilities.rs`), the `pkg/capabilities/capabilities.go`
//! analogue: `--allow-privileged` flips container-level privileged handling.
use kubernetes_rs_common::capabilities;

#[test]
#[serial_test::serial]
fn default_when_unset() {
    capabilities::reset_for_test();
    assert!(!capabilities::get().allow_privileged);
    capabilities::reset_for_test();
}

/// `Initialize` is `sync.Once`: the first `Setup` wins, later ones are ignored.
#[test]
#[serial_test::serial]
fn setup_is_once_only() {
    capabilities::reset_for_test();
    capabilities::setup(true);
    assert!(capabilities::get().allow_privileged);
    capabilities::setup(false);
    assert!(capabilities::get().allow_privileged);
    capabilities::reset_for_test();
}

/// `Get` initializes the default, which also consumes the once-guard.
#[test]
#[serial_test::serial]
fn get_before_setup_locks_in_the_default() {
    capabilities::reset_for_test();
    assert!(!capabilities::get().allow_privileged);
    capabilities::setup(true);
    assert!(!capabilities::get().allow_privileged);
    capabilities::reset_for_test();
}

#[test]
#[serial_test::serial]
fn reset_restores_default_and_rearms_setup() {
    capabilities::reset_for_test();
    capabilities::setup(true);
    capabilities::reset_for_test();
    assert!(!capabilities::get().allow_privileged);
    capabilities::reset_for_test();
    capabilities::setup(true);
    assert!(capabilities::get().allow_privileged);
    capabilities::reset_for_test();
}
