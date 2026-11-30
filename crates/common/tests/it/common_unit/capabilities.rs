//! Unit tests for the process-wide capabilities registry
//! (`crates/common/src/capabilities.rs`), the `pkg/capabilities/capabilities.go`
//! analogue: `--allow-privileged` flips container-level privileged handling.
use kubernetes_rs_common::capabilities;

#[test]
#[serial_test::serial]
fn default_when_unset() {
    capabilities::reset_for_test();
    assert!(!capabilities::get().allow_privileged);
}

#[test]
#[serial_test::serial]
fn set_and_get() {
    capabilities::set_allow_privileged(true);
    assert!(capabilities::get().allow_privileged);
    capabilities::set_allow_privileged(false);
    assert!(!capabilities::get().allow_privileged);
    capabilities::reset_for_test();
}

#[test]
#[serial_test::serial]
fn reset_restores_default() {
    capabilities::set_allow_privileged(true);
    capabilities::reset_for_test();
    assert!(!capabilities::get().allow_privileged);
}
