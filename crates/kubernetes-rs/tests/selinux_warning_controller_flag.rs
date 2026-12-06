//! The all-in-one binary exposes the standalone controller-manager's
//! `--selinux-warning-controller` (upstream `isDisabledByDefault: true`,
//! cmd/kube-controller-manager/app/core.go:1107-1120), so it must be a
//! documented, opt-in flag. The default-off behaviour itself is pinned by
//! the in-module parse tests in `src/main.rs` (`defaults_to_false`).

use std::process::Command;

fn help() -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_kubernetes-rs"))
        .arg("--help")
        .output()
        .expect("spawn kubernetes-rs binary");
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn help_lists_the_flag() {
    let h = help();
    assert!(h.contains("--selinux-warning-controller"), "{h}");
}

/// The flag is a bare switch: passing a value to it is rejected by clap.
#[test]
fn rejects_a_value_for_the_flag() {
    let out = Command::new(env!("CARGO_BIN_EXE_kubernetes-rs"))
        .arg("--selinux-warning-controller=true")
        .output()
        .expect("spawn kubernetes-rs binary");
    assert!(!out.status.success());
}
