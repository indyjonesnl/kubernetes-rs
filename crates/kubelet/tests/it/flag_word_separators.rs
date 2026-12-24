//! `--flag_name` is read as `--flag-name`, as
//! component-base/cli/flag `WordSepNormalizeFunc` does for every component.

use std::process::Command;

#[test]
fn an_underscore_spelling_is_a_known_flag() {
    // `--help` exits before anything starts; an unknown flag fails first.
    let out = Command::new(env!("CARGO_BIN_EXE_kubelet"))
        .args(["--hostname_override", "node-1", "--help"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
