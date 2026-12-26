//! A write to a closed stdout ends kubectl with SIGPIPE and no message, as the
//! Go runtime does for file descriptors 1 and 2 (os/signal, "SIGPIPE").

use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};

fn assert_silent_sigpipe(mut command: Command) {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let child = command
        .stdout(writer)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
    assert_eq!(out.status.signal(), Some(libc::SIGPIPE), "{}", out.status);
}

/// `println!`, which would panic.
#[test]
fn a_printing_command() {
    let mut command = crate::kubectl();
    command.arg("options");
    assert_silent_sigpipe(command);
}

/// `write!` to stdout, whose error would be reported.
#[test]
fn a_command_that_returns_the_write_error() {
    let mut command = crate::kubectl();
    command.args(["completion", "bash"]);
    assert_silent_sigpipe(command);
}

#[test]
fn kubectl_convert() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(
        &file,
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n",
    )
    .unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_kubectl-convert"));
    command.args(["--local", "-f"]).arg(file);
    assert_silent_sigpipe(command);
}
