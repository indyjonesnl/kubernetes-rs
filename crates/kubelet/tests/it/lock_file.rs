//! `--lock-file` / `--exit-on-lock-contention` (cmd/kubelet/app/server.go).

use clap::Parser;
use kubernetes_rs_kubelet::cli::Args;
use kubernetes_rs_kubelet::lock_file::obtain;
use rustix::fs::{flock, FlockOperation};
use std::time::Duration;

#[test]
fn the_flags_parse() {
    let args = Args::try_parse_from([
        "kubelet",
        "--lock-file=/run/kubelet.lock",
        "--exit-on-lock-contention",
    ])
    .unwrap();
    assert_eq!(args.lock_file, "/run/kubelet.lock");
    assert!(args.exit_on_lock_contention);
}

#[test]
fn contention_without_a_lock_file_is_refused() {
    let err = obtain("", true).unwrap_err();
    assert_eq!(
        err.to_string(),
        "cannot exit on lock file contention: no lock file specified"
    );
    assert!(obtain("", false).unwrap().is_none());
}

#[tokio::test]
async fn the_file_is_locked_and_another_open_is_contention() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kubelet.lock");
    let path = path.to_str().unwrap();
    let mut contention = obtain(path, true).unwrap().expect("watched");
    // The watch starts after the kubelet's own open.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut contention)
            .await
            .is_err()
    );

    let other = std::fs::File::open(path).unwrap();
    assert!(flock(&other, FlockOperation::NonBlockingLockExclusive).is_err());
    tokio::time::timeout(Duration::from_secs(5), contention)
        .await
        .expect("contention")
        .unwrap();
}
