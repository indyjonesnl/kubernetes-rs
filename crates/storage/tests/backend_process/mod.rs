//! Run etcd and kine as plain child processes instead of containers.
//!
//! The storage-contract and RPC-subset tests normally start etcd and kine as
//! containers through testcontainers, which needs a Docker daemon (a
//! Docker-in-Docker sidecar in CI). When the release binaries are available
//! this module runs the same servers directly, so the suite needs no Docker:
//!
//! - `STORAGE_CONTRACT_ETCD_BIN`: path to an `etcd` binary.
//! - `STORAGE_CONTRACT_KINE_BIN`: path to a `kine` binary.
//! - `STORAGE_CONTRACT_KINE_LOADER` (optional): path to a musl dynamic loader
//!   (`ld-musl-x86_64.so.1`). Upstream's kine release binaries are linked
//!   against musl; on a glibc host the loader is invoked directly with the
//!   kine binary as its first argument.
//!
//! Every call starts a fresh server with its own temp data dir and free ports,
//! so tests stay as isolated as they are with one container each. The server
//! is killed when the handle drops. The commands and ready lines match the
//! container ones in `contract/fixtures.rs` and `etcd_rpc_subset.rs`.
//!
//! This is test infrastructure, not Kubernetes behaviour: there is no upstream
//! equivalent to port.
//!
//! Included by both test binaries (`mod backend_process;` /
//! `#[path = "backend_process/mod.rs"]`); a directory without a `main.rs` is
//! not a cargo test target of its own.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};
use tokio::process::{Child, Command};

pub const ETCD_BIN_ENV: &str = "STORAGE_CONTRACT_ETCD_BIN";
pub const KINE_BIN_ENV: &str = "STORAGE_CONTRACT_KINE_BIN";
pub const KINE_LOADER_ENV: &str = "STORAGE_CONTRACT_KINE_LOADER";

/// How long a server gets to print its ready line.
const READY_TIMEOUT: Duration = Duration::from_secs(60);

/// A running server process. Dropping it kills the process and removes its
/// data dir.
pub struct BackendProcess {
    child: Child,
    _dir: tempfile::TempDir,
    /// `http://127.0.0.1:<port>`, the client URL.
    pub endpoint: String,
}

impl BackendProcess {
    /// The OS process id, for diagnostics.
    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// The etcd binary to run, when `STORAGE_CONTRACT_ETCD_BIN` is set.
pub fn etcd_bin() -> Option<PathBuf> {
    env_path(ETCD_BIN_ENV)
}

/// The kine binary to run, when `STORAGE_CONTRACT_KINE_BIN` is set.
pub fn kine_bin() -> Option<PathBuf> {
    env_path(KINE_BIN_ENV)
}

/// First port handed out, and how many follow it. The range ends below the Linux
/// ephemeral range (`/proc/sys/net/ipv4/ip_local_port_range`, 32768-60999 by
/// default): the kernel draws the source port of every outgoing connection from
/// it, so a port that `bind(0)` returned and was then closed can be handed to the
/// next outgoing connection before the backend binds it.
const PORT_BASE: u32 = 10_000;
const PORT_SPAN: u32 = 22_000;

static NEXT_PORT: AtomicU32 = AtomicU32::new(0);

/// A loopback port for a backend to listen on, different for every caller.
///
/// Tests run in separate processes (nextest) or in one (`cargo test`), so the
/// port is derived from the process id, which no two live processes share, and
/// a counter, which no two callers in a process share. Each process starts at
/// `pid * 16` in the range so that the first calls of processes with adjacent
/// ids do not overlap. A port something else already listens on is skipped. The
/// ready-line wait below still fails loudly if one is taken in the meantime.
fn free_port() -> u16 {
    let start = std::process::id().wrapping_mul(16);
    loop {
        let n = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        let port = PORT_BASE + start.wrapping_add(n) % PORT_SPAN;
        let port = u16::try_from(port).expect("port range fits u16");
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

/// Spawn `cmd`, with stderr going to a file, and wait until the file contains
/// `ready`. Panics if the process exits first or the wait times out, with the
/// captured stderr in the message.
async fn spawn_and_wait(
    mut cmd: Command,
    what: &str,
    ready: &str,
    dir: tempfile::TempDir,
    endpoint: String,
) -> BackendProcess {
    let log_path = dir.path().join("stderr.log");
    let log = std::fs::File::create(&log_path).expect("create stderr log");
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log))
        .kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .unwrap_or_else(|e| panic!("{what}: failed to spawn: {e}"));

    let started = Instant::now();
    loop {
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        if log.contains(ready) {
            return BackendProcess {
                child,
                _dir: dir,
                endpoint,
            };
        }
        if let Some(status) = child.try_wait().expect("poll child") {
            panic!("{what}: exited with {status} before it was ready; stderr:\n{log}");
        }
        if started.elapsed() > READY_TIMEOUT {
            panic!(
                "{what}: not ready after {READY_TIMEOUT:?} (waiting for {ready:?}); stderr:\n{log}"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Start a single-node etcd, the way the container fixture does
/// (`--name`, `--data-dir`, client URLs), plus loopback peer ports so
/// concurrent servers cannot collide on the default 2380.
pub async fn spawn_etcd(bin: &Path) -> BackendProcess {
    let dir = tempfile::tempdir().expect("tempdir");
    let client = free_port();
    let peer = free_port();
    let client_url = format!("http://127.0.0.1:{client}");
    let peer_url = format!("http://127.0.0.1:{peer}");
    let mut cmd = Command::new(bin);
    cmd.arg("--name=etcd-contract")
        .arg(format!("--data-dir={}", dir.path().join("data").display()))
        .arg(format!("--listen-client-urls={client_url}"))
        .arg(format!("--advertise-client-urls={client_url}"))
        .arg(format!("--listen-peer-urls={peer_url}"))
        .arg(format!("--initial-advertise-peer-urls={peer_url}"))
        .arg(format!("--initial-cluster=etcd-contract={peer_url}"));
    spawn_and_wait(
        cmd,
        "etcd",
        "ready to serve client requests",
        dir,
        client_url,
    )
    .await
}

/// Start kine over an ephemeral SQLite file, the way the container fixture
/// does. With `STORAGE_CONTRACT_KINE_LOADER` set, the musl loader runs the
/// binary.
pub async fn spawn_kine(bin: &Path) -> BackendProcess {
    let dir = tempfile::tempdir().expect("tempdir");
    let port = free_port();
    let url = format!("http://127.0.0.1:{port}");
    let mut cmd = match env_path(KINE_LOADER_ENV) {
        Some(loader) => {
            let mut c = Command::new(loader);
            c.arg(bin);
            c
        }
        None => Command::new(bin),
    };
    cmd.arg(format!(
        "--endpoint=sqlite://{}",
        dir.path().join("state.db").display()
    ))
    .arg(format!("--listen-address=127.0.0.1:{port}"));
    spawn_and_wait(cmd, "kine", "Kine available at", dir, url).await
}

#[cfg(test)]
mod port_tests {
    use super::*;

    #[test]
    fn free_port_never_repeats_and_stays_below_the_ephemeral_range() {
        let ports: Vec<u16> = (0..200).map(|_| free_port()).collect();
        let unique: std::collections::BTreeSet<_> = ports.iter().collect();
        assert_eq!(unique.len(), ports.len(), "a port was handed out twice");
        assert!(
            ports.iter().all(|p| (10_000..32_000).contains(p)),
            "outside the reserved range: {ports:?}"
        );
    }
}
