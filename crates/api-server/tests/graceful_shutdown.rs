//! SIGTERM with an active long-running (watch) connection must complete the
//! graceful-termination sequence and exit, in every serving mode.
//!
//! Port of `RunWithContext` + `RunServer` (server/genericapiserver.go:525-700,
//! server/secure_serving.go:233-243): the listener stops, connections drain
//! for `shutdownTimeout` (= `--request-timeout`), what is left is dropped, then
//! `HTTPServerStoppedListening` is signaled and the audit flush runs.
//!
//! SEPARATE-TEST-BINARY: each test spawns the real `api-server` binary
//! (`CARGO_BIN_EXE_api-server`) and sends it SIGTERM, so it is process-level and
//! slow (seconds per test, waiting for the binary's own shutdown), and it is
//! gated on the `sqlite` feature the consolidated `tests/it/` binary is built
//! without; sharing that binary would stall its parallel in-process tests.
//!
//! Needs the sqlite storage backend: `cargo test -p kubernetes-rs-api-server
//! --features sqlite --test graceful_shutdown`.
#![cfg(feature = "sqlite")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn run(extra: &[&str], tls: bool) {
    run_with(extra, tls, false, 3, 30).await;
}

/// `stalled_handshake`: instead of a watch, hold a TCP connection that sent an
/// incomplete TLS ClientHello and never finishes it. `closeIdleConns`
/// (net/http/server.go) closes a `StateNew` connection older than 5s during
/// graceful shutdown, so it must not hold the process until the hard shutdown.
async fn run_with(
    extra: &[&str],
    tls: bool,
    stalled_handshake: bool,
    request_timeout_secs: u64,
    max_exit_secs: u64,
) {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_api-server"));
    cmd.args(["--storage-backend=sqlite", "--skip-auth"])
        .arg(format!("--request-timeout={request_timeout_secs}s"))
        .arg(format!("--data-dir={}", dir.path().join("db").display()))
        .arg(format!("--bind-address=127.0.0.1:{port}"))
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = Guard(cmd.spawn().unwrap());

    let scheme = if tls { "https" } else { "http" };
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let base = format!("{scheme}://127.0.0.1:{port}");
    let up = Instant::now();
    loop {
        if let Ok(r) = client.get(format!("{base}/healthz")).send().await {
            if r.status().is_success() {
                break;
            }
        }
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "api-server exited early"
        );
        assert!(
            up.elapsed() < Duration::from_secs(120),
            "api-server never became healthy"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // An active watch that stays open (no events, no timeout).
    // (Not combined with the stalled handshake: the watch would itself hold
    // the process until the hard shutdown and hide when the handshake is reaped.)
    let _watch = if stalled_handshake {
        None
    } else {
        Some(
            tokio::time::timeout(
                Duration::from_secs(10),
                client
                    .get(format!("{base}/api/v1/pods?watch=true&timeoutSeconds=600"))
                    .send(),
            )
            .await
            .expect("watch response headers")
            .expect("watch request"),
        )
    };

    // A TLS handshake that never completes: a record header announcing 512
    // bytes of ClientHello, of which only a few arrive.
    let _stalled = if stalled_handshake {
        use tokio::io::AsyncWriteExt;
        let mut raw = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        raw.write_all(&[0x16, 0x03, 0x01, 0x02, 0x00, 0x01, 0x00, 0x01, 0xfc])
            .await
            .unwrap();
        raw.flush().await.unwrap();
        // let the server accept it and start the handshake
        tokio::time::sleep(Duration::from_millis(300)).await;
        Some(raw)
    } else {
        None
    };

    let pid = child.0.id().to_string();
    assert!(Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap()
        .success());

    // shutdownTimeout (3s) + the sequence must end the process on its own.
    let t = Instant::now();
    let status = loop {
        if let Some(s) = child.0.try_wait().unwrap() {
            break s;
        }
        assert!(
            t.elapsed() < Duration::from_secs(max_exit_secs),
            "api-server did not finish the graceful termination within {max_exit_secs}s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(status.success(), "exit status {status:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn plain_http_sigterm_with_active_watch_exits() {
    run(&[], false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_sigterm_with_active_watch_exits() {
    run(&["--tls", "--tls-self-signed"], true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_goaway_chance_sigterm_with_active_watch_exits() {
    run(
        &["--tls", "--tls-self-signed", "--goaway-chance=0.01"],
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_goaway_chance_sigterm_with_stalled_handshake_exits() {
    run_with(
        &["--tls", "--tls-self-signed", "--goaway-chance=0.01"],
        true,
        true,
        3,
        30,
    )
    .await;
}

// With a 30s shutdown timeout the stalled handshake must be reaped by the 5s
// `StateNew` cutoff, well before the hard shutdown.
#[tokio::test(flavor = "multi_thread")]
async fn tls_goaway_chance_stalled_handshake_is_reaped_after_five_seconds() {
    run_with(
        &["--tls", "--tls-self-signed", "--goaway-chance=0.01"],
        true,
        true,
        30,
        15,
    )
    .await;
}
