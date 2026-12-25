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

/// Whether process `pid` holds the socket listening on 127.0.0.1:`port`. The
/// port of [`free_port`] can be taken by another process before the api-server
/// binds it, so an answer on the port alone does not prove that the child is up.
fn listens_on(pid: u32, port: u16) -> bool {
    let local = format!("0100007F:{port:04X}");
    let tcp = std::fs::read_to_string("/proc/net/tcp").unwrap();
    let sockets: Vec<String> = tcp
        .lines()
        .filter_map(|line| {
            let f: Vec<&str> = line.split_whitespace().collect();
            // local_address, st (0A = LISTEN), inode
            (f.get(1) == Some(&local.as_str()) && f.get(3) == Some(&"0A"))
                .then(|| format!("socket:[{}]", f[9]))
        })
        .collect();
    let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
        return false;
    };
    fds.flatten()
        .filter_map(|fd| std::fs::read_link(fd.path()).ok())
        .any(|link| sockets.iter().any(|s| link.as_os_str() == s.as_str()))
}

fn terminate(child: &Child) {
    assert!(Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap()
        .success());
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
    let token_file = dir.path().join("tokens.csv");
    std::fs::write(&token_file, "test-token,test,test\n").unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_api-server"));
    cmd.args(["--storage-backend=sqlite"])
        .arg(format!("--request-timeout={request_timeout_secs}s"))
        .arg(format!("--data-dir={}", dir.path().join("db").display()))
        .arg(format!("--bind-address=127.0.0.1:{port}"))
        // Anonymous requests are off under the default `AlwaysAllow` mode.
        .arg(format!("--token-auth-file={}", token_file.display()))
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = Guard(cmd.spawn().unwrap());

    let scheme = if tls { "https" } else { "http" };
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_static("Bearer test-token"),
        )]))
        .build()
        .unwrap();
    let base = format!("{scheme}://127.0.0.1:{port}");
    let up = Instant::now();
    loop {
        if listens_on(child.0.id(), port) {
            if let Ok(r) = client.get(format!("{base}/healthz")).send().await {
                if r.status().is_success() {
                    break;
                }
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

    terminate(&child.0);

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

/// `SetupSignalContext` runs before the server is built
/// (cmd/kube-apiserver/app/server.go:72): a SIGTERM that arrives during startup
/// ends the process through the graceful termination.
#[tokio::test]
async fn sigterm_during_startup_exits_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = Guard(
        Command::new(env!("CARGO_BIN_EXE_api-server"))
            .args(["--storage-backend=sqlite"])
            .arg("--request-timeout=3s")
            .arg(format!("--data-dir={}", dir.path().join("db").display()))
            .arg(format!("--bind-address=127.0.0.1:{}", free_port()))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );

    // Wait for the SIGTERM handler: bit 14 of `SigCgt`.
    let status_file = format!("/proc/{}/status", child.0.id());
    let started = Instant::now();
    loop {
        let status = std::fs::read_to_string(&status_file).unwrap();
        let caught = status
            .lines()
            .find_map(|l| l.strip_prefix("SigCgt:"))
            .and_then(|v| u64::from_str_radix(v.trim(), 16).ok())
            .unwrap_or(0);
        if caught & (1 << 14) != 0 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "no SIGTERM handler"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    terminate(&child.0);

    let status = loop {
        if let Some(s) = child.0.try_wait().unwrap() {
            break s;
        }
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "api-server did not exit"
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

/// The removal of the `kubernetes` endpoint is registered before anything can
/// write it, so a startup abandoned at any point still removes it
/// (pkg/controlplane/instance.go:364-367).
#[tokio::test]
async fn the_endpoint_removal_is_registered_before_the_bootstrap_writes() {
    use kubernetes_rs_api_server::{bootstrap, lifecycle, startup};
    let dir = tempfile::tempdir().unwrap();
    let storage = std::sync::Arc::new(
        kubernetes_rs_storage::StorageBackend::new(kubernetes_rs_storage::StorageConfig::Sqlite {
            path: dir.path().join("db").display().to_string(),
        })
        .await
        .unwrap(),
    );
    let startup = startup::register_post_start_hooks(
        storage,
        6443,
        "10.96.0.1".parse().unwrap(),
        bootstrap::AdvertiseAddress::new(None, "127.0.0.1:6443"),
        vec!["10.96.0.0/12".to_string()],
        startup::ClusterAuthnInputs {
            ca_cert_pem: None,
            client_ca_file: None,
            request_header: None,
        },
        |_| {},
    );
    // One poll: as far as the first wait for storage.
    let mut startup = std::pin::pin!(startup);
    assert!(futures::poll!(&mut startup).is_pending());
    let again = lifecycle::lifecycle().pre_shutdown_hooks.add(
        bootstrap::STOP_KUBERNETES_SERVICE_CONTROLLER_HOOK,
        || async { Ok(()) },
    );
    assert!(
        again.is_err_and(|e| e.contains("already registered")),
        "no pre-shutdown hook before the first write"
    );
}
