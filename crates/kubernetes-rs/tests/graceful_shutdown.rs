//! SIGTERM to a running all-in-one, with its embedded components holding
//! watches open, completes the graceful termination and exits 0.
//!
//! The process-level counterpart of `crates/api-server/tests/graceful_shutdown.rs`;
//! upstream: `server/genericapiserver_graceful_termination_test.go` and
//! `SetupSignalContext` before the server is built
//! (cmd/kube-apiserver/app/server.go:72).
//!
//! The kubelet gets a CRI endpoint that does not exist and kube-proxy is off, so
//! the test never touches the host's container runtime or iptables.
#![cfg(all(target_os = "linux", feature = "sqlite"))]

use kubernetes_rs_client::kubeconfig::KubeConfig;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The default stop timeout of docker and podman: they kill the process after it.
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(10);

/// Whether process `pid` holds the socket listening on 127.0.0.1:`port`. The
/// port of [`free_port`] can be taken by another process before the child binds
/// it, so an answer on the port alone does not prove that the child is up.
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

struct AllInOne {
    child: Child,
    port: u16,
    base: String,
    dir: tempfile::TempDir,
}

impl Drop for AllInOne {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl AllInOne {
    fn spawn(extra: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let child = Command::new(env!("CARGO_BIN_EXE_kubernetes-rs"))
            .current_dir(dir.path())
            .env(
                "CONTAINER_RUNTIME_ENDPOINT",
                format!("unix://{}", dir.path().join("no-cri.sock").display()),
            )
            .arg(format!("--bind-address=127.0.0.1:{port}"))
            .arg(format!("--data-dir={}", dir.path().join("db").display()))
            .arg(format!(
                "--volume-dir={}",
                dir.path().join("volumes").display()
            ))
            .args(["--disable-proxy", "--controller-manager-metrics-port=0"])
            .args(extra)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        Self {
            child,
            port,
            base: format!("https://127.0.0.1:{port}"),
            dir,
        }
    }

    /// A client with the generated `super-admin.conf` (`system:masters`, so
    /// it does not wait for the RBAC bindings). The PKI is written before the
    /// api-server listens.
    fn client(&self) -> reqwest::Client {
        let path = self.dir.path().join("pki/super-admin.conf");
        let config = KubeConfig::load_from_file_resolved(path.to_str().unwrap()).unwrap();
        let ca = config.get_ca_cert_pem().unwrap().unwrap();
        let identity = [
            config.get_client_cert_pem().unwrap().unwrap(),
            config.get_client_key_pem().unwrap().unwrap(),
        ]
        .concat();
        reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(&ca).unwrap())
            .identity(reqwest::Identity::from_pem(identity.as_bytes()).unwrap())
            .build()
            .unwrap()
    }

    async fn wait_until(&mut self, what: &str, mut ready: impl AsyncFnMut(&Self) -> bool) {
        let started = Instant::now();
        while !(listens_on(self.child.id(), self.port) && ready(self).await) {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "kubernetes-rs exited before {what}"
            );
            assert!(started.elapsed() < Duration::from_secs(180), "no {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The storage is opened early in the startup, before the api-server.
    async fn wait_for_database(&self) {
        let db = self.dir.path().join("db");
        let started = Instant::now();
        while !db.exists() {
            assert!(started.elapsed() < Duration::from_secs(180), "no database");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The `default` ServiceAccount exists once the embedded
    /// controller-manager's informers are watching the api-server.
    async fn wait_for_components(&mut self) {
        self.wait_until("default ServiceAccount", async |s| {
            let url = format!(
                "{}/api/v1/namespaces/default/serviceaccounts/default",
                s.base
            );
            matches!(s.client().get(url).send().await, Ok(r) if r.status().is_success())
        })
        .await;
    }

    async fn watch_pods(&self) -> reqwest::Response {
        let url = format!("{}/api/v1/pods?watch=true&timeoutSeconds=600", self.base);
        tokio::time::timeout(Duration::from_secs(10), self.client().get(url).send())
            .await
            .expect("watch response headers")
            .expect("watch request")
    }

    fn terminate(&self) {
        assert!(Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap()
            .success());
    }

    async fn assert_exits_cleanly_within(&mut self, limit: Duration) {
        let started = Instant::now();
        let status = loop {
            if let Some(s) = self.child.try_wait().unwrap() {
                break s;
            }
            assert!(
                started.elapsed() < limit,
                "kubernetes-rs still runs {limit:?} after the signal"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(status.success(), "exit status {status:?}");
        println!("exited after {:?}", started.elapsed());
    }
}

/// The signal handlers are installed before anything is built: a SIGTERM that
/// arrives as soon as storage exists ends the process through the graceful
/// termination.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_during_startup_exits_cleanly() {
    let mut server = AllInOne::spawn(&[]);
    server.wait_for_database().await;
    server.terminate();
    server.assert_exits_cleanly_within(SHUTDOWN_LIMIT).await;
}

/// The rest of the startup is not run out first: upstream binds before its
/// post-start hooks and `Run` never waits for them (genericapiserver.go:757-773,
/// hooks.go:167-169). The port is taken here, so a startup that went on to the
/// listener would fail on it.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_during_startup_abandons_the_startup() {
    let mut server = AllInOne::spawn(&[]);
    let _taken = std::net::TcpListener::bind(("127.0.0.1", server.port)).unwrap();
    server.wait_for_database().await;
    server.terminate();
    server
        .assert_exits_cleanly_within(Duration::from_secs(60))
        .await;
}

/// The embedded components stop on the signal as their upstream processes do
/// (cmd/kube-scheduler/app/server.go:151-156), so their watches do not hold up
/// the api-server until its 60s shutdown timeout.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_with_components_watching_exits() {
    let mut server = AllInOne::spawn(&[]);
    server.wait_for_components().await;
    server.terminate();
    server.assert_exits_cleanly_within(SHUTDOWN_LIMIT).await;
}

/// `--shutdown-send-retry-after` keeps listening and answers 429 while a request
/// is in flight, and `--shutdown-watch-termination-grace-period` ends the
/// watches (genericapiserver.go:648-700).
#[tokio::test(flavor = "multi_thread")]
async fn retry_after_and_watch_termination_grace_period() {
    let mut server = AllInOne::spawn(&[
        "--shutdown-send-retry-after=true",
        "--shutdown-watch-termination-grace-period=10s",
    ]);
    server.wait_for_components().await;
    let mut watch = server.watch_pods().await;

    // A create whose body has not fully arrived is a request in flight.
    let body = r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"in-flight"}}"#;
    let (head, tail) = body.split_at(10);
    let (chunks, stream) = futures::channel::mpsc::unbounded::<std::io::Result<&'static str>>();
    chunks.unbounded_send(Ok(head)).unwrap();
    let in_flight = tokio::spawn(
        server
            .client()
            .post(format!(
                "{}/api/v1/namespaces/default/configmaps",
                server.base
            ))
            .header("content-type", "application/json")
            .body(reqwest::Body::wrap_stream(stream))
            .send(),
    );
    tokio::time::sleep(Duration::from_millis(500)).await;

    server.terminate();

    let started = Instant::now();
    loop {
        let url = format!("{}/api/v1/namespaces", server.base);
        let response = server
            .client()
            .get(url)
            .send()
            .await
            .expect("the server listens while a request is in flight");
        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            assert_eq!(response.headers()["retry-after"], "5");
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "no 429");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    tokio::time::timeout(Duration::from_secs(15), async {
        while watch
            .chunk()
            .await
            .expect("a clean end of the watch")
            .is_some()
        {}
    })
    .await
    .expect("the watch ends within the grace period");

    chunks.unbounded_send(Ok(tail)).unwrap();
    drop(chunks);
    let response = in_flight.await.unwrap().expect("the in-flight create");
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);

    server
        .assert_exits_cleanly_within(Duration::from_secs(20))
        .await;
}

/// `--encryption-provider-config` reaches the storage the all-in-one writes
/// through (etcd.go `maybeApplyResourceTransformers`): a Secret is not in the
/// database in plain text.
#[tokio::test(flavor = "multi_thread")]
async fn encryption_provider_config_encrypts_secrets_at_rest() {
    let config_dir = tempfile::tempdir().unwrap();
    let config = config_dir.path().join("encryption.yaml");
    std::fs::write(
        &config,
        "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n  - aescbc:\n      keys:\n      - name: key1\n        secret: a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s=\n",
    )
    .unwrap();
    let mut server = AllInOne::spawn(&[&format!(
        "--encryption-provider-config={}",
        config.display()
    )]);
    server.wait_for_components().await;
    let created = server
        .client()
        .post(format!(
            "{}/api/v1/namespaces/default/secrets",
            server.base
        ))
        .header("content-type", "application/json")
        .body(r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"at-rest"},"stringData":{"k":"plaintext-marker"}}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), reqwest::StatusCode::CREATED);
    server.terminate();
    server.assert_exits_cleanly_within(SHUTDOWN_LIMIT).await;

    // The database and its write-ahead log.
    let stored: Vec<u8> = ["db", "db-wal"]
        .iter()
        .filter_map(|f| std::fs::read(server.dir.path().join(f)).ok())
        .flatten()
        .collect();
    let contains = |needle: &[u8]| stored.windows(needle.len()).any(|w| w == needle);
    assert!(contains(b"k8s:enc:aescbc:v1:key1:"));
    // `data.k` is base64 in the stored object.
    assert!(!contains(b"cGxhaW50ZXh0LW1hcmtlcg=="));
    assert!(!contains(b"plaintext-marker"));
}
