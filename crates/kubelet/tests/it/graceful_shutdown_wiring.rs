//! Tests for the graceful node shutdown wiring in `Kubelet`
//! (`start_shutdown_manager`, `run`, `ready_errors`, the `sync_pod` admission
//! block).
//!
//! The cases below drive a real `Kubelet` on the in-process fake CRI harness
//! (same pattern as `sync_pod_fake_cri_tests` in root_unit/kubelet.rs) and
//! inject a fake `Manager` in place of the D-Bus-backed one, which is not
//! reachable in this environment (`nodeshutdown::linux` returns a stub-safe
//! `ManagerStub` when the gate or configuration is absent).

use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::config::ShutdownGracePeriodByPodPriority;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_kubelet::nodeshutdown::{Manager, PodAdmitAttributes, PodAdmitResult};
use kubernetes_rs_storage::{Storage, StorageBackend};

/// `newTestKubelet` (`kubelet_test.go:174`): a whole kubelet wired to fake
/// runtime + storage. Callers must be `#[serial_test::serial]`: the CRI
/// endpoint is read from the process environment by `new_with_eviction`.
struct TestKubelet {
    kubelet: Arc<Kubelet>,
    fake: FakeCri,
    storage: Arc<StorageBackend>,
    _dir: tempfile::TempDir,
    _server: tokio::task::JoinHandle<()>,
}

async fn new_test_kubelet() -> TestKubelet {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
        "node-test".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    TestKubelet {
        kubelet: Arc::new(kubelet),
        fake,
        storage,
        _dir: dir,
        _server: server,
    }
}

fn pod(ns: &str, name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": ns, "uid": uid},
        "spec": {
            "nodeName": "node-test",
            "containers": [{"name": "app", "image": "busybox"}]
        }
    }))
    .unwrap()
}

async fn store(t: &TestKubelet, p: &Pod) {
    let key = format!(
        "/registry/pods/{}/{}",
        p.metadata.namespace.as_deref().unwrap(),
        p.metadata.name
    );
    t.storage.create(&key, p).await.unwrap();
}

fn count(fake: &FakeCri, rpc: &str) -> usize {
    fake.called().iter().filter(|c| *c == rpc).count()
}

/// `sync_pod`'s future is large; in a debug build it overflows the default
/// 2 MiB test-thread stack. Run each case on a big-stack thread with its own
/// current-thread runtime.
fn run<Fut: std::future::Future<Output = ()>>(f: impl FnOnce() -> Fut + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(f())
        })
        .unwrap()
        .join()
        .unwrap();
}

/// A `Manager` that rejects every admission and reports an active shutdown,
/// standing in for the real (D-Bus-backed) manager.
struct FailingManager;

impl Manager for FailingManager {
    fn admit(&self, _attrs: Option<&PodAdmitAttributes>) -> PodAdmitResult {
        PodAdmitResult {
            admit: false,
            reason: "NodeShutdown".to_string(),
            message: "Pod was rejected as the node is shutting down.".to_string(),
        }
    }
    fn start(&self) -> Result<(), String> {
        Ok(())
    }
    fn shutdown_status(&self) -> Result<(), String> {
        Err("graceful node shutdown is active".to_string())
    }
    fn is_stub(&self) -> bool {
        false
    }
}

#[serial_test::serial]
#[tokio::test]
async fn default_construction_uses_the_stub_manager() {
    // The manager is constructed (and its `start()` is a no-op) before the
    // shutdown manager is started in `run`; until then the kubelet behaves as
    // if the gate was off, exactly like upstream's `managerStub`.
    let t = new_test_kubelet().await;
    assert!(
        t.kubelet.shutdown_manager.lock().unwrap().is_stub(),
        "default construction must use the stub manager"
    );
}

#[serial_test::serial]
#[tokio::test]
async fn builder_stores_the_shutdown_grace_periods_verbatim() {
    // The builder stores the raw values; defaulting/migration is the manager's
    // job (`new_manager`), not the kubelet's.
    let t = new_test_kubelet().await;
    let k = Kubelet::new(
        "node-test".into(),
        t.storage.clone(),
        10,
        t._dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap()
    .with_shutdown_grace_periods(
        Some(Duration::from_secs(30)),
        None,
        Some(vec![ShutdownGracePeriodByPodPriority {
            priority: 100,
            shutdown_grace_period_seconds: 45,
        }]),
    );
    assert_eq!(
        k.shutdown_grace_period_requested,
        Some(Duration::from_secs(30))
    );
    assert_eq!(k.shutdown_grace_period_critical_pods, None);
    assert_eq!(
        k.shutdown_grace_period_by_pod_priority,
        Some(vec![ShutdownGracePeriodByPodPriority {
            priority: 100,
            shutdown_grace_period_seconds: 45,
        }])
    );
}

#[serial_test::serial]
#[tokio::test]
async fn failing_manager_surfaces_in_ready_errors() {
    let t = new_test_kubelet().await;
    *t.kubelet.shutdown_manager.lock().unwrap() = Arc::new(FailingManager);
    let errs = t.kubelet.ready_errors();
    assert!(
        errs.iter()
            .any(|e| e.contains("graceful node shutdown is active")),
        "ready_errors must contain the shutdown manager's error: {errs:?}"
    );
}

#[test]
#[serial_test::serial]
fn sync_pod_rejects_pending_pod_when_shutdown_manager_rejects() {
    // The shutdown admission block (registered after the predicate handler,
    // like upstream kubelet.go:1060/1092-1106) rejects the pod and fails it
    // via the same `reject_pod` path as every other admission handler.
    run(|| async {
        let t = new_test_kubelet().await;
        *t.kubelet.shutdown_manager.lock().unwrap() = Arc::new(FailingManager);
        let p = pod("default", "web-0", "uid-1");
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        let stored: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
        let status = stored.status.expect("rejected pod must persist a status");
        assert_eq!(status.phase, Some(Phase::Failed), "{status:?}");
        assert_eq!(status.reason.as_deref(), Some("NodeShutdown"), "{status:?}");
        // The pod must not reach the CRI (is_pod_running issues ListContainers,
        // which is expected; sandbox/container creation must not).
        assert_eq!(count(&t.fake, "RunPodSandbox"), 0, "{:?}", t.fake.called());
        assert_eq!(
            count(&t.fake, "CreateContainer"),
            0,
            "{:?}",
            t.fake.called()
        );
    });
}
