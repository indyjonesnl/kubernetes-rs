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
use kubernetes_rs_cri::v1;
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
    // `newTestKubelet` (kubelet_test.go:245): the network is ready.
    kubelet.runtime_state.set_network_state(None);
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

/// `allocationManager.AddPod`: the allocation is checkpointed only when every
/// admit handler, the shutdown manager included, admits the pod.
#[test]
#[serial_test::serial]
fn a_pod_the_shutdown_manager_rejects_is_not_checkpointed() {
    run(|| async {
        let t = new_test_kubelet().await;
        let admitted = pod("default", "web-0", "uid-1");
        store(&t, &admitted).await;
        assert!(t.kubelet.admit_pod(&admitted).await);
        assert!(t.kubelet.resize.manager.has_allocation("uid-1"));

        *t.kubelet.shutdown_manager.lock().unwrap() = Arc::new(FailingManager);
        let rejected = pod("default", "web-1", "uid-2");
        store(&t, &rejected).await;
        assert!(!t.kubelet.admit_pod(&rejected).await);
        assert!(!t.kubelet.resize.manager.has_allocation("uid-2"));
    });
}

// ---- the callbacks handed to the shutdown manager --------------------------

use kubernetes_rs_common::resources::PodStatus;
use kubernetes_rs_kubelet::kubelet::PodWorkerState;
use kubernetes_rs_kubelet::nodeshutdown::EventRecorder;

struct NoEvents;
impl EventRecorder for NoEvents {
    fn event(
        &self,
        _object: &kubernetes_rs_common::resources::ObjectReference,
        _event_type: &str,
        _reason: &str,
        _message: &str,
    ) {
    }
}

/// Run a blocking shutdown callback the way the manager does: on a plain
/// thread, while the kubelet's runtime keeps serving the tasks it spawns.
async fn on_thread<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.unwrap()
}

fn mark_shutdown(status: &mut PodStatus) {
    status.phase = Some(Phase::Failed);
    status.reason = Some("Terminated".to_string());
    status.message = Some("Pod was terminated in response to imminent node shutdown.".to_string());
}

#[test]
#[serial_test::serial]
fn kill_pod_func_stops_with_the_grace_period_and_keeps_the_status() {
    // `killPodNow`: the grace period reaches the CRI `StopContainer`, the
    // sandbox is removed, the status function runs on the stored status (not
    // an empty one), and the pod ends `TerminatedPod`.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "web-0", "uid-kill");
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        let key = "/registry/pods/default/web-0";
        let before: Pod = t.storage.get(key).await.unwrap();
        let before_status = before.status.clone().expect("sync_pod persists a status");
        assert!(
            before_status
                .container_statuses
                .as_ref()
                .is_some_and(|c| !c.is_empty()),
            "precondition: the started pod reports container statuses: {before_status:?}"
        );
        assert_eq!(t.fake.sandboxes().len(), 1, "{:?}", t.fake.called());

        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        let target = before.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&target, false, Some(7), &mut mutate)
        })
        .await
        .expect("kill succeeds");

        assert_eq!(t.fake.stop_timeouts(), vec![7], "{:?}", t.fake.called());
        assert!(t.fake.sandboxes().is_empty(), "{:?}", t.fake.called());

        let after: Pod = t.storage.get(key).await.unwrap();
        let status = after.status.expect("status persisted");
        assert_eq!(status.phase, Some(Phase::Failed), "{status:?}");
        assert_eq!(status.reason.as_deref(), Some("Terminated"), "{status:?}");
        // Reconciled from the runtime read after the stop
        // (SyncTerminatingPod: GetPodStatus + generateAPIPodStatus), never the
        // stale pre-shutdown `Running` states.
        let reconciled = status
            .container_statuses
            .as_ref()
            .expect("container statuses");
        assert_eq!(reconciled.len(), 1, "{status:?}");
        assert!(
            reconciled
                .iter()
                .all(|c| { c.state.as_ref().is_some_and(|st| st.running.is_none()) && !c.ready }),
            "no container may stay Running/ready after shutdown: {reconciled:?}"
        );
        assert_eq!(status.pod_ip, before_status.pod_ip);
        assert_eq!(status.start_time, before_status.start_time);
        assert!(matches!(
            t.kubelet.pod_states.lock().unwrap().get("uid-kill"),
            Some(PodWorkerState::TerminatedPod)
        ));
    });
}

#[test]
#[serial_test::serial]
fn kill_pod_func_falls_back_to_the_pods_termination_grace_period() {
    // `gracePeriodOverride` else `spec.terminationGracePeriodSeconds`
    // (pod_workers.go:1685-1691).
    run(|| async {
        let t = new_test_kubelet().await;
        let mut p = pod("default", "web-1", "uid-tgp");
        p.spec.as_mut().unwrap().termination_grace_period_seconds = Some(11);
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        let live: Pod = t.storage.get("/registry/pods/default/web-1").await.unwrap();

        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&live, false, None, &mut mutate)
        })
        .await
        .unwrap();
        assert_eq!(t.fake.stop_timeouts(), vec![11], "{:?}", t.fake.called());
    });
}

#[test]
#[serial_test::serial]
fn kill_pod_func_leaves_a_recreated_pod_alone() {
    // A pod recreated under the same name has a new UID: the old pod's
    // shutdown status must not land on it (status_manager.go:1051-1060).
    run(|| async {
        let t = new_test_kubelet().await;
        let old = pod("default", "web-2", "uid-old");
        let new = pod("default", "web-2", "uid-new");
        store(&t, &new).await;

        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&old, false, Some(1), &mut mutate)
        })
        .await
        .unwrap();
        let stored: Pod = t.storage.get("/registry/pods/default/web-2").await.unwrap();
        assert!(
            stored.status.as_ref().and_then(|s| s.phase.clone()) != Some(Phase::Failed),
            "{:?}",
            stored.status
        );
    });
}

#[test]
#[serial_test::serial]
fn active_pods_follow_the_pod_worker_not_the_api_deletion() {
    // `GetActivePods` (kubelet_pods.go:207, :1128-1155): a pod with a
    // deletionTimestamp is still active while its worker has not finished it;
    // a worker-finished pod and an idle terminal pod are not.
    run(|| async {
        let t = new_test_kubelet().await;
        let mk = |name: &str, uid: &str, phase: Option<Phase>, deleting: bool| {
            let mut p = pod("default", name, uid);
            p.metadata.deletion_timestamp = deleting.then(chrono::Utc::now);
            p.status = phase.map(|ph| PodStatus {
                phase: Some(ph),
                ..Default::default()
            });
            p
        };
        let pods = [
            mk("running", "u-run", Some(Phase::Running), false),
            mk("deleting", "u-del", Some(Phase::Running), true),
            mk("done", "u-done", Some(Phase::Succeeded), false),
            mk("terminal-terminating", "u-tt", Some(Phase::Failed), false),
            mk("worker-finished", "u-fin", Some(Phase::Running), true),
        ];
        for p in &pods {
            t.kubelet
                .pod_cache
                .handle_pod_update(p.clone(), &*t.kubelet.pod_certificate_manager);
        }
        {
            let mut states = t.kubelet.pod_states.lock().unwrap();
            states.insert("u-tt".into(), PodWorkerState::TerminatingPod);
            states.insert("u-fin".into(), PodWorkerState::TerminatedPod);
        }
        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let mut names: Vec<String> = (cb.get_pods_func)()
            .iter()
            .map(|p| p.metadata.name.clone())
            .collect();
        names.sort();
        assert_eq!(names, vec!["deleting", "running", "terminal-terminating"]);
    });
}

#[serial_test::serial]
#[tokio::test]
async fn start_shutdown_manager_installs_the_real_manager_when_configured() {
    // `kl.shutdownManager.Start()` with a non-empty configuration: the stub
    // is replaced. D-Bus is unreachable here, which upstream logs and
    // survives (kubelet.go:1771), so the manager stays installed.
    let t = new_test_kubelet().await;
    let k = Arc::new(
        Arc::try_unwrap(t.kubelet)
            .ok()
            .expect("sole owner")
            .with_shutdown_grace_periods(
                Some(Duration::from_secs(30)),
                Some(Duration::from_secs(10)),
                None,
            ),
    );
    assert!(k.shutdown_manager.lock().unwrap().is_stub());
    k.start_shutdown_manager();
    assert!(
        !k.shutdown_manager.lock().unwrap().is_stub(),
        "a configured kubelet must run the real manager"
    );
}

#[test]
#[serial_test::serial]
fn kill_pod_func_fails_and_stays_terminating_when_a_container_will_not_stop() {
    // `SyncTerminatingPod` returns the `killPod` error and the worker does not
    // reach `TerminatedPod` (pod_workers.go completeTerminating): the sandbox
    // stays so the kill can be retried, the status is not rewritten, and the
    // volumes are not released.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "stuck", "uid-stuck");
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        let key = "/registry/pods/default/stuck";
        let before: Pod = t.storage.get(key).await.unwrap();

        t.fake.fail_stop_container("runtime cannot kill");
        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        let target = before.clone();
        let err = on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&target, false, Some(1), &mut mutate)
        })
        .await
        .expect_err("a failed StopContainer must fail the kill");
        assert!(err.contains("failed to stop container"), "{err}");

        assert!(
            !t.fake.sandboxes().is_empty(),
            "sandbox must survive for the retry: {:?}",
            t.fake.called()
        );
        let after: Pod = t.storage.get(key).await.unwrap();
        assert_ne!(
            after.status.as_ref().and_then(|s| s.phase.clone()),
            Some(Phase::Failed),
            "shutdown status must not be persisted on a failed kill"
        );
        assert!(
            matches!(
                t.kubelet.pod_states.lock().unwrap().get("uid-stuck"),
                Some(PodWorkerState::TerminatingPod)
            ),
            "must stay TerminatingPod so termination is retried"
        );

        // The retry succeeds once the runtime recovers.
        t.fake.clear_stop_container_failure();
        let kill = cb.kill_pod_func.clone();
        let target = before.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&target, false, Some(1), &mut mutate)
        })
        .await
        .expect("retry succeeds");
        assert!(t.fake.sandboxes().is_empty(), "{:?}", t.fake.called());
        assert!(matches!(
            t.kubelet.pod_states.lock().unwrap().get("uid-stuck"),
            Some(PodWorkerState::TerminatedPod)
        ));
    });
}

#[test]
#[serial_test::serial]
fn a_retried_kill_never_lengthens_the_grace_period() {
    // `calculateEffectiveGracePeriod` (pod_workers.go:1001-1031): the period a
    // termination started with is kept and can only decrease.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "short", "uid-short");
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        let before: Pod = t.storage.get("/registry/pods/default/short").await.unwrap();

        // The kills fail before any `StopContainer`, so the containers are
        // still running for the retry.
        t.fake.fail_list_containers("runtime cannot list");
        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        for grace in [7, 20] {
            let kill = cb.kill_pod_func.clone();
            let target = before.clone();
            on_thread(move || {
                let mut mutate = mark_shutdown;
                kill(&target, false, Some(grace), &mut mutate)
            })
            .await
            .expect_err("ListContainers fails");
        }
        assert!(t.fake.stop_timeouts().is_empty());

        t.fake.clear_list_containers_failure();
        t.kubelet.sync_pod(&before).await.unwrap();
        assert_eq!(t.fake.stop_timeouts(), vec![7]);
    });
}

#[test]
#[serial_test::serial]
fn kill_pod_func_stops_every_sandbox_of_the_pod_uid() {
    // `killPodWithSyncResult` stops all `runningPod.Sandboxes`; a stale
    // sandbox next to the live one must not be left behind.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "twice", "uid-twice");
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        t.fake.add_sandbox(
            "stale-sandbox",
            &[(
                kubernetes_rs_kubelet::cri_runtime::translate::labels::POD_UID,
                "uid-twice",
            )],
        );
        assert_eq!(t.fake.sandboxes().len(), 2);
        let live: Pod = t.storage.get("/registry/pods/default/twice").await.unwrap();

        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&live, false, Some(1), &mut mutate)
        })
        .await
        .unwrap();
        assert!(t.fake.sandboxes().is_empty(), "{:?}", t.fake.called());
    });
}

#[test]
#[serial_test::serial]
fn shutdown_waits_for_an_in_flight_sync_and_nothing_starts_after_it() {
    // Deterministic race: `sync_pod` has passed its terminating check and is
    // held inside RunPodSandbox (a slow runtime). Shutdown starts meanwhile.
    // The kill must wait for that sync (one worker per pod) and then stop what
    // it created; nothing may be created after the kill began stopping.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "racy", "uid-racy");
        store(&t, &p).await;
        t.fake.block_rpc("RunPodSandbox");

        let kubelet = t.kubelet.clone();
        let to_sync = p.clone();
        let sync = tokio::spawn(async move { kubelet.sync_pod(&to_sync).await });
        while count(&t.fake, "RunPodSandbox") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        let target = p.clone();
        let kill_task = tokio::spawn(on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&target, false, Some(1), &mut mutate)
        }));
        let state_of = |t: &TestKubelet| {
            t.kubelet
                .pod_states
                .lock()
                .unwrap()
                .get("uid-racy")
                .cloned()
        };
        while !matches!(state_of(&t), Some(PodWorkerState::TerminatingPod)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !kill_task.is_finished() && count(&t.fake, "StopContainer") == 0,
            "the kill must wait for the in-flight sync: {:?}",
            t.fake.called()
        );

        t.fake.release_rpc("RunPodSandbox");
        sync.await.unwrap().ok();
        kill_task.await.unwrap().expect("kill succeeds");

        let called = t.fake.called();
        let last_create = called.iter().rposition(|c| c == "CreateContainer");
        let first_stop = called.iter().position(|c| c == "StopContainer");
        assert!(
            last_create.is_some() && first_stop.is_some(),
            "the sync created containers and the kill stopped them: {called:?}"
        );
        assert!(
            last_create < first_stop,
            "created after the kill began: {called:?}"
        );
        assert!(t.fake.sandboxes().is_empty(), "{called:?}");
        assert!(
            t.fake
                .containers()
                .iter()
                .all(|(_, st)| *st != kubernetes_rs_cri::v1::ContainerState::ContainerRunning),
            "{:?}",
            t.fake.containers()
        );
        assert!(matches!(state_of(&t), Some(PodWorkerState::TerminatedPod)));
    });
}

#[test]
#[serial_test::serial]
fn a_pod_becoming_terminating_cancels_its_in_flight_sync() {
    // `UpdatePod` calls `cancelFn` when `becameTerminating`
    // (pod_workers.go:991-995): the worker does not finish starting the pod.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "doomed", "uid-doomed");
        store(&t, &p).await;
        t.fake.block_rpc("RunPodSandbox");

        let kubelet = t.kubelet.clone();
        let to_sync = p.clone();
        let sync = tokio::spawn(async move {
            let interrupt = kubelet.grace_periods.interruptible();
            kubelet
                .sync_pod_until_terminating(&to_sync, &interrupt)
                .await
        });
        while count(&t.fake, "RunPodSandbox") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let mut deleted = p.clone();
        deleted.metadata.deletion_timestamp = Some(chrono::Utc::now());
        deleted.metadata.deletion_grace_period_seconds = Some(30);
        kubernetes_rs_kubelet::kubelet::record_pod_update_grace(
            &t.kubelet.pod_states,
            &t.kubelet.grace_periods,
            &deleted,
        );

        let outcome = tokio::time::timeout(Duration::from_secs(5), sync)
            .await
            .expect("the sync is cancelled while RunPodSandbox is still held")
            .unwrap();
        assert!(outcome.is_none(), "{outcome:?}");
        assert_eq!(count(&t.fake, "CreateContainer"), 0);

        // The sync lock is released: the next sync terminates the pod.
        t.fake.release_rpc("RunPodSandbox");
        t.kubelet.sync_pod(&deleted).await.unwrap();
        assert!(matches!(
            t.kubelet.pod_states.lock().unwrap().get("uid-doomed"),
            Some(PodWorkerState::TerminatingPod | PodWorkerState::TerminatedPod)
        ));
    });
}

#[test]
#[serial_test::serial]
fn a_terminal_phase_cancels_the_sync_whatever_the_restart_policy() {
    // `UpdatePod` takes any `Failed` or `Succeeded` pod as terminating
    // (pod_workers.go:877-881), `restartPolicy` aside.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "failed", "uid-failed");
        assert_ne!(
            p.spec.as_ref().unwrap().restart_policy.as_deref(),
            Some("Never")
        );
        store(&t, &p).await;
        t.fake.block_rpc("RunPodSandbox");

        let kubelet = t.kubelet.clone();
        let to_sync = p.clone();
        let sync = tokio::spawn(async move {
            let interrupt = kubelet.grace_periods.interruptible();
            kubelet
                .sync_pod_until_terminating(&to_sync, &interrupt)
                .await
        });
        while count(&t.fake, "RunPodSandbox") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let mut failed = p.clone();
        failed.status.get_or_insert_with(Default::default).phase = Some(Phase::Failed);
        kubernetes_rs_kubelet::kubelet::record_pod_update_grace(
            &t.kubelet.pod_states,
            &t.kubelet.grace_periods,
            &failed,
        );

        let outcome = tokio::time::timeout(Duration::from_secs(5), sync)
            .await
            .expect("the sync is cancelled while RunPodSandbox is still held")
            .unwrap();
        assert!(outcome.is_none(), "{outcome:?}");
        t.fake.release_rpc("RunPodSandbox");
    });
}

#[test]
#[serial_test::serial]
fn a_removal_between_the_pod_read_and_the_sync_cancels_it() {
    // `UpdatePod` keeps the pending kill on the pod's status, so a worker
    // that already holds the older pod does not start it.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = pod("default", "gone", "uid-gone");

        let interrupt = t.kubelet.grace_periods.interruptible();
        t.kubelet.grace_periods.request_termination("uid-gone");

        let outcome = t.kubelet.sync_pod_until_terminating(&p, &interrupt).await;
        assert!(outcome.is_none(), "{outcome:?}");
        assert_eq!(count(&t.fake, "RunPodSandbox"), 0);
    });
}

/// Started pod `name`/`uid`, plus a kill target whose spec also lists an
/// init or ephemeral container `extra` that the runtime reports `Running`.
async fn started_pod_with_extra_container(
    t: &TestKubelet,
    name: &str,
    uid: &str,
    field: &str,
    extra: &str,
) -> Pod {
    use kubernetes_rs_kubelet::cri_runtime::translate::labels;
    let p = pod("default", name, uid);
    store(t, &p).await;
    t.kubelet.sync_pod(&p).await.unwrap();
    let mut target: Pod = t
        .storage
        .get(&format!("/registry/pods/default/{name}"))
        .await
        .unwrap();
    let mut spec = serde_json::to_value(target.spec.as_ref().unwrap()).unwrap();
    spec[field] = serde_json::json!([{"name": extra, "image": "busybox"}]);
    target.spec = Some(serde_json::from_value(spec).unwrap());
    t.fake.add_container(
        &format!("{extra}-id"),
        &[(labels::POD_UID, uid), (labels::CONTAINER_NAME, extra)],
        kubernetes_rs_cri::v1::ContainerState::ContainerRunning,
    );
    target
}

async fn kill_expecting_error(t: &TestKubelet, target: Pod) -> String {
    let cb = t
        .kubelet
        .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
    let kill = cb.kill_pod_func.clone();
    on_thread(move || {
        let mut mutate = mark_shutdown;
        kill(&target, false, Some(1), &mut mutate)
    })
    .await
    .expect_err("the kill must fail")
}

#[test]
#[serial_test::serial]
fn init_and_ephemeral_status_retrieval_failures_fail_the_kill() {
    // A runtime error reading init/ephemeral statuses is not "no statuses":
    // it would keep stale `Running` states, so the kill fails, the pod stays
    // `TerminatingPod` and the status is not rewritten.
    for (field, extra, uid) in [
        ("initContainers", "init-x", "uid-init-err"),
        ("ephemeralContainers", "debug-x", "uid-eph-err"),
    ] {
        run(move || async move {
            let t = new_test_kubelet().await;
            let name = format!("err-{extra}");
            let target = started_pod_with_extra_container(&t, &name, uid, field, extra).await;
            t.fake.fail_container_status_for(extra, "status boom");
            let err = kill_expecting_error(&t, target).await;
            assert!(err.contains("status boom"), "{field}: {err}");
            assert!(
                matches!(
                    t.kubelet.pod_states.lock().unwrap().get(uid),
                    Some(PodWorkerState::TerminatingPod)
                ),
                "{field}: must stay TerminatingPod"
            );
            let stored: Pod = t
                .storage
                .get(&format!("/registry/pods/default/{name}"))
                .await
                .unwrap();
            assert_ne!(
                stored.status.as_ref().and_then(|s| s.phase.clone()),
                Some(Phase::Failed),
                "{field}"
            );
        });
    }
}

#[test]
#[serial_test::serial]
fn init_and_ephemeral_containers_still_running_after_the_kill_fail_it() {
    // `detected running containers after a successful KillPod, CRI
    // violation` covers every container group, not just the app containers.
    for (field, extra, uid) in [
        ("initContainers", "init-y", "uid-init-run"),
        ("ephemeralContainers", "debug-y", "uid-eph-run"),
    ] {
        run(move || async move {
            let t = new_test_kubelet().await;
            let name = format!("run-{extra}");
            let target = started_pod_with_extra_container(&t, &name, uid, field, extra).await;
            let err = kill_expecting_error(&t, target).await;
            assert!(err.contains("CRI violation"), "{field}: {err}");
            assert!(err.contains(extra), "{field}: {err}");
            assert!(
                !t.fake.sandboxes().is_empty(),
                "{field}: sandbox stays for the retry"
            );
            assert!(matches!(
                t.kubelet.pod_states.lock().unwrap().get(uid),
                Some(PodWorkerState::TerminatingPod)
            ));
        });
    }
}

/// A pod with the named app containers; `pre_stop` containers carry an exec
/// preStop hook.
fn multi_container_pod(name: &str, uid: &str, containers: &[(&str, bool)]) -> Pod {
    let cs: Vec<_> = containers
        .iter()
        .map(|(n, pre_stop)| {
            let mut c = serde_json::json!({"name": n, "image": "busybox"});
            if *pre_stop {
                c["lifecycle"] =
                    serde_json::json!({"preStop": {"exec": {"command": ["sleep", "1"]}}});
            }
            c
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default", "uid": uid},
        "spec": {"nodeName": "node-test", "containers": cs}
    }))
    .unwrap()
}

async fn started(t: &TestKubelet, p: &Pod) -> Pod {
    store(t, p).await;
    t.kubelet.sync_pod(p).await.unwrap();
    t.storage
        .get(&format!("/registry/pods/default/{}", p.metadata.name))
        .await
        .unwrap()
}

#[test]
#[serial_test::serial]
fn containers_are_stopped_concurrently() {
    // `killContainersWithSyncResult` kills every container at once. With
    // StopContainer held at its gate, a sequential loop would only ever have
    // one call in flight; both must arrive before either is released.
    run(|| async {
        let t = new_test_kubelet().await;
        let live = started(
            &t,
            &multi_container_pod("two", "uid-two", &[("a", false), ("b", false)]),
        )
        .await;
        t.fake.block_rpc("StopContainer");

        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        let kill_task = tokio::spawn(on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&live, false, Some(30), &mut mutate)
        }));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while count(&t.fake, "StopContainer") < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "StopContainer calls are sequential: {:?}",
                t.fake.called()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        t.fake.release_rpc("StopContainer");
        kill_task.await.unwrap().expect("kill succeeds");
        assert!(t.fake.sandboxes().is_empty());
    });
}

#[test]
#[serial_test::serial]
fn a_fast_prestop_hook_barely_reduces_the_stop_grace_period() {
    // executePreStopHook returns whole seconds elapsed: a hook that returns at
    // once leaves the whole grace period for StopContainer.
    run(|| async {
        let t = new_test_kubelet().await;
        let live = started(&t, &multi_container_pod("hook", "uid-hook", &[("a", true)])).await;
        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&live, false, Some(7), &mut mutate)
        })
        .await
        .unwrap();
        assert_eq!(count(&t.fake, "ExecSync"), 1, "{:?}", t.fake.called());
        assert_eq!(t.fake.stop_timeouts(), vec![7], "{:?}", t.fake.called());
    });
}

#[test]
#[serial_test::serial]
fn a_slow_prestop_hook_is_bounded_by_and_consumes_the_grace_period() {
    // The hook never returns: it is cut off at the 3s grace period, nothing
    // is left, so StopContainer gets the 2s minimum
    // (`minimumGracePeriodInSeconds`), not another full 3s.
    run(|| async {
        let t = new_test_kubelet().await;
        let live = started(&t, &multi_container_pod("slow", "uid-slow", &[("a", true)])).await;
        t.fake.block_rpc("ExecSync");
        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        let start = std::time::Instant::now();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&live, false, Some(3), &mut mutate)
        })
        .await
        .unwrap();
        assert!(
            start.elapsed() >= Duration::from_secs(3),
            "hook not bounded by grace"
        );
        assert!(
            start.elapsed() < Duration::from_secs(9),
            "hook not bounded by grace"
        );
        assert_eq!(t.fake.stop_timeouts(), vec![2], "{:?}", t.fake.called());
    });
}

#[test]
#[serial_test::serial]
fn a_container_that_vanishes_before_its_stop_is_not_a_failure() {
    // `killContainer` ignores NotFound from StopContainer.
    run(|| async {
        let t = new_test_kubelet().await;
        let live = started(
            &t,
            &multi_container_pod("gone", "uid-gone", &[("a", false)]),
        )
        .await;
        t.fake.vanish_containers_on_stop();
        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&live, false, Some(1), &mut mutate)
        })
        .await
        .expect("NotFound from StopContainer is success");
        assert!(count(&t.fake, "StopContainer") >= 1);
        assert!(t.fake.sandboxes().is_empty(), "{:?}", t.fake.called());
        assert!(matches!(
            t.kubelet.pod_states.lock().unwrap().get("uid-gone"),
            Some(PodWorkerState::TerminatedPod)
        ));
    });
}

#[test]
#[serial_test::serial]
fn only_running_containers_are_stopped() {
    // `getKubeletContainers(ctx, false)`: an exited container of the pod is
    // not part of the kill (a runtime may reject stopping it).
    run(|| async {
        let t = new_test_kubelet().await;
        let live = started(
            &t,
            &multi_container_pod("mixed", "uid-mixed", &[("a", false)]),
        )
        .await;
        let sandbox_id = t.fake.sandboxes()[0].0.clone();
        t.fake.add_container_in_sandbox(
            "exited-id",
            &sandbox_id,
            &[
                (
                    kubernetes_rs_kubelet::cri_runtime::translate::labels::POD_UID,
                    "uid-mixed",
                ),
                (
                    kubernetes_rs_kubelet::cri_runtime::translate::labels::CONTAINER_NAME,
                    "old",
                ),
            ],
            kubernetes_rs_cri::v1::ContainerState::ContainerExited,
        );
        let cb = t
            .kubelet
            .shutdown_callbacks(tokio::runtime::Handle::current(), Arc::new(NoEvents));
        let kill = cb.kill_pod_func.clone();
        on_thread(move || {
            let mut mutate = mark_shutdown;
            kill(&live, false, Some(5), &mut mutate)
        })
        .await
        .unwrap();
        assert_eq!(
            count(&t.fake, "StopContainer"),
            1,
            "only the running container is stopped: {:?}",
            t.fake.called()
        );
    });
}

/// `registerNode` writes `initialNode()` (kubelet_node_status.go): custom
/// `--node-labels` overwrite the default labels and are added alongside them;
/// `registerWithTaints` land on the registered node.
#[tokio::test]
async fn register_node_applies_node_labels_and_taints() {
    use kubernetes_rs_common::resources::{Node, Taint};
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
        "node-labels".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap()
    .with_node_labels(std::collections::HashMap::from([
        ("kubernetes.io/os".to_string(), "custom-os".to_string()),
        ("node.kubernetes.io/pool".to_string(), "edge".to_string()),
    ]))
    .with_register_with_taints(vec![Taint {
        key: "dedicated".into(),
        value: Some("workloads".into()),
        effect: "NoSchedule".into(),
        time_added: None,
    }])
    // `initialNode` (kubelet_node_status.go:364-366).
    .with_provider_id(Some("homelab://node-labels".into()));
    kubelet.register_node().await.unwrap();

    let node: Node = storage.get("/registry/nodes/node-labels").await.unwrap();
    assert_eq!(
        node.spec.as_ref().unwrap().provider_id.as_deref(),
        Some("homelab://node-labels")
    );
    let labels = node.metadata.labels.unwrap();
    assert_eq!(labels["kubernetes.io/os"], "custom-os"); // overwrote default
    assert_eq!(labels["node.kubernetes.io/pool"], "edge"); // added
    assert!(labels.contains_key("kubernetes.io/hostname")); // default kept
    let taints = node.spec.unwrap().taints.unwrap_or_default();
    assert!(taints.iter().any(|t| t.key == "dedicated"));
}

/// `initialNode` (kubelet_node_status.go:323-333): with an external cloud
/// provider the `registerWithTaints` taints are kept and the
/// `node.cloudprovider.kubernetes.io/uninitialized` taint is appended after
/// them; custom labels, default labels and the taints all survive `register_node`.
#[tokio::test]
async fn register_node_appends_external_cloud_taint_after_register_with_taints() {
    use kubernetes_rs_common::resources::{Node, Taint};
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new_with_eviction(
        "node-cloud".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
        dir.path().to_path_buf(),
        kubernetes_rs_kubelet::eviction::EvictionManager::new(),
        10250,
        Vec::new(),
        Vec::new(),
        true, // --cloud-provider=external
        kubernetes_rs_kubelet::kubelet::service_account_token_manager(&Default::default()).unwrap(),
    )
    .await
    .unwrap()
    .with_node_labels(std::collections::HashMap::from([(
        "node.kubernetes.io/pool".to_string(),
        "edge".to_string(),
    )]))
    .with_register_with_taints(vec![Taint {
        key: "dedicated".into(),
        value: Some("workloads".into()),
        effect: "NoSchedule".into(),
        time_added: None,
    }]);
    kubelet.register_node().await.unwrap();

    let node: Node = storage.get("/registry/nodes/node-cloud").await.unwrap();
    let taints = node.spec.unwrap().taints.unwrap();
    let keys: Vec<&str> = taints.iter().map(|t| t.key.as_str()).collect();
    assert_eq!(
        keys,
        [
            "dedicated",
            "node.cloudprovider.kubernetes.io/uninitialized"
        ]
    );
    let labels = node.metadata.labels.unwrap();
    assert_eq!(labels["node.kubernetes.io/pool"], "edge");
    assert!(labels.contains_key("kubernetes.io/hostname"));
}

/// `evictContainers` and `evictSandboxes` ask `ShouldPodContentBeRemoved`, not
/// whether the pod object still exists (kuberuntime_gc.go:236-244, :312-323):
/// an evicted pod that is terminated keeps no dead container and no sandbox.
#[test]
#[serial_test::serial]
fn container_gc_removes_the_content_of_a_terminated_evicted_pod() {
    run(|| async {
        let t = new_test_kubelet().await;
        let mut p = pod("default", "web-0", "uid-evicted");
        p.status = Some(
            serde_json::from_value(serde_json::json!({"phase": "Failed", "reason": "Evicted"}))
                .unwrap(),
        );
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();

        t.fake.add_pod_sandbox(v1::PodSandbox {
            id: "sb-evicted".to_string(),
            state: v1::PodSandboxState::SandboxNotready as i32,
            metadata: Some(v1::PodSandboxMetadata {
                uid: "uid-evicted".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        t.fake.add_container_created_at(
            "c-evicted",
            "sb-evicted",
            &[
                ("io.kubernetes.pod.uid", "uid-evicted"),
                ("io.kubernetes.container.name", "app"),
            ],
            v1::ContainerState::ContainerExited,
            1,
        );

        // Not all sources ready: no evict unit is removed whole (:236-244).
        t.kubelet.container_gc().await;
        assert_eq!(t.fake.containers().len(), 1);

        t.kubelet.set_pods_synced_for_test();
        t.kubelet.container_gc().await;

        assert!(t.fake.containers().is_empty(), "{:?}", t.fake.containers());
        assert!(t.fake.sandboxes().is_empty(), "{:?}", t.fake.sandboxes());
    });
}

/// `DeleteAllUnusedContainers` GCs with `evictNonDeletedPods`
/// (container_gc.go:85-88): a terminated pod that is still configured keeps a
/// dead container for the periodic pass, but not under disk pressure. Its
/// stored container status stays terminated (`convertToAPIContainerStatuses`
/// keeps the old terminated status of a container the runtime has forgotten).
#[test]
#[serial_test::serial]
fn disk_pressure_gc_removes_the_containers_of_a_terminated_pod() {
    run(|| async {
        let t = new_test_kubelet().await;
        let mut p = pod("default", "job-0", "uid-done");
        p.spec.as_mut().unwrap().restart_policy = Some("Never".to_string());
        p.status = Some(
            serde_json::from_value(serde_json::json!({
                "phase": "Succeeded",
                "containerStatuses": [{
                    "name": "app", "image": "img", "imageID": "", "ready": false,
                    "restartCount": 0,
                    "state": {"terminated": {"exitCode": 0, "reason": "Completed"}}
                }]
            }))
            .unwrap(),
        );
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();

        t.fake.add_pod_sandbox(v1::PodSandbox {
            id: "sb-done".to_string(),
            state: v1::PodSandboxState::SandboxNotready as i32,
            metadata: Some(v1::PodSandboxMetadata {
                uid: "uid-done".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        t.fake.add_container_created_at(
            "c-done",
            "sb-done",
            &[
                ("io.kubernetes.pod.uid", "uid-done"),
                ("io.kubernetes.container.name", "app"),
            ],
            v1::ContainerState::ContainerExited,
            1,
        );
        t.kubelet.set_pods_synced_for_test();

        t.kubelet.container_gc().await;
        assert_eq!(t.fake.containers().len(), 1);
        assert_eq!(t.fake.sandboxes().len(), 1);

        t.kubelet.delete_all_unused_containers().await;
        assert!(t.fake.containers().is_empty(), "{:?}", t.fake.containers());
        assert!(t.fake.sandboxes().is_empty(), "{:?}", t.fake.sandboxes());

        // The next resyncs publish the terminal status again.
        for _ in 0..2 {
            let stored: Pod = t.storage.get("/registry/pods/default/job-0").await.unwrap();
            t.kubelet.sync_pod(&stored).await.unwrap();
        }
        let stored: Pod = t.storage.get("/registry/pods/default/job-0").await.unwrap();
        let cs = stored.status.unwrap().container_statuses.unwrap();
        let state = cs[0].state.as_ref().unwrap();
        assert_eq!(
            state.terminated.as_ref().map(|t| t.exit_code),
            Some(0),
            "{state:?}"
        );
    });
}

/// A pod removed from storage that the kubelet knew is killed with
/// `calculateEffectiveGracePeriod` (pod_workers.go:1001), so
/// `deletionGracePeriodSeconds` wins over the spec; cases from
/// `Test_calculateEffectiveGracePeriod`. The CRI stop never goes below
/// `minimumGracePeriodInSeconds` (2).
#[test]
#[serial_test::serial]
fn removed_pod_is_killed_with_its_effective_grace_period() {
    run(|| async {
        for (spec_grace, deletion_grace, want) in [
            (Some(30), None, 30),
            (Some(30), Some(5), 5),
            (Some(30), Some(0), 2),
            (None, None, 2),
        ] {
            let t = new_test_kubelet().await;
            let mut p = pod("default", "web-0", "uid-removed");
            p.spec.as_mut().unwrap().termination_grace_period_seconds = spec_grace;
            store(&t, &p).await;
            t.kubelet.sync_pod(&p).await.unwrap();
            t.storage
                .delete("/registry/pods/default/web-0")
                .await
                .unwrap();
            p.metadata.deletion_grace_period_seconds = deletion_grace;
            t.kubelet
                .recently_deleted
                .lock()
                .unwrap()
                .insert("default/web-0".into(), Some(p));

            t.kubelet
                .cleanup_orphaned_containers(&[], &[])
                .await
                .unwrap();

            assert_eq!(
                t.fake.stop_timeouts(),
                [want],
                "spec {spec_grace:?} deletion {deletion_grace:?}"
            );
        }
    })
}

/// Events the kubelet wrote with this reason, as (type, message, involved kind).
async fn events_with_reason(t: &TestKubelet, reason: &str) -> Vec<(String, String, String)> {
    // The recorder queues: let its sink write.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let events: Vec<kubernetes_rs_common::resources::Event> =
        t.storage.list("/registry/events/").await.unwrap();
    events
        .into_iter()
        .filter(|e| e.reason == reason)
        .map(|e| {
            (
                format!("{:?}", e.event_type),
                e.message,
                e.involved_object.kind.unwrap_or_default(),
            )
        })
        .collect()
}

fn warning(message: &str, kind: &str) -> (String, String, String) {
    (
        format!("{:?}", kubernetes_rs_common::resources::EventType::Warning),
        message.to_string(),
        kind.to_string(),
    )
}

fn normal(message: &str, kind: &str) -> (String, String, String) {
    (
        format!("{:?}", kubernetes_rs_common::resources::EventType::Normal),
        message.to_string(),
        kind.to_string(),
    )
}

#[test]
#[serial_test::serial]
fn a_failing_pre_stop_hook_records_an_event() {
    // `executePreStopHook` (kuberuntime_container.go:771-778): a fixed message,
    // so a hook's output cannot leak Secret data into events.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = multi_container_pod("hooked", "uid-prestop", &[("app", true)]);
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        t.fake.set_exec_exit_code("sleep", 1);

        t.kubelet.runtime.stop_pod_for(&p, 30).await.unwrap();

        // The event is queued: the stop does not wait for it.
        let mut events = Vec::new();
        for _ in 0..100 {
            events = events_with_reason(&t, "FailedPreStopHook").await;
            if !events.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(events, vec![warning("PreStopHook failed", "Pod")]);
    });
}

#[test]
#[serial_test::serial]
fn a_pre_stop_hook_failing_after_the_grace_period_records_an_event() {
    // The hook goroutine outlives the grace wait (kuberuntime_container.go:
    // 768-789): the stop does not wait for it, its failure is still recorded.
    run(|| async {
        let t = new_test_kubelet().await;
        let p = multi_container_pod("slow-hook", "uid-prestop-late", &[("app", true)]);
        store(&t, &p).await;
        t.kubelet.sync_pod(&p).await.unwrap();
        t.fake.set_exec_exit_code("sleep", 1);
        t.fake.block_rpc("ExecSync");

        t.kubelet.runtime.stop_pod_for(&p, 1).await.unwrap();
        assert!(events_with_reason(&t, "FailedPreStopHook").await.is_empty());

        t.fake.release_rpc("ExecSync");
        let mut events = Vec::new();
        for _ in 0..100 {
            events = events_with_reason(&t, "FailedPreStopHook").await;
            if !events.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(events, vec![warning("PreStopHook failed", "Pod")]);
    });
}

#[test]
#[serial_test::serial]
fn a_failing_container_gc_records_an_event() {
    // `StartGarbageCollection` (kubelet.go:1629-1631).
    run(|| async {
        let t = new_test_kubelet().await;
        t.fake.fail_list_containers("list boom");

        t.kubelet.container_gc().await;

        let events = events_with_reason(&t, "ContainerGCFailed").await;
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(events[0].1.contains("list boom"), "{events:?}");
        assert_eq!(events[0].2, "Node");
    });
}

#[test]
#[serial_test::serial]
fn a_change_of_node_schedulability_records_an_event() {
    // `recordNodeSchedulableEvent` (kubelet_node_status.go:649-662): only a
    // change is recorded, starting from schedulable.
    run(|| async {
        let t = new_test_kubelet().await;
        let key = "/registry/nodes/node-test";
        let node = kubernetes_rs_common::resources::Node::new("node-test");
        t.storage.create(key, &node).await.unwrap();
        t.kubelet.update_node_status().await.unwrap();
        assert!(events_with_reason(&t, "NodeSchedulable").await.is_empty());

        for unschedulable in [true, false] {
            let mut node: kubernetes_rs_common::resources::Node = t.storage.get(key).await.unwrap();
            node.spec.get_or_insert_with(Default::default).unschedulable = Some(unschedulable);
            t.storage.update(key, &node).await.unwrap();
            t.kubelet.update_node_status().await.unwrap();
        }

        assert_eq!(
            events_with_reason(&t, "NodeNotSchedulable").await,
            vec![normal(
                "Node node-test status is now: NodeNotSchedulable",
                "Node"
            )]
        );
        assert_eq!(
            events_with_reason(&t, "NodeSchedulable").await,
            vec![normal(
                "Node node-test status is now: NodeSchedulable",
                "Node"
            )]
        );
    });
}

#[test]
#[serial_test::serial]
fn the_birth_cry_records_a_starting_event() {
    // `BirthCry` (kubelet.go:3165-3168).
    run(|| async {
        let t = new_test_kubelet().await;

        t.kubelet.birth_cry().await;

        assert_eq!(
            events_with_reason(&t, "Starting").await,
            vec![normal("Starting kubelet.", "Node")]
        );
    });
}

/// `cgroupVersionCheck` (kubelet_linux.go:33-53).
#[test]
#[serial_test::serial]
fn cgroup_version_check_warns_on_v1_and_on_v2_without_cpu_stat() {
    run(|| async {
        let t = new_test_kubelet().await;
        let root = tempfile::tempdir().unwrap();

        let err = t.kubelet.cgroup_version_check(true, root.path()).await;
        assert!(err.unwrap_err().contains("root `cpu.stat`"));
        assert!(events_with_reason(&t, "CgroupV1").await.is_empty());

        std::fs::write(root.path().join("cpu.stat"), "").unwrap();
        assert!(t
            .kubelet
            .cgroup_version_check(true, root.path())
            .await
            .is_ok());

        // `ENOTDIR` is a stat error, not a missing file.
        let file = root.path().join("cpu.stat");
        assert!(t.kubelet.cgroup_version_check(true, &file).await.is_ok());

        let err = t.kubelet.cgroup_version_check(false, root.path()).await;
        assert!(err.unwrap_err().starts_with("cgroup v1 detected."));
        assert_eq!(events_with_reason(&t, "CgroupV1").await.len(), 1);
    });
}
