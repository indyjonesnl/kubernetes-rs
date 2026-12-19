//! Mirrors the [FeatureGate:SidecarContainers] "Probing restartable init
//! container" specs of test/e2e/common/node/container_probe.go (release-1.35),
//! driven through the real `CriContainerRuntime::check_liveness` /
//! `apply_readiness` against an in-process fake CRI.
//!
//! Upstream behaviour under test: `pkg/kubelet/prober/worker.go` `doProbe`
//! (initialDelaySeconds applies to every probe type; liveness/readiness are
//! disabled until the startup probe has succeeded; a probe-triggered kill uses
//! the probe's terminationGracePeriodSeconds) and
//! `prober_manager.go` `UpdatePodStatus` (not started => not ready).

use kubernetes_rs_common::resources::pod::Probe;
use kubernetes_rs_common::resources::{Container, ContainerStatus, Pod, PodSpec};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1::ContainerState;
use kubernetes_rs_kubelet::cri_runtime::translate::labels;
use kubernetes_rs_kubelet::cri_runtime::CriContainerRuntime;

const SIDECAR_ID: &str = "sidecar-1";

fn probe_json(v: serde_json::Value) -> Probe {
    serde_json::from_value(v).unwrap()
}

fn exec_probe(cmd: &[&str]) -> Probe {
    probe_json(serde_json::json!({ "exec": { "command": cmd } }))
}

/// `exec_probe` plus extra Probe fields (camelCase JSON).
fn exec_probe_with(cmd: &[&str], extra: serde_json::Value) -> Probe {
    let mut v = serde_json::json!({ "exec": { "command": cmd } });
    v.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    probe_json(v)
}

/// `startupSidecarPodSpec` (container_probe.go): restartable init container
/// "sidecar" plus app container "main".
fn sidecar_pod(startup: Option<Probe>, readiness: Option<Probe>, liveness: Option<Probe>) -> Pod {
    let mut pod = Pod::new("startup-sidecar", Default::default());
    pod.metadata.namespace = Some("default".into());
    pod.metadata.uid = "uid-1".into();
    pod.spec = Some(PodSpec {
        init_containers: Some(vec![Container {
            name: "sidecar".into(),
            image: "busybox".into(),
            restart_policy: Some("Always".into()),
            startup_probe: startup,
            readiness_probe: readiness,
            liveness_probe: liveness,
            ..Default::default()
        }]),
        containers: vec![Container {
            name: "main".into(),
            image: "agnhost".into(),
            ..Default::default()
        }],
        termination_grace_period_seconds: Some(500),
        ..Default::default()
    });
    pod
}

fn now_nanos() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

async fn runtime_with_sidecar(age_secs: i64) -> (FakeCri, CriContainerRuntime, tempfile::TempDir) {
    let fake = FakeCri::new();
    fake.add_container(
        SIDECAR_ID,
        &[
            (labels::POD_UID, "uid-1"),
            (labels::CONTAINER_NAME, "sidecar"),
        ],
        ContainerState::ContainerRunning,
    );
    fake.set_container_started_at(SIDECAR_ID, now_nanos() - age_secs * 1_000_000_000);
    let tmp = tempfile::tempdir().unwrap();
    let sock = tmp.path().join("fake-cri.sock");
    fake.serve(&sock);
    let rt = CriContainerRuntime::connect(&sock, tmp.path().to_str().unwrap())
        .await
        .unwrap();
    (fake, rt, tmp)
}

fn sidecar_state(fake: &FakeCri) -> ContainerState {
    fake.containers()
        .into_iter()
        .find(|(id, _)| id == SIDECAR_ID)
        .unwrap()
        .1
}

/// "should override timeoutGracePeriodSeconds when StartupProbe field is set"
/// (container_probe.go:1215). The sidecar's startup probe (`cat /tmp/startup`,
/// initialDelaySeconds 10, failureThreshold 1, terminationGracePeriodSeconds 5)
/// must NOT run, let alone kill the container, during its initial delay; once
/// the delay has elapsed the failing probe kills the sidecar with the PROBE's
/// grace (5), not the pod's (500) and not 0.
#[tokio::test]
async fn sidecar_startup_probe_honors_initial_delay_and_probe_grace() {
    let startup = exec_probe_with(
        &["/bin/cat", "/tmp/startup"],
        serde_json::json!({"initialDelaySeconds": 10, "failureThreshold": 1, "terminationGracePeriodSeconds": 5}),
    );
    let pod = sidecar_pod(Some(startup), None, None);

    // Container started 1s ago: still inside the 10s initial delay.
    let (fake, rt, _tmp) = runtime_with_sidecar(1).await;
    fake.set_exec_exit_code("/tmp/startup", 1);
    assert_eq!(rt.check_liveness(&pod).await.unwrap(), None);
    assert!(
        !fake.called().contains(&"ExecSync".to_string()),
        "startup probe must not run during initialDelaySeconds (worker.go doProbe)"
    );
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerRunning);
    assert!(fake.stop_timeouts().is_empty());

    // Container started 11s ago: the probe runs, fails (threshold 1), kill.
    let (fake, rt, _tmp) = runtime_with_sidecar(11).await;
    fake.set_exec_exit_code("/tmp/startup", 1);
    rt.check_liveness(&pod).await.unwrap();
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerExited);
    assert_eq!(
        fake.stop_timeouts(),
        vec![5],
        "killed with the startup probe's terminationGracePeriodSeconds"
    );
}

/// "should be restarted startup probe fails" (container_probe.go:1043): a
/// failing startup probe (failureThreshold 3) restarts the sidecar only after
/// three consecutive failures, even though liveness (`/bin/true`) would pass.
#[tokio::test]
async fn sidecar_restarted_when_startup_probe_fails() {
    let startup = exec_probe_with(
        &["/bin/false"],
        serde_json::json!({"periodSeconds": 1, "failureThreshold": 3}),
    );
    let liveness = exec_probe(&["/bin/true"]);
    let pod = sidecar_pod(Some(startup), None, Some(liveness));
    let (fake, rt, _tmp) = runtime_with_sidecar(60).await;
    fake.set_exec_exit_code("/bin/false", 1);

    for _ in 0..2 {
        rt.check_liveness(&pod).await.unwrap();
        assert_eq!(sidecar_state(&fake), ContainerState::ContainerRunning);
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    }
    rt.check_liveness(&pod).await.unwrap();
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerExited);
}

/// "should be restarted by liveness probe after startup probe enables it"
/// (container_probe.go:1101): startup `cat /tmp/startup` succeeds, then the
/// always-failing liveness probe (`/bin/false`, failureThreshold 1) restarts
/// the sidecar. Liveness must not fire in the same cycle the startup probe
/// first succeeds, and must fire once it is enabled.
#[tokio::test]
async fn sidecar_restarted_by_liveness_after_startup_enables_it() {
    let startup = exec_probe(&["cat", "/tmp/startup"]);
    let liveness = exec_probe_with(
        &["/bin/false"],
        serde_json::json!({"initialDelaySeconds": 15, "failureThreshold": 1}),
    );
    let pod = sidecar_pod(Some(startup), None, Some(liveness));
    let (fake, rt, _tmp) = runtime_with_sidecar(20).await;
    fake.set_exec_exit_code("/bin/false", 1);

    rt.check_liveness(&pod).await.unwrap(); // startup passes, liveness enabled
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerRunning);
    rt.check_liveness(&pod).await.unwrap(); // liveness runs and fails
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerExited);
}

/// "should be ready immediately after startupProbe succeeds"
/// (container_probe.go:1132): a sidecar with startup + readiness probes is
/// neither started nor ready until the startup probe passes, and is ready
/// (readiness passes) in the very next status evaluation after that.
#[tokio::test]
async fn sidecar_not_started_or_ready_until_startup_probe_succeeds() {
    let startup = exec_probe_with(
        &["/bin/cat", "/tmp/startup"],
        serde_json::json!({"periodSeconds": 1, "failureThreshold": 120}),
    );
    let readiness = exec_probe(&["/bin/cat", "/tmp/health"]);
    let pod = sidecar_pod(Some(startup), Some(readiness), None);
    let (fake, rt, _tmp) = runtime_with_sidecar(5).await;
    fake.set_exec_exit_code("/tmp/startup", 1);

    let status = || -> ContainerStatus {
        serde_json::from_value(
            serde_json::json!({"name": "sidecar", "ready": true, "started": true}),
        )
        .unwrap()
    };

    let exec_calls = || fake.called().iter().filter(|c| *c == "ExecSync").count();

    rt.check_liveness(&pod).await.unwrap(); // startup probe fails
    let mut st = [status()];
    rt.apply_readiness(&pod, &mut st).await;
    assert_eq!(st[0].started, Some(false));
    assert!(!st[0].ready, "readiness must wait for the startup probe");
    assert_eq!(exec_calls(), 1, "only the startup probe ran");

    // /tmp/startup now exists: the startup probe passes on its next period.
    fake.set_exec_exit_code("/tmp/startup", 0);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    rt.check_liveness(&pod).await.unwrap();
    let mut st = [status()];
    rt.apply_readiness(&pod, &mut st).await;
    assert_eq!(st[0].started, Some(true));
    assert!(st[0].ready, "ready as soon as startup has succeeded");
    assert_eq!(exec_calls(), 3, "startup probe + first readiness probe");

    // Startup probing stops once it has succeeded (doProbe: Started => skip).
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    rt.check_liveness(&pod).await.unwrap();
    assert_eq!(exec_calls(), 3);
}
