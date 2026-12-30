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
use kubernetes_rs_common::resources::{Container, ContainerStatus, Event, Pod, PodSpec, PodStatus};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1::ContainerState;
use kubernetes_rs_kubelet::cri_runtime::translate::labels;
use kubernetes_rs_kubelet::cri_runtime::{CriContainerRuntime, ProbedPod};
use kubernetes_rs_storage::{Storage, StorageBackend};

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

/// The kubelet's status publication: the probers run against the containers it
/// names.
async fn publish(rt: &CriContainerRuntime, pod: &mut Pod) {
    let mut statuses = rt.get_init_container_statuses(pod).await.unwrap();
    // The fake's `add_container` stores no CRI metadata to name it by.
    statuses[0].name = "sidecar".into();
    // `AddPod`, then `UpdatePodStatus` as every published status gets it.
    rt.add_probe_workers(pod);
    rt.apply_readiness_results(pod, &mut statuses);
    pod.status = Some(PodStatus {
        init_container_statuses: Some(statuses),
        ..Default::default()
    });
}

/// A runtime running the sidecar, with its status published into `pod`.
async fn runtime_with_sidecar(
    pod: &mut Pod,
    age_secs: i64,
) -> (FakeCri, CriContainerRuntime, tempfile::TempDir) {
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
    publish(&rt, pod).await;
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
    let mut pod = sidecar_pod(Some(startup), None, None);

    // Container started 1s ago: still inside the 10s initial delay.
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 1).await;
    fake.set_exec_exit_code("/tmp/startup", 1);
    assert!(rt.check_liveness(&pod).await.unwrap().is_empty());
    assert!(
        !fake.called().contains(&"ExecSync".to_string()),
        "startup probe must not run during initialDelaySeconds (worker.go doProbe)"
    );
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerRunning);
    assert!(fake.stop_timeouts().is_empty());

    // Container started 11s ago: the probe runs, fails (threshold 1), kill.
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 11).await;
    fake.set_exec_exit_code("/tmp/startup", 1);
    rt.check_liveness(&pod).await.unwrap();
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerExited);
    assert_eq!(
        fake.stop_timeouts(),
        vec![5],
        "killed with the startup probe's terminationGracePeriodSeconds"
    );
}

/// `killContainer` records `Killing` with the message of
/// `computeInitContainerActions` (kuberuntime_container.go:1141).
#[tokio::test]
async fn probe_kill_of_a_sidecar_records_killing() {
    let startup = exec_probe_with(&["/bin/false"], serde_json::json!({"failureThreshold": 1}));
    let mut pod = sidecar_pod(Some(startup), None, None);
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    fake.set_exec_exit_code("/bin/false", 1);
    let storage = std::sync::Arc::new(StorageBackend::new_memory());
    let rt = rt.with_event_recorder(storage.clone());

    rt.check_liveness(&pod).await.unwrap();

    // Recording does not block the kill, so wait for the event.
    let mut killing: Vec<String> = Vec::new();
    for _ in 0..100 {
        // The recorder queues: let its sink write.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
        killing = events
            .into_iter()
            .filter(|e| e.reason == "Killing")
            .map(|e| e.message)
            .collect();
        if !killing.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(killing, ["Init container sidecar failed startup probe"]);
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
    let mut pod = sidecar_pod(Some(startup), None, Some(liveness));
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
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
    let mut pod = sidecar_pod(Some(startup), None, Some(liveness));
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 20).await;
    fake.set_exec_exit_code("/bin/false", 1);

    rt.check_liveness(&pod).await.unwrap(); // startup passes
    assert_eq!(sidecar_state(&fake), ContainerState::ContainerRunning);
    publish(&rt, &mut pod).await; // `Started`, which enables liveness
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
    let mut pod = sidecar_pod(Some(startup), Some(readiness), None);
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 5).await;
    fake.set_exec_exit_code("/tmp/startup", 1);

    let status = || sidecar_status(true);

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
    publish(&rt, &mut pod).await; // `Started`, which enables readiness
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

fn sidecar_status(ready: bool) -> ContainerStatus {
    serde_json::from_value(serde_json::json!({
        "name": "sidecar",
        "ready": ready,
        "started": false,
        "containerID": format!("containerd://{SIDECAR_ID}"),
        "state": {"running": {}},
    }))
    .unwrap()
}

fn calls(fake: &FakeCri, rpc: &str) -> usize {
    fake.called().iter().filter(|c| *c == rpc).count()
}

/// `UpdatePodStatus` (prober_manager.go): once the startup probe has
/// succeeded, a container without a readiness probe is ready
/// (`ready = !exists`), whatever the incoming status said.
#[tokio::test]
async fn startup_only_sidecar_is_ready_once_started() {
    let mut pod = sidecar_pod(Some(exec_probe(&["cat", "/tmp/startup"])), None, None);
    let (_fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 5).await;

    rt.check_liveness(&pod).await.unwrap();
    let mut st = [sidecar_status(false)];
    rt.apply_readiness(&pod, &mut st).await;
    assert_eq!(st[0].started, Some(true));
    assert!(st[0].ready);
}

/// `doProbe`: "Prober error, throw away the result", after
/// `runProbeWithRetries` has tried three times. A timeout reported by the
/// runtime is no error but a failure (`ErrCommandTimedOut`, exec.go).
#[tokio::test]
async fn readiness_prober_error_is_discarded_but_timeout_fails() {
    let readiness = exec_probe_with(
        &["/bin/cat", "/tmp/health"],
        serde_json::json!({"periodSeconds": 1, "failureThreshold": 1}),
    );
    let mut pod = sidecar_pod(None, Some(readiness), None);
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 5).await;

    let mut st = [sidecar_status(false)];
    rt.apply_readiness(&pod, &mut st).await;
    assert!(st[0].ready);

    fake.fail_exec("/tmp/health", tonic::Code::Unavailable);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let mut st = [sidecar_status(false)];
    rt.apply_readiness(&pod, &mut st).await;
    assert!(st[0].ready, "a prober error must not change readiness");
    assert_eq!(calls(&fake, "ExecSync"), 1 + 3);

    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 5).await;
    let mut st = [sidecar_status(false)];
    rt.apply_readiness(&pod, &mut st).await;
    assert!(st[0].ready);
    fake.fail_exec("/tmp/health", tonic::Code::DeadlineExceeded);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let mut st = [sidecar_status(false)];
    rt.apply_readiness(&pod, &mut st).await;
    assert!(!st[0].ready, "an exec timeout is a probe failure");
    assert_eq!(calls(&fake, "ExecSync"), 2, "a failure is not retried");
}

/// `doProbe` `onHold`: a startup or liveness probe that reached its failure
/// threshold is not run again for that container id, while the kill stays
/// wanted (`computePodActions` reads the stored `Failure`) so a failed stop is
/// retried.
#[tokio::test]
async fn failed_startup_or_liveness_probe_is_on_hold_until_new_container() {
    for startup in [true, false] {
        let probe = exec_probe_with(
            &["/bin/false"],
            serde_json::json!({"periodSeconds": 1, "failureThreshold": 1}),
        );
        let mut pod = if startup {
            sidecar_pod(Some(probe), None, None)
        } else {
            sidecar_pod(None, None, Some(probe))
        };
        let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
        fake.set_exec_exit_code("/bin/false", 1);
        fake.fail_stop_container("stop is stuck");

        rt.check_liveness(&pod).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        rt.check_liveness(&pod).await.unwrap();
        assert_eq!(calls(&fake, "ExecSync"), 1, "startup={startup}");
        assert_eq!(calls(&fake, "StopContainer"), 2, "startup={startup}");
    }
}

/// `doProbe` probes the container id of the published status with the command
/// expanded from the container's env (`ExpandContainerCommandOnlyStatic`), not
/// a newer instance the status does not name yet; `computePodActions` then
/// leaves that newer instance alone.
#[tokio::test]
async fn probes_follow_the_published_status_not_the_newest_container() {
    let probe = exec_probe_with(
        &["/bin/cat", "$(HEALTH_FILE)"],
        serde_json::json!({"failureThreshold": 1}),
    );
    for startup in [true, false] {
        let mut pod = if startup {
            sidecar_pod(Some(probe.clone()), None, None)
        } else {
            sidecar_pod(None, None, Some(probe.clone()))
        };
        let spec = pod.spec.as_mut().unwrap();
        spec.init_containers.as_mut().unwrap()[0].env = Some(
            serde_json::from_value(
                serde_json::json!([{"name": "HEALTH_FILE", "value": "/tmp/health"}]),
            )
            .unwrap(),
        );
        let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
        fake.set_exec_exit_code("/tmp/health", 1);
        fake.add_container(
            "sidecar-2",
            &[
                (labels::POD_UID, "uid-1"),
                (labels::CONTAINER_NAME, "sidecar"),
            ],
            ContainerState::ContainerRunning,
        );
        fake.set_created_at("sidecar-2", now_nanos());

        rt.check_liveness(&pod).await.unwrap();

        assert_eq!(
            fake.exec_calls(),
            vec![(SIDECAR_ID.to_string(), "/bin/cat /tmp/health".to_string())],
            "startup={startup}"
        );
        assert_eq!(calls(&fake, "StopContainer"), 0, "startup={startup}");
    }
}

/// Without a published container id the worker waits (`doProbe`).
#[tokio::test]
async fn unpublished_container_is_not_probed() {
    let mut pod = sidecar_pod(None, None, Some(exec_probe(&["/bin/true"])));
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    pod.status = None;
    rt.check_liveness(&pod).await.unwrap();
    assert_eq!(calls(&fake, "ExecSync"), 0);
}

/// A `ListContainers` error is not an absent container: a pending kill reports
/// it, and the stored readiness result stands.
#[tokio::test]
async fn list_containers_error_is_not_a_missing_container() {
    let readiness = exec_probe(&["/bin/cat", "/tmp/health"]);
    let liveness = exec_probe_with(&["/bin/false"], serde_json::json!({"failureThreshold": 1}));
    let mut pod = sidecar_pod(None, Some(readiness), Some(liveness));
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    fake.set_exec_exit_code("/bin/false", 1);

    let mut st = [sidecar_status(false)];
    rt.apply_readiness(&pod, &mut st).await;
    assert!(st[0].ready);

    fake.fail_list_containers("runtime unavailable");
    assert!(rt.check_liveness(&pod).await.is_err());
    let mut st = [sidecar_status(false)];
    rt.apply_readiness(&pod, &mut st).await;
    assert!(st[0].ready, "the stored readiness result stands");
}

/// `net.JoinHostPort` (tcp.go, request.go) and `newProbeRequest`'s default
/// headers: an IPv6 host is dialed, and `Accept`/`User-Agent` are sent.
#[tokio::test]
async fn network_probes_reach_an_ipv6_host_with_default_headers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("[::1]:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = requests.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0_u8; 1024];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            if n > 0 {
                seen.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..n]).to_lowercase());
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        }
    });

    let mut pod = sidecar_pod(None, None, None);
    let (_fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    let container = pod.spec.as_ref().unwrap().containers[0].clone();
    for action in ["tcpSocket", "httpGet"] {
        let probe = probe_json(serde_json::json!({ action: { "host": "::1", "port": port } }));
        assert!(
            rt.probe_container(&pod, &container, "", &probe)
                .await
                .unwrap(),
            "{action}"
        );
    }
    // An empty `Accept` override removes the header (`newProbeRequest`).
    let probe = probe_json(serde_json::json!({
        "httpGet": {
            "host": "::1",
            "port": port,
            "httpHeaders": [{"name": "Accept", "value": ""}],
        }
    }));
    let sent = requests.lock().unwrap().len();
    assert!(rt
        .probe_container(&pod, &container, "", &probe)
        .await
        .unwrap());
    let last = requests.lock().unwrap()[sent..].join("");
    assert!(!last.contains("accept:"), "{last}");

    let requests = requests.lock().unwrap().join("");
    assert!(requests.contains("accept: */*\r\n"), "{requests}");
    assert!(
        requests.contains("user-agent: kube-probe/1.35\r\n"),
        "{requests}"
    );
}

/// `probeKey{podUID, containerName, probeType}` (prober_manager.go): same-named
/// pods in two namespaces do not share probe state, and `CleanupPods` drops
/// only the state of pods that are gone.
#[tokio::test]
async fn probe_state_is_keyed_by_pod_uid() {
    let startup = exec_probe(&["/bin/true"]);
    let mut first = sidecar_pod(Some(startup.clone()), None, None);
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut first, 60).await;
    fake.add_container(
        "sidecar-2",
        &[
            (labels::POD_UID, "uid-2"),
            (labels::CONTAINER_NAME, "sidecar"),
        ],
        ContainerState::ContainerRunning,
    );
    let mut second = sidecar_pod(Some(startup), None, None);
    second.metadata.namespace = Some("other".into());
    second.metadata.uid = "uid-2".into();
    publish(&rt, &mut second).await;

    rt.check_liveness(&first).await.unwrap();
    rt.check_liveness(&second).await.unwrap();
    let started = |pod: &Pod| {
        let mut st = pod
            .status
            .as_ref()
            .unwrap()
            .init_container_statuses
            .clone()
            .unwrap();
        let (rt, pod) = (&rt, pod.clone());
        async move {
            rt.apply_readiness(&pod, &mut st).await;
            st[0].started
        }
    };
    assert_eq!(started(&first).await, Some(true));
    assert_eq!(started(&second).await, Some(true));

    rt.retain_probe_states(&std::collections::HashSet::from(["uid-2".to_string()]));
    // The first pod's workers and results are gone: a new worker starts over.
    assert_eq!(started(&first).await, Some(true));
    rt.add_probe_workers(&first);
    assert_eq!(started(&first).await, Some(false));
    assert_eq!(started(&second).await, Some(true));
}

/// `runProbe` passes `status.PodIP` as published; Go dials the local system
/// for the empty host it is while unpublished, never a runtime-reported address.
#[tokio::test]
async fn network_probe_uses_the_published_pod_ip() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut pod = sidecar_pod(None, None, None);
    let (_fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    let container = pod.spec.as_ref().unwrap().containers[0].clone();
    let probe = probe_json(serde_json::json!({ "tcpSocket": { "port": port } }));

    assert!(rt
        .probe_container(&pod, &container, "", &probe)
        .await
        .unwrap());

    pod.status.as_mut().unwrap().pod_ip = Some("127.0.0.2".into());
    assert!(!rt
        .probe_container(&pod, &container, "", &probe)
        .await
        .unwrap());
}

/// `runProbe`: a port that cannot be resolved is a prober error, thrown away by
/// `doProbe`, so it never restarts the container.
#[tokio::test]
async fn unresolvable_probe_port_is_a_prober_error() {
    for action in ["httpGet", "tcpSocket"] {
        let probe = probe_json(serde_json::json!({
            action: { "port": "nope" },
            "failureThreshold": 1,
        }));
        let mut pod = sidecar_pod(None, None, Some(probe));
        let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
        rt.check_liveness(&pod).await.unwrap();
        assert_eq!(calls(&fake, "StopContainer"), 0, "{action}");
    }
}

/// `setTerminationGracePeriod` (kuberuntime_container.go:1415-1433): with no
/// pod grace period the kill gets `minimumGracePeriodInSeconds` (2), and the
/// probe-level override is only read when the pod sets one.
#[tokio::test]
async fn probe_kill_of_a_pod_without_a_grace_period_uses_the_minimum() {
    let liveness = exec_probe_with(
        &["/bin/false"],
        serde_json::json!({"failureThreshold": 1, "terminationGracePeriodSeconds": 7}),
    );
    let mut pod = sidecar_pod(None, None, Some(liveness));
    pod.spec.as_mut().unwrap().termination_grace_period_seconds = None;
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    fake.set_exec_exit_code("/bin/false", 1);

    rt.check_liveness(&pod).await.unwrap();
    assert_eq!(fake.stop_timeouts(), vec![2]);
}

/// A new runtime on the same CRI: the kubelet after a restart, with no probe
/// results.
async fn restarted_kubelet(fake: &FakeCri) -> (CriContainerRuntime, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let sock = tmp.path().join("fake-cri.sock");
    fake.serve(&sock);
    let rt = CriContainerRuntime::connect(&sock, tmp.path().to_str().unwrap())
        .await
        .unwrap();
    (rt, tmp)
}

async fn started_and_ready(rt: &CriContainerRuntime, pod: &Pod) -> (Option<bool>, bool) {
    let st = rt.get_init_container_statuses(pod).await.unwrap();
    (st[0].started, st[0].ready)
}

fn set_pod_ready(pod: &mut Pod, status: &str) {
    pod.status.as_mut().unwrap().conditions = Some(
        serde_json::from_value(serde_json::json!([{"type": "Ready", "status": status}])).unwrap(),
    );
}

/// `UpdatePodStatus` (prober_manager.go) runs on every status the kubelet
/// generates: before the startup probe has a result, a container that has one
/// is neither started nor ready.
#[tokio::test]
async fn generated_status_is_not_started_before_the_startup_probe() {
    let mut pod = sidecar_pod(Some(exec_probe(&["/bin/true"])), None, None);
    let (_fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    assert_eq!(started_and_ready(&rt, &pod).await, (Some(false), false));
    rt.check_liveness(&pod).await.unwrap();
    assert_eq!(started_and_ready(&rt, &pod).await, (Some(true), true));
}

/// `isContainerStarted` / `doProbe`: the published `Started` survives a kubelet
/// restart, so the startup probe does not run again and liveness stays enabled.
#[tokio::test]
async fn published_started_is_kept_across_a_kubelet_restart() {
    let startup = exec_probe_with(
        &["/bin/startup"],
        serde_json::json!({"failureThreshold": 1}),
    );
    let liveness = exec_probe(&["/bin/live"]);
    let mut pod = sidecar_pod(Some(startup), None, Some(liveness));
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    rt.check_liveness(&pod).await.unwrap();
    publish(&rt, &mut pod).await;

    let (rt, _tmp2) = restarted_kubelet(&fake).await;
    fake.set_exec_exit_code("/bin/startup", 1);
    assert_eq!(started_and_ready(&rt, &pod).await, (Some(true), true));
    rt.check_liveness(&pod).await.unwrap();

    assert_eq!(sidecar_state(&fake), ContainerState::ContainerRunning);
    assert_eq!(
        fake.exec_calls(),
        vec![
            (SIDECAR_ID.to_string(), "/bin/startup".to_string()),
            (SIDECAR_ID.to_string(), "/bin/live".to_string()),
        ]
    );
}

/// `setReadyStateOnKubeletRestart` (prober_manager.go): a container that was
/// running before the kubelet stays ready while the pod was Ready and the
/// readiness probe has no result yet.
#[tokio::test]
async fn readiness_is_kept_across_a_kubelet_restart_only_for_a_ready_pod() {
    let readiness = exec_probe(&["/bin/cat", "/tmp/health"]);
    for (age, pod_ready, ready) in [
        (60, "True", true),
        (60, "False", false),
        // Started after the kubelet: not a restart.
        (1, "True", false),
    ] {
        let mut pod = sidecar_pod(None, Some(readiness.clone()), None);
        let (fake, _rt, _tmp) = runtime_with_sidecar(&mut pod, age).await;
        set_pod_ready(&mut pod, pod_ready);
        let (rt, _tmp2) = restarted_kubelet(&fake).await;
        // `AddPod`: without a readiness worker the container counts as ready.
        rt.add_probe_workers(&pod);
        assert_eq!(
            started_and_ready(&rt, &pod).await,
            (Some(true), ready),
            "age={age} pod Ready={pod_ready}"
        );
    }
}

/// `worker.run` (prober/worker.go): the worker probes on its own
/// `periodSeconds` ticker, so a ready sidecar whose probe starts failing turns
/// not ready without another pod sync probing it, and each changed result asks
/// for the pod to be synced (`handleProbeSync`).
#[tokio::test]
async fn readiness_worker_probes_without_a_pod_sync() {
    let readiness = exec_probe_with(
        &["/bin/cat", "/tmp/ready"],
        serde_json::json!({"periodSeconds": 1, "failureThreshold": 1}),
    );
    let mut pod = sidecar_pod(None, Some(readiness), None);
    let (fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 60).await;
    let mut updates = rt.start_probe_workers();
    fake.set_exec_exit_code("/tmp/ready", 0);
    publish(&rt, &mut pod).await;

    wait_for_update(&mut updates).await;
    assert!(published_after_update(&rt, &pod).ready);
    fake.set_exec_exit_code("/tmp/ready", 1);
    wait_for_update(&mut updates).await;
    assert!(!published_after_update(&rt, &pod).ready);
    rt.retain_probe_states(&Default::default());
}

/// A startup success asks for the sync that publishes `Started`.
#[tokio::test]
async fn startup_result_asks_for_a_pod_sync() {
    let startup = exec_probe_with(&["/bin/true"], serde_json::json!({"periodSeconds": 1}));
    let mut pod = sidecar_pod(Some(startup), None, None);
    let (_fake, rt, _tmp) = runtime_with_sidecar(&mut pod, 1).await;
    let mut updates = rt.start_probe_workers();
    publish(&rt, &mut pod).await;

    wait_for_update(&mut updates).await;
    assert_eq!(published_after_update(&rt, &pod).started, Some(true));
    rt.retain_probe_states(&Default::default());
}

async fn wait_for_update(updates: &mut tokio::sync::mpsc::UnboundedReceiver<ProbedPod>) {
    let update = tokio::time::timeout(std::time::Duration::from_secs(10), updates.recv())
        .await
        .expect("no probe update")
        .unwrap();
    assert_eq!(update.name, "startup-sidecar");
}

/// The sidecar status the sync for an update publishes.
fn published_after_update(rt: &CriContainerRuntime, pod: &Pod) -> ContainerStatus {
    let mut statuses = pod
        .status
        .as_ref()
        .unwrap()
        .init_container_statuses
        .clone()
        .unwrap();
    rt.apply_readiness_results(pod, &mut statuses);
    statuses.remove(0)
}
