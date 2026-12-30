//! Unit tests moved from `src/cri_runtime/runtime.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use chrono::Utc;
    pub use kubernetes_rs_common::resources::pod::{
        Container, ContainerState, ContainerStateRunning, ContainerStateTerminated,
        ContainerStateWaiting, ContainerStatus, Pod, Probe,
    };
    pub use kubernetes_rs_common::resources::{ConfigMap, Secret, Service};
    pub use kubernetes_rs_cri::{v1, CriClient, CriError};
    pub use kubernetes_rs_kubelet_runtime::cri_runtime::{
        image_volume_metrics, probe, status, translate,
    };
    pub use kubernetes_rs_kubelet_runtime::server_metrics_endpoints::{
        observe_probe, ProbeResult, ProbeType,
    };
    pub use kubernetes_rs_storage::{build_prefix, Storage};
    pub use std::path::Path;
    pub use std::sync::{Arc, Mutex};
    pub use tracing::{debug, warn};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_common::resources::pod::HTTPGetAction;
    use kubernetes_rs_common::resources::pod::PodSpec;
    use kubernetes_rs_common::resources::pod::PodStatus;
    use kubernetes_rs_common::resources::policy::IntOrString;
    use kubernetes_rs_common::resources::Event;
    use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::*;
    use kubernetes_rs_storage::{Storage, StorageBackend};
    use std::collections::HashMap;

    /// The stored event for this object and reason; event names are unique per
    /// occurrence, so it is found by content.
    async fn recorded(
        storage: &StorageBackend,
        involved: &kubernetes_rs_common::resources::ObjectReference,
        reason: &str,
    ) -> Option<Event> {
        // Some events are queued: wait for the recorder's sink.
        for _ in 0..100 {
            let found = storage
                .list::<Event>("/registry/events/default/")
                .await
                .unwrap()
                .into_iter()
                .find(|e| {
                    e.reason == reason
                        && e.involved_object.name == involved.name
                        && e.involved_object.field_path == involved.field_path
                });
            if found.is_some() {
                return found;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        None
    }

    /// Regression for the in-place-resize specs: the resize was silently
    /// dropped because the caller passed a `<pod>_<container>` composite name
    /// while the CRI label holds the BARE container name
    /// (`translate.rs:1208` inserts `container.name`), so the filter matched
    /// nothing and `update_container_resources` returned `Ok(())` while the
    /// kubelet logged "Updated container ... (resize)".
    ///
    /// The filter must also be pod-scoped: the bare name alone matches every
    /// pod on the node with a container called `c1`, and the resize specs run
    /// identically-named containers in concurrent namespaces.
    /// Regression: the resize path used to re-derive the cgroup values by hand
    /// (`kubelet.rs`, `let quota = (millicores * period) / 1000`) instead of
    /// reusing the create path's `translate::linux_resources`. It therefore
    /// skipped upstream's `MinQuotaPeriod` floor, and a sub-10m CPU limit
    /// produced `cpu.cfs_quota_us = 500` — below the kernel's 1000µs minimum.
    /// crun rejected the write:
    ///
    /// ```text
    /// crun did not terminate successfully: write to `cpu.max`: Invalid argument
    /// ```
    ///
    /// leaving the pod wedged in `resize: InProgress` forever. Both paths must
    /// produce identical values for the same container.
    #[test]
    fn resize_values_floor_tiny_cpu_like_the_create_path() {
        let container = Container {
            name: "c1".to_string(),
            resources: Some(kubernetes_rs_common::types::ResourceRequirements {
                requests: Some(HashMap::from([("cpu".to_string(), "1m".to_string())])),
                limits: Some(HashMap::from([("cpu".to_string(), "5m".to_string())])),
                claims: None,
            }),
            ..Default::default()
        };

        let pod: kubernetes_rs_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p"}, "spec": {"containers": []},
        }))
        .unwrap();

        let r = translate::linux_resources(&pod, &container).expect("resources");

        assert_eq!(
            r.cpu_quota, 1000,
            "5m -> 500µs must be floored to the kernel minimum 1000µs, not written raw"
        );
        assert_eq!(r.cpu_period, 100_000);
        assert_eq!(
            r.cpu_shares, 2,
            "1m -> 1 share must be raised to MinShares (2)"
        );
    }

    #[test]
    fn resize_filter_is_pod_scoped_and_uses_the_bare_container_name() {
        let filter = resize_container_filter("uid-123", "c1");
        let sel = filter.label_selector;

        assert_eq!(
            sel.get(translate::labels::CONTAINER_NAME)
                .map(String::as_str),
            Some("c1"),
            "must match the label CRI actually carries, not a <pod>_<container> composite"
        );
        assert_eq!(
            sel.get(translate::labels::POD_UID).map(String::as_str),
            Some("uid-123"),
            "an unscoped name matches other pods' containers of the same name"
        );
        assert_eq!(sel.len(), 2, "both labels, nothing else");
    }

    #[test]
    fn resize_target_is_the_newest_running_instance_not_an_exited_one() {
        let mk = |id: &str, state: v1::ContainerState, created_at: i64| v1::Container {
            id: id.to_string(),
            state: state as i32,
            created_at,
            ..Default::default()
        };
        // Same pod UID and container name after two restarts: an exited
        // instance listed first must not be picked (kuberuntime
        // doPodResizeAction resizes the runtime status' container ID).
        let picked = select_resize_target(vec![
            mk("old", v1::ContainerState::ContainerExited, 1),
            mk("live", v1::ContainerState::ContainerRunning, 3),
            mk("older-live", v1::ContainerState::ContainerRunning, 2),
        ])
        .expect("a running instance exists");
        assert_eq!(picked.id, "live");

        assert!(
            select_resize_target(vec![mk("old", v1::ContainerState::ContainerExited, 1)]).is_none(),
            "only exited instances: nothing to resize"
        );
    }

    #[test]
    fn reserved_sandbox_id_parses_containerd_reserved_error() {
        // The exact shape containerd emits on a sandbox-name reservation
        // conflict (observed live in #1050).
        let msg = "failed to reserve sandbox name \
            \"netserver-0_pod-network-test-5426_8f5e84d1_0\": name \
            \"netserver-0_pod-network-test-5426_8f5e84d1_0\" is reserved for \
            \"637489deadebe17e8bc434d0bb3bffb2d7fdc1c83b42055b4cc20fddadc93c78\"";
        let err = CriError::Rpc {
            rpc: "RunPodSandbox",
            source: Box::new(tonic::Status::failed_precondition(msg)),
        };
        assert_eq!(
            reserved_sandbox_id(&err).as_deref(),
            Some("637489deadebe17e8bc434d0bb3bffb2d7fdc1c83b42055b4cc20fddadc93c78")
        );

        // An unrelated RPC error must not match (we'd wrongly remove a sandbox).
        let other = CriError::Rpc {
            rpc: "RunPodSandbox",
            source: Box::new(tonic::Status::unavailable("connection refused")),
        };
        assert_eq!(reserved_sandbox_id(&other), None);
    }
    use std::sync::Arc;

    /// Build a minimal `ContainerStatus` for the restart-attempt tests.
    fn test_container_status(
        name: &str,
        restart_count: i32,
        state: Option<ContainerState>,
        container_id: Option<String>,
    ) -> ContainerStatus {
        ContainerStatus {
            name: name.to_string(),
            ready: false,
            restart_count,
            state,
            last_state: None,
            image: None,
            image_id: None,
            container_id,
            started: None,
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }
    }

    fn pod_with_statuses(
        containers: Vec<ContainerStatus>,
        init_containers: Vec<ContainerStatus>,
    ) -> Pod {
        let mut pod = Pod::new("p", PodSpec::default());
        pod.metadata.uid = "uid-1".to_string();
        pod.status = Some(PodStatus {
            container_statuses: Some(containers),
            init_container_statuses: Some(init_containers),
            ..Default::default()
        });
        pod
    }

    #[test]
    fn next_restart_attempt_is_zero_on_first_start() {
        // No status at all → first start → attempt 0.
        let pod = Pod::new("p", PodSpec::default());
        assert_eq!(next_restart_attempt(&pod, "c"), 0);

        // A pre-start `Waiting`/`PodInitializing` placeholder (no container id,
        // never ran) must NOT be counted as a prior run — still attempt 0.
        let waiting = test_container_status(
            "c",
            0,
            Some(ContainerState {
                waiting: Some(ContainerStateWaiting {
                    reason: Some("PodInitializing".to_string()),
                    message: None,
                }),
                ..Default::default()
            }),
            None,
        );
        let pod = pod_with_statuses(vec![waiting], vec![]);
        assert_eq!(next_restart_attempt(&pod, "c"), 0);
    }

    /// `uint32(containerStatus.RestartCount + 1)` (kuberuntime_container.go):
    /// a negative or extreme prior count converts as in Go, without a panic.
    #[test]
    fn next_restart_attempt_converts_a_signed_count_as_upstream_does() {
        for (prior, next) in [(i32::MAX, 1 << 31), (-2, u32::MAX), (-1, 0), (0, 1)] {
            let terminated = test_container_status(
                "c",
                prior,
                Some(ContainerState {
                    terminated: Some(ContainerStateTerminated {
                        exit_code: 1,
                        signal: None,
                        reason: None,
                        message: None,
                        started_at: None,
                        finished_at: None,
                        container_id: None,
                    }),
                    ..Default::default()
                }),
                Some("cid-0".to_string()),
            );
            let pod = pod_with_statuses(vec![terminated], vec![]);
            assert_eq!(next_restart_attempt(&pod, "c"), next, "{prior}");
        }
    }

    #[test]
    fn next_restart_attempt_is_prior_count_plus_one_after_a_run() {
        // Prior instance actually ran (has a container id) with restartCount 0
        // → this (re)start is attempt 1. Reproduces the fix for the
        // liveness/startup-probe restart that used to reset 1 → 0: the count is
        // read from the persisted status, which survives sandbox teardown.
        let terminated = test_container_status(
            "c",
            0,
            Some(ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code: 137,
                    signal: None,
                    reason: None,
                    message: None,
                    started_at: None,
                    finished_at: None,
                    container_id: None,
                }),
                ..Default::default()
            }),
            Some("cid-0".to_string()),
        );
        let pod = pod_with_statuses(vec![terminated], vec![]);
        assert_eq!(next_restart_attempt(&pod, "c"), 1);

        // Monotonic: a prior status already at restartCount 2 → next is 3.
        let running = test_container_status(
            "c",
            2,
            Some(ContainerState {
                running: Some(ContainerStateRunning { started_at: None }),
                ..Default::default()
            }),
            Some("cid-2".to_string()),
        );
        let pod = pod_with_statuses(vec![running], vec![]);
        assert_eq!(next_restart_attempt(&pod, "c"), 3);
    }

    #[test]
    fn next_restart_attempt_reads_init_container_statuses() {
        // Restartable init containers (sidecars) carry their count in
        // init_container_statuses; a sidecar restart must be counted there too.
        let sidecar = test_container_status(
            "side",
            1,
            Some(ContainerState {
                running: Some(ContainerStateRunning { started_at: None }),
                ..Default::default()
            }),
            Some("cid".to_string()),
        );
        let pod = pod_with_statuses(vec![], vec![sidecar]);
        assert_eq!(next_restart_attempt(&pod, "side"), 2);
    }

    #[test]
    fn plain_init_container_ready_only_after_successful_exit() {
        let term = |code| {
            Some(ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code: code,
                    signal: None,
                    reason: None,
                    message: None,
                    started_at: None,
                    finished_at: None,
                    container_id: None,
                }),
                ..Default::default()
            })
        };
        let running = Some(ContainerState {
            running: Some(ContainerStateRunning { started_at: None }),
            ..Default::default()
        });
        // Plain init container: Ready only once it has terminated with exit 0
        // (upstream prober_manager). A non-zero exit or still-running = not ready.
        assert!(init_container_ready(&term(0), false, false));
        assert!(!init_container_ready(&term(1), false, false));
        assert!(!init_container_ready(&running, false, false));
        // Restartable init (sidecar) keeps its prior running/probe-based readiness.
        assert!(init_container_ready(&running, true, true));
        assert!(!init_container_ready(&running, true, false));
    }

    #[test]
    fn grpc_probe_only_serving_status_is_healthy() {
        use tonic_health::pb::health_check_response::ServingStatus;
        // The kubelet grpc prober treats only SERVING as healthy; every other
        // status (and an unreachable server) is a probe failure.
        assert!(grpc_status_healthy(ServingStatus::Serving as i32));
        assert!(!grpc_status_healthy(ServingStatus::NotServing as i32));
        assert!(!grpc_status_healthy(ServingStatus::Unknown as i32));
        assert!(!grpc_status_healthy(ServingStatus::ServiceUnknown as i32));
    }

    #[test]
    fn exec_probe_passes_only_on_zero_exit_within_timeout() {
        // Healthy iff the command completed with exit 0 within timeoutSeconds.
        // A timed-out exec (None) fails — the command outran its timeout, which
        // the kubelet exec prober treats as a probe failure (→ restart).
        assert!(exec_probe_passed(Some(0)));
        assert!(!exec_probe_passed(Some(1)));
        assert!(!exec_probe_passed(None));
    }

    #[test]
    fn readiness_state_machine_latches_on_thresholds() {
        let mut st = ProbeState::default();
        // Not ready until the first success (successThreshold 1).
        assert!(!st.ready);
        assert!(readiness_after_observation(&mut st, true, 1, 3));
        // Single/second failure with failureThreshold 3 holds ready=true.
        assert!(readiness_after_observation(&mut st, false, 1, 3));
        assert!(readiness_after_observation(&mut st, false, 1, 3));
        // Third consecutive failure crosses the threshold → not ready.
        assert!(!readiness_after_observation(&mut st, false, 1, 3));
        // A later success (threshold 1) recovers readiness.
        assert!(readiness_after_observation(&mut st, true, 1, 3));
    }

    /// `generateContainerResources` carries the MemoryQoS values on a resize
    /// (kuberuntime_container_linux.go:250-260).
    #[tokio::test]
    async fn a_resize_sends_memory_min_and_high_when_memory_qos_is_on() {
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        fake.add_container("c1", &[], v1::ContainerState::ContainerRunning);
        let mut runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        runtime.memory_qos = Some(kubernetes_rs_kubelet_runtime::memory_qos::MemoryQos {
            throttling_factor: 0.5,
            node_allocatable_memory: 0,
            page_size: 4096,
        });
        let container: Container = serde_json::from_value(serde_json::json!({
            "name": "app",
            "image": "busybox",
            "resources": {"requests": {"memory": "64Mi"}, "limits": {"memory": "128Mi"}}
        }))
        .unwrap();
        let pod = Pod::new(
            "qos",
            PodSpec {
                containers: vec![container.clone()],
                ..Default::default()
            },
        );

        runtime
            .update_container_resources(&pod, &container, Some("c1"))
            .await
            .unwrap();

        let unified = fake.resource_updates()[0].linux.clone().unwrap().unified;
        assert_eq!(unified["memory.min"], (64 * 1024 * 1024).to_string());
        assert_eq!(unified["memory.high"], (96 * 1024 * 1024).to_string());
    }

    /// `TestGenerateLinuxContainerResourcesWithSingleProcessOOMKill`
    /// (kuberuntime_container_linux_test.go): `memory.oom.group` unless
    /// `singleProcessOOMKill`, on cgroup v2 only.
    #[tokio::test]
    async fn a_resize_sends_memory_oom_group_unless_single_process_oom_kill() {
        use kubernetes_rs_kubelet_runtime::config::memory_oom_group;
        for (single_process, cgroup2, want) in [
            (None, true, Some("1")),
            (Some(false), true, Some("1")),
            (Some(true), true, None),
            (None, false, None),
        ] {
            let fake = kubernetes_rs_cri::fake::FakeCri::new();
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("cri.sock");
            fake.serve(&sock);
            fake.add_container("c1", &[], v1::ContainerState::ContainerRunning);
            let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
                .await
                .expect("connect to fake CRI")
                .with_memory_oom_group(memory_oom_group(single_process, cgroup2));
            let container: Container = serde_json::from_value(serde_json::json!({
                "name": "app",
                "image": "busybox",
                "resources": {"limits": {"memory": "128Mi"}}
            }))
            .unwrap();
            let pod = Pod::new(
                "oom",
                PodSpec {
                    containers: vec![container.clone()],
                    ..Default::default()
                },
            );

            runtime
                .update_container_resources(&pod, &container, Some("c1"))
                .await
                .unwrap();

            let unified = fake.resource_updates()[0].linux.clone().unwrap().unified;
            assert_eq!(
                unified.get("memory.oom.group").map(String::as_str),
                want,
                "{single_process:?} cgroup2={cgroup2}"
            );
        }
    }

    /// The `CreateContainer` request carries it too
    /// (`generateLinuxContainerResources` serves create and resize).
    #[tokio::test]
    async fn create_container_sends_memory_oom_group_unless_single_process_oom_kill() {
        use kubernetes_rs_kubelet_runtime::config::memory_oom_group;
        for (single_process, cgroup2, want) in [
            (None, true, Some("1")),
            (Some(true), true, None),
            (None, false, None),
        ] {
            let fake = kubernetes_rs_cri::fake::FakeCri::new();
            fake.add_image("busybox:latest");
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("cri.sock");
            fake.serve(&sock);
            let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
                .await
                .expect("connect to fake CRI")
                .with_memory_oom_group(memory_oom_group(single_process, cgroup2));
            let pod: Pod = serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "p", "namespace": "default", "uid": "uid-o"},
                "spec": {"containers": [
                    {"name": "app", "image": "busybox:latest", "imagePullPolicy": "Never"}
                ]}
            }))
            .unwrap();

            runtime.start_pod(&pod).await.unwrap();

            let unified = fake.create_configs()[0]
                .linux
                .clone()
                .and_then(|l| l.resources)
                .unwrap()
                .unified;
            assert_eq!(
                unified.get("memory.oom.group").map(String::as_str),
                want,
                "{single_process:?} cgroup2={cgroup2}"
            );
        }
    }

    /// `calculateLinuxResources` (kuberuntime_container_linux.go:296-310):
    /// quota and period only under `cpuCFSQuota`, the period from
    /// `cpuCFSQuotaPeriod`, for the sandbox, its overhead, create and resize.
    #[tokio::test]
    async fn cpu_cfs_quota_and_period_reach_every_cri_resources() {
        use kubernetes_rs_kubelet_runtime::cri_runtime::translate::CpuCfs;
        let tuned = CpuCfs {
            quota: true,
            period_us: 5_000,
        };
        let off = CpuCfs {
            quota: false,
            period_us: 5_000,
        };
        // (cfs, container with a 500m limit, without one, sandbox, overhead)
        for (cfs, limited, unlimited, sandbox, overhead) in [
            (
                CpuCfs::default(),
                (100_000, 50_000),
                (100_000, 0),
                (100_000, 50_000),
                (100_000, 10_000),
            ),
            (
                tuned,
                (5_000, 2_500),
                (5_000, 0),
                (5_000, 2_500),
                (5_000, 1_000),
            ),
            (off, (0, 0), (0, 0), (0, 0), (0, 0)),
        ] {
            let fake = kubernetes_rs_cri::fake::FakeCri::new();
            fake.add_image("busybox:latest");
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("cri.sock");
            fake.serve(&sock);
            let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
                .await
                .expect("connect to fake CRI")
                .with_cpu_cfs(cfs);
            let pod: Pod = serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "p", "namespace": "default", "uid": "uid-c"},
                "spec": {
                    "overhead": {"cpu": "100m"},
                    "containers": [
                        {"name": "a", "image": "busybox:latest", "imagePullPolicy": "Never",
                         "resources": {"limits": {"cpu": "500m"}}},
                        {"name": "b", "image": "busybox:latest", "imagePullPolicy": "Never"}
                    ]
                }
            }))
            .unwrap();
            let pair =
                |r: &v1::LinuxContainerResources| -> (i64, i64) { (r.cpu_period, r.cpu_quota) };

            let linux = runtime
                .pod_sandbox_config(&pod)
                .await
                .unwrap()
                .linux
                .unwrap();
            assert_eq!(pair(&linux.resources.unwrap()), sandbox, "{cfs:?}");
            assert_eq!(pair(&linux.overhead.unwrap()), overhead, "{cfs:?}");

            runtime.start_pod(&pod).await.unwrap();
            let created: Vec<_> = fake
                .create_configs()
                .into_iter()
                .map(|c| pair(&c.linux.unwrap().resources.unwrap()))
                .collect();
            assert_eq!(created, [limited, unlimited], "{cfs:?}");

            fake.add_container("c1", &[], v1::ContainerState::ContainerRunning);
            let container = &pod.spec.as_ref().unwrap().containers[0];
            runtime
                .update_container_resources(&pod, container, Some("c1"))
                .await
                .unwrap();
            let resized = fake.resource_updates()[0].linux.clone().unwrap();
            assert_eq!(pair(&resized), limited, "{cfs:?}");
        }
    }

    /// `TestApplySandboxResources` (kuberuntime_sandbox_linux_test.go).
    #[tokio::test]
    async fn the_sandbox_config_carries_pod_resources_and_overhead() {
        let resources = |period, quota, shares, memory, oom_group: bool| {
            let unified = oom_group.then(|| ("memory.oom.group".to_string(), "1".to_string()));
            v1::LinuxContainerResources {
                cpu_period: period,
                cpu_quota: quota,
                cpu_shares: shares,
                memory_limit_in_bytes: memory,
                unified: unified.into_iter().collect(),
                ..Default::default()
            }
        };
        let with_overhead = serde_json::json!({
            "containers": [{"name": "app", "image": "busybox:latest", "resources": {
                "requests": {"memory": "128Mi", "cpu": "2"},
                "limits": {"memory": "256Mi", "cpu": "4"}}}],
            "overhead": {"memory": "128Mi", "cpu": "1"}
        });
        let without_overhead = serde_json::json!({
            "containers": [{"name": "app", "image": "busybox:latest", "resources": {
                "requests": {"memory": "128Mi"},
                "limits": {"memory": "256Mi"}}}]
        });
        for oom_group in [false, true] {
            for (spec, want, want_overhead) in [
                (
                    &with_overhead,
                    resources(100_000, 400_000, 2048, 268_435_456, oom_group),
                    resources(100_000, 100_000, 1024, 134_217_728, oom_group),
                ),
                (
                    &without_overhead,
                    resources(100_000, 0, 2, 268_435_456, oom_group),
                    v1::LinuxContainerResources::default(),
                ),
            ] {
                let fake = kubernetes_rs_cri::fake::FakeCri::new();
                let dir = tempfile::tempdir().unwrap();
                let sock = dir.path().join("cri.sock");
                fake.serve(&sock);
                let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
                    .await
                    .expect("connect to fake CRI")
                    .with_memory_oom_group(oom_group);
                let pod: Pod = serde_json::from_value(serde_json::json!({
                    "apiVersion": "v1", "kind": "Pod",
                    "metadata": {"name": "p", "namespace": "default", "uid": "uid-s"},
                    "spec": spec
                }))
                .unwrap();

                let config = runtime.pod_sandbox_config(&pod).await.unwrap();

                let linux = config.linux.unwrap();
                assert_eq!(linux.resources, Some(want), "oom_group={oom_group}");
                assert_eq!(linux.overhead, Some(want_overhead), "oom_group={oom_group}");
            }
        }
    }

    /// `validateKubeletOSConfiguration` (validation_linux.go) and the field
    /// name of the config file.
    #[test]
    fn single_process_oom_kill_is_read_and_validated() {
        use kubernetes_rs_kubelet_runtime::config::{
            validate_single_process_oom_kill, KubeletConfiguration,
        };
        let config: KubeletConfiguration = serde_json::from_value(serde_json::json!({
            "apiVersion": "kubelet.config.k8s.io/v1beta1",
            "kind": "KubeletConfiguration",
            "singleProcessOOMKill": true
        }))
        .unwrap();
        assert_eq!(config.single_process_oom_kill, Some(true));

        assert!(validate_single_process_oom_kill(Some(false), true).is_ok());
        assert!(validate_single_process_oom_kill(None, false).is_ok());
        assert!(validate_single_process_oom_kill(Some(true), false).is_ok());
        assert_eq!(
            validate_single_process_oom_kill(Some(false), false)
                .unwrap_err()
                .to_string(),
            "invalid configuration: singleProcessOOMKill must not be explicitly set to false when using cgroup v1"
        );
    }

    /// `podLogsDir` is the root of every sandbox `LogDirectory`
    /// (`BuildPodLogsDirectory`, kuberuntime/helpers.go).
    #[tokio::test]
    async fn pod_logs_dir_is_created_and_holds_the_sandbox_log_directory() {
        use std::os::unix::fs::PermissionsExt;
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        fake.add_image("busybox:latest");
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let logs = dir.path().join("custom/pods");
        let logs = logs.to_str().unwrap();
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI")
            .with_pod_logs_dir(Some(logs))
            .unwrap();
        let mode = std::fs::metadata(logs).unwrap().permissions().mode();
        assert_eq!(mode & 0o007, 0, "{mode:o}");

        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "uid-l"},
            "spec": {"containers": [
                {"name": "app", "image": "busybox:latest", "imagePullPolicy": "Never"}
            ]}
        }))
        .unwrap();
        runtime.start_pod(&pod).await.unwrap();

        assert!(std::path::Path::new(logs)
            .join("default_p_uid-l/app")
            .is_dir());
    }

    /// `validateKubeletConfiguration` (validation.go:375-393) and
    /// `KubeletConfigurationPathRefs` (helpers.go).
    #[test]
    fn pod_logs_dir_is_validated_and_resolved_against_the_config_file() {
        use kubernetes_rs_kubelet_runtime::config::{validate_pod_logs_dir, KubeletConfiguration};
        assert!(validate_pod_logs_dir("/var/log/pods").is_empty());
        assert!(validate_pod_logs_dir("").is_empty());
        assert_eq!(
            validate_pod_logs_dir("logs"),
            ["invalid configuration: pod logs path \"logs\" must be absolute path"]
        );
        assert_eq!(
            validate_pod_logs_dir("/var/log/pods/"),
            ["invalid configuration: pod logs path \"/var/log/pods/\" must be normalized"]
        );
        assert_eq!(validate_pod_logs_dir("/var/l\u{f6}g").len(), 1);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(
            &file,
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\npodLogsDir: logs\n",
        )
        .unwrap();
        let config = KubeletConfiguration::from_file(&file).unwrap();
        assert_eq!(
            config.pod_logs_dir.as_deref(),
            dir.path().join("logs").to_str()
        );
    }

    #[tokio::test]
    async fn apply_readiness_updates_restartable_init_sidecars_only() {
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        let plain_init = Container {
            name: "plain-init".to_string(),
            image: "busybox".to_string(),
            readiness_probe: Some(serde_json::from_str::<Probe>("{}").unwrap()),
            ..Default::default()
        };
        let sidecar = Container {
            name: "sidecar".to_string(),
            image: "busybox".to_string(),
            restart_policy: Some("Always".to_string()),
            readiness_probe: Some(serde_json::from_str::<Probe>("{}").unwrap()),
            ..Default::default()
        };
        let app = Container {
            name: "app".to_string(),
            image: "busybox".to_string(),
            ..Default::default()
        };
        let mut pod = Pod::new(
            "sidecar-ready",
            PodSpec {
                containers: vec![app],
                init_containers: Some(vec![plain_init, sidecar]),
                ..Default::default()
            },
        );
        let running = Some(ContainerState {
            running: Some(ContainerStateRunning { started_at: None }),
            ..Default::default()
        });
        let mut statuses = vec![
            ContainerStatus {
                name: "plain-init".to_string(),
                ready: false,
                state: running.clone(),
                ..waiting_status("plain-init")
            },
            ContainerStatus {
                name: "sidecar".to_string(),
                ready: false,
                state: running,
                ..waiting_status("sidecar")
            },
        ];

        fake.add_container(
            "sidecar-1",
            &[
                (translate::labels::POD_UID, &pod.metadata.uid),
                (translate::labels::CONTAINER_NAME, "sidecar"),
            ],
            v1::ContainerState::ContainerRunning,
        );

        statuses[1].container_id = Some("containerd://sidecar-1".to_string());
        statuses[1].started = Some(true);
        pod.status = Some(kubernetes_rs_common::resources::PodStatus {
            init_container_statuses: Some(statuses.clone()),
            ..Default::default()
        });
        runtime.add_probe_workers(&pod);
        runtime.apply_readiness(&pod, &mut statuses).await;

        assert!(
            !statuses[0].ready,
            "plain init containers are not readiness-probe targets"
        );
        assert!(
            statuses[1].ready,
            "restartable init sidecars must get readiness-probe results"
        );
    }

    /// With `ChangeContainerStatusOnKubeletRestart` a restarted kubelet takes
    /// neither the published `Started` (prober_manager.go:296) nor the pod's
    /// `Ready` condition (prober_manager.go:372) for a result.
    #[tokio::test]
    async fn restart_status_gate_ignores_what_was_published() {
        for change in [false, true] {
            let fake = kubernetes_rs_cri::fake::FakeCri::new();
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("cri.sock");
            fake.serve(&sock);
            let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
                .await
                .expect("connect to fake CRI")
                .with_change_container_status_on_restart(change);
            // The long delay keeps both workers from producing a result.
            let probe: Probe =
                serde_json::from_str(r#"{"initialDelaySeconds": 2000000000}"#).unwrap();
            let started_probe = Container {
                name: "slow".to_string(),
                image: "busybox".to_string(),
                startup_probe: Some(probe.clone()),
                ..Default::default()
            };
            let ready_probe = Container {
                name: "app".to_string(),
                image: "busybox".to_string(),
                readiness_probe: Some(probe),
                ..Default::default()
            };
            let mut pod = Pod::new(
                "restarted",
                PodSpec {
                    containers: vec![started_probe, ready_probe],
                    ..Default::default()
                },
            );
            let mut statuses: Vec<ContainerStatus> = ["slow", "app"]
                .into_iter()
                .map(|name| ContainerStatus {
                    ready: true,
                    started: Some(true),
                    container_id: Some(format!("containerd://{name}-1")),
                    state: Some(ContainerState {
                        running: Some(ContainerStateRunning {
                            started_at: Some("2020-01-01T00:00:00Z".to_string()),
                        }),
                        ..Default::default()
                    }),
                    ..waiting_status(name)
                })
                .collect();
            pod.status = Some(
                serde_json::from_value(serde_json::json!({
                    "conditions": [{"type": "Ready", "status": "True"}],
                }))
                .unwrap(),
            );
            pod.status.as_mut().unwrap().container_statuses = Some(statuses.clone());

            runtime.add_probe_workers(&pod);
            runtime.apply_readiness(&pod, &mut statuses).await;

            assert_eq!(statuses[0].started, Some(!change), "change={change}");
            assert_eq!(statuses[0].ready, !change, "change={change}");
            assert_eq!(statuses[1].ready, !change, "change={change}");
        }
    }

    /// `grpcProber.Probe` over `ProbeDialer` (pkg/probe/grpc/grpc.go:61).
    #[tokio::test]
    async fn grpc_probe_reaches_a_health_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (_reporter, health) = tonic_health::server::health_reporter();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(health)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        let probe: Probe =
            serde_json::from_value(serde_json::json!({"grpc": {"port": port}})).unwrap();
        let container = Container {
            name: "app".to_string(),
            image: "busybox".to_string(),
            ..Default::default()
        };
        let mut pod = Pod::new(
            "g",
            PodSpec {
                containers: vec![container.clone()],
                ..Default::default()
            },
        );
        pod.status = Some(PodStatus {
            pod_ip: Some("127.0.0.1".to_string()),
            ..Default::default()
        });

        let healthy = runtime
            .probe_container(&pod, &container, "unused", &probe)
            .await
            .unwrap();

        assert!(healthy);
    }

    /// `worker.stop()` (prober/worker.go) only signals: a probing worker keeps
    /// its registration until `doProbe` returns, then `run()` removes the
    /// cached result and the registration.
    #[tokio::test]
    async fn a_stopped_probe_worker_is_removed_after_its_probe() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{
                "name": "c", "image": "i",
                "startupProbe": {"httpGet": {"port": port}, "timeoutSeconds": 60}
            }]},
            "status": {"phase": "Running", "podIP": "127.0.0.1", "containerStatuses": [{
                "name": "c", "containerID": "containerd://1", "restartCount": 0,
                "image": "i", "imageID": "i",
                "ready": false, "state": {"running": {}}
            }]}
        }))
        .unwrap();
        let started = || {
            let mut statuses = pod
                .status
                .as_ref()
                .unwrap()
                .container_statuses
                .clone()
                .unwrap();
            runtime.apply_readiness_results(&pod, &mut statuses);
            statuses[0].started
        };
        runtime.add_probe_workers(&pod);

        let server = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await.unwrap();
            // The probe is in flight: `CleanupPods` stops the worker.
            runtime.retain_probe_states(&Default::default());
            assert_eq!(started(), Some(false), "while stopping");
            socket
                .write_all(b"HTTP/1.1 500 x\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
        };
        let (failures, ()) = tokio::join!(runtime.check_liveness(&pod), server);
        assert!(failures.unwrap().is_empty());

        assert!(runtime.probe_states.lock().unwrap().is_empty());
        assert_eq!(started(), Some(true), "no worker after the exit");
    }

    /// Answer the next HTTP probe on `listener` with `status`.
    async fn answer_probe(listener: &tokio::net::TcpListener, status: u16) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let accept = tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept());
        let (mut socket, _) = accept.await.expect("a probe").unwrap();
        let mut buf = [0_u8; 1024];
        let _ = socket.read(&mut buf).await.unwrap();
        let response =
            format!("HTTP/1.1 {status} x\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        socket.write_all(response.as_bytes()).await.unwrap();
    }

    /// `UpdatePodStatus` sends on `manualTriggerCh` while the readiness result
    /// is not a success, and `setReadyStateOnKubeletRestart` keeps a container
    /// that predates the kubelet ready until a threshold gives it a result.
    #[tokio::test]
    async fn applying_a_status_triggers_the_readiness_worker() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{
                "name": "c", "image": "i",
                "readinessProbe": {"httpGet": {"port": port}, "periodSeconds": 3600}
            }]},
            "status": {
                "phase": "Running", "podIP": "127.0.0.1",
                "conditions": [{"type": "Ready", "status": "True"}],
                "containerStatuses": [{
                    "name": "c", "containerID": "containerd://1", "restartCount": 0,
                    "image": "i", "imageID": "i", "ready": true,
                    "state": {"running": {"startedAt": "2020-01-01T00:00:00Z"}}
                }]
            }
        }))
        .unwrap();
        let ready = || {
            let mut statuses = pod
                .status
                .as_ref()
                .unwrap()
                .container_statuses
                .clone()
                .unwrap();
            runtime.apply_readiness_results(&pod, &mut statuses);
            statuses[0].ready
        };
        runtime.add_probe_workers(&pod);

        assert!(ready(), "no result yet");
        let (mut socket, _) =
            tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept())
                .await
                .expect("a probe")
                .unwrap();
        // Triggered again while the probe is blocked: queued. One failure is
        // below the threshold, so there is still no result.
        assert!(ready());
        let mut buf = [0_u8; 1024];
        let _ = socket.read(&mut buf).await.unwrap();
        socket
            .write_all(b"HTTP/1.1 500 x\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        // The queued run follows at once, inside the period and with no further
        // status applied.
        answer_probe(&listener, 200).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let states = runtime.probe_states.lock().unwrap();
        assert!(states["u/c/readiness"].ready);
    }

    /// `isContainerStarted`: the startup result of the current container id
    /// wins over the published `Started`, which a restarted container carries
    /// over from the old one. Nothing latches it, so the new one is probed.
    #[tokio::test]
    async fn a_new_container_id_is_startup_probed_again() {
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{
                "name": "c", "image": "i",
                "startupProbe": {"httpGet": {"port": port}, "periodSeconds": 1}
            }]},
            "status": {"phase": "Running", "podIP": "127.0.0.1", "containerStatuses": [{
                "name": "c", "containerID": "containerd://1", "restartCount": 0,
                "image": "i", "imageID": "i",
                "ready": false, "started": false, "state": {"running": {}}
            }]}
        }))
        .unwrap();
        let publish = |pod: &mut Pod| {
            let statuses = pod.status.as_ref().unwrap().container_statuses.clone();
            let mut statuses = statuses.unwrap();
            runtime.apply_readiness_results(pod, &mut statuses);
            let started = statuses[0].started;
            pod.status.as_mut().unwrap().container_statuses = Some(statuses);
            started
        };
        runtime.add_probe_workers(&pod);

        let (failures, ()) =
            tokio::join!(runtime.check_liveness(&pod), answer_probe(&listener, 200));
        assert!(failures.unwrap().is_empty());
        assert_eq!(publish(&mut pod), Some(true));

        // The restarted container is published with the old `Started`.
        let status = pod.status.as_mut().unwrap();
        status.container_statuses.as_mut().unwrap()[0].container_id =
            Some("containerd://2".to_string());
        assert!(runtime.check_liveness(&pod).await.unwrap().is_empty());
        assert_eq!(publish(&mut pod), Some(false), "the initial result");

        let (failures, ()) =
            tokio::join!(runtime.check_liveness(&pod), answer_probe(&listener, 200));
        assert!(failures.unwrap().is_empty());
        assert_eq!(publish(&mut pod), Some(true));
    }

    /// `doProbe`: the workers of a terminal pod exit without probing, also
    /// while the published status still has the container running.
    #[tokio::test]
    async fn a_terminal_pod_is_not_probed() {
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        for phase in ["Failed", "Succeeded"] {
            let pod: Pod = serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "p", "namespace": "default", "uid": phase},
                "spec": {"containers": [{
                    "name": "c", "image": "i",
                    "livenessProbe": {"httpGet": {"port": port}}
                }]},
                "status": {"phase": phase, "podIP": "127.0.0.1", "containerStatuses": [{
                    "name": "c", "containerID": "containerd://1", "restartCount": 0,
                    "image": "i", "imageID": "i",
                    "ready": true, "started": true, "state": {"running": {}}
                }]}
            }))
            .unwrap();
            runtime.add_probe_workers(&pod);
            assert!(runtime.check_liveness(&pod).await.unwrap().is_empty());
            let probe =
                tokio::time::timeout(std::time::Duration::from_millis(200), listener.accept());
            assert!(probe.await.is_err(), "{phase} pod was probed");
        }
    }

    async fn spawn_http_probe_redirect_server() -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0_u8; 1024];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&buf[..n]);
                    let path = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let response = match path {
                        "/redirect-local" => {
                            "HTTP/1.1 302 Found\r\nLocation: /fail\r\nContent-Length: 0\r\n\r\n"
                        }
                        "/redirect-nonlocal" => {
                            concat!(
                                "HTTP/1.1 302 Found\r\n",
                                "Location: http://0.0.0.0/fail\r\n",
                                "Content-Length: 40\r\n",
                                "\r\n",
                                "<a href=\"http://0.0.0.0/fail\">Found</a>."
                            )
                        }
                        "/fail" => {
                            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n"
                        }
                        _ => "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
                    };
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        port
    }

    async fn spawn_lifecycle_hook_http_server(response: &'static str) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0_u8; 1024];
                    let _ = socket.read(&mut buf).await;
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        port
    }

    /// A plaintext server that answers 200 and reports every request it reads.
    async fn spawn_capturing_http_server() -> (u16, tokio::sync::mpsc::UnboundedReceiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let tx = tx.clone();
                tokio::spawn(async move {
                    let mut buf = [0_u8; 2048];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let _ = socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                        .await;
                    let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_lowercase());
                });
            }
        });
        (port, rx)
    }

    /// The lifecycle client's `CheckRedirect: RedirectChecker(false)`
    /// (kubelet.go:591-596): a redirect to another hostname is not followed.
    #[tokio::test]
    async fn lifecycle_http_hook_does_not_follow_a_redirect_to_another_host() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (target, mut requests) = spawn_capturing_http_server().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0_u8; 2048];
            let _ = socket.read(&mut buf).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://localhost:{target}/next\r\n\
                 Content-Length: 0\r\n\r\n"
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let handler = lifecycle_http_get(
            "HTTP",
            IntOrString::Int(i32::from(port)),
            &[("Authorization", "Bearer secret"), ("Cookie", "a=b")],
        );

        runtime
            .run_lifecycle_handler(&pod, &container, "unused", &handler)
            .await
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            requests.try_recv().is_err(),
            "the other host must not be contacted"
        );
    }

    fn lifecycle_http_get(
        scheme: &str,
        port: IntOrString,
        headers: &[(&str, &str)],
    ) -> kubernetes_rs_common::resources::pod::LifecycleHandler {
        kubernetes_rs_common::resources::pod::LifecycleHandler {
            exec: None,
            http_get: Some(HTTPGetAction {
                path: Some("/hook".to_string()),
                port,
                host: Some("127.0.0.1".to_string()),
                scheme: Some(scheme.to_string()),
                http_headers: Some(
                    headers
                        .iter()
                        .map(
                            |(name, value)| kubernetes_rs_common::resources::pod::HTTPHeader {
                                name: name.to_string(),
                                value: value.to_string(),
                            },
                        )
                        .collect(),
                ),
            }),
            tcp_socket: None,
            sleep: None,
        }
    }

    /// `newProbeRequest` (pkg/probe/http/request.go): an empty `Accept`
    /// override removes the header, and the port may be a numeric string.
    #[tokio::test]
    async fn lifecycle_http_hook_builds_the_probe_request_headers() {
        let (port, mut requests) = spawn_capturing_http_server().await;
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let port = IntOrString::String(port.to_string());

        for headers in [&[("Accept", "")][..], &[("User-Agent", "mine")]] {
            let handler = lifecycle_http_get("HTTP", port.clone(), headers);
            runtime
                .run_lifecycle_handler(&pod, &container, "unused", &handler)
                .await
                .unwrap();
        }

        let first = requests.recv().await.unwrap();
        assert!(!first.contains("\r\naccept:"), "{first:?}");
        assert!(
            first.contains("user-agent: kube-lifecycle/1.35"),
            "{first:?}"
        );
        let second = requests.recv().await.unwrap();
        assert!(second.contains("accept: */*"), "{second:?}");
        assert!(second.contains("user-agent: mine"), "{second:?}");
        assert!(!second.contains("kube-lifecycle"), "{second:?}");
    }

    /// `runHTTPHandler` (pkg/kubelet/lifecycle/handlers.go): the plaintext
    /// retry drops `Authorization` and is reported as `LifecycleHTTPFallback`.
    #[tokio::test]
    async fn lifecycle_http_fallback_drops_authorization_and_records_an_event() {
        let (port, mut requests) = spawn_capturing_http_server().await;
        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_event_recorder(Arc::clone(&storage));
        let (mut pod, container) = lifecycle_test_pod_and_container();
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = "pod-uid".to_string();
        let handler = lifecycle_http_get(
            "HTTPS",
            IntOrString::Int(i32::from(port)),
            &[("Authorization", "Bearer secret")],
        );

        use kubernetes_rs_kubelet_core::server_metrics::LIFECYCLE_HANDLER_HTTP_FALLBACKS;
        let fallbacks = LIFECYCLE_HANDLER_HTTP_FALLBACKS.get();

        runtime
            .run_lifecycle_handler(&pod, &container, "unused", &handler)
            .await
            .unwrap();

        // `metrics.LifecycleHandlerHTTPFallbacks.Inc()`
        assert!(LIFECYCLE_HANDLER_HTTP_FALLBACKS.get() > fallbacks);
        kubernetes_rs_kubelet_core::server_metrics::register();
        assert!(prometheus::default_registry()
            .gather()
            .iter()
            .any(|f| f.name() == "kubelet_lifecycle_handler_http_fallbacks_total"));
        // The first thing read is the TLS ClientHello.
        let _hello = requests.recv().await.unwrap();
        let retry = requests.recv().await.unwrap();
        assert!(retry.starts_with("get /hook"), "{retry:?}");
        assert!(!retry.contains("authorization"), "{retry:?}");
        let obj = kubernetes_rs_kubelet_core::events::pod_object_reference(&pod);
        let event = recorded(&storage, &obj, "LifecycleHTTPFallback")
            .await
            .expect("fallback event recorded");
        assert_eq!(
            event.message,
            format!(
                "request to HTTPS lifecycle hook 127.0.0.1:{port} got HTTP response, \
                 retry with HTTP succeeded"
            )
        );
    }

    fn http_probe(path: &str, port: u16) -> Probe {
        Probe {
            http_get: Some(HTTPGetAction {
                path: Some(path.to_string()),
                port: IntOrString::Int(i32::from(port)),
                host: Some("127.0.0.1".to_string()),
                scheme: Some("HTTP".to_string()),
                http_headers: None,
            }),
            ..serde_json::from_str::<Probe>("{}").unwrap()
        }
    }

    fn probe_test_container() -> Container {
        Container {
            name: "app".to_string(),
            image: "busybox".to_string(),
            ..Default::default()
        }
    }

    fn lifecycle_test_pod_and_container() -> (Pod, Container) {
        let container = Container {
            name: "app".to_string(),
            image: "busybox".to_string(),
            ..Default::default()
        };
        let pod = Pod::new(
            "lifecycle-hook-test",
            PodSpec {
                containers: vec![container.clone()],
                ..Default::default()
            },
        );
        (pod, container)
    }

    /// `handlerRunner.Run` (handlers.go) has no `tcpSocket` case: the hook
    /// fails with "invalid handler", even when the port is open.
    #[tokio::test]
    async fn lifecycle_tcp_socket_hook_is_an_invalid_handler() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let handler = kubernetes_rs_common::resources::pod::LifecycleHandler {
            exec: None,
            http_get: None,
            tcp_socket: Some(kubernetes_rs_common::resources::pod::TCPSocketAction {
                port: IntOrString::Int(i32::from(port)),
                host: Some("127.0.0.1".to_string()),
            }),
            sleep: None,
        };

        let err = runtime
            .run_lifecycle_handler(&pod, &container, "unused", &handler)
            .await
            .expect_err("tcpSocket is not a lifecycle handler");
        assert!(err.to_string().contains("invalid handler"), "{err}");
    }

    /// The lifecycle `http.Client` has no `Timeout` (kubelet.go:591-596).
    #[tokio::test]
    async fn lifecycle_http_hook_has_no_deadline_of_its_own() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (received, request) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await;
            let _ = received.send(());
            // Never answer, keep the connection open.
            std::future::pending::<()>().await;
        });
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let handler = kubernetes_rs_common::resources::pod::LifecycleHandler {
            exec: None,
            http_get: Some(HTTPGetAction {
                path: None,
                port: IntOrString::Int(i32::from(port)),
                host: Some("127.0.0.1".to_string()),
                scheme: None,
                http_headers: None,
            }),
            tcp_socket: None,
            sleep: None,
        };

        let handle = tokio::spawn(async move {
            runtime
                .run_lifecycle_handler(&pod, &container, "unused", &handler)
                .await
        });
        request.await.unwrap();
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(3600)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        assert!(!handle.is_finished(), "the request is still waiting");
        handle.abort();
    }

    #[tokio::test]
    async fn lifecycle_http_hook_ignores_non_2xx_status() {
        let port =
            spawn_lifecycle_hook_http_server("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                .await;
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let handler = kubernetes_rs_common::resources::pod::LifecycleHandler {
            exec: None,
            http_get: Some(HTTPGetAction {
                path: Some("/echo?msg=poststart".to_string()),
                port: IntOrString::Int(i32::from(port)),
                host: Some("127.0.0.1".to_string()),
                scheme: Some("HTTP".to_string()),
                http_headers: None,
            }),
            tcp_socket: None,
            sleep: None,
        };

        runtime
            .run_lifecycle_handler(&pod, &container, "unused", &handler)
            .await
            .expect("lifecycle hooks should ignore HTTP status codes");
    }

    #[tokio::test]
    async fn lifecycle_https_hook_falls_back_to_http() {
        let port =
            spawn_lifecycle_hook_http_server("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await;
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let handler = kubernetes_rs_common::resources::pod::LifecycleHandler {
            exec: None,
            http_get: Some(HTTPGetAction {
                path: Some("/echo?msg=prestop".to_string()),
                port: IntOrString::Int(i32::from(port)),
                host: Some("127.0.0.1".to_string()),
                scheme: Some("HTTPS".to_string()),
                http_headers: None,
            }),
            tcp_socket: None,
            sleep: None,
        };

        runtime
            .run_lifecycle_handler(&pod, &container, "unused", &handler)
            .await
            .expect("HTTPS lifecycle hooks must fall back to HTTP");
    }

    /// Spawn a genuine TLS server (self-signed cert) that captures the first
    /// request line it receives and replies `200 OK`. Returns `(port, rx)`
    /// where `rx` yields the captured request line once a request arrives.
    ///
    /// This mirrors the NodeConformance `prestop https hook` server: agnhost
    /// `netexec --tls-cert-file …` speaks real TLS on :9090, so the lifecycle
    /// handler's httpGet must complete a TLS handshake — not fall back to
    /// plaintext HTTP (which a TLS-only server never answers).
    async fn spawn_lifecycle_hook_https_server() -> (u16, tokio::sync::oneshot::Receiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_der = certified.cert.der().clone();
        let key_der =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
        // Install a process-default crypto provider for the server side; the
        // reqwest client bundles its own. Ignore the error if another test
        // already installed one.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der.into())
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            let mut tx = Some(tx);
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let tx = tx.take();
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(stream).await else {
                        return;
                    };
                    let mut buf = [0_u8; 1024];
                    let n = tls.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("").to_string();
                    let _ = tls
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                        .await;
                    let _ = tls.shutdown().await;
                    if let Some(tx) = tx {
                        let _ = tx.send(first_line);
                    }
                });
            }
        });
        (port, rx)
    }

    /// Regression for the NodeConformance `[FeatureGate:SidecarContainers]
    /// Restartable Init Container Lifecycle Hook … should execute prestop https
    /// hook properly` failure: the preStop httpGet targets a *real* TLS server
    /// (scheme `HTTPS`), so the handler must complete the TLS handshake and
    /// deliver the request. The pre-existing fallback test only covered a
    /// plaintext server, hiding this path.
    #[tokio::test]
    async fn lifecycle_https_hook_reaches_real_tls_server() {
        let (port, rx) = spawn_lifecycle_hook_https_server().await;
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let handler = kubernetes_rs_common::resources::pod::LifecycleHandler {
            exec: None,
            http_get: Some(HTTPGetAction {
                path: Some("/echo?msg=prestop".to_string()),
                port: IntOrString::Int(i32::from(port)),
                host: Some("127.0.0.1".to_string()),
                scheme: Some("HTTPS".to_string()),
                http_headers: None,
            }),
            tcp_socket: None,
            sleep: None,
        };

        runtime
            .run_lifecycle_handler(&pod, &container, "unused", &handler)
            .await
            .expect("HTTPS lifecycle hook must complete a real TLS handshake");

        let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .expect("TLS server should have received the hook request")
            .expect("request line channel");
        assert!(
            got.contains("GET /echo?msg=prestop"),
            "TLS server received unexpected request line: {got:?}"
        );
    }

    /// `httpprobe.New`: `InsecureSkipVerify`, so a self-signed server answers.
    #[tokio::test]
    async fn https_probe_accepts_a_self_signed_server() {
        let (port, rx) = spawn_lifecycle_hook_https_server().await;
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let (pod, container) = lifecycle_test_pod_and_container();
        let mut probe = http_probe("/healthz", port);
        probe.http_get.as_mut().unwrap().scheme = Some("HTTPS".to_string());

        runtime
            .probe_container(&pod, &container, "", &probe)
            .await
            .unwrap();

        let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .expect("TLS server should have received the probe")
            .expect("request line channel");
        assert!(got.contains("GET /healthz"), "{got:?}");
    }

    #[tokio::test]
    async fn http_probe_follows_local_redirect_to_final_failure() {
        let port = spawn_http_probe_redirect_server().await;
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();
        let container = probe_test_container();
        let pod = Pod::new(
            "http-local-redirect",
            PodSpec {
                containers: vec![container.clone()],
                ..Default::default()
            },
        );

        let healthy = runtime
            .probe_container(&pod, &container, "", &http_probe("/redirect-local", port))
            .await
            .unwrap();

        assert!(
            !healthy,
            "same-host redirects must be followed and use the final response"
        );
    }

    #[tokio::test]
    async fn http_probe_non_local_redirect_is_warning_success() {
        let port = spawn_http_probe_redirect_server().await;
        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_event_recorder(Arc::clone(&storage));
        let container = probe_test_container();
        let mut pod = Pod::new(
            "http-nonlocal-redirect",
            PodSpec {
                containers: vec![container.clone()],
                ..Default::default()
            },
        );
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = "pod-uid".to_string();

        let healthy = runtime
            .probe(
                ProbeType::Readiness,
                &pod,
                &container,
                "",
                &http_probe("/redirect-nonlocal", port),
            )
            .await
            .unwrap();

        assert!(
            healthy,
            "different-host redirects terminate with warning but count as success"
        );
        let obj =
            kubernetes_rs_kubelet_core::events::container_object_reference(&pod, &container.name);
        let event: Event = recorded(
            &storage,
            &obj,
            kubernetes_rs_kubelet_core::events::CONTAINER_PROBE_WARNING,
        )
        .await
        .expect("warning event recorded");
        assert_eq!(
            event.reason,
            kubernetes_rs_kubelet_core::events::CONTAINER_PROBE_WARNING
        );
        assert!(event
            .message
            .starts_with("Readiness probe warning: Probe terminated redirects, Response body:"));
    }

    /// The kubelet's recorder queues (client-go `tools/record`): the caller
    /// never waits for the API server.
    #[tokio::test]
    async fn emit_event_does_not_write_on_the_callers_task() {
        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_event_recorder(Arc::clone(&storage));
        let mut pod = Pod::new("queued-event", PodSpec::default());
        pod.metadata.namespace = Some("default".to_string());

        runtime
            .emit_event(
                &pod,
                None,
                "Queued",
                kubernetes_rs_common::resources::EventType::Normal,
                "m",
            )
            .await;

        let written: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
        assert!(written.is_empty(), "written inline");
        let obj = kubernetes_rs_kubelet_core::events::pod_object_reference(&pod);
        assert!(recorded(&storage, &obj, "Queued").await.is_some());
    }

    /// The `Unhealthy` event `prober.probe` records for one probe of `pod`.
    async fn unhealthy_message(probe_type: ProbeType, probe: &Probe) -> Option<String> {
        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_event_recorder(Arc::clone(&storage));
        let container = probe_test_container();
        let mut pod = Pod::new(
            "probe-events",
            PodSpec {
                containers: vec![container.clone()],
                ..Default::default()
            },
        );
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = "pod-uid".to_string();
        let _ = runtime.probe(probe_type, &pod, &container, "", probe).await;
        let obj =
            kubernetes_rs_kubelet_core::events::container_object_reference(&pod, &container.name);
        recorded(
            &storage,
            &obj,
            kubernetes_rs_kubelet_core::events::CONTAINER_UNHEALTHY,
        )
        .await
        .map(|e| e.message)
    }

    #[tokio::test]
    async fn failed_probe_records_unhealthy_with_the_prober_output() {
        let port = spawn_http_probe_redirect_server().await;
        let message =
            unhealthy_message(ProbeType::Liveness, &http_probe("/redirect-local", port)).await;
        assert_eq!(
            message.as_deref(),
            Some("Liveness probe failed: HTTP probe failed with statuscode: 500")
        );
    }

    #[tokio::test]
    async fn errored_probe_records_unhealthy_with_the_error() {
        let mut probe = http_probe("/healthz", 80);
        probe.http_get.as_mut().unwrap().port = IntOrString::String("missing".to_string());
        let message = unhealthy_message(ProbeType::Startup, &probe).await;
        assert_eq!(
            message.as_deref(),
            Some("Startup probe errored and resulted in unknown state: port missing not found")
        );
    }
    #[test]
    fn runtime_version_string_uses_cri_name_and_version() {
        // The k8s `containerRuntimeVersion` is `<runtime_name>://<runtime_version>`,
        // sourced from the CRI Version RPC — never a hardcoded literal.
        let v = v1::VersionResponse {
            version: "0.1.0".to_string(),
            runtime_name: "containerd-rs".to_string(),
            runtime_version: "0.1.2".to_string(),
            runtime_api_version: "v1".to_string(),
        };
        assert_eq!(format_runtime_version(&v), "containerd-rs://0.1.2");
    }

    /// `normalizeStatus` (status_manager.go): the pod's termination messages
    /// share `MaxPodTerminationMessageLogLength` (12 KiB) evenly between its
    /// containers, each keeping its head.
    #[tokio::test]
    async fn termination_messages_share_the_pod_limit() {
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cri.sock");
        fake.serve(&sock);
        let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
            .await
            .expect("connect to fake CRI");
        let containers = |prefix: &str, n: usize| -> Vec<Container> {
            (0..n)
                .map(|i| Container {
                    name: format!("{prefix}{i}"),
                    ..Default::default()
                })
                .collect()
        };
        let mut pod = Pod::new(
            "web",
            PodSpec {
                containers: containers("app", 4),
                init_containers: Some(containers("init", 2)),
                ..Default::default()
            },
        );
        pod.metadata.uid = "uid-1".to_string();
        // Two dead instances: the older one is `lastState`.
        for (id, created_at) in [("c0", 1), ("c1", 2)] {
            fake.add_container(
                id,
                &[
                    (translate::labels::POD_UID, "uid-1"),
                    (translate::labels::CONTAINER_NAME, "app0"),
                ],
                v1::ContainerState::ContainerExited,
            );
            fake.set_created_at(id, created_at);
        }
        let log_dir = dir.path().join("default_web_uid-1/app0");
        std::fs::create_dir_all(&log_dir).unwrap();
        let message = format!("{}{}", "a".repeat(2048), "b".repeat(2048));
        std::fs::write(log_dir.join("0-termination-log"), message).unwrap();

        let statuses = runtime.get_container_statuses(&pod).await.unwrap();

        for state in [&statuses[0].state, &statuses[0].last_state] {
            let terminated = state.as_ref().unwrap().terminated.as_ref();
            assert_eq!(
                terminated.unwrap().message.as_deref(),
                Some("a".repeat(2048).as_str()),
                "12 KiB over 6 containers"
            );
        }
    }

    #[test]
    fn find_container_searches_regular_and_init() {
        let spec = PodSpec {
            containers: vec![Container {
                name: "app".to_string(),
                ..Default::default()
            }],
            init_containers: Some(vec![Container {
                name: "setup".to_string(),
                termination_message_policy: Some("FallbackToLogsOnError".to_string()),
                ..Default::default()
            }]),
            ..Default::default()
        };
        let pod = Pod::new("web", spec);
        assert_eq!(
            find_container(&pod, "app").map(|c| c.name.as_str()),
            Some("app")
        );
        assert_eq!(
            find_container(&pod, "setup").and_then(|c| c.termination_message_policy.as_deref()),
            Some("FallbackToLogsOnError")
        );
        assert!(find_container(&pod, "missing").is_none());
    }

    #[test]
    fn restartable_init_container_is_detected_by_per_container_restart_policy() {
        let regular = Container {
            name: "init".to_string(),
            image: "busybox".to_string(),
            ..Default::default()
        };
        let sidecar = Container {
            name: "sidecar".to_string(),
            image: "busybox".to_string(),
            restart_policy: Some("Always".to_string()),
            ..Default::default()
        };

        assert!(!is_restartable_init_container(&regular));
        assert!(is_restartable_init_container(&sidecar));
    }

    #[test]
    fn read_log_tail_parses_cri_framing_and_limits_lines() {
        // Upstream readLastStringFromContainerLogs strips CRI log framing before
        // returning the tail (pkg/kubelet/kuberuntime/kuberuntime_container.go:591).
        // read_log_tail must do the same via kubernetes_rs_cri::stream::read_log_file.
        let dir = tempfile::tempdir().unwrap();

        // CRI-formatted log: only the message part after stripping framing should appear.
        let cri_path = dir.path().join("cri.log");
        let cri_log = "2024-01-01T00:00:00.000000000Z stdout F DONE\n";
        std::fs::write(&cri_path, cri_log).unwrap();
        let tail = read_log_tail(cri_path.to_str().unwrap()).unwrap();
        assert_eq!(tail, "DONE\n", "CRI framing must be stripped");

        // Tail-lines cap: more than MAX_TERMINATION_MESSAGE_LOG_LINES lines → only
        // the last MAX lines are returned. Build 100 CRI-formatted lines, then ask
        // for the last 80 (= MAX_TERMINATION_MESSAGE_LOG_LINES).
        let many_path = dir.path().join("many.log");
        let mut many_log = String::new();
        for i in 0..100u32 {
            many_log.push_str(&format!(
                "2024-01-01T00:00:00.000000000Z stdout F line{}\n",
                i
            ));
        }
        std::fs::write(&many_path, &many_log).unwrap();
        let tail = read_log_tail(many_path.to_str().unwrap()).unwrap();
        // last 80 lines: line20..line99
        assert!(
            tail.starts_with("line20\n"),
            "tail must start at line20, got: {}",
            &tail[..20.min(tail.len())]
        );
        assert!(tail.ends_with("line99\n"));

        // Missing / empty logs yield None.
        assert!(read_log_tail(dir.path().join("nope.log").to_str().unwrap()).is_none());
        let empty = dir.path().join("empty.log");
        std::fs::write(&empty, "").unwrap();
        assert!(read_log_tail(empty.to_str().unwrap()).is_none());
    }

    #[test]
    fn service_env_derives_port_from_actual_service_port() {
        let map: HashMap<String, String> =
            service_env_vars("10.96.0.1", "8080").into_iter().collect();
        let get = |k: &str| map.get(k).map(String::as_str);

        // Link-var names embed the actual port, never a hardcoded 443.
        assert!(!map.keys().any(|k| k.contains("443")));
        assert_eq!(
            get("KUBERNETES_PORT_8080_TCP"),
            Some("tcp://10.96.0.1:8080")
        );
        assert_eq!(get("KUBERNETES_PORT_8080_TCP_PROTO"), Some("tcp"));
        assert_eq!(get("KUBERNETES_PORT_8080_TCP_PORT"), Some("8080"));
        assert_eq!(get("KUBERNETES_PORT_8080_TCP_ADDR"), Some("10.96.0.1"));
        assert_eq!(get("KUBERNETES_PORT"), Some("tcp://10.96.0.1:8080"));

        // Core + named-port alias (the Service port is named "https").
        assert_eq!(get("KUBERNETES_SERVICE_HOST"), Some("10.96.0.1"));
        assert_eq!(get("KUBERNETES_SERVICE_PORT"), Some("8080"));
        assert_eq!(get("KUBERNETES_SERVICE_PORT_HTTPS"), Some("8080"));
    }

    /// Regression test for NC failures:
    ///   "[sig-node] Sysctls … should support sysctls [Environment:NotInUserNS]"
    ///   "[sig-node] Sysctls … should support sysctls with slashes as separator"
    ///
    /// Both tests use `WaitForErrorEventOrSuccess` (test/e2e/framework/pod/pod_client.go:328)
    /// to detect pod start. That function watches pod Events and returns on the
    /// first event whose reason is one of:
    ///   - `"Started"` (container started successfully)
    ///   - `"Failed"`  (container start failed)
    ///   - `"Killing"` (container is being killed)
    ///   - `"SysctlForbidden"` (sysctl admission rejected the pod)
    ///
    /// Without a `Started` event the function spins until the context times out
    /// (→ `context deadline exceeded` at sysctl.go:99 / sysctl.go:209) even when
    /// the container is running fine. This test verifies that the `ContainerRuntime`
    /// event-emission machinery surfaces `Started` to a wired-up event recorder,
    /// which is the prerequisite for `create_and_start_container` to emit it.
    ///
    /// Upstream: `kuberuntime_container.go:298`
    ///   m.recordContainerEvent(ctx, pod, container, containerID,
    ///       v1.EventTypeNormal, events.StartedContainer, "Container started")
    #[tokio::test]
    async fn started_event_is_emitted_via_emit_event_and_visible_to_conformance_watcher() {
        use kubernetes_rs_common::resources::pod::PodSpec;

        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_event_recorder(Arc::clone(&storage));

        let mut pod = Pod::new(
            "sysctl-test",
            PodSpec {
                containers: vec![kubernetes_rs_common::resources::pod::Container {
                    name: "app".to_string(),
                    image: "busybox".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = "sysctl-test-uid".to_string();

        // Simulate what create_and_start_container now does after start_container
        // succeeds: emit the "Started" event so WaitForErrorEventOrSuccess can
        // return instead of timing out.
        runtime
            .emit_event(
                &pod,
                Some("app"),
                kubernetes_rs_kubelet_core::events::STARTED_CONTAINER,
                kubernetes_rs_common::resources::EventType::Normal,
                "Started container app",
            )
            .await;

        // Verify the event is visible to a WaitForErrorEventOrSuccess-style watcher:
        // search for a "Started" reason event on this pod.
        let obj = kubernetes_rs_kubelet_core::events::container_object_reference(&pod, "app");
        let ev: Event = recorded(
            &storage,
            &obj,
            kubernetes_rs_kubelet_core::events::STARTED_CONTAINER,
        )
        .await
        .expect(
            "Started event must be present so WaitForErrorEventOrSuccess can return; \
             without it NC sysctl tests time out with `context deadline exceeded`",
        );
        assert_eq!(
            ev.reason,
            kubernetes_rs_kubelet_core::events::STARTED_CONTAINER,
            "reason must be \"Started\""
        );
        assert_eq!(
            ev.event_type,
            kubernetes_rs_common::resources::EventType::Normal
        );
        // Container-scoped: fieldPath must identify the specific container.
        assert_eq!(
            ev.involved_object.field_path.as_deref(),
            Some("spec.containers{app}")
        );
    }

    /// Companion test for the Created event emitted before StartContainer.
    /// Upstream `kuberuntime_container.go:290`:
    ///   m.recordContainerEvent(…, events.CreatedContainer, "Container created")
    #[tokio::test]
    async fn created_event_is_emitted_via_emit_event() {
        use kubernetes_rs_common::resources::pod::PodSpec;

        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_event_recorder(Arc::clone(&storage));

        let mut pod = Pod::new(
            "sysctl-created",
            PodSpec {
                containers: vec![kubernetes_rs_common::resources::pod::Container {
                    name: "app".to_string(),
                    image: "busybox".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = "sysctl-created-uid".to_string();

        runtime
            .emit_event(
                &pod,
                Some("app"),
                kubernetes_rs_kubelet_core::events::CREATED_CONTAINER,
                kubernetes_rs_common::resources::EventType::Normal,
                "Created container app",
            )
            .await;

        let obj = kubernetes_rs_kubelet_core::events::container_object_reference(&pod, "app");
        let ev: Event = recorded(
            &storage,
            &obj,
            kubernetes_rs_kubelet_core::events::CREATED_CONTAINER,
        )
        .await
        .expect("Created event must be present");
        assert_eq!(
            ev.reason,
            kubernetes_rs_kubelet_core::events::CREATED_CONTAINER
        );
        assert_eq!(
            ev.event_type,
            kubernetes_rs_common::resources::EventType::Normal
        );
    }

    /// #1554: a failed postStart lifecycle hook must kill the container and
    /// record a `FailedPostStartHook` **Warning** event, then fail the container
    /// start — mirroring upstream `startContainer`
    /// (`kuberuntime_container.go:319-335`), which records the event, calls
    /// `killContainer`, and returns `ErrPostStartHook`.
    ///
    /// This drives `fail_post_start_hook` directly (the full
    /// `create_and_start_container` path needs a live CRI): it asserts the
    /// Warning event lands with the generic, secret-safe message and that the
    /// returned error is the `PostStartHookError`, which the callers propagate
    /// via `?` to fail the start.
    #[tokio::test]
    async fn sandbox_handler_resolves_pod_runtime_class() {
        use kubernetes_rs_common::resources::RuntimeClass;
        let storage = Arc::new(StorageBackend::new_memory());
        storage
            .create(
                &kubernetes_rs_storage::build_key("runtimeclasses", None, "gvisor"),
                &RuntimeClass::new("gvisor", "runsc"),
            )
            .await
            .unwrap();
        let vm = kubernetes_rs_kubelet_runtime::volumes::VolumeManager::new_with_recording_empty_dir_mounts(
            "/tmp/kubernetes-rs-test-vols".to_string(),
            Some(storage),
            kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
        );
        let rt = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_volumes(vm);
        let mk = |rc: Option<&str>| {
            Pod::new(
                "p",
                PodSpec {
                    runtime_class_name: rc.map(str::to_string),
                    ..Default::default()
                },
            )
        };
        // `kuberuntime_sandbox.go:58` LookupRuntimeHandler(pod.Spec.RuntimeClassName)
        assert_eq!(
            rt.sandbox_runtime_handler(&mk(Some("gvisor")))
                .await
                .unwrap(),
            "runsc"
        );
        // No class resolves to "" (`runtimeclass_manager.go:61-65`: "The default
        // RuntimeClass always resolves to the empty runtime handler"); no
        // node-level CONTAINER_RUNTIME_HANDLER fallback (#3263).
        assert_eq!(rt.sandbox_runtime_handler(&mk(None)).await.unwrap(), "");
        assert_eq!(rt.sandbox_runtime_handler(&mk(Some(""))).await.unwrap(), "");
        // Missing RuntimeClass fails the sandbox (`kuberuntime_sandbox.go:60-63`).
        assert!(rt.sandbox_runtime_handler(&mk(Some("nope"))).await.is_err());
    }

    /// `getPodRuntimeHandler` (`kuberuntime_container.go:177-190`) and
    /// `EnsureImageExists` (`images/image_manager.go:194`).
    #[tokio::test]
    async fn image_runtime_handler_follows_gate_and_pod_class() {
        use kubernetes_rs_common::feature_gates::{with_feature, Feature};
        use kubernetes_rs_common::resources::RuntimeClass;
        let storage = Arc::new(StorageBackend::new_memory());
        storage
            .create(
                &kubernetes_rs_storage::build_key("runtimeclasses", None, "gvisor"),
                &RuntimeClass::new("gvisor", "runsc"),
            )
            .await
            .unwrap();
        let vm = kubernetes_rs_kubelet_runtime::volumes::VolumeManager::new_with_recording_empty_dir_mounts(
            "/tmp/kubernetes-rs-test-vols".to_string(),
            Some(storage),
            kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
        );
        let rt = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_volumes(vm);
        let mk = |rc: Option<&str>| {
            Pod::new(
                "p",
                PodSpec {
                    runtime_class_name: rc.map(str::to_string),
                    ..Default::default()
                },
            )
        };
        {
            // Gate off (default): always "" (no node-default fallback).
            let _g = with_feature(Feature::RuntimeClassInImageCriApi, false);
            assert_eq!(
                rt.pod_runtime_handler(Some(&mk(Some("gvisor"))))
                    .await
                    .unwrap(),
                ""
            );
        }
        let _g = with_feature(Feature::RuntimeClassInImageCriApi, true);
        assert_eq!(
            rt.pod_runtime_handler(Some(&mk(Some("gvisor"))))
                .await
                .unwrap(),
            "runsc"
        );
        // No class (or empty) passes "".
        assert_eq!(rt.pod_runtime_handler(Some(&mk(None))).await.unwrap(), "");
        assert_eq!(
            rt.pod_runtime_handler(Some(&mk(Some("")))).await.unwrap(),
            ""
        );
        assert_eq!(rt.pod_runtime_handler(None).await.unwrap(), "");
        // Missing class errors.
        assert!(rt
            .pod_runtime_handler(Some(&mk(Some("nope"))))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn pod_dns_empty_resolv_conf_uses_node_ip_family_for_localhost() {
        use kubernetes_rs_common::resources::pod::PodSpec;
        // dns.go:431-447: --resolv-conf="" appends ::1 per IPv6 node IP and
        // 127.0.0.1 per IPv4 node IP.
        let rt = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_resolv_conf("")
        .with_node_ips(vec!["fd00::1".to_string()]);
        let pod = Pod::new(
            "p",
            PodSpec {
                dns_policy: Some("Default".to_string()),
                ..Default::default()
            },
        );
        let dns = rt.pod_dns(&pod).await.unwrap();
        assert_eq!(dns.servers, vec!["::1".to_string()]);
    }

    #[tokio::test]
    async fn pod_dns_without_a_cluster_domain_adds_no_search_domains() {
        use kubernetes_rs_common::resources::pod::PodSpec;
        // dns.go:405-413: the `<ns>.svc.<domain>` searches only with a domain.
        let rt = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_resolv_conf("")
        .with_cluster_dns("10.0.0.10", "");
        let pod = Pod::new("p", PodSpec::default());
        let dns = rt.pod_dns(&pod).await.unwrap();
        assert_eq!(dns.servers, vec!["10.0.0.10".to_string()]);
        assert_eq!(dns.searches, Vec::<String>::new());
    }

    #[tokio::test]
    async fn failed_post_start_hook_emits_event_and_returns_error() {
        use kubernetes_rs_common::resources::pod::PodSpec;

        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = CriContainerRuntime::connect(
            "/tmp/kubernetes-rs-test-missing-cri.sock",
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap()
        .with_event_recorder(Arc::clone(&storage));

        let mut pod = Pod::new(
            "poststart-fail",
            PodSpec {
                containers: vec![kubernetes_rs_common::resources::pod::Container {
                    name: "app".to_string(),
                    image: "busybox".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = "poststart-fail-uid".to_string();
        let container = pod.spec.as_ref().unwrap().containers[0].clone();

        // The CRI socket is absent, so the best-effort kill fails silently — the
        // event + returned error contract is what matters here.
        let err = runtime
            .fail_post_start_hook(
                &pod,
                &container,
                "container-abc123",
                anyhow::anyhow!("exec hook exited 1"),
            )
            .await;

        // Returned error is the PostStartHookError callers propagate to fail the
        // start (upstream `ErrPostStartHook`).
        assert!(
            err.to_string().contains("PostStartHookError"),
            "must return PostStartHookError, got: {err}"
        );

        // A FailedPostStartHook Warning event was recorded, with the generic
        // message (upstream keeps the handler error out to avoid secret leaks).
        let obj = kubernetes_rs_kubelet_core::events::container_object_reference(&pod, "app");
        let ev: Event = recorded(
            &storage,
            &obj,
            kubernetes_rs_kubelet_core::events::FAILED_POST_START_HOOK,
        )
        .await
        .expect("FailedPostStartHook event must be recorded");
        assert_eq!(
            ev.reason,
            kubernetes_rs_kubelet_core::events::FAILED_POST_START_HOOK
        );
        assert_eq!(
            ev.event_type,
            kubernetes_rs_common::resources::EventType::Warning
        );
        assert_eq!(
            ev.message, "PostStartHook failed",
            "message must be generic (no handler output) so a hook can't leak secrets"
        );
        assert_eq!(
            ev.involved_object.field_path.as_deref(),
            Some("spec.containers{app}")
        );
    }

    /// Regression test for NC "[sig-node] InitContainer [NodeConformance]
    /// should not start app containers if init containers fail on a
    /// RestartAlways pod" (init_container.go:440).
    ///
    /// Scenario: pod with init1 (failing/retrying) + init2 (never started).
    /// `statuses_for` synthesises a `Waiting{"ContainerCreating"}` status for
    /// init2 because the CRI has never created it.  After
    /// `fix_not_started_init_waiting_reason` that must become
    /// `Waiting{"PodInitializing"}`, matching upstream's default
    /// (`kubelet_pods.go:2431-2433`).
    #[test]
    fn second_init_container_not_started_shows_pod_initializing() {
        // init1 is failing (CrashLoopBackOff), init2 was never submitted to the
        // CRI so `statuses_for` returns it as Waiting{"ContainerCreating"}.
        let mut statuses = vec![
            // init1: already has a real CRI-derived reason — must be unchanged.
            ContainerStatus {
                name: "init1".to_string(),
                ready: false,
                restart_count: 2,
                state: Some(ContainerState {
                    waiting: Some(ContainerStateWaiting {
                        reason: Some("CrashLoopBackOff".to_string()),
                        message: Some("back-off restarting failed container".to_string()),
                    }),
                    ..Default::default()
                }),
                last_state: Some(ContainerState {
                    terminated: Some(ContainerStateTerminated {
                        exit_code: 1,
                        signal: None,
                        reason: Some("Error".to_string()),
                        message: None,
                        started_at: None,
                        finished_at: None,
                        container_id: None,
                    }),
                    ..Default::default()
                }),
                ..waiting_status("init1")
            },
            // init2: synthesised by `waiting_status` — ContainerCreating must
            // be replaced with PodInitializing.
            waiting_status("init2"),
        ];

        // Before the fix, init2 has ContainerCreating — verify the pre-fix
        // state so the test documents the regression it catches.
        match &statuses[1].state {
            Some(ContainerState {
                waiting: Some(ContainerStateWaiting { reason, .. }),
                ..
            }) => {
                assert_eq!(
                    reason.as_deref(),
                    Some("ContainerCreating"),
                    "pre-fix: waiting_status produces ContainerCreating"
                );
            }
            _ => panic!("init2 should start as Waiting"),
        }

        fix_not_started_init_waiting_reason(&mut statuses);

        // After the fix: init1's CrashLoopBackOff reason is preserved.
        match &statuses[0].state {
            Some(ContainerState {
                waiting: Some(ContainerStateWaiting { reason, .. }),
                ..
            }) => {
                assert_eq!(
                    reason.as_deref(),
                    Some("CrashLoopBackOff"),
                    "init1 CrashLoopBackOff must not be changed"
                );
            }
            _ => panic!("init1 should still be Waiting/CrashLoopBackOff"),
        }

        // After the fix: init2 reports PodInitializing, not ContainerCreating.
        match &statuses[1].state {
            Some(ContainerState {
                waiting: Some(ContainerStateWaiting { reason, .. }),
                ..
            }) => {
                assert_eq!(
                    reason.as_deref(),
                    Some("PodInitializing"),
                    "init2 (never started) must be Waiting/PodInitializing, not ContainerCreating"
                );
            }
            _ => panic!("init2 should be Waiting/PodInitializing after fix"),
        }
    }

    /// `handlerRunner.Run` puts no deadline on a hook: exec is
    /// `RunInContainer(ctx, id, cmd, 0)` (pkg/kubelet/lifecycle/handlers.go),
    /// and `ExecSync` sets none for a timeout of 0 (cri-client
    /// remote_runtime.go:508-516). preStop is bounded by the grace period in
    /// `executePreStopHook`, not here.
    #[tokio::test(start_paused = true)]
    async fn exec_lifecycle_hook_has_no_deadline_of_its_own() {
        use kubernetes_rs_common::resources::pod::ExecAction;
        use std::time::Duration;
        use tokio::io::AsyncReadExt;

        // Spawn a Unix socket server that accepts connections but never sends
        // any data back — simulates a containerd process stuck inside ExecSync
        // (e.g. waiting for a subprocess that never exits).
        let tmp = tempfile::tempdir().unwrap();
        let sock_path = tmp.path().join("hanging-cri.sock");

        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                // Drain whatever the client sends but never reply.
                let mut buf = vec![0u8; 4096];
                loop {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            }
        });

        let runtime = CriContainerRuntime::connect(
            sock_path.to_str().unwrap(),
            "/tmp/kubernetes-rs-test-logs",
        )
        .await
        .unwrap();

        let (pod, container) = lifecycle_test_pod_and_container();
        let handler = kubernetes_rs_common::resources::pod::LifecycleHandler {
            exec: Some(ExecAction {
                command: vec!["sh".to_string(), "-c".to_string(), "exit 0".to_string()],
            }),
            http_get: None,
            tcp_socket: None,
            sleep: None,
        };

        // Spawn the handler call so we can advance simulated time while it is
        // blocked on the unresponsive CRI socket.
        let handle = tokio::spawn(async move {
            runtime
                .run_lifecycle_handler(&pod, &container, "container-abc123", &handler)
                .await
        });

        // Yield enough times to let the spawned task connect to the socket and
        // reach the exec_sync await point before we advance the clock.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        tokio::time::advance(Duration::from_secs(3600)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        assert!(!handle.is_finished(), "the hook is still running");
        handle.abort();
    }

    /// Port of `TestToKubeContainerImageVolumes`
    /// (`kuberuntime_manager_test.go:3717-3783`).
    #[test]
    fn to_kube_container_image_volumes_cases() {
        use kubernetes_rs_common::resources::pod::VolumeMount;
        let spec1 = v1::ImageSpec {
            image: "image-1".into(),
            ..Default::default()
        };
        let spec2 = v1::ImageSpec {
            image: "image-2".into(),
            ..Default::default()
        };
        let container = |names: &[&str]| Container {
            volume_mounts: Some(
                names
                    .iter()
                    .map(|n| VolumeMount {
                        name: n.to_string(),
                        mount_path: format!("/{n}"),
                        read_only: None,
                        sub_path: None,
                        sub_path_expr: None,
                        mount_propagation: None,
                        recursive_read_only: None,
                    })
                    .collect(),
            ),
            ..Default::default()
        };

        // "empty volumes"
        let none = ImageVolumePulls::new();
        assert!(
            to_kube_container_image_volumes(&none, &Container::default())
                .unwrap()
                .is_empty()
        );

        // "multiple volumes"
        let mut pulls = ImageVolumePulls::new();
        pulls.insert("volume-1".into(), Ok(spec1.clone()));
        pulls.insert("volume-2".into(), Ok(spec2.clone()));
        let got =
            to_kube_container_image_volumes(&pulls, &container(&["volume-1", "volume-2"])).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got["volume-1"], spec1);
        assert_eq!(got["volume-2"], spec2);

        // "not matching volume"
        let mut other = ImageVolumePulls::new();
        other.insert("different".into(), Ok(spec1.clone()));
        assert!(
            to_kube_container_image_volumes(&other, &container(&["volume-1"]))
                .unwrap()
                .is_empty()
        );

        // "error in pull result": the container that mounts it fails, with
        // the pull error verbatim; a container that does not still starts.
        let mut failed = ImageVolumePulls::new();
        failed.insert(
            "volume-1".into(),
            Err(Arc::new(anyhow::anyhow!("pull failed"))),
        );
        let err = to_kube_container_image_volumes(&failed, &container(&["volume-1"])).unwrap_err();
        assert_eq!(err.to_string(), "pull failed");
        assert!(to_kube_container_image_volumes(&failed, &container(&["x"]))
            .unwrap()
            .is_empty());
    }

    /// `getImageVolumes`' `"multiple volumes but one failed to pull"` case
    /// (`kuberuntime_manager_test.go:3846-3855`): the Never-policy failure
    /// stays the typed `ErrImageNeverPull` the kubelet maps to a waiting
    /// reason, with upstream's message.
    #[test]
    fn a_never_pull_failure_keeps_its_type_and_message() {
        use kubernetes_rs_common::resources::pod::VolumeMount;
        let mut pulls = ImageVolumePulls::new();
        pulls.insert(
            "volume-2".into(),
            Err(Arc::new(anyhow::Error::new(
                kubernetes_rs_kubelet_runtime::lifecycle::ImageNeverPullError {
                    image: "image".into(),
                },
            ))),
        );
        let c = Container {
            volume_mounts: Some(vec![VolumeMount {
                name: "volume-2".into(),
                mount_path: "/v".into(),
                read_only: None,
                sub_path: None,
                sub_path_expr: None,
                mount_propagation: None,
                recursive_read_only: None,
            }]),
            ..Default::default()
        };
        let err = to_kube_container_image_volumes(&pulls, &c).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"Container image "image" is not present with pull policy of Never"#
        );
        assert_eq!(
            kubernetes_rs_kubelet_runtime::lifecycle::reason_from_anyhow(&err),
            Some("ErrImageNeverPull")
        );
    }

    /// An image volume's `GetPath` is empty (`image.go:83`) so its entry in
    /// the volume-path map must not be taken for a volume root that every
    /// absolute subPath mount "lives under".
    #[test]
    fn an_empty_volume_root_is_not_a_sub_path_root() {
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("not-created");
        let host_paths = std::collections::HashMap::from([("img".to_string(), String::new())]);
        let cfg = v1::ContainerConfig {
            mounts: vec![v1::Mount {
                host_path: missing.to_string_lossy().to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };
        create_sub_path_dirs("c", &host_paths, &cfg);
        assert!(!missing.exists());
    }
}

/// `killContainer` (`kuberuntime_container.go:844-909`), for a pod kill and for
/// the failed postStart hook of `startContainer` (`:319-335`).
mod kill_container_events {
    use kubernetes_rs_common::resources::pod::{ExecAction, Lifecycle, LifecycleHandler, PodSpec};
    use kubernetes_rs_common::resources::{Container, Event, Pod};
    use kubernetes_rs_cri::fake::FakeCri;
    use kubernetes_rs_cri::v1;
    use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::CriContainerRuntime;
    use kubernetes_rs_storage::{Storage, StorageBackend};
    use std::sync::Arc;

    fn pod(lifecycle: Option<Lifecycle>) -> Pod {
        let mut pod = Pod::new(
            "p",
            PodSpec {
                containers: vec![Container {
                    name: "app".to_string(),
                    image: "busybox".to_string(),
                    lifecycle,
                    ..Default::default()
                }],
                termination_grace_period_seconds: Some(30),
                ..Default::default()
            },
        );
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = "uid-1".to_string();
        pod
    }

    async fn runtime() -> (
        FakeCri,
        CriContainerRuntime,
        Arc<StorageBackend>,
        tempfile::TempDir,
    ) {
        let fake = FakeCri::new();
        let labels = [
            ("io.kubernetes.pod.uid", "uid-1"),
            ("io.kubernetes.pod.name", "p"),
            ("io.kubernetes.pod.namespace", "default"),
            ("io.kubernetes.container.name", "app"),
        ];
        fake.add_sandbox("sb", &labels[..3]);
        fake.add_container_in_sandbox("c1", "sb", &labels, v1::ContainerState::ContainerRunning);
        let tmp = tempfile::tempdir().unwrap();
        let sock = tmp.path().join("fake-cri.sock");
        fake.serve(&sock);
        let storage = Arc::new(StorageBackend::new_memory());
        let rt = CriContainerRuntime::connect(&sock, tmp.path().to_str().unwrap())
            .await
            .unwrap()
            .with_event_recorder(storage.clone());
        (fake, rt, storage, tmp)
    }

    /// The messages of the stored `Killing` events; recording does not block
    /// the kill, so wait for them.
    async fn killing(storage: &StorageBackend) -> Vec<String> {
        for _ in 0..100 {
            let events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
            let messages: Vec<String> = events
                .into_iter()
                .filter(|e| e.reason == "Killing")
                .map(|e| e.message)
                .collect();
            if !messages.is_empty() {
                return messages;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        Vec::new()
    }

    #[tokio::test]
    async fn a_pod_kill_records_killing() {
        let (_fake, rt, storage, _tmp) = runtime().await;

        rt.stop_pod_for(&pod(None), 30).await.unwrap();

        assert_eq!(killing(&storage).await, ["Stopping container app"]);
    }

    #[tokio::test]
    async fn a_failed_post_start_hook_kills_with_kill_container() {
        let (fake, rt, storage, _tmp) = runtime().await;
        let pod = pod(Some(Lifecycle {
            pre_stop: Some(LifecycleHandler {
                exec: Some(ExecAction {
                    command: vec!["/bin/prestop".to_string()],
                }),
                http_get: None,
                tcp_socket: None,
                sleep: None,
            }),
            post_start: None,
            stop_signal: None,
        }));
        let container = pod.spec.as_ref().unwrap().containers[0].clone();

        rt.fail_post_start_hook(&pod, &container, "c1", anyhow::anyhow!("boom"))
            .await;

        assert!(
            fake.called().contains(&"ExecSync".to_string()),
            "the preStop hook runs"
        );
        assert_eq!(fake.stop_timeouts(), [30]);
        assert_eq!(killing(&storage).await, ["FailedPostStartHook"]);
    }
}
