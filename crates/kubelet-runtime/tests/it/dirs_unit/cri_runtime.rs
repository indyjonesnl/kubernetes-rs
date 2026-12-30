//! Unit tests moved from `src/cri_runtime/mod.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::{
        CriContainerRuntime, CriRuntimeError,
    };
}

mod fake_cri_tests {
    //! CRI-less tests: `CriContainerRuntime` against an in-process fake
    //! `RuntimeService` (`kubernetes_rs_cri::fake`), covering the stale-incarnation
    //! paths of issue #1115 without containerd.
    //!
    //! Upstream parity: `computePodActions` (`pkg/kubelet/kuberuntime/
    //! kuberuntime_manager.go`) decides from the runtime's per-pod container
    //! statuses, which are fetched by pod UID. A same-name pod with a NEW uid must
    //! not see the old incarnation's containers.

    use kubernetes_rs_cri::fake::FakeCri;
    use kubernetes_rs_cri::v1::ContainerState;
    use kubernetes_rs_kubelet_runtime::cri_runtime::translate::labels;
    use kubernetes_rs_kubelet_runtime::cri_runtime::CriContainerRuntime;

    async fn runtime_on(fake: &FakeCri) -> (CriContainerRuntime, tempfile::TempDir) {
        let tmp = tempfile::tempdir().unwrap();
        let sock = tmp.path().join("fake-cri.sock");
        fake.serve(&sock);
        let rt = CriContainerRuntime::connect(&sock, tmp.path().to_str().unwrap())
            .await
            .unwrap();
        (rt, tmp)
    }

    /// `updateContainerResources` sends what `generateContainerResources`
    /// builds (kuberuntime_container.go:411-420): everything the create path
    /// sets, so a resize keeps the OOM score adjustment and recomputes the swap
    /// limit for the new memory request.
    #[tokio::test]
    async fn a_resize_sends_the_create_path_resources() {
        use kubernetes_rs_kubelet_runtime::swap_util::{SwapBehavior, SwapEnvironment};
        const GI: u64 = 1 << 30;
        let fake = FakeCri::new();
        let (rt, _tmp) = runtime_on(&fake).await;
        let rt = rt.with_swap_environment(SwapEnvironment {
            behavior: SwapBehavior::from_config("LimitedSwap"),
            swap_controller_available: true,
            cgroup2_unified: true,
            memory_capacity: 40 * GI,
            swap_capacity: 5 * GI,
        });
        // Burstable: request below limit.
        let pod: kubernetes_rs_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{"name": "c", "image": "i", "resources": {
                "requests": {"memory": "8Gi"}, "limits": {"memory": "16Gi"},
            }}]},
        }))
        .unwrap();
        let container = &pod.spec.as_ref().unwrap().containers[0];

        rt.update_container_resources(&pod, container, Some("id-1"))
            .await
            .unwrap();

        let updates = fake.resource_updates();
        let linux = updates[0].linux.as_ref().unwrap();
        assert_eq!(updates[0].container_id, "id-1");
        assert_eq!(linux.memory_limit_in_bytes, 16 * GI as i64);
        // 8Gi / 40Gi of the 5Gi swap.
        assert_eq!(linux.unified["memory.swap.max"], GI.to_string());
        assert_ne!(linux.oom_score_adj, 0);
    }

    /// The pod total counts init containers too.
    #[tokio::test]
    async fn container_disk_usage_covers_init_containers() {
        let fake = FakeCri::new();
        let (rt, _tmp) = runtime_on(&fake).await;
        let pod: kubernetes_rs_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {
                "initContainers": [{"name": "setup", "image": "i"}],
                "containers": [{"name": "c", "image": "i"}],
            },
        }))
        .unwrap();
        let usage = rt.container_disk_usage(&pod).await.unwrap();
        let names: Vec<_> = usage.iter().map(|u| u.name.as_str()).collect();
        assert_eq!(names, ["setup", "c"]);
    }

    /// Every file in `<pod log dir>/<name>` counts.
    #[tokio::test]
    async fn container_disk_usage_counts_every_attempts_log() {
        let fake = FakeCri::new();
        let (rt, tmp) = runtime_on(&fake).await;
        let pod: kubernetes_rs_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{"name": "c", "image": "i"}]},
        }))
        .unwrap();
        let dir = tmp.path().join("default_p_u/c");
        std::fs::create_dir_all(&dir).unwrap();
        for name in [
            "0.log",
            "1.log",
            "1.log.20260101-000000",
            "1-termination-log",
        ] {
            std::fs::write(dir.join(name), "abc").unwrap();
        }
        let usage = rt.container_disk_usage(&pod).await.unwrap();
        assert_eq!(usage[0].log_bytes, 12);
    }

    /// A failed stats call must not read as an empty writable layer.
    #[tokio::test]
    async fn container_disk_usage_reports_a_stats_failure() {
        let fake = FakeCri::new();
        let (rt, _tmp) = runtime_on(&fake).await;
        let pod: kubernetes_rs_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{"name": "c", "image": "i"}]},
        }))
        .unwrap();
        assert_eq!(rt.container_disk_usage(&pod).await.unwrap().len(), 1);
        fake.fail_list_container_stats("boom");
        assert!(rt.container_disk_usage(&pod).await.is_err());
    }

    #[tokio::test]
    async fn container_exists_is_scoped_to_pod_uid_not_name() {
        // StatefulSet replacement: web-0 (uid-old) still has an exited "app"
        // container; web-0 (uid-new) has none yet.
        let fake = FakeCri::new();
        fake.add_container(
            "c-old",
            &[
                (labels::POD_UID, "uid-old"),
                (labels::CONTAINER_NAME, "app"),
            ],
            ContainerState::ContainerExited,
        );
        let (rt, _tmp) = runtime_on(&fake).await;

        assert!(rt.container_exists("uid-old", "app").await);
        assert!(
            !rt.container_exists("uid-new", "app").await,
            "new incarnation must not see the old incarnation's container"
        );
        assert!(
            !rt.container_exists("uid-old", "sidecar").await,
            "container name must also scope the match"
        );
    }

    #[tokio::test]
    async fn is_container_running_counts_only_running_and_scopes_by_uid() {
        let fake = FakeCri::new();
        let l = |uid: &'static str, name: &'static str| {
            [(labels::POD_UID, uid), (labels::CONTAINER_NAME, name)]
        };
        fake.add_container("a", &l("uid-old", "app"), ContainerState::ContainerRunning);
        fake.add_container("b", &l("uid-new", "init"), ContainerState::ContainerCreated);
        fake.add_container("c", &l("uid-new", "done"), ContainerState::ContainerExited);
        let (rt, _tmp) = runtime_on(&fake).await;

        // Old incarnation's running container is invisible to the new uid.
        assert!(rt.is_container_running("uid-old", "app").await.unwrap());
        assert!(!rt.is_container_running("uid-new", "app").await.unwrap());
        // CREATED was never started (`ShouldContainerBeRestarted` restarts it).
        assert!(!rt.is_container_running("uid-new", "init").await.unwrap());
        assert!(rt.is_container_created("uid-new", "init").await.unwrap());
        // EXITED is restartable, i.e. not alive.
        assert!(!rt.is_container_running("uid-new", "done").await.unwrap());
    }

    #[tokio::test]
    async fn has_terminated_containers_ignores_other_incarnations() {
        let fake = FakeCri::new();
        fake.add_container(
            "c-old",
            &[
                (labels::POD_UID, "uid-old"),
                (labels::CONTAINER_NAME, "app"),
            ],
            ContainerState::ContainerExited,
        );
        fake.add_container(
            "c-new",
            &[
                (labels::POD_UID, "uid-new"),
                (labels::CONTAINER_NAME, "app"),
            ],
            ContainerState::ContainerRunning,
        );
        let (rt, _tmp) = runtime_on(&fake).await;

        let mut pod_new = kubernetes_rs_common::resources::Pod::new("web-0", Default::default());
        pod_new.metadata.uid = "uid-new".to_string();
        assert!(
            !rt.has_terminated_containers(&pod_new).await,
            "old incarnation's exited container must not mark the new pod terminated"
        );
        let mut pod_old = pod_new.clone();
        pod_old.metadata.uid = "uid-old".to_string();
        assert!(rt.has_terminated_containers(&pod_old).await);
    }

    // ---- Sandbox/container lifecycle against the fake's RPCs (#1115, #3884) ----
    //
    // Upstream parity: the fake mirrors `FakeRuntimeService`
    // (`staging/src/k8s.io/cri-api/pkg/apis/testing/fake_runtime_service.go`), and
    // the teardown sequence under test is `killPodWithSyncResult` ->
    // `StopPodSandbox` then `RemovePodSandbox` (`kuberuntime_manager.go`) with
    // containers stopped first (`killContainersWithSyncResult`).

    use kubernetes_rs_cri::v1;
    use kubernetes_rs_cri::CriClient;
    use kubernetes_rs_kubelet_runtime::cri_runtime::translate::{container_config, sandbox_config};

    fn pod(ns: &str, name: &str, uid: &str) -> kubernetes_rs_common::resources::Pod {
        let mut p = kubernetes_rs_common::resources::Pod::new(name, Default::default());
        p.metadata.namespace = Some(ns.to_string());
        p.metadata.uid = uid.to_string();
        p
    }

    /// A second raw client on the fake's socket, used to set up runtime state the
    /// way `start_pod` would (RunPodSandbox + CreateContainer + StartContainer).
    async fn setup_client(fake: &FakeCri) -> (CriClient, CriContainerRuntime, tempfile::TempDir) {
        let (rt, tmp) = runtime_on(fake).await;
        let cri = CriClient::connect(tmp.path().join("fake-cri.sock"))
            .await
            .unwrap();
        (cri, rt, tmp)
    }

    async fn run_pod_with_container(cri: &mut CriClient, p: &kubernetes_rs_common::resources::Pod) {
        let sb_cfg = sandbox_config(p, "/tmp/fake-logs");
        let sb = cri.run_pod_sandbox(sb_cfg.clone(), "").await.unwrap();
        let cfg = v1::ContainerConfig {
            metadata: Some(v1::ContainerMetadata {
                name: "app".into(),
                attempt: 0,
            }),
            labels: [
                (labels::POD_UID.to_string(), p.metadata.uid.clone()),
                (labels::CONTAINER_NAME.to_string(), "app".to_string()),
            ]
            .into(),
            ..Default::default()
        };
        let cid = cri.create_container(&sb, cfg, sb_cfg).await.unwrap();
        cri.start_container(&cid).await.unwrap();
    }

    /// A static pod and its mirror: `kube-scheduler-node-1` runs under the
    /// static pod's UID, but the pod the API shows (and every status, log and
    /// probe path reads back) is the mirror, which has its own UID (#5403).
    fn static_and_mirror() -> (
        kubernetes_rs_common::resources::Pod,
        kubernetes_rs_common::resources::Pod,
    ) {
        use kubernetes_rs_kubelet_runtime::static_pods::{
            CONFIG_HASH_ANNOTATION, CONFIG_MIRROR_ANNOTATION,
        };
        let mut sp = pod("kube-system", "kube-scheduler-node-1", "uid-static");
        sp.metadata
            .annotations
            .get_or_insert_with(Default::default)
            .insert(CONFIG_HASH_ANNOTATION.into(), "h1".into());
        let mut mirror = pod("kube-system", "kube-scheduler-node-1", "uid-mirror");
        mirror
            .metadata
            .annotations
            .get_or_insert_with(Default::default)
            .insert(CONFIG_MIRROR_ANNOTATION.into(), "h1".into());
        (sp, mirror)
    }

    // ---- A restart keeps the dead container (#5564) ----

    /// Seed one instance of `name` of pod `uid-r`, `created_at` nanoseconds.
    fn instance(fake: &FakeCri, id: &str, name: &str, state: ContainerState, created_at: i64) {
        instance_in(fake, "sb", id, name, state, created_at);
    }

    /// [`instance`] in the sandbox `sandbox`.
    fn instance_in(
        fake: &FakeCri,
        sandbox: &str,
        id: &str,
        name: &str,
        state: ContainerState,
        created_at: i64,
    ) {
        fake.add_full_container(v1::Container {
            id: id.into(),
            pod_sandbox_id: sandbox.into(),
            state: state as i32,
            created_at,
            metadata: Some(v1::ContainerMetadata {
                name: name.into(),
                attempt: created_at as u32 - 1,
            }),
            labels: [
                (labels::POD_UID.to_string(), "uid-r".to_string()),
                (labels::CONTAINER_NAME.to_string(), name.to_string()),
            ]
            .into(),
            ..Default::default()
        });
    }

    fn restart_pod() -> kubernetes_rs_common::resources::Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "uid-r"},
            "spec": {
                "initContainers": [{"name": "init", "image": "busybox"}],
                "containers": [{"name": "app", "image": "busybox"}]
            }
        }))
        .unwrap()
    }

    /// `convertToAPIContainerStatuses` (kubelet_pods.go): the newest instance
    /// is the status, the one before it is `lastState`, and the termination
    /// message of each is its own.
    #[tokio::test]
    async fn last_state_comes_from_the_dead_container() {
        let fake = FakeCri::new();
        // Upstream looks at two instances per name and no more
        // (`containerSeen`, kubelet_pods.go:2598).
        instance(&fake, "oldest", "app", ContainerState::ContainerExited, 1);
        instance(&fake, "old", "app", ContainerState::ContainerExited, 2);
        instance(&fake, "new", "app", ContainerState::ContainerRunning, 3);
        let (rt, _tmp) = runtime_on(&fake).await;

        let statuses = rt.get_container_statuses(&restart_pod()).await.unwrap();
        assert!(statuses[0]
            .container_id
            .as_deref()
            .unwrap()
            .ends_with("new"));
        assert_eq!(statuses[0].restart_count, 2);
        let last = statuses[0]
            .last_state
            .as_ref()
            .and_then(|s| s.terminated.as_ref())
            .expect("lastState.terminated");
        assert!(last.container_id.as_deref().unwrap().ends_with("old"));
    }

    /// Every lookup by name answers for the newest instance
    /// (`FindContainerStatusByName` over statuses sorted newest first), however
    /// the runtime orders its list.
    #[tokio::test]
    async fn lookups_by_name_take_the_newest_instance() {
        let fake = FakeCri::new();
        // Init: an old clean exit, listed first, then a running re-run.
        instance(&fake, "i0", "init", ContainerState::ContainerExited, 1);
        instance(&fake, "i1", "init", ContainerState::ContainerRunning, 2);
        // App: a stale never-started instance, then the newest one, exited.
        instance(&fake, "a0", "app", ContainerState::ContainerCreated, 1);
        instance(&fake, "a1", "app", ContainerState::ContainerExited, 2);
        let (rt, _tmp) = runtime_on(&fake).await;

        let (all_done, _, _) = rt.compute_init_container_actions(&restart_pod()).await;
        assert!(!all_done, "the newest init container is still running");
        assert!(!rt.is_container_running("uid-r", "app").await.unwrap());
    }

    /// A dead instance behind a running one is history, not a container that
    /// needs attention.
    #[tokio::test]
    async fn a_replaced_container_does_not_count_as_terminated() {
        let fake = FakeCri::new();
        instance(&fake, "old", "app", ContainerState::ContainerExited, 1);
        instance(&fake, "new", "app", ContainerState::ContainerRunning, 2);
        let (rt, _tmp) = runtime_on(&fake).await;
        assert!(!rt.has_terminated_containers(&restart_pod()).await);
    }

    /// `startContainer` (kuberuntime_container.go:224-245): attempt is the
    /// newest instance's plus one, the log is `<name>/<attempt>.log`
    /// (`buildContainerLogsPath`), and the dead instance stays.
    /// `pruneInitContainersBeforeStart` (:954-987) keeps only the newest dead
    /// init container; `removeContainer` (:1364) takes its logs with it.
    #[tokio::test]
    async fn a_restart_creates_the_next_attempt_and_keeps_the_dead_one() {
        let fake = FakeCri::new();
        fake.add_image("busybox:latest");
        fake.add_image("busybox");
        let (mut cri, rt, tmp) = setup_client(&fake).await;
        let pod = restart_pod();
        let app = pod.spec.as_ref().unwrap().containers[0].clone();
        let logs_dir = tmp.path().join("default_p_uid-r");
        let sb_cfg = sandbox_config(&pod, logs_dir.to_str().unwrap());
        cri.run_pod_sandbox(sb_cfg, "").await.unwrap();
        let none = Default::default();
        rt.start_container(&pod, &app, &none, None, None, None)
            .await
            .unwrap();
        let first = fake.containers();
        cri.stop_container(&first[0].0, 0).await.unwrap();

        rt.start_container(&pod, &app, &none, None, None, None)
            .await
            .unwrap();

        let all = fake.containers();
        assert_eq!(all.len(), 2, "the dead container is kept: {all:?}");
        let mut logs = Vec::new();
        for c in &all {
            logs.push(
                cri.container_status(&c.0, false)
                    .await
                    .unwrap()
                    .status
                    .unwrap()
                    .log_path,
            );
        }
        assert!(logs[0].ends_with("default_p_uid-r/app/0.log"), "{logs:?}");
        assert!(logs[1].ends_with("default_p_uid-r/app/1.log"), "{logs:?}");
        assert!(std::path::Path::new(&logs[1]).parent().unwrap().is_dir());
    }

    #[tokio::test]
    async fn garbage_collection_removes_the_logs_with_the_container() {
        let fake = FakeCri::new();
        let dir = tempfile::tempdir().unwrap();
        for (id, n) in [("old", 0), ("new", 1)] {
            let log = dir.path().join(format!("{n}.log"));
            std::fs::write(&log, "x").unwrap();
            fake.add_container_with_log_path(
                id,
                ContainerState::ContainerExited,
                log.to_str().unwrap(),
            );
        }
        std::fs::write(dir.path().join("0.log.20260101-000000"), "x").unwrap();
        fake.set_created_at("old", 1);
        fake.set_created_at("new", 2);
        let (rt, _tmp) = runtime_on(&fake).await;

        let removed = rt
            .garbage_collect_containers(&Default::default(), true, |_| false)
            .await
            .unwrap();

        assert_eq!(removed, 1);
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(left, ["1.log"]);
    }

    /// `podManager.TranslatePodUID` (pod_manager.go:266-278): the runtime knows
    /// a mirror pod by its static pod's UID, so the mirror resolves the static
    /// pod's sandbox and containers. Before the fix every lookup keyed by the
    /// mirror's UID found nothing and the mirror stayed ContainerCreating.
    #[tokio::test]
    async fn mirror_pod_resolves_the_static_pods_sandbox() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let (sp, mirror) = static_and_mirror();
        run_pod_with_container(&mut cri, &sp).await;

        // Without the static-pod table there is no translation (the old behaviour).
        assert!(rt.sandbox_id_for_pod(&mirror).await.unwrap().is_none());

        let static_pods = std::sync::Arc::new(std::sync::Mutex::new(
            [(
                kubernetes_rs_kubelet_runtime::static_pods::pod_full_name(&sp),
                sp.clone(),
            )]
            .into(),
        ));
        let rt = rt.with_static_pods(static_pods);
        assert_eq!(
            rt.sandbox_id_for_pod(&mirror).await.unwrap(),
            rt.sandbox_id_for_pod(&sp).await.unwrap(),
            "the mirror resolves the static pod's sandbox"
        );
        assert!(rt.sandbox_id_for_pod(&mirror).await.unwrap().is_some());
        assert!(rt.is_pod_running(&mirror).await.unwrap());
    }

    /// Only the mirror of the CURRENT static pod is translated (IsMirrorPodOf,
    /// pod_manager.go:306): a mirror of an older manifest (other config hash),
    /// a plain pod of the same name and a mirror of an unknown static pod keep
    /// their own UID.
    #[tokio::test]
    async fn only_the_current_static_pods_mirror_is_translated() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let (sp, mirror) = static_and_mirror();
        run_pod_with_container(&mut cri, &sp).await;
        let static_pods = std::sync::Arc::new(std::sync::Mutex::new(
            [(
                kubernetes_rs_kubelet_runtime::static_pods::pod_full_name(&sp),
                sp.clone(),
            )]
            .into(),
        ));
        let rt = rt.with_static_pods(static_pods);

        let mut stale = mirror.clone();
        stale
            .metadata
            .annotations
            .as_mut()
            .unwrap()
            .insert("kubernetes.io/config.mirror".into(), "old-hash".into());
        assert_eq!(rt.pod_uid(&stale), "uid-mirror");

        let mut plain = mirror.clone();
        plain.metadata.annotations = None;
        assert_eq!(rt.pod_uid(&plain), "uid-mirror");

        let mut other = mirror.clone();
        other.metadata.name = "kube-apiserver-node-1".into();
        assert_eq!(rt.pod_uid(&other), "uid-mirror");

        assert_eq!(rt.pod_uid(&mirror), "uid-static");
        assert_eq!(rt.pod_uid(&sp), "uid-static");
    }

    /// Two static pods can share a name across namespaces (pod identity is
    /// `(namespace, name)`, `GetPodFullName`); a mirror must translate to the
    /// static pod of ITS namespace (the table is keyed by `GetPodFullName`).
    #[tokio::test]
    async fn mirror_translation_is_namespace_qualified() {
        use kubernetes_rs_kubelet_runtime::static_pods::{
            CONFIG_HASH_ANNOTATION, CONFIG_MIRROR_ANNOTATION,
        };
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        let mk = |ns: &str, uid: &str| {
            let mut sp = pod(ns, "agent-node-1", uid);
            sp.metadata
                .annotations
                .get_or_insert_with(Default::default)
                .insert(CONFIG_HASH_ANNOTATION.into(), "same-hash".into());
            sp
        };
        let (a, b) = (mk("ns-a", "uid-a"), mk("ns-b", "uid-b"));
        let table = [a, b].map(|p| {
            (
                kubernetes_rs_kubelet_runtime::static_pods::pod_full_name(&p),
                p,
            )
        });
        let rt = rt.with_static_pods(std::sync::Arc::new(std::sync::Mutex::new(table.into())));

        let mirror = |ns: &str| {
            let mut m = pod(ns, "agent-node-1", "uid-mirror");
            m.metadata
                .annotations
                .get_or_insert_with(Default::default)
                .insert(CONFIG_MIRROR_ANNOTATION.into(), "same-hash".into());
            m
        };
        assert_eq!(rt.pod_uid(&mirror("ns-a")), "uid-a");
        assert_eq!(rt.pod_uid(&mirror("ns-b")), "uid-b");
        assert_eq!(rt.pod_uid(&mirror("ns-c")), "uid-mirror");
    }

    #[tokio::test]
    async fn duplicate_container_name_is_rejected_which_exists_check_guards() {
        // containerd reserves (name, sandbox, attempt): a second create for the
        // same container collides. `container_exists` is what keeps
        // `computePodActions` from issuing it (#1112).
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = pod("ns", "web-0", "uid-1");
        run_pod_with_container(&mut cri, &p).await;
        assert!(rt.container_exists("uid-1", "app").await);

        let sb = cri.list_pod_sandbox(None).await.unwrap().remove(0);
        let cfg = v1::ContainerConfig {
            metadata: Some(v1::ContainerMetadata {
                name: "app".into(),
                attempt: 0,
            }),
            ..Default::default()
        };
        let err = cri
            .create_container(&sb.id, cfg, sandbox_config(&p, "/tmp/fake-logs"))
            .await
            .unwrap_err();
        assert!(format!("{err:?}").contains("AlreadyExists"), "{err:?}");
    }

    #[tokio::test]
    async fn stop_and_remove_pod_is_namespace_scoped() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_pod_with_container(&mut cri, &pod("ns-a", "srv", "uid-a")).await;
        run_pod_with_container(&mut cri, &pod("ns-b", "srv", "uid-b")).await;

        rt.stop_and_remove_pod("ns-a", "srv").await.unwrap();

        // Only ns-b's sandbox and container survive.
        assert_eq!(fake.sandboxes().len(), 1);
        assert!(rt.container_exists("uid-b", "app").await);
        assert!(!rt.container_exists("uid-a", "app").await);
    }

    #[tokio::test]
    async fn stop_and_remove_pod_for_removes_only_that_incarnation() {
        // Same name + namespace, different UID (StatefulSet replacement): tearing
        // down the old incarnation must leave the new one running.
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let old = pod("ns", "web-0", "uid-old");
        let mut new = old.clone();
        new.metadata.uid = "uid-new".into();
        run_pod_with_container(&mut cri, &old).await;
        run_pod_with_container(&mut cri, &new).await;

        rt.stop_and_remove_pod_for(&old).await.unwrap();

        assert!(!rt.container_exists("uid-old", "app").await);
        assert!(rt.is_container_running("uid-new", "app").await.unwrap());
        assert_eq!(fake.sandboxes().len(), 1);
    }

    #[tokio::test]
    async fn stop_pod_with_grace_period_stops_containers_before_sandbox() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_pod_with_container(&mut cri, &pod("ns", "web-0", "uid-1")).await;

        rt.stop_pod_with_grace_period("ns", "web-0", 5)
            .await
            .unwrap();

        let called = fake.called();
        let pos = |n: &str| called.iter().rposition(|c| c == n).unwrap();
        assert!(pos("StopContainer") < pos("StopPodSandbox"), "{called:?}");
        assert!(
            pos("StopPodSandbox") < pos("RemovePodSandbox"),
            "{called:?}"
        );
        assert!(fake.sandboxes().is_empty() && fake.containers().is_empty());
    }

    /// A runtime pod with no spec left is killed by `killContainer` from the
    /// specs its container annotations restore (`restoreSpecsFromContainerLabels`,
    /// kuberuntime_container.go:801-841), so the preStop hook still runs.
    #[tokio::test]
    async fn an_orphaned_pod_is_stopped_with_its_pre_stop_hook() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p: kubernetes_rs_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "web-0", "namespace": "ns", "uid": "uid-1"},
            "spec": {"containers": [{
                "name": "app",
                "image": "busybox",
                "lifecycle": {"preStop": {"exec": {"command": ["drain", "now"]}}}
            }]}
        }))
        .unwrap();
        let sb_cfg = sandbox_config(&p, "/tmp/fake-logs");
        let sb = cri.run_pod_sandbox(sb_cfg.clone(), "").await.unwrap();
        let spec = &p.spec.as_ref().unwrap().containers[0];
        let cfg = container_config(
            &p,
            spec,
            "busybox",
            &Default::default(),
            &Default::default(),
            &Default::default(),
        )
        .unwrap();
        let cid = cri.create_container(&sb, cfg, sb_cfg).await.unwrap();
        cri.start_container(&cid).await.unwrap();

        rt.stop_pod_with_grace_period("ns", "web-0", 1)
            .await
            .unwrap();

        assert_eq!(fake.exec_calls(), vec![(cid, "drain now".to_string())]);
        let called = fake.called();
        let pos = |n: &str| called.iter().position(|c| c == n).unwrap();
        assert!(pos("ExecSync") < pos("StopContainer"), "{called:?}");
        assert!(fake.sandboxes().is_empty());
    }

    /// A runtime pod is one UID (`GetPods`, kuberuntime_manager.go): two that
    /// held the same name are each killed with their own preStop hook.
    #[tokio::test]
    async fn orphaned_pods_of_one_name_keep_their_own_pre_stop_hooks() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let mut expected = Vec::new();
        for (uid, arg) in [("uid-old", "old"), ("uid-new", "new")] {
            let p: kubernetes_rs_common::resources::Pod =
                serde_json::from_value(serde_json::json!({
                    "apiVersion": "v1", "kind": "Pod",
                    "metadata": {"name": "web-0", "namespace": "ns", "uid": uid},
                    "spec": {"containers": [{
                        "name": "app",
                        "image": "busybox",
                        "lifecycle": {"preStop": {"exec": {"command": ["drain", arg]}}}
                    }]}
                }))
                .unwrap();
            let sb_cfg = sandbox_config(&p, "/tmp/fake-logs");
            let sb = cri.run_pod_sandbox(sb_cfg.clone(), "").await.unwrap();
            let cfg = container_config(
                &p,
                &p.spec.as_ref().unwrap().containers[0],
                "busybox",
                &Default::default(),
                &Default::default(),
                &Default::default(),
            )
            .unwrap();
            let cid = cri.create_container(&sb, cfg, sb_cfg).await.unwrap();
            cri.start_container(&cid).await.unwrap();
            expected.push((cid, format!("drain {arg}")));
        }

        rt.stop_pod_with_grace_period("ns", "web-0", 1)
            .await
            .unwrap();

        let mut calls = fake.exec_calls();
        calls.sort();
        expected.sort();
        assert_eq!(calls, expected);
        assert!(fake.sandboxes().is_empty());
    }

    /// `wasGracePeriodShortened` (pod_workers.go:991-995): the running stop is
    /// cancelled and issued again with the shorter period.
    #[tokio::test]
    async fn a_shortened_grace_period_restarts_the_running_stop() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = pod("ns", "web-0", "uid-1");
        run_pod_with_container(&mut cri, &p).await;
        fake.block_rpc("StopContainer");
        rt.grace_periods.effective(&p, Some(30));

        let shorten = async {
            let calls = |n: usize| {
                let fake = fake.clone();
                async move {
                    while fake.stop_timeouts().len() < n {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                }
            };
            calls(1).await;
            rt.grace_periods.effective(&p, Some(5));
            calls(2).await;
            fake.release_rpc("StopContainer");
        };
        let (stopped, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(rt.terminate_pod_for(&p, 30), shorten)
        })
        .await
        .expect("the stop is not restarted");
        assert!(stopped.unwrap().is_some());
        assert_eq!(fake.stop_timeouts(), vec![30, 5]);
        assert!(fake.sandboxes().is_empty());
    }

    /// Record the runtime's events, and read them back as `(type, reason)`.
    fn record_events(
        rt: &mut CriContainerRuntime,
    ) -> std::sync::Arc<kubernetes_rs_storage::StorageBackend> {
        let storage = std::sync::Arc::new(kubernetes_rs_storage::StorageBackend::new_memory());
        rt.event_recorder = Some(kubernetes_rs_storage::EventRecorder::new(storage.clone()));
        storage
    }

    async fn events(storage: &kubernetes_rs_storage::StorageBackend) -> Vec<(String, String)> {
        use kubernetes_rs_storage::Storage;
        let events: Vec<serde_json::Value> = storage.list("/registry/events/").await.unwrap();
        events
            .iter()
            .map(|e| {
                (
                    e["type"].as_str().unwrap().to_string(),
                    e["reason"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    }

    fn has(events: &[(String, String)], kind: &str, reason: &str) -> bool {
        events.iter().any(|(k, r)| k == kind && r == reason)
    }

    /// The pod-level events of a failed or repeated sandbox start
    /// (kuberuntime_manager.go:1440-1441, :1594-1600).
    #[tokio::test]
    async fn sandbox_start_records_its_events() {
        let fake = FakeCri::new();
        let (_cri, mut rt, _tmp) = setup_client(&fake).await;
        let storage = record_events(&mut rt);
        let p = pod("ns", "web-0", "uid-1");

        fake.fail_run_pod_sandbox("no network");
        assert!(rt.start_pod(&p).await.is_err());
        let seen = events(&storage).await;
        assert!(has(&seen, "Warning", "FailedCreatePodSandBox"), "{seen:?}");
        assert!(!has(&seen, "Normal", "SandboxChanged"), "{seen:?}");

        fake.add_pod_sandbox(v1::PodSandbox {
            id: "dead".into(),
            state: v1::PodSandboxState::SandboxNotready as i32,
            labels: [(labels::POD_UID.to_string(), "uid-1".to_string())].into(),
            ..Default::default()
        });
        assert!(rt.start_pod(&p).await.is_err());
        let seen = events(&storage).await;
        assert!(has(&seen, "Normal", "SandboxChanged"), "{seen:?}");
    }

    /// A failure before `RunPodSandbox` is a failed sandbox too.
    #[tokio::test]
    async fn an_unknown_runtime_class_records_failed_create_pod_sandbox() {
        let fake = FakeCri::new();
        let (_cri, mut rt, tmp) = setup_client(&fake).await;
        let storage = record_events(&mut rt);
        rt.volumes = Some(kubernetes_rs_kubelet_runtime::volumes::VolumeManager::new(
            tmp.path().display().to_string(),
            Some(storage.clone()),
            kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
        ));
        let mut p = pod("ns", "web-0", "uid-1");
        p.spec = serde_json::from_value(serde_json::json!({
            "runtimeClassName": "absent",
            "containers": [{"name": "app", "image": "i"}]
        }))
        .unwrap();

        assert!(rt.start_pod(&p).await.is_err());
        assert!(!fake.called().contains(&"RunPodSandbox".to_string()));
        let seen = events(&storage).await;
        assert!(has(&seen, "Warning", "FailedCreatePodSandBox"), "{seen:?}");
    }

    /// kubelet.go:2124-2135.
    #[tokio::test]
    async fn a_volume_that_cannot_be_mounted_records_failed_mount() {
        let fake = FakeCri::new();
        let (_cri, mut rt, tmp) = setup_client(&fake).await;
        let storage = record_events(&mut rt);
        rt.volumes = Some(kubernetes_rs_kubelet_runtime::volumes::VolumeManager::new(
            tmp.path().display().to_string(),
            Some(storage.clone()),
            kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
        ));
        let mut p = pod("ns", "web-0", "uid-1");
        p.spec = serde_json::from_value(serde_json::json!({
            "containers": [{"name": "app", "image": "i"}],
            "volumes": [{"name": "v", "configMap": {"name": "absent"}}]
        }))
        .unwrap();

        assert!(rt.start_pod(&p).await.is_err());
        let seen = events(&storage).await;
        assert!(has(&seen, "Warning", "FailedMount"), "{seen:?}");
    }

    /// kubelet.go:2224-2227.
    #[tokio::test]
    async fn a_failed_kill_records_failed_kill_pod() {
        let fake = FakeCri::new();
        let (mut cri, mut rt, _tmp) = setup_client(&fake).await;
        let storage = record_events(&mut rt);
        let p = pod("ns", "web-0", "uid-1");
        run_pod_with_container(&mut cri, &p).await;
        fake.fail_stop_container("stuck");

        assert!(rt.terminate_pod_for(&p, 1).await.is_err());
        let seen = events(&storage).await;
        assert!(has(&seen, "Warning", "FailedKillPod"), "{seen:?}");
    }

    /// The id of the (single) sandbox the fake holds for a pod UID.
    async fn sandbox_id_for_uid(cri: &mut CriClient, uid: &str) -> String {
        let filter = v1::PodSandboxFilter {
            label_selector: [(labels::POD_UID.to_string(), uid.to_string())].into(),
            ..Default::default()
        };
        let found = cri.list_pod_sandbox(Some(filter)).await.unwrap();
        assert_eq!(found.len(), 1, "one sandbox for {uid}");
        found.into_iter().next().unwrap().id
    }

    /// Regression (#5560): the container GC used to stop and remove every
    /// sandbox whose pod was not in the set it was given, and a failed pod list
    /// became an empty set, so losing the API server killed every pod on the
    /// node. kuberuntime_gc.go evictSandboxes never removes an active (READY or
    /// container-holding) sandbox, whatever the set says.
    #[tokio::test]
    async fn garbage_collect_containers_never_removes_active_sandboxes() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_pod_with_container(&mut cri, &pod("ns", "keep", "uid-keep")).await;
        run_pod_with_container(&mut cri, &pod("ns", "gone", "uid-gone")).await;

        // No pod exists at all: the worst case an empty list used to produce.
        let none = std::collections::HashSet::<String>::new();
        assert_eq!(
            rt.garbage_collect_containers(&Default::default(), true, |uid| !none.contains(uid))
                .await
                .unwrap(),
            0
        );

        assert!(rt.is_container_running("uid-keep", "app").await.unwrap());
        assert!(rt.is_container_running("uid-gone", "app").await.unwrap());
        assert_eq!(fake.sandboxes().len(), 2);
    }

    /// evictContainers + evictSandboxes: once the runtime pod of a deleted pod
    /// is stopped (HandlePodCleanups), GC removes its dead containers and then
    /// its now inactive sandbox; a pod that still exists is left alone.
    #[tokio::test]
    async fn garbage_collect_containers_removes_dead_pods_of_deleted_pods_only() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_pod_with_container(&mut cri, &pod("ns", "keep", "uid-keep")).await;
        run_pod_with_container(&mut cri, &pod("ns", "gone", "uid-gone")).await;
        let gone_sandbox = sandbox_id_for_uid(&mut cri, "uid-gone").await;
        cri.stop_pod_sandbox(&gone_sandbox).await.unwrap();

        let existing = std::collections::HashSet::from(["uid-keep".to_string()]);
        assert_eq!(
            rt.garbage_collect_containers(&Default::default(), true, |uid| !existing.contains(uid))
                .await
                .unwrap(),
            2 // the dead container, then its now inactive sandbox
        );

        assert!(rt.is_container_running("uid-keep", "app").await.unwrap());
        assert!(!rt.container_exists("uid-gone", "app").await);
        assert_eq!(fake.sandboxes().len(), 1);
    }

    /// `TestPodLogDirectoryGC` (kuberuntime_gc_test.go:425-464): directories
    /// of pods that are gone are removed, in both the current and the bare-UID
    /// name form; a directory that appears after the snapshot is left alone.
    #[tokio::test]
    async fn pod_log_directories_of_deleted_pods_are_removed() {
        let fake = FakeCri::new();
        let (_cri, mut rt, tmp) = setup_client(&fake).await;
        let logs = tmp.path().join("pod-logs");
        rt.log_root = logs.to_str().unwrap().to_string();
        // No pod ever ran: nothing to list, and no error.
        assert!(rt.pod_log_directories().unwrap().is_empty());

        let names = [
            "123",
            "456",
            "789",
            "012",
            "name_namespace_321",
            "name_namespace_654",
        ];
        for name in names {
            std::fs::create_dir_all(logs.join(name).join("app")).unwrap();
            std::fs::write(logs.join(name).join("app/0.log"), "x").unwrap();
        }
        let snapshot = rt.pod_log_directories().unwrap();
        std::fs::create_dir(logs.join("ns_new_999")).unwrap();

        // 012, 789 and 654 are removed, as upstream's fake state provider has it.
        rt.evict_pod_logs_directories(&snapshot, |uid| ["012", "789", "654"].contains(&uid));

        let mut left: Vec<String> = std::fs::read_dir(&logs)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(left, ["123", "456", "name_namespace_321", "ns_new_999"]);
    }

    /// The keep-set is keyed by UID: a same-named pod (a StatefulSet
    /// replacement) must not protect, or doom, the other incarnation.
    #[tokio::test]
    async fn garbage_collect_containers_is_keyed_by_uid_not_name() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_pod_with_container(&mut cri, &pod("ns", "web-0", "uid-old")).await;
        run_pod_with_container(&mut cri, &pod("ns", "web-0", "uid-new")).await;
        let old_sandbox = sandbox_id_for_uid(&mut cri, "uid-old").await;
        cri.stop_pod_sandbox(&old_sandbox).await.unwrap();

        let existing = std::collections::HashSet::from(["uid-new".to_string()]);
        assert_eq!(
            rt.garbage_collect_containers(&Default::default(), true, |uid| !existing.contains(uid))
                .await
                .unwrap(),
            2 // the dead container, then its now inactive sandbox
        );

        assert!(rt.is_container_running("uid-new", "app").await.unwrap());
        assert!(!rt.container_exists("uid-old", "app").await);
    }

    /// Seed one container of `uid`'s pod (sandbox `sb`) in `state`, created
    /// `age_secs` ago.
    fn seed_container_aged(
        fake: &FakeCri,
        id: &str,
        sb: &str,
        uid: &str,
        state: ContainerState,
        age_secs: i64,
    ) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as i64;
        fake.add_container_created_at(
            id,
            sb,
            &[(labels::POD_UID, uid), (labels::CONTAINER_NAME, "app")],
            state,
            now - age_secs * 1_000_000_000,
        );
    }

    /// Seed one container of `uid`'s pod (sandbox `sb`) in `state`, a day old.
    fn seed_container(fake: &FakeCri, id: &str, sb: &str, uid: &str, state: ContainerState) {
        seed_container_aged(fake, id, sb, uid, state, 86_400);
    }

    /// evictableContainers excludes only RUNNING (kuberuntime_gc.go:192-207): a
    /// container stuck in CREATED (create succeeded, start never did) is garbage
    /// too, where the old filter kept it forever.
    #[tokio::test]
    async fn gc_removes_created_containers_of_deleted_pods() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        fake.add_sandbox("sb-1", &[(labels::POD_UID, "uid-gone")]);
        seed_container(
            &fake,
            "c-created",
            "sb-1",
            "uid-gone",
            ContainerState::ContainerCreated,
        );
        seed_container(
            &fake,
            "c-running",
            "sb-1",
            "uid-gone",
            ContainerState::ContainerRunning,
        );
        let existing = std::collections::HashSet::<String>::new();

        rt.garbage_collect_containers(&Default::default(), true, |uid| !existing.contains(uid))
            .await
            .unwrap();

        let left: Vec<String> = fake.containers().into_iter().map(|(id, _)| id).collect();
        assert!(!left.contains(&"c-created".to_string()), "{left:?}");
    }

    /// MinAge (kuberuntime_gc.go:192-207): a container younger than it is not
    /// evictable, deleted pod or not.
    #[tokio::test]
    async fn gc_honours_min_age_for_deleted_pods() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        fake.add_sandbox("sb-1", &[(labels::POD_UID, "uid-gone")]);
        seed_container_aged(
            &fake,
            "c-exited",
            "sb-1",
            "uid-gone",
            ContainerState::ContainerExited,
            10,
        );
        let existing = std::collections::HashSet::<String>::new();
        let policy = kubernetes_rs_kubelet_runtime::cri_runtime::runtime::ContainerGcPolicy {
            min_age: std::time::Duration::from_secs(3600),
            ..Default::default()
        };

        rt.garbage_collect_containers(&policy, true, |uid| !existing.contains(uid))
            .await
            .unwrap();

        assert_eq!(fake.containers().len(), 1, "too young to evict");
    }

    /// enforceMaxContainersPerEvictUnit (:136-145): with MaxPerPodContainer=1 a
    /// (pod, container) pair keeps only its newest dead instance, for a pod that
    /// still exists.
    #[tokio::test]
    async fn gc_keeps_max_per_pod_container_newest() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        fake.add_sandbox("sb-1", &[(labels::POD_UID, "uid-live")]);
        // c-1 is the oldest, c-3 the newest.
        for (id, age) in [("c-1", 300), ("c-2", 200), ("c-3", 100)] {
            seed_container_aged(
                &fake,
                id,
                "sb-1",
                "uid-live",
                ContainerState::ContainerExited,
                age,
            );
        }
        let existing = std::collections::HashSet::from(["uid-live".to_string()]);

        let n = rt
            .garbage_collect_containers(&Default::default(), true, |uid| !existing.contains(uid))
            .await
            .unwrap();

        assert_eq!(n, 2);
        let left: Vec<String> = fake.containers().into_iter().map(|(id, _)| id).collect();
        assert_eq!(left, vec!["c-3".to_string()], "the newest survives");
    }

    /// `removeOldestN` (kuberuntime_gc.go) kills a container in unknown state
    /// through `killContainer`, which restores its preStop hook from the
    /// container's annotations.
    #[tokio::test]
    async fn gc_runs_the_pre_stop_hook_of_a_container_in_unknown_state() {
        use kubernetes_rs_kubelet_runtime::labels::container_annotations;
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        let p: kubernetes_rs_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "web-0", "namespace": "ns", "uid": "uid-gone"},
            "spec": {"containers": [{
                "name": "app",
                "image": "busybox",
                "lifecycle": {"preStop": {"exec": {"command": ["drain", "now"]}}}
            }]}
        }))
        .unwrap();
        fake.add_sandbox("sb-1", &[(labels::POD_UID, "uid-gone")]);
        fake.add_full_container(v1::Container {
            id: "u-1".into(),
            pod_sandbox_id: "sb-1".into(),
            state: ContainerState::ContainerUnknown as i32,
            created_at: 1,
            metadata: Some(v1::ContainerMetadata {
                name: "app".into(),
                attempt: 0,
            }),
            labels: [
                (labels::POD_UID.to_string(), "uid-gone".to_string()),
                (labels::CONTAINER_NAME.to_string(), "app".to_string()),
            ]
            .into(),
            annotations: container_annotations(&p, &p.spec.as_ref().unwrap().containers[0]),
            ..Default::default()
        });

        rt.garbage_collect_containers(&Default::default(), true, |_| true)
            .await
            .unwrap();

        assert_eq!(
            fake.exec_calls(),
            vec![("u-1".to_string(), "drain now".to_string())]
        );
        assert!(fake.containers().is_empty());
    }

    /// A negative MaxPerPodContainer is "no limit" (GCPolicy docs).
    #[tokio::test]
    async fn gc_negative_max_per_pod_container_is_unlimited() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        fake.add_sandbox("sb-1", &[(labels::POD_UID, "uid-live")]);
        for id in ["c-1", "c-2", "c-3"] {
            seed_container(
                &fake,
                id,
                "sb-1",
                "uid-live",
                ContainerState::ContainerExited,
            );
        }
        let existing = std::collections::HashSet::from(["uid-live".to_string()]);
        let policy = kubernetes_rs_kubelet_runtime::cri_runtime::runtime::ContainerGcPolicy {
            max_per_pod_container: -1,
            ..Default::default()
        };

        rt.garbage_collect_containers(&policy, true, |uid| !existing.contains(uid))
            .await
            .unwrap();

        assert_eq!(fake.containers().len(), 3);
    }

    /// MaxContainers (:252-275): over the global limit the per-unit share is
    /// enforced first, then the oldest go.
    #[tokio::test]
    async fn gc_enforces_max_containers_globally() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        for (sb, uid) in [("sb-a", "uid-a"), ("sb-b", "uid-b")] {
            fake.add_sandbox(sb, &[(labels::POD_UID, uid)]);
        }
        for (id, sb, uid, age) in [
            ("a-1", "sb-a", "uid-a", 400),
            ("a-2", "sb-a", "uid-a", 300),
            ("b-1", "sb-b", "uid-b", 200),
            ("b-2", "sb-b", "uid-b", 100),
        ] {
            seed_container_aged(&fake, id, sb, uid, ContainerState::ContainerExited, age);
        }
        let existing = std::collections::HashSet::from(["uid-a".to_string(), "uid-b".to_string()]);
        let policy = kubernetes_rs_kubelet_runtime::cri_runtime::runtime::ContainerGcPolicy {
            max_per_pod_container: -1,
            max_containers: 2,
            ..Default::default()
        };

        rt.garbage_collect_containers(&policy, true, |uid| !existing.contains(uid))
            .await
            .unwrap();

        let mut left: Vec<String> = fake.containers().into_iter().map(|(id, _)| id).collect();
        left.sort();
        assert_eq!(left, vec!["a-2".to_string(), "b-2".to_string()]);
    }

    /// A READY sandbox is never removed, container-less or not (evictSandboxes
    /// only removes inactive ones, kuberuntime_gc.go:197-212).
    #[tokio::test]
    async fn gc_never_removes_a_ready_sandbox() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        fake.add_sandbox("sb-ready", &[(labels::POD_UID, "uid-gone")]);
        let existing = std::collections::HashSet::<String>::new();

        rt.garbage_collect_containers(&Default::default(), true, |uid| !existing.contains(uid))
            .await
            .unwrap();

        assert_eq!(fake.sandboxes().len(), 1);
        assert!(!fake.called().contains(&"RemovePodSandbox".to_string()));
    }

    /// removeSandbox (:174-190): "try stopping the sandbox before removing it",
    /// so the GC itself calls StopPodSandbox, then RemovePodSandbox.
    #[tokio::test]
    async fn gc_stops_a_sandbox_before_removing_it() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_pod_with_container(&mut cri, &pod("ns", "gone", "uid-gone")).await;
        let sb = sandbox_id_for_uid(&mut cri, "uid-gone").await;
        cri.stop_pod_sandbox(&sb).await.unwrap(); // the kubelet's own stop
        let stops_before = fake
            .called()
            .iter()
            .filter(|c| *c == "StopPodSandbox")
            .count();
        let existing = std::collections::HashSet::<String>::new();

        rt.garbage_collect_containers(&Default::default(), true, |uid| !existing.contains(uid))
            .await
            .unwrap();

        let called = fake.called();
        let stops = called.iter().filter(|c| *c == "StopPodSandbox").count();
        assert_eq!(
            stops,
            stops_before + 1,
            "GC stops the sandbox itself: {called:?}"
        );
        let pos = |n: &str| called.iter().rposition(|c| c == n).unwrap();
        assert!(
            pos("StopPodSandbox") < pos("RemovePodSandbox"),
            "{called:?}"
        );
        assert!(fake.sandboxes().is_empty());
    }

    /// GarbageCollect with allSourcesReady false (:411-430): the dead
    /// containers of removable pods stay, but the per-container limit still runs.
    #[tokio::test]
    async fn gc_without_pod_set_skips_deleted_pod_eviction_only() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        fake.add_sandbox("sb-1", &[(labels::POD_UID, "uid-x")]);
        for (id, age) in [("c-1", 200), ("c-2", 100)] {
            seed_container_aged(
                &fake,
                id,
                "sb-1",
                "uid-x",
                ContainerState::ContainerExited,
                age,
            );
        }

        let n = rt
            .garbage_collect_containers(&Default::default(), false, |_| true)
            .await
            .unwrap();

        // Not removed as "deleted", but MaxPerPodContainer=1 still trims it.
        assert_eq!(n, 1);
        let left: Vec<String> = fake.containers().into_iter().map(|(id, _)| id).collect();
        assert_eq!(left, vec!["c-2".to_string()]);
    }

    /// `evictSandboxes` (:281-326) is not gated on `allSourcesReady`: a pod the
    /// provider reports removable (an evicted one) loses every inactive sandbox,
    /// one it does not loses all but the newest.
    #[tokio::test]
    async fn gc_evicts_sandboxes_by_the_pod_state_provider_alone() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        for (id, uid, created_at) in [
            ("evicted-old", "uid-evicted", 1),
            ("evicted-new", "uid-evicted", 2),
            ("kept-old", "uid-kept", 1),
            ("kept-new", "uid-kept", 2),
        ] {
            fake.add_pod_sandbox(kubernetes_rs_cri::v1::PodSandbox {
                id: id.to_string(),
                state: kubernetes_rs_cri::v1::PodSandboxState::SandboxNotready as i32,
                created_at,
                metadata: Some(kubernetes_rs_cri::v1::PodSandboxMetadata {
                    uid: uid.to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }

        rt.garbage_collect_containers(&Default::default(), false, |uid| uid == "uid-evicted")
            .await
            .unwrap();

        let left: Vec<String> = fake.sandboxes().into_iter().map(|(id, _)| id).collect();
        assert_eq!(left, vec!["kept-new".to_string()]);
    }

    // ---- start_container against the fake (#3884) ------------------------------
    //
    // `CriContainerRuntime::start_container` is the create+start path
    // `kuberuntime_manager.go: start()` drives. Upstream's own coverage of it
    // (`kuberuntime_container_test.go`, `kuberuntime_manager_test.go`) runs on
    // `FakeRuntimeService` + `FakeImageService`; the fake image service lets this
    // path (EnsureImageExists -> CreateContainer -> StartContainer) run here too.

    fn app_container() -> kubernetes_rs_common::resources::pod::Container {
        serde_json::from_value(serde_json::json!({"name": "app", "image": "busybox"})).unwrap()
    }

    async fn run_sandbox_only(cri: &mut CriClient, p: &kubernetes_rs_common::resources::Pod) {
        cri.run_pod_sandbox(sandbox_config(p, "/tmp/fake-logs"), "")
            .await
            .unwrap();
    }

    fn namespaces_of(cfg: &v1::ContainerConfig) -> v1::NamespaceOption {
        cfg.linux
            .as_ref()
            .and_then(|l| l.security_context.as_ref())
            .and_then(|sc| sc.namespace_options.clone())
            .expect("namespace options")
    }

    /// `determineEffectiveSecurityContext` (security_context.go:60-64) sets
    /// every container's `NamespacesForPod`: without `shareProcessNamespace`
    /// each container has its own PID namespace.
    #[tokio::test]
    async fn a_container_carries_the_namespaces_of_its_pod() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = pod("ns", "web-0", "uid-1");
        run_sandbox_only(&mut cri, &p).await;

        rt.start_container(&p, &app_container(), &Default::default(), None, None, None)
            .await
            .unwrap();

        let ns = namespaces_of(&fake.create_configs()[0]);
        assert_eq!(ns.pid, v1::NamespaceMode::Container as i32);
        assert_eq!(ns.ipc, v1::NamespaceMode::Pod as i32);
        assert_eq!(ns.network, v1::NamespaceMode::Pod as i32);
    }

    fn debugger_pod(target: &str) -> kubernetes_rs_common::resources::Pod {
        let mut p = pod("ns", "web-0", "uid-r");
        p.spec.as_mut().unwrap().ephemeral_containers =
            Some(vec![serde_json::from_value(serde_json::json!({
                "name": "debugger", "image": "busybox", "targetContainerName": target
            }))
            .unwrap()]);
        p
    }

    fn debugger_container() -> kubernetes_rs_common::resources::pod::Container {
        serde_json::from_value(serde_json::json!({"name": "debugger", "image": "busybox"})).unwrap()
    }

    /// `getTargetID` (kuberuntime_container.go:130-140) and
    /// `generateLinuxContainerConfig` (kuberuntime_container_linux.go:91-94): an
    /// ephemeral container joins the PID namespace of the newest instance of its
    /// target.
    #[tokio::test]
    async fn an_ephemeral_container_targets_its_target_container() {
        let fake = FakeCri::new();
        instance(&fake, "a0", "app", ContainerState::ContainerExited, 1);
        instance(&fake, "a1", "app", ContainerState::ContainerRunning, 2);
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = debugger_pod("app");
        run_sandbox_only(&mut cri, &p).await;

        rt.start_container(
            &p,
            &debugger_container(),
            &Default::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        let ns = namespaces_of(&fake.create_configs()[0]);
        assert_eq!(ns.pid, v1::NamespaceMode::Target as i32);
        assert_eq!(ns.target_id, "a1");
    }

    #[tokio::test]
    async fn an_ephemeral_container_with_an_unknown_target_is_not_created() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = debugger_pod("nope");
        run_sandbox_only(&mut cri, &p).await;

        let err = rt
            .start_container(
                &p,
                &debugger_container(),
                &Default::default(),
                None,
                None,
                None,
            )
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("unable to find target container nope"),
            "{err:#}"
        );
        assert!(fake.create_configs().is_empty());
    }

    fn pod_with_debugger() -> kubernetes_rs_common::resources::Pod {
        let mut p = pod("ns", "web-0", "uid-e");
        p.spec.as_mut().unwrap().ephemeral_containers = Some(vec![serde_json::from_value(
            serde_json::json!({"name": "debugger", "image": "busybox"}),
        )
        .unwrap()]);
        p
    }

    async fn debugger_waiting(
        rt: &CriContainerRuntime,
        pod: &kubernetes_rs_common::resources::Pod,
    ) -> kubernetes_rs_common::resources::ContainerStateWaiting {
        let statuses = rt.get_ephemeral_container_statuses(pod).await.unwrap();
        statuses[0]
            .state
            .clone()
            .and_then(|s| s.waiting)
            .expect("waiting")
    }

    /// `convertToAPIContainerStatuses` (kubelet_pods.go:2630-2668) runs for the
    /// ephemeral containers too: a failed start is reported from the reason
    /// cache.
    #[tokio::test]
    async fn a_failed_ephemeral_start_is_reported_from_the_reason_cache() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = pod_with_debugger();
        run_sandbox_only(&mut cri, &p).await;
        fake.inject_error("CreateContainer", tonic::Status::unknown("no space left"));
        let debugger =
            serde_json::from_value(serde_json::json!({"name": "debugger", "image": "busybox"}))
                .unwrap();

        rt.start_container(&p, &debugger, &Default::default(), None, None, None)
            .await
            .unwrap_err();

        let waiting = debugger_waiting(&rt, &p).await;
        assert_eq!(waiting.reason.as_deref(), Some("CreateContainerError"));
        assert_eq!(waiting.message.as_deref(), Some("no space left"));
    }

    /// `kubelet_pods.go:2446-2448`, with the `hasInitContainers` the ephemeral
    /// conversion is given (:2141-2147).
    #[tokio::test]
    async fn a_waiting_ephemeral_container_of_a_pod_with_init_containers_is_initializing() {
        let fake = FakeCri::new();
        let (_cri, rt, _tmp) = setup_client(&fake).await;
        let mut p = pod_with_debugger();
        p.spec.as_mut().unwrap().init_containers = Some(vec![serde_json::from_value(
            serde_json::json!({"name": "init", "image": "busybox"}),
        )
        .unwrap()]);

        let waiting = debugger_waiting(&rt, &p).await;
        assert_eq!(waiting.reason.as_deref(), Some("PodInitializing"));
    }

    #[tokio::test]
    async fn start_container_creates_and_starts_once_and_pulls_image() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = pod("ns", "web-0", "uid-1");
        run_sandbox_only(&mut cri, &p).await;

        rt.start_container(&p, &app_container(), &Default::default(), None, None, None)
            .await
            .unwrap();

        assert!(rt.container_exists("uid-1", "app").await);
        assert!(rt.is_container_running("uid-1", "app").await.unwrap());
        let called = fake.called();
        for rpc in [
            "ImageStatus",
            "PullImage",
            "CreateContainer",
            "StartContainer",
        ] {
            assert!(
                called.iter().any(|c| c == rpc),
                "{rpc} missing in {called:?}"
            );
        }
    }

    /// A `start_pod` retry of a failed init container keeps only the newest
    /// dead instance (`pruneInitContainersBeforeStart`,
    /// kuberuntime_manager.go:1505-1508).
    #[tokio::test]
    async fn start_pod_prunes_dead_init_containers() {
        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let pod = restart_pod();
        run_sandbox_only(&mut cri, &pod).await;
        for (id, created_at) in [("older", 1), ("old", 2)] {
            instance(
                &fake,
                id,
                "init",
                ContainerState::ContainerExited,
                created_at,
            );
            fake.set_exit_code(id, 1);
        }

        // `start_pod` then waits for the retry, which the fake never ends.
        let retried = async {
            while !fake
                .containers()
                .iter()
                .any(|(_, s)| *s == ContainerState::ContainerRunning)
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::select! {
                result = rt.start_pod(&pod) => panic!("start_pod returned: {result:?}"),
                () = retried => {}
            }
        })
        .await
        .expect("the init container was not retried");

        let ids: Vec<String> = fake.containers().into_iter().map(|(id, _)| id).collect();
        assert!(!ids.iter().any(|id| id == "older"), "{ids:?}");
        assert!(ids.iter().any(|id| id == "old"), "{ids:?}");
        assert_eq!(ids.len(), 2, "{ids:?}");
    }

    fn sidecar_pod() -> kubernetes_rs_common::resources::Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "uid-r"},
            "spec": {
                "initContainers": [{
                    "name": "sidecar",
                    "image": "busybox",
                    "restartPolicy": "Always",
                    "startupProbe": {"exec": {"command": ["cat", "/tmp/startup"]}}
                }],
                "containers": [{"name": "app", "image": "busybox"}]
            }
        }))
        .unwrap()
    }

    fn container_names(fake: &FakeCri) -> Vec<String> {
        fake.containers().into_iter().map(|(id, _)| id).collect()
    }

    /// `computeInitContainerActions` (kuberuntime_container.go:1124-1150): a
    /// restartable init container with a startup probe holds back everything
    /// after it until `startupManager` reports success.
    #[tokio::test]
    async fn an_unstarted_sidecar_holds_back_the_app_containers() {
        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let mut pod = sidecar_pod();
        run_sandbox_only(&mut cri, &pod).await;

        rt.start_pod(&pod).await.unwrap();
        assert_eq!(container_names(&fake).len(), 1, "{:?}", fake.containers());
        rt.start_pod(&pod).await.unwrap();
        assert_eq!(container_names(&fake).len(), 1, "{:?}", fake.containers());
        assert_eq!(
            rt.compute_init_container_actions(&pod).await,
            (false, None, false)
        );

        // The probe workers read the published status, `UpdatePodStatus` applied.
        rt.add_probe_workers(&pod);
        let mut statuses = rt.get_init_container_statuses(&pod).await.unwrap();
        rt.apply_readiness_results(&pod, &mut statuses);
        pod.status = Some(kubernetes_rs_common::resources::PodStatus {
            init_container_statuses: Some(statuses),
            ..Default::default()
        });
        rt.check_liveness(&pod).await.unwrap();

        assert_eq!(
            rt.compute_init_container_actions(&pod).await,
            (true, None, false)
        );
        rt.start_pod(&pod).await.unwrap();
        assert_eq!(container_names(&fake).len(), 2, "{:?}", fake.containers());
    }

    /// An exited sidecar that never started is restarted before anything after
    /// it runs (`computeInitContainerActions`, the `ContainerStateExited` arm).
    #[tokio::test]
    async fn an_exited_sidecar_that_never_started_is_retried() {
        let fake = FakeCri::new();
        let (rt, _tmp) = runtime_on(&fake).await;
        instance(&fake, "s0", "sidecar", ContainerState::ContainerExited, 1);
        assert_eq!(
            rt.compute_init_container_actions(&sidecar_pod()).await,
            (false, Some(0), true)
        );
    }

    /// Once an app container runs, initialization is over (`podHasInitialized`).
    #[tokio::test]
    async fn a_running_app_container_ends_the_sidecar_gate() {
        let fake = FakeCri::new();
        let (rt, _tmp) = runtime_on(&fake).await;
        instance(&fake, "s0", "sidecar", ContainerState::ContainerRunning, 1);
        instance(&fake, "a0", "app", ContainerState::ContainerRunning, 1);
        assert_eq!(
            rt.compute_init_container_actions(&sidecar_pod()).await,
            (true, None, false)
        );
    }

    fn two_container_pod(restart_policy: &str) -> kubernetes_rs_common::resources::Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "uid-r"},
            "spec": {
                "restartPolicy": restart_policy,
                "initContainers": [{"name": "init", "image": "busybox"}],
                "containers": [
                    {"name": "done", "image": "busybox"},
                    {"name": "failed", "image": "busybox"}
                ]
            }
        }))
        .unwrap()
    }

    /// A pod whose sandbox died, holding an exited init container, one app
    /// container that succeeded and one that failed.
    async fn dead_sandbox(
        pod: &kubernetes_rs_common::resources::Pod,
    ) -> (FakeCri, CriClient, CriContainerRuntime, tempfile::TempDir) {
        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, tmp) = setup_client(&fake).await;
        run_sandbox_only(&mut cri, pod).await;
        let old = fake.sandboxes()[0].0.clone();
        for (n, (id, name, code)) in [("i0", "init", 0), ("d0", "done", 0), ("f0", "failed", 1)]
            .iter()
            .enumerate()
        {
            let state = ContainerState::ContainerExited;
            instance_in(&fake, &old, id, name, state, n as i64 + 1);
            fake.set_exit_code(id, *code);
        }
        cri.stop_pod_sandbox(&old).await.unwrap();
        (fake, cri, rt, tmp)
    }

    /// Run `start_pod`, ending each init container it starts successfully.
    async fn start_pod_finishing_init(
        fake: &FakeCri,
        cri: &CriClient,
        rt: &CriContainerRuntime,
        pod: &kubernetes_rs_common::resources::Pod,
    ) {
        let mut stopper = cri.clone();
        let finish = async {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                let running = fake.containers().into_iter().find(|(id, state)| {
                    *state == ContainerState::ContainerRunning && !id.ends_with('0')
                });
                if let Some((id, _)) = running {
                    stopper.stop_container(&id, 0).await.unwrap();
                    break;
                }
            }
            std::future::pending::<()>().await
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::select! {
                result = rt.start_pod(pod) => result.unwrap(),
                () = finish => {}
            }
        })
        .await
        .unwrap_or_else(|_| panic!("start_pod hangs: {:?}", fake.containers()));
    }

    /// `SyncPod` only kills and stops a replaced sandbox; its app containers are
    /// left to GC and the init containers are purged (`purgeInitContainers`,
    /// kuberuntime_container.go:991-1012).
    #[tokio::test]
    async fn a_new_sandbox_keeps_the_old_one_and_purges_init_containers() {
        let pod = two_container_pod("OnFailure");
        let (fake, mut cri, rt, _tmp) = dead_sandbox(&pod).await;
        fake.fail_run_pod_sandbox("no network");

        assert!(rt.start_pod(&pod).await.is_err());

        assert_eq!(fake.sandboxes().len(), 1, "{:?}", fake.sandboxes());
        assert_eq!(container_names(&fake), ["d0", "f0"]);
        let kept = cri.list_pod_sandbox(None).await.unwrap().remove(0);
        assert_eq!(kept.state, v1::PodSandboxState::SandboxNotready as i32);
    }

    /// A new sandbox runs the init containers again even when the purge could
    /// not remove the old record (`computePodActions`,
    /// `InitContainersToStart = []int{0}`, kuberuntime_manager.go).
    #[tokio::test]
    async fn a_new_sandbox_reruns_an_init_container_the_purge_left() {
        let pod = two_container_pod("Always");
        let (fake, cri, rt, _tmp) = dead_sandbox(&pod).await;
        fake.inject_error("RemoveContainer", tonic::Status::unavailable("busy"));

        start_pod_finishing_init(&fake, &cri, &rt, &pod).await;

        // The old record stays, next to the new init and app instances.
        assert!(container_names(&fake).contains(&"i0".to_string()));
        assert_eq!(fake.containers().len(), 6, "{:?}", fake.containers());
    }

    /// `computePodActions`: a new sandbox starts every app container but the
    /// ones that succeeded under `OnFailure`, and a later sync of that sandbox
    /// still finds their records (kuberuntime_manager.go:1174-1193).
    #[tokio::test]
    async fn a_succeeded_container_is_not_run_again_in_a_new_sandbox() {
        let pod = two_container_pod("OnFailure");
        let (fake, cri, rt, _tmp) = dead_sandbox(&pod).await;

        start_pod_finishing_init(&fake, &cri, &rt, &pod).await;
        rt.start_pod(&pod).await.unwrap();

        assert_eq!(fake.sandboxes().len(), 2, "{:?}", fake.sandboxes());
        // `done`'s record, `failed`'s two instances and the new init container.
        assert_eq!(fake.containers().len(), 4, "{:?}", fake.containers());
    }

    /// Under `Always` both app containers run again next to their dead records,
    /// and a sync of the kept sandbox does not add more.
    #[tokio::test]
    async fn a_new_sandbox_restarts_the_containers_the_old_one_held() {
        let pod = two_container_pod("Always");
        let (fake, cri, rt, _tmp) = dead_sandbox(&pod).await;

        start_pod_finishing_init(&fake, &cri, &rt, &pod).await;
        rt.start_pod(&pod).await.unwrap();

        // Two dead records, two new instances and the new init container.
        assert_eq!(fake.containers().len(), 5, "{:?}", fake.containers());
    }

    /// A container still only in an old sandbox, because its start failed in the
    /// new one, is started by the next sync when `ShouldContainerBeRestarted`.
    #[tokio::test]
    async fn a_kept_sandbox_starts_a_container_left_in_the_old_one() {
        for (code, restarted) in [(1, true), (0, false)] {
            let mut pod = two_container_pod("OnFailure");
            let spec = pod.spec.as_mut().unwrap();
            spec.init_containers = None;
            spec.containers.remove(0);
            let fake = FakeCri::new();
            fake.add_image("busybox");
            fake.add_image("busybox:latest");
            let (mut cri, rt, _tmp) = setup_client(&fake).await;
            run_sandbox_only(&mut cri, &pod).await;
            instance(&fake, "f0", "failed", ContainerState::ContainerExited, 1);
            fake.set_exit_code("f0", code);

            rt.start_pod(&pod).await.unwrap();

            let expected = if restarted { 2 } else { 1 };
            assert_eq!(fake.containers().len(), expected, "exit {code}");
            assert!(
                !rt.has_app_container(&pod).await || restarted,
                "exit {code}"
            );
        }
    }

    /// Run `start_pod` on a sandbox that already holds `seeded` instances.
    async fn start_pod_over(
        pod: &kubernetes_rs_common::resources::Pod,
        seeded: &[(&str, &str, ContainerState)],
    ) -> (FakeCri, anyhow::Result<()>) {
        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_sandbox_only(&mut cri, pod).await;
        for (n, (id, name, state)) in seeded.iter().enumerate() {
            instance(&fake, id, name, *state, n as i64 + 1);
        }
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), rt.start_pod(pod))
            .await
            .unwrap_or_else(|_| panic!("start_pod hangs: {:?}", fake.containers()));
        (fake, result)
    }

    /// An init container in the unknown state is killed through
    /// `killContainer` before it is started again
    /// (`computeInitContainerActions`, kuberuntime_container.go).
    #[tokio::test]
    async fn start_pod_records_killing_for_an_unknown_init_container() {
        use kubernetes_rs_storage::Storage;

        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let storage = std::sync::Arc::new(kubernetes_rs_storage::StorageBackend::new_memory());
        let rt = rt.with_event_recorder(storage.clone());
        let mut pod = restart_pod();
        pod.spec.as_mut().unwrap().init_containers.as_mut().unwrap()[0].restart_policy =
            Some("Always".into());
        run_sandbox_only(&mut cri, &pod).await;
        instance(&fake, "s0", "init", ContainerState::ContainerUnknown, 1);

        rt.start_pod(&pod).await.unwrap();

        let message = "Init container is in \"unknown\" state, try killing it before restart";
        let mut messages = Vec::new();
        for _ in 0..100 {
            let events: Vec<kubernetes_rs_common::resources::Event> =
                storage.list("/registry/events/default/").await.unwrap();
            messages = events
                .into_iter()
                .filter(|e| e.reason == "Killing")
                .map(|e| e.message)
                .collect();
            if !messages.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(messages, [message]);
    }

    /// A running plain init container is waited for, not created again
    /// (`computeInitContainerActions`, kuberuntime_container.go).
    #[tokio::test]
    async fn start_pod_waits_for_a_running_init_container() {
        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let pod = restart_pod();
        run_sandbox_only(&mut cri, &pod).await;
        instance(&fake, "i0", "init", ContainerState::ContainerRunning, 1);
        let mut stopper = cri.clone();
        let finish = async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            stopper.stop_container("i0", 0).await.unwrap();
        };

        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(rt.start_pod(&pod), finish)
        })
        .await
        .unwrap_or_else(|_| panic!("start_pod hangs: {:?}", fake.containers()));

        result.unwrap();
        // The init container and the app one.
        assert_eq!(fake.containers().len(), 2, "{:?}", fake.containers());
    }

    /// A created or unknown sidecar is started again.
    #[tokio::test]
    async fn start_pod_replaces_a_sidecar_that_never_ran() {
        let mut pod = restart_pod();
        pod.spec.as_mut().unwrap().init_containers.as_mut().unwrap()[0].restart_policy =
            Some("Always".into());
        for state in [
            ContainerState::ContainerCreated,
            ContainerState::ContainerUnknown,
        ] {
            let (fake, result) = start_pod_over(&pod, &[("s0", "init", state)]).await;
            result.unwrap();
            // The stale sidecar, its replacement and the app container.
            assert_eq!(
                fake.containers().len(),
                3,
                "{state:?}: {:?}",
                fake.containers()
            );
            let stopped = fake.called().iter().any(|c| c == "StopContainer");
            assert_eq!(stopped, state == ContainerState::ContainerUnknown);
        }
    }

    /// Under `restartPolicy: Never` a failed init container stays failed.
    #[tokio::test]
    async fn start_pod_does_not_retry_a_failed_init_container_under_never() {
        let mut pod = restart_pod();
        pod.spec.as_mut().unwrap().restart_policy = Some("Never".into());
        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_sandbox_only(&mut cri, &pod).await;
        instance(&fake, "i0", "init", ContainerState::ContainerExited, 1);
        fake.set_exit_code("i0", 1);

        let result = tokio::time::timeout(std::time::Duration::from_secs(5), rt.start_pod(&pod))
            .await
            .expect("start_pod retried the init container");

        assert!(result.is_err());
        assert_eq!(fake.containers().len(), 1, "{:?}", fake.containers());
    }

    /// Once an app container runs, or a later init container exists, an init
    /// container the runtime no longer has is not run again.
    #[tokio::test]
    async fn start_pod_does_not_rerun_a_removed_init_container() {
        let (fake, result) = start_pod_over(
            &restart_pod(),
            &[("a0", "app", ContainerState::ContainerRunning)],
        )
        .await;
        result.unwrap();
        assert_eq!(fake.containers().len(), 1, "{:?}", fake.containers());

        let mut pod = restart_pod();
        let inits = pod.spec.as_mut().unwrap().init_containers.as_mut().unwrap();
        let mut second = inits[0].clone();
        second.name = "second".into();
        inits.push(second);
        let (fake, result) =
            start_pod_over(&pod, &[("s0", "second", ContainerState::ContainerExited)]).await;
        result.unwrap();
        // The second init container and the app one.
        assert_eq!(fake.containers().len(), 2, "{:?}", fake.containers());
    }

    /// `start_pod` on a pod whose init containers already ran starts none of
    /// them again (`computeInitContainerActions`), even when the persisted
    /// status does not list them yet.
    #[tokio::test]
    async fn start_pod_does_not_rerun_a_succeeded_init_container() {
        let fake = FakeCri::new();
        fake.add_image("busybox");
        fake.add_image("busybox:latest");
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let pod = restart_pod();
        run_sandbox_only(&mut cri, &pod).await;
        instance(&fake, "done", "init", ContainerState::ContainerExited, 1);

        tokio::time::timeout(std::time::Duration::from_secs(10), rt.start_pod(&pod))
            .await
            .expect("start_pod waits for a re-run init container")
            .unwrap();

        assert_eq!(fake.containers().len(), 2, "{:?}", fake.containers());
    }
}
