//! Unit tests moved from `src/cri_runtime/mod.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_kubelet::cri_runtime::runtime::{CriContainerRuntime, CriRuntimeError};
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
    use kubernetes_rs_kubelet::cri_runtime::translate::labels;
    use kubernetes_rs_kubelet::cri_runtime::CriContainerRuntime;

    async fn runtime_on(fake: &FakeCri) -> (CriContainerRuntime, tempfile::TempDir) {
        let tmp = tempfile::tempdir().unwrap();
        let sock = tmp.path().join("fake-cri.sock");
        fake.serve(&sock);
        let rt = CriContainerRuntime::connect(&sock, tmp.path().to_str().unwrap())
            .await
            .unwrap();
        (rt, tmp)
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
    async fn is_container_running_counts_created_not_exited_and_scopes_by_uid() {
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
        // CREATED counts as alive (create->running window; avoids a duplicate start).
        assert!(rt.is_container_running("uid-new", "init").await.unwrap());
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
    use kubernetes_rs_kubelet::cri_runtime::translate::sandbox_config;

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
        use kubernetes_rs_kubelet::static_pods::{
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
                kubernetes_rs_kubelet::static_pods::pod_full_name(&sp),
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
                kubernetes_rs_kubelet::static_pods::pod_full_name(&sp),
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
        use kubernetes_rs_kubelet::static_pods::{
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
        let table = [a, b].map(|p| (kubernetes_rs_kubelet::static_pods::pod_full_name(&p), p));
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

    #[tokio::test]
    async fn garbage_collect_containers_removes_only_undesired_sandboxes() {
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        run_pod_with_container(&mut cri, &pod("ns", "keep", "uid-keep")).await;
        run_pod_with_container(&mut cri, &pod("ns", "gone", "uid-gone")).await;

        let existing = std::collections::HashSet::from(["keep".to_string()]);
        assert_eq!(rt.garbage_collect_containers(&existing).await.unwrap(), 1);

        assert!(rt.container_exists("uid-keep", "app").await);
        assert!(!rt.container_exists("uid-gone", "app").await);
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

    #[tokio::test]
    async fn start_container_twice_same_name_hits_name_reservation() {
        // The double-start `computePodActions` avoids via `container_exists`
        // (#1112): the second create collides on the runtime's name index.
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = pod("ns", "web-0", "uid-1");
        run_sandbox_only(&mut cri, &p).await;
        let c = app_container();
        rt.start_container(&p, &c, &Default::default(), None, None, None)
            .await
            .unwrap();
        let err = rt
            .start_container(&p, &c, &Default::default(), None, None, None)
            .await
            .unwrap_err();
        assert!(format!("{err:?}").contains("AlreadyExists"), "{err:?}");
        assert_eq!(fake.containers().len(), 1);
    }

    #[tokio::test]
    async fn concurrent_same_name_start_container_exactly_one_wins() {
        // Without the per-pod sync lock (`Kubelet::sync_pod`'s `pod_sync_locks`
        // skip path), two concurrent syncs race here and one loses with a
        // name-reserved error (the 409 storm of #1014). `SyncLocks` itself is
        // unit-tested in `sync_locks.rs`; this pins the runtime side of the race.
        let fake = FakeCri::new();
        let (mut cri, rt, _tmp) = setup_client(&fake).await;
        let p = pod("ns", "web-0", "uid-1");
        run_sandbox_only(&mut cri, &p).await;
        let c = app_container();
        let vp = Default::default();
        let (a, b) = tokio::join!(
            rt.start_container(&p, &c, &vp, None, None, None),
            rt.start_container(&p, &c, &vp, None, None, None),
        );
        assert_eq!(a.is_ok() as u8 + b.is_ok() as u8, 1, "{a:?} / {b:?}");
        assert_eq!(fake.containers().len(), 1);
    }
}
