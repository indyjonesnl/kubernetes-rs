//! Unit tests moved from `src/data_plane.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_client::api_status::{is_already_exists, is_conflict, is_not_found};
    pub use kubernetes_rs_client::events::ClientEventRecorder;
    pub use kubernetes_rs_client::http::{ApiClient, GetError};
    pub use kubernetes_rs_client::reflector::Reflector;
    pub use kubernetes_rs_common::resources::{
        CSIDriver, CSINode, EventType, Node, PersistentVolume, PersistentVolumeClaim, Pod,
        PodDisruptionBudget, PriorityClass, StorageClass, VolumeAttachment,
    };
    pub use kubernetes_rs_common::{Error, Result};
    pub use kubernetes_rs_scheduler::node_volume_limits::NodeVolumeLimitsSnapshot;
    pub use kubernetes_rs_scheduler::volume_binding::VolumeSnapshot;
    pub use kubernetes_rs_storage::{build_key, Storage};
    pub use serde_json::json;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_scheduler::data_plane::*;

    #[test]
    fn binding_body_has_target_name_and_metadata_name() {
        let b = binding_body("web-1", "node-2");
        assert_eq!(b["target"]["name"], "node-2");
        assert_eq!(b["metadata"]["name"], "web-1");
        assert_eq!(b["kind"], "Binding");
    }

    #[test]
    fn api_err_conflict_maps_to_conflict() {
        let e = anyhow::Error::new(kubernetes_rs_client::api_status::ApiStatusError {
            code: 409,
            reason: "Conflict".into(),
            message: "Error from server (Conflict): pod already assigned".into(),
            retry_after_seconds: None,
            causes: Vec::new(),
            cause_messages: Vec::new(),
            cause_fields: None,
        });
        assert!(matches!(api_err_to_common(e), Error::Conflict(_)));
    }

    /// Typed `ApiStatusError`s must classify by reason/code (apimachinery
    /// `IsNotFound`/`IsConflict`/`IsAlreadyExists`, errors.go:529-557), not by
    /// the rendered message.
    #[test]
    fn api_err_classifies_by_typed_status() {
        use kubernetes_rs_client::api_status::ApiStatusError;
        let typed = |code: u16, reason: &str, message: &str| {
            anyhow::Error::new(ApiStatusError {
                code,
                reason: reason.into(),
                message: message.into(),
                retry_after_seconds: None,
                causes: Vec::new(),
                cause_messages: Vec::new(),
                cause_fields: None,
            })
        };
        assert!(matches!(
            api_err_to_common(typed(409, "", "request failed with status 409")),
            Error::Conflict(_)
        ));
        assert!(matches!(
            api_err_to_common(typed(404, "", "request failed with status 404")),
            Error::NotFound(_)
        ));
        assert!(matches!(
            api_err_to_common(typed(409, "AlreadyExists", "exists")),
            Error::Conflict(_)
        ));
        // A message that mentions "(Conflict)" on a non-conflict status.
        assert!(matches!(
            api_err_to_common(typed(500, "InternalError", "x (Conflict) y")),
            Error::Internal(_)
        ));
    }

    fn pv(name: &str) -> PersistentVolume {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "PersistentVolume",
            "metadata": {"name": name},
            "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"]}
        }))
        .unwrap()
    }

    async fn until(mut f: impl FnMut() -> bool) {
        for _ in 0..200 {
            if f() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("condition not reached");
    }

    /// The storage-mode informer (`StorageListWatch` under a `Reflector`):
    /// the initial list fills the store and syncs, later creates, updates and
    /// deletes reach it from the watch, so `Filter` never lists
    /// (csi.go listers over a shared informer factory).
    #[tokio::test]
    async fn storage_informer_follows_the_store() {
        use kubernetes_rs_storage::{build_prefix, MemoryStorage};
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/persistentvolumes/pv-a", &pv("pv-a"))
            .await
            .unwrap();
        let lw = Arc::new(StorageListWatch::new(
            storage.clone(),
            build_prefix("persistentvolumes", None),
        ));
        let r = Arc::new(Reflector::new(
            lw,
            (|p: &PersistentVolume| p.metadata.name.clone()) as fn(&PersistentVolume) -> String,
        ));
        let runner = r.clone();
        let task = tokio::spawn(async move { runner.run().await });
        r.wait_for_cache_sync().await;
        assert_eq!(r.store().len(), 1);

        storage
            .create("/registry/persistentvolumes/pv-b", &pv("pv-b"))
            .await
            .unwrap();
        until(|| r.store().get("pv-b").is_some()).await;

        let mut b = pv("pv-b");
        b.metadata.labels = Some([("k".to_string(), "v".to_string())].into());
        storage
            .update("/registry/persistentvolumes/pv-b", &b)
            .await
            .unwrap();
        until(|| {
            r.store()
                .get("pv-b")
                .is_some_and(|p| p.metadata.labels.is_some())
        })
        .await;

        storage
            .delete("/registry/persistentvolumes/pv-a")
            .await
            .unwrap();
        until(|| r.store().get("pv-a").is_none()).await;
        assert_eq!(r.store().len(), 1);
        task.abort();
    }

    fn pvc(ns: &str, name: &str) -> PersistentVolumeClaim {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "PersistentVolumeClaim",
            "metadata": {"name": name, "namespace": ns},
            "spec": {"accessModes": ["ReadWriteOnce"],
                     "resources": {"requests": {"storage": "1Gi"}}}
        }))
        .unwrap()
    }

    fn capacity(ns: &str, name: &str) -> kubernetes_rs_common::resources::CSIStorageCapacity {
        serde_json::from_value(json!({
            "apiVersion": "storage.k8s.io/v1", "kind": "CSIStorageCapacity",
            "metadata": {"name": name, "namespace": ns},
            "storageClassName": "fast", "capacity": "10Gi"
        }))
        .unwrap()
    }

    /// VolumeBinding's listers (binder.go `pvcCache`, `csiStorageCapacityLister`
    /// over the shared informer factory): the snapshot for a namespace holds
    /// that namespace's PVCs only, every namespace's CSIStorageCapacity (the
    /// lister is `List(labels.Everything())`, binder.go:1002), and follows the
    /// store without a per-cycle list.
    #[tokio::test]
    async fn volume_binding_snapshot_reads_informer_stores() {
        use kubernetes_rs_storage::MemoryStorage;
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/persistentvolumeclaims/a/c1", &pvc("a", "c1"))
            .await
            .unwrap();
        storage
            .create("/registry/persistentvolumeclaims/b/c2", &pvc("b", "c2"))
            .await
            .unwrap();
        storage
            .create("/registry/persistentvolumes/pv-a", &pv("pv-a"))
            .await
            .unwrap();
        storage
            .create(
                "/registry/csistoragecapacities/a/cap-a",
                &capacity("a", "cap-a"),
            )
            .await
            .unwrap();
        let volumes = VolumeReflectors::for_storage(&storage);
        volumes.spawn(&kubernetes_rs_common::signal::ShutdownContext::new());
        volumes.wait_for_cache_sync().await;

        let snap = volumes.volume_snapshot("a");
        assert_eq!(snap.pvcs.len(), 1);
        assert_eq!(snap.pvcs[0].metadata.name, "c1");
        assert_eq!(snap.pvs.len(), 1);
        assert_eq!(snap.csi_capacities.len(), 1);

        // A capacity in another namespace is visible to every pod's cycle.
        storage
            .create(
                "/registry/csistoragecapacities/b/cap-b",
                &capacity("b", "cap-b"),
            )
            .await
            .unwrap();
        until(|| volumes.volume_snapshot("a").csi_capacities.len() == 2).await;

        storage
            .delete("/registry/csistoragecapacities/a/cap-a")
            .await
            .unwrap();
        until(|| volumes.volume_snapshot("a").csi_capacities.len() == 1).await;
        assert_eq!(
            volumes.volume_snapshot("a").csi_capacities[0].metadata.name,
            "cap-b"
        );
    }

    fn pod(ns: &str, name: &str) -> Pod {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": ns, "uid": format!("{ns}-{name}-uid")},
            "spec": {"containers": [{"name": "main", "image": "busybox"}]},
            "status": {"phase": "Pending"}
        }))
        .unwrap()
    }

    fn node(name: &str) -> Node {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": name, "uid": format!("{name}-uid")},
            "status": {"capacity": {"cpu": "4", "pods": "110"},
                       "allocatable": {"cpu": "4", "pods": "110"}}
        }))
        .unwrap()
    }

    /// The storage-mode pods/nodes informers (#3794), like the volume listers
    /// (csi.go `pvLister` et al.): the initial list fills the stores, and
    /// create/update/delete events reach them from the watch without a
    /// per-cycle list.
    /// `informerFactory.Start(ctx.Done())`: the informers stop with the context.
    #[tokio::test]
    async fn storage_listers_stop_with_the_context() {
        use kubernetes_rs_storage::MemoryStorage;
        let storage = Arc::new(MemoryStorage::new());
        let listers = StorageListers::for_storage(&storage);
        let stop = kubernetes_rs_common::signal::ShutdownContext::new();
        listers.spawn(&stop);
        listers.wait_for_cache_sync().await;

        stop.cancel();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        storage
            .create("/registry/nodes/n-a", &node("n-a"))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(listers.nodes().is_empty());
    }

    #[tokio::test]
    async fn storage_listers_follow_the_store() {
        use kubernetes_rs_storage::MemoryStorage;
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/pods/default/p-a", &pod("default", "p-a"))
            .await
            .unwrap();
        storage
            .create("/registry/pods/default/p-b", &pod("default", "p-b"))
            .await
            .unwrap();
        storage
            .create("/registry/nodes/n-a", &node("n-a"))
            .await
            .unwrap();

        let listers = StorageListers::for_storage(&storage);
        listers.spawn(&kubernetes_rs_common::signal::ShutdownContext::new());
        listers.wait_for_cache_sync().await;

        assert_eq!(listers.pods().len(), 2);
        assert_eq!(listers.nodes().len(), 1);

        // A new pod and node reach the stores from the watch.
        storage
            .create("/registry/pods/default/p-c", &pod("default", "p-c"))
            .await
            .unwrap();
        storage
            .create("/registry/nodes/n-b", &node("n-b"))
            .await
            .unwrap();
        until(|| listers.pods().len() == 3).await;
        until(|| listers.nodes().len() == 2).await;

        // An update is reflected in the store.
        let mut updated = pod("default", "p-a");
        updated.metadata.labels = Some([("k".to_string(), "v".to_string())].into());
        storage
            .update("/registry/pods/default/p-a", &updated)
            .await
            .unwrap();
        until(|| {
            listers
                .pods()
                .iter()
                .any(|p| p.metadata.name == "p-a" && p.metadata.labels.is_some())
        })
        .await;

        // A delete is reflected in the store.
        storage.delete("/registry/pods/default/p-b").await.unwrap();
        until(|| listers.pods().iter().all(|p| p.metadata.name != "p-b")).await;
        assert_eq!(listers.pods().len(), 2);
    }

    /// The read path behind the run loop: with the informers running, the
    /// storage mode reads from the stores (the API-mode shape); with no
    /// informers, it re-lists.
    #[tokio::test]
    async fn storage_listers_back_list_pods_and_list_nodes() {
        use kubernetes_rs_storage::MemoryStorage;
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/pods/default/p-a", &pod("default", "p-a"))
            .await
            .unwrap();
        storage
            .create("/registry/nodes/n-a", &node("n-a"))
            .await
            .unwrap();

        let data = DataPlane::Storage(storage.clone());

        // No informers: the in-process list fallback.
        assert_eq!(data.list_pods(None).await.unwrap().len(), 1);
        assert_eq!(data.list_nodes(None).await.unwrap().len(), 1);

        let listers = StorageListers::for_storage(&storage);
        listers.spawn(&kubernetes_rs_common::signal::ShutdownContext::new());
        listers.wait_for_cache_sync().await;

        // With the informers: the reflector stores serve the same reads.
        assert_eq!(data.list_pods(Some(&listers)).await.unwrap().len(), 1);
        assert_eq!(data.list_nodes(Some(&listers)).await.unwrap().len(), 1);

        // A storage write is visible through both paths once the watch
        // stream lands — the stores track the store, not a snapshot.
        storage
            .create("/registry/pods/default/p-b", &pod("default", "p-b"))
            .await
            .unwrap();
        until(|| listers.pods().len() == 2).await;
        assert_eq!(data.list_pods(Some(&listers)).await.unwrap().len(), 2);
        assert_eq!(data.list_pods(None).await.unwrap().len(), 2);

        // A delete is reflected through the store-backed read.
        storage.delete("/registry/pods/default/p-b").await.unwrap();
        until(|| listers.pods().len() == 1).await;
        assert_eq!(data.list_pods(Some(&listers)).await.unwrap().len(), 1);
        assert_eq!(data.list_pods(None).await.unwrap().len(), 1);
    }

    /// `newPodInformer` (scheduler.go:651-656): the pod informer carries the
    /// field selector `status.phase!=Succeeded,status.phase!=Failed`, so a
    /// terminal pod is never listed, and a pod that turns terminal leaves the
    /// cache as a DELETED.
    #[tokio::test]
    async fn storage_pod_lister_excludes_terminal_pods() {
        use kubernetes_rs_storage::MemoryStorage;
        let with_phase = |name: &str, phase: &str| {
            let mut p = pod("default", name);
            p.status = Some(serde_json::from_value(json!({ "phase": phase })).unwrap());
            p
        };
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/pods/default/run", &with_phase("run", "Running"))
            .await
            .unwrap();
        storage
            .create(
                "/registry/pods/default/done",
                &with_phase("done", "Succeeded"),
            )
            .await
            .unwrap();

        let listers = StorageListers::for_storage(&storage);
        listers.spawn(&kubernetes_rs_common::signal::ShutdownContext::new());
        listers.wait_for_cache_sync().await;
        let names = |l: &StorageListers| {
            let mut n: Vec<_> = l.pods().into_iter().map(|p| p.metadata.name).collect();
            n.sort();
            n
        };
        assert_eq!(names(&listers), vec!["run"], "terminal pod not listed");

        // A watch event for a pod that never matched is not reported.
        storage
            .create("/registry/pods/default/bad", &with_phase("bad", "Failed"))
            .await
            .unwrap();
        // A running pod turning Failed leaves the cache; a new one enters it.
        storage
            .update("/registry/pods/default/run", &with_phase("run", "Failed"))
            .await
            .unwrap();
        storage
            .create("/registry/pods/default/new", &with_phase("new", "Pending"))
            .await
            .unwrap();
        until(|| names(&listers) == vec!["new"]).await;
    }
}
