//! Unit tests moved from `src/image_gc_cri.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use async_trait::async_trait;
    pub use kubernetes_rs_common::resources::{EventSource, EventType, ObjectReference};
    pub use kubernetes_rs_cri::{v1, CriClient};
    pub use kubernetes_rs_kubelet::image_gc::{
        FsStats, GcContainer, GcPod, Image, ImageGcRuntime, ImageSpec, NodeEventSink, StatsProvider,
    };
    pub use kubernetes_rs_kubelet::labels::{POD_NAMESPACE_LABEL, POD_NAME_LABEL, POD_UID_LABEL};
    pub use kubernetes_rs_storage::{EventRecorder, StorageBackend};
    pub use std::collections::HashMap;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet::image_gc_cri::*;

    /// `ImageFsStats` (cri_stats_provider.go:518): `Time` is the runtime's
    /// timestamp, not the time of the call.
    #[tokio::test]
    async fn image_fs_stats_keep_the_runtime_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("fake-cri.sock");
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let _server = fake.serve(&sock);
        fake.set_image_filesystems(vec![v1::FilesystemUsage {
            timestamp: 1_000_000_007,
            ..Default::default()
        }]);
        let cri = CriClient::connect(&format!("unix://{}", sock.display()))
            .await
            .unwrap();
        let stats = CriStatsProvider::new(cri).image_fs_stats().await.unwrap();
        assert_eq!(
            stats.time,
            Some(std::time::UNIX_EPOCH + std::time::Duration::new(1, 7))
        );
    }

    /// `ImageFsDevice` and `ImageFsStats` (cri_stats_provider.go:503-584)
    /// over several filesystems: one without an ID or unknown to this node is
    /// passed over by the device lookup and leaves the stats partial; any
    /// other lookup failure is an error.
    #[tokio::test]
    async fn image_filesystems_unknown_to_the_node_are_not_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("fake-cri.sock");
        let fake = kubernetes_rs_cri::fake::FakeCri::new();
        let _server = fake.serve(&sock);
        let cri = CriClient::connect(&format!("unix://{}", sock.display()))
            .await
            .unwrap();
        let provider = CriStatsProvider::new(cri);
        let at = |path: &std::path::Path| v1::FilesystemUsage {
            timestamp: 1_000_000_007,
            fs_id: Some(v1::FilesystemIdentifier {
                mountpoint: path.display().to_string(),
            }),
            ..Default::default()
        };
        let missing = dir.path().join("missing");
        // `statfs` below a regular file fails with ENOTDIR.
        let file = dir.path().join("file");
        std::fs::write(&file, "").unwrap();
        let broken = file.join("below");
        use std::os::unix::fs::MetadataExt;
        let device = std::fs::metadata(dir.path()).unwrap().dev();

        for filesystems in [
            Vec::new(),
            vec![v1::FilesystemUsage::default()],
            vec![at(&missing)],
        ] {
            fake.set_image_filesystems(filesystems);
            let err = provider.image_fs_device().await.unwrap_err();
            assert_eq!(err.to_string(), "imagefs device is not found");
        }

        fake.set_image_filesystems(vec![Default::default(), at(&missing), at(dir.path())]);
        assert_eq!(provider.image_fs_device().await.unwrap(), device);

        // Only the first filesystem's stats are returned.
        fake.set_image_filesystems(vec![at(&missing), at(dir.path())]);
        let stats = provider.image_fs_stats().await.unwrap();
        assert_eq!(
            stats,
            FsStats {
                time: Some(std::time::UNIX_EPOCH + std::time::Duration::new(1, 7)),
                ..Default::default()
            }
        );

        fake.set_image_filesystems(vec![at(&broken), at(dir.path())]);
        for err in [
            provider.image_fs_device().await.unwrap_err(),
            provider.image_fs_stats().await.unwrap_err(),
        ] {
            assert!(
                err.to_string().starts_with(
                    "get filesystem info: Failed to get the info of the filesystem with mountpoint"
                ),
                "{err}"
            );
        }
    }

    /// `toKubeContainer` (`kuberuntime/helpers.go:101-123`): `ImageID` is
    /// `c.ImageId`, falling back to `c.ImageRef` for pre-1.30 runtimes; a
    /// container without an id or image is skipped.
    #[test]
    fn to_gc_container_follows_to_kube_container() {
        let base = v1::Container {
            id: "c1".into(),
            image: Some(v1::ImageSpec {
                image: "busybox".into(),
                runtime_handler: "h".into(),
                ..Default::default()
            }),
            image_ref: "sha256:ref".into(),
            ..Default::default()
        };
        let c = to_gc_container(&base).unwrap();
        assert_eq!("sha256:ref", c.image_id);
        assert_eq!("h", c.image_runtime_handler);

        let with_id = v1::Container {
            image_id: "sha256:id".into(),
            ..base.clone()
        };
        assert_eq!("sha256:id", to_gc_container(&with_id).unwrap().image_id);

        assert!(to_gc_container(&v1::Container {
            id: String::new(),
            ..base.clone()
        })
        .is_none());
        assert!(to_gc_container(&v1::Container {
            image: None,
            ..base
        })
        .is_none());
    }
}
