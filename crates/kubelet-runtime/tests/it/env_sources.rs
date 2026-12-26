//! The API reads behind `makeEnvironmentVariables`
//! (`pkg/kubelet/kubelet_pods.go`, release-1.35): a failed read fails the
//! container instead of starting it with variables missing.

use std::sync::Arc;

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::CriContainerRuntime;
use kubernetes_rs_kubelet_runtime::volumes::VolumeManager;
use kubernetes_rs_storage::{MemoryStorage, StorageBackend};

fn pod(name: &str, source: Option<&str>, env_from: serde_json::Value) -> Pod {
    let annotations = source.map(|s| serde_json::json!({ "kubernetes.io/config.source": s }));
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {
            "name": name, "namespace": "default", "uid": name, "annotations": annotations
        },
        "spec": {"containers": [{
            "name": "app", "image": "busybox:latest", "imagePullPolicy": "Never",
            "envFrom": env_from
        }]}
    }))
    .unwrap()
}

async fn synced(runtime: &CriContainerRuntime) {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !runtime.services_have_synced() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the Service lister never synced");
}

#[tokio::test]
async fn a_failed_env_source_read_fails_the_container() {
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let memory = Arc::new(MemoryStorage::new());
    let volumes = VolumeManager::new_with_recording_empty_dir_mounts(
        dir.path().join("volumes").display().to_string(),
        Some(Arc::new(StorageBackend::Memory(Arc::clone(&memory)))),
        kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
    );
    // The Service lister's initial list never succeeds until told to.
    memory.inject_list_errors(usize::MAX);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI")
        .with_volumes(volumes);
    let none = serde_json::json!([]);
    let unlinked = |name: &str, source| {
        let mut pod = pod(name, source, none.clone());
        pod.spec.as_mut().unwrap().enable_service_links = Some(false);
        pod
    };

    // The Services have never been read: with links or without, only a static
    // pod starts.
    for pod in [
        pod("linked", None, none.clone()),
        unlinked("unlinked", None),
    ] {
        let err = runtime.start_pod(&pod).await.unwrap_err().to_string();
        assert!(
            err.contains("services have not yet been read at least once"),
            "{err}"
        );
    }
    runtime
        .start_pod(&pod("static", Some("file"), none.clone()))
        .await
        .unwrap();

    memory.inject_list_errors(0);
    synced(&runtime).await;
    runtime
        .start_pod(&pod("linked-later", None, none.clone()))
        .await
        .unwrap();

    // Only a missing object is ignored for an optional source.
    for (kind, resource) in [("configMapRef", "configmaps"), ("secretRef", "secrets")] {
        let optional = serde_json::json!([{ kind: {"name": "cfg", "optional": true} }]);
        let key = kubernetes_rs_storage::build_key(resource, Some("default"), "cfg");
        memory.inject_get_errors(&key, 1);
        let err = runtime
            .start_pod(&pod(resource, None, optional.clone()))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("injected get error"), "{err}");
        runtime
            .start_pod(&pod(&format!("{resource}-absent"), None, optional))
            .await
            .unwrap();
    }
}
