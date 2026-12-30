//! The `KUBERNETES_*` variables come from the `default/kubernetes` Service
//! (`getServiceEnvVarMap`, `pkg/kubelet/kubelet_pods.go:690-742`), unless the
//! address is overridden (`KUBERNETES_SERVICE_HOST_OVERRIDE`).

use kubernetes_rs_common::resources::{Pod, Service};
use kubernetes_rs_kubelet_runtime::cri_runtime::CriContainerRuntime;
use kubernetes_rs_kubelet_runtime::volumes::VolumeManager;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

fn service(namespace: &str, ip: &str, port: u16) -> Service {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "kubernetes", "namespace": namespace},
        "spec": {"clusterIP": ip,
            "ports": [{"name": "https", "port": port, "protocol": "TCP"}]}
    }))
    .unwrap()
}

/// The env of the container of a pod in `namespace` without service links (or
/// with them), over `services`.
async fn container_env(
    services: &[Service],
    override_host: Option<&str>,
    namespace: &str,
    service_links: bool,
) -> HashMap<String, String> {
    let fake = kubernetes_rs_cri::fake::FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let storage = Arc::new(StorageBackend::new_memory());
    for service in services {
        let ns = service.metadata.namespace.as_deref();
        storage
            .create(&build_key("services", ns, "kubernetes"), service)
            .await
            .unwrap();
    }
    let volumes = VolumeManager::new_with_recording_empty_dir_mounts(
        dir.path().join("volumes").display().to_string(),
        Some(storage),
        kubernetes_rs_common::auth::TokenManager::new_auto(b"test-secret"),
    );
    let mut runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI")
        .with_volumes(volumes);
    if let Some(host) = override_host {
        runtime = runtime.with_service_host(host, "443");
    }
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !runtime.services_have_synced() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the Service lister never synced");
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": namespace, "uid": "uid-env"},
        "spec": {"enableServiceLinks": service_links,
            "containers": [{"name": "c", "image": "busybox:latest"}]}
    }))
    .unwrap();
    runtime.start_pod(&pod).await.expect("start pod");
    fake.create_configs()[0]
        .envs
        .iter()
        .map(|e| {
            let value = String::from_utf8_lossy(&e.value).into_owned();
            (e.key.clone(), value)
        })
        .collect()
}

#[tokio::test]
async fn the_master_variables_are_those_of_the_kubernetes_service() {
    let services = [service("default", "10.0.7.1", 6443)];
    for namespace in ["default", "other"] {
        let env = container_env(&services, None, namespace, false).await;
        assert_eq!(env["KUBERNETES_SERVICE_HOST"], "10.0.7.1");
        assert_eq!(env["KUBERNETES_SERVICE_PORT"], "6443");
        assert_eq!(env["KUBERNETES_SERVICE_PORT_HTTPS"], "6443");
        assert_eq!(env["KUBERNETES_PORT"], "tcp://10.0.7.1:6443");
        assert_eq!(env["KUBERNETES_PORT_6443_TCP_ADDR"], "10.0.7.1");
    }
}

#[tokio::test]
async fn there_are_no_master_variables_without_the_service() {
    let env = container_env(&[], None, "default", true).await;
    assert!(!env.keys().any(|k| k.starts_with("KUBERNETES_")), "{env:?}");
}

/// With service links, a Service of the pod's namespace replaces the master
/// Service of the same name (`kubelet_pods.go:724-730`).
#[tokio::test]
async fn a_namespace_service_named_kubernetes_replaces_the_master_one() {
    let services = [
        service("default", "10.0.7.1", 443),
        service("other", "10.0.9.9", 8443),
    ];
    let env = container_env(&services, None, "other", true).await;
    assert_eq!(env["KUBERNETES_SERVICE_HOST"], "10.0.9.9");
    assert_eq!(env["KUBERNETES_SERVICE_PORT"], "8443");
    let env = container_env(&services, None, "other", false).await;
    assert_eq!(env["KUBERNETES_SERVICE_HOST"], "10.0.7.1");
}

#[tokio::test]
async fn an_overridden_address_wins_over_the_service() {
    let services = [service("default", "10.0.7.1", 6443)];
    for service_links in [true, false] {
        let env = container_env(&services, Some("api-server"), "default", service_links).await;
        assert_eq!(env["KUBERNETES_SERVICE_HOST"], "api-server");
        assert_eq!(env["KUBERNETES_SERVICE_PORT"], "443");
    }
}
