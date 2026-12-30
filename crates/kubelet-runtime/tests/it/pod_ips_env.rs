//! The pod IPs of the downward API at container start
//! (`makeEnvironmentVariables` is given `podStatus.IPs`, pkg/kubelet).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet_runtime::cri_runtime::CriContainerRuntime;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const SANDBOX_IP: &str = "192.168.192.168";

/// Starts a pod whose API status has `status_ip` as its only pod IP (or no
/// status) on a node with `host_ips`, and returns
/// `(status.podIP, status.podIPs)` as its container got them.
async fn pod_ip_env(spec: Value, status_ip: Option<&str>, host_ips: &[&str]) -> (String, String) {
    let fake = kubernetes_rs_cri::fake::FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI")
        .with_host_ips(Arc::new(Mutex::new(
            host_ips.iter().map(|ip| ip.to_string()).collect(),
        )));
    let field = |name: &str, path: &str| json!({"name": name, "valueFrom": {"fieldRef": {"fieldPath": path}}});
    let mut spec = spec;
    spec["containers"] = json!([{"name": "c", "image": "busybox:latest", "env": [
        field("IP", "status.podIP"), field("IPS", "status.podIPs")
    ]}]);
    let mut pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "uid-ip"},
        "spec": spec
    }))
    .unwrap();
    if let Some(ip) = status_ip {
        let pod_ips = if ip.is_empty() {
            json!([])
        } else {
            json!([{ "ip": ip }])
        };
        pod.status = serde_json::from_value(json!({
            "podIP": ip, "podIPs": pod_ips,
            "hostIP": "10.9.9.9", "hostIPs": [{"ip": "10.9.9.9"}]
        }))
        .unwrap();
    }
    runtime.start_pod(&pod).await.expect("start pod");
    let envs = fake.create_configs()[0].envs.clone();
    let get = |name: &str| {
        envs.iter()
            .find(|e| e.key == name)
            .map(|e| String::from_utf8_lossy(&e.value).into_owned())
            .unwrap_or_default()
    };
    (get("IP"), get("IPS"))
}

const NODE: &[&str] = &["10.9.9.9"];

/// `podStatus.IPs` of a new sandbox replace the passed-in ones
/// (kuberuntime_manager.go:1620-1627).
#[tokio::test]
async fn pod_ips_are_the_sandboxes_not_the_api_status() {
    let want = (SANDBOX_IP.to_string(), SANDBOX_IP.to_string());
    assert_eq!(pod_ip_env(json!({}), Some("10.0.0.9"), NODE).await, want);
    assert_eq!(pod_ip_env(json!({}), None, NODE).await, want);
}

/// "HostNetwork Pods inherit the node IPs as PodIPs" (kubelet_pods.go:2035-2043),
/// whatever the API status says.
#[tokio::test]
async fn host_network_pod_ips_are_the_node_ips() {
    let want = ("10.9.9.9".to_string(), "10.9.9.9".to_string());
    for status_ip in [None, Some(""), Some("10.0.0.9")] {
        let got = pod_ip_env(json!({"hostNetwork": true}), status_ip, NODE).await;
        assert_eq!(got, want, "status.podIP {status_ip:?}");
    }
}

/// "Secondary IP is not set #105320" (kubelet_pods.go:2044-2049).
#[tokio::test]
async fn host_network_pod_gets_both_families_of_a_dual_stack_node() {
    let want = ("10.9.9.9".to_string(), "10.9.9.9,fd00::9".to_string());
    for status_ip in [None, Some("10.9.9.9")] {
        let got = pod_ip_env(
            json!({"hostNetwork": true}),
            status_ip,
            &["10.9.9.9", "fd00::9"],
        )
        .await;
        assert_eq!(got, want, "status.podIP {status_ip:?}");
    }
}
