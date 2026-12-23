//! `TestPodSandboxChanged` (pkg/kubelet/kuberuntime/util/util_test.go).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::pod_sandbox_changed;

fn pod(host_network: bool) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p"},
        "spec": {"hostNetwork": host_network, "containers": []}
    }))
    .unwrap()
}

fn sandbox(
    state: v1::PodSandboxState,
    network: v1::NamespaceMode,
    ip: &str,
) -> v1::PodSandboxStatus {
    v1::PodSandboxStatus {
        state: state as i32,
        linux: Some(v1::LinuxPodSandboxStatus {
            namespaces: Some(v1::Namespace {
                options: Some(v1::NamespaceOption {
                    network: network as i32,
                    ..Default::default()
                }),
            }),
        }),
        network: Some(v1::PodSandboxNetworkStatus {
            ip: ip.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn a_new_sandbox_is_needed() {
    use v1::NamespaceMode::{Node, Pod as PodNet};
    use v1::PodSandboxState::{SandboxNotready as NotReady, SandboxReady as Ready};

    let ready = || sandbox(Ready, PodNet, "10.0.0.1");
    for (name, host_network, statuses, want) in [
        ("none", false, vec![], true),
        ("two ready", false, vec![ready(), ready()], true),
        (
            "latest not ready",
            false,
            vec![sandbox(NotReady, PodNet, "10.0.0.1")],
            true,
        ),
        ("network namespace changed", true, vec![ready()], true),
        ("no address", false, vec![sandbox(Ready, PodNet, "")], true),
        (
            "host network has none",
            true,
            vec![sandbox(Ready, Node, "")],
            false,
        ),
        (
            "ready",
            false,
            vec![ready(), sandbox(NotReady, PodNet, "")],
            false,
        ),
    ] {
        assert_eq!(
            pod_sandbox_changed(&pod(host_network), &statuses),
            want,
            "{name}"
        );
    }
}
