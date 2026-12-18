//! The kubeadm `kube-system/kube-proxy` DaemonSet is accepted once the
//! api-server runs with `--allow-privileged=true`.
//!
//! The vanilla-swap api-server leg restores kind's kube-system snapshot into
//! the kubernetes-rs api-server and failed with
//! `The DaemonSet "kube-proxy" is invalid:
//! spec.template.spec.containers[].securityContext.privileged: Forbidden:
//! disallowed by cluster policy`, so no kube-proxy ever ran. Upstream default
//! is `AllowPrivileged=false` (cmd/kube-apiserver/app/options/options.go:107,
//! pkg/capabilities/capabilities.go:87) and ValidatePodTemplateSpec →
//! ValidateSecurityContext (pkg/apis/core/validation/validation.go:8366)
//! enforces it; kubeadm passes `--allow-privileged=true`
//! (cmd/kubeadm/app/phases/controlplane/manifests.go:200).

use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

fn kube_proxy_daemonset() -> Value {
    json!({
        "apiVersion": "apps/v1",
        "kind": "DaemonSet",
        "metadata": { "name": "kube-proxy", "namespace": "kube-system" },
        "spec": {
            "selector": { "matchLabels": { "k8s-app": "kube-proxy" } },
            "template": {
                "metadata": { "labels": { "k8s-app": "kube-proxy" } },
                "spec": {
                    "hostNetwork": true,
                    "containers": [{
                        "name": "kube-proxy",
                        "image": "registry.k8s.io/kube-proxy:v1.35.0",
                        "command": ["/usr/local/bin/kube-proxy"],
                        "securityContext": { "privileged": true },
                    }],
                },
            },
        },
    })
}

#[tokio::test]
#[serial_test::serial]
async fn kube_proxy_daemonset_is_forbidden_without_allow_privileged() {
    kubernetes_rs_common::capabilities::reset_for_test();
    let api = TestApiServer::new();
    let (status, body) = api
        .send(
            "POST",
            "/apis/apps/v1/namespaces/kube-system/daemonsets",
            Some("application/json"),
            Some(&kube_proxy_daemonset()),
        )
        .await;
    assert_eq!(status.as_u16(), 422, "{body}");
    assert!(
        body.to_string().contains("disallowed by cluster policy"),
        "{body}"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn kube_proxy_daemonset_is_accepted_with_allow_privileged() {
    let _g = kubernetes_rs_common::capabilities::with_allow_privileged(true);
    let api = TestApiServer::new();
    let (status, body) = api
        .send(
            "POST",
            "/apis/apps/v1/namespaces/kube-system/daemonsets",
            Some("application/json"),
            Some(&kube_proxy_daemonset()),
        )
        .await;
    assert_eq!(status.as_u16(), 201, "{body}");
}
