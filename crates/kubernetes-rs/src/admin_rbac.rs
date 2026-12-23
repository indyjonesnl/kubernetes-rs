//! The RBAC `kubeadm init` adds on top of the bootstrap policy, for the PKI in
//! [`crate::pki`]:
//!
//! - `EnsureAdminClusterRoleBindingImpl`
//!   (cmd/kubeadm/app/phases/kubeconfig/kubeconfig.go): `admin.conf`'s group
//!   is bound to `cluster-admin`, with `admin.conf` itself or, when that is
//!   forbidden, with `super-admin.conf`;
//! - `AllowAPIServerToAccessKubeletAPI`
//!   (phases/bootstraptoken/node/tlsbootstrap.go): the api-server's kubelet
//!   client certificate is bound to `system:kubelet-api-admin`.

use anyhow::{bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::{json, Value};
use std::time::Duration;

const BINDINGS: &str = "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings";
/// `ClusterAdminsGroupAndClusterRoleBinding` (cmd/kubeadm/app/constants).
const ADMINS_BINDING: &str = "kubeadm:cluster-admins";
/// `KubeletAPIAdminClusterRoleBindingName`.
const KUBELET_API_BINDING: &str = "kubeadm:apiserver-kubelet-client";
/// `KubernetesAPICall`, the default timeout.
const API_CALL_TIMEOUT: Duration = Duration::from_secs(60);
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

fn binding(name: &str, role: &str, kind: &str, subject: &str) -> Value {
    json!({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "ClusterRoleBinding",
        "metadata": {"name": name},
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": role},
        "subjects": [{"apiGroup": "rbac.authorization.k8s.io", "kind": kind, "name": subject}],
    })
}

/// Create `object`, retrying while the api-server is not answering yet. An
/// existing binding is updated when `update`. `Ok(false)`: `client` may not.
async fn create(client: &ApiClient, object: &Value, update: bool) -> Result<bool> {
    let deadline = tokio::time::Instant::now() + API_CALL_TIMEOUT;
    loop {
        let (status, result) = client.post_with_status::<_, Value>(BINDINGS, object).await;
        let error = match (status, result) {
            (_, Ok(_)) => return Ok(true),
            (403, _) => return Ok(false),
            (409, _) if !update => return Ok(true),
            (409, _) => {
                let name = object["metadata"]["name"].as_str().unwrap_or_default();
                match client
                    .put::<_, Value>(&format!("{BINDINGS}/{name}"), object)
                    .await
                {
                    Ok(_) => return Ok(true),
                    Err(e) => e,
                }
            }
            (_, Err(e)) => e,
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(error);
        }
        tokio::time::sleep(RETRY_INTERVAL).await;
    }
}

pub async fn ensure(admin: &ApiClient, super_admin: &ApiClient) -> Result<()> {
    let admins = binding(ADMINS_BINDING, "cluster-admin", "Group", ADMINS_BINDING);
    if !create(admin, &admins, false).await? && !create(super_admin, &admins, false).await? {
        bail!("unable to create the ClusterRoleBinding {ADMINS_BINDING}: forbidden");
    }
    let kubelet = binding(
        KUBELET_API_BINDING,
        "system:kubelet-api-admin",
        "User",
        "kube-apiserver-kubelet-client",
    );
    if !create(admin, &kubelet, true).await? {
        bail!("unable to create the ClusterRoleBinding {KUBELET_API_BINDING}: forbidden");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// An api-server that answers each request with the status `answer` picks
    /// for (token, method), and records them.
    async fn fake(
        answer: fn(&str, &str) -> u16,
    ) -> (String, Arc<Mutex<Vec<(String, String, String)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let seen = seen.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        let n = stream.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        let text = String::from_utf8_lossy(&buf).into_owned();
                        let Some((head, body)) = text.split_once("\r\n\r\n") else {
                            continue;
                        };
                        let header = |name: &str| {
                            head.lines().find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case(name).then(|| v.trim().to_string())
                            })
                        };
                        let length: usize = header("content-length")
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(0);
                        if body.len() < length {
                            continue;
                        }
                        let method = head.split(' ').next().unwrap().to_string();
                        let token = header("authorization")
                            .and_then(|v| v.strip_prefix("Bearer ").map(str::to_string))
                            .unwrap_or_default();
                        let object: Value = serde_json::from_str(body).unwrap();
                        let name = object["metadata"]["name"].as_str().unwrap().to_string();
                        let status = answer(&token, &method);
                        seen.lock().unwrap().push((token, method, name));
                        let reply = object.to_string();
                        let response = format!(
                            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                            reply.len()
                        );
                        let _ = stream.write_all(response.as_bytes()).await;
                        return;
                    }
                });
            }
        });
        (url, calls)
    }

    async fn run(answer: fn(&str, &str) -> u16) -> (Result<()>, Vec<String>) {
        let (url, calls) = fake(answer).await;
        let client = |token: &str| ApiClient::new(&url, false, Some(token.into())).unwrap();
        let result = ensure(&client("admin"), &client("super-admin")).await;
        let calls = calls.lock().unwrap();
        let calls = calls
            .iter()
            .map(|(t, m, n)| format!("{t} {m} {n}"))
            .collect();
        (result, calls)
    }

    #[tokio::test]
    async fn super_admin_creates_the_binding_admin_may_not() {
        let (result, calls) = run(|token, method| match (token, method) {
            ("admin", "POST") => 403,
            _ => 201,
        })
        .await;
        assert!(result.is_err(), "the kubelet binding is forbidden too");
        assert_eq!(
            calls[..2],
            [
                "admin POST kubeadm:cluster-admins",
                "super-admin POST kubeadm:cluster-admins"
            ]
        );
    }

    #[tokio::test]
    async fn existing_bindings_are_kept_or_updated() {
        let (result, calls) = run(|_, method| if method == "POST" { 409 } else { 200 }).await;
        result.unwrap();
        assert_eq!(
            calls,
            [
                "admin POST kubeadm:cluster-admins",
                "admin POST kubeadm:apiserver-kubelet-client",
                "admin PUT kubeadm:apiserver-kubelet-client",
            ]
        );
    }
}
