//! NodeRestriction on Leases, CSINodes, ResourceSlices and CSRs, through the
//! admission chain. Cases from `plugin/pkg/admission/noderestriction/
//! admission_test.go`.

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;
use kubernetes_rs_apiserver_admission::plugins::EnabledForTest;
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::Admission;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::{CSINode, CertificateSigningRequest, Lease, ResourceSlice};
use kubernetes_rs_storage::{MemoryStorage, StorageBackend};
use serde_json::{json, Value};

async fn run<T>(
    group: &str,
    resource: &str,
    namespace: Option<&str>,
    op: Operation,
    obj: Value,
) -> Result<(), String>
where
    T: kubernetes_rs_apiserver_registry::rest::Object + serde::de::DeserializeOwned,
{
    let _g = EnabledForTest::new(&["NodeRestriction"]);
    let state = ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    let kind = GroupVersionKind {
        group: group.into(),
        version: "v1".into(),
        kind: String::new(),
    };
    let resource = GroupVersionResource {
        group: group.into(),
        version: "v1".into(),
        resource: resource.into(),
    };
    let user = UserInfo {
        username: "system:node:mine".into(),
        uid: String::new(),
        groups: vec!["system:nodes".into()],
        extra: HashMap::new(),
    };
    let url_name = match op {
        Operation::Create => String::new(),
        _ => obj["metadata"]["name"].as_str().unwrap().to_string(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource: None,
        namespace,
        name: &url_name,
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    let obj: T = serde_json::from_value(obj).unwrap();
    match op {
        Operation::Delete => admission.admit_delete(&obj).await,
        Operation::Update => admission
            .admit(op, obj.clone(), Some(&obj))
            .await
            .map(|_| ()),
        op => admission.admit(op, obj, None).await.map(|_| ()),
    }
    .map_err(|e| e.to_string())
}

fn assert_denied(result: Result<(), String>, message: &str) {
    let err = result.expect_err(message);
    assert!(err.contains(message), "{err}");
}

const OPS: [Operation; 3] = [Operation::Create, Operation::Update, Operation::Delete];

#[tokio::test]
async fn a_node_may_only_access_its_own_lease() {
    let lease = |name: &str, namespace: &str| {
        json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
               "metadata": {"name": name, "namespace": namespace}, "spec": {}})
    };
    let go = |name: &'static str, namespace: &'static str, op| {
        run::<Lease>(
            "coordination.k8s.io",
            "leases",
            Some(namespace),
            op,
            lease(name, namespace),
        )
    };
    for op in OPS {
        go("mine", "kube-node-lease", op.clone()).await.unwrap();
        assert_denied(
            go("other", "kube-node-lease", op.clone()).await,
            "can only access node lease with the same name as the requesting node",
        );
        assert_denied(
            go("mine", "default", op).await,
            r#"can only access leases in the "kube-node-lease" system namespace"#,
        );
    }
}

#[tokio::test]
async fn a_node_may_only_access_its_own_csi_node() {
    let go = |name: &str, op| {
        let obj = json!({"apiVersion": "storage.k8s.io/v1", "kind": "CSINode",
                         "metadata": {"name": name}, "spec": {"drivers": []}});
        run::<CSINode>("storage.k8s.io", "csinodes", None, op, obj)
    };
    for op in OPS {
        go("mine", op.clone()).await.unwrap();
        assert_denied(
            go("other", op).await,
            "can only access CSINode with the same name as the requesting node",
        );
    }
}

#[tokio::test]
async fn a_node_may_only_create_and_delete_its_own_resource_slices() {
    let go = |node: Option<&str>, op| {
        let mut spec = json!({"driver": "d", "pool": {"name": "p", "resourceSliceCount": 1}});
        match node {
            Some(node) => spec["nodeName"] = node.into(),
            None => spec["allNodes"] = true.into(),
        }
        let obj = json!({"apiVersion": "resource.k8s.io/v1", "kind": "ResourceSlice",
                         "metadata": {"name": "s"}, "spec": spec});
        run::<ResourceSlice>("resource.k8s.io", "resourceslices", None, op, obj)
    };
    for op in OPS {
        go(Some("mine"), op).await.unwrap();
    }
    for node in [Some("other"), None] {
        assert_denied(
            go(node, Operation::Create).await,
            "can only create ResourceSlice with the same NodeName as the requesting node",
        );
        assert_denied(
            go(node, Operation::Delete).await,
            "can only delete ResourceSlice with the same NodeName as the requesting node",
        );
        // Updates are left to the node authorizer.
        go(node, Operation::Update).await.unwrap();
    }
}

fn csr_request(common_name: &str) -> String {
    let mut params = rcgen::CertificateParams::default();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, common_name);
    let key = rcgen::KeyPair::generate().unwrap();
    let pem = params.serialize_request(&key).unwrap().pem().unwrap();
    base64::engine::general_purpose::STANDARD.encode(pem)
}

async fn create_csr(signer: &str, request: String) -> Result<(), String> {
    let obj = json!({"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest",
                     "metadata": {"name": "c"},
                     "spec": {"signerName": signer, "request": request, "usages": []}});
    run::<CertificateSigningRequest>(
        "certificates.k8s.io",
        "certificatesigningrequests",
        None,
        Operation::Create,
        obj,
    )
    .await
}

#[tokio::test]
async fn a_node_may_only_request_its_own_kubelet_certificates() {
    for signer in [
        "kubernetes.io/kubelet-serving",
        "kubernetes.io/kube-apiserver-client-kubelet",
    ] {
        create_csr(signer, csr_request("system:node:mine"))
            .await
            .unwrap();
        assert_denied(
            create_csr(signer, csr_request("system:node:other")).await,
            "can only create a node CSR with CN=system:node:mine",
        );
        assert_denied(
            create_csr(signer, "bm90IGEgY3Ny".to_string()).await,
            "unable to parse csr",
        );
    }
    create_csr("example.com/signer", csr_request("anything"))
        .await
        .unwrap();
}
