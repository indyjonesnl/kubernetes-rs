//! `request.name` is the request's name, not the object's
//! (`admission.Attributes.GetName`, read by the policy plugins at
//! `plugin/cel/condition.go:168`): on a DELETE there is no object to take it
//! from, only the URL (delete.go:139).

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_apiserver_admission::plugins::EnabledForTest;
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::Admission;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::ConfigMap;
use kubernetes_rs_storage::{MemoryStorage, Storage, StorageBackend};
use serde_json::json;

async fn state() -> ApiServerState {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let policy = json!({
        "apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicy",
        "metadata": {"name": "keep"},
        "spec": {
            "matchConstraints": {"resourceRules": [{
                "apiGroups": [""], "apiVersions": ["v1"],
                "operations": ["DELETE"], "resources": ["configmaps"],
            }]},
            "validations": [{"expression": "request.name != 'kept'", "message": "kept"}],
        },
    });
    let binding = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "ValidatingAdmissionPolicyBinding",
        "metadata": {"name": "keep"},
        "spec": {"policyName": "keep", "validationActions": ["Deny"]},
    });
    for (key, value) in [
        ("/registry/validatingadmissionpolicies/keep", policy),
        ("/registry/validatingadmissionpolicybindings/keep", binding),
    ] {
        storage.create(key, &value).await.unwrap();
    }
    ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )
}

#[tokio::test]
async fn a_delete_carries_the_request_name() {
    let _g = EnabledForTest::new(&["ValidatingAdmissionPolicy"]);
    let state = state().await;
    let kind = GroupVersionKind {
        group: String::new(),
        version: "v1".into(),
        kind: "ConfigMap".into(),
    };
    let resource = GroupVersionResource {
        group: String::new(),
        version: "v1".into(),
        resource: "configmaps".into(),
    };
    let user = UserInfo {
        username: "u".into(),
        uid: String::new(),
        groups: vec![],
        extra: HashMap::new(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource: None,
        namespace: Some("default"),
        name: "kept",
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    let old: ConfigMap = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "kept", "namespace": "default"},
    }))
    .unwrap();
    let ctx = RequestContext::new(Some("default")).with_user(&user);
    let err = admission
        .validate(&ctx, Operation::Delete, None, Some(&old))
        .await
        .expect_err("the policy sees request.name");
    assert!(err.to_string().contains("kept"), "{err}");
}
