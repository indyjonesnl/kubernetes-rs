//! The CEL `request` variable of the ValidatingAdmissionPolicy plugin.
//!
//! `CreateAdmissionRequest`
//! (apiserver/pkg/admission/plugin/cel/condition.go:124-193) builds the
//! `admissionv1.AdmissionRequest` the webhooks receive, and `newActivation`
//! (cel/activation.go:64) converts it to `request`. Its declared fields are
//! `BuildRequestType` (cel/compile.go:48-89).

use crate::cel_evaluators::VapAuthorizer;
use crate::{operation_options, AdmissionWebhookManager};
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::{json, Value};
use std::sync::Arc;

fn attrs(dry_run: bool, subresource: &str) -> VapAuthorizer {
    VapAuthorizer {
        user: UserInfo {
            username: "alice".into(),
            uid: "u1".into(),
            groups: vec!["devs".into()],
            extra: [("scopes".to_string(), vec!["a".to_string()])].into(),
        },
        authorizer: Arc::new(AlwaysAllowAuthorizer),
        subresource: subresource.into(),
        resource: GroupVersionResource {
            group: String::new(),
            version: "v1".into(),
            resource: "configmaps".into(),
        },
        dry_run,
    }
}

async fn manager(spec: Value) -> AdmissionWebhookManager<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let mut spec = spec;
    spec["failurePolicy"] = json!("Fail");
    spec["matchConstraints"] = json!({});
    storage
        .create::<Value>(
            "/registry/validatingadmissionpolicies/p",
            &json!({"metadata": {"name": "p"}, "spec": spec}),
        )
        .await
        .unwrap();
    storage
        .create::<Value>(
            "/registry/validatingadmissionpolicybindings/b",
            &json!({"metadata": {"name": "b"},
                    "spec": {"policyName": "p", "validationActions": ["Deny"]}}),
        )
        .await
        .unwrap();
    AdmissionWebhookManager::new(storage)
}

/// Runs the policy whose single validation is `expression`.
async fn check(
    expression: &str,
    operation: Operation,
    options: Option<Value>,
    attributes: VapAuthorizer,
) {
    let m = manager(json!({"validations": [{"expression": expression}]})).await;
    let gvk = GroupVersionKind {
        group: String::new(),
        version: "v1".into(),
        kind: "ConfigMap".into(),
    };
    let cm = json!({"metadata": {"name": "cm1", "namespace": "ns1"}});
    let (object, old) = match operation {
        Operation::Delete => (None, Some(&cm)),
        _ => (Some(&cm), None),
    };
    let r = operation_options::scope(
        options,
        m.run_validating_admission_policies_authz(
            &operation,
            &gvk,
            object,
            old,
            Some("configmaps"),
            Some("ns1"),
            "cm1",
            Some(&attributes),
        ),
    )
    .await;
    assert!(r.is_ok(), "{expression}: {r:?}");
}

#[tokio::test]
async fn request_carries_the_operation_options() {
    check(
        "request.options.kind == 'CreateOptions' && request.options.fieldManager == 'me'",
        Operation::Create,
        Some(json!({"kind": "CreateOptions", "fieldManager": "me"})),
        attrs(false, ""),
    )
    .await;
}

/// A nil `RawExtension` marshals to `null`.
#[tokio::test]
async fn request_options_is_null_without_options() {
    check(
        "request.options == null",
        Operation::Create,
        None,
        attrs(false, ""),
    )
    .await;
}

#[tokio::test]
async fn request_carries_dry_run() {
    check("request.dryRun", Operation::Create, None, attrs(true, "")).await;
    check("!request.dryRun", Operation::Create, None, attrs(false, "")).await;
}

#[tokio::test]
async fn request_carries_resource_and_original_request() {
    check(
        "request.resource.version == 'v1' && request.resource.resource == 'configmaps' \
         && request.requestKind.kind == 'ConfigMap' \
         && request.requestResource.resource == 'configmaps' \
         && !has(request.subResource) && !has(request.requestSubResource)",
        Operation::Create,
        None,
        attrs(false, ""),
    )
    .await;
    check(
        "request.subResource == 'status' && request.requestSubResource == 'status'",
        Operation::Update,
        None,
        attrs(false, "status"),
    )
    .await;
}

#[tokio::test]
async fn request_name_on_delete_and_user_extra() {
    check(
        "request.name == 'cm1' && request.userInfo.extra['scopes'] == ['a']",
        Operation::Delete,
        None,
        attrs(false, ""),
    )
    .await;
}

#[tokio::test]
async fn match_conditions_see_the_same_request() {
    let m = manager(json!({
        "matchConditions": [{"name": "c", "expression": "request.options.fieldManager == 'me'"}],
        "validations": [{"expression": "false", "message": "nope"}]
    }))
    .await;
    let gvk = GroupVersionKind {
        group: String::new(),
        version: "v1".into(),
        kind: "ConfigMap".into(),
    };
    let cm = json!({"metadata": {"name": "cm1", "namespace": "ns1"}});
    let attributes = attrs(false, "");
    let e = operation_options::scope(
        Some(json!({"fieldManager": "me"})),
        m.run_validating_admission_policies_authz(
            &Operation::Create,
            &gvk,
            Some(&cm),
            None,
            Some("configmaps"),
            Some("ns1"),
            "cm1",
            Some(&attributes),
        ),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(e.contains("nope"), "{e}");
}
