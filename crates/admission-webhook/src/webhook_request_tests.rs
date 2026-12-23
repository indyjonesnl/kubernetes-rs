//! The `request` variable of webhook `matchConditions`.
//!
//! `matcher.Match` binds `CreateAdmissionRequest`
//! (apiserver/pkg/admission/plugin/webhook/matchconditions/matcher.go:86),
//! the whole `admissionv1.AdmissionRequest`
//! (cel/condition.go:124-193) the webhook is then sent.

use crate::{operation_options, AdmissionWebhookManager};
use kubernetes_rs_common::admission::{
    AdmissionResponse, GroupVersionKind, GroupVersionResource, Operation, UserInfo,
};
use kubernetes_rs_common::Error;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::{json, Value};
use std::sync::Arc;

/// Runs a webhook nothing listens for, guarded by `expression`: a matching
/// condition ends in a failed call, a non-matching one in `Allow`.
async fn run(kind: &str, expression: &str) -> Result<AdmissionResponse, Error> {
    let storage = Arc::new(MemoryStorage::new());
    let plural = format!("{}webhookconfigurations", kind.to_lowercase());
    storage
        .create::<Value>(
            &format!("/registry/{plural}/w"),
            &json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": format!("{kind}WebhookConfiguration"),
                "metadata": {"name": "w"},
                "webhooks": [{
                    "name": "w.example.com",
                    "clientConfig": {"url": "http://127.0.0.1:1/"},
                    "rules": [{"operations": ["CREATE"], "apiGroups": [""],
                               "apiVersions": ["v1"], "resources": ["pods/exec"]}],
                    "failurePolicy": "Fail",
                    "sideEffects": "None",
                    "timeoutSeconds": 2,
                    "admissionReviewVersions": ["v1"],
                    "matchConditions": [{"name": "c", "expression": expression}],
                }],
            }),
        )
        .await
        .unwrap();
    let manager = AdmissionWebhookManager::new(storage);
    let gvk = GroupVersionKind {
        group: String::new(),
        version: "v1".into(),
        kind: "PodExecOptions".into(),
    };
    let gvr = GroupVersionResource {
        group: String::new(),
        version: "v1".into(),
        resource: "pods/exec".into(),
    };
    let user = UserInfo::from(&kubernetes_rs_common::auth::UserInfo {
        username: "alice".into(),
        uid: String::new(),
        groups: vec!["devs".into()],
        extra: [("scopes".to_string(), vec!["a".to_string()])].into(),
    });
    let object = Some(json!({"metadata": {"name": "p"}}));
    let options = Some(json!({"kind": "CreateOptions"}));
    operation_options::scope(options, async {
        if kind == "Validating" {
            manager
                .run_validating_webhooks(
                    &Operation::Create,
                    &gvk,
                    &gvr,
                    Some("ns"),
                    "p",
                    object,
                    None,
                    &user,
                )
                .await
        } else {
            manager
                .run_mutating_webhooks(
                    &Operation::Create,
                    &gvk,
                    &gvr,
                    Some("ns"),
                    "p",
                    object,
                    None,
                    &user,
                )
                .await
                .map(|(r, _)| r)
        }
    })
    .await
}

const WHOLE_REQUEST: &str = "request.userInfo.extra['scopes'][0] == 'a' \
    && !has(request.userInfo.uid) && request.userInfo.username == 'alice' \
    && request.kind.kind == 'PodExecOptions' && request.requestKind.kind == 'PodExecOptions' \
    && request.resource.resource == 'pods' && request.requestResource.resource == 'pods' \
    && request.subResource == 'exec' && request.requestSubResource == 'exec' \
    && request.name == 'p' && request.namespace == 'ns' && request.operation == 'CREATE' \
    && request.dryRun == false && request.options.kind == 'CreateOptions' \
    && !has(request.object) && !has(request.uid)";

#[tokio::test]
async fn match_conditions_see_the_whole_admission_request() {
    for kind in ["Validating", "Mutating"] {
        let err = run(kind, WHOLE_REQUEST).await.expect_err(kind).to_string();
        assert!(err.contains("failed to call webhook"), "{kind}: {err}");
    }
}
