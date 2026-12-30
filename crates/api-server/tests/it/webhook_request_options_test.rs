// `AdmissionRequest.options` carries the operation's actual options object.
//
// Upstream sends `Options: runtime.RawExtension{Object: attr.GetOperationOptions()}`
// (admission/plugin/webhook/request/admissionreview.go:213,279); the REST
// handlers put the options they decoded into the attributes
// (endpoints/handlers/create.go:182, update.go:176-218, delete.go:139,
// patch.go:811-835). These tests run the api-server's `Admission` chain with
// the options a handler passes and read what a webhook receives.

use kubernetes_rs_api_server::endpoints::handlers::admission::{Admission, OperationOptions};
use kubernetes_rs_api_server::registry::rest::RequestContext;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_common::{
    admission::{
        AdmissionReview, AdmissionReviewResponse, GroupVersionKind, GroupVersionResource, Operation,
    },
    auth::UserInfo,
    resources::{
        ConfigMap, MutatingWebhook, MutatingWebhookConfiguration, OperationType, Rule,
        RuleWithOperations, SideEffectClass, ValidatingWebhook, ValidatingWebhookConfiguration,
        WebhookClientConfig,
    },
    types::ObjectMeta,
};
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use kubernetes_rs_test_support::harness::TestApiServer;
use kubernetes_rs_test_support::mock_http::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<(Operation, Option<Value>)>>>;

fn state() -> ApiServerState {
    use kubernetes_rs_common::auth::TokenManager;
    use kubernetes_rs_common::authz::{AlwaysAllowAuthorizer, Authorizer};
    use kubernetes_rs_common::observability::MetricsRegistry;
    ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer) as Arc<dyn Authorizer>,
        Arc::new(MetricsRegistry::new()),
    )
}

fn rules() -> Vec<RuleWithOperations> {
    vec![RuleWithOperations {
        operations: vec![OperationType::All],
        rule: Rule {
            api_groups: vec!["".to_string()],
            api_versions: vec!["v1".to_string()],
            resources: vec!["configmaps".to_string()],
            scope: None,
        },
    }]
}

/// A webhook server that allows everything and records `(operation, options)`.
fn capture_server() -> (String, Seen) {
    let seen: Seen = Arc::default();
    let sink = seen.clone();
    let route = mock_post(move |review: AdmissionReview| {
        let request = review.request.expect("request");
        sink.lock()
            .unwrap()
            .push((request.operation.clone(), request.options.clone()));
        reply_json(&AdmissionReview {
            api_version: "admission.k8s.io/v1".to_string(),
            kind: "AdmissionReview".to_string(),
            request: None,
            response: Some(AdmissionReviewResponse::allow(request.uid)),
        })
    });
    let addr = serve_graceful(route, std::future::pending::<()>());
    (format!("http://{addr}"), seen)
}

async fn install_webhooks(state: &ApiServerState, url: &str) {
    let client_config = || WebhookClientConfig {
        url: Some(url.to_string()),
        service: None,
        ca_bundle: None,
    };
    let validating = ValidatingWebhookConfiguration {
        api_version: "admissionregistration.k8s.io/v1".to_string(),
        kind: "ValidatingWebhookConfiguration".to_string(),
        metadata: ObjectMeta::new("opts-validating"),
        webhooks: Some(vec![ValidatingWebhook {
            name: "opts.validating.example.com".to_string(),
            client_config: client_config(),
            rules: rules(),
            failure_policy: None,
            match_policy: None,
            namespace_selector: None,
            object_selector: None,
            side_effects: SideEffectClass::None,
            timeout_seconds: None,
            admission_review_versions: vec!["v1".to_string()],
            match_conditions: None,
        }]),
    };
    state
        .storage
        .create(
            &build_key("validatingwebhookconfigurations", None, "opts-validating"),
            &validating,
        )
        .await
        .unwrap();
    let mutating = MutatingWebhookConfiguration {
        api_version: "admissionregistration.k8s.io/v1".to_string(),
        kind: "MutatingWebhookConfiguration".to_string(),
        metadata: ObjectMeta::new("opts-mutating"),
        webhooks: Some(vec![MutatingWebhook {
            name: "opts.mutating.example.com".to_string(),
            client_config: client_config(),
            rules: rules(),
            failure_policy: None,
            match_policy: None,
            namespace_selector: None,
            object_selector: None,
            side_effects: SideEffectClass::None,
            timeout_seconds: None,
            admission_review_versions: vec!["v1".to_string()],
            reinvocation_policy: None,
            match_conditions: None,
        }]),
    };
    state
        .storage
        .create(
            &build_key("mutatingwebhookconfigurations", None, "opts-mutating"),
            &mutating,
        )
        .await
        .unwrap();
}

fn config_map() -> ConfigMap {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "cm", "namespace": "default"},
        "data": {"a": "b"}
    }))
    .unwrap()
}

/// The options each operation's webhooks (mutating, then validating) saw.
async fn run(
    options: OperationOptions,
    op: Operation,
    seen: &Seen,
    state: &ApiServerState,
) -> Vec<Option<Value>> {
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
        username: "alice".into(),
        uid: String::new(),
        groups: vec![],
        extra: Default::default(),
    };
    let admission = Admission {
        state,
        kind: &kind,
        resource: &resource,
        subresource: None,
        namespace: Some("default"),
        name: &config_map().metadata.name,
        user: &user,
        dry_run: false,
        forbid_create: false,
        options,
    };
    let ctx = RequestContext::new(Some("default")).with_user(&user);
    seen.lock().unwrap().clear();
    let cm = config_map();
    match op {
        Operation::Delete => {
            admission.admit_delete(&cm).await.unwrap();
            admission
                .validate(&ctx, Operation::Delete, None, Some(&cm))
                .await
                .unwrap();
        }
        Operation::Create => {
            let cm = admission.admit(Operation::Create, cm, None).await.unwrap();
            admission
                .validate(&ctx, Operation::Create, Some(&cm), None)
                .await
                .unwrap();
        }
        _ => {
            let old = config_map();
            let cm = admission.admit(op.clone(), cm, Some(&old)).await.unwrap();
            admission
                .validate(&ctx, op, Some(&cm), Some(&old))
                .await
                .unwrap();
        }
    }
    seen.lock()
        .unwrap()
        .iter()
        .map(|(_, o)| o.clone())
        .collect()
}

/// The unoptimised admission chain plus a live webhook round trip is deeper
/// than the default 2 MiB test thread.
#[test]
fn webhooks_receive_the_operation_options() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(scenario())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn scenario() {
    let state = state();
    let (url, seen) = capture_server();
    install_webhooks(&state, &url).await;
    let write = || {
        OperationOptions::write(
            Some(vec!["All".to_string()]),
            Some("kubectl".to_string()),
            Some("Strict".to_string()),
        )
    };

    // CREATE -> CreateOptions (create.go:114), both the mutating and the
    // validating webhook see it.
    let got = run(write(), Operation::Create, &seen, &state).await;
    let create = json!({
        "kind": "CreateOptions", "apiVersion": "meta.k8s.io/v1",
        "dryRun": ["All"], "fieldManager": "kubectl", "fieldValidation": "Strict"
    });
    assert_eq!(got, vec![Some(create.clone()), Some(create.clone())]);

    // UPDATE (and PATCH) -> UpdateOptions (update.go:97, patch.go:811-822).
    let got = run(write(), Operation::Update, &seen, &state).await;
    let update = json!({
        "kind": "UpdateOptions", "apiVersion": "meta.k8s.io/v1",
        "dryRun": ["All"], "fieldManager": "kubectl", "fieldValidation": "Strict"
    });
    assert_eq!(got, vec![Some(update.clone()), Some(update)]);

    // DELETE -> DeleteOptions with the fields the request carried
    // (delete.go:136-139).
    let delete_options = kubernetes_rs_common::deletion::DeleteOptions {
        propagation_policy: Some(kubernetes_rs_common::types::DeletionPropagation::Foreground),
        grace_period_seconds: Some(7),
        preconditions: None,
        orphan_dependents: None,
        dry_run: Some(vec!["All".to_string()]),
        ignore_store_read_error_with_cluster_breaking_potential: None,
    };
    let got = run(
        OperationOptions::delete(&delete_options),
        Operation::Delete,
        &seen,
        &state,
    )
    .await;
    let delete = json!({
        "kind": "DeleteOptions", "apiVersion": "meta.k8s.io/v1",
        "gracePeriodSeconds": 7, "propagationPolicy": "Foreground", "dryRun": ["All"]
    });
    assert_eq!(got, vec![Some(delete.clone()), Some(delete)]);

    // Options a request did not carry are not invented: empty write options
    // are just the TypeMeta.
    let got = run(
        OperationOptions::write(None, None, None),
        Operation::Create,
        &seen,
        &state,
    )
    .await;
    let bare = json!({"kind": "CreateOptions", "apiVersion": "meta.k8s.io/v1"});
    assert_eq!(got, vec![Some(bare.clone()), Some(bare)]);

    // No options (CONNECT's nil) -> `options` is absent.
    let got = run(OperationOptions::None, Operation::Create, &seen, &state).await;
    assert_eq!(got, vec![None, None]);
}

/// `createHandler` takes the request name from the decoded object before
/// mutating admission (endpoints/handlers/create.go:151-154), and
/// `AdmissionToValidateObjectFunc` keeps it unless it is empty
/// (registry/rest/create.go:196-203). A webhook that renames the object does
/// not change the name validating admission is told.
#[tokio::test]
async fn a_create_keeps_the_decoded_name_after_a_mutating_rename() {
    use base64::Engine as _;

    let names: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = names.clone();
    let rename = mock_post(|review: AdmissionReview| {
        let request = review.request.expect("request");
        let mut response = AdmissionReviewResponse::allow(request.uid);
        response.patch = Some(base64::engine::general_purpose::STANDARD.encode(
            json!([{"op": "replace", "path": "/metadata/name", "value": "renamed"}]).to_string(),
        ));
        response.patch_type = Some("JSONPatch".to_string());
        reply_json(&AdmissionReview {
            api_version: "admission.k8s.io/v1".to_string(),
            kind: "AdmissionReview".to_string(),
            request: None,
            response: Some(response),
        })
    });
    let capture = mock_post(move |review: AdmissionReview| {
        let request = review.request.expect("request");
        sink.lock().unwrap().push(request.name.clone());
        reply_json(&AdmissionReview {
            api_version: "admission.k8s.io/v1".to_string(),
            kind: "AdmissionReview".to_string(),
            request: None,
            response: Some(AdmissionReviewResponse::allow(request.uid)),
        })
    });
    let rename = serve_graceful(rename, std::future::pending::<()>());
    let capture = serve_graceful(capture, std::future::pending::<()>());

    let api = TestApiServer::new();
    for (kind, addr) in [("mutating", rename), ("validating", capture)] {
        let configuration = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": if kind == "mutating" {
                "MutatingWebhookConfiguration"
            } else {
                "ValidatingWebhookConfiguration"
            },
            "metadata": {"name": kind},
            "webhooks": [{
                "name": format!("{kind}.example.com"),
                "clientConfig": {"url": format!("http://{addr}")},
                "rules": rules(),
                "sideEffects": "None",
                "admissionReviewVersions": ["v1"],
            }],
        });
        api.storage
            .create(
                &build_key(&format!("{kind}webhookconfigurations"), None, kind),
                &configuration,
            )
            .await
            .unwrap();
    }

    let (status, body) = api
        .post(
            "/api/v1/namespaces/default/configmaps",
            &json!(config_map()),
        )
        .await;
    assert_eq!(status.as_u16(), 201, "{body}");
    assert_eq!(body["metadata"]["name"], "renamed", "{body}");
    assert_eq!(*names.lock().unwrap(), ["cm"]);
}
