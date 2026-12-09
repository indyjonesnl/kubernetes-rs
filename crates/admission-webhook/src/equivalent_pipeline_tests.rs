//! `matchPolicy: Equivalent` through the whole `ShouldCallHook` / dispatch
//! pipeline (generic/webhook.go:156-243, validating/dispatcher.go:89-110).
//!
//! Upstream facts pinned here:
//! - matchConditions run against `VersionedAttribute(invocation.Kind)`, the
//!   objects converted to the equivalent kind (webhook.go:222-240).
//! - a failed conversion is `NewInternalError` returned from the dispatch
//!   whatever the webhook's failurePolicy (dispatcher.go:104-108).
//! - our equivalents come from storage; a lookup error is an internal error,
//!   not "no equivalents".

use crate::equivalent::{EquivFuture, EquivalenceProvider};
use crate::AdmissionWebhookManager;
use kubernetes_rs_common::admission::{
    AdmissionResponse, GroupVersionKind, GroupVersionResource, Operation, UserInfo,
};
use kubernetes_rs_common::resources::{
    FailurePolicy, MatchCondition, MatchPolicy, OperationType, Rule, RuleWithOperations,
    SideEffectClass, ValidatingWebhook, ValidatingWebhookConfiguration, WebhookClientConfig,
};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

struct Fake {
    equivalents_fail: bool,
    convert_fail: bool,
    equivalents_calls: Mutex<usize>,
}

impl Fake {
    fn new(equivalents_fail: bool, convert_fail: bool) -> Arc<Self> {
        Arc::new(Self {
            equivalents_fail,
            convert_fail,
            equivalents_calls: Mutex::new(0),
        })
    }
}

impl EquivalenceProvider for Fake {
    fn equivalents<'a>(
        &'a self,
        r: &'a GroupVersionResource,
    ) -> EquivFuture<'a, Result<Vec<(GroupVersionResource, GroupVersionKind)>, String>> {
        *self.equivalents_calls.lock().unwrap() += 1;
        let out = if self.equivalents_fail {
            Err("storage unavailable".to_string())
        } else {
            Ok(["v1", "v2"]
                .iter()
                .filter(|v| **v != r.version)
                .map(|v| {
                    (
                        GroupVersionResource {
                            group: r.group.clone(),
                            version: v.to_string(),
                            resource: r.resource.clone(),
                        },
                        GroupVersionKind {
                            group: r.group.clone(),
                            version: v.to_string(),
                            kind: "Widget".into(),
                        },
                    )
                })
                .collect())
        };
        Box::pin(async move { out })
    }

    fn convert<'a>(
        &'a self,
        mut o: Value,
        to: &'a GroupVersionKind,
    ) -> EquivFuture<'a, Result<Value, String>> {
        let fail = self.convert_fail;
        let version = to.version.clone();
        Box::pin(async move {
            if fail {
                return Err("conversion webhook failed".into());
            }
            o["apiVersion"] = json!(format!("example.com/{version}"));
            Ok(o)
        })
    }
}

/// Records every AdmissionReview request it receives, and allows it.
async fn recording_server() -> (String, Arc<Mutex<Vec<Value>>>) {
    use axum::{extract::State, routing::post, Json, Router};
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/admit",
            post(
                |State(seen): State<Arc<Mutex<Vec<Value>>>>, Json(review): Json<Value>| async move {
                    let req = review["request"].clone();
                    let uid = req["uid"].clone();
                    seen.lock().unwrap().push(req);
                    Json(json!({
                        "apiVersion": "admission.k8s.io/v1",
                        "kind": "AdmissionReview",
                        "response": {"uid": uid, "allowed": true}
                    }))
                },
            ),
        )
        .with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app.into_make_service()).await;
    });
    (format!("http://{addr}/admit"), seen)
}

fn gvk_v1() -> GroupVersionKind {
    GroupVersionKind {
        group: "example.com".into(),
        version: "v1".into(),
        kind: "Widget".into(),
    }
}

fn gvr_v1() -> GroupVersionResource {
    GroupVersionResource {
        group: "example.com".into(),
        version: "v1".into(),
        resource: "widgets".into(),
    }
}

fn cond(name: &str, expr: &str) -> MatchCondition {
    MatchCondition {
        name: name.into(),
        expression: expr.into(),
    }
}

fn widget(version: &str) -> Value {
    json!({"apiVersion": format!("example.com/{version}"), "kind": "Widget", "metadata": {"name": "w"}})
}

/// A webhook that only has a rule for `v2`, so the request (v1) reaches it
/// through `matchPolicy: Equivalent` only.
async fn run(
    fake: Arc<Fake>,
    url: &str,
    failure_policy: FailurePolicy,
    match_policy: Option<MatchPolicy>,
    conds: Vec<MatchCondition>,
    operation: Operation,
    old_object: Option<Value>,
) -> kubernetes_rs_common::Result<AdmissionResponse> {
    let storage = Arc::new(MemoryStorage::new());
    let cfg = ValidatingWebhookConfiguration {
        api_version: "admissionregistration.k8s.io/v1".into(),
        kind: "ValidatingWebhookConfiguration".into(),
        metadata: kubernetes_rs_common::types::ObjectMeta::new("v"),
        webhooks: Some(vec![ValidatingWebhook {
            name: "v.example.com".into(),
            client_config: WebhookClientConfig {
                url: Some(url.into()),
                service: None,
                ca_bundle: None,
            },
            rules: vec![RuleWithOperations {
                operations: vec![OperationType::All],
                rule: Rule {
                    api_groups: vec!["example.com".into()],
                    api_versions: vec!["v2".into()],
                    resources: vec!["widgets".into()],
                    scope: None,
                },
            }],
            failure_policy: Some(failure_policy),
            match_policy,
            namespace_selector: None,
            object_selector: None,
            side_effects: SideEffectClass::None,
            timeout_seconds: Some(2),
            admission_review_versions: vec!["v1".into()],
            match_conditions: if conds.is_empty() { None } else { Some(conds) },
        }]),
    };
    storage
        .create("/registry/validatingwebhookconfigurations/v", &cfg)
        .await
        .unwrap();
    AdmissionWebhookManager::new(storage)
        .with_equivalence_provider(fake)
        .run_validating_webhooks(
            &operation,
            &gvk_v1(),
            &gvr_v1(),
            Some("default"),
            "w",
            Some(widget("v1")),
            old_object,
            &UserInfo {
                username: "u".into(),
                uid: "1".into(),
                groups: vec![],
            },
        )
        .await
}

#[tokio::test]
async fn match_conditions_see_the_equivalent_version() {
    // The condition is true only for the converted (v2) object.
    let (url, seen) = recording_server().await;
    let r = run(
        Fake::new(false, false),
        &url,
        FailurePolicy::Fail,
        None,
        vec![cond("v2", "object.apiVersion == 'example.com/v2'")],
        Operation::Create,
        None,
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "webhook must be called");
    assert_eq!(seen[0]["kind"]["version"], "v2");
    assert_eq!(seen[0]["requestKind"]["version"], "v1");
    assert_eq!(seen[0]["object"]["apiVersion"], "example.com/v2");
}

#[tokio::test]
async fn match_conditions_false_for_the_original_version_skip_the_webhook() {
    // True only for the ORIGINAL (v1) object: evaluated against the
    // equivalent version it is false, so the webhook is skipped.
    let (url, seen) = recording_server().await;
    let r = run(
        Fake::new(false, false),
        &url,
        FailurePolicy::Fail,
        None,
        vec![cond("v1", "object.apiVersion == 'example.com/v1'")],
        Operation::Create,
        None,
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn update_converts_old_and_new_objects() {
    let (url, seen) = recording_server().await;
    let r = run(
        Fake::new(false, false),
        &url,
        FailurePolicy::Fail,
        None,
        vec![cond(
            "both",
            "object.apiVersion == 'example.com/v2' && oldObject.apiVersion == 'example.com/v2'",
        )],
        Operation::Update,
        Some(widget("v1")),
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0]["object"]["apiVersion"], "example.com/v2");
    assert_eq!(seen[0]["oldObject"]["apiVersion"], "example.com/v2");
}

#[tokio::test]
async fn equivalents_lookup_failure_is_an_internal_error_under_both_policies() {
    for policy in [FailurePolicy::Fail, FailurePolicy::Ignore] {
        let (url, seen) = recording_server().await;
        let r = run(
            Fake::new(true, false),
            &url,
            policy.clone(),
            None,
            vec![],
            Operation::Create,
            None,
        )
        .await;
        let e = r.expect_err("a lookup failure must not skip the webhook");
        assert!(
            matches!(e, kubernetes_rs_common::Error::Internal(_)),
            "{policy:?}: {e:?}"
        );
        assert!(e.to_string().contains("storage unavailable"), "{e}");
        assert!(seen.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn conversion_failure_is_an_internal_error_under_both_policies() {
    // validating/dispatcher.go:104-108: NewInternalError, no failurePolicy.
    for policy in [FailurePolicy::Fail, FailurePolicy::Ignore] {
        for conds in [vec![], vec![cond("t", "true")]] {
            let (url, seen) = recording_server().await;
            let r = run(
                Fake::new(false, true),
                &url,
                policy.clone(),
                None,
                conds,
                Operation::Create,
                None,
            )
            .await;
            let e = r.expect_err("a conversion failure fails the request");
            assert!(
                matches!(e, kubernetes_rs_common::Error::Internal(_)),
                "{policy:?}: {e:?}"
            );
            assert!(seen.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn exact_policy_does_not_consult_the_provider() {
    let (url, seen) = recording_server().await;
    let fake = Fake::new(true, true);
    let r = run(
        fake.clone(),
        &url,
        FailurePolicy::Fail,
        Some(MatchPolicy::Exact),
        vec![],
        Operation::Create,
        None,
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    assert_eq!(*fake.equivalents_calls.lock().unwrap(), 0);
    assert!(seen.lock().unwrap().is_empty());
}
