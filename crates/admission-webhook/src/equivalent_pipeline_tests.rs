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
    FailurePolicy, LabelSelector, LabelSelectorRequirement, MatchCondition, MatchPolicy,
    OperationType, Rule, RuleWithOperations, SideEffectClass, ValidatingWebhook,
    ValidatingWebhookConfiguration, WebhookClientConfig,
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
        subresource: &'a str,
    ) -> EquivFuture<'a, Result<Vec<(GroupVersionResource, GroupVersionKind)>, String>> {
        *self.equivalents_calls.lock().unwrap() += 1;
        // KindFor(equivalent, subresource): scale is autoscaling/v1 Scale.
        let scale = subresource == "scale";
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
                        if scale {
                            GroupVersionKind {
                                group: "autoscaling".into(),
                                version: "v1".into(),
                                kind: "Scale".into(),
                            }
                        } else {
                            GroupVersionKind {
                                group: r.group.clone(),
                                version: v.to_string(),
                                kind: "Widget".into(),
                            }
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
            if to.kind == "Scale" {
                // The /scale request object already is the Scale.
                o["apiVersion"] = json!("autoscaling/v1");
                o["kind"] = json!("Scale");
                return Ok(o);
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
    run_with(
        fake,
        url,
        failure_policy,
        match_policy,
        conds,
        operation,
        old_object,
        Selectors::default(),
    )
    .await
}

#[derive(Default)]
struct Selectors {
    namespace_selector: Option<LabelSelector>,
    object_selector: Option<LabelSelector>,
    /// The rule's version/resource; default v2 / widgets (equivalent-only).
    rule: Option<(&'static str, &'static str)>,
    /// The request's subresource (`widgets/<sub>`).
    subresource: Option<&'static str>,
}

/// A namespaceSelector that needs a lookup of `default`, which the test
/// storage does not hold (NotFound).
fn failing_ns_selector() -> Option<LabelSelector> {
    Some(LabelSelector {
        match_labels: Some([("a".to_string(), "b".to_string())].into()),
        match_expressions: None,
    })
}

/// An objectSelector `LabelSelectorAsSelector` rejects (absent operator).
fn invalid_object_selector() -> Option<LabelSelector> {
    Some(LabelSelector {
        match_labels: None,
        match_expressions: Some(vec![LabelSelectorRequirement {
            key: "k".into(),
            operator: Default::default(),
            values: None,
        }]),
    })
}

/// An objectSelector that evaluates to "no match" for the test object.
fn non_matching_object_selector() -> Option<LabelSelector> {
    Some(LabelSelector {
        match_labels: Some([("x".to_string(), "y".to_string())].into()),
        match_expressions: None,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_with(
    fake: Arc<Fake>,
    url: &str,
    failure_policy: FailurePolicy,
    match_policy: Option<MatchPolicy>,
    conds: Vec<MatchCondition>,
    operation: Operation,
    old_object: Option<Value>,
    sel: Selectors,
) -> kubernetes_rs_common::Result<AdmissionResponse> {
    let (rule_version, rule_resource) = sel.rule.unwrap_or(("v2", "widgets"));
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
                    api_versions: vec![rule_version.into()],
                    resources: vec![rule_resource.into()],
                    scope: None,
                },
            }],
            failure_policy: Some(failure_policy),
            match_policy,
            namespace_selector: sel.namespace_selector,
            object_selector: sel.object_selector,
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
            &if sel.subresource == Some("scale") {
                // The /scale RequestScope's kind (custom_resource.rs
                // scale_scope), as upstream's scale REST storage.
                GroupVersionKind {
                    group: "autoscaling".into(),
                    version: "v1".into(),
                    kind: "Scale".into(),
                }
            } else {
                gvk_v1()
            },
            &{
                let mut g = gvr_v1();
                if let Some(sub) = sel.subresource {
                    g.resource = format!("{}/{sub}", g.resource);
                }
                g
            },
            Some("default"),
            "w",
            if sel.subresource == Some("scale") {
                Some(json!({"apiVersion": "autoscaling/v1", "kind": "Scale",
                    "metadata": {"name": "w"}, "spec": {"replicas": 3}}))
            } else {
                Some(widget("v1"))
            },
            old_object,
            &UserInfo {
                username: "u".into(),
                uid: "1".into(),
                groups: vec![],
                extra: Default::default(),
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

/// generic/webhook.go:197 `KindFor(equivalent, attr.GetSubresource())`: a
/// webhook matching an equivalent version's `widgets/scale` is invoked with
/// `autoscaling/v1 Scale`, not the resource's own kind
/// (customresource_handler.go:768).
#[tokio::test]
async fn equivalent_scale_subresource_uses_the_scale_kind() {
    let (url, seen) = recording_server().await;
    let r = run_with(
        Fake::new(false, false),
        &url,
        FailurePolicy::Fail,
        None,
        vec![],
        Operation::Update,
        None,
        Selectors {
            rule: Some(("v2", "widgets/scale")),
            subresource: Some("scale"),
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "webhook must be called");
    assert_eq!(seen[0]["kind"]["group"], "autoscaling");
    assert_eq!(seen[0]["kind"]["version"], "v1");
    assert_eq!(seen[0]["kind"]["kind"], "Scale");
    assert_eq!(seen[0]["resource"]["version"], "v2");
    assert_eq!(seen[0]["subResource"], "scale");
    assert_eq!(seen[0]["requestKind"]["kind"], "Scale");
    assert_eq!(seen[0]["object"]["apiVersion"], "autoscaling/v1");
    assert_eq!(seen[0]["object"]["kind"], "Scale");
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

async fn selector_case(
    sel: Selectors,
    match_policy: Option<MatchPolicy>,
) -> (kubernetes_rs_common::Result<AdmissionResponse>, usize) {
    let (url, seen) = recording_server().await;
    let r = run_with(
        Fake::new(false, false),
        &url,
        FailurePolicy::Fail,
        match_policy,
        vec![],
        Operation::Create,
        None,
        sel,
    )
    .await;
    let n = seen.lock().unwrap().len();
    (r, n)
}

#[tokio::test]
async fn ns_selector_error_is_dropped_when_no_rule_matches() {
    // generic/webhook.go:213-215: no exact and no equivalent rule => nil, nil.
    let (r, n) = selector_case(
        Selectors {
            namespace_selector: failing_ns_selector(),
            rule: Some(("v2", "gadgets")),
            ..Default::default()
        },
        None,
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    assert_eq!(n, 0);
    // matchPolicy Exact and the rule matches only an equivalent.
    let (r, n) = selector_case(
        Selectors {
            namespace_selector: failing_ns_selector(),
            ..Default::default()
        },
        Some(MatchPolicy::Exact),
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    assert_eq!(n, 0);
}

#[tokio::test]
async fn ns_selector_error_is_returned_on_an_exact_rule_match() {
    let (r, n) = selector_case(
        Selectors {
            namespace_selector: failing_ns_selector(),
            rule: Some(("v1", "widgets")),
            ..Default::default()
        },
        None,
    )
    .await;
    let e = r.expect_err("namespace lookup error is returned once a rule matched");
    assert!(
        matches!(e, kubernetes_rs_common::Error::NotFound(_)),
        "{e:?}"
    );
    assert_eq!(n, 0);
}

#[tokio::test]
async fn ns_selector_error_is_returned_on_an_equivalent_only_match() {
    let (r, n) = selector_case(
        Selectors {
            namespace_selector: failing_ns_selector(),
            ..Default::default()
        },
        None,
    )
    .await;
    let e = r.expect_err("namespace lookup error is returned once a rule matched");
    assert!(
        matches!(e, kubernetes_rs_common::Error::NotFound(_)),
        "{e:?}"
    );
    assert_eq!(n, 0);
}

#[tokio::test]
async fn object_selector_error_variants() {
    let internal = |r: &kubernetes_rs_common::Result<AdmissionResponse>| matches!(r, Err(kubernetes_rs_common::Error::Internal(m)) if m.contains("objectSelector"));
    // exact match: error
    let (r, _) = selector_case(
        Selectors {
            object_selector: invalid_object_selector(),
            rule: Some(("v1", "widgets")),
            ..Default::default()
        },
        None,
    )
    .await;
    assert!(internal(&r), "{r:?}");
    // equivalent-only match: error
    let (r, _) = selector_case(
        Selectors {
            object_selector: invalid_object_selector(),
            ..Default::default()
        },
        None,
    )
    .await;
    assert!(internal(&r), "{r:?}");
    // no rule matches: dropped
    let (r, n) = selector_case(
        Selectors {
            object_selector: invalid_object_selector(),
            rule: Some(("v2", "gadgets")),
            ..Default::default()
        },
        None,
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    assert_eq!(n, 0);
    // matchPolicy Exact and only an equivalent rule: dropped
    let (r, n) = selector_case(
        Selectors {
            object_selector: invalid_object_selector(),
            ..Default::default()
        },
        Some(MatchPolicy::Exact),
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    assert_eq!(n, 0);
}

#[tokio::test]
async fn namespace_error_wins_over_object_error_and_a_non_match_skips() {
    // matchNsErr is returned before matchObjErr (webhook.go:216-221).
    let (r, _) = selector_case(
        Selectors {
            namespace_selector: failing_ns_selector(),
            object_selector: invalid_object_selector(),
            rule: Some(("v1", "widgets")),
            ..Default::default()
        },
        None,
    )
    .await;
    assert!(
        matches!(r, Err(kubernetes_rs_common::Error::NotFound(_))),
        "{r:?}"
    );
    // An object selector that cleanly does not match skips the webhook even
    // though the namespace lookup errored (webhook.go:164-167).
    let (r, n) = selector_case(
        Selectors {
            namespace_selector: failing_ns_selector(),
            object_selector: non_matching_object_selector(),
            rule: Some(("v1", "widgets")),
            ..Default::default()
        },
        None,
    )
    .await;
    assert!(matches!(r, Ok(AdmissionResponse::Allow)), "{r:?}");
    assert_eq!(n, 0);
}

async fn run_vap(fake: Arc<Fake>, failure_policy: &str) -> kubernetes_rs_common::Result<()> {
    let storage = Arc::new(MemoryStorage::new());
    storage
        .create::<Value>(
            "/registry/validatingadmissionpolicies/p",
            &json!({"metadata": {"name": "p"}, "spec": {
                "failurePolicy": failure_policy,
                "matchConstraints": {
                    "matchPolicy": "Equivalent",
                    "resourceRules": [{
                        "apiGroups": ["example.com"], "apiVersions": ["v2"],
                        "resources": ["widgets"], "operations": ["CREATE"],
                    }],
                },
                "validations": [{
                    "expression": "object.apiVersion == 'example.com/v2'",
                    "message": "not converted",
                }],
            }}),
        )
        .await
        .unwrap();
    storage
        .create::<Value>(
            "/registry/validatingadmissionpolicybindings/p-b",
            &json!({"metadata": {"name": "p-b"}, "spec": {
                "policyName": "p", "validationActions": ["Deny"],
            }}),
        )
        .await
        .unwrap();
    AdmissionWebhookManager::new(storage)
        .with_equivalence_provider(fake)
        .run_validating_admission_policies_ext(
            &Operation::Create,
            &gvk_v1(),
            Some(&widget("v1")),
            None,
            Some("widgets"),
            Some("default"),
        )
        .await
}

/// `DefinitionMatches` returns the equivalent kind and the dispatcher builds
/// `NewVersionedAttributes(a, matchKind, o)` (validating/dispatcher.go:166-173):
/// CEL sees the object converted to the matched version.
#[tokio::test]
async fn vap_evaluates_the_object_converted_to_the_equivalent_version() {
    run_vap(Fake::new(false, false), "Fail").await.unwrap();
}

/// A conversion failure is a configuration error (`addConfigError`):
/// Fail denies, Ignore skips.
#[tokio::test]
async fn vap_conversion_failure_follows_failure_policy() {
    let e = run_vap(Fake::new(false, true), "Fail").await.unwrap_err();
    assert!(
        e.to_string().contains("failed to convert object version"),
        "{e}"
    );
    run_vap(Fake::new(false, true), "Ignore").await.unwrap();
}
