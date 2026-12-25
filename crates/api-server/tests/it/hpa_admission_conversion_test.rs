//! Admission of `HorizontalPodAutoscaler` across its two schemas: the plugins
//! see the object in the version they match
//! (admission/plugin/webhook/generic/conversion.go, `VersionedAttributes`),
//! and a `matchPolicy: Equivalent` rule of the other version matches too
//! (generic/webhook.go `ShouldCallHook`, the default match policy).

use axum::http::StatusCode;
use base64::Engine;
use kubernetes_rs_admission_webhook::equivalent::set_equivalence_provider;
use kubernetes_rs_apiserver_registry_apiextensions::conversion::CrdEquivalence;
use kubernetes_rs_common::{
    admission::{AdmissionReview, AdmissionReviewResponse, PatchOp, PatchOperation},
    resources::{
        FailurePolicy, MatchPolicy, MutatingWebhook, MutatingWebhookConfiguration, OperationType,
        Rule, RuleWithOperations, SideEffectClass, WebhookClientConfig,
    },
};
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use kubernetes_rs_test_support::mock_http::*;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::oneshot;

const V1: &str = "/apis/autoscaling/v1/namespaces/default/horizontalpodautoscalers";
const V2: &str = "/apis/autoscaling/v2/namespaces/default/horizontalpodautoscalers";
const ADMISSION: &str = "/apis/admissionregistration.k8s.io/v1";
const METRICS: &str = "autoscaling.alpha.kubernetes.io/metrics";

fn hpa_v1(name: &str) -> Value {
    json!({"apiVersion": "autoscaling/v1", "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": name},
        "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "web"},
                 "maxReplicas": 5, "targetCPUUtilizationPercentage": 60}})
}

fn cpu(utilization: i64) -> Value {
    json!({"type": "Resource", "resource": {"name": "cpu",
        "target": {"type": "Utilization", "averageUtilization": utilization}}})
}

fn pods_metric() -> Value {
    json!({"type": "Pods", "pods": {"metric": {"name": "qps"},
        "target": {"type": "AverageValue", "averageValue": "100"}}})
}

/// What the server installs at start (`lib.rs`); the harness does not. The
/// provider is process-wide, which is safe for built-ins: it reads storage
/// only to look for a CRD.
fn install_equivalence(api: &TestApiServer) {
    set_equivalence_provider(Arc::new(CrdEquivalence {
        storage: api.storage.clone(),
    }));
}

/// A mutating webhook on `resource` of autoscaling `version` that requires the
/// object to be of that version and patches `path` to `value`.
async fn mutate(
    api: &TestApiServer,
    version: &str,
    resource: &str,
    operation: OperationType,
    path: &'static str,
    value: i64,
) -> oneshot::Sender<()> {
    let (tx, rx) = oneshot::channel::<()>();
    let api_version = format!("autoscaling/{version}");
    let route = mock_post(move |r: AdmissionReview| {
        let request = r.request.expect("request");
        let seen = request.object.expect("object");
        let mut response = AdmissionReviewResponse::allow(request.uid);
        if seen["apiVersion"] == api_version.as_str() {
            let patch = vec![PatchOperation {
                op: PatchOp::Replace,
                path: path.to_string(),
                value: Some(json!(value)),
                from: None,
            }];
            response.patch = Some(
                base64::engine::general_purpose::STANDARD
                    .encode(serde_json::to_vec(&patch).unwrap()),
            );
            response.patch_type = Some("JSONPatch".into());
        } else {
            response = AdmissionReviewResponse::deny(
                response.uid,
                format!("webhook saw {}", seen["apiVersion"]),
            );
        }
        reply_json(&AdmissionReview {
            api_version: "admission.k8s.io/v1".into(),
            kind: "AdmissionReview".into(),
            request: None,
            response: Some(response),
        })
    });
    let addr = serve_graceful(route, async {
        rx.await.ok();
    });
    let configuration = MutatingWebhookConfiguration {
        api_version: "admissionregistration.k8s.io/v1".into(),
        kind: "MutatingWebhookConfiguration".into(),
        metadata: kubernetes_rs_common::types::ObjectMeta::new("hpa"),
        webhooks: Some(vec![MutatingWebhook {
            name: "hpa.example.com".into(),
            client_config: WebhookClientConfig {
                url: Some(format!("http://{addr}")),
                service: None,
                ca_bundle: None,
            },
            rules: vec![RuleWithOperations {
                operations: vec![operation],
                rule: Rule {
                    api_groups: vec!["autoscaling".into()],
                    api_versions: vec![version.into()],
                    resources: vec![resource.into()],
                    scope: None,
                },
            }],
            failure_policy: Some(FailurePolicy::Fail),
            match_policy: Some(MatchPolicy::Equivalent),
            namespace_selector: None,
            object_selector: None,
            side_effects: SideEffectClass::None,
            timeout_seconds: None,
            admission_review_versions: vec!["v1".into()],
            match_conditions: None,
            reinvocation_policy: None,
        }]),
    };
    api.storage
        .create(
            &build_key("mutatingwebhookconfigurations", None, "hpa"),
            &configuration,
        )
        .await
        .unwrap();
    tx
}

#[tokio::test]
async fn a_v2_equivalent_webhook_mutates_a_v1_request() {
    let api = TestApiServer::new();
    install_equivalence(&api);
    let _server = mutate(
        &api,
        "v2",
        "horizontalpodautoscalers",
        OperationType::Create,
        "/spec/metrics/0/resource/target/averageUtilization",
        75,
    )
    .await;
    let (status, created) = api.post(V1, &hpa_v1("h")).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["apiVersion"], "autoscaling/v1", "{created}");
    assert_eq!(
        created["spec"]["targetCPUUtilizationPercentage"], 75,
        "{created}"
    );
}

#[tokio::test]
async fn a_policy_with_v2_rules_validates_a_v1_request() {
    let api = TestApiServer::new();
    install_equivalence(&api);
    let (status, body) = api
        .post(
            &format!("{ADMISSION}/validatingadmissionpolicies"),
            &json!({"metadata": {"name": "p"}, "spec": {
                "matchConstraints": {"resourceRules": [{
                    "apiGroups": ["autoscaling"], "apiVersions": ["v2"],
                    "operations": ["CREATE"], "resources": ["horizontalpodautoscalers"]}]},
                "validations": [{"expression":
                    "object.apiVersion == 'autoscaling/v2' && \
                     object.spec.metrics[0].resource.target.averageUtilization < 50",
                    "message": "too high"}]}}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = api
        .post(
            &format!("{ADMISSION}/validatingadmissionpolicybindings"),
            &json!({"metadata": {"name": "b"},
                    "spec": {"policyName": "p", "validationActions": ["Deny"]}}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let (status, body) = api.post(V1, &hpa_v1("h")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("too high"),
        "{body}"
    );
}

/// The annotations v1 carries the v2-only fields in survive a mutation of the
/// v1 object.
#[tokio::test]
async fn a_v1_mutation_keeps_the_metrics_v1_cannot_express() {
    let api = TestApiServer::new();
    let mut v2 = hpa_v1("h");
    v2["apiVersion"] = json!("autoscaling/v2");
    v2["spec"] = json!({
        "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "web"},
        "maxReplicas": 5,
        "metrics": [cpu(50), pods_metric()]
    });
    let (status, body) = api.post(V2, &v2).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, v1) = api.get(&format!("{V1}/h")).await;
    assert_eq!(status, StatusCode::OK, "{v1}");
    assert!(v1["metadata"]["annotations"][METRICS].is_string(), "{v1}");

    let _server = mutate(
        &api,
        "v1",
        "horizontalpodautoscalers",
        OperationType::Update,
        "/spec/targetCPUUtilizationPercentage",
        75,
    )
    .await;
    let (status, body) = api.put(&format!("{V1}/h"), &v1).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, stored) = api.get(&format!("{V2}/h")).await;
    assert_eq!(status, StatusCode::OK, "{stored}");
    let metrics = stored["spec"]["metrics"].as_array().unwrap();
    assert_eq!(metrics.len(), 2, "{stored}");
    assert_eq!(metrics[0]["pods"]["metric"]["name"], "qps", "{stored}");
    assert_eq!(
        metrics[1]["resource"]["target"]["averageUtilization"], 75,
        "{stored}"
    );
    assert!(
        stored["metadata"]
            .get("annotations")
            .is_none_or(|a| a.get(METRICS).is_none()),
        "{stored}"
    );
}

/// A status update goes through admission in the request's version, and in
/// the rule's version for an equivalent rule.
#[tokio::test]
async fn a_status_update_is_admitted_in_the_rule_version() {
    for (rule_version, path) in [
        ("v1", "/status/currentReplicas"),
        ("v2", "/status/currentReplicas"),
    ] {
        let api = TestApiServer::new();
        install_equivalence(&api);
        let (status, mut body) = api.post(V1, &hpa_v1("h")).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let _server = mutate(
            &api,
            rule_version,
            "horizontalpodautoscalers/status",
            OperationType::Update,
            path,
            3,
        )
        .await;
        body["status"] = json!({"currentReplicas": 2, "desiredReplicas": 2});
        let (status, updated) = api.put(&format!("{V1}/h/status"), &body).await;
        assert_eq!(status, StatusCode::OK, "{rule_version}: {updated}");
        assert_eq!(updated["apiVersion"], "autoscaling/v1", "{updated}");
        assert_eq!(updated["status"]["currentReplicas"], 3, "{updated}");
        assert_eq!(
            updated["spec"]["targetCPUUtilizationPercentage"], 60,
            "{updated}"
        );
    }
}
