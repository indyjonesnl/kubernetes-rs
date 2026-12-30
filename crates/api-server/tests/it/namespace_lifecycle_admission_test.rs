//! NamespaceLifecycle admission, ported case-by-case from upstream
//! `staging/src/k8s.io/apiserver/pkg/admission/plugin/namespace/lifecycle/admission_test.go`
//! (release-1.35): `TestAdmissionNamespaceDoesNotExist` (:124),
//! `TestAdmissionNamespaceActive` (:166), `TestAdmissionNamespaceTerminating`
//! (:186), `TestAdmissionNamespaceForceLiveLookup` (:239) and
//! `TestAccessReviewCheckOnMissingNamespace` (:101).
//!
//! These drive the real router with `strict_namespaces()`, which turns off the
//! harness's namespace auto-seeding so a missing namespace stays missing.

use kubernetes_rs_common::admission::{AdmissionReview, AdmissionReviewResponse};
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use kubernetes_rs_test_support::mock_http::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

/// Each admission request's operation and namespace.
type Seen = Arc<Mutex<Vec<(String, Option<String>)>>>;

fn strict() -> TestApiServer {
    TestApiServer::builder().strict_namespaces().build()
}

fn pod() -> Value {
    json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":"p"},
           "spec":{"containers":[{"name":"c","image":"i"}]}})
}

async fn make_ns(s: &TestApiServer, name: &str) {
    let (st, _) = s
        .post(
            "/api/v1/namespaces",
            &json!({"apiVersion":"v1","kind":"Namespace","metadata":{"name":name}}),
        )
        .await;
    assert_eq!(st.as_u16(), 201);
}

/// admission_test.go:124 TestAdmissionNamespaceDoesNotExist: create AND update
/// are rejected (NotFound, `namespaces "test" not found`); delete proceeds.
#[tokio::test]
async fn missing_namespace_rejects_create_and_update_but_not_delete() {
    let s = strict();
    let (st, body) = s.post("/api/v1/namespaces/test/pods", &pod()).await;
    assert_eq!(st.as_u16(), 404, "{body}");
    assert_eq!(body["reason"], "NotFound");
    assert_eq!(body["message"], "namespaces \"test\" not found");
    assert_eq!(body["details"]["name"], "test");
    assert_eq!(body["details"]["kind"], "namespaces");

    let (st, body) = s.put("/api/v1/namespaces/test/pods/p", &pod()).await;
    assert_eq!(st.as_u16(), 404, "{body}");
    assert_eq!(body["message"], "namespaces \"test\" not found");

    // Delete is never refused by the lifecycle plugin: it reaches the handler,
    // whose own answer is about the pod, not the namespace.
    let (st, body) = s.delete("/api/v1/namespaces/test/pods/p").await;
    assert_eq!(st.as_u16(), 404);
    assert_ne!(body["message"], "namespaces \"test\" not found");
}

/// admission_test.go:166 TestAdmissionNamespaceActive.
#[tokio::test]
async fn active_namespace_admits_create() {
    let s = strict();
    make_ns(&s, "test").await;
    let (st, body) = s.post("/api/v1/namespaces/test/pods", &pod()).await;
    assert_eq!(st.as_u16(), 201, "{body}");
}

/// admission_test.go:186 TestAdmissionNamespaceTerminating: create Forbidden
/// with the NamespaceTerminating cause; update and delete proceed; delete of
/// `default` never proceeds, delete of another namespace does.
#[tokio::test]
async fn terminating_namespace_and_immortal_deletes() {
    let s = strict();
    make_ns(&s, "test").await;
    let (st, _) = s.post("/api/v1/namespaces/test/pods", &pod()).await;
    assert_eq!(st.as_u16(), 201);
    let (st, _) = s.delete("/api/v1/namespaces/test").await;
    assert!(st.is_success(), "{st}");

    let mut p2 = pod();
    p2["metadata"]["name"] = json!("q");
    let (st, body) = s.post("/api/v1/namespaces/test/pods", &p2).await;
    assert_eq!(st.as_u16(), 403, "{body}");
    assert_eq!(
        body["details"]["causes"][0]["reason"],
        "NamespaceTerminating"
    );
    assert_eq!(
        body["details"]["causes"][0]["message"],
        "namespace test is being terminated"
    );

    // Update proceeds (past lifecycle admission): not the namespace's 404/403.
    let (st, body) = s.put("/api/v1/namespaces/test/pods/p", &pod()).await;
    assert_ne!(st.as_u16(), 403, "{body}");
    assert_ne!(body["message"], "namespaces \"test\" not found");

    for imm in ["default", "kube-system", "kube-public"] {
        let (st, body) = s.delete(&format!("/api/v1/namespaces/{imm}")).await;
        assert_eq!(st.as_u16(), 403, "{imm}: {body}");
        assert_eq!(
            body["message"],
            format!("namespaces \"{imm}\" is forbidden: this namespace may not be deleted")
        );
        assert_eq!(body["details"]["name"], imm);
        assert_eq!(body["details"]["kind"], "namespaces");
    }

    make_ns(&s, "other").await;
    let (st, body) = s.delete("/api/v1/namespaces/other").await;
    assert!(st.is_success(), "{body}");
}

/// admission_test.go:239 TestAdmissionNamespaceForceLiveLookup: the cache-miss
/// path exists upstream so a create right after the namespace's DELETE never
/// sees stale Active state. kubernetes-rs reads storage live on every request,
/// so the equivalent invariant is: create immediately after DELETE is refused.
#[tokio::test]
async fn create_right_after_namespace_delete_is_refused() {
    let s = strict();
    make_ns(&s, "test").await;
    let (st, _) = s.post("/api/v1/namespaces/test/pods", &pod()).await;
    assert_eq!(st.as_u16(), 201);
    let (st, _) = s.delete("/api/v1/namespaces/test").await;
    assert!(st.is_success());
    for n in ["a", "b"] {
        let mut p = pod();
        p["metadata"]["name"] = json!(n);
        let (st, _) = s.post("/api/v1/namespaces/test/pods", &p).await;
        assert_eq!(st.as_u16(), 403);
    }
}

/// admission_test.go:101 TestAccessReviewCheckOnMissingNamespace: a
/// localsubjectaccessreview in a missing namespace is not answered NotFound.
#[tokio::test]
async fn access_review_in_missing_namespace_is_not_not_found() {
    let s = strict();
    let (st, body) = s
        .post(
            "/apis/authorization.k8s.io/v1/namespaces/test/localsubjectaccessreviews",
            &json!({"apiVersion":"authorization.k8s.io/v1","kind":"LocalSubjectAccessReview",
                    "metadata":{"namespace":"test"},
                    "spec":{"user":"u","resourceAttributes":{"namespace":"test","verb":"get","resource":"pods"}}}),
        )
        .await;
    assert_ne!(
        body["message"], "namespaces \"test\" not found",
        "{st} {body}"
    );
}

/// Exempt: the namespace collection itself, and cluster-scoped resources.
#[tokio::test]
async fn namespace_create_and_cluster_scoped_are_exempt() {
    let s = strict();
    make_ns(&s, "fresh").await;
    let (st, body) = s
        .post(
            "/api/v1/nodes",
            &json!({"apiVersion":"v1","kind":"Node","metadata":{"name":"n1"}}),
        )
        .await;
    assert_ne!(st.as_u16(), 404, "{body}");
}

/// A request on a Namespace object carries the object's own name as its
/// namespace: `/api/v1/namespaces/{name}` sets `RequestInfo.Namespace`
/// (endpoints/request/requestinfo.go:194-197) and a create sets
/// `namespace = name` (endpoints/handlers/create.go:153-155). Upstream pins it
/// in `test/integration/apiserver/admissionwebhook/admission_test.go`
/// (`holder.expect`: "Special-case namespaces, since the object name shows up
/// in request attributes"). The policy dispatcher unsets it for
/// `namespaceObject` (policy/validating/dispatcher.go:183-187), which is null.
#[tokio::test]
async fn namespace_requests_carry_their_own_name_as_the_request_namespace() {
    let seen: Seen = Arc::default();
    let sink = seen.clone();
    let capture = mock_post(move |review: AdmissionReview| {
        let request = review.request.expect("request");
        sink.lock().unwrap().push((
            format!("{:?}", request.operation),
            request.namespace.clone(),
        ));
        reply_json(&AdmissionReview {
            api_version: "admission.k8s.io/v1".to_string(),
            kind: "AdmissionReview".to_string(),
            request: None,
            response: Some(AdmissionReviewResponse::allow(request.uid)),
        })
    });
    let addr = serve_graceful(capture, std::future::pending::<()>());

    let api = TestApiServer::new();
    let rules = json!([{
        "apiGroups": [""], "apiVersions": ["v1"],
        "operations": ["*"], "resources": ["namespaces"],
    }]);
    let objects = [
        (
            "validatingwebhookconfigurations",
            json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "ValidatingWebhookConfiguration",
                "metadata": {"name": "capture"},
                "webhooks": [{
                    "name": "capture.example.com",
                    "clientConfig": {"url": format!("http://{addr}")},
                    "rules": rules,
                    "sideEffects": "None",
                    "admissionReviewVersions": ["v1"],
                }],
            }),
        ),
        (
            "validatingadmissionpolicies",
            json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "ValidatingAdmissionPolicy",
                "metadata": {"name": "ns"},
                "spec": {
                    "matchConstraints": {"resourceRules": [{
                        "apiGroups": [""], "apiVersions": ["v1"],
                        "operations": ["CREATE", "UPDATE"], "resources": ["namespaces"],
                    }]},
                    "validations": [{
                        "expression": "namespaceObject == null && request.namespace == 'test'",
                    }],
                },
            }),
        ),
        (
            "validatingadmissionpolicybindings",
            json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "ValidatingAdmissionPolicyBinding",
                "metadata": {"name": "ns"},
                "spec": {"policyName": "ns", "validationActions": ["Deny"]},
            }),
        ),
    ];
    for (resource, object) in objects {
        let name = object["metadata"]["name"].as_str().unwrap();
        api.storage
            .create(&build_key(resource, None, name), &object)
            .await
            .unwrap();
    }

    let (st, body) = api
        .post(
            "/api/v1/namespaces",
            &json!({"apiVersion":"v1","kind":"Namespace","metadata":{"name":"test"}}),
        )
        .await;
    assert_eq!(st.as_u16(), 201, "{body}");
    let mut namespace = body;
    namespace["metadata"]["labels"] = json!({"a": "b"});
    let (st, body) = api.put("/api/v1/namespaces/test", &namespace).await;
    assert_eq!(st.as_u16(), 200, "{body}");
    let (st, body) = api
        .patch(
            "/api/v1/namespaces/test",
            &json!({"metadata": {"labels": {"c": "d"}}}),
        )
        .await;
    assert_eq!(st.as_u16(), 200, "{body}");
    let (st, body) = api.delete("/api/v1/namespaces/test").await;
    assert!(st.is_success(), "{body}");

    let expected: Vec<(String, Option<String>)> = ["Create", "Update", "Update", "Delete"]
        .iter()
        .map(|op| (op.to_string(), Some("test".to_string())))
        .collect();
    assert_eq!(*seen.lock().unwrap(), expected);
}
