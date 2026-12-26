//! The `ConstrainedImpersonation` gate end-to-end through the real router with
//! RBAC: `WithConstrainedImpersonation` (server/config.go:1034-1040) replaces
//! the legacy filter, and authorizes against the request's `RequestInfo`.
//!
//! Upstream: `test/integration/apiserver/constrained_impersonation_test.go` and
//! `apiserver/pkg/endpoints/filters/impersonation/constrained_impersonation_test.go`.

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{header, Method, Request, StatusCode},
};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::{ServiceAccountClaims, TokenManager};
use kubernetes_rs_common::authz::RBACAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::{json, Value};
use tower::ServiceExt;

/// The gate is process-wide, and no [`Feature`] variant models it, so it is set
/// by name and switched off again (its default) when the server is dropped.
///
/// [`Feature`]: kubernetes_rs_common::feature_gates::Feature
struct Gate;

impl Gate {
    fn set(on: bool) {
        kubernetes_rs_common::feature_gates::set_from_map(&[(
            "ConstrainedImpersonation".to_string(),
            on,
        )])
        .unwrap();
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        Self::set(false);
    }
}

struct Server {
    router: axum::Router,
    token: String,
    backend: Arc<StorageBackend>,
    _gate: Gate,
}

/// A router with the gate on, and a ServiceAccount `default/impersonator`
/// holding `rules` cluster-wide.
async fn server(rules: Value) -> Server {
    server_on_node(rules, None).await
}

/// [`server`], with a token that names the node its ServiceAccount runs on.
async fn server_on_node(rules: Value, node: Option<&str>) -> Server {
    Gate::set(true);
    let gate = Gate;
    let backend = Arc::new(StorageBackend::new_memory());
    kubernetes_rs_apiserver_bootstrap::bootstrap_default_rbac(backend.clone())
        .await
        .unwrap();
    backend
        .create(
            &build_key("serviceaccounts", Some("default"), "impersonator"),
            &json!({
                "apiVersion": "v1",
                "kind": "ServiceAccount",
                "metadata": { "name": "impersonator", "namespace": "default", "uid": "sa-uid-1" },
            }),
        )
        .await
        .unwrap();
    backend
        .create(
            &build_key("clusterroles", None, "impersonator"),
            &json!({
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "ClusterRole",
                "metadata": { "name": "impersonator" },
                "rules": rules,
            }),
        )
        .await
        .unwrap();
    backend
        .create(
            &build_key("clusterrolebindings", None, "impersonator"),
            &json!({
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "ClusterRoleBinding",
                "metadata": { "name": "impersonator" },
                "subjects": [{
                    "kind": "ServiceAccount", "name": "impersonator", "namespace": "default",
                }],
                "roleRef": {
                    "apiGroup": "rbac.authorization.k8s.io",
                    "kind": "ClusterRole",
                    "name": "impersonator",
                },
            }),
        )
        .await
        .unwrap();
    let token_manager = Arc::new(TokenManager::new(b"test-secret"));
    let mut claims = ServiceAccountClaims::new(
        "impersonator".to_string(),
        "default".to_string(),
        "sa-uid-1".to_string(),
        1,
    );
    claims.node_name = node.map(str::to_string);
    let token = token_manager.generate_token(claims).unwrap();
    let state = ApiServerState::new(
        backend.clone(),
        token_manager,
        Arc::new(RBACAuthorizer::new(backend.clone())),
        Arc::new(MetricsRegistry::new()),
    );
    Server {
        router: build_router(Arc::new(state)),
        token,
        backend,
        _gate: gate,
    }
}

impl Server {
    /// Bind a new ClusterRole holding `rules` to the user `name`.
    async fn grant_user(&self, name: &str, rules: Value) {
        let role = json!({
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "ClusterRole",
            "metadata": { "name": name },
            "rules": rules,
        });
        let binding = json!({
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "ClusterRoleBinding",
            "metadata": { "name": name },
            "subjects": [{ "apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": name }],
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": name,
            },
        });
        for (resource, object) in [("clusterroles", role), ("clusterrolebindings", binding)] {
            self.backend
                .create(&build_key(resource, None, name), &object)
                .await
                .unwrap();
        }
    }

    async fn send(
        &self,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut b = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {}", self.token))
            .header(header::CONTENT_TYPE, "application/json");
        for (name, value) in headers {
            b = b.header(*name, *value);
        }
        let body = body.map_or_else(Body::empty, |v| Body::from(v.to_string()));
        let response = self
            .router
            .clone()
            .oneshot(b.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, body)
    }

    /// The identity a request is served as.
    async fn who_am_i(&self, headers: &[(&str, &str)]) -> (StatusCode, Value) {
        self.send(
            Method::POST,
            "/apis/authentication.k8s.io/v1/selfsubjectreviews",
            headers,
            Some(json!({"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview"})),
        )
        .await
    }
}

fn rule(group: &str, resource: &str, verbs: &[&str]) -> Value {
    json!({ "apiGroups": [group], "resources": [resource], "verbs": verbs })
}

fn allow_self_review(mode: &str) -> Value {
    rule(
        "authentication.k8s.io",
        "selfsubjectreviews",
        &[&format!("impersonate-on:{mode}:create")],
    )
}

#[tokio::test]
#[serial_test::serial]
async fn user_info_mode_serves_the_request_as_the_user() {
    let server = server(json!([
        rule("authentication.k8s.io", "users", &["impersonate:user-info"]),
        allow_self_review("user-info"),
    ]))
    .await;
    let (status, body) = server.who_am_i(&[("Impersonate-User", "alice")]).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["status"]["userInfo"]["username"], "alice");
    assert_eq!(
        body["status"]["userInfo"]["groups"],
        json!(["system:authenticated"])
    );

    // The action is not granted: `impersonate-on:user-info:list` on pods.
    let (status, body) = server
        .send(
            Method::GET,
            "/api/v1/namespaces/default/pods",
            &[("Impersonate-User", "alice")],
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["message"],
        format!(
            r#"pods is forbidden: User "{REQUESTOR}" cannot impersonate-on:user-info:list resource "pods" in API group "" in the namespace "default""#
        )
    );
}

#[tokio::test]
#[serial_test::serial]
async fn service_account_and_node_modes_set_their_groups() {
    let server = server(json!([
        rule(
            "authentication.k8s.io",
            "serviceaccounts",
            &["impersonate:serviceaccount"]
        ),
        rule(
            "authentication.k8s.io",
            "nodes",
            &["impersonate:arbitrary-node"]
        ),
        allow_self_review("serviceaccount"),
        allow_self_review("arbitrary-node"),
    ]))
    .await;
    let (status, body) = server
        .who_am_i(&[(
            "Impersonate-User",
            "system:serviceaccount:kube-system:robot",
        )])
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["status"]["userInfo"]["groups"],
        json!([
            "system:serviceaccounts",
            "system:serviceaccounts:kube-system",
            "system:authenticated"
        ])
    );

    let (status, body) = server
        .who_am_i(&[("Impersonate-User", "system:node:node-1")])
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["status"]["userInfo"]["groups"],
        json!(["system:nodes", "system:authenticated"])
    );
}

#[tokio::test]
#[serial_test::serial]
async fn legacy_impersonate_verb_still_works_behind_the_gate() {
    let server = server(json!([rule("", "users", &["impersonate"])])).await;
    let (status, body) = server.who_am_i(&[("Impersonate-User", "alice")]).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["status"]["userInfo"]["username"], "alice");
}

/// `newImpersonationModeFilter`'s denial is the first mode's, a `Status`.
#[tokio::test]
#[serial_test::serial]
async fn non_resource_and_custom_group_requests_are_authorized_as_requested() {
    let server = server(json!([
        rule("authentication.k8s.io", "users", &["impersonate:user-info"]),
        { "nonResourceURLs": ["/api"], "verbs": ["impersonate-on:user-info:get"] },
    ]))
    .await;
    let (status, body) = server
        .send(Method::GET, "/api", &[("Impersonate-User", "alice")], None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = server
        .send(Method::GET, "/apis", &[("Impersonate-User", "alice")], None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["kind"], "Status", "{body}");
}

const REQUESTOR: &str = "system:serviceaccount:default:impersonator";

/// "bob impersonating alice": the denials name the check that failed, and
/// `list` does not grant `watch`.
#[tokio::test]
#[serial_test::serial]
async fn denials_name_the_failed_check_and_list_does_not_grant_watch() {
    let server = server(json!([
        rule("authentication.k8s.io", "users", &["impersonate:user-info"]),
        rule("", "pods", &["impersonate-on:user-info:list"]),
    ]))
    .await;
    let alice = [("Impersonate-User", "alice")];
    // The impersonation is allowed; the list is refused to alice until alice
    // may list pods.
    let (status, body) = server.send(Method::GET, "/api/v1/pods", &alice, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|m| m.starts_with(r#"pods is forbidden: User "alice" cannot list "#)),
        "{body}"
    );
    server
        .grant_user("alice", json!([rule("", "pods", &["list", "watch"])]))
        .await;
    let (status, body) = server.send(Method::GET, "/api/v1/pods", &alice, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], "PodList", "{body}");

    let (status, body) = server
        .send(Method::GET, "/api/v1/pods?watch=true", &alice, None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["message"],
        format!(
            r#"pods is forbidden: User "{REQUESTOR}" cannot impersonate-on:user-info:watch resource "pods" in API group "" at the cluster scope"#
        )
    );
}

/// "impersonating scheduled node".
#[tokio::test]
#[serial_test::serial]
async fn associated_node_mode_holds_only_for_the_token_node() {
    let rules = json!([
        rule(
            "authentication.k8s.io",
            "nodes",
            &["impersonate:associated-node"]
        ),
        allow_self_review("associated-node"),
    ]);
    let server = server_on_node(rules, Some("node1")).await;
    let (status, body) = server
        .who_am_i(&[("Impersonate-User", "system:node:node1")])
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["status"]["userInfo"]["username"], "system:node:node1");

    let (status, body) = server
        .who_am_i(&[("Impersonate-User", "system:node:node2")])
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["message"],
        format!(
            r#"selfsubjectreviews.authentication.k8s.io is forbidden: User "{REQUESTOR}" cannot impersonate-on:arbitrary-node:create resource "selfsubjectreviews" in API group "authentication.k8s.io" at the cluster scope"#
        )
    );
}
