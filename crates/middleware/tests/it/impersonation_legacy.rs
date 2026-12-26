//! `WithImpersonation`
//! (`apiserver/pkg/endpoints/filters/impersonation/impersonation.go`): the
//! attributes it authorizes and the identity it installs.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    middleware::from_fn,
    routing::get,
    Extension, Router,
};
use kubernetes_rs_common::auth::{BootstrapTokenManager, TokenManager, UserInfo};
use kubernetes_rs_common::authz::{Authorizer, Decision, RequestAttributes, UserRulesOutcome};
use kubernetes_rs_middleware::{auth_middleware, AuthContext};
use kubernetes_rs_storage::StorageBackend;
use serde_json::Value;
use tower::ServiceExt;

/// Allows everything except the resource named in `deny`, recording each
/// check as `verb group/version resource[/subresource] namespace name`.
struct Recorder {
    seen: Mutex<Vec<String>>,
    deny: &'static str,
}

#[async_trait]
impl Authorizer for Recorder {
    async fn authorize(
        &self,
        a: &RequestAttributes,
    ) -> kubernetes_rs_common::error::Result<Decision> {
        self.seen.lock().unwrap().push(format!(
            "{} {}/{} {}/{} {} {}",
            a.verb,
            a.api_group,
            a.api_version,
            a.resource,
            a.subresource.as_deref().unwrap_or(""),
            a.namespace.as_deref().unwrap_or(""),
            a.name.as_deref().unwrap_or(""),
        ));
        Ok(if a.resource == self.deny {
            Decision::Deny("deny by default".into())
        } else {
            Decision::Allow
        })
    }

    async fn get_user_rules_outcome(
        &self,
        _: &UserInfo,
        _: &str,
    ) -> kubernetes_rs_common::error::Result<UserRulesOutcome> {
        unimplemented!("impersonation resolves no rules")
    }
}

async fn echo(Extension(ctx): Extension<AuthContext>) -> String {
    let UserInfo {
        username,
        groups,
        uid,
        ..
    } = ctx.user;
    serde_json::json!({"username": username, "uid": uid, "groups": groups}).to_string()
}

async fn send(deny: &'static str, headers: &[(&str, &str)]) -> (StatusCode, Value, Vec<String>) {
    let recorder = Arc::new(Recorder {
        seen: Mutex::default(),
        deny,
    });
    let authorizer: Arc<dyn Authorizer> = recorder.clone();
    let app = Router::new()
        .route("/api/v1/pods", get(echo))
        .layer(from_fn(auth_middleware))
        .layer(Extension(Arc::new(TokenManager::new(b"secret"))))
        .layer(Extension(Arc::new(BootstrapTokenManager::new())))
        .layer(Extension(Arc::new(StorageBackend::Memory(Arc::default()))))
        .layer(Extension(authorizer));
    let mut req = Request::builder().uri("/api/v1/pods");
    for (name, value) in headers {
        req = req.header(*name, value.as_bytes());
    }
    let resp = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let status = resp.status();
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let seen = recorder.seen.lock().unwrap().clone();
    (status, serde_json::from_slice(&body).unwrap(), seen)
}

/// `buildImpersonationRequests`: users, groups and service accounts are core
/// `v1`; `userextras` and `uids` are `authentication.k8s.io/v1`.
#[tokio::test]
async fn each_subject_is_checked_in_its_api_group() {
    let (status, _, seen) = send(
        "",
        &[
            ("Impersonate-User", "bob"),
            ("Impersonate-Group", "devs"),
            ("Impersonate-Extra-Scopes", "view"),
            ("Impersonate-Uid", "1234"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        seen,
        [
            "impersonate /v1 users/  bob",
            "impersonate /v1 groups/  devs",
            "impersonate authentication.k8s.io/v1 userextras/scopes  view",
            "impersonate authentication.k8s.io/v1 uids/  1234",
        ]
    );
}

/// `responsewriters.Forbidden(actingAsAttributes, ...)`.
#[tokio::test]
async fn a_denied_impersonation_names_the_checked_attributes() {
    let (status, body, _) = send("users", &[("Impersonate-User", "bob")]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        body["message"],
        "users \"bob\" is forbidden: User \"system:anonymous\" cannot impersonate resource \
         \"users\" in API group \"\" at the cluster scope: deny by default"
    );
}

/// `serviceaccount.SplitUsername` validates both names; anything else is a
/// plain user.
#[tokio::test]
async fn only_a_valid_service_account_username_is_a_service_account() {
    let (status, _, seen) = send("", &[("Impersonate-User", "system:serviceaccount:ns:a:b")]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        seen,
        ["impersonate /v1 users/  system:serviceaccount:ns:a:b"]
    );
}

/// Go reads header values as bytes: a UTF-8 group name is checked, not dropped.
#[tokio::test]
async fn a_non_ascii_header_value_is_kept() {
    let (status, body, seen) = send(
        "",
        &[("Impersonate-User", "zoë"), ("Impersonate-Group", "équipe")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["username"], "zoë");
    assert_eq!(seen[1], "impersonate /v1 groups/  équipe");
}

/// A value that is not UTF-8 cannot be held in a user's name; it is refused
/// rather than altered into another identity.
#[tokio::test]
async fn a_header_value_that_is_not_utf8_is_refused() {
    for header in ["Impersonate-User", "Impersonate-Group"] {
        let authorizer: Arc<dyn Authorizer> = Arc::new(Recorder {
            seen: Mutex::default(),
            deny: "",
        });
        let app = Router::new()
            .route("/api/v1/pods", get(echo))
            .layer(from_fn(auth_middleware))
            .layer(Extension(Arc::new(TokenManager::new(b"secret"))))
            .layer(Extension(Arc::new(BootstrapTokenManager::new())))
            .layer(Extension(Arc::new(StorageBackend::Memory(Arc::default()))))
            .layer(Extension(authorizer));
        let mut req = Request::builder().uri("/api/v1/pods");
        if header != "Impersonate-User" {
            req = req.header("Impersonate-User", "bob");
        }
        let req = req
            .header(header, &b"a\xff"[..])
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{header}");
    }
}
