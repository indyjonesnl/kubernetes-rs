//! `WithConstrainedImpersonation`: the cases of
//! `apiserver/pkg/endpoints/filters/impersonation/constrained_impersonation_test.go`
//! (`TestConstrainedImpersonationFilter`), with its authorizer.

use std::collections::HashMap;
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
use kubernetes_rs_middleware::impersonation::{
    ImpersonatedUser, ImpersonationConstraint, ImpersonationError, ImpersonationModesTracker,
    RequestedAttributes,
};
use kubernetes_rs_middleware::{auth_middleware, AuthContext};
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

const NODE_NAME_KEY: &str = "authentication.kubernetes.io/node-name";

/// `constrainedImpersonationTest.Authorize`, recording each check.
#[derive(Default)]
struct Upstream(Mutex<Vec<(UserInfo, String)>>);

impl Upstream {
    /// The checks since the last call, as `verb group/resource[/sub] name`.
    fn checked(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
            .into_iter()
            .map(|(_, check)| check)
            .collect()
    }
}

#[async_trait]
impl Authorizer for Upstream {
    async fn authorize(
        &self,
        a: &RequestAttributes,
    ) -> kubernetes_rs_common::error::Result<Decision> {
        let sub = a.subresource.as_deref().unwrap_or("");
        self.0.lock().unwrap().push((
            a.user.clone(),
            format!(
                "{} {}/{}{}{} {}",
                a.verb,
                a.api_group,
                a.resource,
                if sub.is_empty() { "" } else { "/" },
                sub,
                a.name.as_deref().unwrap_or("")
            ),
        ));
        let name = a.user.username.as_str();
        let group = a.user.groups.first().map(String::as_str).unwrap_or("");
        let (verb, resource) = (a.verb.as_str(), a.resource.as_str());
        let allow = match (verb, resource) {
            ("impersonate:serviceaccount", "serviceaccounts") if name == "sa-impersonater" => true,
            ("impersonate:arbitrary-node", "nodes")
                if name == "node-impersonater" || name == "system:serviceaccount:default:node" =>
            {
                true
            }
            ("impersonate:associated-node", "nodes") if group == "associate-node-impersonater" => {
                true
            }
            ("impersonate:user-info", "users") if name == "user-impersonater" => true,
            ("impersonate:user-info", "groups") if group == "group-impersonater" => true,
            ("impersonate:user-info", "userextras")
                if group == "extra-setter-scopes" && sub == "pandas.io/scopes" =>
            {
                true
            }
            _ => {
                (name == "legacy-impersonater" && verb == "impersonate")
                    || (name != "legacy-impersonator"
                        && verb.starts_with("impersonate-on:")
                        && (verb.ends_with("list") || verb.ends_with("get")))
            }
        };
        Ok(if allow {
            Decision::Allow
        } else {
            Decision::Deny("deny by default".into())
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

fn user(name: &str, groups: &[&str]) -> UserInfo {
    UserInfo {
        username: name.into(),
        uid: String::new(),
        groups: groups.iter().map(|g| g.to_string()).collect(),
        extra: HashMap::new(),
    }
}

fn with_extra(mut u: UserInfo, key: &str, values: &[&str]) -> UserInfo {
    u.extra
        .insert(key.into(), values.iter().map(|v| v.to_string()).collect());
    u
}

fn request(requestor: &UserInfo, verb: &str, resource: &str, name: &str) -> RequestAttributes {
    let mut a = RequestAttributes::new(requestor.clone(), verb, resource);
    a.api_version = "v1".into();
    a.namespace = Some("bar".into());
    a.name = Some(name.into());
    a
}

struct Filter {
    authorizer: Arc<Upstream>,
    tracker: ImpersonationModesTracker,
}

impl Filter {
    fn new() -> Self {
        let authorizer = Arc::new(Upstream::default());
        Self {
            tracker: ImpersonationModesTracker::new(authorizer.clone()),
            authorizer,
        }
    }

    async fn send(
        &self,
        request: RequestAttributes,
        wanted: UserInfo,
    ) -> Result<ImpersonatedUser, String> {
        self.tracker
            .impersonated_user(&wanted, &request)
            .await
            .map_err(|e| match e {
                ImpersonationError::Forbidden(status) => status["message"].as_str().unwrap().into(),
                other => format!("{other:?}"),
            })
    }
}

#[track_caller]
fn assert_user(got: Result<ImpersonatedUser, String>, want: UserInfo, constraint: &str) {
    let got = got.expect("impersonation allowed");
    assert_eq!(got.user, want);
    assert_eq!(got.constraint, constraint);
}

#[tokio::test]
async fn impersonating_error() {
    let f = Filter::new();
    let tester = user("tester", &[]);
    let err = f
        .send(request(&tester, "get", "pods", "foo"), user("anyone", &[]))
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "users.authentication.k8s.io \"anyone\" is forbidden: User \"tester\" cannot \
         impersonate:user-info resource \"users\" in API group \"authentication.k8s.io\" at the \
         cluster scope: deny by default"
    );
    assert_eq!(
        f.authorizer.checked(),
        [
            "impersonate-on:user-info:get /pods foo",
            "impersonate:user-info authentication.k8s.io/users anyone",
            "impersonate /users anyone",
        ]
    );
}

#[tokio::test]
async fn user_get_allowed_create_disallowed_with_caches() {
    let f = Filter::new();
    let requestor = user("user-impersonater", &[]);
    let anyone = user("anyone", &[]);
    let authenticated = user("anyone", &["system:authenticated"]);

    let got = f
        .send(request(&requestor, "get", "pods", "foo"), anyone.clone())
        .await;
    assert_user(got, authenticated.clone(), "impersonate:user-info");
    assert_eq!(
        f.authorizer.checked(),
        [
            "impersonate-on:user-info:get /pods foo",
            "impersonate:user-info authentication.k8s.io/users anyone",
        ]
    );
    // another request: only its impersonate-on check, the user is cached
    let got = f
        .send(request(&requestor, "get", "pods", "foo1"), anyone.clone())
        .await;
    assert_user(got, authenticated, "impersonate:user-info");
    assert_eq!(
        f.authorizer.checked(),
        ["impersonate-on:user-info:get /pods foo1"]
    );
    let err = f
        .send(request(&requestor, "create", "pods", "foo"), anyone)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "pods \"foo\" is forbidden: User \"user-impersonater\" cannot \
         impersonate-on:user-info:create resource \"pods\" in API group \"\" in the namespace \
         \"bar\": deny by default"
    );
    assert_eq!(
        f.authorizer.checked(),
        [
            "impersonate-on:user-info:create /pods foo",
            "impersonate /users anyone",
        ]
    );
}

#[tokio::test]
async fn service_account_and_node_modes() {
    let f = Filter::new();
    let requestor = user("sa-impersonater", &[]);
    let sa = "system:serviceaccount:default:default";
    let got = f
        .send(request(&requestor, "get", "pods", "foo"), user(sa, &[]))
        .await;
    assert_user(
        got,
        user(
            sa,
            &[
                "system:serviceaccounts",
                "system:serviceaccounts:default",
                "system:authenticated",
            ],
        ),
        "impersonate:serviceaccount",
    );
    let err = f
        .send(
            request(&requestor, "get", "pods", "foo"),
            user("system:node:node1", &[]),
        )
        .await
        .unwrap_err();
    assert!(err.starts_with(
        "nodes.authentication.k8s.io \"node1\" is forbidden: User \"sa-impersonater\" cannot \
         impersonate:arbitrary-node"
    ));

    let node = user("node-impersonater", &[]);
    let got = f
        .send(
            request(&node, "get", "pods", "foo"),
            user("system:node:node1", &[]),
        )
        .await;
    assert_user(
        got,
        user(
            "system:node:node1",
            &["system:nodes", "system:authenticated"],
        ),
        "impersonate:arbitrary-node",
    );
}

#[tokio::test]
async fn user_extras() {
    let f = Filter::new();
    let requestor = user("user-impersonater", &["group-impersonater"]);
    let wanted = with_extra(
        user("system:admin", &["extra-setter-scopes"]),
        "pandas.io/scopes",
        &["scope-a", "scope-b"],
    );
    let err = f
        .send(request(&requestor, "get", "pods", "foo"), wanted)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "userextras.authentication.k8s.io \"scope-a\" is forbidden: User \"user-impersonater\" \
         cannot impersonate:user-info resource \"userextras/pandas.io/scopes\" in API group \
         \"authentication.k8s.io\" at the cluster scope: deny by default"
    );

    // Many extras: the wildcard check is tried first.
    let f = Filter::new();
    let requestor = user("user-impersonater", &["extra-setter-scopes"]);
    let values = ["scope-a", "scope-b", "5", "4"];
    let wanted = with_extra(user("system:admin", &[]), "pandas.io/scopes", &values);
    let got = f
        .send(request(&requestor, "get", "pods", "foo"), wanted.clone())
        .await;
    let mut want = wanted;
    want.groups = vec!["system:authenticated".into()];
    assert_user(got, want, "impersonate:user-info");
    assert_eq!(
        f.authorizer.checked()[2..4],
        [
            "impersonate:user-info authentication.k8s.io/userextras/* *",
            "impersonate:user-info authentication.k8s.io/userextras/pandas.io/scopes scope-a",
        ]
    );
}

/// Checks constrained impersonation makes that legacy impersonation does not;
/// they only matter if legacy impersonation is not allowed either.
#[tokio::test]
async fn constrained_modes_refuse_system_masters_and_bad_extras() {
    let f = Filter::new();
    let requestor = user("user-impersonater", &["group-impersonater"]);
    let err = f
        .send(
            request(&requestor, "get", "pods", "foo"),
            user("anyone", &["system:masters"]),
        )
        .await
        .unwrap_err();
    assert!(
        err.ends_with("impersonating the system:masters group is not allowed"),
        "{err}"
    );
    let err = f
        .send(
            request(&requestor, "get", "pods", "foo"),
            with_extra(user("anyone", &[]), "scopes", &["a"]),
        )
        .await
        .unwrap_err();
    assert!(
        err.contains("impersonating an invalid key in extra is not allowed"),
        "{err}"
    );
}

#[tokio::test]
async fn associated_node() {
    let f = Filter::new();
    let on = |node: &str| {
        with_extra(
            user(
                "system:serviceaccount:default:default",
                &["associate-node-impersonater"],
            ),
            NODE_NAME_KEY,
            &[node],
        )
    };
    let node = |name: &str| {
        user(
            &format!("system:node:{name}"),
            &["system:nodes", "system:authenticated"],
        )
    };
    let wanted = |name: &str| user(&format!("system:node:{name}"), &[]);
    let constraint = "impersonate:associated-node";

    let got = f
        .send(
            request(&on("node1"), "get", "secrets", "foo"),
            wanted("node1"),
        )
        .await;
    assert_user(got, node("node1"), constraint);
    // checked as the service account of any node
    let seen = f.authorizer.0.lock().unwrap().clone();
    for (requestor, _) in &seen {
        assert_eq!(
            requestor.extra,
            HashMap::from([(
                "authentication.kubernetes.io/associated-node-keys".to_string(),
                vec![NODE_NAME_KEY.to_string()]
            )])
        );
    }
    assert_eq!(
        f.authorizer.checked(),
        [
            "impersonate-on:associated-node:get /secrets foo",
            "impersonate:associated-node authentication.k8s.io/nodes *",
        ]
    );
    // the same request from another node is served from the cache
    let got = f
        .send(
            request(&on("node2"), "get", "secrets", "foo"),
            wanted("node2"),
        )
        .await;
    assert_user(got, node("node2"), constraint);
    assert!(f.authorizer.checked().is_empty());
    // not the requestor's node
    let err = f
        .send(
            request(&on("node2"), "get", "secrets", "foo"),
            wanted("node1"),
        )
        .await
        .unwrap_err();
    assert!(err.starts_with("nodes.authentication.k8s.io \"node1\" is forbidden"));
    assert_eq!(
        f.authorizer.checked(),
        [
            "impersonate-on:arbitrary-node:get /secrets foo",
            "impersonate:arbitrary-node authentication.k8s.io/nodes node1",
            "impersonate /users system:node:node1",
        ]
    );
    let got = f
        .send(request(&on("node2"), "get", "pods", "foo"), wanted("node2"))
        .await;
    assert_user(got, node("node2"), constraint);
    assert_eq!(
        f.authorizer.checked(),
        ["impersonate-on:associated-node:get /pods foo"]
    );
}

#[tokio::test]
async fn legacy_impersonator_is_still_allowed() {
    let f = Filter::new();
    let requestor = user("legacy-impersonater", &[]);
    let got = f
        .send(
            request(&requestor, "get", "pods", "foo"),
            user("system:admin", &[]),
        )
        .await;
    assert_user(got, user("system:admin", &["system:authenticated"]), "");
    assert_eq!(
        f.authorizer.checked(),
        [
            "impersonate-on:user-info:get /pods foo",
            "impersonate:user-info authentication.k8s.io/users system:admin",
            "impersonate /users system:admin",
        ]
    );
    // the mode that worked is tried first
    f.send(
        request(&requestor, "get", "pods", "foo"),
        user("system:admin", &[]),
    )
    .await
    .unwrap();
    assert_eq!(f.authorizer.checked(), ["impersonate /users system:admin"]);
}

/// With the tracker installed, `auth_middleware` runs the constrained filter
/// over the request's attributes.
#[tokio::test]
async fn the_installed_filter_records_the_constraint() {
    let authorizer: Arc<dyn Authorizer> = Arc::new(Upstream::default());
    let tracker = Arc::new(ImpersonationModesTracker::new(authorizer.clone()));
    let echo = |Extension(ctx): Extension<AuthContext>,
                constraint: Option<Extension<ImpersonationConstraint>>| async move {
        format!(
            "{} {}",
            ctx.user.username,
            constraint.map(|c| c.0 .0).unwrap_or_default()
        )
    };
    // system:anonymous is allowed nothing but `impersonate-on:*:get`
    let app = Router::new()
        .route("/api/v1/pods", get(echo))
        .layer(from_fn(auth_middleware))
        .layer(Extension(Arc::new(TokenManager::new(b"secret"))))
        .layer(Extension(Arc::new(BootstrapTokenManager::new())))
        .layer(Extension(Arc::new(StorageBackend::Memory(Arc::default()))))
        .layer(Extension(authorizer))
        .layer(Extension(tracker));
    let mut req = Request::get("/api/v1/pods")
        .header("Impersonate-User", "bob")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(RequestedAttributes(RequestAttributes::new(
            UserInfo::anonymous(),
            "get",
            "pods",
        )));
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        body["message"],
        "users.authentication.k8s.io \"bob\" is forbidden: User \"system:anonymous\" cannot \
         impersonate:user-info resource \"users\" in API group \"authentication.k8s.io\" at the \
         cluster scope: deny by default"
    );
}
