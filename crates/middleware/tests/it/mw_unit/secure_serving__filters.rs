//! Unit tests moved from `src/secure_serving/filters.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use axum::body::Body;
    pub use axum::extract::Request;
    pub use axum::http::{Method, StatusCode, Version};
    pub use axum::middleware::{from_fn, Next};
    pub use axum::response::Response;
    pub use axum::Router;
    pub use futures::FutureExt;
    pub use kubernetes_rs_common::auth::UserInfo;
    pub use kubernetes_rs_common::authz::{Authorizer, Decision, RequestAttributes};
    pub use kubernetes_rs_common::error::Error;
    pub use kubernetes_rs_middleware::secure_serving::authn::{
        clear_authentication_headers, AuthRequest, RequestAuthenticator, ALL_UNAUTHENTICATED,
        ANONYMOUS_USER,
    };
    pub use kubernetes_rs_middleware::PeerCertificates;
    pub use std::collections::HashMap;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use async_trait::async_trait;
    use axum::http::HeaderMap;
    use axum::routing::get;
    use http_body_util::BodyExt;
    use kubernetes_rs_common::authz::Opinion;
    use kubernetes_rs_middleware::secure_serving::authn::{
        AuthRequest, AuthResult, Response as AuthResponse, ALL_AUTHENTICATED,
    };
    use kubernetes_rs_middleware::secure_serving::filters::*;
    use kubernetes_rs_middleware::secure_serving::serve::CloseConnection;
    use kubernetes_rs_middleware::PeerCertificates;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    fn user(name: &str) -> UserInfo {
        UserInfo {
            username: name.to_string(),
            uid: String::new(),
            groups: vec![],
            extra: HashMap::new(),
        }
    }

    struct Authn<F>(F);
    #[async_trait]
    impl<F> RequestAuthenticator for Authn<F>
    where
        F: Fn(&mut AuthRequest<'_>) -> AuthResult + Send + Sync,
    {
        async fn authenticate_request(&self, req: &mut AuthRequest<'_>) -> AuthResult {
            (self.0)(req)
        }
    }

    struct Authz<F>(F);
    #[async_trait]
    impl<F> Authorizer for Authz<F>
    where
        F: Fn(&RequestAttributes) -> kubernetes_rs_common::error::Result<Decision> + Send + Sync,
    {
        async fn authorize(
            &self,
            attrs: &RequestAttributes,
        ) -> kubernetes_rs_common::error::Result<Decision> {
            (self.0)(attrs)
        }
        async fn authorize_opinion(
            &self,
            attrs: &RequestAttributes,
        ) -> kubernetes_rs_common::error::Result<Opinion> {
            Ok(match (self.0)(attrs)? {
                Decision::Allow => Opinion::Allow(String::new()),
                Decision::Deny(r) => Opinion::NoOpinion {
                    reason: r,
                    error: None,
                },
            })
        }
        async fn get_user_rules_outcome(
            &self,
            _u: &UserInfo,
            _ns: &str,
        ) -> kubernetes_rs_common::error::Result<kubernetes_rs_common::authz::UserRulesOutcome>
        {
            Ok(kubernetes_rs_common::authz::UserRulesOutcome::default())
        }
    }

    fn app(hits: Arc<AtomicUsize>) -> Router {
        Router::new().route(
            "/metrics",
            get(move |req: Request| {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    // what the handler sees after authentication
                    let h = req.headers();
                    format!(
                        "auth={} remote-user={} remote-extra={} other={}",
                        h.contains_key("authorization"),
                        h.contains_key("x-remote-user"),
                        h.contains_key("x-remote-extra-foo"),
                        h.get("x-other").map(|v| v.to_str().unwrap()).unwrap_or("-")
                    )
                }
            }),
        )
    }

    async fn call(app: Router, req: Request) -> (StatusCode, HeaderMap, String) {
        let resp = app.oneshot(req).await.unwrap();
        let (parts, body) = resp.into_parts();
        let bytes = body.collect().await.unwrap().to_bytes();
        (
            parts.status,
            parts.headers,
            String::from_utf8_lossy(&bytes).to_string(),
        )
    }

    fn get_req(path: &str) -> Request {
        Request::builder()
            .method("GET")
            .uri(path)
            .body(Body::empty())
            .unwrap()
    }

    // ---- errors.go forbiddenMessage

    #[test]
    fn forbidden_message_for_non_resource_and_resource_requests() {
        let a = RequestAttributes::new_non_resource(user("bob"), "get", "/metrics");
        assert_eq!(
            forbidden_message(&a),
            "User \"bob\" cannot get path \"/metrics\""
        );
        let a = RequestAttributes::new(user("bob"), "get", "pods")
            .with_namespace("ns")
            .with_api_group("apps")
            .with_subresource("status");
        assert_eq!(
            forbidden_message(&a),
            "User \"bob\" cannot get resource \"pods/status\" in API group \"apps\" in the namespace \"ns\""
        );
        let a = RequestAttributes::new(user("bob"), "list", "nodes");
        assert_eq!(
            forbidden_message(&a),
            "User \"bob\" cannot list resource \"nodes\" in API group \"\" at the cluster scope"
        );
    }

    // NewForbidden with an empty GroupResource: `forbidden: <msg>`, details `{}`.
    #[test]
    fn forbidden_status_for_a_non_resource_request() {
        let a = RequestAttributes::new_non_resource(user("system:anonymous"), "get", "/metrics");
        let s = forbidden_status(&a, "");
        assert_eq!(
            s,
            serde_json::json!({
                "kind": "Status", "apiVersion": "v1", "metadata": {},
                "status": "Failure",
                "message": "forbidden: User \"system:anonymous\" cannot get path \"/metrics\"",
                "reason": "Forbidden", "details": {}, "code": 403
            })
        );
        let s = forbidden_status(&a, "no rule");
        assert_eq!(
            s["message"],
            "forbidden: User \"system:anonymous\" cannot get path \"/metrics\": no rule"
        );
    }

    // NewForbidden with a resource: `pods.apps "n" is forbidden: ...`, details filled.
    #[test]
    fn forbidden_status_for_a_resource_request() {
        let a = RequestAttributes::new(user("bob"), "get", "pods")
            .with_api_group("apps")
            .with_name("n");
        let s = forbidden_status(&a, "");
        assert_eq!(
            s["message"],
            "pods.apps \"n\" is forbidden: User \"bob\" cannot get resource \"pods\" in API group \"apps\" at the cluster scope"
        );
        assert_eq!(
            s["details"],
            serde_json::json!({"name": "n", "group": "apps", "kind": "pods"})
        );
    }

    // errors.go:46: the message is HTML-sanitised.
    #[test]
    fn forbidden_status_is_sanitised() {
        let a = RequestAttributes::new_non_resource(user("<b>&"), "get", "/x");
        let s = forbidden_status(&a, "");
        assert!(s["message"].as_str().unwrap().contains("&lt;b&gt;&amp;"));
    }

    #[test]
    fn unauthorized_status_shape() {
        assert_eq!(
            unauthorized_status(),
            serde_json::json!({
                "kind": "Status", "apiVersion": "v1", "metadata": {},
                "status": "Failure", "message": "Unauthorized",
                "reason": "Unauthorized", "code": 401
            })
        );
    }

    // authorization.go:101-153 with an empty RequestInfoFactory.
    #[test]
    fn authorizer_attributes_are_always_non_resource() {
        let u = user("bob");
        let a = authorizer_attributes(Some(&u), &Method::GET, "/api/v1/pods");
        assert!(a.is_non_resource_request);
        assert_eq!(a.path.as_deref(), Some("/api/v1/pods"));
        assert_eq!(a.verb, "get");
        assert_eq!(a.user.username, "bob");
        let a = authorizer_attributes(None, &Method::POST, "/x");
        assert_eq!(a.verb, "post");
        assert_eq!(a.user.username, "");
    }

    // ---- authentication_test.go

    // TestAuthenticateRequestFailed / TestAuthenticateRequestError
    #[tokio::test]
    async fn failed_or_errored_authentication_is_a_401_and_never_reaches_the_handler() {
        for authn in [
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| Ok(None))) as Arc<dyn RequestAuthenticator>,
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| Err("failure".to_string()))),
        ] {
            let hits = Arc::new(AtomicUsize::new(0));
            let router = build_handler_chain(app(hits.clone()), None, Some(authn));
            let (status, headers, body) = call(router, get_req("/metrics")).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
            assert_eq!(headers["content-type"], "application/json");
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(v, unauthorized_status());
            assert_eq!(hits.load(Ordering::SeqCst), 0);
        }
    }

    // TestUnauthenticatedHTTP2DOSMitigation: the `Connection: close`
    // mitigation for HTTP/2.

    fn get_req_version(path: &str, version: Version) -> Request {
        Request::builder()
            .method("GET")
            .uri(path)
            .version(version)
            .body(Body::empty())
            .unwrap()
    }

    fn get_req_http2(path: &str) -> Request {
        get_req_version(path, Version::HTTP_2)
    }

    /// `w.Header().Set("Connection", "close")`: hyper strips that header from
    /// an HTTP/2 response, so the intent is the `CloseConnection` extension
    /// the serving layer turns into a GOAWAY.
    async fn call_closed(app: Router, req: Request) -> (StatusCode, bool, String) {
        let resp = app.oneshot(req).await.unwrap();
        let closed = resp.extensions().get::<CloseConnection>().is_some();
        assert!(
            resp.headers().get("connection").is_none(),
            "a Connection header is illegal in HTTP/2 and is stripped by hyper"
        );
        let (parts, body) = resp.into_parts();
        let bytes = body.collect().await.unwrap().to_bytes();
        (
            parts.status,
            closed,
            String::from_utf8_lossy(&bytes).to_string(),
        )
    }

    /// Hold the gate lock with the gate at `enabled`; restores the default.
    struct GateGuard(std::sync::MutexGuard<'static, ()>);
    impl GateGuard {
        fn new(enabled: bool) -> Self {
            let g = crate::HTTP2_DOS_GATE
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            kubernetes_rs_common::feature_gates::reset_to_defaults();
            if !enabled {
                kubernetes_rs_common::feature_gates::set_from_map(&[(
                    "UnauthenticatedHTTP2DOSMitigation".to_string(),
                    false,
                )])
                .unwrap();
            }
            Self(g)
        }
    }
    impl Drop for GateGuard {
        fn drop(&mut self) {
            kubernetes_rs_common::feature_gates::reset_to_defaults();
        }
    }

    #[tokio::test]
    async fn unauthenticated_http2_request_is_closed() {
        // authentication.go:133-142 — the failed handler closes the
        // connection for ANY HTTP/2 request.
        for authn in [
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| Ok(None))) as Arc<dyn RequestAuthenticator>,
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| Err("failure".to_string()))),
        ] {
            let hits = Arc::new(AtomicUsize::new(0));
            let _gate = GateGuard::new(true);
            let router = build_handler_chain(app(hits.clone()), None, Some(authn));
            let (status, closed, _body) = call_closed(router, get_req_http2("/metrics")).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
            assert!(closed);
            assert_eq!(hits.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn unauthenticated_http1_request_is_not_closed() {
        let hits = Arc::new(AtomicUsize::new(0));
        let authn: Arc<dyn RequestAuthenticator> =
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| Ok(None)));
        let _gate = GateGuard::new(true);
        let router = build_handler_chain(app(hits.clone()), None, Some(authn));
        let (status, closed, _body) = call_closed(router, get_req("/metrics")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(!closed);
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn anonymous_http2_success_is_closed() {
        // authentication.go:115-122 — anonymous users on HTTP/2 are
        // limited to this request.
        let hits = Arc::new(AtomicUsize::new(0));
        let authn: Arc<dyn RequestAuthenticator> = Arc::new(Authn(|_r: &mut AuthRequest<'_>| {
            Ok(Some(AuthResponse {
                audiences: Vec::new(),
                user: user(ANONYMOUS_USER),
            }))
        }));
        let _gate = GateGuard::new(true);
        let router = build_handler_chain(app(hits.clone()), None, Some(authn));
        let (status, closed, _body) = call_closed(router, get_req_http2("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(closed);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn anonymous_http2_success_via_unauthenticated_group_is_closed() {
        // `isAnonymousUser` (authentication.go:131-138): any group member
        // of `system:unauthenticated` is anonymous.
        let hits = Arc::new(AtomicUsize::new(0));
        let authn: Arc<dyn RequestAuthenticator> = Arc::new(Authn(|_r: &mut AuthRequest<'_>| {
            let mut u = user("bob");
            u.groups = vec![ALL_UNAUTHENTICATED.into()];
            Ok(Some(AuthResponse {
                user: u,
                audiences: Vec::new(),
            }))
        }));
        let _gate = GateGuard::new(true);
        let router = build_handler_chain(app(hits.clone()), None, Some(authn));
        let (status, closed, _body) = call_closed(router, get_req_http2("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(closed);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn authenticated_http2_success_is_not_closed() {
        let hits = Arc::new(AtomicUsize::new(0));
        let authn: Arc<dyn RequestAuthenticator> = Arc::new(Authn(|_r: &mut AuthRequest<'_>| {
            Ok(Some(AuthResponse {
                user: user("bob"),
                audiences: Vec::new(),
            }))
        }));
        let _gate = GateGuard::new(true);
        let router = build_handler_chain(app(hits.clone()), None, Some(authn));
        let (status, closed, _body) = call_closed(router, get_req_http2("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!closed);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn anonymous_http1_success_is_not_closed() {
        let hits = Arc::new(AtomicUsize::new(0));
        let authn: Arc<dyn RequestAuthenticator> = Arc::new(Authn(|_r: &mut AuthRequest<'_>| {
            Ok(Some(AuthResponse {
                audiences: Vec::new(),
                user: user(ANONYMOUS_USER),
            }))
        }));
        let _gate = GateGuard::new(true);
        let router = build_handler_chain(app(hits.clone()), None, Some(authn));
        let (status, closed, _body) = call_closed(router, get_req("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!closed);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    // `utilfeature.DefaultFeatureGate.Enabled(UnauthenticatedHTTP2DOSMitigation)`
    // (authentication.go:118, :135): with the gate off neither path closes.
    #[tokio::test]
    async fn gate_off_http2_requests_are_not_closed() {
        let _gate = GateGuard::new(false);
        let anonymous: Arc<dyn RequestAuthenticator> =
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| {
                Ok(Some(AuthResponse {
                    audiences: Vec::new(),
                    user: user(ANONYMOUS_USER),
                }))
            }));
        let router = build_handler_chain(app(Arc::new(AtomicUsize::new(0))), None, Some(anonymous));
        let (status, closed, _b) = call_closed(router, get_req_http2("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!closed, "success path, gate off");

        let failing: Arc<dyn RequestAuthenticator> =
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| Ok(None)));
        let router = build_handler_chain(app(Arc::new(AtomicUsize::new(0))), None, Some(failing));
        let (status, closed, _b) = call_closed(router, get_req_http2("/metrics")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(!closed, "failure path, gate off");
    }

    // TestAuthenticateRequestClearHeaders + authentication.go:90-97: the
    // Authorization header and the standard front-proxy headers do not reach
    // the handler after a successful authentication; unrelated headers do.
    #[tokio::test]
    async fn successful_authentication_clears_credentials() {
        let hits = Arc::new(AtomicUsize::new(0));
        let authn: Arc<dyn RequestAuthenticator> = Arc::new(Authn(|_r: &mut AuthRequest<'_>| {
            Ok(Some(AuthResponse {
                user: user("bob"),
                audiences: Vec::new(),
            }))
        }));
        let router = build_handler_chain(app(hits.clone()), None, Some(authn));
        let req = Request::builder()
            .uri("/metrics")
            .header("authorization", "Bearer secret")
            .header("x-remote-user", "evil")
            .header("x-remote-extra-foo", "evil")
            .header("x-other", "keep")
            .body(Body::empty())
            .unwrap();
        let (status, _h, body) = call(router, req).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            "auth=false remote-user=false remote-extra=false other=keep"
        );
    }

    // authentication.go:46-49: a nil authenticator disables the filter.
    #[tokio::test]
    async fn no_authenticator_serves_directly() {
        let hits = Arc::new(AtomicUsize::new(0));
        let router = build_handler_chain(app(hits.clone()), None, None);
        let (status, _h, _b) = call(router, get_req("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    // The TLS peer chain reaches the authenticator.
    #[tokio::test]
    async fn peer_certificates_extension_reaches_the_authenticator() {
        let authn: Arc<dyn RequestAuthenticator> = Arc::new(Authn(|r: &mut AuthRequest<'_>| {
            assert_eq!(r.path, "/metrics");
            assert_eq!(r.peer_certs, &[vec![1u8, 2, 3]]);
            Ok(Some(AuthResponse {
                audiences: Vec::new(),
                user: user("cert-user"),
            }))
        }));
        let router = build_handler_chain(app(Arc::new(AtomicUsize::new(0))), None, Some(authn));
        let mut req = get_req("/metrics");
        req.extensions_mut()
            .insert(PeerCertificates(Arc::new(vec![vec![1u8, 2, 3]])));
        let (status, _h, _b) = call(router, req).await;
        assert_eq!(status, StatusCode::OK);
    }

    // ---- authorization.go

    fn allow_authn() -> Arc<dyn RequestAuthenticator> {
        Arc::new(Authn(|_r: &mut AuthRequest<'_>| {
            let mut u = user("system:anonymous");
            u.groups = vec![ALL_UNAUTHENTICATED.to_string()];
            Ok(Some(AuthResponse {
                user: u,
                audiences: Vec::new(),
            }))
        }))
    }

    #[tokio::test]
    async fn authorization_allow_serves_the_handler() {
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(std::sync::Mutex::new(None));
        let seen2 = seen.clone();
        let authz: Arc<dyn Authorizer> = Arc::new(Authz(move |a: &RequestAttributes| {
            *seen2.lock().unwrap() =
                Some((a.user.username.clone(), a.verb.clone(), a.path.clone()));
            Ok(Decision::Allow)
        }));
        let router = build_handler_chain(app(hits.clone()), Some(authz), Some(allow_authn()));
        let (status, _h, _b) = call(router, get_req("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            seen.lock().unwrap().clone().unwrap(),
            (
                "system:anonymous".to_string(),
                "get".to_string(),
                Some("/metrics".to_string())
            )
        );
    }

    // authorization.go:90-99: a denial is a 403 Status with nosniff.
    #[tokio::test]
    async fn authorization_denial_is_a_403_status() {
        let hits = Arc::new(AtomicUsize::new(0));
        let authz: Arc<dyn Authorizer> = Arc::new(Authz(|_a: &RequestAttributes| {
            Ok(Decision::Deny("no rule".into()))
        }));
        let router = build_handler_chain(app(hits.clone()), Some(authz), Some(allow_authn()));
        let (status, headers, body) = call(router, get_req("/metrics")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(headers["x-content-type-options"], "nosniff");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v["message"],
            "forbidden: User \"system:anonymous\" cannot get path \"/metrics\": no rule"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    fn get_req_accept(path: &str, accept: &str) -> Request {
        Request::builder()
            .method("GET")
            .uri(path)
            .header("accept", accept)
            .body(Body::empty())
            .unwrap()
    }

    // errors.go:36-43 (`Forbidden` -> `RespondWithError` -> `ErrorNegotiated`):
    // the 403 body follows the request's Accept header.
    #[tokio::test]
    async fn authorization_denial_is_negotiated() {
        let make = || {
            let authz: Arc<dyn Authorizer> = Arc::new(Authz(|_a: &RequestAttributes| {
                Ok(Decision::Deny("no rule".into()))
            }));
            build_handler_chain(
                app(Arc::new(AtomicUsize::new(0))),
                Some(authz),
                Some(allow_authn()),
            )
        };
        let (status, headers, body) =
            call(make(), get_req_accept("/metrics", "application/yaml")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(headers["content-type"], "application/yaml");
        assert_eq!(headers["x-content-type-options"], "nosniff");
        let v: serde_yaml::Value = serde_yaml::from_str(&body).unwrap();
        assert_eq!(v["reason"].as_str(), Some("Forbidden"));
        assert_eq!(v["code"].as_u64(), Some(403));

        let resp = make()
            .oneshot(get_req_accept(
                "/metrics",
                "application/vnd.kubernetes.protobuf",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            resp.headers()["content-type"],
            "application/vnd.kubernetes.protobuf"
        );
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..4], b"k8s\0");
    }

    // authentication.go:127-140 (`Unauthorized` -> `ErrorNegotiated`).
    #[tokio::test]
    async fn unauthorized_is_negotiated() {
        let make = || {
            let authn: Arc<dyn RequestAuthenticator> =
                Arc::new(Authn(|_r: &mut AuthRequest<'_>| Ok(None)));
            build_handler_chain(app(Arc::new(AtomicUsize::new(0))), None, Some(authn))
        };
        let (status, headers, body) =
            call(make(), get_req_accept("/metrics", "application/yaml")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(headers["content-type"], "application/yaml");
        // `Unauthorized` goes straight to `ErrorNegotiated`: no nosniff.
        assert!(!headers.contains_key("x-content-type-options"));
        let v: serde_yaml::Value = serde_yaml::from_str(&body).unwrap();
        assert_eq!(v["reason"].as_str(), Some("Unauthorized"));
        assert_eq!(v["message"].as_str(), Some("Unauthorized"));

        let resp = make()
            .oneshot(get_req_accept(
                "/metrics",
                "application/vnd.kubernetes.protobuf",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..4], b"k8s\0");

        // An unnegotiable Accept still yields the 401 as raw JSON (writers.go:335-340).
        let (status, headers, _b) = call(make(), get_req_accept("/metrics", "text/html")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(headers["content-type"], "application/json");
    }

    // authorization.go:84-89: an error is a 500 `Internal Server Error: "<uri>": <err>`.
    #[tokio::test]
    async fn authorization_error_is_an_internal_error() {
        let authz: Arc<dyn Authorizer> = Arc::new(Authz(|_a: &RequestAttributes| {
            Err(kubernetes_rs_common::error::Error::Authorization(
                "sar failed".into(),
            ))
        }));
        let router = build_handler_chain(
            app(Arc::new(AtomicUsize::new(0))),
            Some(authz),
            Some(allow_authn()),
        );
        let (status, _h, body) = call(router, get_req("/metrics?x=1")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            body.starts_with("Internal Server Error: \"/metrics?x=1\": "),
            "{body}"
        );
        assert!(body.contains("sar failed"), "{body}");
    }

    // authorization.go:61-64: a nil authorizer disables the filter.
    #[tokio::test]
    async fn no_authorizer_serves_authenticated_requests() {
        let router = build_handler_chain(
            app(Arc::new(AtomicUsize::new(0))),
            None,
            Some(allow_authn()),
        );
        let (status, _h, _b) = call(router, get_req("/metrics")).await;
        assert_eq!(status, StatusCode::OK);
    }

    // BuildHandlerChain order: authentication runs before authorization (a
    // failed authentication never consults the authorizer).
    #[tokio::test]
    async fn authentication_precedes_authorization() {
        let consulted = Arc::new(AtomicUsize::new(0));
        let c = consulted.clone();
        let authz: Arc<dyn Authorizer> = Arc::new(Authz(move |_a: &RequestAttributes| {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(Decision::Allow)
        }));
        let authn: Arc<dyn RequestAuthenticator> =
            Arc::new(Authn(|_r: &mut AuthRequest<'_>| Ok(None)));
        let router =
            build_handler_chain(app(Arc::new(AtomicUsize::new(0))), Some(authz), Some(authn));
        let (status, _h, _b) = call(router, get_req("/metrics")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(consulted.load(Ordering::SeqCst), 0);
    }

    // ---- cachecontrol.go

    #[tokio::test]
    async fn cache_control_is_set_unless_the_handler_set_it() {
        let router = build_handler_chain(app(Arc::new(AtomicUsize::new(0))), None, None);
        let (_s, headers, _b) = call(router, get_req("/metrics")).await;
        assert_eq!(headers["cache-control"], "no-cache, private");

        let custom = Router::new().route(
            "/c",
            get(|| async { ([("cache-control", "max-age=5")], "x") }),
        );
        let router = build_handler_chain(custom, None, None);
        let (_s, headers, _b) = call(router, get_req("/c")).await;
        assert_eq!(headers["cache-control"], "max-age=5");
    }

    // ---- wrap.go WithPanicRecovery

    #[tokio::test]
    async fn a_panicking_handler_is_a_500() {
        let boom = Router::new().route(
            "/p",
            get(|| async {
                if true {
                    panic!("boom");
                }
                "x"
            }),
        );
        let router = build_handler_chain(boom, None, None);
        let (status, _h, body) = call(router, get_req("/p")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            body,
            "This request caused apiserver to panic. Look in the logs for details.\n"
        );
    }

    #[test]
    fn anonymous_user_detection() {
        assert!(is_anonymous_user(&user(ANONYMOUS_USER)));
        let mut u = user("x");
        u.groups = vec![ALL_UNAUTHENTICATED.into()];
        assert!(is_anonymous_user(&u));
        u.groups = vec![ALL_AUTHENTICATED.into()];
        assert!(!is_anonymous_user(&u));
    }

    #[tokio::test]
    async fn failed_authn_audit_hook_decorates_the_401() {
        use kubernetes_rs_middleware::secure_serving::filters::{
            audit_failed_authentication, install_failed_authentication_audit,
        };
        fn hook<'a>(
            _: &'a Method,
            _: &'a axum::http::Uri,
            _: &'a axum::http::HeaderMap,
            peer: bool,
            _: Option<&'a kubernetes_rs_common::types::Status>,
            mut r: Response,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Response> + Send + 'a>> {
            Box::pin(async move {
                r.headers_mut().insert(
                    "x-audited",
                    if peer { "peer" } else { "none" }.parse().unwrap(),
                );
                r
            })
        }
        let status: kubernetes_rs_common::types::Status = serde_json::from_value(
            kubernetes_rs_middleware::secure_serving::filters::unauthorized_status(),
        )
        .unwrap();
        let uri: axum::http::Uri = "/x".parse().unwrap();
        let h = axum::http::HeaderMap::new();
        let plain = || {
            let mut r = Response::new(Body::empty());
            *r.status_mut() = StatusCode::UNAUTHORIZED;
            r
        };
        // No audit installed: the 401 is untouched (authn_audit.go:34-36).
        let r = audit_failed_authentication(&Method::GET, &uri, &h, false, Some(&status), plain())
            .await;
        assert!(!r.headers().contains_key("x-audited"));
        install_failed_authentication_audit(hook);
        let r =
            audit_failed_authentication(&Method::GET, &uri, &h, true, Some(&status), plain()).await;
        assert_eq!(r.headers()["x-audited"], "peer");
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    }

    // goaway.go: HTTP/2 requests the decider approves are marked for GOAWAY;
    // HTTP/1.1 requests and declined requests are not.
    #[tokio::test]
    async fn probabilistic_goaway_marks_only_approved_http2() {
        let app = |roll: f64| {
            with_goaway_decider(
                Router::new().route("/x", get(|| async { "ok" })),
                Arc::new(ProbabilisticGoawayDecider::with_source(0.5, move || roll)),
            )
        };
        let req = |v: Version| {
            let mut r = Request::builder().uri("/x").body(Body::empty()).unwrap();
            *r.version_mut() = v;
            r
        };
        let r = app(0.1).oneshot(req(Version::HTTP_2)).await.unwrap();
        assert!(r.extensions().get::<CloseConnection>().is_some());
        let r = app(0.9).oneshot(req(Version::HTTP_2)).await.unwrap();
        assert!(r.extensions().get::<CloseConnection>().is_none());
        let r = app(0.1).oneshot(req(Version::HTTP_11)).await.unwrap();
        assert!(r.extensions().get::<CloseConnection>().is_none());
    }
}
