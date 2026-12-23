//! `AuthorizeClientBearerToken` (apiserver/pkg/server/config.go:1173-1197)
//! puts the loopback token authenticator in front of the whole union, so it
//! wins over the static token file.

use kubernetes_rs_middleware::tokenfile::TokenFileAuthenticator;
use kubernetes_rs_middleware::{
    authenticate_static_token, set_loopback_token, set_token_file_authenticator,
};
use std::sync::Arc;

#[test]
fn the_loopback_token_precedes_the_token_file() {
    set_token_file_authenticator(Arc::new(
        TokenFileAuthenticator::from_csv("both,alice,uid-a\n", "f").unwrap(),
    ));
    set_loopback_token("both".to_string());
    let (user, _) = authenticate_static_token("both", &[], &[]).expect("authenticated");
    assert_eq!(user.username, "system:apiserver");
}

/// Through the real filter, the loopback token authenticates as
/// `system:apiserver` in `system:masters`.
#[tokio::test]
async fn the_filter_accepts_the_loopback_token() {
    use axum::{body::Body, http::Request, middleware::from_fn, routing::get, Extension, Router};
    use kubernetes_rs_common::authz::{AlwaysAllowAuthorizer, Authorizer};
    use tower::ServiceExt;

    set_loopback_token("both".to_string());
    let authorizer: Arc<dyn Authorizer> = Arc::new(AlwaysAllowAuthorizer);
    let app = Router::new()
        .route(
            "/api",
            get(
                |Extension(ctx): Extension<kubernetes_rs_middleware::AuthContext>| async move {
                    format!("{} {}", ctx.user.username, ctx.user.groups.join(","))
                },
            ),
        )
        .layer(from_fn(kubernetes_rs_middleware::auth_middleware))
        .layer(Extension(Arc::new(
            kubernetes_rs_common::auth::TokenManager::new(b"secret"),
        )))
        .layer(Extension(Arc::new(
            kubernetes_rs_storage::StorageBackend::new_memory(),
        )))
        .layer(Extension(authorizer))
        .layer(Extension(Arc::new(
            kubernetes_rs_middleware::token_union::TokenUnionCache::default(),
        )));
    let req = Request::builder()
        .uri("/api")
        .header("authorization", "Bearer both")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(req).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&body),
        "system:apiserver system:masters,system:authenticated"
    );
}
