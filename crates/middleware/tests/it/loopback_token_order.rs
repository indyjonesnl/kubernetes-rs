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
