//! JWKS fetch metrics of the JWT authenticator
//! (`plugin/pkg/authenticator/token/oidc/metrics.go` and `metrics_test.go`,
//! `pkg/kubeapiserver/authenticator/config.go:344-364`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use kubernetes_rs_apiserver_plumbing::oidc_authenticator::{OidcAuthenticator, OidcOptions};
use kubernetes_rs_apiserver_plumbing::oidc_metrics::delete_jwks_fetch_metrics;
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// An issuer whose first key set fetch succeeds and whose later ones fail.
async fn issuer() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let base = url.clone();
    let fetches = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 2048];
            let n = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..n]).into_owned();
            let (status, body) = if request.starts_with("GET /keys") {
                if fetches.fetch_add(1, Ordering::SeqCst) == 0 {
                    ("200 OK", r#"{"keys":[]}"#.to_string())
                } else {
                    ("500 Internal Server Error", String::new())
                }
            } else {
                let doc = format!(r#"{{"issuer":"{base}","jwks_uri":"{base}/keys"}}"#);
                ("200 OK", doc)
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    url
}

fn hash(data: &str) -> String {
    use sha2::Digest;
    format!("sha256:{:x}", sha2::Sha256::digest(data.as_bytes()))
}

fn series_of(issuer: &str) -> Vec<String> {
    let text = prometheus::TextEncoder::new()
        .encode_to_string(&prometheus::default_registry().gather())
        .unwrap();
    let issuer = format!("jwt_issuer_hash=\"{}\"", hash(issuer));
    text.lines()
        .filter(|l| l.starts_with("apiserver_authentication_jwt_authenticator_"))
        .filter(|l| l.contains(&issuer))
        .map(str::to_string)
        .collect()
}

fn token_of(issuer: &str) -> String {
    use base64::Engine;
    let b64 = |v: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v);
    format!(
        "{}.{}.{}",
        b64(r#"{"alg":"RS256","kid":"k"}"#),
        b64(&format!(
            r#"{{"iss":"{issuer}","aud":"c","sub":"u","exp":4000000000}}"#
        )),
        b64("signature")
    )
}

/// An issuer whose key set URL redirects to the keys.
async fn redirecting_issuer() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let base = url.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 2048];
            let n = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..n]).into_owned();
            let (status, body) = if request.starts_with("GET /keys ") {
                ("302 Found\r\nlocation: /moved", String::new())
            } else if request.starts_with("GET /moved ") {
                ("200 OK", r#"{"keys":[]}"#.to_string())
            } else {
                let doc = format!(r#"{{"issuer":"{base}","jwks_uri":"{base}/keys"}}"#);
                ("200 OK", doc)
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    url
}

/// The redirect is the answer to the key set URL: a failure, although the keys
/// are then read.
#[tokio::test]
async fn a_redirected_key_set_fetch_is_a_failure() {
    let issuer = redirecting_issuer().await;
    let options =
        OidcOptions::from_flags(&issuer, "c", "sub", "-", "", "", "", &["RS256".into()], &[])
            .unwrap();
    OidcAuthenticator::from_options(options)
        .unwrap()
        .authenticate_token(&token_of(&issuer))
        .await
        .unwrap_err();
    let series = series_of(&issuer);
    let fetches: Vec<&String> = series
        .iter()
        .filter(|l| l.contains("_jwks_fetch_"))
        .collect();
    assert_eq!(fetches.len(), 1, "{series:?}");
    assert!(fetches[0].contains("result=\"failure\""), "{series:?}");
}

#[tokio::test]
async fn fetches_and_latency_are_recorded_and_deleted() {
    let issuer = issuer().await;
    let mut options =
        OidcOptions::from_flags(&issuer, "c", "sub", "-", "", "", "", &["RS256".into()], &[])
            .unwrap();
    options.api_server_id = "testAPIServerID".into();
    let authenticator = OidcAuthenticator::from_options(options).unwrap();
    let has = |start: &str, label: &str| {
        series_of(&issuer)
            .iter()
            .any(|l| l.starts_with(start) && l.contains(label))
    };
    let timestamp = "apiserver_authentication_jwt_authenticator_jwks_fetch_last_timestamp_seconds{";
    let info = "apiserver_authentication_jwt_authenticator_jwks_fetch_last_key_set_info{";
    let id = format!("apiserver_id_hash=\"{}\"", hash("testAPIServerID"));

    // The empty key set does not verify the token.
    authenticator
        .authenticate_token(&token_of(&issuer))
        .await
        .unwrap_err();
    assert!(
        has(timestamp, "result=\"success\""),
        "{:?}",
        series_of(&issuer)
    );
    assert!(!has(timestamp, "result=\"failure\""));
    assert!(has(info, &format!("hash=\"{}\"", hash(r#"{"keys":[]}"#))));
    assert!(has(info, &id));
    assert!(has(
        "apiserver_authentication_jwt_authenticator_latency_seconds_count{",
        "result=\"failure\""
    ));

    // The keys carry no cache headers, so the next token fetches again.
    authenticator
        .authenticate_token(&token_of(&issuer))
        .await
        .unwrap_err();
    assert!(has(timestamp, "result=\"failure\""));

    delete_jwks_fetch_metrics(&issuer, "testAPIServerID");
    assert!(!has(timestamp, ""), "{:?}", series_of(&issuer));
    assert!(!has(info, ""));

    // A retired authenticator records nothing.
    authenticator.retire();
    authenticator
        .authenticate_token(&token_of(&issuer))
        .await
        .unwrap_err();
    assert!(!has(timestamp, ""), "{:?}", series_of(&issuer));
}
