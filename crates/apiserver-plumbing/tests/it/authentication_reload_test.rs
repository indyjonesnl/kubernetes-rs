//! `--authentication-config` reload
//! (pkg/kubeapiserver/options/authentication.go:754-830,
//! pkg/kubeapiserver/authenticator/config.go:300-370).

use std::time::Duration;

use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use kubernetes_rs_apiserver_plumbing::authentication_config::load_from_data;
use kubernetes_rs_apiserver_plumbing::authentication_config_metrics::automatic_reloads;
use kubernetes_rs_apiserver_plumbing::authentication_reload::AuthenticationConfigReloader;
use kubernetes_rs_common::sa_keys::signing_key_from_pem;
use kubernetes_rs_common::tls::TlsConfig;
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A token of an issuer nothing listens on: it is verified, and fails, only
/// while an authenticator for that issuer is in place.
const ISSUER: &str = "https://127.0.0.1:1";

fn pem() -> Vec<u8> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../common/tests/fixtures/sa");
    std::fs::read(format!("{dir}/rsa-pkcs1.key")).unwrap()
}

fn token_of(issuer: &str) -> String {
    let key = EncodingKey::from_rsa_pem(&pem()).unwrap();
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some("k".to_string());
    let claims = json!({"iss": issuer, "aud": "c", "sub": "u", "exp": 4_000_000_000u64});
    encode(&header, &claims, &key).unwrap()
}

fn token() -> String {
    token_of(ISSUER)
}

const HEADER: &str = "apiVersion: apiserver.config.k8s.io/v1\nkind: AuthenticationConfiguration\n";

fn with_issuer(url: &str) -> String {
    format!(
        "{HEADER}jwt:\n- issuer:\n    url: {url}\n    audiences: [c]\n  claimMappings:\n    username:\n      claim: sub\n      prefix: \"\"\n"
    )
}

fn reloader(dir: &tempfile::TempDir, data: &str, id: &str) -> AuthenticationConfigReloader {
    let path = dir.path().join("authn.yaml");
    std::fs::write(&path, data).unwrap();
    AuthenticationConfigReloader::new(
        path.to_str().unwrap().to_string(),
        id.to_string(),
        &load_from_data(data.as_bytes()).unwrap(),
        data.to_string(),
        vec![],
        None,
    )
    .unwrap()
    .with_update_timeout(Duration::from_millis(500), Duration::from_millis(400))
}

/// A valid change replaces the authenticators; an unchanged file does nothing.
#[tokio::test]
async fn a_changed_file_replaces_the_jwt_authenticators() {
    let dir = tempfile::tempdir().unwrap();
    let mut r = reloader(&dir, &with_issuer(ISSUER), "swap");
    let auth = r.authenticator();
    auth.authenticate_token(&token()).await.unwrap_err();

    r.check_file().await;
    assert_eq!(automatic_reloads("success", "swap"), 0);

    std::fs::write(dir.path().join("authn.yaml"), HEADER).unwrap();
    r.check_file().await;
    assert_eq!(automatic_reloads("success", "swap"), 1);
    assert!(matches!(auth.authenticate_token(&token()).await, Ok(None)));
}

/// Authenticators that do not become healthy do not replace the old ones, and
/// the content is tried again.
#[tokio::test]
async fn an_unhealthy_configuration_is_not_applied_and_is_retried() {
    let dir = tempfile::tempdir().unwrap();
    let mut r = reloader(&dir, HEADER, "unhealthy");
    let auth = r.authenticator();
    std::fs::write(dir.path().join("authn.yaml"), with_issuer(ISSUER)).unwrap();
    for failures in 1..=2 {
        let started = std::time::Instant::now();
        r.check_file().await;
        // The whole update timeout is waited out (config.go:321).
        assert!(started.elapsed() >= Duration::from_millis(500));
        assert_eq!(automatic_reloads("failure", "unhealthy"), failures);
    }
    assert!(matches!(auth.authenticate_token(&token()).await, Ok(None)));
}

/// Invalid content and a changed `anonymous` section are refused once.
#[tokio::test]
async fn an_invalid_configuration_is_refused_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut r = reloader(&dir, &with_issuer(ISSUER), "invalid");
    let auth = r.authenticator();
    let anonymous = format!("{HEADER}anonymous:\n  enabled: false\n");
    for (failures, data) in [(1, "kind: Nonsense".to_string()), (2, anonymous)] {
        std::fs::write(dir.path().join("authn.yaml"), data).unwrap();
        r.check_file().await;
        r.check_file().await;
        assert_eq!(automatic_reloads("failure", "invalid"), failures);
    }
    auth.authenticate_token(&token()).await.unwrap_err();
}

/// An issuer serving its discovery document and keys over TLS, and its CA.
async fn issuer() -> (String, String) {
    let tls = TlsConfig::generate_self_signed_with("idp", vec!["127.0.0.1".into()], false).unwrap();
    let ca = tls.cert_pem.clone().unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(tls.into_server_config().unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let discovery = json!({"issuer": url, "jwks_uri": format!("{url}/keys")}).to_string();
    let mut jwk = serde_json::to_value(signing_key_from_pem(&pem()).unwrap().public.jwk).unwrap();
    jwk["kid"] = json!("k");
    let keys = json!({"keys": [jwk]}).to_string();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let (acceptor, discovery, keys) = (acceptor.clone(), discovery.clone(), keys.clone());
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(sock).await else {
                    return;
                };
                let mut buf = vec![0u8; 4096];
                let n = tls.read(&mut buf).await.unwrap_or(0);
                let body = if buf[..n].starts_with(b"GET /keys ") {
                    keys
                } else {
                    discovery
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tls.write_all(response.as_bytes()).await;
                let _ = tls.shutdown().await;
            });
        }
    });
    (url, ca)
}

/// A new issuer is applied once it is healthy, and its tokens authenticate.
#[tokio::test]
async fn a_reachable_new_issuer_is_applied() {
    let dir = tempfile::tempdir().unwrap();
    let mut r = reloader(&dir, HEADER, "reachable")
        .with_update_timeout(Duration::from_secs(20), Duration::from_millis(100));
    let auth = r.authenticator();
    let (url, ca) = issuer().await;
    let ca = ca.replace('\n', "\n      ");
    let config = with_issuer(&url).replace(
        "    audiences",
        &format!("    certificateAuthority: |\n      {ca}\n    audiences"),
    );
    std::fs::write(dir.path().join("authn.yaml"), config).unwrap();
    r.check_file().await;
    assert_eq!(automatic_reloads("success", "reachable"), 1);
    let got = auth.authenticate_token(&token_of(&url)).await;
    assert!(matches!(got, Ok(Some(_))), "{:?}", got.err());
}

/// The reload tasks end with the server (authentication.go:763, `ctx`).
#[tokio::test]
async fn the_reload_stops_with_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let handle = reloader(&dir, HEADER, "stop").spawn(async move {
        let _ = stopped.await;
    });
    tokio::task::yield_now().await;
    assert!(!handle.is_finished());
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the reload kept running")
        .unwrap();
}

/// The `jwks_fetch_*` series of the apiserver `id`.
fn jwks_series(id: &str) -> usize {
    use sha2::Digest;
    let label = format!(
        "apiserver_id_hash=\"sha256:{:x}\"",
        sha2::Sha256::digest(id.as_bytes())
    );
    prometheus::TextEncoder::new()
        .encode_to_string(&prometheus::default_registry().gather())
        .unwrap()
        .lines()
        .filter(|l| l.starts_with("apiserver_authentication_jwt_authenticator_jwks_fetch_"))
        .filter(|l| l.contains(&label))
        .count()
}

/// The metrics of an issuer a reload removed are deleted once the replaced
/// authenticator has been retired (config.go:344-364).
#[tokio::test]
async fn a_removed_issuer_loses_its_jwks_metrics() {
    let (url, ca) = issuer().await;
    let ca = ca.replace('\n', "\n      ");
    let config = with_issuer(&url).replace(
        "    audiences",
        &format!("    certificateAuthority: |\n      {ca}\n    audiences"),
    );
    let dir = tempfile::tempdir().unwrap();
    let mut r = reloader(&dir, &config, "removed")
        .with_retirement_delays(Duration::from_millis(10), Duration::from_millis(10));
    r.authenticator()
        .authenticate_token(&token_of(&url))
        .await
        .unwrap();
    assert_eq!(jwks_series("removed"), 2);

    std::fs::write(dir.path().join("authn.yaml"), HEADER).unwrap();
    r.check_file().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while jwks_series("removed") != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
