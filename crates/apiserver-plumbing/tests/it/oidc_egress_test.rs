//! `issuer.egressSelectorType`: every request to the issuer is dialed through
//! the selected egress dialer (`plugin/pkg/authenticator/token/oidc/oidc.go`
//! :312-346 and `egressLookupForType` :473-487).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::response::Redirect;
use axum::routing::get;
use axum::{Json, Router};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use kubernetes_rs_apiserver_core::egress_selector::{
    Conn, Dialer, DialerCreator, EgressSelector, EgressType, MetricsOptions, Proxier,
    ProxyServerConnector,
};
use kubernetes_rs_apiserver_plumbing::oidc_authenticator::{
    egress_dialer, OidcAuthenticator, OidcOptions,
};
use kubernetes_rs_common::sa_keys::signing_key_from_pem;
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use serde_json::{json, Value};

/// A name only the proxy can reach.
const ISSUER: &str = "http://idp.invalid";

/// Connects every proxied dial to `backend`, recording the requested address.
#[derive(Clone)]
struct Tunnel {
    backend: SocketAddr,
    dialed: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl ProxyServerConnector for Tunnel {
    async fn connect(&self) -> Result<Box<dyn Proxier>, String> {
        Ok(Box::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl Proxier for Tunnel {
    async fn proxy(&self, addr: &str) -> Result<Conn, String> {
        self.dialed.lock().unwrap().push(addr.to_string());
        let conn = tokio::net::TcpStream::connect(self.backend)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Box::new(conn))
    }
}

fn pem() -> Vec<u8> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../common/tests/fixtures/sa");
    std::fs::read(format!("{dir}/rsa-pkcs1.key")).unwrap()
}

async fn keys(State(()): State<()>) -> Json<Value> {
    let mut jwk = serde_json::to_value(signing_key_from_pem(&pem()).unwrap().public.jwk).unwrap();
    jwk["kid"] = json!("k");
    Json(json!({"keys": [jwk]}))
}

/// The provider, whose keys sit behind a redirect (`http.Client` follows it).
async fn provider() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(|| async {
                Json(json!({"issuer": ISSUER, "jwks_uri": format!("{ISSUER}/moved")}))
            }),
        )
        .route("/moved", get(|| async { Redirect::temporary("/keys") }))
        .route("/keys", get(keys))
        .with_state(());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

fn token() -> String {
    let mut h = Header::new(Algorithm::RS256);
    h.kid = Some("k".to_string());
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    let key = EncodingKey::from_rsa_pem(&pem()).unwrap();
    let claims = json!({"iss": ISSUER, "aud": "c", "sub": "u", "exp": exp});
    encode(&h, &claims, &key).unwrap()
}

#[tokio::test]
async fn discovery_and_keys_are_fetched_through_the_egress_dialer() {
    let tunnel = Tunnel {
        backend: provider().await,
        dialed: Default::default(),
    };
    let dialer = Dialer::Proxy(Arc::new(DialerCreator {
        connector: Some(Arc::new(tunnel.clone())),
        direct: false,
        options: MetricsOptions::default(),
    }));
    let algs = ["RS256".to_string()];
    let opts = OidcOptions::from_flags(ISSUER, "c", "sub", "-", "", "", "", &algs, &[]).unwrap();
    let authenticator = OidcAuthenticator::from_options_with_dialer(opts, Some(dialer)).unwrap();
    let got = authenticator
        .authenticate_token(&token())
        .await
        .map(|r| r.map(|r| r.user.username));
    assert_eq!(got, Ok(Some("u".to_string())));
    let dialed = tunnel.dialed.lock().unwrap().clone();
    assert!(!dialed.is_empty());
    assert!(dialed.iter().all(|a| a == "idp.invalid:80"), "{dialed:?}");
}

/// `TestToken`'s `valid egress type with no egress config` cases
/// (oidc_test.go:3667-3772).
#[test]
fn egress_selector_type_needs_a_matching_selection() {
    assert!(matches!(egress_dialer("", None), Ok(None)));
    assert_eq!(
        egress_dialer("controlplane", None).err().as_deref(),
        Some(r#"oidc: egress lookup required with egress selector type "controlplane""#)
    );
    let only_cluster =
        EgressSelector::with_map(HashMap::from([(EgressType::Cluster, Dialer::Direct)]));
    assert_eq!(
        egress_dialer("controlplane", Some(&only_cluster))
            .err()
            .as_deref(),
        Some(r#"oidc: egress lookup for "controlplane" is not configured"#)
    );
    assert!(matches!(
        egress_dialer("cluster", Some(&only_cluster)),
        Ok(Some(Dialer::Direct))
    ));
    assert_eq!(
        egress_dialer("etcd", Some(&only_cluster)).err().as_deref(),
        Some(r#"oidc: unknown egress selector type "etcd""#)
    );
}
