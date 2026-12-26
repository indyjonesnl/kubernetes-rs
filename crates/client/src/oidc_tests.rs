//! `oidc_test.go`, plus the refresh flow against a loopback provider.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn jwt(payload: &str) -> String {
    let e = |s: &str| URL_SAFE_NO_PAD.encode(s);
    format!("{}.{}.{}", e("{}"), e(payload), e("blah"))
}

/// `TestJSONTime`.
#[test]
fn integer_and_float_times_parse() {
    for data in ["1493851263", "1.493851263e9"] {
        let v = serde_json::from_str(data).unwrap();
        assert_eq!(json_time(&v), Some(1_493_851_263));
    }
}

/// `TestExpired`.
#[test]
fn expiry_is_read_from_the_exp_claim() {
    let now = 1_700_000_000;
    let at = |exp: i64| jwt(&format!("{{\"exp\":{exp}}}"));
    assert_eq!(id_token_is_fresh(now, &at(now + 3600)), Ok(true));
    assert_eq!(id_token_is_fresh(now, &at(now - 3600)), Ok(false));
    // `expiryDelta`.
    assert_eq!(id_token_is_fresh(now, &at(now + 10)), Ok(false));
    assert!(id_token_is_fresh(now, &jwt("{\"exp\":\"foobar\"}")).is_err());
    assert_eq!(
        id_token_is_fresh(now, "notanidtoken"),
        Err("ID Token is not a valid JWT".to_string())
    );
}

struct Recorder(Arc<Mutex<Vec<HashMap<String, String>>>>);

impl ConfigPersister for Recorder {
    fn persist(&self, config: &HashMap<String, String>) -> Result<(), String> {
        self.0.lock().unwrap().push(config.clone());
        Ok(())
    }
}

fn config(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// `TestClientCache`: one provider per (cluster, issuer, client id).
#[test]
fn providers_are_shared_per_cluster_issuer_and_client() {
    let new = |cluster: &str| {
        new_oidc_auth_provider(
            cluster,
            config(&[
                ("idp-issuer-url", "https://cache.invalid"),
                ("client-id", "id"),
            ]),
            Box::new(Recorder(Default::default())),
        )
        .unwrap()
    };
    assert!(Arc::ptr_eq(&new("cluster1"), &new("cluster1")));
    assert!(!Arc::ptr_eq(&new("cluster1"), &new("cluster2")));
}

#[test]
fn issuer_and_client_id_are_required() {
    for (cfg, want) in [
        (config(&[]), "Must provide idp-issuer-url"),
        (
            config(&[("idp-issuer-url", "https://x.invalid")]),
            "Must provide client-id",
        ),
    ] {
        let got = new_oidc_auth_provider("c", cfg, Box::new(Recorder(Default::default())));
        assert_eq!(got.err().as_deref(), Some(want));
    }
}

/// A provider that serves discovery, refuses the Basic header and answers the
/// refresh grant sent in the body.
async fn identity_provider(id_token: String, requests: Arc<Mutex<Vec<String>>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let issuer = base.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = stream.read(&mut buf).await.unwrap();
                request.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&request);
                let Some((head, body)) = text.split_once("\r\n\r\n") else {
                    continue;
                };
                let length = head
                    .lines()
                    .filter_map(|l| l.split_once(':'))
                    .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, v)| v.trim().parse::<usize>().unwrap());
                if body.len() >= length || n == 0 {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&request).into_owned();
            let (status, body) = if text.starts_with("GET /.well-known/openid-configuration ") {
                ("200 OK", format!("{{\"token_endpoint\":\"{base}/token\"}}"))
            } else if text.to_lowercase().contains("authorization: basic") {
                (
                    "401 Unauthorized",
                    "{\"error\":\"invalid_client\"}".to_string(),
                )
            } else {
                (
                    "200 OK",
                    format!(
                        "{{\"access_token\":\"a\",\"refresh_token\":\"r2\",\"id_token\":\"{id_token}\"}}"
                    ),
                )
            };
            requests.lock().unwrap().push(text);
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    issuer
}

#[tokio::test]
async fn an_expired_id_token_is_refreshed_and_persisted() {
    let fresh = jwt(&format!("{{\"exp\":{}}}", unix_now() + 3600));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let issuer = identity_provider(fresh.clone(), Arc::clone(&requests)).await;
    let persisted = Arc::new(Mutex::new(Vec::new()));
    let provider = new_oidc_auth_provider(
        "refresh",
        config(&[
            ("idp-issuer-url", &format!("{issuer}/")),
            ("client-id", "kube ctl"),
            ("client-secret", "s"),
            ("id-token", &jwt("{\"exp\":1}")),
            ("refresh-token", "r1"),
        ]),
        Box::new(Recorder(Arc::clone(&persisted))),
    )
    .unwrap();

    assert_eq!(provider.id_token().await, Ok(fresh.clone()));
    // The new token is cached: no further requests.
    assert_eq!(provider.id_token().await, Ok(fresh.clone()));

    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert!(requests[2].contains("grant_type=refresh_token&refresh_token=r1"));
    assert!(requests[2].contains("client_id=kube+ctl&client_secret=s"));
    let persisted = persisted.lock().unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0]["id-token"], fresh);
    assert_eq!(persisted[0]["refresh-token"], "r2");
    assert_eq!(persisted[0]["client-secret"], "s");
}

#[tokio::test]
async fn an_expired_token_without_refresh_token_is_an_error() {
    let provider = new_oidc_auth_provider(
        "no-refresh",
        config(&[
            ("idp-issuer-url", "https://x.invalid"),
            ("client-id", "id"),
            ("id-token", &jwt("{\"exp\":1}")),
        ]),
        Box::new(Recorder(Default::default())),
    )
    .unwrap();
    assert_eq!(
        provider.id_token().await,
        Err("No valid id-token, and cannot refresh without refresh-token".to_string())
    );
}

/// `jsonTime.UnmarshalJSON` is called for `null` too and fails; only an
/// absent claim is the zero time.
#[test]
fn a_null_exp_claim_is_an_error() {
    assert_eq!(id_token_is_fresh(1, &jwt("{}")), Ok(false));
    assert!(id_token_is_fresh(1, &jwt("{\"exp\":null}")).is_err());
}

/// One response to one request.
async fn answer_once(content_type: &'static str, body: String) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/token", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf).await.unwrap();
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        // The client stops reading at its limit, so a failed write is fine.
        let _ = stream.write_all(head.as_bytes()).await;
        let _ = stream.write_all(body.as_bytes()).await;
    });
    url
}

async fn round_trip(content_type: &'static str, body: String) -> Result<TokenResponse, String> {
    let url = answer_once(content_type, body).await;
    token_round_trip(reqwest::Client::new().post(url)).await
}

/// `io.LimitReader(r.Body, 1<<20)`: the rest of a longer body is not read.
#[tokio::test]
async fn a_token_response_is_read_up_to_one_mebibyte() {
    let body = format!(
        "{{\"access_token\":\"a\",\"pad\":\"{}\"}}",
        "x".repeat(1 << 20)
    );
    let got = round_trip("application/json", body).await;
    let error = got.err().expect("a truncated body does not parse");
    assert!(error.starts_with("oauth2: cannot parse json:"), "{error}");
}

/// `url.ParseQuery` rejects bad escapes and semicolons.
#[tokio::test]
async fn a_malformed_form_response_is_an_error() {
    let form = "application/x-www-form-urlencoded";
    assert!(round_trip(form, "access_token=a%20b&id_token=i".into())
        .await
        .is_ok());
    for body in [
        "access_token=a&x=%zz",
        "access_token=a&x=%2",
        "access_token=a;x=1",
    ] {
        let got = round_trip(form, body.into()).await;
        let error = got.err().expect(body);
        assert!(
            error.starts_with("oauth2: cannot parse response:"),
            "{error}"
        );
    }
}
