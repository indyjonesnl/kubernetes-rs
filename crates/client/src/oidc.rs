//! The `oidc` auth provider: send the cached `id-token`, refreshing it with
//! `refresh-token` when it has expired.
//!
//! Port of `staging/src/k8s.io/client-go/plugin/pkg/client/auth/oidc/oidc.go`.
//! The refresh request is `golang.org/x/oauth2`'s `RetrieveToken`
//! (`internal/token.go`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;

const CFG_ISSUER_URL: &str = "idp-issuer-url";
const CFG_CLIENT_ID: &str = "client-id";
const CFG_CLIENT_SECRET: &str = "client-secret";
const CFG_CERTIFICATE_AUTHORITY: &str = "idp-certificate-authority";
const CFG_CERTIFICATE_AUTHORITY_DATA: &str = "idp-certificate-authority-data";
const CFG_ID_TOKEN: &str = "id-token";
const CFG_REFRESH_TOKEN: &str = "refresh-token";

/// `expiryDelta` (oidc.go:59): a token is treated as expired this early.
const EXPIRY_DELTA_SECS: i64 = 10;

/// `restclient.AuthProviderConfigPersister` (rest/plugin.go:35).
pub trait ConfigPersister: Send + Sync {
    fn persist(&self, config: &HashMap<String, String>) -> Result<(), String>;
}

/// `oidcAuthProvider` (oidc.go:163).
pub struct OidcAuthProvider {
    http: reqwest::Client,
    persister: Box<dyn ConfigPersister>,
    /// Guards the config, so concurrent requests refresh once (oidc.go:170-176).
    cfg: tokio::sync::Mutex<HashMap<String, String>>,
}

/// `cacheKey` (oidc.go:81): cluster address, issuer URL, client ID.
type CacheKey = (String, String, String);

/// `clientCache` (oidc.go:71-112).
#[derive(Default)]
struct ClientCache(Mutex<HashMap<CacheKey, Arc<OidcAuthProvider>>>);

impl ClientCache {
    fn get(&self, key: &CacheKey) -> Option<Arc<OidcAuthProvider>> {
        self.0.lock().expect("oidc cache").get(key).cloned()
    }

    /// The first provider set for a key wins.
    fn set(&self, key: CacheKey, client: Arc<OidcAuthProvider>) -> Arc<OidcAuthProvider> {
        Arc::clone(
            self.0
                .lock()
                .expect("oidc cache")
                .entry(key)
                .or_insert(client),
        )
    }
}

fn cache() -> &'static ClientCache {
    static CACHE: OnceLock<ClientCache> = OnceLock::new();
    CACHE.get_or_init(ClientCache::default)
}

/// `newOIDCAuthProvider` (oidc.go:114-161).
pub fn new_oidc_auth_provider(
    cluster_address: &str,
    cfg: HashMap<String, String>,
    persister: Box<dyn ConfigPersister>,
) -> Result<Arc<OidcAuthProvider>, String> {
    let get = |k: &str| cfg.get(k).map(String::as_str).unwrap_or_default();
    let issuer = get(CFG_ISSUER_URL);
    if issuer.is_empty() {
        return Err(format!("Must provide {CFG_ISSUER_URL}"));
    }
    let client_id = get(CFG_CLIENT_ID);
    if client_id.is_empty() {
        return Err(format!("Must provide {CFG_CLIENT_ID}"));
    }
    let key = (
        cluster_address.to_string(),
        issuer.to_string(),
        client_id.to_string(),
    );
    if let Some(provider) = cache().get(&key) {
        return Ok(provider);
    }
    let http = idp_client(
        get(CFG_CERTIFICATE_AUTHORITY_DATA),
        get(CFG_CERTIFICATE_AUTHORITY),
    )?;
    let provider = Arc::new(OidcAuthProvider {
        http,
        persister,
        cfg: tokio::sync::Mutex::new(cfg),
    });
    Ok(cache().set(key, provider))
}

/// `restclient.TransportFor` of the IdP's CA (oidc.go:141-152): `-data` wins
/// over the file (`dataFromSliceOrFile`), neither means the default roots.
fn idp_client(data: &str, file: &str) -> Result<reqwest::Client, String> {
    let ca = if !data.is_empty() {
        Some(STANDARD.decode(data).map_err(|e| e.to_string())?)
    } else if !file.is_empty() {
        Some(std::fs::read(file).map_err(|e| format!("open {file}: {e}"))?)
    } else {
        None
    };
    let mut builder = reqwest::Client::builder().use_rustls_tls();
    if let Some(pem) = ca {
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .ok()
            .filter(|c| !c.is_empty())
            .ok_or("unable to load root certificates: no PEM certificate found")?;
        builder = builder.tls_built_in_root_certs(false);
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder.build().map_err(|e| format!("{e:#}"))
}

impl OidcAuthProvider {
    /// `idToken` (oidc.go:221-288).
    pub async fn id_token(&self) -> Result<String, String> {
        let mut cfg = self.cfg.lock().await;
        if let Some(token) = cfg.get(CFG_ID_TOKEN).filter(|t| !t.is_empty()) {
            if id_token_is_fresh(unix_now(), token)? {
                return Ok(token.clone());
            }
        }
        let get = |k: &str| cfg.get(k).cloned().unwrap_or_default();
        let refresh_token = get(CFG_REFRESH_TOKEN);
        if refresh_token.is_empty() {
            return Err("No valid id-token, and cannot refresh without refresh-token".to_string());
        }
        let token_url = token_endpoint(&self.http, &get(CFG_ISSUER_URL)).await?;
        let response = self
            .refresh(
                &token_url,
                &get(CFG_CLIENT_ID),
                &get(CFG_CLIENT_SECRET),
                &refresh_token,
            )
            .await
            .map_err(|e| format!("failed to refresh token: {e}"))?;
        let Some(id_token) = response.id_token else {
            return Err("token response did not contain an id_token, either the scope \"openid\" wasn't requested upon login, or the provider doesn't support id_tokens as part of the refresh response".to_string());
        };
        let mut new = cfg.clone();
        if !response.refresh_token.is_empty() && response.refresh_token != refresh_token {
            new.insert(CFG_REFRESH_TOKEN.to_string(), response.refresh_token);
        }
        new.insert(CFG_ID_TOKEN.to_string(), id_token.clone());
        // Persist, and only then update the in-memory config.
        self.persister
            .persist(&new)
            .map_err(|e| format!("could not persist new tokens: {e}"))?;
        *cfg = new;
        Ok(id_token)
    }

    /// `RetrieveToken` with `AuthStyleUnknown` (oauth2 internal/token.go):
    /// try the Basic header, then the body parameters, and remember which the
    /// endpoint took.
    async fn refresh(
        &self,
        token_url: &str,
        client_id: &str,
        client_secret: &str,
        refresh_token: &str,
    ) -> Result<TokenResponse, String> {
        static IN_PARAMS: OnceLock<Mutex<HashMap<(String, String), bool>>> = OnceLock::new();
        let styles = IN_PARAMS.get_or_init(Default::default);
        let key = (token_url.to_string(), client_id.to_string());
        let known = styles.lock().expect("auth style cache").get(&key).copied();
        let send = |in_params: bool| {
            let mut form = vec![
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
            ];
            let mut request = self.http.post(token_url);
            if in_params {
                form.push(("client_id", client_id));
                if !client_secret.is_empty() {
                    form.push(("client_secret", client_secret));
                }
            } else {
                request =
                    request.basic_auth(query_escape(client_id), Some(query_escape(client_secret)));
            }
            token_round_trip(request.form(&form))
        };
        let mut in_params = known.unwrap_or(false);
        let mut result = send(in_params).await;
        if result.is_err() && known.is_none() {
            in_params = true;
            result = send(in_params).await;
        }
        if known.is_none() && result.is_ok() {
            styles
                .lock()
                .expect("auth style cache")
                .insert(key, in_params);
        }
        result
    }
}

/// `url.QueryEscape`.
fn query_escape(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

/// `url.ParseQuery`: unlike `form_urlencoded`, a semicolon or a bad escape is
/// an error. The first value of a key wins (`Values.Get`).
fn parse_query(query: &[u8]) -> Result<HashMap<String, serde_json::Value>, String> {
    let mut values = HashMap::new();
    for pair in query.split(|&b| b == b'&').filter(|p| !p.is_empty()) {
        if pair.contains(&b';') {
            return Err("invalid semicolon separator in query".to_string());
        }
        let mut parts = pair.splitn(2, |&b| b == b'=');
        let key = query_unescape(parts.next().unwrap_or_default())?;
        let value = query_unescape(parts.next().unwrap_or_default())?;
        values.entry(key).or_insert_with(|| value.into());
    }
    Ok(values)
}

/// `url.QueryUnescape`.
fn query_unescape(s: &[u8]) -> Result<String, String> {
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        match s[i] {
            b'%' => {
                let byte = s
                    .get(i + 1..i + 3)
                    .filter(|h| h.iter().all(u8::is_ascii_hexdigit))
                    .and_then(|h| std::str::from_utf8(h).ok())
                    .and_then(|h| u8::from_str_radix(h, 16).ok());
                let Some(byte) = byte else {
                    let escape = &s[i..s.len().min(i + 3)];
                    return Err(format!(
                        "invalid URL escape {:?}",
                        String::from_utf8_lossy(escape)
                    ));
                };
                out.push(byte);
                i += 3;
                continue;
            }
            b'+' => out.push(b' '),
            b => out.push(b),
        }
        i += 1;
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// The most of a token response that is read.
const MAX_TOKEN_RESPONSE: usize = 1 << 20;

struct TokenResponse {
    id_token: Option<String>,
    refresh_token: String,
}

/// `doTokenRoundTrip` (oauth2 internal/token.go).
async fn token_round_trip(request: reqwest::RequestBuilder) -> Result<TokenResponse, String> {
    let mut response = request.send().await.map_err(|e| format!("{e:#}"))?;
    let status = response.status();
    let form = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            v.split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_lowercase()
        })
        .is_some_and(|v| v == "application/x-www-form-urlencoded" || v == "text/plain");
    // `io.LimitReader(r.Body, 1<<20)`.
    let mut body = Vec::new();
    while body.len() < MAX_TOKEN_RESPONSE {
        let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| format!("oauth2: cannot fetch token: {e}"))?
        else {
            break;
        };
        let take = chunk.len().min(MAX_TOKEN_RESPONSE - body.len());
        body.extend_from_slice(&chunk[..take]);
    }
    // `RetrieveError.Error()` without an error code.
    let failed = || {
        format!(
            "oauth2: cannot fetch token: {status}\nResponse: {}",
            String::from_utf8_lossy(&body)
        )
    };
    let parsed: Result<HashMap<String, serde_json::Value>, String> = if form {
        parse_query(&body).map_err(|e| format!("oauth2: cannot parse response: {e}"))
    } else {
        serde_json::from_slice(&body).map_err(|e| format!("oauth2: cannot parse json: {e}"))
    };
    let fields = match parsed {
        Ok(fields) => fields,
        Err(_) if !status.is_success() => return Err(failed()),
        Err(e) => return Err(e),
    };
    let get = |k: &str| {
        fields
            .get(k)
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string()
    };
    // Some servers answer 200 with an error.
    let code = get("error");
    if !code.is_empty() {
        let mut message = format!("oauth2: {code:?}");
        for part in [get("error_description"), get("error_uri")] {
            if !part.is_empty() {
                message.push_str(&format!(" {part:?}"));
            }
        }
        return Err(message);
    }
    if !status.is_success() {
        return Err(failed());
    }
    if get("access_token").is_empty() {
        return Err("oauth2: server response missing access_token".to_string());
    }
    Ok(TokenResponse {
        id_token: fields
            .get("id_token")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        refresh_token: get("refresh_token"),
    })
}

/// `tokenEndpoint` (oidc.go:293-340): OpenID Connect discovery.
async fn token_endpoint(client: &reqwest::Client, issuer: &str) -> Result<String, String> {
    let well_known = format!(
        "{}/.well-known/openid-configuration",
        issuer.strip_suffix('/').unwrap_or(issuer)
    );
    let response = client
        .get(&well_known)
        .send()
        .await
        .map_err(|e| format!("{e:#}"))?;
    let status = response.status();
    let body = response.bytes().await.map_err(|e| format!("{e:#}"))?;
    if status != reqwest::StatusCode::OK {
        const MAX: usize = 80;
        let mut shown = body.to_vec();
        if shown.len() > MAX {
            shown.truncate(MAX);
            shown.extend_from_slice(b"...");
        }
        return Err(format!(
            "oidc: failed to query metadata endpoint {status}: {:?}",
            String::from_utf8_lossy(&shown)
        ));
    }
    let metadata: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|e| format!("oidc: failed to decode provider discovery object: {e}"))?;
    match metadata.get("token_endpoint").and_then(|v| v.as_str()) {
        Some(url) if !url.is_empty() => Ok(url.to_string()),
        _ => Err("oidc: discovery object doesn't contain a token_endpoint".to_string()),
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default()
}

/// `idTokenExpired` (oidc.go:342-360), which despite its name returns true
/// while the token is still valid. The signature is not verified.
fn id_token_is_fresh(now: i64, id_token: &str) -> Result<bool, String> {
    let parts: Vec<&str> = id_token.split('.').collect();
    let [_, payload, _] = parts[..] else {
        return Err("ID Token is not a valid JWT".to_string());
    };
    let payload = URL_SAFE_NO_PAD.decode(payload).map_err(|e| e.to_string())?;
    let claims: serde_json::Value =
        serde_json::from_slice(&payload).map_err(|e| format!("parsing claims: {e}"))?;
    let expiry = match claims.get("exp") {
        None => return Ok(false),
        Some(v) => json_time(v).ok_or_else(|| format!("parsing claims: invalid number {v}"))?,
    };
    Ok(now + EXPIRY_DELTA_SECS < expiry)
}

/// `jsonTime.UnmarshalJSON` (oidc.go:366-384): an integer or float of seconds.
fn json_time(v: &serde_json::Value) -> Option<i64> {
    let number = match v {
        serde_json::Value::Number(n) => n.clone(),
        // `json.Number` also takes a quoted number.
        serde_json::Value::String(s) => serde_json::from_str(s).ok()?,
        _ => return None,
    };
    number
        .as_i64()
        .or_else(|| number.as_f64().map(|f| f as i64))
}

#[async_trait::async_trait]
impl crate::token_source::AsyncTokenSource for OidcAuthProvider {
    async fn token(&self) -> Result<String, String> {
        self.id_token().await
    }

    /// The provider's round tripper does nothing on a 401 (oidc.go:196-215).
    async fn reset_token_older_than(&self, _: std::time::Instant) {}
}

#[cfg(test)]
#[path = "oidc_tests.rs"]
mod tests;
