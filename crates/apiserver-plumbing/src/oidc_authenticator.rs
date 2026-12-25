//! `--oidc-*` JWT authenticator, first slice.
//!
//! Upstream (release-1.35):
//! * flags and their conversion to a `JWTAuthenticator`:
//!   `pkg/kubeapiserver/options/authentication.go` (`WithOIDC` defaults,
//!   `ToAuthenticationConfig` :529-586, `validateOIDCOptions` :851);
//! * the authenticator: `staging/src/k8s.io/apiserver/plugin/pkg/authenticator/
//!   token/oidc/oidc.go` (`hasCorrectIssuer`/`untrustedIssuer` :610-648,
//!   `idTokenVerifier.Verify`/`verifyAudience` :829-858,
//!   `jwtAuthenticator.AuthenticateToken` :860, `getUsername` :982,
//!   `getGroups` :1030, `stringOrArray` :1170).
//!
//! Provider keys come from OIDC discovery (`<issuer>/.well-known/
//! openid-configuration` -> `jwks_uri`), like go-oidc's `NewProvider` +
//! `RemoteKeySet`, fetched lazily and re-fetched when the cached keys do not
//! verify a token and have expired by the provider's cache headers.
//!
//! ES512 (ECDSA P-521 with SHA-512, in `AllValidSigningAlgorithms`) is
//! verified here with aws-lc-rs because jsonwebtoken has neither the
//! algorithm nor the P-521 curve in its JWK types: P-521 keys are kept out of
//! the `JwkSet` and served through [`KeySource::p521_keys`].

use crate::oidc_metrics as metrics;
use async_trait::async_trait;
use axum::http::{header, HeaderMap, Method, StatusCode};
use base64::Engine;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use kubernetes_rs_apiserver_core::egress_http::{tls_client_config, EgressHttpClient};
use kubernetes_rs_apiserver_core::egress_selector::{Dialer, EgressSelector, EgressType};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_middleware::secure_serving::authn::{AuthResult, Response, TokenAuthenticator};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{Mutex, OnceCell};

/// The dialer of `issuer.egressSelectorType` (oidc.go:312-327 and
/// `egressLookupForType` :473-487). `egress_selector` is `None` without
/// `--egress-selector-config-file` (upstream's nil `EgressLookup`). Opt-in
/// configuration: a type with no selection is an error, not the default dialer.
pub fn egress_dialer(
    selector_type: &str,
    egress_selector: Option<&EgressSelector>,
) -> Result<Option<Dialer>, String> {
    let egress_type = match selector_type {
        "" => return Ok(None),
        "controlplane" => EgressType::ControlPlane,
        "cluster" => EgressType::Cluster,
        other => return Err(format!("oidc: unknown egress selector type {other:?}")),
    };
    let selector = egress_selector.ok_or_else(|| {
        format!("oidc: egress lookup required with egress selector type {selector_type:?}")
    })?;
    selector
        .lookup(egress_type)
        .map(Some)
        .ok_or_else(|| format!("oidc: egress lookup for {selector_type:?} is not configured"))
}

/// `AllValidSigningAlgorithms` (oidc.go:242-257).
pub const ALL_VALID_SIGNING_ALGORITHMS: [&str; 9] = [
    "ES256", "ES384", "ES512", "PS256", "PS384", "PS512", "RS256", "RS384", "RS512",
];

/// CEL claim mappings and validation rules of a `JWTAuthenticator`
/// (`authenticationcel.CELMapper`, plugin/pkg/authenticator/token/oidc and
/// `pkg/authentication/cel`). Empty for the `--oidc-*` flags.
#[derive(Debug, Clone, Default)]
pub struct CelMappings {
    pub username: Option<String>,
    pub groups: Option<String>,
    pub uid: Option<String>,
    /// `(key, valueExpression)`.
    pub extra: Vec<(String, String)>,
    /// `(expression, message)`.
    pub claim_validation: Vec<(String, String)>,
    pub user_validation: Vec<(String, String)>,
}

/// The `--oidc-*` flags after `ToAuthenticationConfig` (authentication.go:529-586).
#[derive(Debug, Clone)]
pub struct OidcOptions {
    pub issuer_url: String,
    /// `Issuer.DiscoveryURL`: where the provider's configuration is read
    /// instead of `<issuer>/.well-known/openid-configuration`.
    pub discovery_url: Option<String>,
    /// `Issuer.Audiences` (`--oidc-client-id` is the single audience).
    pub audiences: Vec<String>,
    pub username_claim: String,
    /// Final prefix (after the legacy `issuer#` / `-` handling).
    pub username_prefix: String,
    pub groups_claim: String,
    pub groups_prefix: String,
    /// `ClaimMappings.UID.Claim` (empty: no UID).
    pub uid_claim: String,
    pub ca_pem: Option<Vec<u8>>,
    pub signing_algs: Vec<Algorithm>,
    /// ES512 is in the allow list (jsonwebtoken cannot represent it).
    pub es512: bool,
    pub cel: CelMappings,
    pub required_claims: BTreeMap<String, String>,
    /// `Options.APIServerID`, a label of the JWKS fetch metrics.
    pub api_server_id: String,
}

impl OidcOptions {
    /// `ToAuthenticationConfig` (authentication.go:529-586): the legacy
    /// username prefix rules and the signing algorithm allow list.
    #[allow(clippy::too_many_arguments)]
    pub fn from_flags(
        issuer_url: &str,
        client_id: &str,
        username_claim: &str,
        username_prefix: &str,
        groups_claim: &str,
        groups_prefix: &str,
        ca_file: &str,
        signing_algs: &[String],
        required_claims: &[String],
    ) -> Result<Self, String> {
        let mut prefix = username_prefix.to_string();
        if username_prefix.is_empty() && username_claim != "email" {
            // Legacy CLI flag behavior: prefix every claim except "email"
            // with the issuer URL (kubernetes/kubernetes#31380).
            prefix = format!("{issuer_url}#");
        }
        if username_prefix == "-" {
            // Special value indicating usernames shouldn't be prefixed.
            prefix.clear();
        }
        let ca_pem = if ca_file.is_empty() {
            None
        } else {
            Some(std::fs::read(ca_file).map_err(|e| format!("{e}"))?)
        };
        let mut algs = vec![];
        let mut es512 = false;
        for a in signing_algs {
            if a == "ES512" {
                es512 = true;
            } else {
                algs.push(parse_algorithm(a)?);
            }
        }
        let mut req = BTreeMap::new();
        for kv in required_claims {
            // `cliflag.NewMapStringStringNoSplit`: `key=value`, value kept whole.
            let (k, v) = kv.split_once('=').ok_or_else(|| {
                format!("invalid --oidc-required-claim {kv:?}: expected key=value")
            })?;
            req.insert(k.to_string(), v.to_string());
        }
        Ok(Self {
            issuer_url: issuer_url.to_string(),
            discovery_url: None,
            audiences: vec![client_id.to_string()],
            username_claim: username_claim.to_string(),
            username_prefix: prefix,
            groups_claim: groups_claim.to_string(),
            groups_prefix: groups_prefix.to_string(),
            uid_claim: String::new(),
            ca_pem,
            signing_algs: algs,
            es512,
            cel: CelMappings::default(),
            required_claims: req,
            api_server_id: String::new(),
        })
    }
}

impl OidcOptions {
    /// An `AuthenticationConfiguration` `JWTAuthenticator` (claim mappings
    /// only; CEL expressions are rejected before this is called). Signing
    /// algorithms: with a config file every known algorithm is allowed
    /// (`ret.OIDCSigningAlgs = oidc.AllValidSigningAlgorithms()`,
    /// authentication.go:526-529).
    pub fn from_jwt_authenticator(
        j: &crate::authentication_config::JwtAuthenticator,
    ) -> Result<Self, String> {
        let m = &j.claim_mappings;
        let mut required_claims = BTreeMap::new();
        let mut cel = CelMappings::default();
        for r in &j.claim_validation_rules {
            if r.expression.is_empty() {
                required_claims.insert(r.claim.clone(), r.required_value.clone());
            } else {
                cel.claim_validation
                    .push((r.expression.clone(), r.message.clone()));
            }
        }
        let some = |s: &str| (!s.is_empty()).then(|| s.to_string());
        cel.username = some(&m.username.expression);
        cel.groups = some(&m.groups.expression);
        cel.uid = some(&m.uid.expression);
        cel.extra = m
            .extra
            .iter()
            .map(|e| (e.key.clone(), e.value_expression.clone()))
            .collect();
        cel.user_validation = j
            .user_validation_rules
            .iter()
            .map(|r| (r.expression.clone(), r.message.clone()))
            .collect();
        let signing_algs = ALL_VALID_SIGNING_ALGORITHMS
            .iter()
            .filter_map(|a| parse_algorithm(a).ok())
            .collect();
        Ok(Self {
            issuer_url: j.issuer.url.clone(),
            discovery_url: j.issuer.discovery_url.clone().filter(|d| !d.is_empty()),
            audiences: j.issuer.audiences.clone(),
            username_claim: m.username.claim.clone(),
            username_prefix: m.username.prefix.clone().unwrap_or_default(),
            groups_claim: m.groups.claim.clone(),
            groups_prefix: m.groups.prefix.clone().unwrap_or_default(),
            uid_claim: m.uid.claim.clone(),
            ca_pem: if j.issuer.certificate_authority.is_empty() {
                None
            } else {
                Some(j.issuer.certificate_authority.clone().into_bytes())
            },
            signing_algs,
            es512: true,
            cel,
            required_claims,
            api_server_id: String::new(),
        })
    }
}

fn parse_algorithm(s: &str) -> Result<Algorithm, String> {
    Ok(match s {
        "RS256" => Algorithm::RS256,
        "RS384" => Algorithm::RS384,
        "RS512" => Algorithm::RS512,
        "ES256" => Algorithm::ES256,
        "ES384" => Algorithm::ES384,
        "PS256" => Algorithm::PS256,
        "PS384" => Algorithm::PS384,
        "PS512" => Algorithm::PS512,
        other => {
            return Err(format!(
                "--oidc-signing-algs: unsupported signing algorithm {other:?}, allowed: {}",
                ALL_VALID_SIGNING_ALGORITHMS.join(", ")
            ))
        }
    })
}

/// Where the provider's signing keys come from (go-oidc `KeySet`).
#[async_trait]
pub trait KeySource: Send + Sync {
    /// The current key set. `refresh` says the cached keys did not verify a
    /// token: the source syncs with the provider if it may.
    async fn keys(&self, refresh: bool) -> Result<JwkSet, String>;

    /// The raw JWKs of curve P-521 (ES512), which jsonwebtoken's `Jwk` cannot
    /// represent. Empty for sources that have none.
    async fn p521_keys(&self, _refresh: bool) -> Result<Vec<Value>, String> {
        Ok(vec![])
    }

    /// Make the source ready to serve keys.
    async fn initialize(&self) -> Result<(), String> {
        Ok(())
    }

    /// The authenticator was replaced (`cancel` of its lifecycle context):
    /// later fetches are not recorded in the metrics.
    fn retire(&self) {}
}

/// A fixed key set (used by tests and static deployments).
pub struct StaticKeys(pub JwkSet);

#[async_trait]
impl KeySource for StaticKeys {
    async fn keys(&self, _refresh: bool) -> Result<JwkSet, String> {
        Ok(self.0.clone())
    }
}

/// Keys discovered from the issuer (`oidc.NewProvider` + `NewRemoteKeySet`).
pub struct DiscoveryKeys {
    issuer: String,
    discovery_url: Option<String>,
    client: IssuerClient,
    /// `NewProvider` discovers once; only the keys are synced afterwards.
    jwks_uri: OnceCell<String>,
    state: std::sync::Mutex<KeyState>,
    /// `metricsRoundTripper.apiServerID`; `None` records no JWKS metrics (the
    /// keys of distributed claim issuers).
    metrics_api_server_id: Option<String>,
    retired: AtomicBool,
}

/// The guarded fields of go-oidc's `remoteKeySet` (jwks.go).
#[derive(Default)]
struct KeyState {
    keys: Keys,
    /// `None` until the first sync: expired.
    expiry: Option<SystemTime>,
    /// Suppresses parallel syncs; every caller waits for the one result.
    inflight: Option<Arc<OnceCell<Result<Keys, String>>>>,
}

/// A fetched JWKS split into what jsonwebtoken can verify and the P-521 keys.
#[derive(Clone)]
struct Keys {
    set: JwkSet,
    p521: Vec<Value>,
}

impl Default for Keys {
    fn default() -> Self {
        Keys {
            set: JwkSet { keys: vec![] },
            p521: vec![],
        }
    }
}

/// Split a JWKS document: P-521 keys are kept raw, every other key that
/// jsonwebtoken understands goes into the `JwkSet`; unknown key types are
/// skipped like go-jose skips keys it cannot use (one unusable key must not
/// hide the provider's other keys).
fn split_jwks(doc: &Value) -> Keys {
    let mut set = JwkSet { keys: vec![] };
    let mut p521 = vec![];
    for k in doc["keys"].as_array().into_iter().flatten() {
        if k["kty"] == "EC" && k["crv"] == "P-521" {
            p521.push(k.clone());
        } else if let Ok(j) = serde_json::from_value::<jsonwebtoken::jwk::Jwk>(k.clone()) {
            set.keys.push(j);
        }
    }
    Keys { set, p521 }
}

/// go-oidc `keysExpiryDelta` (jwks.go:18-23): keys that expire within this
/// are refetched.
const KEYS_EXPIRY_DELTA: Duration = Duration::from_secs(30);

/// go-oidc `updateKeys` (jwks.go:216-233): until when the fetched keys are
/// fresh, by `cachecontrol.CachableResponse`'s expiration
/// (pquerna/cachecontrol cacheobject/object.go `ExpirationObject`, a shared
/// cache): `s-maxage`, `max-age`, `Expires`, then a tenth of the age since
/// `Last-Modified` up to a day. Without any, or on unparsable headers, the
/// keys "expire immediately".
fn keys_expiry(headers: &HeaderMap, now: SystemTime) -> SystemTime {
    fresh_until(headers, now).map_or(now, |e| e.max(now))
}

fn fresh_until(headers: &HeaderMap, now: SystemTime) -> Option<SystemTime> {
    let text = |name| headers.get(name).and_then(|v| v.to_str().ok());
    let mut max_age = None;
    let mut s_maxage = None;
    for directive in text(header::CACHE_CONTROL).unwrap_or("").split(',') {
        let (name, value) = directive.split_once('=').unwrap_or((directive, ""));
        let slot = match name.trim().to_ascii_lowercase().as_str() {
            "max-age" => &mut max_age,
            "s-maxage" => &mut s_maxage,
            _ => continue,
        };
        // A bad delta fails the whole parse.
        let seconds: u32 = value.trim().trim_matches('"').parse().ok()?;
        *slot = Some(Duration::from_secs(seconds.into()));
    }
    let date = match text(header::DATE) {
        Some(v) => Some(httpdate::parse_http_date(v).ok()?),
        None => None,
    };
    let last_modified = match text(header::LAST_MODIFIED) {
        Some(v) => Some(httpdate::parse_http_date(v).ok()?),
        None => None,
    };
    if let Some(age) = s_maxage.or(max_age) {
        return now.checked_add(age);
    }
    // `Expires: 0` and the like mean "no Expires".
    if let Some(expires) = text(header::EXPIRES).and_then(|v| httpdate::parse_http_date(v).ok()) {
        return now.checked_add(
            expires
                .duration_since(date.unwrap_or(now))
                .unwrap_or_default(),
        );
    }
    let age = now.duration_since(last_modified?).ok()?;
    now.checked_add((age / 10).min(Duration::from_secs(24 * 60 * 60)))
}

/// `client.Timeout` of the issuer client (oidc.go:345).
const ISSUER_TIMEOUT: Duration = Duration::from_secs(30);

/// The redirects `http.Client` follows before giving up (`defaultCheckRedirect`).
const MAX_REDIRECTS: usize = 10;

/// The `http.Client` of every request to an issuer (oidc.go:301-346): provider
/// discovery, keys and distributed claims.
#[derive(Clone)]
enum IssuerClient {
    Direct(reqwest::Client),
    /// `issuer.egressSelectorType`: the transport's `DialContext` is the
    /// egress dialer.
    Egress(Box<EgressHttpClient>),
}

struct IssuerResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: bytes::Bytes,
    /// The requested URL answered with a redirect.
    redirected: bool,
}

impl IssuerClient {
    fn new(ca_pem: Option<&[u8]>, dialer: Option<Dialer>) -> Result<Self, String> {
        let invalid_ca = |e: String| format!("oidc: invalid CA bundle: {e}");
        if let Some(dialer) = dialer {
            let tls =
                tls_client_config(ca_pem, false, None).map_err(|e| invalid_ca(e.to_string()))?;
            let client = EgressHttpClient::new(dialer, tls, ISSUER_TIMEOUT);
            return Ok(Self::Egress(Box::new(client)));
        }
        let mut b = reqwest::Client::builder().timeout(ISSUER_TIMEOUT);
        if let Some(pem) = ca_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|e| invalid_ca(e.to_string()))?;
            for c in certs {
                b = b.add_root_certificate(c);
            }
        }
        b.build().map(Self::Direct).map_err(|e| e.to_string())
    }

    /// GET `url`, with `bearer` as the authorization when given. Redirects are
    /// followed as `http.Client` does.
    async fn get(&self, url: &str, bearer: Option<&str>) -> Result<IssuerResponse, String> {
        let authorization = bearer.map(|t| format!("Bearer {t}"));
        match self {
            Self::Direct(client) => {
                let mut req = client.get(url);
                if let Some(a) = authorization {
                    req = req.header(header::AUTHORIZATION, a);
                }
                let resp = req.send().await.map_err(|e| e.to_string())?;
                Ok(IssuerResponse {
                    redirected: url::Url::parse(url).is_ok_and(|u| u != *resp.url()),
                    status: resp.status(),
                    headers: resp.headers().clone(),
                    body: resp.bytes().await.map_err(|e| e.to_string())?,
                })
            }
            Self::Egress(client) => egress_get(client, url, authorization).await,
        }
    }
}

/// `EgressHttpClient` does not follow redirects itself.
async fn egress_get(
    client: &EgressHttpClient,
    url: &str,
    authorization: Option<String>,
) -> Result<IssuerResponse, String> {
    let first = url::Url::parse(url).map_err(|e| e.to_string())?;
    let mut next = first.clone();
    for _ in 0..=MAX_REDIRECTS {
        // `shouldCopyHeaderOnRedirect`: credentials stay with the first host
        // and its subdomains.
        let same_host = next.host_str() == first.host_str()
            || next
                .host_str()
                .zip(first.host_str())
                .is_some_and(|(n, f)| n.ends_with(&format!(".{f}")));
        let headers: Vec<(&str, String)> = authorization
            .iter()
            .filter(|_| same_host)
            .map(|a| ("authorization", a.clone()))
            .collect();
        let resp = client
            .send(Method::GET, next.as_str(), &headers, Vec::new())
            .await
            .map_err(|e| e.to_string())?;
        let status = StatusCode::from_u16(resp.status).map_err(|e| e.to_string())?;
        let location = resp
            .headers
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok());
        match (status.as_u16(), location) {
            (301..=303 | 307 | 308, Some(location)) => {
                next = next.join(location).map_err(|e| e.to_string())?;
            }
            _ => {
                return Ok(IssuerResponse {
                    status,
                    headers: resp.headers,
                    body: resp.body,
                    redirected: next != first,
                })
            }
        }
    }
    Err(format!("stopped after {MAX_REDIRECTS} redirects"))
}

/// A successful GET of `url`, or why not.
async fn get_ok(client: &IssuerClient, url: &str) -> Result<IssuerResponse, String> {
    let resp = client.get(url, None).await?;
    if resp.status.is_client_error() || resp.status.is_server_error() {
        return Err(resp.status.to_string());
    }
    Ok(resp)
}

impl DiscoveryKeys {
    pub fn new(issuer: &str, ca_pem: Option<&[u8]>) -> Result<Self, String> {
        Ok(Self::with_client(issuer, IssuerClient::new(ca_pem, None)?))
    }

    fn with_client(issuer: &str, client: IssuerClient) -> Self {
        Self {
            issuer: issuer.to_string(),
            discovery_url: None,
            client,
            jwks_uri: OnceCell::new(),
            state: Default::default(),
            metrics_api_server_id: None,
            retired: AtomicBool::new(false),
        }
    }

    /// `withMetricsRoundTripper` (oidc.go:443-457, :562-576): record every
    /// fetch of the key set, behind
    /// `StructuredAuthenticationConfigurationJWKSMetrics`.
    fn with_jwks_metrics(mut self, api_server_id: &str) -> Self {
        if feature_gates::enabled(Feature::StructuredAuthenticationConfigurationJWKSMetrics) {
            self.metrics_api_server_id = Some(api_server_id.to_string());
        }
        self
    }

    /// `metricsRoundTripper.RoundTrip` (oidc.go:503-549). It sees one request
    /// at a time: a redirect is a non-200 answer to the key set URL, and the
    /// requests that follow it go to other URLs.
    fn record_fetch(&self, fetched: &Result<IssuerResponse, String>) {
        let Some(id) = &self.metrics_api_server_id else {
            return;
        };
        if self.retired.load(Ordering::Relaxed) {
            return;
        }
        let key_set = fetched
            .as_ref()
            .ok()
            .filter(|resp| !resp.redirected && resp.status == StatusCode::OK)
            .filter(|resp| crate::jose_jwk::is_key_set(&resp.body));
        match key_set {
            Some(resp) => metrics::record_jwks_fetch_success(
                &self.issuer,
                id,
                &String::from_utf8_lossy(&resp.body),
            ),
            None => metrics::record_jwks_fetch_failure(&self.issuer, id),
        }
    }

    /// `discoveryURLRoundTripper` (oidc.go:587-605): only the provider
    /// configuration is read from `url`; its `issuer` must still be the
    /// configured one.
    pub fn with_discovery_url(mut self, url: Option<String>) -> Self {
        self.discovery_url = url;
        self
    }

    async fn discover(&self) -> Result<String, String> {
        let url = self.discovery_url.clone().unwrap_or_else(|| {
            let issuer = self.issuer.trim_end_matches('/');
            format!("{issuer}/.well-known/openid-configuration")
        });
        let resp = get_ok(&self.client, &url)
            .await
            .map_err(|e| format!("oidc: discovery {url}: {e}"))?;
        let doc: Value = serde_json::from_slice(&resp.body)
            .map_err(|e| format!("oidc: parse discovery document: {e}"))?;
        // `oidc.NewProvider`: the document's issuer must equal the configured one.
        if doc["issuer"].as_str() != Some(self.issuer.as_str()) {
            return Err(format!(
                "oidc: issuer did not match the issuer returned by provider, expected {:?} got {:?}",
                self.issuer,
                doc["issuer"].as_str().unwrap_or("")
            ));
        }
        doc["jwks_uri"]
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| "oidc: discovery document has no jwks_uri".to_string())
    }

    /// `updateKeys` (jwks.go:188-235).
    async fn update_keys(&self) -> Result<(Keys, SystemTime), String> {
        let jwks_uri = self.jwks_uri.get_or_try_init(|| self.discover()).await?;
        let fetched = get_ok(&self.client, jwks_uri).await;
        self.record_fetch(&fetched);
        let resp = fetched.map_err(|e| format!("oidc: get keys {jwks_uri}: {e}"))?;
        let expiry = keys_expiry(&resp.headers, SystemTime::now());
        let doc: Value = serde_json::from_slice(&resp.body)
            .map_err(|e| format!("oidc: failed to decode keys: {e}"))?;
        Ok((split_jwks(&doc), expiry))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, KeyState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `keysFromRemote` (jwks.go:142-186): join the inflight sync, or start one.
    async fn keys_from_remote(&self) -> Result<Keys, String> {
        let inflight = self.state().inflight.get_or_insert_default().clone();
        inflight
            .get_or_init(|| async {
                let result = self.update_keys().await;
                let mut state = self.state();
                state.inflight = None;
                result.map(|(keys, expiry)| {
                    state.keys = keys.clone();
                    state.expiry = Some(expiry);
                    keys
                })
            })
            .await
            .clone()
    }

    /// `remoteKeySet.verify` (jwks.go:104-140): cached keys are used whatever
    /// their age ("this optimizes for when the provider is unavailable"); once
    /// they fail, they are synced only if they expire within the delta.
    async fn cached(&self, refresh: bool) -> Result<Keys, String> {
        {
            let state = self.state();
            let fresh = state
                .expiry
                .is_some_and(|e| SystemTime::now() + KEYS_EXPIRY_DELTA <= e);
            if !refresh || fresh {
                return Ok(state.keys.clone());
            }
        }
        self.keys_from_remote().await
    }
}

#[async_trait]
impl KeySource for DiscoveryKeys {
    fn retire(&self) {
        self.retired.store(true, Ordering::Relaxed);
    }

    async fn keys(&self, refresh: bool) -> Result<JwkSet, String> {
        Ok(self.cached(refresh).await?.set)
    }

    async fn p521_keys(&self, refresh: bool) -> Result<Vec<Value>, String> {
        Ok(self.cached(refresh).await?.p521)
    }

    /// `oidc.NewProvider`: the discovery document.
    async fn initialize(&self) -> Result<(), String> {
        self.jwks_uri
            .get_or_try_init(|| self.discover())
            .await
            .map(drop)
    }
}

/// `jwtAuthenticator`.
pub struct OidcAuthenticator {
    opts: OidcOptions,
    keys: Arc<dyn KeySource>,
    /// Every CEL expression of `opts.cel`, compiled once at construction
    /// (`authenticationcel.CompileClaimsExpression` builds a `cel.Program` per
    /// expression when the authenticator is created). Immutable afterwards, so
    /// concurrent authentications evaluate without any lock; only the
    /// per-call activation (variables) is built per evaluation.
    programs: HashMap<String, Result<kubernetes_rs_cel::cel_struct::CompiledExpression, String>>,
    /// `claimResolver.client`: the HTTP client for distributed claim endpoints.
    http: Result<IssuerClient, String>,
    /// `claimResolver.verifierPerIssuer`: keys per distributed-claim issuer.
    resolver_keys: Mutex<std::collections::HashMap<String, Arc<dyn KeySource>>>,
}

/// An OIDC distributed claims endpoint (oidc.go `endpoint`, :649-662).
#[derive(Debug, Default, serde::Deserialize)]
struct Endpoint {
    #[serde(default, rename = "endpoint")]
    url: String,
    #[serde(default)]
    access_token: String,
}

impl OidcAuthenticator {
    pub fn new(opts: OidcOptions, keys: Arc<dyn KeySource>) -> Self {
        let c = &opts.cel;
        let exprs = c
            .username
            .iter()
            .chain(c.groups.iter())
            .chain(c.uid.iter())
            .chain(c.extra.iter().map(|(_, e)| e))
            .chain(c.claim_validation.iter().map(|(e, _)| e))
            .chain(c.user_validation.iter().map(|(e, _)| e));
        let programs = exprs
            .map(|e| (e.clone(), kubernetes_rs_cel::cel_struct::compile(e)))
            .collect();
        let http = IssuerClient::new(opts.ca_pem.as_deref(), None);
        Self {
            opts,
            keys,
            programs,
            http,
            resolver_keys: Mutex::new(Default::default()),
        }
    }

    /// `jwtAuthenticator.HealthCheck` (oidc.go:974-980): healthy once the
    /// issuer's provider configuration has been read (:427-470).
    pub async fn health_check(&self) -> Result<(), String> {
        self.keys.initialize().await.map_err(|e| {
            format!(
                "oidc: authenticator for issuer {:?} is not healthy: {e}",
                self.opts.issuer_url
            )
        })
    }

    /// The `issuer.url` of the authenticator.
    pub fn issuer_url(&self) -> &str {
        &self.opts.issuer_url
    }

    /// See [`KeySource::retire`].
    pub fn retire(&self) {
        self.keys.retire();
    }

    /// `claimResolver.expand` (oidc.go:742-795): pull the groups claim in from
    /// its distributed source when the token carries it as a reference
    /// (`_claim_names` / `_claim_sources`, OIDC Core 5.6.2). Like upstream the
    /// resolver exists only for the groups claim mapping.
    async fn expand_distributed_claims(&self, c: &mut Value) -> Result<(), String> {
        const CLAIM_NAMES: &str = "_claim_names";
        const CLAIM_SOURCES: &str = "_claim_sources";
        let claim = self.opts.groups_claim.as_str();
        if claim.is_empty() || c.get(claim).is_some() {
            // No resolver, or there already is a normal claim.
            return Ok(());
        }
        let Some(names) = c.get(CLAIM_NAMES) else {
            return Ok(());
        };
        let claim_to_source: BTreeMap<String, String> = serde_json::from_value(names.clone())
            .map_err(|e| format!("oidc: error parsing distributed claim names: {e}"))?;
        let raw_sources = c
            .get(CLAIM_SOURCES)
            .ok_or_else(|| "oidc: no claim sources".to_string())?;
        let sources: BTreeMap<String, Endpoint> = serde_json::from_value(raw_sources.clone())
            .map_err(|e| format!("oidc: could not parse claim sources: {e}"))?;
        let Some(src) = claim_to_source.get(claim) else {
            // No distributed claim present.
            return Ok(());
        };
        let ep = sources.get(src).ok_or_else(|| {
            format!("id token _claim_names contained a source {src} missing in _claims_sources")
        })?;
        if ep.url.is_empty() {
            // Maybe an aggregated claim (`JWT`), which is not supported.
            return Ok(());
        }
        self.resolve_distributed_claim(ep, c).await
    }

    /// `claimResolver.resolve` (oidc.go:799-826).
    async fn resolve_distributed_claim(
        &self,
        ep: &Endpoint,
        all: &mut Value,
    ) -> Result<(), String> {
        let claim = self.opts.groups_claim.as_str();
        let jwt = self
            .claim_jwt(&ep.url, &ep.access_token)
            .await
            .map_err(|e| format!("while getting distributed claim {claim:?}: {e}"))?;
        let iss = untrusted_issuer(&jwt).map_err(|e| {
            format!(
                "getting untrusted issuer from endpoint {} failed for claim {claim:?}: {e}",
                ep.url
            )
        })?;
        let keys = self
            .issuer_keys(&iss)
            .await
            .map_err(|e| format!("verifying untrusted issuer {iss} failed: {e}"))?;
        let dist = self
            .verify_with(&*keys, &iss, &jwt)
            .await
            .map_err(|e| format!("verify distributed claim token: {e}"))?;
        let value = dist.get(claim).cloned().ok_or_else(|| {
            format!(
                "jwt returned by distributed claim endpoint {:?} did not contain claim: {claim}",
                ep.url
            )
        })?;
        all[claim] = value;
        Ok(())
    }

    /// `claimResolver.Verifier`: the keys of `iss`, discovered lazily.
    async fn issuer_keys(&self, iss: &str) -> Result<Arc<dyn KeySource>, String> {
        let mut m = self.resolver_keys.lock().await;
        if let Some(k) = m.get(iss) {
            return Ok(k.clone());
        }
        // The resolver's provider uses the authenticator's client (oidc.go
        // `claimResolver.Verifier`).
        let k: Arc<dyn KeySource> = Arc::new(DiscoveryKeys::with_client(iss, self.http.clone()?));
        m.insert(iss.to_string(), k.clone());
        Ok(k)
    }

    /// `getClaimJWT` (oidc.go:1140-1168): GET the endpoint, with the access
    /// token as bearer when there is one; any 2xx (up to `StatusIMUsed`) is ok.
    async fn claim_jwt(&self, url: &str, access_token: &str) -> Result<String, String> {
        let client = self.http.as_ref().map_err(|e| e.clone())?;
        let bearer = Some(access_token).filter(|t| !t.is_empty());
        let resp = client.get(url, bearer).await?;
        if !(200..=226).contains(&resp.status.as_u16()) {
            return Err(format!(
                "error while getting distributed claim JWT: {}",
                resp.status
            ));
        }
        String::from_utf8(resp.body.to_vec())
            .map_err(|_| "could not decode distributed claim response".to_string())
    }

    /// [`Self::from_options`] dialing the issuer through `dialer`.
    pub fn from_options_with_dialer(
        opts: OidcOptions,
        dialer: Option<Dialer>,
    ) -> Result<Self, String> {
        let client = IssuerClient::new(opts.ca_pem.as_deref(), dialer)?;
        metrics::register_metrics();
        let keys = DiscoveryKeys::with_client(&opts.issuer_url, client.clone())
            .with_discovery_url(opts.discovery_url.clone())
            .with_jwks_metrics(&opts.api_server_id);
        let mut authenticator = Self::new(opts, Arc::new(keys));
        authenticator.http = Ok(client);
        Ok(authenticator)
    }

    /// The discovery-backed authenticator `--oidc-*` builds.
    pub fn from_options(opts: OidcOptions) -> Result<Self, String> {
        Self::from_options_with_dialer(opts, None)
    }

    /// Evaluate the precompiled `expr` with `var` bound to `val` (`claims` or
    /// `user`). Takes `&self` and no lock: the program is shared and
    /// immutable, the activation is per call.
    fn eval_cel(&self, expr: &str, var: &str, val: &Value) -> Result<cel::Value, String> {
        use kubernetes_rs_cel::cel_struct;
        let program = match self.programs.get(expr) {
            Some(Ok(p)) => p,
            Some(Err(e)) => {
                return Err(format!("Failed to compile CEL expression '{expr}': {e}"));
            }
            None => return Err(format!("CEL expression '{expr}' was not compiled")),
        };
        let mut ctx = cel_struct::new_context_for(program);
        // `add_variable` cannot fail for a `Value` (the evaluator ignored it too).
        let _ = ctx.add_variable(
            var.to_string(),
            kubernetes_rs_cel::cel::json_to_cel_value(val).map_err(|e| e.to_string())?,
        );
        cel_struct::execute(program, &ctx)
            .map_err(|e| format!("Failed to execute CEL expression '{expr}': {e}"))
    }

    /// `checkValidationRulesEvaluation` (oidc.go:1282-1300).
    fn check_rules(
        &self,
        rules: &[(String, String)],
        var: &str,
        val: &Value,
        what: &str,
    ) -> Result<(), String> {
        for (expr, message) in rules {
            let r = self
                .eval_cel(expr, var, val)
                .map_err(|e| format!("oidc: error evaluating {what}: {e}"))?;
            match r {
                cel::Value::Bool(true) => {}
                cel::Value::Bool(false) => {
                    return Err(format!(
                        "oidc: error evaluating {what}: validation expression '{expr}' failed: {message}"
                    ))
                }
                _ => {
                    return Err(format!(
                        "oidc: error evaluating {what}: validation expression must return a boolean"
                    ))
                }
            }
        }
        Ok(())
    }

    /// ES512 (ECDSA P-521 / SHA-512, raw `r || s`): the signature is checked
    /// with aws-lc-rs and the claims (`iss`, `aud`, `exp` with no leeway, `nbf`
    /// with a one minute leeway) as go-oidc's `idTokenVerifier.Verify` does
    /// (go-oidc verify.go; the keys are tried as `remoteKeySet.verify` does).
    async fn verify_es512(
        &self,
        keys_src: &dyn KeySource,
        issuer: &str,
        token: &str,
        header: &Value,
    ) -> Result<Value, String> {
        if !self.opts.es512 {
            return Err(format!(
                "oidc: id token signed with unsupported algorithm, expected {:?} got \"ES512\"",
                self.opts.signing_algs
            ));
        }
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err("oidc: malformed jwt".into());
        }
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let sig = b64
            .decode(parts[2])
            .map_err(|e| format!("oidc: invalid signature encoding: {e}"))?;
        // go-jose `sanitized` (shared.go:388-395): `kid` must be a string, a
        // non-string fails the parse ("oidc: malformed jwt: ...").
        let kid = match header.get("kid") {
            None => None,
            Some(Value::String(k)) => Some(k.as_str()),
            Some(other) => {
                return Err(format!(
                    "oidc: malformed jwt: go-jose/go-jose: failed to unmarshal key ID: {other}"
                ))
            }
        };
        // go-jose `Verify` (signing.go:362-370): `crit` must be a `[]string`
        // and every name must be a supported extension (only `b64`, shared.go:
        // 164); otherwise the signature does not verify (ErrCryptoFailure).
        if let Some(crit) = header.get("crit") {
            let names = crit
                .as_array()
                .map(|a| a.iter().map(Value::as_str).collect::<Option<Vec<_>>>());
            if !matches!(&names, Some(Some(n)) if n.iter().all(|n| *n == "b64")) {
                return Err("failed to verify signature: invalid signature".to_string());
            }
        }
        // `computeAuthData` (jws.go:120-134): `b64:false` signs the raw payload
        // bytes instead of their base64url form; a non-bool `b64` is ignored.
        let unencoded_payload = header.get("b64") == Some(&Value::Bool(false));
        let payload_bytes = b64
            .decode(parts[1])
            .map_err(|e| format!("oidc: invalid payload encoding: {e}"))?;
        let mut signing_input = format!("{}.", parts[0]).into_bytes();
        if unencoded_payload {
            signing_input.extend_from_slice(&payload_bytes);
        } else {
            signing_input.extend_from_slice(parts[1].as_bytes());
        }
        // `remoteKeySet.verify` (go-oidc jwks.go:104-140): every cached key
        // with `keyID == "" || key.KeyID == keyID` is tried (a token without
        // `kid` tries all keys, duplicate key IDs all match); when none
        // verifies the JWKS is fetched again and the keys tried once more.
        let kid = kid.filter(|k| !k.is_empty());
        let verifies = |keys: &[Value]| {
            keys.iter()
                .filter(|k| kid.is_none_or(|kid| k["kid"] == kid))
                .any(|k| verify_p521(k, &signing_input, &sig))
        };
        if !verifies(&keys_src.p521_keys(false).await?)
            && !verifies(&keys_src.p521_keys(true).await?)
        {
            return Err("failed to verify signature: invalid signature".to_string());
        }

        let claims: Value = serde_json::from_slice(
            &b64.decode(parts[1])
                .map_err(|e| format!("oidc: invalid payload encoding: {e}"))?,
        )
        .map_err(|e| format!("oidc: failed to unmarshal claims: {e}"))?;
        if !issuer_accepts(issuer, claims["iss"].as_str().unwrap_or_default()) {
            return Err(format!(
                "oidc: id token issued by a different provider, expected {:?} got {:?}",
                issuer,
                claims["iss"].as_str().unwrap_or("")
            ));
        }
        // go-oidc `audience.UnmarshalJSON` (oidc.go:408-422): a string, else a
        // `[]string`; an array with any non-string element fails unmarshalling.
        let aud_ok = match &claims["aud"] {
            Value::String(a) => self.opts.audiences.contains(a),
            Value::Array(a) => {
                if a.iter().any(|v| !v.is_string()) {
                    return Err("oidc: failed to unmarshal claims: json: cannot unmarshal \
                                non-string into Go struct field of type []string (aud)"
                        .to_string());
                }
                a.iter()
                    .filter_map(Value::as_str)
                    .any(|a| self.opts.audiences.iter().any(|w| w == a))
            }
            _ => false,
        };
        if !aud_ok {
            return Err(format!(
                "oidc: expected audience in {:?}",
                self.opts.audiences
            ));
        }
        // A missing `exp` is the zero time in go-oidc (so expired); a present
        // but mistyped one fails claim parsing (`jsonTime.UnmarshalJSON`).
        let exp = json_time(&claims, "exp", false)?.unwrap_or(0);
        // `IssuedAt jsonTime` (oidc.go:373) is unmarshalled but never checked:
        // a mistyped or null `iat` fails claim parsing, a valid one is ignored.
        json_time(&claims, "iat", false)?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        if now >= exp {
            return Err("oidc: token is expired".into());
        }
        check_not_before(&claims, now)?;
        Ok(claims)
    }

    async fn verify(&self, token: &str) -> Result<Value, String> {
        self.verify_with(&*self.keys, &self.opts.issuer_url, token)
            .await
    }

    /// `idTokenVerifier.Verify` against `issuer`'s `keys_src`: the same
    /// algorithms and audiences, so the claim resolver can verify a
    /// distributed-claim JWT issued by another provider.
    async fn verify_with(
        &self,
        keys_src: &dyn KeySource,
        issuer: &str,
        token: &str,
    ) -> Result<Value, String> {
        // jsonwebtoken's header parser rejects `ES512`, so look at it first.
        let raw_header = token.split('.').next().and_then(|h| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(h)
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        });
        if raw_header.as_ref().and_then(|h| h["alg"].as_str()) == Some("ES512") {
            return self
                .verify_es512(
                    keys_src,
                    issuer,
                    token,
                    raw_header.as_ref().unwrap_or(&Value::Null),
                )
                .await;
        }
        let header = jsonwebtoken::decode_header(token).map_err(|e| format!("{e}"))?;
        if !self.opts.signing_algs.contains(&header.alg) {
            return Err(format!(
                "oidc: id token signed with unsupported algorithm, expected {:?} got {:?}",
                self.opts.signing_algs, header.alg
            ));
        }
        let mut v = Validation::new(header.alg);
        // go-oidc verifies issuer, audience (any of the token's), expiry (no
        // leeway) and the signature, then `nbf` with a one minute leeway
        // (`check_not_before`, go-oidc verify.go); jsonwebtoken's own leeway
        // would also apply to `exp`, so `nbf` is checked separately.
        // Google's legacy no-scheme issuer is accepted only for Google
        // (verify.go:251-262), see `issuer_accepts`.
        if issuer_accepts(issuer, GOOGLE_ISSUER_NO_SCHEME) && issuer != GOOGLE_ISSUER_NO_SCHEME {
            v.set_issuer(&[issuer, GOOGLE_ISSUER_NO_SCHEME]);
        } else {
            v.set_issuer(&[issuer]);
        }
        v.set_audience(&self.opts.audiences);
        v.leeway = 0;
        v.validate_nbf = false;
        v.set_required_spec_claims(&["exp", "iss", "aud"]);
        // `remoteKeySet.verify`: every key with `keyID == "" || key.KeyID ==
        // keyID` is tried; `None` when none verifies the signature.
        let kid = header.kid.as_deref().filter(|k| !k.is_empty());
        let attempt = |set: &JwkSet| {
            set.keys
                .iter()
                .filter(|k| kid.is_none_or(|kid| k.common.key_id.as_deref() == Some(kid)))
                .find_map(|jwk| {
                    let key = DecodingKey::from_jwk(jwk).ok()?;
                    match jsonwebtoken::decode::<Value>(token, &key, &v) {
                        Ok(d) => Some(Ok(d.claims)),
                        Err(e) if is_claims_error(e.kind()) => Some(Err(e)),
                        Err(_) => None,
                    }
                })
        };
        let mut verified = attempt(&keys_src.keys(false).await?);
        if verified.is_none() {
            verified = attempt(&keys_src.keys(true).await?);
        }
        let claims = verified
            .ok_or_else(|| {
                "failed to verify signature: failed to verify id token signature".to_string()
            })?
            .map_err(|e| match e.kind() {
                jsonwebtoken::errors::ErrorKind::InvalidAudience => {
                    format!("oidc: expected audience in {:?}", self.opts.audiences)
                }
                _ => format!("{e}"),
            })?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        check_not_before(&claims, now)?;
        Ok(claims)
    }
}

/// Whether jsonwebtoken failed after the signature verified.
fn is_claims_error(kind: &jsonwebtoken::errors::ErrorKind) -> bool {
    use jsonwebtoken::errors::ErrorKind;
    matches!(
        kind,
        ErrorKind::ExpiredSignature
            | ErrorKind::ImmatureSignature
            | ErrorKind::InvalidAudience
            | ErrorKind::InvalidIssuer
            | ErrorKind::InvalidSubject
            | ErrorKind::MissingRequiredClaim(_)
            | ErrorKind::InvalidClaimFormat(_)
            | ErrorKind::Json(_)
    )
}

/// go-oidc `idTokenVerifier.Verify` (verify.go:288-294): "If nbf claim is
/// provided in token, ensure that it is indeed in the past", with a leeway of
/// one minute.
fn check_not_before(claims: &Value, now: i64) -> Result<(), String> {
    const LEEWAY_SECS: i64 = 60;
    let Some(nbf) = json_time(claims, "nbf", true)? else {
        return Ok(());
    };
    if now + LEEWAY_SECS < nbf {
        let fmt = |t: i64| {
            chrono::DateTime::from_timestamp(t, 0).map_or_else(|| t.to_string(), |d| d.to_rfc3339())
        };
        return Err(format!(
            "oidc: current time {} before the nbf (not before) time: {}",
            fmt(now),
            fmt(nbf)
        ));
    }
    Ok(())
}

/// go-oidc `jsonTime.UnmarshalJSON` (oidc.go:426-444): a numeric claim parsed
/// as `json.Number` (int64, else float64 truncated like `int64(f)`); absent is
/// `None`; any other JSON type fails claim parsing. `null` depends on the Go
/// field type: `nbf` is `*jsonTime` (oidc.go:374), so `null` is a nil pointer
/// and `UnmarshalJSON` never runs (`null_is_absent`); `exp`/`iat` are value
/// `jsonTime`s, so `null` reaches `UnmarshalJSON`, leaves `json.Number` empty
/// and `Int64`/`Float64` both fail.
fn json_time(claims: &Value, name: &str, null_is_absent: bool) -> Result<Option<i64>, String> {
    let bad = |what: &str| {
        format!(
            "oidc: failed to unmarshal claims: json: cannot unmarshal {what} into Go struct field \
             of type oidc.jsonTime ({name})"
        )
    };
    match claims.get(name) {
        None => Ok(None),
        Some(Value::Null) if null_is_absent => Ok(None),
        Some(Value::Null) => Err(bad("null")),
        Some(Value::Number(n)) => Ok(Some(
            n.as_i64()
                .unwrap_or_else(|| n.as_f64().unwrap_or(0.0) as i64),
        )),
        // json.Number also accepts a quoted number literal, but only one that
        // is valid JSON number syntax (decode.go:954 `isValidNumber`).
        Some(Value::String(t)) if is_valid_json_number(t) => {
            // int64 first, else float64 truncated like `int64(f)`; an
            // overflowing literal is a `strconv.ParseFloat` range error.
            match (t.parse::<i64>(), t.parse::<f64>()) {
                (Ok(i), _) => Ok(Some(i)),
                (_, Ok(f)) if f.is_finite() => Ok(Some(f as i64)),
                _ => Err(bad("number")),
            }
        }
        Some(Value::String(_)) => Err(bad("string")),
        Some(Value::Bool(_)) => Err(bad("bool")),
        Some(Value::Array(_)) => Err(bad("array")),
        Some(Value::Object(_)) => Err(bad("object")),
    }
}

/// Go `encoding/json` `isValidNumber` (encode.go:616): the JSON number grammar
/// of RFC 7159 section 6, which Rust's `parse::<i64>()`/`parse::<f64>()` do not
/// share (they accept `+1`, `01`, `1.`).
fn is_valid_json_number(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    if b.first() == Some(&b'-') {
        i += 1;
    }
    match b.get(i) {
        Some(b'0') => i += 1,
        Some(b'1'..=b'9') => {
            i += 1;
            while matches!(b.get(i), Some(b'0'..=b'9')) {
                i += 1;
            }
        }
        _ => return false,
    }
    // `.` followed by one or more digits.
    if b.get(i) == Some(&b'.') && matches!(b.get(i + 1), Some(b'0'..=b'9')) {
        i += 2;
        while matches!(b.get(i), Some(b'0'..=b'9')) {
            i += 1;
        }
    }
    // `e`/`E`, an optional sign, then one or more digits.
    if matches!(b.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(b.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        if !matches!(b.get(i), Some(b'0'..=b'9')) {
            return false;
        }
        while matches!(b.get(i), Some(b'0'..=b'9')) {
            i += 1;
        }
    }
    i == b.len()
}

/// `jws.Verify(&key)` for one P-521 JWK: an uncompressed SEC1 point from the
/// key's `x` / `y`; a key that cannot be used fails verification.
fn verify_p521(jwk: &Value, signing_input: &[u8], sig: &[u8]) -> bool {
    use aws_lc_rs::signature::{UnparsedPublicKey, ECDSA_P521_SHA512_FIXED};
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let coord = |name: &str| -> Option<Vec<u8>> {
        let v = b64.decode(jwk[name].as_str()?).ok()?;
        (v.len() == 66).then_some(v)
    };
    let (Some(x), Some(y)) = (coord("x"), coord("y")) else {
        return false;
    };
    let mut point = vec![0x04];
    point.extend(x);
    point.extend(y);
    UnparsedPublicKey::new(&ECDSA_P521_SHA512_FIXED, &point)
        .verify(signing_input, sig)
        .is_ok()
}

const GOOGLE_ISSUER: &str = "https://accounts.google.com";
const GOOGLE_ISSUER_NO_SCHEME: &str = "accounts.google.com";

/// go-oidc `idTokenVerifier.Verify` issuer check (verify.go:251-262): the token
/// `iss` must equal the verifier's issuer, except that Google sometimes returns
/// `accounts.google.com` instead of `https://accounts.google.com`, which is
/// allowed only for the Google issuer.
fn issuer_accepts(verifier_issuer: &str, token_iss: &str) -> bool {
    token_iss == verifier_issuer
        || (verifier_issuer == GOOGLE_ISSUER && token_iss == GOOGLE_ISSUER_NO_SCHEME)
}

/// `untrustedIssuer` (oidc.go:610-636): the unverified `iss` claim.
fn untrusted_issuer(token: &str) -> Result<String, String> {
    if token.trim().starts_with('{') {
        return Err("token is not compact JWT".into());
    }
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err("malformed token".into());
    }
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(parts[1])
        .map_err(|e| format!("error decoding token: {e}"))?;
    let v: Value =
        serde_json::from_slice(&payload).map_err(|e| format!("while unmarshaling token: {e}"))?;
    let iss = v["iss"].as_str().unwrap_or("");
    // Coalesce the legacy GoogleIss with the new one
    // (http://openid.net/specs/openid-connect-core-1_0.html#GoogleIss).
    if iss == "accounts.google.com" {
        return Ok("https://accounts.google.com".into());
    }
    Ok(iss.to_string())
}

/// `hasCorrectIssuer` (oidc.go:638-648).
fn has_correct_issuer(iss: &str, token: &str) -> bool {
    untrusted_issuer(token).is_ok_and(|u| u == iss)
}

/// `claims.unmarshalClaim(name, &string)` (oidc.go:1188): "claim not present"
/// for a missing claim, Go's json error for a wrong type.
fn unmarshal_string(c: &Value, name: &str) -> Result<String, String> {
    match c.get(name) {
        None => Err("claim not present".into()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(Value::Number(_)) => {
            Err("json: cannot unmarshal number into Go value of type string".into())
        }
        Some(Value::Bool(_)) => {
            Err("json: cannot unmarshal bool into Go value of type string".into())
        }
        Some(Value::Array(_)) => {
            Err("json: cannot unmarshal array into Go value of type string".into())
        }
        Some(_) => Err("json: cannot unmarshal object into Go value of type string".into()),
    }
}

/// `stringOrArray.UnmarshalJSON` (oidc.go:1170): a claim may be one string or
/// an array of strings.
fn string_or_array(v: &Value) -> Option<Vec<String>> {
    match v {
        Value::String(s) => Some(vec![s.clone()]),
        Value::Array(a) => a.iter().map(|e| e.as_str().map(String::from)).collect(),
        _ => None,
    }
}

/// `convertCELValueToStringList` (oidc.go:1226-1275): a string (empty is
/// none), a list of strings (empty entries dropped) or null.
fn cel_to_string_list(v: &cel::Value) -> Result<Vec<String>, String> {
    const MSG: &str = "expression must return a string or a list of strings";
    match v {
        cel::Value::String(s) if s.is_empty() => Ok(vec![]),
        cel::Value::String(s) => Ok(vec![s.to_string()]),
        cel::Value::Null => Ok(vec![]),
        cel::Value::List(l) => {
            let mut out = vec![];
            for e in l.iter() {
                match e {
                    cel::Value::String(s) if s.is_empty() => {}
                    cel::Value::String(s) => out.push(s.to_string()),
                    _ => return Err(MSG.into()),
                }
            }
            Ok(out)
        }
        _ => Err(MSG.into()),
    }
}

impl OidcAuthenticator {
    /// The claim-mapped username (`getUsername`, oidc.go:998-1027).
    fn claim_username(&self, c: &Value) -> Result<String, String> {
        let claim = &self.opts.username_claim;
        let username = unmarshal_string(c, claim)
            .map_err(|e| format!("oidc: parse username claims {claim:?}: {e}"))?;
        if claim == "email" {
            // If email_verified is present it must be true.
            if let Some(ev) = c.get("email_verified") {
                let verified = ev
                    .as_bool()
                    .ok_or_else(|| "oidc: parse 'email_verified' claim: not a bool".to_string())?;
                if !verified {
                    return Err("oidc: email not verified".into());
                }
            }
        }
        Ok(format!("{}{}", self.opts.username_prefix, username))
    }
}

#[async_trait]
impl TokenAuthenticator for OidcAuthenticator {
    /// `instrumentedAuthenticator.AuthenticateToken` (metrics.go): the
    /// latency of every token of this issuer.
    async fn authenticate_token(&self, token: &str) -> AuthResult {
        if !has_correct_issuer(&self.opts.issuer_url, token) {
            return Ok(None);
        }
        let start = std::time::Instant::now();
        let result = self.authenticate_issued_token(token).await;
        let outcome = match &result {
            Ok(None) => return result,
            Ok(Some(_)) => "success",
            Err(_) => "failure",
        };
        metrics::record_authentication_latency(outcome, &self.opts.issuer_url, start.elapsed());
        result
    }
}

impl OidcAuthenticator {
    /// `jwtAuthenticator.AuthenticateToken` (oidc.go:860-972), for a token
    /// of the configured issuer.
    async fn authenticate_issued_token(&self, token: &str) -> AuthResult {
        let mut c = self
            .verify(token)
            .await
            .map_err(|e| format!("oidc: verify token: {e}"))?;
        self.expand_distributed_claims(&mut c)
            .await
            .map_err(|e| format!("oidc: could not expand distributed claims: {e}"))?;

        // getUsername (oidc.go:982-1028)
        let username = if let Some(expr) = &self.opts.cel.username {
            let wrap = |e: String| format!("oidc: error evaluating username claim expression: {e}");
            match self.eval_cel(expr, "claims", &c).map_err(wrap)? {
                cel::Value::String(s) if s.is_empty() => {
                    return Err("oidc: empty username via CEL expression is not allowed".into())
                }
                cel::Value::String(s) => s.to_string(),
                _ => {
                    return Err(wrap(
                        "username claim expression must return a string".into(),
                    ))
                }
            }
        } else {
            self.claim_username(&c)?
        };

        // getGroups (oidc.go:1030-1067): the claim wins when present
        let mut groups = vec![];
        let mut have_groups = false;
        if !self.opts.groups_claim.is_empty() {
            if let Some(v) = c.get(&self.opts.groups_claim) {
                have_groups = true;
                groups = string_or_array(v).ok_or_else(|| {
                    format!(
                        "oidc: parse groups claim {:?}: not a string or string array",
                        self.opts.groups_claim
                    )
                })?;
                for g in groups.iter_mut() {
                    *g = format!("{}{}", self.opts.groups_prefix, g);
                }
            }
        }
        if !have_groups {
            if let Some(expr) = &self.opts.cel.groups {
                let wrap =
                    |e: String| format!("oidc: error evaluating group claim expression: {e}");
                let v = self.eval_cel(expr, "claims", &c).map_err(wrap)?;
                groups = cel_to_string_list(&v).map_err(wrap)?;
            }
        }

        // getUID (oidc.go:1070)
        let uid = if !self.opts.uid_claim.is_empty() {
            unmarshal_string(&c, &self.opts.uid_claim)
                .map_err(|e| format!("oidc: parse uid claim {:?}: {e}", self.opts.uid_claim))?
        } else if let Some(expr) = &self.opts.cel.uid {
            let wrap = |e: String| format!("oidc: error evaluating uid claim expression: {e}");
            match self.eval_cel(expr, "claims", &c).map_err(wrap)? {
                cel::Value::String(s) => s.to_string(),
                _ => return Err(wrap("uid claim expression must return a string".into())),
            }
        } else {
            String::new()
        };

        // getExtra (oidc.go:1095-1127): the credential id, then the mappings
        let mut extra: std::collections::HashMap<String, Vec<String>> = Default::default();
        if let Some(jti) = c.get("jti").and_then(|v| v.as_str()) {
            // `CredentialIDForJTI`
            extra.insert(
                "authentication.kubernetes.io/credential-id".into(),
                vec![format!("JTI={jti}")],
            );
        }
        for (key, expr) in &self.opts.cel.extra {
            let v = self.eval_cel(expr, "claims", &c)?;
            let vals = cel_to_string_list(&v).map_err(|e| {
                format!("oidc: error evaluating extra claim expression: {expr}: {e}")
            })?;
            if !vals.is_empty() {
                extra.insert(key.clone(), vals);
            }
        }

        // required claims (oidc.go:915-933): only string values are supported
        for (claim, want) in &self.opts.required_claims {
            let Some(v) = c.get(claim) else {
                return Err(format!(
                    "oidc: required claim {claim} not present in ID token"
                ));
            };
            let got = v
                .as_str()
                .ok_or_else(|| format!("oidc: parse claim {claim}: not a string"))?;
            if got != want {
                return Err(format!(
                    "oidc: required claim {claim} value does not match. Got = {got}, want = {want}"
                ));
            }
        }

        // claim and user validation rules (oidc.go:935-970)
        self.check_rules(
            &self.opts.cel.claim_validation,
            "claims",
            &c,
            "claim validation expression",
        )?;
        if !self.opts.cel.user_validation.is_empty() {
            let user = serde_json::json!({
                "username": username, "uid": uid, "groups": groups, "extra": extra,
            });
            self.check_rules(
                &self.opts.cel.user_validation,
                "user",
                &user,
                "user info validation rule",
            )?;
        }

        Ok(Some(Response {
            audiences: Vec::new(),
            user: UserInfo {
                username,
                uid,
                groups,
                extra,
            },
        }))
    }
}

/// `union.New` over token authenticators (union.go): each JWT authenticator
/// short-circuits on a foreign issuer, so this tries them in order; the first
/// success wins and errors are aggregated when none succeeds.
pub struct UnionTokenAuthenticator(pub Vec<Arc<dyn TokenAuthenticator>>);

#[async_trait]
impl TokenAuthenticator for UnionTokenAuthenticator {
    async fn authenticate_token(&self, token: &str) -> AuthResult {
        let mut errs = vec![];
        for a in &self.0 {
            match a.authenticate_token(token).await {
                Ok(Some(r)) => return Ok(Some(r)),
                Ok(None) => {}
                Err(e) => errs.push(e),
            }
        }
        match errs.len() {
            0 => Ok(None),
            1 => Err(errs.remove(0)),
            _ => Err(format!("[{}]", errs.join(", "))),
        }
    }
}
