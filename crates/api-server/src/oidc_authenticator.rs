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
//! `RemoteKeySet`, fetched lazily and re-fetched when a token names an
//! unknown `kid`.
//!
//! Not in this slice (tracked in the follow-up issue): CEL claim mappings and
//! validation rules, `--authentication-config`, distributed claims, the
//! authenticator health check and metrics, UID/extra mappings, ES512 (not
//! supported by the JWT library).

use async_trait::async_trait;
use base64::Engine;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_middleware::secure_serving::authn::{AuthResult, Response, TokenAuthenticator};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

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
    pub cel: CelMappings,
    pub required_claims: BTreeMap<String, String>,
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
        for a in signing_algs {
            algs.push(parse_algorithm(a)?);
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
            audiences: vec![client_id.to_string()],
            username_claim: username_claim.to_string(),
            username_prefix: prefix,
            groups_claim: groups_claim.to_string(),
            groups_prefix: groups_prefix.to_string(),
            uid_claim: String::new(),
            ca_pem,
            signing_algs: algs,
            cel: CelMappings::default(),
            required_claims: req,
        })
    }
}

impl OidcOptions {
    /// An `AuthenticationConfiguration` `JWTAuthenticator` (claim mappings
    /// only; CEL expressions are rejected before this is called). Signing
    /// algorithms: with a config file every known algorithm is allowed
    /// (`ret.OIDCSigningAlgs = oidc.AllValidSigningAlgorithms()`,
    /// authentication.go:526-529), minus the ones this build cannot verify.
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
            cel,
            required_claims,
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
        "ES512" => return Err("--oidc-signing-algs ES512 is not supported by this build".into()),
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
    /// The current key set. `refresh` forces a re-fetch (unknown `kid`).
    async fn keys(&self, refresh: bool) -> Result<JwkSet, String>;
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
    client: reqwest::Client,
    cache: Mutex<Option<(JwkSet, Instant)>>,
}

/// Minimum spacing between forced re-fetches, so unknown-`kid` tokens cannot
/// turn the api-server into a request amplifier against the issuer.
const MIN_REFRESH: Duration = Duration::from_secs(5);

impl DiscoveryKeys {
    pub fn new(issuer: &str, ca_pem: Option<&[u8]>) -> Result<Self, String> {
        let mut b = reqwest::Client::builder().timeout(Duration::from_secs(30));
        if let Some(pem) = ca_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|e| format!("oidc: invalid CA bundle: {e}"))?;
            for c in certs {
                b = b.add_root_certificate(c);
            }
        }
        Ok(Self {
            issuer: issuer.to_string(),
            client: b.build().map_err(|e| e.to_string())?,
            cache: Mutex::new(None),
        })
    }

    async fn fetch(&self) -> Result<JwkSet, String> {
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.issuer.trim_end_matches('/')
        );
        let doc: Value = self
            .client
            .get(&url)
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|e| format!("oidc: discovery {url}: {e}"))?
            .json()
            .await
            .map_err(|e| format!("oidc: parse discovery document: {e}"))?;
        // `oidc.NewProvider`: the document's issuer must equal the configured one.
        if doc["issuer"].as_str() != Some(self.issuer.as_str()) {
            return Err(format!(
                "oidc: issuer did not match the issuer returned by provider, expected {:?} got {:?}",
                self.issuer,
                doc["issuer"].as_str().unwrap_or("")
            ));
        }
        let jwks_uri = doc["jwks_uri"]
            .as_str()
            .ok_or("oidc: discovery document has no jwks_uri")?;
        self.client
            .get(jwks_uri)
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|e| format!("oidc: get keys {jwks_uri}: {e}"))?
            .json::<JwkSet>()
            .await
            .map_err(|e| format!("oidc: failed to decode keys: {e}"))
    }
}

#[async_trait]
impl KeySource for DiscoveryKeys {
    async fn keys(&self, refresh: bool) -> Result<JwkSet, String> {
        let mut cache = self.cache.lock().await;
        if let Some((set, at)) = cache.as_ref() {
            if !refresh || at.elapsed() < MIN_REFRESH {
                return Ok(set.clone());
            }
        }
        let set = self.fetch().await?;
        *cache = Some((set.clone(), Instant::now()));
        Ok(set)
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
    programs: HashMap<String, Result<kubernetes_rs_common::cel_struct::CompiledExpression, String>>,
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
            .map(|e| (e.clone(), kubernetes_rs_common::cel_struct::compile(e)))
            .collect();
        Self {
            opts,
            keys,
            programs,
        }
    }

    /// The discovery-backed authenticator `--oidc-*` builds.
    pub fn from_options(opts: OidcOptions) -> Result<Self, String> {
        let keys = DiscoveryKeys::new(&opts.issuer_url, opts.ca_pem.as_deref())?;
        Ok(Self::new(opts, Arc::new(keys)))
    }

    /// Evaluate the precompiled `expr` with `var` bound to `val` (`claims` or
    /// `user`). Takes `&self` and no lock: the program is shared and
    /// immutable, the activation is per call.
    fn eval_cel(&self, expr: &str, var: &str, val: &Value) -> Result<cel::Value, String> {
        use kubernetes_rs_common::cel_struct;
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
            kubernetes_rs_common::cel::json_to_cel_value(val).map_err(|e| e.to_string())?,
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

    async fn verify(&self, token: &str) -> Result<Value, String> {
        let header = jsonwebtoken::decode_header(token).map_err(|e| format!("{e}"))?;
        if !self.opts.signing_algs.contains(&header.alg) {
            return Err(format!(
                "oidc: id token signed with unsupported algorithm, expected {:?} got {:?}",
                self.opts.signing_algs, header.alg
            ));
        }
        let mut set = self.keys.keys(false).await?;
        let find = |set: &JwkSet| {
            match &header.kid {
                Some(kid) => set.find(kid).cloned(),
                // a token without `kid` can only be matched when there is one key
                None if set.keys.len() == 1 => set.keys.first().cloned(),
                None => None,
            }
        };
        let mut jwk = find(&set);
        if jwk.is_none() {
            set = self.keys.keys(true).await?;
            jwk = find(&set);
        }
        let jwk = jwk.ok_or_else(|| {
            format!(
                "failed to verify signature: no matching key for kid {:?}",
                header.kid.as_deref().unwrap_or("")
            )
        })?;
        let key = DecodingKey::from_jwk(&jwk).map_err(|e| format!("{e}"))?;
        let mut v = Validation::new(header.alg);
        // go-oidc verifies issuer, audience (any of the token's), expiry and the
        // signature; it does not check `nbf` and applies no leeway.
        v.set_issuer(&[self.opts.issuer_url.as_str()]);
        v.set_audience(&self.opts.audiences);
        v.leeway = 0;
        v.validate_nbf = false;
        v.set_required_spec_claims(&["exp", "iss", "aud"]);
        jsonwebtoken::decode::<Value>(token, &key, &v)
            .map(|d| d.claims)
            .map_err(|e| match e.kind() {
                jsonwebtoken::errors::ErrorKind::InvalidAudience => {
                    format!("oidc: expected audience in {:?}", self.opts.audiences)
                }
                _ => format!("{e}"),
            })
    }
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
    /// `jwtAuthenticator.AuthenticateToken` (oidc.go:860-972).
    async fn authenticate_token(&self, token: &str) -> AuthResult {
        if !has_correct_issuer(&self.opts.issuer_url, token) {
            return Ok(None);
        }
        let c = self
            .verify(token)
            .await
            .map_err(|e| format!("oidc: verify token: {e}"))?;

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
