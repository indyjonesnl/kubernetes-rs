//! `--authentication-config`: the structured `AuthenticationConfiguration` types and loader.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/apis/apiserver/`:
//! `types.go` (internal types), `v1/types.go` (wire tags; `v1alpha1` and `v1beta1` are
//! field-for-field identical and `v1/defaults.go` has no authentication defaults) and from
//! `pkg/kubeapiserver/options/authentication.go:888-917` (`loadAuthenticationConfig`,
//! `loadAuthenticationConfigFromData`) and `validation/validation.go:47` (`ValidateAuthenticationConfiguration`).

use crate::authorization_config::{each_item, go_io_error, unknown_fields};

const GROUP: &str = "apiserver.config.k8s.io";
const VERSIONS: [&str; 3] = ["v1alpha1", "v1beta1", "v1"];
const KIND: &str = "AuthenticationConfiguration";
/// Scheme name as printed in kube-apiserver builds (`load.go` scheme var).
const SCHEME_NAME: &str = "k8s.io/apiserver/pkg/apis/apiserver/load/load.go:32";

/// `apiserver.AuthenticationConfiguration`.
#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct AuthenticationConfiguration {
    pub jwt: Vec<JwtAuthenticator>,
    pub anonymous: Option<AnonymousAuthConfig>,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct AnonymousAuthConfig {
    pub enabled: bool,
    pub conditions: Vec<AnonymousAuthCondition>,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct AnonymousAuthCondition {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct JwtAuthenticator {
    pub issuer: Issuer,
    pub claim_validation_rules: Vec<ClaimValidationRule>,
    pub claim_mappings: ClaimMappings,
    pub user_validation_rules: Vec<UserValidationRule>,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct Issuer {
    pub url: String,
    #[serde(rename = "discoveryURL")]
    pub discovery_url: Option<String>,
    #[serde(rename = "certificateAuthority")]
    pub certificate_authority: String,
    pub audiences: Vec<String>,
    #[serde(rename = "audienceMatchPolicy")]
    pub audience_match_policy: String,
    #[serde(rename = "egressSelectorType")]
    pub egress_selector_type: String,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ClaimValidationRule {
    pub claim: String,
    pub required_value: String,
    pub expression: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct ClaimMappings {
    pub username: PrefixedClaimOrExpression,
    pub groups: PrefixedClaimOrExpression,
    pub uid: ClaimOrExpression,
    pub extra: Vec<ExtraMapping>,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct PrefixedClaimOrExpression {
    pub claim: String,
    pub prefix: Option<String>,
    pub expression: String,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct ClaimOrExpression {
    pub claim: String,
    pub expression: String,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ExtraMapping {
    pub key: String,
    pub value_expression: String,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Deserialize)]
#[serde(default)]
pub struct UserValidationRule {
    pub expression: String,
    pub message: String,
}

const TOP_KEYS: [&str; 4] = ["apiVersion", "kind", "jwt", "anonymous"];
const ANON_KEYS: [&str; 2] = ["enabled", "conditions"];
const JWT_KEYS: [&str; 4] = [
    "issuer",
    "claimValidationRules",
    "claimMappings",
    "userValidationRules",
];
const ISSUER_KEYS: [&str; 6] = [
    "url",
    "discoveryURL",
    "certificateAuthority",
    "audiences",
    "audienceMatchPolicy",
    "egressSelectorType",
];
const CLAIM_RULE_KEYS: [&str; 4] = ["claim", "requiredValue", "expression", "message"];
const MAPPING_KEYS: [&str; 4] = ["username", "groups", "uid", "extra"];
const PREFIXED_KEYS: [&str; 3] = ["claim", "prefix", "expression"];
const CLAIM_EXPR_KEYS: [&str; 2] = ["claim", "expression"];
const EXTRA_KEYS: [&str; 2] = ["key", "valueExpression"];
const USER_RULE_KEYS: [&str; 2] = ["expression", "message"];

fn leaf(keys: &'static [&'static str]) -> impl Fn(&serde_yaml::Value, &str, &mut Vec<String>) {
    move |v, p, out| unknown_fields(v, p, keys, out, |_, _, _, _| {})
}

fn strict_errors(doc: &serde_yaml::Value) -> Vec<String> {
    let mut out = Vec::new();
    unknown_fields(
        doc,
        "",
        &TOP_KEYS,
        &mut out,
        |key, val, full, out| match key {
            "jwt" => each_item(val, full, out, |j, p, out| {
                unknown_fields(j, p, &JWT_KEYS, out, |key, val, full, out| match key {
                    "issuer" => unknown_fields(val, full, &ISSUER_KEYS, out, |_, _, _, _| {}),
                    "claimValidationRules" => each_item(val, full, out, leaf(&CLAIM_RULE_KEYS)),
                    "userValidationRules" => each_item(val, full, out, leaf(&USER_RULE_KEYS)),
                    "claimMappings" => {
                        unknown_fields(val, full, &MAPPING_KEYS, out, |key, val, full, out| {
                            match key {
                                "username" | "groups" => {
                                    unknown_fields(val, full, &PREFIXED_KEYS, out, |_, _, _, _| {})
                                }
                                "uid" => unknown_fields(
                                    val,
                                    full,
                                    &CLAIM_EXPR_KEYS,
                                    out,
                                    |_, _, _, _| {},
                                ),
                                "extra" => each_item(val, full, out, leaf(&EXTRA_KEYS)),
                                _ => {}
                            }
                        })
                    }
                    _ => {}
                })
            }),
            "anonymous" => unknown_fields(val, full, &ANON_KEYS, out, |key, val, full, out| {
                if key == "conditions" {
                    each_item(val, full, out, leaf(&["path"]));
                }
            }),
            _ => {}
        },
    );
    out
}

/// `loadAuthenticationConfigFromData` (authentication.go:901-917): empty data is an error;
/// otherwise the strict universal decoder (kind/apiVersion required, registered GVK,
/// unknown fields a `strict decoding error`).
pub fn load_from_data(data: &[u8]) -> Result<AuthenticationConfiguration, String> {
    if data.is_empty() {
        return Err("empty config data".to_string());
    }
    let text = String::from_utf8_lossy(data);
    let doc: serde_yaml::Value = serde_yaml::from_str(&text)
        .map_err(|e| format!("couldn't get version/kind; json parse error: {e}"))?;
    let field = |name: &str| {
        doc.get(name)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    let (kind, api_version) = (field("kind"), field("apiVersion"));
    if kind.is_empty() {
        return Err(format!("Object 'Kind' is missing in '{text}'"));
    }
    if api_version.is_empty() {
        return Err(format!("Object 'apiVersion' is missing in '{text}'"));
    }
    let registered = kind == KIND
        && VERSIONS
            .iter()
            .any(|v| api_version == format!("{GROUP}/{v}"));
    if !registered {
        return Err(format!(
            "no kind {kind:?} is registered for version {api_version:?} in scheme {SCHEME_NAME:?}"
        ));
    }
    let unknown = strict_errors(&doc);
    if !unknown.is_empty() {
        return Err(format!("strict decoding error: {}", unknown.join(", ")));
    }
    serde_yaml::from_value(doc)
        .map_err(|e| format!("couldn't get version/kind; json parse error: {e}"))
}

/// `loadAuthenticationConfig` (authentication.go:888-899): the file's contents are returned
/// with the configuration.
pub fn load_from_file(path: &str) -> Result<(AuthenticationConfiguration, String), String> {
    let data = std::fs::read(path).map_err(|e| format!("open {path}: {}", go_io_error(&e)))?;
    let config = load_from_data(&data)?;
    Ok((config, String::from_utf8_lossy(&data).into_owned()))
}

// ------------------------------------------------------------------ validation

/// `field.Required`.
fn required(path: &str, msg: &str) -> String {
    if msg.is_empty() {
        format!("{path}: Required value")
    } else {
        format!("{path}: Required value: {msg}")
    }
}

/// `field.Invalid` for a string value.
fn invalid(path: &str, value: &str, msg: &str) -> String {
    format!("{path}: Invalid value: {value:?}: {msg}")
}

/// `field.Duplicate`.
fn duplicate(path: &str, value: &str) -> String {
    format!("{path}: Duplicate value: {value:?}")
}

/// `validateURL` (validation.go:158-184).
fn validate_url(url: &str, path: &str) -> Vec<String> {
    let mut errs = vec![];
    let (scheme, rest) = match url.split_once("://") {
        Some((s, r)) => (s, r),
        None => {
            // `url.Parse` accepts scheme-less strings; the scheme check reports it.
            errs.push(invalid(path, url, "URL scheme must be https"));
            return errs;
        }
    };
    if scheme != "https" {
        errs.push(invalid(path, url, "URL scheme must be https"));
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.contains('@') {
        errs.push(invalid(
            path,
            url,
            "URL must not contain a username or password",
        ));
    }
    let after_authority = &rest[authority.len()..];
    let before_fragment = after_authority.split('#').next().unwrap_or("");
    if let Some((_, q)) = before_fragment.split_once('?') {
        if !q.is_empty() {
            errs.push(invalid(path, url, "URL must not contain a query"));
        }
    }
    if let Some((_, f)) = after_authority.split_once('#') {
        if !f.is_empty() {
            errs.push(invalid(path, url, "URL must not contain a fragment"));
        }
    }
    errs
}

/// `compileClaimsCELExpression`/`compileUserCELExpression` (validation.go:625-640):
/// the expression must compile.
fn compile_error(expr: &str, path: &str) -> Option<String> {
    kubernetes_rs_common::cel_struct::compile(expr)
        .err()
        .map(|e| invalid(path, expr, &format!("compilation failed: {e}")))
}

/// `usesEmailClaim` / `usesEmailVerifiedClaim` (validation.go:443-532): a
/// `claims.<name>` or `claims["<name>"]` selection in the expression.
fn uses_claim(expr: &str, name: &str) -> bool {
    let dot = format!("claims.{name}");
    let mut from = 0;
    while let Some(i) = expr[from..].find(&dot) {
        let end = from + i + dot.len();
        let next = expr[end..].chars().next();
        if !next.is_some_and(|c| c.is_alphanumeric() || c == '_') {
            return true;
        }
        from = end;
    }
    expr.contains(&format!("claims[\"{name}\"]")) || expr.contains(&format!("claims['{name}']"))
}

/// `IsDomainPrefixedPath` (apimachinery validation.go:96-118), minus the
/// DNS-1123 / path character-class detail beyond the structure.
fn domain_prefixed_path_error(key: &str, path: &str) -> Option<String> {
    if key.is_empty() {
        return Some(required(path, ""));
    }
    match key.split_once('/') {
        Some((d, p)) if !d.is_empty() && !p.is_empty() => None,
        _ => Some(invalid(
            path,
            key,
            "must be a domain-prefixed path (such as \"acme.io/foo\")",
        )),
    }
}

fn is_kubernetes_domain_prefix(key: &str) -> bool {
    let prefix = key.split_once('/').map(|(d, _)| d).unwrap_or("");
    prefix == "kubernetes.io"
        || prefix.ends_with(".kubernetes.io")
        || prefix == "k8s.io"
        || prefix.ends_with(".k8s.io")
}

/// `validatePrefixClaimOrExpression` (validation.go:548-578) without
/// compiling the expression.
fn validate_prefixed(
    m: &PrefixedClaimOrExpression,
    path: &str,
    claim_or_expression_required: bool,
) -> Vec<String> {
    let mut errs = vec![];
    if !m.expression.is_empty() && !m.claim.is_empty() {
        errs.push(invalid(path, "", "claim and expression can't both be set"));
    } else if m.expression.is_empty() && m.claim.is_empty() && claim_or_expression_required {
        errs.push(required(path, "claim or expression is required"));
    } else if !m.expression.is_empty() {
        if let Some(p) = &m.prefix {
            errs.push(invalid(
                &format!("{path}.prefix"),
                p,
                "may not be specified when expression is set",
            ));
        }
        errs.extend(compile_error(&m.expression, &format!("{path}.expression")));
    } else if !m.claim.is_empty() && m.prefix.is_none() {
        errs.push(required(
            &format!("{path}.prefix"),
            "prefix is required when claim is set. It can be set to an empty string to disable prefixing",
        ));
    }
    errs
}

/// `ValidateAuthenticationConfiguration` (validation.go:47-93) with the
/// `StructuredAuthenticationConfiguration` gate on (GA in 1.35). CEL
/// expressions are compiled (not type-checked: result types are checked when
/// evaluated).
pub fn validate_authentication_configuration(c: &AuthenticationConfiguration) -> Vec<String> {
    let mut errs = vec![];
    if c.jwt.len() > 64 {
        errs.push(format!(
            "jwt: Too many: {}: must have at most 64 items",
            c.jwt.len()
        ));
        return errs;
    }
    let mut seen_issuers: Vec<&str> = vec![];
    let mut seen_discovery: Vec<&str> = vec![];
    for (i, a) in c.jwt.iter().enumerate() {
        let p = format!("jwt[{i}]");
        errs.extend(validate_jwt_authenticator(a, &p));
        if seen_issuers.contains(&a.issuer.url.as_str()) {
            errs.push(duplicate(&format!("{p}.issuer.url"), &a.issuer.url));
        }
        seen_issuers.push(&a.issuer.url);
        if let Some(d) = a.issuer.discovery_url.as_deref().filter(|d| !d.is_empty()) {
            if seen_discovery.contains(&d) {
                errs.push(duplicate(&format!("{p}.issuer.discoveryURL"), d));
            }
            seen_discovery.push(d);
        }
    }
    if let Some(a) = &c.anonymous {
        if !a.enabled && !a.conditions.is_empty() {
            errs.push(format!(
                "anonymous.conditions: Invalid value: {:?}: enabled should be set to true when conditions are defined",
                a.conditions.iter().map(|c| c.path.as_str()).collect::<Vec<_>>()
            ));
        }
    }
    errs
}

/// `validateJWTAuthenticator` (validation.go:99-116).
fn validate_jwt_authenticator(a: &JwtAuthenticator, p: &str) -> Vec<String> {
    let mut errs = vec![];
    // validateIssuer (:118)
    let ip = format!("{p}.issuer");
    let iss = &a.issuer;
    if iss.url.is_empty() {
        errs.push(required(&format!("{ip}.url"), ""));
    } else {
        errs.extend(validate_url(&iss.url, &format!("{ip}.url")));
    }
    if let Some(d) = iss.discovery_url.as_deref().filter(|d| !d.is_empty()) {
        let dp = format!("{ip}.discoveryURL");
        if !iss.url.is_empty() && iss.url.trim_end_matches('/') == d.trim_end_matches('/') {
            errs.push(invalid(&dp, d, "discoveryURL must be different from URL"));
        }
        errs.extend(validate_url(d, &dp));
    }
    // validateAudiences (:186)
    let ap = format!("{ip}.audiences");
    if iss.audiences.is_empty() {
        errs.push(required(&ap, &format!("at least one {ap} is required")));
    } else {
        let mut seen: Vec<&str> = vec![];
        for (i, aud) in iss.audiences.iter().enumerate() {
            if aud.is_empty() {
                errs.push(required(&format!("{ap}[{i}]"), ""));
            }
            if seen.contains(&aud.as_str()) {
                errs.push(duplicate(&format!("{ap}[{i}]"), aud));
            }
            seen.push(aud);
        }
        let pol = iss.audience_match_policy.as_str();
        let pp = format!("{ip}.audienceMatchPolicy");
        if iss.audiences.len() > 1 && pol != "MatchAny" {
            errs.push(invalid(
                &pp,
                pol,
                "audienceMatchPolicy must be MatchAny for multiple audiences",
            ));
        }
        if iss.audiences.len() == 1 && !pol.is_empty() && pol != "MatchAny" {
            errs.push(invalid(
                &pp,
                pol,
                "audienceMatchPolicy must be empty or MatchAny for single audience",
            ));
        }
    }
    // validateEgressSelector (:234)
    let es = iss.egress_selector_type.as_str();
    if !es.is_empty() && es != "controlplane" && es != "cluster" {
        errs.push(invalid(
            &format!("{ip}.egressSelectorType"),
            es,
            "egress selector must be either controlplane or cluster",
        ));
    }

    // validateClaimValidationRules (:259)
    let mut seen_claims: Vec<&str> = vec![];
    let mut seen_exprs: Vec<&str> = vec![];
    for (i, r) in a.claim_validation_rules.iter().enumerate() {
        let rp = format!("{p}.claimValidationRules[{i}]");
        if !r.claim.is_empty() && !r.expression.is_empty() {
            errs.push(invalid(
                &rp,
                &r.claim,
                "claim and expression can't both be set",
            ));
        } else if r.claim.is_empty() && r.expression.is_empty() {
            errs.push(required(&rp, "claim or expression is required"));
        } else if !r.claim.is_empty() {
            if !r.message.is_empty() {
                errs.push(invalid(
                    &format!("{rp}.message"),
                    &r.message,
                    "may not be specified when claim is set",
                ));
            }
            if seen_claims.contains(&r.claim.as_str()) {
                errs.push(duplicate(&format!("{rp}.claim"), &r.claim));
            }
            seen_claims.push(&r.claim);
        } else {
            if !r.required_value.is_empty() {
                errs.push(invalid(
                    &format!("{rp}.requiredValue"),
                    &r.required_value,
                    "may not be specified when expression is set",
                ));
            }
            if seen_exprs.contains(&r.expression.as_str()) {
                errs.push(duplicate(&format!("{rp}.expression"), &r.expression));
                continue;
            }
            seen_exprs.push(&r.expression);
            errs.extend(compile_error(&r.expression, &format!("{rp}.expression")));
        }
    }

    // validateClaimMappings (:319): username, groups, uid
    let mp = format!("{p}.claimMappings");
    errs.extend(validate_prefixed(
        &a.claim_mappings.username,
        &format!("{mp}.username"),
        true,
    ));
    errs.extend(validate_prefixed(
        &a.claim_mappings.groups,
        &format!("{mp}.groups"),
        false,
    ));
    let uid = &a.claim_mappings.uid;
    if !uid.claim.is_empty() && !uid.expression.is_empty() {
        errs.push(invalid(
            &format!("{mp}.uid"),
            "",
            "claim and expression can't both be set",
        ));
    }
    if uid.claim.is_empty() && !uid.expression.is_empty() {
        errs.extend(compile_error(
            &uid.expression,
            &format!("{mp}.uid.expression"),
        ));
    }
    let mut seen_extra: Vec<&str> = vec![];
    for (i, e) in a.claim_mappings.extra.iter().enumerate() {
        let xp = format!("{mp}.extra[{i}]");
        errs.extend(domain_prefixed_path_error(&e.key, &format!("{xp}.key")));
        if e.key != e.key.to_lowercase() {
            errs.push(invalid(&format!("{xp}.key"), &e.key, "must be lowercase"));
        }
        if is_kubernetes_domain_prefix(&e.key) {
            errs.push(invalid(
                &format!("{xp}.key"),
                &e.key,
                "k8s.io, kubernetes.io and their subdomains are reserved for Kubernetes use",
            ));
        }
        if seen_extra.contains(&e.key.as_str()) {
            errs.push(duplicate(&format!("{xp}.key"), &e.key));
            continue;
        }
        seen_extra.push(&e.key);
        if e.value_expression.is_empty() {
            errs.push(required(&format!("{xp}.valueExpression"), ""));
            continue;
        }
        errs.extend(compile_error(
            &e.value_expression,
            &format!("{xp}.valueExpression"),
        ));
    }

    // validateClaimMappings (:412-422): claims.email needs claims.email_verified
    let uname = &a.claim_mappings.username.expression;
    if uses_claim(uname, "email") {
        let verified = uses_claim(uname, "email_verified")
            || a.claim_mappings
                .extra
                .iter()
                .any(|e| uses_claim(&e.value_expression, "email_verified"))
            || a.claim_validation_rules
                .iter()
                .any(|r| uses_claim(&r.expression, "email_verified"));
        if !verified {
            errs.push(invalid(
                &format!("{mp}.username.expression"),
                uname,
                "claims.email_verified must be used in claimMappings.username.expression or claimMappings.extra[*].valueExpression or claimValidationRules[*].expression when claims.email is used in claimMappings.username.expression",
            ));
        }
    }

    // validateUserValidationRules (:580)
    let mut seen: Vec<&str> = vec![];
    for (i, r) in a.user_validation_rules.iter().enumerate() {
        let rp = format!("{p}.userValidationRules[{i}]");
        if r.expression.is_empty() {
            errs.push(required(&format!("{rp}.expression"), ""));
            continue;
        }
        if seen.contains(&r.expression.as_str()) {
            errs.push(duplicate(&format!("{rp}.expression"), &r.expression));
            continue;
        }
        seen.push(&r.expression);
        errs.extend(compile_error(&r.expression, &format!("{rp}.expression")));
    }
    errs
}
