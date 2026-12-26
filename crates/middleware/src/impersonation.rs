//! The impersonation filters, ported from
//! `staging/src/k8s.io/apiserver/pkg/endpoints/filters/impersonation/`:
//! `WithImpersonation` (impersonation.go) and, behind the
//! `ConstrainedImpersonation` gate (server/config.go:1034-1040),
//! `WithConstrainedImpersonation` (constrained_impersonation.go, mode.go,
//! cache.go).

use crate::secure_serving::filters::forbidden_status;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{Authorizer, Decision, RequestAttributes};
use kubernetes_rs_validation_base::metav1::{is_dns1123_label, is_dns1123_subdomain};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tracing::debug;

const USER_HEADER: &str = "impersonate-user";
const GROUP_HEADER: &str = "impersonate-group";
const UID_HEADER: &str = "impersonate-uid";
const EXTRA_PREFIX: &str = "impersonate-extra-";

const AUTHENTICATION_GROUP: &str = "authentication.k8s.io";
const ALL_AUTHENTICATED: &str = "system:authenticated";
const ALL_UNAUTHENTICATED: &str = "system:unauthenticated";
const ANONYMOUS: &str = "system:anonymous";
/// `serviceaccount.NodeNameKey`.
const NODE_NAME_KEY: &str = "authentication.kubernetes.io/node-name";

/// The authorizer attributes of the request being made
/// (`filters.GetAuthorizerAttributes`), which constrained impersonation
/// authorizes against. Installed by the `RequestInfo` filter on a request
/// carrying [`requested`] headers; its user is ignored.
#[derive(Clone, Debug)]
pub struct RequestedAttributes(pub RequestAttributes);

/// The verb that allowed a constrained impersonation, for the audit event's
/// `authenticationMetadata.impersonationConstraint`.
#[derive(Clone, Debug)]
pub struct ImpersonationConstraint(pub String);

/// Whether the request asks to impersonate anyone.
pub fn requested(headers: &HeaderMap) -> bool {
    headers.contains_key(USER_HEADER)
}

/// "clear all the impersonation headers from the request", so nothing behind
/// the filter can tell that impersonation was used.
pub fn clear_impersonation_headers(headers: &mut HeaderMap) {
    let extra: Vec<_> = headers
        .keys()
        .filter(|name| name.as_str().starts_with(EXTRA_PREFIX))
        .cloned()
        .collect();
    for name in extra {
        headers.remove(name);
    }
    headers.remove(USER_HEADER);
    headers.remove(GROUP_HEADER);
    headers.remove(UID_HEADER);
}

/// Why a request that asked to impersonate is not served.
#[derive(Debug, Clone)]
pub enum ImpersonationError {
    BadRequest(String),
    /// The `metav1.Status` of `responsewriters.ForbiddenStatusError`.
    Forbidden(Box<serde_json::Value>),
    Internal(String),
}

impl IntoResponse for ImpersonationError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest(message) => crate::bad_request(&message),
            Self::Forbidden(status) => (StatusCode::FORBIDDEN, axum::Json(*status)).into_response(),
            Self::Internal(message) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Internal Server Error: {message}\n"),
            )
                .into_response(),
        }
    }
}

fn forbidden(attrs: &RequestAttributes, reason: &str) -> ImpersonationError {
    ImpersonationError::Forbidden(Box::new(forbidden_status(attrs, reason)))
}

/// `processImpersonationHeaders` (constrained_impersonation.go): the headers
/// as a raw user, without any defaulting. `None` when impersonation was not
/// attempted.
pub fn process_impersonation_headers(
    headers: &HeaderMap,
) -> Result<Option<UserInfo>, ImpersonationError> {
    // Go keeps header values as the bytes on the wire; a user here holds
    // UTF-8. Refuse other bytes: replacing them would name another identity.
    let text = |v: &axum::http::HeaderValue| {
        std::str::from_utf8(v.as_bytes())
            .map(str::to_string)
            .map_err(|_| {
                ImpersonationError::BadRequest(
                    "impersonation header values must be valid UTF-8".to_string(),
                )
            })
    };
    let first = |name: &str| headers.get(name).map(text).transpose();

    let username = first(USER_HEADER)?.unwrap_or_default();
    let uid = first(UID_HEADER)?.unwrap_or_default();
    let groups = headers
        .get_all(GROUP_HEADER)
        .iter()
        .map(text)
        .collect::<Result<Vec<_>, _>>()?;
    let mut extra: HashMap<String, Vec<String>> = HashMap::new();
    for (name, value) in headers {
        // `HeaderName` is already lower case.
        let Some(key) = name.as_str().strip_prefix(EXTRA_PREFIX) else {
            continue;
        };
        extra
            .entry(crate::percent_decode(key))
            .or_default()
            .push(text(value)?);
    }

    if username.is_empty() {
        if !uid.is_empty() || !groups.is_empty() || !extra.is_empty() {
            return Err(ImpersonationError::BadRequest(
                "requested impersonation without impersonating a user".to_string(),
            ));
        }
        return Ok(None);
    }
    Ok(Some(UserInfo {
        username,
        uid,
        groups,
        extra,
    }))
}

/// `serviceaccount.SplitUsername`.
fn split_service_account_username(username: &str) -> Option<(&str, &str)> {
    let (namespace, name) = username
        .strip_prefix("system:serviceaccount:")?
        .split_once(':')?;
    (is_dns1123_label(namespace).is_empty() && is_dns1123_subdomain(name).is_empty())
        .then_some((namespace, name))
}

/// `serviceaccount.MakeGroupNames`.
fn service_account_groups(namespace: &str) -> Vec<String> {
    vec![
        "system:serviceaccounts".to_string(),
        format!("system:serviceaccounts:{namespace}"),
    ]
}

/// `isNodeUsername`.
fn node_name(username: &str) -> Option<&str> {
    username
        .strip_prefix("system:node:")
        .filter(|name| is_dns1123_subdomain(name).is_empty())
}

fn attributes(
    requestor: &UserInfo,
    group: &str,
    verb: &str,
    resource: &str,
    name: &str,
) -> RequestAttributes {
    let mut attrs = RequestAttributes::new(requestor.clone(), verb, resource);
    attrs.api_group = group.to_string();
    attrs.api_version = "v1".to_string();
    attrs.name = Some(name.to_string()).filter(|n| !n.is_empty());
    attrs
}

/// The extras in a stable order.
fn sorted_extra(extra: &HashMap<String, Vec<String>>) -> Vec<(&String, &Vec<String>)> {
    let mut entries: Vec<_> = extra.iter().collect();
    entries.sort();
    entries
}

fn user_string(user: &UserInfo) -> String {
    let name = if user.username.is_empty() {
        "<empty>"
    } else {
        &user.username
    };
    if user.groups.is_empty() {
        name.to_string()
    } else {
        format!("{name}[{}]", user.groups.join(","))
    }
}

/// `WithImpersonation` (impersonation.go): every requested subject needs the
/// `impersonate` verb; returns the user to serve the request as.
pub async fn impersonate(
    authorizer: &dyn Authorizer,
    requestor: &UserInfo,
    wanted: &UserInfo,
) -> Result<UserInfo, ImpersonationError> {
    // `buildImpersonationRequests`: user, groups, extras, UID.
    let service_account = split_service_account_username(&wanted.username);
    let mut checks = Vec::new();
    checks.push(match service_account {
        Some((namespace, name)) => {
            let mut a = attributes(requestor, "", "impersonate", "serviceaccounts", name);
            a.namespace = Some(namespace.to_string());
            a
        }
        None => attributes(requestor, "", "impersonate", "users", &wanted.username),
    });
    for group in &wanted.groups {
        checks.push(attributes(requestor, "", "impersonate", "groups", group));
    }
    for (key, values) in sorted_extra(&wanted.extra) {
        for value in values {
            let mut a = attributes(
                requestor,
                AUTHENTICATION_GROUP,
                "impersonate",
                "userextras",
                value,
            );
            a.subresource = Some(key.clone());
            checks.push(a);
        }
    }
    if !wanted.uid.is_empty() {
        checks.push(attributes(
            requestor,
            AUTHENTICATION_GROUP,
            "impersonate",
            "uids",
            &wanted.uid,
        ));
    }

    for check in &checks {
        match authorizer.authorize(check).await {
            Ok(Decision::Allow) => {}
            Ok(Decision::Deny(reason)) => return Err(forbidden(check, &reason)),
            Err(e) => {
                debug!("Impersonation authorization error: {e}");
                return Err(forbidden(check, ""));
            }
        }
    }

    let mut user = wanted.clone();
    if user.groups.is_empty() {
        if let Some((namespace, _)) = service_account {
            user.groups = service_account_groups(namespace);
        }
    }
    let has = |groups: &[String], g: &str| groups.iter().any(|x| x == g);
    if user.username != ANONYMOUS {
        if !has(&user.groups, ALL_AUTHENTICATED) && !has(&user.groups, ALL_UNAUTHENTICATED) {
            user.groups.push(ALL_AUTHENTICATED.to_string());
        }
    } else if !has(&user.groups, ALL_UNAUTHENTICATED) {
        user.groups.push(ALL_UNAUTHENTICATED.to_string());
    }
    debug!(
        "{} is impersonating {}",
        user_string(requestor),
        user_string(&user)
    );
    Ok(user)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// `impersonatedUserInfo`.
#[derive(Debug, Clone)]
pub struct ImpersonatedUser {
    pub user: UserInfo,
    /// The verb that allowed it; empty for legacy impersonation.
    pub constraint: String,
}

type CacheKey = [u8; 32];

/// Same short TTL as `TokenSuccessCacheTTL` (cache.go).
const CACHE_TTL: Duration = Duration::from_secs(10);

/// `impersonationCache`: successful impersonations, for [`CACHE_TTL`].
#[derive(Default)]
struct ImpersonationCache(Mutex<CacheEntries>);

#[derive(Default)]
struct CacheEntries {
    entries: HashMap<CacheKey, (Instant, ImpersonatedUser)>,
    swept: Option<Instant>,
}

impl ImpersonationCache {
    fn get(&self, key: Option<CacheKey>) -> Option<ImpersonatedUser> {
        lock(&self.0)
            .entries
            .get(&key?)
            .filter(|(at, _)| at.elapsed() < CACHE_TTL)
            .map(|(_, user)| user.clone())
    }

    fn set(&self, key: Option<CacheKey>, user: &ImpersonatedUser) {
        let Some(key) = key else { return };
        let mut c = lock(&self.0);
        if c.swept.is_none_or(|at| at.elapsed() >= CACHE_TTL) {
            c.entries.retain(|_, (at, _)| at.elapsed() < CACHE_TTL);
            c.swept = Some(Instant::now());
        }
        c.entries.insert(key, (Instant::now(), user.clone()));
    }
}

/// `cacheKeyBuilder`: length-prefixed, so no two inputs share an encoding.
#[derive(Default)]
struct KeyBuilder(Sha256);

impl KeyBuilder {
    fn count(&mut self, n: usize) {
        self.0.update((n as u64).to_be_bytes());
    }

    fn string(&mut self, s: &str) {
        self.count(s.len());
        self.0.update(s.as_bytes());
    }

    fn strings(&mut self, values: &[String]) {
        self.count(values.len());
        for v in values {
            self.string(v);
        }
    }

    fn user(&mut self, u: &UserInfo) {
        self.string(&u.username);
        self.string(&u.uid);
        self.strings(&u.groups);
        self.count(u.extra.len());
        for (key, values) in sorted_extra(&u.extra) {
            self.string(key);
            self.strings(values);
        }
    }
}

/// `buildKey` for `skipAttributes`: the wanted user and the requestor.
fn user_key(wanted: &UserInfo, requestor: &UserInfo) -> CacheKey {
    let mut b = KeyBuilder::default();
    b.user(wanted);
    b.user(requestor);
    b.0.finalize().into()
}

/// `buildKey`: `None` (no caching) when a selector did not parse.
fn request_key(wanted: &UserInfo, a: &RequestAttributes) -> Option<CacheKey> {
    if a.field_selector_parsing_err.is_some() || a.label_selector_parsing_err.is_some() {
        return None;
    }
    let mut b = KeyBuilder::default();
    b.user(wanted);
    b.user(&a.user);
    b.string(&a.verb);
    b.string(a.namespace.as_deref().unwrap_or(""));
    b.string(&a.resource);
    b.string(a.subresource.as_deref().unwrap_or(""));
    b.string(a.name.as_deref().unwrap_or(""));
    b.string(&a.api_group);
    b.string(&a.api_version);
    b.count(usize::from(a.is_non_resource_request));
    b.string(a.path.as_deref().unwrap_or(""));
    b.string(&format!("{:?}", a.field_selector_requirements));
    b.string(&format!("{:?}", a.label_selector_requirements));
    Some(b.0.finalize().into())
}

/// `checkAuthorization`.
async fn check_authorization(
    authorizer: &dyn Authorizer,
    attrs: &RequestAttributes,
) -> Result<(), ImpersonationError> {
    let outcome = authorizer.authorize(attrs).await;
    debug!(?attrs, ?outcome, "Impersonation authorization check");
    match outcome {
        Ok(Decision::Allow) => Ok(()),
        Ok(Decision::Deny(reason)) => Err(forbidden(attrs, &reason)),
        Err(e) => Err(forbidden(attrs, &e.to_string())),
    }
}

/// The impersonation modes, in the order they are tried (`allImpersonationModes`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    AssociatedNode,
    ArbitraryNode,
    ServiceAccount,
    UserInfo,
    Legacy,
}

impl Mode {
    const ALL: [Self; 5] = [
        Self::AssociatedNode,
        Self::ArbitraryNode,
        Self::ServiceAccount,
        Self::UserInfo,
        Self::Legacy,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::AssociatedNode => "associated-node",
            Self::ArbitraryNode => "arbitrary-node",
            Self::ServiceAccount => "serviceaccount",
            Self::UserInfo => "user-info",
            Self::Legacy => "legacy",
        }
    }

    fn constrained(self) -> bool {
        self != Self::Legacy
    }

    fn verb(self) -> String {
        if self.constrained() {
            format!("impersonate:{}", self.name())
        } else {
            "impersonate".to_string()
        }
    }

    /// `constrainedImpersonationModeFilter`: whether the mode applies at all.
    /// The constrained node and service account modes take only a username.
    fn supports(self, wanted: &UserInfo, requestor: &UserInfo) -> bool {
        let only_username =
            wanted.uid.is_empty() && wanted.groups.is_empty() && wanted.extra.is_empty();
        let node = node_name(&wanted.username);
        let service_account = split_service_account_username(&wanted.username).is_some();
        match self {
            // `requesterAssociatedWithRequestedNodeUsername`.
            Self::AssociatedNode => {
                only_username
                    && split_service_account_username(&requestor.username).is_some()
                    && node.is_some_and(|node| {
                        matches!(requestor.extra.get(NODE_NAME_KEY).map(Vec::as_slice),
                            Some([value]) if value == node)
                    })
            }
            Self::ArbitraryNode => only_username && node.is_some(),
            Self::ServiceAccount => only_username && service_account,
            Self::UserInfo => node.is_none() && !service_account,
            Self::Legacy => true,
        }
    }

    /// `associatedNodeImpersonationAttributes`: the check and its cache entry
    /// hold for every node, so the node is dropped from both and only the
    /// names of the requestor's extras are kept.
    fn wrap(self, mut a: RequestAttributes) -> RequestAttributes {
        if self != Self::AssociatedNode {
            return a;
        }
        let mut keys: Vec<String> = a.user.extra.keys().cloned().collect();
        keys.sort();
        a.user.extra = HashMap::from([(
            "authentication.kubernetes.io/associated-node-keys".to_string(),
            keys,
        )]);
        if a.verb == "impersonate:associated-node" {
            a.name = Some("*".to_string());
        }
        a
    }
}

/// One mode with its two caches (`constrainedImpersonationModeState` around
/// `impersonationModeState`).
struct ModeState {
    mode: Mode,
    /// Keyed by the wanted user and the whole request.
    outer: ImpersonationCache,
    /// Keyed by the wanted user and the requestor.
    inner: ImpersonationCache,
}

/// `manyAuthorizationChecksInLoop`.
const MANY_CHECKS: usize = 4;

impl ModeState {
    async fn check(
        &self,
        authorizer: &dyn Authorizer,
        wanted: &UserInfo,
        request: &RequestAttributes,
    ) -> Result<Option<ImpersonatedUser>, ImpersonationError> {
        let mode = self.mode;
        if !mode.supports(wanted, &request.user) {
            return Ok(None);
        }
        let mut key_wanted = wanted.clone();
        if mode == Mode::AssociatedNode {
            key_wanted.username = "system:node:*".to_string();
        }
        let key_request = mode.wrap(request.clone());
        let inner_key = user_key(&key_wanted, &key_request.user);
        if !mode.constrained() {
            return self
                .check_user(authorizer, wanted, &request.user, inner_key)
                .await
                .map(Some);
        }

        let outer_key = request_key(&key_wanted, &key_request);
        let mut impersonated = match self.outer.get(outer_key) {
            Some(cached) => cached,
            None => {
                let mut on = request.clone();
                on.verb = format!("impersonate-on:{}:{}", mode.name(), request.verb);
                check_authorization(authorizer, &mode.wrap(on)).await?;
                let user = self
                    .check_user(authorizer, wanted, &request.user, inner_key)
                    .await?;
                self.outer.set(outer_key, &user);
                user
            }
        };
        // A cached associated-node result may be for another node.
        if mode == Mode::AssociatedNode {
            impersonated.user.username = wanted.username.clone();
        }
        Ok(Some(impersonated))
    }

    /// `impersonationModeState.check`: authorize each field of the wanted user.
    async fn check_user(
        &self,
        authorizer: &dyn Authorizer,
        wanted: &UserInfo,
        requestor: &UserInfo,
        key: CacheKey,
    ) -> Result<ImpersonatedUser, ImpersonationError> {
        let mode = self.mode;
        // Only constrained impersonation caches, to not change legacy behaviour.
        if mode.constrained() {
            if let Some(cached) = self.inner.get(Some(key)) {
                return Ok(cached);
            }
        }
        let mut actual = wanted.clone();
        self.authorize_username(authorizer, wanted, requestor, &mut actual)
            .await?;
        if !wanted.uid.is_empty() {
            let a = attributes(
                requestor,
                AUTHENTICATION_GROUP,
                &mode.verb(),
                "uids",
                &wanted.uid,
            );
            check_authorization(authorizer, &mode.wrap(a)).await?;
        }
        self.authorize_groups(authorizer, &wanted.groups, requestor)
            .await?;
        self.authorize_extra(authorizer, &wanted.extra, requestor)
            .await?;

        let marker = if actual.username == ANONYMOUS {
            Some(ALL_UNAUTHENTICATED)
        } else {
            (!actual.groups.iter().any(|g| g == ALL_UNAUTHENTICATED)).then_some(ALL_AUTHENTICATED)
        };
        if let Some(marker) = marker {
            if !actual.groups.iter().any(|g| g == marker) {
                actual.groups.push(marker.to_string());
            }
        }
        let impersonated = ImpersonatedUser {
            user: actual,
            constraint: if mode.constrained() {
                mode.verb()
            } else {
                String::new()
            },
        };
        if mode.constrained() {
            self.inner.set(Some(key), &impersonated);
        }
        Ok(impersonated)
    }

    /// `usernameAndGroupGV`.
    fn username_group(&self) -> &'static str {
        if self.mode.constrained() {
            AUTHENTICATION_GROUP
        } else {
            ""
        }
    }

    async fn authorize_username(
        &self,
        authorizer: &dyn Authorizer,
        wanted: &UserInfo,
        requestor: &UserInfo,
        actual: &mut UserInfo,
    ) -> Result<(), ImpersonationError> {
        let mode = self.mode;
        let username = &wanted.username;
        let mut a = attributes(
            requestor,
            self.username_group(),
            &mode.verb(),
            "users",
            username,
        );
        if mode.constrained() {
            if let Some(node) = node_name(username) {
                a.resource = "nodes".to_string();
                a.name = Some(node.to_string());
                // all nodes have a fixed group list in constrained impersonation
                actual.groups = vec!["system:nodes".to_string()];
            }
        }
        if let Some((namespace, name)) = split_service_account_username(username) {
            a.resource = "serviceaccounts".to_string();
            a.namespace = Some(namespace.to_string());
            a.name = Some(name.to_string());
            if wanted.groups.is_empty() {
                actual.groups = service_account_groups(namespace);
            }
        }
        check_authorization(authorizer, &mode.wrap(a)).await
    }

    async fn authorize_groups(
        &self,
        authorizer: &dyn Authorizer,
        groups: &[String],
        requestor: &UserInfo,
    ) -> Result<(), ImpersonationError> {
        if groups.is_empty() {
            return Ok(());
        }
        let mode = self.mode;
        let mut a = attributes(requestor, self.username_group(), &mode.verb(), "groups", "");
        if mode.constrained() {
            if groups.iter().any(String::is_empty) {
                return Err(forbidden(
                    &a,
                    "impersonating the empty string group is not allowed",
                ));
            }
            if groups.iter().any(|g| g == "system:masters") {
                a.name = Some("system:masters".to_string());
                return Err(forbidden(
                    &a,
                    "impersonating the system:masters group is not allowed",
                ));
            }
            // One wildcard check instead of many.
            if groups.len() >= MANY_CHECKS {
                a.name = Some("*".to_string());
                if check_authorization(authorizer, &mode.wrap(a.clone()))
                    .await
                    .is_ok()
                {
                    return Ok(());
                }
            }
        }
        for group in groups {
            a.name = Some(group.clone()).filter(|g| !g.is_empty());
            check_authorization(authorizer, &mode.wrap(a.clone())).await?;
        }
        Ok(())
    }

    async fn authorize_extra(
        &self,
        authorizer: &dyn Authorizer,
        extra: &HashMap<String, Vec<String>>,
        requestor: &UserInfo,
    ) -> Result<(), ImpersonationError> {
        if extra.is_empty() {
            return Ok(());
        }
        let mode = self.mode;
        let mut a = attributes(
            requestor,
            AUTHENTICATION_GROUP,
            &mode.verb(),
            "userextras",
            "",
        );
        if mode.constrained() {
            if let Err(e) = validate_extra(extra) {
                return Err(forbidden(&a, &e));
            }
            // `isLargeExtra`.
            let values: usize = extra.values().map(Vec::len).sum();
            if extra.len() >= MANY_CHECKS || values >= MANY_CHECKS {
                a.subresource = Some("*".to_string());
                a.name = Some("*".to_string());
                if check_authorization(authorizer, &mode.wrap(a.clone()))
                    .await
                    .is_ok()
                {
                    return Ok(());
                }
            }
        }
        for (key, values) in sorted_extra(extra) {
            a.subresource = Some(key.clone());
            for value in values {
                a.name = Some(value.clone()).filter(|v| !v.is_empty());
                check_authorization(authorizer, &mode.wrap(a.clone())).await?;
            }
        }
        Ok(())
    }
}

/// `validateExtra`: checks legacy impersonation does not make.
fn validate_extra(extra: &HashMap<String, Vec<String>>) -> Result<(), String> {
    for (key, values) in sorted_extra(extra) {
        if key.is_empty() {
            return Err("impersonating the empty string key in extra is not allowed".to_string());
        }
        if let Err(e) = validate_domain_prefixed_path(key) {
            return Err(format!(
                "impersonating an invalid key in extra is not allowed: extra.key: Invalid value: {e}"
            ));
        }
        if *key != key.to_lowercase() {
            return Err(format!(
                "impersonating a non-lowercase key in extra is not allowed: {key:?}"
            ));
        }
        if values.is_empty() {
            return Err("impersonating empty values in extra is not allowed".to_string());
        }
        if values.iter().any(String::is_empty) {
            return Err("impersonating the empty string value in extra is not allowed".to_string());
        }
    }
    Ok(())
}

/// `validation.IsDomainPrefixedPath` (apimachinery/pkg/util/validation);
/// the error is the offending value and why.
fn validate_domain_prefixed_path(value: &str) -> Result<(), String> {
    let Some((host, path)) = value
        .split_once('/')
        .filter(|(host, path)| !host.is_empty() && !path.is_empty())
    else {
        return Err(format!(
            "{value:?}: must be a domain-prefixed path (such as \"acme.io/foo\")"
        ));
    };
    if let Some(e) = is_dns1123_subdomain(host).first() {
        return Err(format!("{host:?}: {e}"));
    }
    // `httpPathFmt`
    if !path
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || "/-._~%!$&'()*+,;=:".contains(c))
    {
        return Err(format!("{path:?}: Invalid path"));
    }
    Ok(())
}

/// `modeIndexCache`'s size.
const MODE_INDEX_LIMIT: usize = 10_000;

/// `impersonationModesTracker` of `WithConstrainedImpersonation`: tries the
/// mode that last worked for the requestor first.
pub struct ImpersonationModesTracker {
    authorizer: Arc<dyn Authorizer>,
    modes: [ModeState; 5],
    /// Requestor name hash to mode index. It only orders the attempts.
    last_mode: Mutex<HashMap<CacheKey, usize>>,
}

impl ImpersonationModesTracker {
    pub fn new(authorizer: Arc<dyn Authorizer>) -> Self {
        Self {
            authorizer,
            modes: Mode::ALL.map(|mode| ModeState {
                mode,
                outer: ImpersonationCache::default(),
                inner: ImpersonationCache::default(),
            }),
            last_mode: Mutex::default(),
        }
    }

    /// `getImpersonatedUser`: `request` carries the requestor and the request
    /// being made.
    pub async fn impersonated_user(
        &self,
        wanted: &UserInfo,
        request: &RequestAttributes,
    ) -> Result<ImpersonatedUser, ImpersonationError> {
        let requestor: CacheKey = Sha256::digest(request.user.username.as_bytes()).into();
        let last = lock(&self.last_mode).get(&requestor).copied();
        let order: Vec<usize> = last.into_iter().chain(0..self.modes.len()).collect();
        let mut tried = HashSet::new();
        let mut first_error = None;
        for i in order {
            if !tried.insert(i) {
                continue;
            }
            match self.modes[i]
                .check(self.authorizer.as_ref(), wanted, request)
                .await
            {
                Ok(Some(impersonated)) => {
                    let mut cache = lock(&self.last_mode);
                    if cache.len() >= MODE_INDEX_LIMIT && !cache.contains_key(&requestor) {
                        cache.clear();
                    }
                    cache.insert(requestor, i);
                    debug!(
                        "{} is impersonating {}",
                        user_string(&request.user),
                        user_string(&impersonated.user)
                    );
                    return Ok(impersonated);
                }
                Ok(None) => {}
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
        }
        // Legacy supports every user, so there is an error; fail closed anyway.
        Err(first_error.unwrap_or_else(|| {
            ImpersonationError::Internal("all impersonation modes failed".to_string())
        }))
    }
}
