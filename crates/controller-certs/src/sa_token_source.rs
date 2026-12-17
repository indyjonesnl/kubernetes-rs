//! Per-controller ServiceAccount token source.
//!
//! Port of `tokenSourceImpl.Token` and `constructClient`
//! (`staging/src/k8s.io/controller-manager/pkg/clientbuilder/client_builder_dynamic.go:182-245`),
//! the TokenRequest half of `NewDynamicClientBuilder`, which
//! `--use-service-account-credentials` selects
//! (`cmd/kube-controller-manager/app/controllermanager.go:764-770`).
//!
//! The API calls sit behind [`ServiceAccountTokenApi`] so the retry, lifetime
//! pinning and leeway rules are testable without a server; wiring a real
//! client and per-controller `ApiClient`s is a follow-up.

use std::time::{Duration, Instant};

use async_trait::async_trait;

/// `defaultExpirationSeconds` (client_builder_dynamic.go:45).
pub const DEFAULT_EXPIRATION_SECONDS: i64 = 3600;
/// Default `leewayPercent` of `NewDynamicClientBuilder` (:85): refresh when
/// 20% of the lifetime remains.
pub const DEFAULT_LEEWAY_PERCENT: i64 = 20;
/// Tokens are never treated as shorter-lived than this (:219-223).
const MIN_TOKEN_LIFETIME: Duration = Duration::from_secs(10 * 60);

/// What the token source needs from the core/v1 client.
#[async_trait]
pub trait ServiceAccountTokenApi: Send + Sync {
    /// `getOrCreateServiceAccount` (:247-): the ServiceAccount exists
    /// afterwards (creating the namespace if absent, tolerating failure).
    async fn get_or_create_service_account(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<(), String>;

    /// `ServiceAccounts(ns).CreateToken` with `spec.expirationSeconds`.
    /// Returns the token and the server-reported lifetime
    /// (`status.expirationTimestamp - now`), or an error. A `None`
    /// `spec_expiration_seconds` in the response is reported as `Ok` with
    /// `echoed_expiration: None`.
    async fn create_token(
        &self,
        namespace: &str,
        name: &str,
        expiration_seconds: i64,
    ) -> Result<TokenRequestResult, String>;
}

/// The parts of a `TokenRequest` response used by [`SaTokenSource::token`].
#[derive(Debug, Clone)]
pub struct TokenRequestResult {
    pub token: String,
    /// `status.expirationTimestamp - now`.
    pub lifetime: Duration,
    /// `spec.expirationSeconds` as echoed back.
    pub echoed_expiration: Option<i64>,
}

/// A bearer token and the instant to refresh it (`oauth2.Token.Expiry`,
/// already reduced by the leeway).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaToken {
    pub access_token: String,
    pub expiry: Instant,
    /// When the token itself stops being valid (no leeway). Used by the
    /// background refresher to stop serving a token it failed to replace.
    pub valid_until: Instant,
    /// When the background refresher should replace the token: the leeway
    /// applied to the token's real lifetime, never later than `expiry`.
    /// (Upstream has no equivalent: it refreshes lazily at `expiry`.)
    pub refresh_at: Instant,
}

/// `tokenSourceImpl`.
pub struct SaTokenSource<A: ServiceAccountTokenApi> {
    api: A,
    namespace: String,
    service_account_name: String,
    expiration_seconds: i64,
    leeway_percent: i64,
}

impl<A: ServiceAccountTokenApi> SaTokenSource<A> {
    pub fn new(api: A, namespace: &str, service_account_name: &str) -> Self {
        Self {
            api,
            namespace: namespace.to_string(),
            service_account_name: service_account_name.to_string(),
            expiration_seconds: DEFAULT_EXPIRATION_SECONDS,
            leeway_percent: DEFAULT_LEEWAY_PERCENT,
        }
    }

    /// `NewTestDynamicClientBuilder` (:93).
    pub fn with_lifetime(mut self, expiration_seconds: i64, leeway_percent: i64) -> Self {
        self.expiration_seconds = expiration_seconds;
        self.leeway_percent = leeway_percent;
        self
    }

    /// `tokenSourceImpl.Token`. Retries get-or-create-SA + CreateToken with
    /// `wait.Backoff{Duration: 500ms, Factor: 2, Steps: 4}` (:189-194).
    pub async fn token(&self) -> Result<SaToken, String> {
        let mut delay = Duration::from_millis(500);
        let mut result = None;
        for step in 0..4 {
            let attempt = async {
                self.api
                    .get_or_create_service_account(&self.namespace, &self.service_account_name)
                    .await
                    .map_err(|e| format!("get or create service account failed: {e}"))?;
                self.api
                    .create_token(
                        &self.namespace,
                        &self.service_account_name,
                        self.expiration_seconds,
                    )
                    .await
                    .map_err(|e| format!("get token failed: {e}"))
            }
            .await;
            match attempt {
                Ok(tr) => {
                    result = Some(tr);
                    break;
                }
                Err(e) => {
                    tracing::warn!("{e}");
                    if step < 3 {
                        tokio::time::sleep(delay).await;
                        delay *= 2;
                    }
                }
            }
        }
        let tr = result.ok_or_else(|| {
            format!(
                "failed to get token for {}/{}: timed out waiting for the condition",
                self.namespace, self.service_account_name
            )
        })?;
        if tr.echoed_expiration.is_none() {
            return Err("nil pointer of expiration in token request".to_string());
        }
        // Possible clock skew: pin to the minimum token lifetime (:219-223).
        let lifetime = tr.lifetime.max(MIN_TOKEN_LIFETIME);
        let leeway = lifetime.mul_f64(self.leeway_percent as f64 / 100.0);
        let now = Instant::now();
        let real_leeway = tr.lifetime.mul_f64(self.leeway_percent as f64 / 100.0);
        let expiry = now + lifetime - leeway;
        Ok(SaToken {
            access_token: tr.token,
            expiry,
            valid_until: now + tr.lifetime,
            refresh_at: expiry.min(now + tr.lifetime - real_leeway),
        })
    }
}

/// `serviceaccount.MakeUsername` (apiserver/pkg/authentication/serviceaccount).
pub fn make_username(namespace: &str, name: &str) -> String {
    format!("system:serviceaccount:{namespace}:{name}")
}
