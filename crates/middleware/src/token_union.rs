//! The API server's union of token authenticators behind its token cache:
//! `tokencache.New(tokenunion.New(..), true, TokenSuccessCacheTTL,
//! TokenFailureCacheTTL)` (pkg/kubeapiserver/authenticator/config.go:202-208).
//! Both the authentication filter and TokenReview authenticate through it.

use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_storage::StorageBackend;

use crate::secure_serving::authn::{CacheRecord, TokenCache};
use crate::{
    authenticate_loopback, authenticate_non_service_account_token, authenticate_static_token,
    validate_service_account_token, AuthObservations,
};

/// `TokenSuccessCacheTTL` (pkg/kubeapiserver/options/authentication.go:168).
pub const TOKEN_SUCCESS_CACHE_TTL: Duration = Duration::from_secs(10);
/// `TokenFailureCacheTTL` (authentication.go:169): failures are not cached.
pub const TOKEN_FAILURE_CACHE_TTL: Duration = Duration::ZERO;

/// What the union answered for one token.
pub struct UnionRecord {
    /// The user and the response audiences, or the errors of the
    /// authenticators that claimed the token (empty when none did).
    pub result: Result<(UserInfo, Vec<String>), Vec<String>>,
    /// The audit annotations and warnings recorded while authenticating,
    /// replayed on every cache hit (cached_token_authenticator.go:117-129).
    pub observations: AuthObservations,
}

impl CacheRecord for UnionRecord {
    fn authenticated(&self) -> bool {
        self.result.is_ok()
    }
    fn errored(&self) -> bool {
        matches!(&self.result, Err(errors) if !errors.is_empty())
    }
    fn failed(error: String) -> Self {
        Self {
            result: Err(vec![error]),
            observations: AuthObservations::default(),
        }
    }
}

/// The token cache of one API server.
pub struct TokenUnionCache(Arc<TokenCache<UnionRecord>>);

impl Default for TokenUnionCache {
    fn default() -> Self {
        Self(Arc::new(TokenCache::new(
            true,
            TOKEN_SUCCESS_CACHE_TTL,
            TOKEN_FAILURE_CACHE_TTL,
        )))
    }
}

/// Authenticate `token` for a request limited to `audiences`. `cache` is
/// `None` only for a server assembled without one.
pub async fn authenticate_token_union(
    tm: &Arc<TokenManager>,
    storage: &Arc<StorageBackend>,
    cache: Option<&TokenUnionCache>,
    token: &str,
    audiences: &[String],
) -> Arc<UnionRecord> {
    // The loopback token is in front of the cache.
    if let Some(found) = authenticate_loopback(token, tm.api_audiences(), audiences) {
        return Arc::new(UnionRecord {
            result: Ok(found),
            observations: AuthObservations::default(),
        });
    }
    let fetch = union(
        tm.clone(),
        storage.clone(),
        token.to_string(),
        audiences.to_vec(),
    );
    match cache {
        Some(cache) => cache.0.authenticate(audiences, token, fetch).await,
        None => Arc::new(fetch.await),
    }
}

/// The token authenticators in `config.go:134-200` order; the first to accept
/// the token wins.
async fn union(
    tm: Arc<TokenManager>,
    storage: Arc<StorageBackend>,
    token: String,
    audiences: Vec<String>,
) -> UnionRecord {
    let mut observations = AuthObservations::default();
    let api_audiences = tm.api_audiences();
    // The token file is the first authenticator of the union (config.go:134).
    if let Some(found) = authenticate_static_token(&token, api_audiences, &audiences) {
        return UnionRecord {
            result: Ok(found),
            observations,
        };
    }
    // jwt.go:383-387 observes a legacy token before the audience check, so
    // one rejected for its audience is still annotated and counted.
    let authenticated = tm.authenticate_token_observed(
        &token,
        Some(audiences.as_slice()).filter(|a| !a.is_empty()),
        &mut |claims| observations.observe_legacy_token(&claims.sub),
    );
    let failure = match authenticated {
        // A JWT that decodes is not sufficient: the ServiceAccount and every
        // bound object must still exist (`validator.Validate`,
        // claims.go:144-263).
        Ok((claims, matched)) => match validate_service_account_token(
            &storage,
            &token,
            &claims,
            tm.service_account_lookup(),
            &mut observations,
        )
        .await
        {
            Ok(()) => {
                return UnionRecord {
                    result: Ok((UserInfo::from_service_account_claims(&claims), matched)),
                    observations,
                }
            }
            Err(e) => e,
        },
        Err(e) => e.to_string(),
    };
    // The ServiceAccount authenticator's error (empty when it did not claim
    // the token) is aggregated with the others'.
    let mut errors = vec![tm.authenticator_error_text(&token, &failure)];
    errors.retain(|e| !e.is_empty());
    let result = authenticate_non_service_account_token(
        &storage,
        &token,
        api_audiences,
        &audiences,
        &mut errors,
    )
    .await
    .ok_or(errors);
    UnionRecord {
        result,
        observations,
    }
}
