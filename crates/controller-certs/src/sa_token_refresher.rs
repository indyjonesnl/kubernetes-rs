//! Keeps a per-controller ServiceAccount token fresh for a synchronous
//! client-side `TokenSource`.
//!
//! Upstream wraps `tokenSourceImpl` in `oauth2.ReuseTokenSource`
//! (`staging/src/k8s.io/controller-manager/pkg/clientbuilder/
//! client_builder_dynamic.go:171-181`), which refreshes lazily, inside the
//! request that finds the token expired. Our `ApiClient` reads its token
//! source synchronously (`kubernetes_rs_client::token_source::TokenSource`),
//! so the refresh runs in a background task instead and the client reads the
//! last good token. Deliberate deviation: when a refresh fails the previous
//! token stays in use and the refresh is retried, but only while the token is
//! still valid. Once it has expired `token()` returns an error, as
//! `oauth2.ReuseTokenSource` does when refreshing an expired token fails
//! (golang.org/x/oauth2 `reuseTokenSource.Token`: valid cached token, else
//! `source.Token()` and its error).

use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use kubernetes_rs_client::token_source::{Token, TokenSource};

use crate::sa_token_source::{SaToken, SaTokenSource, ServiceAccountTokenApi};

/// How long to wait before retrying a failed refresh.
pub const REFRESH_RETRY: Duration = Duration::from_secs(10);

/// The latest token, readable synchronously.
pub struct SharedSaToken {
    current: RwLock<SaToken>,
}

impl SharedSaToken {
    pub fn new(initial: SaToken) -> Self {
        Self {
            current: RwLock::new(initial),
        }
    }

    pub fn set(&self, t: SaToken) {
        *self.current.write().unwrap() = t;
    }

    /// When the held token should be refreshed.
    pub fn refresh_at(&self) -> Instant {
        self.current.read().unwrap().refresh_at
    }
}

impl TokenSource for SharedSaToken {
    fn token(&self) -> Result<Token, String> {
        let t = self.current.read().unwrap();
        if Instant::now() >= t.valid_until {
            return Err("ServiceAccount token expired and could not be refreshed".to_string());
        }
        Ok(Token {
            access_token: t.access_token.clone(),
            expiry: t.expiry,
        })
    }
}

/// Fetch the first token (failing like `constructClient` when none can be
/// obtained), then refresh it in the background until the returned handle's
/// last reference is dropped.
pub async fn start_refresher<A>(source: SaTokenSource<A>) -> Result<Arc<SharedSaToken>, String>
where
    A: ServiceAccountTokenApi + 'static,
{
    let shared = Arc::new(SharedSaToken::new(source.token().await?));
    let weak = Arc::downgrade(&shared);
    tokio::spawn(async move {
        loop {
            let Some(shared) = weak.upgrade() else {
                return;
            };
            let wait = shared
                .refresh_at()
                .saturating_duration_since(Instant::now());
            drop(shared);
            tokio::time::sleep(wait).await;
            let next = match source.token().await {
                Ok(t) => t,
                Err(e) => {
                    tracing::warn!("ServiceAccount token refresh failed: {e}");
                    tokio::time::sleep(REFRESH_RETRY).await;
                    continue;
                }
            };
            // A token that is already due on arrival (the API reported an
            // expiration at or before now) must not make this loop spin:
            // back off like a failed refresh. Upstream never hits this: it
            // pins the lifetime to 10 minutes (client_builder_dynamic.go:219-223).
            let already_due = next.refresh_at <= Instant::now();
            match weak.upgrade() {
                Some(shared) => shared.set(next),
                None => return,
            }
            if already_due {
                tracing::warn!("ServiceAccount token was already due for refresh on arrival");
                tokio::time::sleep(REFRESH_RETRY).await;
            }
        }
    });
    Ok(shared)
}
