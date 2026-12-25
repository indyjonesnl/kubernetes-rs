//! `--authentication-config` automatic reload.
//!
//! Ported from the reload loop of `BuiltInAuthenticationOptions.ApplyTo`
//! (pkg/kubeapiserver/options/authentication.go:754-830) and
//! `authenticationConfigUpdater` (pkg/kubeapiserver/authenticator/config.go:300-370).
//! Only the `jwt` authenticators are replaced; `anonymous` must not change.

use crate::authentication_config::{self as ac, AnonymousAuthConfig, AuthenticationConfiguration};
use crate::authentication_config_metrics as metrics;
use crate::oidc_authenticator::{
    egress_dialer, OidcAuthenticator, OidcOptions, UnionTokenAuthenticator,
};
use crate::oidc_metrics;
use async_trait::async_trait;
use kubernetes_rs_apiserver_core::authorization_reload::watch_until;
use kubernetes_rs_apiserver_core::egress_selector::EgressSelector;
use kubernetes_rs_middleware::secure_serving::authn::{AuthResult, TokenAuthenticator};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::time::Instant;
use tracing::{error, info};

/// `UpdateAuthenticationConfigTimeout` (authentication.go:81-83).
const UPDATE_TIMEOUT: Duration = Duration::from_secs(60);
/// The health poll of `updateAuthenticationConfig` (config.go:321).
const HEALTH_INTERVAL: Duration = Duration::from_secs(10);
/// `filesystem.WatchUntil`'s poll interval (authentication.go:768).
const RELOAD_INTERVAL: Duration = Duration::from_secs(60);
/// How long replaced authenticators keep serving in-flight requests, and the
/// wait before their metrics go (config.go:345, :354).
const RETIRE_AFTER: Duration = Duration::from_secs(60);
const DELETE_AFTER: Duration = Duration::from_secs(30);

/// `jwtAuthenticatorWithCancel`: the authenticators of one configuration.
struct JwtAuthenticators {
    members: Vec<Arc<OidcAuthenticator>>,
    union: UnionTokenAuthenticator,
}

impl JwtAuthenticators {
    /// `newJWTAuthenticator` (config.go:257-296).
    fn new(
        config: &AuthenticationConfiguration,
        egress_selector: Option<&EgressSelector>,
        api_server_id: &str,
    ) -> Result<Self, String> {
        let mut members = vec![];
        for jwt in &config.jwt {
            let dialer = egress_dialer(&jwt.issuer.egress_selector_type, egress_selector)?;
            let mut options = OidcOptions::from_jwt_authenticator(jwt)?;
            options.api_server_id = api_server_id.to_string();
            members.push(Arc::new(OidcAuthenticator::from_options_with_dialer(
                options, dialer,
            )?));
        }
        let union = UnionTokenAuthenticator(
            members
                .iter()
                .map(|m| m.clone() as Arc<dyn TokenAuthenticator>)
                .collect(),
        );
        Ok(Self { members, union })
    }

    fn retire(&self) {
        self.members.iter().for_each(|m| m.retire());
    }

    async fn health_check(&self) -> Result<(), String> {
        let mut errs = vec![];
        for member in &self.members {
            if let Err(e) = member.health_check().await {
                errs.push(e);
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(errs.join(", "))
        }
    }
}

/// The JWT authenticator of the token chain, replaced on reload
/// (`jwtAuthenticatorPtr`, config.go:173-193).
pub struct ReloadableJwtAuthenticator(RwLock<Arc<JwtAuthenticators>>);

impl ReloadableJwtAuthenticator {
    fn current(&self) -> Arc<JwtAuthenticators> {
        self.0.read().unwrap().clone()
    }
}

#[async_trait]
impl TokenAuthenticator for ReloadableJwtAuthenticator {
    async fn authenticate_token(&self, token: &str) -> AuthResult {
        self.current().union.authenticate_token(token).await
    }
}

/// What the reload loop keeps between two changes of the file.
pub struct AuthenticationConfigReloader {
    file: String,
    api_server_id: String,
    /// `trackedAuthenticationConfigData`.
    tracked_data: String,
    /// `originalFileAnonymousConfig`.
    anonymous: Option<AnonymousAuthConfig>,
    service_account_issuers: Vec<String>,
    egress_selector: Option<Arc<EgressSelector>>,
    authenticator: Arc<ReloadableJwtAuthenticator>,
    update_timeout: Duration,
    health_interval: Duration,
    retire_after: Duration,
    delete_after: Duration,
}

impl AuthenticationConfigReloader {
    /// Build the authenticators of `config`, read from `file` as `data` and
    /// already validated.
    pub fn new(
        file: String,
        api_server_id: String,
        config: &AuthenticationConfiguration,
        data: String,
        service_account_issuers: Vec<String>,
        egress_selector: Option<Arc<EgressSelector>>,
    ) -> Result<Self, String> {
        let initial = JwtAuthenticators::new(config, egress_selector.as_deref(), &api_server_id)?;
        Ok(Self {
            file,
            api_server_id,
            tracked_data: data,
            anonymous: config.anonymous.clone(),
            service_account_issuers,
            egress_selector,
            authenticator: Arc::new(ReloadableJwtAuthenticator(RwLock::new(Arc::new(initial)))),
            update_timeout: UPDATE_TIMEOUT,
            health_interval: HEALTH_INTERVAL,
            retire_after: RETIRE_AFTER,
            delete_after: DELETE_AFTER,
        })
    }

    /// Shorten the wait for new authenticators to become healthy.
    pub fn with_update_timeout(mut self, timeout: Duration, interval: Duration) -> Self {
        self.update_timeout = timeout;
        self.health_interval = interval;
        self
    }

    /// Shorten the grace periods of replaced authenticators.
    pub fn with_retirement_delays(mut self, retire: Duration, delete: Duration) -> Self {
        self.retire_after = retire;
        self.delete_after = delete;
        self
    }

    /// The authenticator to put in the chain.
    pub fn authenticator(&self) -> Arc<ReloadableJwtAuthenticator> {
        self.authenticator.clone()
    }

    /// Reload on every change of the file, and every minute, until `stop`
    /// completes (`ctx.Done()`, authentication.go:763-829).
    pub fn spawn(
        mut self,
        stop: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> tokio::task::JoinHandle<()> {
        metrics::register_metrics();
        metrics::record_last_config_info(&self.api_server_id, &self.tracked_data);
        // One stored permit: changes during a reload cause one more.
        let changed = Arc::new(tokio::sync::Notify::new());
        let notify = changed.clone();
        let watcher = watch_until(
            self.file.clone().into(),
            RELOAD_INTERVAL,
            || true,
            move || notify.notify_one(),
            |e| error!("watching authentication config file: {e}"),
        );
        let worker = async move {
            loop {
                changed.notified().await;
                self.check_file().await;
            }
        };
        tokio::spawn(async move {
            tokio::select! {
                _ = stop => {}
                _ = async { tokio::join!(watcher, worker) } => {}
            }
        })
    }

    /// One pass of the reload handler (authentication.go:770-826).
    pub async fn check_file(&mut self) {
        let bytes = match std::fs::read(&self.file) {
            Ok(b) => b,
            Err(e) => {
                error!("failed to read authentication config file: {e}");
                // Not tracked: it may resolve as we keep retrying.
                metrics::record_automatic_reload_failure(&self.api_server_id);
                return;
            }
        };
        let data = String::from_utf8_lossy(&bytes).into_owned();
        if data == self.tracked_data {
            return;
        }
        let config = match ac::load_from_data(&bytes) {
            Ok(c) => c,
            Err(e) => return self.reject(data, &format!("failed to load: {e}")),
        };
        let mut errs =
            ac::validate_authentication_configuration(&config, &self.service_account_issuers);
        if config.anonymous != self.anonymous {
            errs.push("anonymous: Forbidden: changed from initial configuration file".into());
        }
        if !errs.is_empty() {
            return self.reject(data, &format!("failed to validate: {}", errs.join(", ")));
        }
        if let Err(e) = self.update(&config).await {
            error!("failed to update authentication config: {e}");
            // Not tracked: the issuer may become reachable.
            metrics::record_automatic_reload_failure(&self.api_server_id);
            return;
        }
        info!("reloaded authentication config");
        metrics::record_automatic_reload_success(&self.api_server_id, &data);
        self.tracked_data = data;
    }

    /// The content can never become valid: track it so it is not retried.
    fn reject(&mut self, data: String, why: &str) {
        error!("authentication config: {why}");
        metrics::record_automatic_reload_failure(&self.api_server_id);
        self.tracked_data = data;
    }

    /// `updateAuthenticationConfig` (config.go:314-340): the new
    /// authenticators replace the old ones once all are healthy.
    async fn update(&self, config: &AuthenticationConfiguration) -> Result<(), String> {
        let next =
            JwtAuthenticators::new(config, self.egress_selector.as_deref(), &self.api_server_id)?;
        let deadline = Instant::now() + self.update_timeout;
        let mut last = String::new();
        loop {
            match tokio::time::timeout_at(deadline, next.health_check()).await {
                Ok(Ok(())) => break,
                Ok(Err(e)) => last = e,
                Err(_) => {}
            }
            let now = Instant::now();
            if now >= deadline {
                next.retire();
                return Err(format!("[{last}, context deadline exceeded]"));
            }
            tokio::time::sleep_until(deadline.min(now + self.health_interval)).await;
        }
        let old = std::mem::replace(&mut *self.authenticator.0.write().unwrap(), Arc::new(next));
        self.retire_later(old, config);
        Ok(())
    }

    /// config.go:344-364: after a grace period stop the replaced
    /// authenticators recording, then delete the series of removed issuers.
    fn retire_later(&self, old: Arc<JwtAuthenticators>, config: &AuthenticationConfiguration) {
        let removed: Vec<String> = old
            .members
            .iter()
            .map(|m| m.issuer_url())
            .filter(|url| config.jwt.iter().all(|j| j.issuer.url != *url))
            .map(str::to_string)
            .collect();
        let (retire_after, delete_after) = (self.retire_after, self.delete_after);
        let api_server_id = self.api_server_id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(retire_after).await;
            old.retire();
            // for fetches that passed the check before the retirement
            tokio::time::sleep(delete_after).await;
            for issuer in removed {
                oidc_metrics::delete_jwks_fetch_metrics(&issuer, &api_server_id);
            }
        });
    }
}
