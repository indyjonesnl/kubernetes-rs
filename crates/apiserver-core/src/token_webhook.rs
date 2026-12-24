//! The client of `--authentication-token-webhook-config-file`: a
//! `NewGenericWebhook` client like the authorization and audit webhooks'
//! (`tokenReviewInterfaceFromConfig`,
//! apiserver/plugin/pkg/authenticator/token/webhook/webhook.go).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use kubernetes_rs_middleware::secure_serving::authn::{
    cached_webhook_token_authenticator, TokenAuthenticator,
};
use kubernetes_rs_middleware::secure_serving::webhook::{Backoff, ReviewClient, ReviewError};
use serde_json::Value;

use crate::authorization_webhook::{status_error, WebhookClientConfig, WebhookHttp};

/// The generic webhook client of `TokenReview`: every review is POSTed to the
/// kubeconfig's `cluster.server`.
struct GenericReviewClient {
    config: WebhookClientConfig,
    http: WebhookHttp,
}

#[async_trait]
impl ReviewClient for GenericReviewClient {
    async fn create(&self, _path: &str, review: &Value) -> Result<Value, ReviewError> {
        let response = self
            .http
            .post_json(&self.config, review)
            .await
            .map_err(|e| ReviewError {
                connection_reset: e.connection_reset,
                message: e.message,
                ..ReviewError::default()
            })?;
        if !(200..300).contains(&response.status) {
            return Err(status_error(&response));
        }
        serde_json::from_slice(&response.body).map_err(|e| ReviewError {
            status_code: response.status,
            message: format!("decoding webhook response: {e}"),
            ..ReviewError::default()
        })
    }
}

/// `newWebhookTokenAuthenticator` (pkg/kubeapiserver/authenticator/config.go:402-416):
/// `webhookutil.LoadKubeconfig` with `config.CustomDial`, the egress
/// selector's control-plane dialer, so call this once that is installed.
pub fn new_webhook_token_authenticator(
    config_file: &str,
    version: &str,
    cache_ttl: Duration,
    retry_backoff: Backoff,
    implicit_auds: Vec<String>,
) -> Result<Arc<dyn TokenAuthenticator>, String> {
    let config = WebhookClientConfig::load(Path::new(config_file)).map_err(|e| format!("{e:#}"))?;
    let http = WebhookHttp::for_config(&config).map_err(|e| format!("{e:#}"))?;
    cached_webhook_token_authenticator(
        Arc::new(GenericReviewClient { config, http }),
        version,
        cache_ttl,
        retry_backoff,
        implicit_auds,
    )
}
