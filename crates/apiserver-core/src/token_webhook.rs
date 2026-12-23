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

use crate::authorization_webhook::{WebhookClientConfig, WebhookHttp};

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

/// The error of a non-2xx answer: its `Status` body when there is one.
fn status_error(response: &crate::authorization_webhook::WebhookResponse) -> ReviewError {
    let status: Value = serde_json::from_slice(&response.body).unwrap_or_default();
    let status = if status["kind"] == "Status" {
        status
    } else {
        Value::Null
    };
    let text = |field: &str| status[field].as_str().unwrap_or_default().to_string();
    let mut message = text("message");
    if message.is_empty() {
        message = format!("webhook returned HTTP {}", response.status);
    }
    let reason = text("reason");
    // `apierrors.SuggestsClientDelay` (errors.go:791-805) of the `Status`.
    let details = &status["details"];
    let status_delay = details.is_object()
        && (reason == "ServerTimeout" || details["retryAfterSeconds"].as_i64() > Some(0));
    // client-go's REST client retries a 429 / 5xx carrying `Retry-After`
    // whatever its body (rest/with_retry.go `IsNextRetry`).
    let header_delay = (response.status == 429 || response.status >= 500)
        && response
            .retry_after
            .as_deref()
            .is_some_and(|v| v.trim().parse::<u64>().is_ok());
    ReviewError {
        status_code: response.status,
        reason,
        message,
        suggests_client_delay: status_delay || header_delay,
        ..ReviewError::default()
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
