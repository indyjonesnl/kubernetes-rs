//! [`ServiceAccountTokenApi`] over an [`ApiClient`]: the core/v1 calls of
//! `getOrCreateServiceAccount` and `constructClient`
//! (`staging/src/k8s.io/controller-manager/pkg/clientbuilder/client_builder_dynamic.go:182-245`).

use super::sa_token_source::{ServiceAccountTokenApi, TokenRequestResult};
use async_trait::async_trait;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::resources::authentication::{TokenRequest, TokenRequestSpec};
use kubernetes_rs_common::resources::{Namespace, ServiceAccount};
use std::sync::Arc;
use std::time::Duration;

pub struct ApiServiceAccountTokenApi {
    client: Arc<ApiClient>,
}

impl ApiServiceAccountTokenApi {
    pub fn new(client: Arc<ApiClient>) -> Self {
        Self { client }
    }

    fn sa_path(namespace: &str, name: &str) -> String {
        format!("/api/v1/namespaces/{namespace}/serviceaccounts/{name}")
    }
}

/// `status.expirationTimestamp - now` (clamped at zero), the "lifetime" that
/// `tokenSourceImpl.Token` computes (:211-218).
pub fn lifetime_until(expiration_timestamp: &str, now: chrono::DateTime<chrono::Utc>) -> Duration {
    chrono::DateTime::parse_from_rfc3339(expiration_timestamp)
        .ok()
        .and_then(|t| (t.with_timezone(&chrono::Utc) - now).to_std().ok())
        .unwrap_or_default()
}

/// The `TokenRequest` body `constructClient` sends (:200-205): only the
/// requested `expirationSeconds`.
pub fn token_request(expiration_seconds: i64) -> TokenRequest {
    TokenRequest {
        api_version: "authentication.k8s.io/v1".into(),
        kind: "TokenRequest".into(),
        metadata: Default::default(),
        spec: TokenRequestSpec {
            expiration_seconds: Some(expiration_seconds),
            ..Default::default()
        },
        status: None,
    }
}

#[async_trait]
impl ServiceAccountTokenApi for ApiServiceAccountTokenApi {
    async fn get_or_create_service_account(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<(), String> {
        let path = Self::sa_path(namespace, name);
        match self.client.get::<ServiceAccount>(&path).await {
            Ok(_) => return Ok(()),
            Err(GetError::NotFound(_)) => {}
            Err(e) => return Err(e.to_string()),
        }
        // Create the namespace if we can't verify it exists; tolerate errors,
        // the component may lack namespace creation permission (:253-259).
        if let Err(GetError::NotFound(_)) = self
            .client
            .get::<Namespace>(&format!("/api/v1/namespaces/{namespace}"))
            .await
        {
            let (code, res) = self
                .client
                .post_with_status::<_, serde_json::Value>(
                    "/api/v1/namespaces",
                    &Namespace::new(namespace),
                )
                .await;
            if let Err(e) = res {
                if code != 409 {
                    tracing::warn!("create non-exist namespace {namespace} failed:{e}");
                }
            }
        }
        let sa = ServiceAccount::new(name, namespace);
        let (code, res) = self
            .client
            .post_with_status::<_, serde_json::Value>(
                &format!("/api/v1/namespaces/{namespace}/serviceaccounts"),
                &sa,
            )
            .await;
        match res {
            Ok(_) => Ok(()),
            // Racing to init and someone else created it: re-fetch (:268-271).
            Err(_) if code == 409 => self
                .client
                .get::<ServiceAccount>(&path)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        }
    }

    async fn create_token(
        &self,
        namespace: &str,
        name: &str,
        expiration_seconds: i64,
    ) -> Result<TokenRequestResult, String> {
        let out: TokenRequest = self
            .client
            .post(
                &format!("{}/token", Self::sa_path(namespace, name)),
                &token_request(expiration_seconds),
            )
            .await
            .map_err(|e| format!("{e:#}"))?;
        let status = out.status.ok_or("token request returned no status")?;
        Ok(TokenRequestResult {
            lifetime: lifetime_until(&status.expiration_timestamp, chrono::Utc::now()),
            echoed_expiration: out.spec.expiration_seconds,
            token: status.token,
        })
    }
}
