//! Bootstrap signer.
//!
//! Ported from `pkg/controller/bootstrap/bootstrapsigner.go` (release-1.35)
//! and wired as `newBootstrapSignerController`
//! (`cmd/kube-controller-manager/app/bootstrap.go:30-53`): it signs the
//! `kube-public/cluster-info` ConfigMap's `kubeconfig` with a detached JWS
//! (`jws-kubeconfig-<token-id>`) per signing-enabled bootstrap token Secret
//! in `kube-system`. Upstream registers it `isDisabledByDefault: true`, so
//! here it is opt-in too (`--bootstrap-signer-controller`).
//!
//! Ported 1:1: `signConfigMap`, `getTokens`, `listSecrets`,
//! `validateSecretForSigning` (`pkg/controller/bootstrap/util.go`),
//! `jws.ComputeDetachedSignature`
//! (`staging/src/k8s.io/cluster-bootstrap/token/jws/jws.go`; HS256 compact
//! JWS with protected header `{"alg":"HS256","kid":"<id>"}`, payload part
//! stripped) and the `bootstrapsecretutil` helpers `ParseName`, `GetData`,
//! `GetExpiration` (`cluster-bootstrap/util/secrets/secrets.go`). Like
//! upstream, a signing failure is logged and the empty signature is still
//! stored.
//!
//! Work loop ported 1:1: `syncQueue` is a rate-limited queue named
//! `bootstrap_signer_queue` holding the single ConfigMap key
//! `<namespace>/<name>` (`NewSigner`); `Run` services it with
//! `serviceConfigMapQueue` (Get, `signConfigMap`, Done; the queue is only ever
//! `Add`ed to, never `AddRateLimited`/`Forget`). `updateConfigMap` does not log
//! Conflict or NotFound.
//!
//! The queue is poked as upstream's informer handlers do (no resync by
//! default): Add/Update of the ConfigMap, and Add/Update/Delete of a bootstrap
//! token Secret, here from storage watches redone when one ends.
//!
//! Deviations (storage seam instead of informers):
//! - Upstream reads both objects from its listers, which cannot fail. Here a
//!   failed read leaves the ConfigMap as it is and the sync is retried, rate
//!   limited.
//! - Upstream's `Update` carries the resourceVersion read from the lister;
//!   the cloned ConfigMap carries it here too.
//! - Upstream's informer filters secrets by type; here the `kube-system`
//!   secrets are listed and filtered by type.

use anyhow::Result;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use hmac::{Hmac, Mac};
use kubernetes_rs_common::resources::{ConfigMap, Secret};
use kubernetes_rs_storage::{build_key, build_prefix, Storage, WatchEvent, WorkQueue};
use sha2::Sha256;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info};

use kubernetes_rs_controller_support::bootstrap_secret_util::{get_data, has_expired, parse_name};
pub use kubernetes_rs_controller_support::bootstrap_secret_util::{
    BOOTSTRAP_TOKEN_EXPIRATION_KEY, BOOTSTRAP_TOKEN_ID_KEY, BOOTSTRAP_TOKEN_SECRET_KEY,
    BOOTSTRAP_TOKEN_SECRET_PREFIX, BOOTSTRAP_TOKEN_USAGE_SIGNING_KEY, SECRET_TYPE_BOOTSTRAP_TOKEN,
};
/// `bootstrapapi.ConfigMapClusterInfo`.
pub const CONFIG_MAP_CLUSTER_INFO: &str = "cluster-info";
/// `bootstrapapi.KubeConfigKey`.
pub const KUBECONFIG_KEY: &str = "kubeconfig";
/// `bootstrapapi.JWSSignatureKeyPrefix`.
pub const JWS_SIGNATURE_KEY_PREFIX: &str = "jws-kubeconfig-";
/// `api.NamespacePublic`, `DefaultSignerOptions().ConfigMapNamespace`.
pub const NAMESPACE_PUBLIC: &str = "kube-public";
/// `api.NamespaceSystem`, `DefaultSignerOptions().TokenSecretNamespace`.
pub const NAMESPACE_SYSTEM: &str = "kube-system";
/// The pause before watching again after a watch ends or fails.
const RELIST_DELAY: Duration = Duration::from_secs(1);
/// `syncQueue`'s name (bootstrapsigner.go, `NewSigner`).
pub const QUEUE_NAME: &str = "bootstrap_signer_queue";

/// `SignerOptions` (`DefaultSignerOptions()` values by default).
#[derive(Debug, Clone)]
pub struct SignerOptions {
    pub config_map_namespace: String,
    pub config_map_name: String,
    pub token_secret_namespace: String,
}

impl Default for SignerOptions {
    /// `DefaultSignerOptions`.
    fn default() -> Self {
        Self {
            config_map_namespace: NAMESPACE_PUBLIC.into(),
            config_map_name: CONFIG_MAP_CLUSTER_INFO.into(),
            token_secret_namespace: NAMESPACE_SYSTEM.into(),
        }
    }
}

/// `jws.ComputeDetachedSignature`: HS256 compact JWS of `content`, keyed by
/// `token_secret`, header `{"alg":"HS256","kid":token_id}`, with the payload
/// segment removed (`stripContent`: `parts[0] + ".." + parts[2]`).
pub fn compute_detached_signature(
    content: &str,
    token_id: &str,
    token_secret: &str,
) -> Result<String, String> {
    let header = format!(
        "{{\"alg\":\"HS256\",\"kid\":{}}}",
        serde_json::to_string(token_id).map_err(|e| e.to_string())?
    );
    let protected = URL_SAFE_NO_PAD.encode(header);
    let payload = URL_SAFE_NO_PAD.encode(content);
    let mut mac = Hmac::<Sha256>::new_from_slice(token_secret.as_bytes())
        .map_err(|e| format!("can't make a HS256 signer from the given token: {e}"))?;
    mac.update(format!("{protected}.{payload}").as_bytes());
    let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Ok(format!("{protected}..{sig}"))
}

/// `validateSecretForSigning` (util.go): `(tokenID, tokenSecret)` when the
/// secret may be used for signing.
fn validate_secret_for_signing(secret: &Secret, now: DateTime<Utc>) -> Option<(String, String)> {
    let name_token_id = parse_name(&secret.metadata.name)?;
    let token_id = get_data(secret, BOOTSTRAP_TOKEN_ID_KEY);
    if token_id.is_empty() {
        return None;
    }
    if name_token_id != token_id {
        return None;
    }
    let token_secret = get_data(secret, BOOTSTRAP_TOKEN_SECRET_KEY);
    if token_secret.is_empty() {
        return None;
    }
    // The TokenCleaner should remove expired secrets, but check here too.
    if has_expired(secret, now) {
        return None;
    }
    if get_data(secret, BOOTSTRAP_TOKEN_USAGE_SIGNING_KEY) != "true" {
        return None;
    }
    Some((token_id, token_secret))
}

pub struct Signer<S: Storage> {
    storage: Arc<S>,
    options: SignerOptions,
}

impl<S: Storage + 'static> Signer<S> {
    /// `NewSigner` with `DefaultSignerOptions()`.
    pub fn new(storage: Arc<S>) -> Self {
        Self::with_options(storage, SignerOptions::default())
    }

    pub fn with_options(storage: Arc<S>, options: SignerOptions) -> Self {
        Self { storage, options }
    }

    /// `configMapKey`: the one item the sync queue ever holds.
    pub fn config_map_key(&self) -> String {
        format!(
            "{}/{}",
            self.options.config_map_namespace, self.options.config_map_name
        )
    }

    /// `Run`: poke the queue from the informers and service it until it shuts
    /// down.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        info!("Starting bootstrap signer controller");
        let queue = WorkQueue::named(QUEUE_NAME);

        let informer = Arc::clone(&self);
        let informer_queue = queue.clone();
        tokio::spawn(async move { informer.inform(&informer_queue).await });

        while self.service_config_map_queue(&queue).await {}
        info!("Shutting down bootstrap signer controller");
        Ok(())
    }

    /// The ConfigMap and Secret informers' handlers (`NewSigner`).
    async fn inform(&self, queue: &WorkQueue) {
        let config_maps = build_prefix("configmaps", Some(&self.options.config_map_namespace));
        let secrets = build_prefix("secrets", Some(&self.options.token_secret_namespace));
        loop {
            let watches = futures::future::try_join(
                self.storage.watch(&config_maps),
                self.storage.watch(&secrets),
            );
            match watches.await {
                Ok((mut config_maps, mut secrets)) => {
                    // The informers' initial Adds.
                    queue.add(self.config_map_key()).await;
                    loop {
                        let poke = tokio::select! {
                            event = config_maps.next() => event
                                .and_then(Result::ok)
                                .map(|e| self.is_signed_config_map(&e)),
                            event = secrets.next() => event
                                .and_then(Result::ok)
                                .map(|e| self.is_token_secret(&e)),
                        };
                        // Either watch ending: watch both again.
                        let Some(poke) = poke else { break };
                        if poke {
                            queue.add(self.config_map_key()).await;
                        }
                    }
                }
                Err(e) => error!("Watching for the bootstrap signer: {e}"),
            }
            tokio::time::sleep(RELIST_DELAY).await;
        }
    }

    /// The ConfigMap handler's filter; it has no `DeleteFunc`.
    fn is_signed_config_map(&self, event: &WatchEvent) -> bool {
        let (WatchEvent::Added(_, value) | WatchEvent::Modified(_, value)) = event else {
            return false;
        };
        serde_json::from_str::<ConfigMap>(value)
            .is_ok_and(|cm| cm.metadata.name == self.options.config_map_name)
    }

    /// The Secret handler's filter.
    fn is_token_secret(&self, event: &WatchEvent) -> bool {
        let (WatchEvent::Added(_, value)
        | WatchEvent::Modified(_, value)
        | WatchEvent::Deleted(_, value)) = event;
        serde_json::from_str::<Secret>(value)
            .is_ok_and(|s| s.secret_type.as_deref() == Some(SECRET_TYPE_BOOTSTRAP_TOKEN))
    }

    /// `serviceConfigMapQueue`: Get, sign, Done. `false` once the queue is shut
    /// down (`quit`).
    pub async fn service_config_map_queue(&self, queue: &WorkQueue) -> bool {
        let Some(key) = queue.get().await else {
            return false;
        };
        match self.try_sign_config_map(Utc::now()).await {
            Ok(_) => queue.forget(&key).await,
            Err(e) => {
                error!("Reading for the bootstrap signer: {e}");
                queue.requeue_rate_limited(key.clone()).await;
            }
        }
        queue.done(&key).await;
        true
    }

    /// `getConfigMap`: `None` when absent.
    async fn get_config_map(&self) -> Result<Option<ConfigMap>, kubernetes_rs_common::Error> {
        let key = build_key(
            "configmaps",
            Some(&self.options.config_map_namespace),
            &self.options.config_map_name,
        );
        match self.storage.get::<ConfigMap>(&key).await {
            Ok(cm) => Ok(Some(cm)),
            Err(kubernetes_rs_common::Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `listSecrets` + `getTokens`: tokenID -> tokenSecret for every
    /// signing-enabled, unexpired bootstrap token Secret.
    async fn get_tokens(
        &self,
        now: DateTime<Utc>,
    ) -> Result<HashMap<String, String>, kubernetes_rs_common::Error> {
        let mut ret = HashMap::new();
        let secrets: Vec<Secret> = self
            .storage
            .list(&build_prefix(
                "secrets",
                Some(&self.options.token_secret_namespace),
            ))
            .await?;
        for secret in secrets {
            if secret.secret_type.as_deref() != Some(SECRET_TYPE_BOOTSTRAP_TOKEN)
                || secret.metadata.namespace.as_deref()
                    != Some(&self.options.token_secret_namespace)
            {
                continue;
            }
            let Some((token_id, token_secret)) = validate_secret_for_signing(&secret, now) else {
                continue;
            };
            // Duplicates: behaviour undefined upstream; keep the first.
            if ret.contains_key(&token_id) {
                debug!(
                    "Duplicate bootstrap tokens found for id {token_id}, ignoring secret {}",
                    secret.metadata.name
                );
                continue;
            }
            ret.insert(token_id, token_secret);
        }
        Ok(ret)
    }

    /// `signConfigMap`. Returns whether the ConfigMap was updated.
    pub async fn sign_config_map(&self, now: DateTime<Utc>) -> bool {
        self.try_sign_config_map(now).await.unwrap_or(false)
    }

    async fn try_sign_config_map(
        &self,
        now: DateTime<Utc>,
    ) -> Result<bool, kubernetes_rs_common::Error> {
        let Some(orig) = self.get_config_map().await? else {
            return Ok(false);
        };
        let mut need_update = false;
        let mut new_cm = orig.clone();
        let mut data = new_cm.data.take().unwrap_or_default();

        // Capture the config we are signing.
        let Some(content) = data.get(KUBECONFIG_KEY).cloned() else {
            debug!(
                "No {KUBECONFIG_KEY} key in ConfigMap {}",
                orig.metadata.name
            );
            return Ok(false);
        };

        // Remove and save all existing signatures.
        let mut sigs: HashMap<String, String> = HashMap::new();
        let sig_keys: Vec<String> = data
            .keys()
            .filter(|k| k.starts_with(JWS_SIGNATURE_KEY_PREFIX))
            .cloned()
            .collect();
        for key in sig_keys {
            let value = data.remove(&key).unwrap_or_default();
            sigs.insert(key[JWS_SIGNATURE_KEY_PREFIX.len()..].to_string(), value);
        }

        // Recompute signatures and store them on the new map.
        for (token_id, token_value) in self.get_tokens(now).await? {
            let sig =
                compute_detached_signature(&content, &token_id, &token_value).unwrap_or_else(|e| {
                    // HandleError; the (empty) signature is stored regardless.
                    error!("{e}");
                    String::new()
                });
            if sigs.get(&token_id).map(String::as_str).unwrap_or("") != sig {
                need_update = true;
            }
            sigs.remove(&token_id);
            data.insert(format!("{JWS_SIGNATURE_KEY_PREFIX}{token_id}"), sig);
        }

        // Leftover signatures were removed: update.
        if !sigs.is_empty() {
            need_update = true;
        }

        new_cm.data = Some(data);
        if need_update {
            self.update_config_map(&new_cm).await;
        }
        Ok(need_update)
    }

    /// `updateConfigMap`: NotFound/Conflict are not logged.
    async fn update_config_map(&self, cm: &ConfigMap) {
        let key = build_key(
            "configmaps",
            cm.metadata.namespace.as_deref(),
            &cm.metadata.name,
        );
        match self.storage.update(&key, cm).await {
            Ok(_)
            | Err(kubernetes_rs_common::Error::NotFound(_))
            | Err(kubernetes_rs_common::Error::Conflict(_)) => {}
            Err(e) => debug!("Error updating ConfigMap: {e}"),
        }
    }
}
