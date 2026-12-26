use anyhow::{Context, Result};
use futures::StreamExt;
use kubernetes_rs_common::resources::{Namespace, Secret, ServiceAccount};
use kubernetes_rs_common::sa_keys::SigningKey;
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_controller_core::worker_pool::spawn_workers;
use kubernetes_rs_storage::{build_key, build_prefix, extract_key, Storage, WorkQueue};
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info};

const SECRET_TYPE_SERVICE_ACCOUNT_TOKEN: &str = "kubernetes.io/service-account-token";
const SA_NAME_ANNOTATION: &str = "kubernetes.io/service-account.name";
const SA_UID_ANNOTATION: &str = "kubernetes.io/service-account.uid";

/// Upstream `apiserverserviceaccount.IsServiceAccountToken`
/// (staging/src/k8s.io/apiserver/pkg/authentication/serviceaccount/util.go:167):
/// the type must be `kubernetes.io/service-account-token`, the name annotation
/// must match, and the uid annotation must match when it is present.
fn is_service_account_token(secret: &Secret, sa_name: &str, sa_uid: Option<&str>) -> bool {
    if secret.secret_type.as_deref() != Some(SECRET_TYPE_SERVICE_ACCOUNT_TOKEN) {
        return false;
    }
    let ann = secret.metadata.annotations.as_ref();
    if ann
        .and_then(|a| a.get(SA_NAME_ANNOTATION))
        .map(String::as_str)
        != Some(sa_name)
    {
        return false;
    }
    match (ann.and_then(|a| a.get(SA_UID_ANNOTATION)), sa_uid) {
        (Some(want), Some(have)) if !want.is_empty() => want == have,
        _ => true,
    }
}

/// Claims of a legacy Secret-based ServiceAccount token. Port of
/// `serviceaccount.LegacyClaims` (pkg/serviceaccount/legacy.go:42-51) as
/// signed by `GenerateToken` (pkg/serviceaccount/jwt.go:443-452): the issuer,
/// the subject and `legacyPrivateClaims` (legacy.go:58-63); no `exp`, `iat`,
/// `nbf` or `aud`, so the token never expires.
#[derive(Debug, Serialize)]
struct LegacyTokenClaims<'a> {
    iss: &'static str,
    sub: String,
    #[serde(rename = "kubernetes.io/serviceaccount/service-account.name")]
    service_account_name: &'a str,
    #[serde(rename = "kubernetes.io/serviceaccount/service-account.uid")]
    service_account_uid: &'a str,
    #[serde(rename = "kubernetes.io/serviceaccount/secret.name")]
    secret_name: &'a str,
    #[serde(rename = "kubernetes.io/serviceaccount/namespace")]
    namespace: &'a str,
}

/// Map a Namespace watch event to the work-queue key of its default
/// ServiceAccount. Port of `namespaceAdded` / `namespaceUpdated`
/// (pkg/controller/serviceaccount/serviceaccounts_controller.go), which
/// enqueue the namespace name; there is no DeleteFunc, so deletions map to
/// nothing.
pub fn namespace_event_key(ev: &kubernetes_rs_storage::WatchEvent) -> Option<String> {
    use kubernetes_rs_storage::WatchEvent;
    if matches!(ev, WatchEvent::Deleted(..)) {
        return None;
    }
    let key = extract_key(ev);
    let name = key.strip_prefix("namespaces/")?;
    Some(format!("serviceaccounts/{}/default", name))
}

/// `keyutil.PrivateKeyFromFile` + `serviceaccount.JWTTokenGenerator`
/// (cmd/kube-controller-manager/app/service_accounts.go:55-58, :77-80): the
/// first RSA or ECDSA private key in `path`. Any failure is an error — the
/// upstream controller does not start with an unreadable key rather than
/// issuing unsigned tokens.
pub fn load_signing_key_file(path: &std::path::Path) -> Result<SigningKey> {
    let pem = std::fs::read(path).map_err(|e| {
        anyhow::anyhow!(
            "error reading key for service account token controller {}: {e}",
            path.display()
        )
    })?;
    kubernetes_rs_common::sa_keys::signing_key_from_pem(&pem).map_err(|e| {
        anyhow::anyhow!(
            "error reading key for service account token controller {}: {e}",
            path.display()
        )
    })
}

/// The ServiceAccounts controller's queue and the TokensController's two.
struct Queues {
    namespaces: WorkQueue,
    service_accounts: WorkQueue,
    secrets: WorkQueue,
}

/// ServiceAccountController: upstream's two ServiceAccount controllers, each
/// runnable alone ([`Self::run_service_accounts_controller`],
/// [`Self::run_tokens_controller`]).
///
/// 1. Creates the "default" ServiceAccount in each namespace — upstream
///    `pkg/controller/serviceaccount/serviceaccounts_controller.go`
///    (`ServiceAccountsController`). It creates ONLY the ServiceAccount; no
///    token Secret (`LegacyServiceAccountTokenNoAutoGeneration`, GA in 1.26).
/// 2. Populates token / ca.crt / namespace on user-created
///    `kubernetes.io/service-account-token` Secrets and deletes such Secrets
///    whose ServiceAccount is gone — upstream
///    `pkg/controller/serviceaccount/tokens_controller.go` (`TokensController`,
///    `syncSecret` / `syncServiceAccount` / `generateTokenIfNeeded`). It never
///    creates a Secret.
pub struct ServiceAccountController<S: Storage> {
    pub storage: Arc<S>,
    /// The token generator's private key (`--service-account-private-key-file`):
    /// RSA (RS256) or ECDSA (ES256 / ES384 by curve), as
    /// `serviceaccount.JWTTokenGenerator` accepts (pkg/serviceaccount/jwt.go:61-89).
    pub signing_key: Option<SigningKey>,
    /// PEM-encoded CA certificate injected into SA token secrets
    pub ca_cert_pem: Option<String>,
    /// ServiceAccount (name, uid) of each token Secret whose deletion the watch
    /// has seen but the worker has not yet synced, keyed `namespace/name`.
    /// Upstream carries these in the Secret queue key (`makeSecretQueueKey`,
    /// tokens_controller.go:599-607) because the object is gone by sync time.
    pub deleted_tokens: std::sync::Mutex<HashMap<String, (String, String)>>,
    /// `--concurrent-serviceaccount-token-syncs`: the TokensController's
    /// workers per queue (`tokenController.Run(ctx, ...)`,
    /// cmd/kube-controller-manager/app/service_accounts.go:96).
    token_workers: usize,
}

/// Why there is no tokens controller without `signing_key`.
const NO_PRIVATE_KEY: &str = "there is no private key";

/// `ConcurrentSATokenSyncs`
/// (pkg/controller/serviceaccount/config/v1alpha1/defaults.go).
const CONCURRENT_SA_TOKEN_SYNCS: usize = 5;

/// `TokensControllerOptions.MaxRetries`' default (tokens_controller.go:88-91).
const TOKEN_MAX_RETRIES: u32 = 10;

/// Delay before relisting after a failed list or watch.
const RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

impl<S: Storage + 'static> ServiceAccountController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            token_workers: CONCURRENT_SA_TOKEN_SYNCS,
            storage,
            signing_key: None,
            ca_cert_pem: None,
            deleted_tokens: Default::default(),
        }
    }

    pub fn with_ca_cert(mut self, ca_cert_pem: Option<String>) -> Self {
        self.ca_cert_pem = ca_cert_pem;
        self
    }

    /// Use `key` as the token generator's private key (the KCM's
    /// `--service-account-private-key-file`, loaded with
    /// [`load_signing_key_file`]).
    pub fn with_signing_key(mut self, key: SigningKey) -> Self {
        self.signing_key = Some(key);
        self
    }

    /// Set the TokensController's worker count.
    pub fn with_token_workers(mut self, workers: usize) -> Self {
        self.token_workers = workers;
        self
    }

    /// Run both controllers.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        self.run_controllers(true, true).await
    }

    /// `serviceaccount-controller` alone (`newServiceAccountControllerDescriptor`,
    /// cmd/kube-controller-manager/app/core.go).
    pub async fn run_service_accounts_controller(self: Arc<Self>) -> Result<()> {
        self.run_controllers(true, false).await
    }

    /// `serviceaccount-token-controller` alone (`newServiceAccountTokenController`,
    /// cmd/kube-controller-manager/app/service_accounts.go).
    pub async fn run_tokens_controller(self: Arc<Self>) -> Result<()> {
        self.run_controllers(false, true).await
    }

    async fn run_controllers(self: Arc<Self>, accounts: bool, tokens: bool) -> Result<()> {
        // No private key, no tokens controller (service_accounts.go:47-53).
        let tokens = tokens && self.signing_key.is_some();
        anyhow::ensure!(accounts || tokens, NO_PRIVATE_KEY);
        let queues = Queues {
            namespaces: WorkQueue::named("serviceaccount"),
            service_accounts: WorkQueue::named("serviceaccount_tokens_service"),
            secrets: WorkQueue::named("serviceaccount_tokens_secret"),
        };

        // `ServiceAccountsController.Run(ctx, 1)`
        // (cmd/kube-controller-manager/app/core.go:709).
        if accounts {
            spawn_workers(1, &queues.namespaces, |queue| {
                let this = Arc::clone(&self);
                async move { this.worker(queue).await }
            });
        }
        // `TokensController.Run` starts `workers` for each of its two queues
        // (tokens_controller.go:183-186).
        let token_queues = [&queues.service_accounts, &queues.secrets];
        for queue in token_queues.into_iter().filter(|_| tokens) {
            spawn_workers(self.token_workers, queue, |queue| {
                let this = Arc::clone(&self);
                async move { this.token_worker(queue).await }
            });
        }

        loop {
            // List-then-watch from the list's revision. Port of the reflector's
            // `ListAndWatch` (staging/src/k8s.io/client-go/tools/cache/reflector.go:
            // list, then watch from the LIST's resourceVersion): nothing
            // committed between the list and the watch is missed. The revision
            // is read BEFORE the list so the replay can only overlap the list,
            // never gap it (duplicates are absorbed by the work queue). #3071.
            let list_rev = match self.storage.current_revision().await {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!("Failed to read storage revision: {}, retrying", e);
                    tokio::time::sleep(RETRY_INTERVAL).await;
                    continue;
                }
            };
            // The watch below starts at `list_rev`, so a failed list must be
            // repeated, not skipped.
            if let Err(e) = self.enqueue_all(&queues, accounts, tokens).await {
                tracing::error!("Failed to list: {}, retrying", e);
                tokio::time::sleep(RETRY_INTERVAL).await;
                continue;
            }

            let (mut watch, mut secret_watch, mut ns_watch) = match self
                .open_controller_watches(list_rev, accounts, tokens)
                .await
            {
                Ok(w) => w,
                Err(e) => {
                    // A compacted/too-old revision (Gone) is handled the way
                    // the reflector does: relist and watch again.
                    tracing::error!("Failed to establish watches: {}, relisting", e);
                    tokio::time::sleep(RETRY_INTERVAL).await;
                    continue;
                }
            };

            // No informer resync: every handler of both controllers is
            // registered with a zero period (`options.ServiceAccountResync`,
            // `NamespaceResync`, `SecretResync`; core.go:697-703,
            // service_accounts.go:81-90).
            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                if accounts {
                                    queues.namespaces.add(key.clone()).await;
                                }
                                if tokens {
                                    queues.service_accounts.add(key).await;
                                }
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = ns_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                if let Some(key) = namespace_event_key(&ev) {
                                    queues.namespaces.add(key).await;
                                }
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Namespace watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Namespace watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = secret_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                self.note_deleted_token(&ev);
                                queues.secrets.add(extract_key(&ev)).await
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Secret watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Secret watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                }
            }
        }
    }

    /// Open the ServiceAccount, Secret and Namespace watches, each replaying
    /// every event committed after `list_rev` (the revision observed before
    /// the preceding list). Namespace informer: upstream registers
    /// AddFunc/UpdateFunc (`namespaceAdded` / `namespaceUpdated`) that enqueue
    /// the namespace; token Secrets are populated / reaped on Secret events too
    /// (TokensController's secret informer, tokens_controller.go:108-131).
    pub async fn open_watches(
        &self,
        list_rev: i64,
    ) -> Result<(
        kubernetes_rs_storage::WatchStream,
        kubernetes_rs_storage::WatchStream,
        kubernetes_rs_storage::WatchStream,
    )> {
        self.open_controller_watches(list_rev, true, true).await
    }

    /// [`Self::open_watches`] for the controllers that run: a resource only
    /// the other one reads gets a silent stream, as upstream's controllers
    /// register handlers on their own informers only.
    async fn open_controller_watches(
        &self,
        list_rev: i64,
        accounts: bool,
        tokens: bool,
    ) -> Result<(
        kubernetes_rs_storage::WatchStream,
        kubernetes_rs_storage::WatchStream,
        kubernetes_rs_storage::WatchStream,
    )> {
        let from = list_rev + 1;
        let watch = |resource: &'static str, wanted: bool| async move {
            let stream: kubernetes_rs_storage::WatchStream = if wanted {
                self.storage
                    .watch_from_revision(&build_prefix(resource, None), from)
                    .await?
            } else {
                Box::pin(futures::stream::pending())
            };
            anyhow::Ok(stream)
        };
        Ok((
            watch("serviceaccounts", true).await?,
            watch("secrets", tokens).await?,
            watch("namespaces", accounts).await?,
        ))
    }

    /// Whether `namespace` is being deleted: nothing is synced there, so as
    /// not to fight the namespace controller.
    async fn is_terminating(&self, namespace: &str) -> bool {
        self.storage
            .get::<Namespace>(&build_key("namespaces", None, namespace))
            .await
            .is_ok_and(|ns| ns.metadata.deletion_timestamp.is_some())
    }

    /// The ServiceAccounts controller's worker: ensures the default
    /// ServiceAccount of a key's namespace. A failed sync is re-queued with
    /// `AddRateLimited`.
    async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let result = match key.split('/').nth(1) {
                Some(ns) if !self.is_terminating(ns).await => {
                    self.ensure_default_serviceaccount(ns).await
                }
                _ => Ok(()),
            };
            Self::finish(&queue, key, result, None).await;
        }
    }

    /// The TokensController's worker: `syncSecret` for a `secrets/` key,
    /// `syncServiceAccount` for a `serviceaccounts/` one.
    async fn token_worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let parts: Vec<&str> = key.splitn(3, '/').collect();
            let result = match parts[..] {
                [kind, ns, name] if !self.is_terminating(ns).await => {
                    if kind == "secrets" {
                        self.sync_token_secret(ns, name).await
                    } else {
                        self.reconcile_serviceaccount(ns, name).await
                    }
                }
                _ => Ok(()),
            };
            Self::finish(&queue, key, result, Some(TOKEN_MAX_RETRIES)).await;
        }
    }

    /// A failed key is re-queued with `AddRateLimited`; past `max_retries` it
    /// is forgotten (`retryOrForget`, tokens_controller.go:190-205). The
    /// ServiceAccounts controller has no limit.
    async fn finish(queue: &WorkQueue, key: String, result: Result<()>, max_retries: Option<u32>) {
        match result {
            Ok(()) => queue.forget(&key).await,
            Err(e) => {
                tracing::error!("Failed to sync {}: {}", key, e);
                match max_retries {
                    Some(max) if queue.num_requeues(&key).await >= max => queue.forget(&key).await,
                    _ => queue.requeue_rate_limited(key.clone()).await,
                }
            }
        }
        queue.done(&key).await;
    }

    async fn enqueue_all(&self, queues: &Queues, accounts: bool, tokens: bool) -> Result<()> {
        if tokens {
            self.enqueue_tokens(queues).await?;
        }
        if accounts {
            self.enqueue_namespaces(queues).await?;
        }
        Ok(())
    }

    async fn enqueue_tokens(&self, queues: &Queues) -> Result<()> {
        // Enqueue all existing service accounts
        let accounts: Vec<ServiceAccount> = self.storage.list("/registry/serviceaccounts/").await?;
        for item in &accounts {
            let ns = item.metadata.namespace.as_deref().unwrap_or("");
            let key = format!("serviceaccounts/{}/{}", ns, item.metadata.name);
            queues.service_accounts.add(key).await;
        }
        // Re-sync every service-account-token Secret
        let secrets: Vec<Secret> = self.storage.list("/registry/secrets/").await?;
        for secret in secrets
            .iter()
            .filter(|s| s.secret_type.as_deref() == Some(SECRET_TYPE_SERVICE_ACCOUNT_TOKEN))
        {
            let ns = secret.metadata.namespace.as_deref().unwrap_or("");
            queues
                .secrets
                .add(format!("secrets/{}/{}", ns, secret.metadata.name))
                .await;
        }
        Ok(())
    }

    /// The default ServiceAccount of every namespace.
    async fn enqueue_namespaces(&self, queues: &Queues) -> Result<()> {
        let namespaces: Vec<Namespace> = self.storage.list("/registry/namespaces/").await?;
        for ns in &namespaces {
            if ns.metadata.deletion_timestamp.is_none() {
                let key = format!("serviceaccounts/{}/default", ns.metadata.name);
                queues.namespaces.add(key).await;
            }
        }
        Ok(())
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        debug!("Starting service account reconciliation");

        // List all namespaces
        let namespaces: Vec<Namespace> = self.storage.list("/registry/namespaces/").await?;

        for namespace in namespaces {
            let ns_name = &namespace.metadata.name;

            // Skip namespaces being deleted
            if namespace.metadata.deletion_timestamp.is_some() {
                continue;
            }

            if let Err(e) = self.ensure_default_serviceaccount(ns_name).await {
                error!(
                    "Failed to ensure default ServiceAccount in namespace {}: {}",
                    ns_name, e
                );
            }
        }

        Ok(())
    }

    /// Ensure the "default" ServiceAccount exists in a namespace
    async fn ensure_default_serviceaccount(&self, namespace: &str) -> Result<()> {
        let sa_name = "default";
        let sa_key = build_key("serviceaccounts", Some(namespace), sa_name);

        // Check if default ServiceAccount already exists
        match self.storage.get::<ServiceAccount>(&sa_key).await {
            Ok(_) => {
                debug!(
                    "Default ServiceAccount already exists in namespace {}",
                    namespace
                );
                return Ok(());
            }
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                // ServiceAccount doesn't exist, create it
            }
            Err(e) => return Err(e.into()),
        }

        info!("Creating default ServiceAccount in namespace {}", namespace);

        // Create the default ServiceAccount
        let service_account = ServiceAccount {
            type_meta: TypeMeta {
                kind: "ServiceAccount".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta {
                name: sa_name.to_string(),
                generate_name: None,
                generation: None,
                managed_fields: None,
                namespace: Some(namespace.to_string()),
                uid: String::new(),
                resource_version: None,
                deletion_grace_period_seconds: None,
                finalizers: None,
                owner_references: None,
                creation_timestamp: None,
                deletion_timestamp: None,
                labels: None,
                annotations: None,
            },
            secrets: None,
            image_pull_secrets: None,
            automount_service_account_token: Some(true),
        };

        match self.storage.create(&sa_key, &service_account).await {
            Ok(_) => {}
            Err(kubernetes_rs_common::Error::AlreadyExists(_)) => {
                // Another reconciliation created it — this is fine
                debug!(
                    "Default ServiceAccount already exists in namespace {}",
                    namespace
                );
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        }

        info!("Created default ServiceAccount in namespace {}", namespace);
        Ok(())
    }

    /// Generate a legacy ServiceAccount token: `serviceaccount.LegacyClaims`
    /// signed by `JWTTokenGenerator(LegacyIssuer, privateKey)`
    /// (pkg/serviceaccount/legacy.go:42-51, jwt.go:61-89, :443-452).
    /// Falls back to a simple (unusable) token format if no signing key is
    /// configured (kubernetes-rs-only; upstream disables the controller instead).
    pub fn generate_token(
        &self,
        namespace: &str,
        sa_name: &str,
        sa_uid: &str,
        secret_name: &str,
    ) -> Result<String> {
        let signing_key = self.signing_key.as_ref().context(NO_PRIVATE_KEY)?;
        let claims = LegacyTokenClaims {
            iss: kubernetes_rs_common::auth::LEGACY_ISSUER,
            sub: format!("system:serviceaccount:{}:{}", namespace, sa_name),
            service_account_name: sa_name,
            service_account_uid: sa_uid,
            secret_name,
            namespace,
        };

        // `signerFromRSAPrivateKey` / `signerFromECDSAPrivateKey`
        // (jwt.go:114-200): `alg` from the key (RS256, or ES256/ES384/ES512 by
        // curve) and `kid` = `keyIDFromPublicKey`; go-jose writes no `typ`.
        let token = signing_key
            .signer
            .sign(None, Some(&signing_key.key_id), &claims)
            .map_err(|e| anyhow::anyhow!("Failed to encode JWT token: {}", e))?;

        info!(
            "Generated signed JWT token for ServiceAccount {}/{}",
            namespace, sa_name
        );
        Ok(token)
    }

    /// Upstream `TokensController.syncSecret` (default branch) +
    /// `getServiceAccount` + `deleteToken` + `generateTokenIfNeeded`
    /// (pkg/controller/serviceaccount/tokens_controller.go:270-327, 349-445).
    ///
    /// Only Secrets of type `kubernetes.io/service-account-token` are handled.
    /// If the ServiceAccount the Secret names is missing, or exists with a
    /// different UID than the Secret's uid annotation, the Secret is deleted;
    /// otherwise missing token / namespace data and a mismatched ca.crt are
    /// populated. Never creates a Secret.
    ///
    /// Deviation: upstream reads a cache, then re-GETs the live Secret and
    /// compares resourceVersion before updating. This controller reads storage
    /// directly, so the object read here already is the live one.
    pub async fn sync_token_secret(&self, namespace: &str, name: &str) -> Result<()> {
        let secret_key = build_key("secrets", Some(namespace), name);
        let mut secret: Secret = match self.storage.get(&secret_key).await {
            Ok(s) => s,
            // A deleted token only has its reference removed from the
            // ServiceAccount's secrets list (`syncSecret`, secret == nil,
            // tokens_controller.go:295-304).
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                return self.sync_deleted_token(namespace, name).await;
            }
            Err(e) => return Err(e.into()),
        };
        if secret.secret_type.as_deref() != Some(SECRET_TYPE_SERVICE_ACCOUNT_TOKEN) {
            return Ok(());
        }

        let annotation = |key: &str| {
            secret
                .metadata
                .annotations
                .as_ref()
                .and_then(|a| a.get(key))
                .cloned()
                .unwrap_or_default()
        };
        let sa_name = annotation(SA_NAME_ANNOTATION);
        let want_uid = annotation(SA_UID_ANNOTATION);

        // getServiceAccount(ns, name, uid): nil when absent or the uid differs.
        let sa_key = build_key("serviceaccounts", Some(namespace), &sa_name);
        let sa: Option<ServiceAccount> = match self.storage.get::<ServiceAccount>(&sa_key).await {
            Ok(sa) if want_uid.is_empty() || want_uid == sa.metadata.uid => Some(sa),
            Ok(_) => None,
            Err(kubernetes_rs_common::Error::NotFound(_)) => None,
            Err(e) => return Err(e.into()),
        };
        let Some(sa) = sa else {
            let uid = secret.metadata.uid.clone();
            return self.delete_token(namespace, name, &uid).await;
        };

        // secretUpdateNeeded
        let root_ca = self
            .ca_cert_pem
            .as_deref()
            .map(str::as_bytes)
            .unwrap_or(&[]);
        let data = secret.data.get_or_insert_with(HashMap::new);
        let needs_ca =
            !root_ca.is_empty() && data.get("ca.crt").map(|v| &v[..]).unwrap_or(&[]) != root_ca;
        let needs_namespace = data.get("namespace").map(|v| v.is_empty()).unwrap_or(true);
        let needs_token = data.get("token").map(|v| v.is_empty()).unwrap_or(true);
        if !needs_ca && !needs_namespace && !needs_token {
            return Ok(());
        }

        if needs_ca {
            data.insert("ca.crt".to_string(), root_ca.to_vec().into());
        }
        if needs_namespace {
            data.insert(
                "namespace".to_string(),
                namespace.as_bytes().to_vec().into(),
            );
        }
        if needs_token {
            let token = self.generate_token(namespace, &sa_name, &sa.metadata.uid, name)?;
            data.insert("token".to_string(), token.into_bytes().into());
        }
        let annotations = secret.metadata.annotations.get_or_insert_with(HashMap::new);
        annotations.insert(SA_NAME_ANNOTATION.to_string(), sa.metadata.name.clone());
        annotations.insert(SA_UID_ANNOTATION.to_string(), sa.metadata.uid.clone());

        match self.storage.update(&secret_key, &secret).await {
            Ok(_) => {
                info!(
                    "Populated service account token Secret {}/{} for ServiceAccount {}",
                    namespace, name, sa_name
                );
                Ok(())
            }
            // Conflict: someone else updated it, we are notified and retry.
            // NotFound: deleted meanwhile, nothing to populate.
            Err(kubernetes_rs_common::Error::Conflict(_))
            | Err(kubernetes_rs_common::Error::NotFound(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// `makeSecretQueueKey` (tokens_controller.go:599-607) for a deleted
    /// token Secret: the watch's previous value is the only place the
    /// ServiceAccount name and uid annotations survive the deletion.
    fn note_deleted_token(&self, ev: &kubernetes_rs_storage::WatchEvent) {
        let kubernetes_rs_storage::WatchEvent::Deleted(key, prev) = ev else {
            return;
        };
        let Ok(secret) = serde_json::from_str::<Secret>(prev) else {
            return;
        };
        if secret.secret_type.as_deref() != Some(SECRET_TYPE_SERVICE_ACCOUNT_TOKEN) {
            return;
        }
        let annotation = |k: &str| {
            secret
                .metadata
                .annotations
                .as_ref()
                .and_then(|a| a.get(k))
                .cloned()
                .unwrap_or_default()
        };
        let ns = secret.metadata.namespace.clone().unwrap_or_else(|| {
            key.strip_prefix("/registry/secrets/")
                .and_then(|r| r.split('/').next())
                .unwrap_or_default()
                .to_string()
        });
        self.deleted_tokens.lock().unwrap().insert(
            format!("{}/{}", ns, secret.metadata.name),
            (
                annotation(SA_NAME_ANNOTATION),
                annotation(SA_UID_ANNOTATION),
            ),
        );
    }

    /// `syncSecret`, `secret == nil` branch (tokens_controller.go:295-304): if
    /// the ServiceAccount the deleted token named still exists, drop the
    /// reference, retrying on conflict with `RemoveTokenBackoff`.
    async fn sync_deleted_token(&self, namespace: &str, name: &str) -> Result<()> {
        let Some((sa_name, sa_uid)) = self
            .deleted_tokens
            .lock()
            .unwrap()
            .remove(&format!("{}/{}", namespace, name))
        else {
            return Ok(());
        };
        // `getServiceAccount(.., fetchOnCacheMiss=false)` is nil when absent or
        // the uid differs; removeSecretReference re-checks both on a fresh GET.
        // RemoveTokenBackoff: Steps 10, Duration 100ms, Jitter 1.0
        // (tokens_controller.go:49-53); RetryOnConflict retries only Conflict.
        for attempt in 0..10u32 {
            match self
                .remove_secret_reference(namespace, &sa_name, &sa_uid, name)
                .await
            {
                Err(e) if is_conflict(&e) && attempt < 9 => {
                    let jitter = 1.0 + rand::random::<f64>();
                    tokio::time::sleep(std::time::Duration::from_millis((100.0 * jitter) as u64))
                        .await;
                }
                // The upstream caller logs the error and does not requeue.
                Err(e) => {
                    error!("Removing secret reference: {}", e);
                    return Ok(());
                }
                Ok(()) => return Ok(()),
            }
        }
        Ok(())
    }

    /// Upstream `removeSecretReference` (tokens_controller.go:447-483).
    async fn remove_secret_reference(
        &self,
        namespace: &str,
        sa_name: &str,
        sa_uid: &str,
        secret_name: &str,
    ) -> std::result::Result<(), kubernetes_rs_common::Error> {
        let key = build_key("serviceaccounts", Some(namespace), sa_name);
        let mut sa: ServiceAccount = match self.storage.get(&key).await {
            Ok(sa) => sa,
            // Ignore NotFound errors when attempting to remove a reference.
            Err(kubernetes_rs_common::Error::NotFound(_)) => return Ok(()),
            Err(e) => return Err(e),
        };
        // Short-circuit if the UID doesn't match.
        if !sa_uid.is_empty() && sa_uid != sa.metadata.uid {
            return Ok(());
        }
        // Short-circuit if the secret is no longer referenced.
        let refs = sa.secrets.take().unwrap_or_default();
        if !refs.iter().any(|r| r.name.as_deref() == Some(secret_name)) {
            return Ok(());
        }
        // `secrets := []v1.ObjectReference{}`; an empty slice is omitempty.
        let kept: Vec<_> = refs
            .into_iter()
            .filter(|r| r.name.as_deref() != Some(secret_name))
            .collect();
        sa.secrets = if kept.is_empty() { None } else { Some(kept) };
        match self.storage.update(&key, &sa).await {
            Ok(_) | Err(kubernetes_rs_common::Error::NotFound(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Upstream `deleteToken`: delete with a UID precondition; NotFound and a
    /// failed precondition need no retry.
    async fn delete_token(&self, namespace: &str, name: &str, uid: &str) -> Result<()> {
        let key = build_key("secrets", Some(namespace), name);
        if !uid.is_empty() {
            match self.storage.get::<Secret>(&key).await {
                Ok(live) if live.metadata.uid != uid => return Ok(()),
                Ok(_) => {}
                Err(kubernetes_rs_common::Error::NotFound(_)) => return Ok(()),
                Err(e) => return Err(e.into()),
            }
        }
        info!(
            "Service account does not exist, deleting token Secret {}/{}",
            namespace, name
        );
        match self.storage.delete(&key).await {
            Ok(_) | Err(kubernetes_rs_common::Error::NotFound(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Upstream `TokensController.deleteTokens` + `listTokenSecrets`
    /// (tokens_controller.go:329-347, 539-552): delete every token Secret that
    /// belongs to the ServiceAccount (`sa_uid` is `None` once it is gone).
    async fn delete_tokens(
        &self,
        namespace: &str,
        sa_name: &str,
        sa_uid: Option<&str>,
    ) -> Result<()> {
        let prefix = build_prefix("secrets", Some(namespace));
        let secrets: Vec<Secret> = self.storage.list(&prefix).await?;
        // Every token is tried; the errors are returned together.
        let mut errs = Vec::new();
        for secret in secrets {
            if is_service_account_token(&secret, sa_name, sa_uid) {
                if let Err(e) = self
                    .delete_token(namespace, &secret.metadata.name, &secret.metadata.uid)
                    .await
                {
                    errs.push(format!(
                        "failed to delete token secret {}: {e}",
                        secret.metadata.name
                    ));
                }
            }
        }
        anyhow::ensure!(errs.is_empty(), errs.join("; "));
        Ok(())
    }

    /// Upstream `TokensController.syncServiceAccount`
    /// (tokens_controller.go:235-268): a ServiceAccount that no longer exists
    /// (or is being deleted) takes its token Secrets with it. A live
    /// ServiceAccount needs nothing — upstream never mints a token for it.
    pub async fn reconcile_serviceaccount(&self, namespace: &str, sa_name: &str) -> Result<()> {
        debug!("Reconciling ServiceAccount {}/{}", namespace, sa_name);

        let sa_key = build_key("serviceaccounts", Some(namespace), sa_name);
        match self.storage.get::<ServiceAccount>(&sa_key).await {
            Ok(sa) if sa.metadata.deletion_timestamp.is_some() => {
                self.delete_tokens(namespace, sa_name, Some(&sa.metadata.uid))
                    .await
            }
            Ok(_) => Ok(()),
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                self.delete_tokens(namespace, sa_name, None).await
            }
            Err(e) => Err(e.into()),
        }
    }
}

fn is_conflict(e: &kubernetes_rs_common::Error) -> bool {
    matches!(e, kubernetes_rs_common::Error::Conflict(_))
}
