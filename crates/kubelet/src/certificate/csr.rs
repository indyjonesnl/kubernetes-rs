//! Port of `staging/src/k8s.io/client-go/util/certificate/csr/csr.go`:
//! `RequestCertificateWithContext`, `WaitForCertificate` and
//! `DurationToExpirationSeconds`, over a small CSR API client trait so the
//! flow can run against fakes (upstream uses `fake.Clientset` reactors).
//!
//! The `certificates.k8s.io/v1beta1` fallbacks of csr.go are ported as well:
//! `create` and `get` fall back to v1beta1 when the v1 API is NotFound, and
//! `WaitForCertificate` probes v1 and then v1beta1 for the API to watch. The
//! trait methods take the API version ([`CsrVersion`]) in the role of
//! `CertificatesV1()` / `CertificatesV1beta1()`; v1beta1 objects are converted
//! to the v1 type, which carries every field the flow reads.
//!
//! `WaitForCertificate` is `watchtools.UntilWithSync`: an informer over a LIST
//! and WATCH filtered by `metadata.name` feeds [`until_without_retry`]. Rust
//! expression of the same mechanism: the informer (`cache.NewIndexerInformer`
//! with a one-object store) is the [`informer`] future, polled next to the
//! condition loop instead of in a goroutine, because the client is borrowed.

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures::{Stream, StreamExt};
use kubernetes_rs_client::api_status::is_too_many_requests;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_client::backoff::ExponentialBackoffManager;
use kubernetes_rs_client::reflector::is_watch_error_retriable;
use kubernetes_rs_client::retry_watcher::ResourceVersioned;
use kubernetes_rs_client::watch::{watch_stream, WatchEvent};
use kubernetes_rs_client::watch_until::{
    until_without_retry, ConditionFunc, Context, UntilError, WatchItem, Watcher,
};
use kubernetes_rs_common::resources::{
    CertificateSigningRequest, CertificateSigningRequestSpec, KeyUsage,
};
use kubernetes_rs_common::types::ObjectMeta;
use rcgen::KeyPair;
use serde::Deserialize;

use super::bootstrap::{check_csr, ensure_compatible};

const CSR_PATH: &str = "/apis/certificates.k8s.io/v1/certificatesigningrequests";
const CSR_PATH_V1BETA1: &str = "/apis/certificates.k8s.io/v1beta1/certificatesigningrequests";

/// `certificatesv1.CertificateSigningRequest` vs
/// `certificatesv1beta1.CertificateSigningRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CsrVersion {
    V1,
    V1beta1,
}

impl CsrVersion {
    fn path(self) -> &'static str {
        match self {
            CsrVersion::V1 => CSR_PATH,
            CsrVersion::V1beta1 => CSR_PATH_V1BETA1,
        }
    }
}

/// The API error classes `csr.go` distinguishes (`apierrors.IsAlreadyExists`,
/// `apierrors.IsNotFound`).
#[derive(Debug)]
pub enum CsrApiError {
    AlreadyExists,
    NotFound,
    Other(String),
}

impl std::fmt::Display for CsrApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CsrApiError::AlreadyExists => write!(f, "already exists"),
            CsrApiError::NotFound => write!(f, "not found"),
            CsrApiError::Other(m) => write!(f, "{m}"),
        }
    }
}

/// A watched CSR; the newtype carries `GetResourceVersion()`.
#[derive(Debug, Clone, Deserialize)]
#[serde(transparent)]
pub struct CsrObject(pub CertificateSigningRequest);

impl ResourceVersioned for CsrObject {
    fn resource_version(&self) -> Option<String> {
        self.0.metadata.resource_version.clone()
    }
}

/// The result of a LIST with the `metadata.name` field selector.
pub struct CsrList {
    pub items: Vec<CertificateSigningRequest>,
    pub resource_version: String,
}

pub type CsrWatchStream = Pin<Box<dyn Stream<Item = Result<WatchEvent<CsrObject>>> + Send>>;

/// The subset of `CertificatesV1()` / `CertificatesV1beta1()`
/// `.CertificateSigningRequests()` used by `csr.go`: `Create`, `Get`, and the
/// `List` + `Watch` behind `WaitForCertificate`'s list-watcher.
#[async_trait]
pub trait CsrClient: Send + Sync {
    async fn create(
        &self,
        version: CsrVersion,
        csr: &CertificateSigningRequest,
    ) -> Result<CertificateSigningRequest, CsrApiError>;
    async fn get(
        &self,
        version: CsrVersion,
        name: &str,
    ) -> Result<CertificateSigningRequest, CsrApiError>;
    /// `List` with `FieldSelector: metadata.name=<name>`.
    async fn list(&self, version: CsrVersion, name: &str) -> Result<CsrList, CsrApiError>;
    /// `Watch` with `FieldSelector: metadata.name=<name>` from `resource_version`.
    ///
    /// The error keeps its chain (`ApiStatusError`, `io::Error`) because the
    /// informer classifies it with `isWatchErrorRetriable` (reflector.go:1093).
    async fn watch(
        &self,
        version: CsrVersion,
        name: &str,
        resource_version: &str,
    ) -> Result<CsrWatchStream>;
}

fn field_selector_query(name: &str) -> String {
    format!("fieldSelector=metadata.name%3D{name}")
}

/// A v1beta1 object as v1 (`spec.signerName` is a pointer in v1beta1).
fn from_v1beta1(mut value: serde_json::Value) -> Result<CertificateSigningRequest, CsrApiError> {
    if let Some(spec) = value.get_mut("spec").and_then(|s| s.as_object_mut()) {
        if spec.get("signerName").is_some_and(|s| s.is_null()) {
            spec.remove("signerName");
        }
    }
    serde_json::from_value(value).map_err(|e| CsrApiError::Other(e.to_string()))
}

/// The v1beta1 request `create` builds: ObjectMeta, request, signerName, usages.
fn to_v1beta1(csr: &CertificateSigningRequest) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "certificates.k8s.io/v1beta1",
        "kind": "CertificateSigningRequest",
        "metadata": csr.metadata,
        "spec": {
            "request": csr.spec.request,
            "signerName": csr.spec.signer_name,
            "usages": csr.spec.usages,
        },
    })
}

fn map_get_error(e: GetError) -> CsrApiError {
    match e {
        GetError::NotFound(_) => CsrApiError::NotFound,
        GetError::Other(e) => CsrApiError::Other(e.to_string()),
    }
}

#[async_trait]
impl CsrClient for ApiClient {
    async fn create(
        &self,
        version: CsrVersion,
        csr: &CertificateSigningRequest,
    ) -> Result<CertificateSigningRequest, CsrApiError> {
        let map = |code: u16, e: anyhow::Error| match code {
            409 => CsrApiError::AlreadyExists,
            404 => CsrApiError::NotFound,
            _ => CsrApiError::Other(e.to_string()),
        };
        match version {
            CsrVersion::V1 => {
                let (code, res) = self
                    .post_with_status::<_, CertificateSigningRequest>(version.path(), csr)
                    .await;
                res.map_err(|e| map(code, e))
            }
            CsrVersion::V1beta1 => {
                let (code, res) = self
                    .post_with_status::<_, serde_json::Value>(version.path(), &to_v1beta1(csr))
                    .await;
                from_v1beta1(res.map_err(|e| map(code, e))?)
            }
        }
    }

    async fn get(
        &self,
        version: CsrVersion,
        name: &str,
    ) -> Result<CertificateSigningRequest, CsrApiError> {
        let path = format!("{}/{name}", version.path());
        match version {
            CsrVersion::V1 => ApiClient::get(self, &path).await.map_err(map_get_error),
            CsrVersion::V1beta1 => from_v1beta1(
                ApiClient::get::<serde_json::Value>(self, &path)
                    .await
                    .map_err(map_get_error)?,
            ),
        }
    }

    async fn list(&self, version: CsrVersion, name: &str) -> Result<CsrList, CsrApiError> {
        let path = format!("{}?{}", version.path(), field_selector_query(name));
        let list: serde_json::Value = ApiClient::get(self, &path).await.map_err(map_get_error)?;
        let resource_version = list
            .pointer("/metadata/resourceVersion")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let items = list
            .get("items")
            .and_then(|i| i.as_array())
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|item| match version {
                CsrVersion::V1 => {
                    serde_json::from_value(item).map_err(|e| CsrApiError::Other(e.to_string()))
                }
                CsrVersion::V1beta1 => from_v1beta1(item),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(CsrList {
            items,
            resource_version,
        })
    }

    async fn watch(
        &self,
        version: CsrVersion,
        name: &str,
        resource_version: &str,
    ) -> Result<CsrWatchStream> {
        let path = format!("{}?{}", version.path(), field_selector_query(name));
        let rv = (!resource_version.is_empty()).then_some(resource_version);
        let stream = match version {
            CsrVersion::V1 => watch_stream::<CsrObject>(self, &path, rv).await?.boxed(),
            CsrVersion::V1beta1 => watch_stream::<serde_json::Value>(self, &path, rv)
                .await?
                .map(|ev| {
                    let convert = |v| from_v1beta1(v).map(CsrObject).map_err(|e| anyhow!("{e}"));
                    Ok(match ev? {
                        WatchEvent::Added(o) => WatchEvent::Added(convert(o)?),
                        WatchEvent::Modified(o) => WatchEvent::Modified(convert(o)?),
                        WatchEvent::Deleted(o) => WatchEvent::Deleted(convert(o)?),
                        WatchEvent::Bookmark(o) => WatchEvent::Bookmark(convert(o)?),
                        WatchEvent::BookmarkResourceVersion(rv) => {
                            WatchEvent::BookmarkResourceVersion(rv)
                        }
                    })
                })
                .boxed(),
        };
        Ok(stream)
    }
}

/// `DurationToExpirationSeconds` (csr.go:104): `int32(duration / time.Second)`.
pub fn duration_to_expiration_seconds(duration: Duration) -> i32 {
    // Go's int32 conversion truncates; `as` has the same semantics.
    duration.as_secs() as i32
}

/// `create` (csr.go:138): v1 when the request names a signer and usages (and
/// not the legacy-unknown signer), falling back to v1beta1 on NotFound.
/// Returns `(name, uid)`.
async fn create(
    client: &dyn CsrClient,
    csr: &CertificateSigningRequest,
) -> Result<(String, String), CsrApiError> {
    // only attempt a create via v1 if we specified signerName and usages and
    // are not using the legacy unknown signerName
    if !csr.spec.usages.is_empty()
        && !csr.spec.signer_name.is_empty()
        && csr.spec.signer_name != "kubernetes.io/legacy-unknown"
    {
        match client.create(CsrVersion::V1, csr).await {
            // v1 CSR API was not found, continue to try v1beta1
            Err(CsrApiError::NotFound) => {}
            // other creation error
            Err(e) => return Err(e),
            Ok(created) => return Ok((created.metadata.name, created.metadata.uid)),
        }
    }
    // create v1beta1 (the request is converted to the v1beta1 shape by the client)
    let created = client.create(CsrVersion::V1beta1, csr).await?;
    Ok((created.metadata.name, created.metadata.uid))
}

/// `get` (csr.go:112): v1, falling back to v1beta1 when v1 is NotFound. The
/// v1beta1 object is converted to v1 keeping only ObjectMeta, request,
/// signerName and usages, exactly as csr.go does.
async fn get(client: &dyn CsrClient, name: &str) -> Result<CertificateSigningRequest, CsrApiError> {
    match client.get(CsrVersion::V1, name).await {
        Err(CsrApiError::NotFound) => {}
        other => return other,
    }
    let v1beta1 = client.get(CsrVersion::V1beta1, name).await?;
    Ok(CertificateSigningRequest {
        api_version: "certificates.k8s.io/v1".into(),
        kind: "CertificateSigningRequest".into(),
        metadata: v1beta1.metadata,
        spec: CertificateSigningRequestSpec {
            request: v1beta1.spec.request,
            signer_name: v1beta1.spec.signer_name,
            usages: v1beta1.spec.usages,
            ..Default::default()
        },
        status: None,
    })
}

/// `RequestCertificateWithContext` (csr.go:61): create the CSR, or reuse a
/// compatible existing one of the same name. Returns `(name, uid)`.
pub async fn request_certificate(
    client: &dyn CsrClient,
    csr_pem: &str,
    name: &str,
    signer_name: &str,
    requested_duration: Option<Duration>,
    usages: Vec<KeyUsage>,
    key: &KeyPair,
) -> Result<(String, String)> {
    let mut csr = CertificateSigningRequest {
        api_version: "certificates.k8s.io/v1".into(),
        kind: "CertificateSigningRequest".into(),
        metadata: ObjectMeta {
            name: name.to_string(),
            ..Default::default()
        },
        spec: CertificateSigningRequestSpec {
            request: STANDARD.encode(csr_pem),
            signer_name: signer_name.into(),
            usages,
            ..Default::default()
        },
        status: None,
    };
    if name.is_empty() {
        csr.metadata.generate_name = Some("csr-".into());
    }
    if let Some(d) = requested_duration {
        csr.spec.expiration_seconds = Some(duration_to_expiration_seconds(d));
    }

    match create(client, &csr).await {
        Ok(created) => Ok(created),
        Err(CsrApiError::AlreadyExists) if !name.is_empty() => {
            tracing::info!("csr for this node already exists, reusing");
            let req = get(client, name)
                .await
                .map_err(|e| anyhow!("cannot retrieve certificate signing request: {e}"))?;
            ensure_compatible(&req, csr_pem, signer_name, key)
                .map_err(|e| anyhow!("retrieved csr is not compatible: {e}"))?;
            tracing::info!("csr for this node is still valid");
            Ok((req.metadata.name, req.metadata.uid))
        }
        Err(e) => Err(anyhow!("cannot create certificate signing request: {e}")),
    }
}

/// `WaitForCertificate` (csr.go:177): wait until the CSR is approved and
/// issued, or fail on denial, failure, deletion, UID change, or until `ctx`
/// ends (deadline or cancellation).
pub async fn wait_for_certificate(
    client: &dyn CsrClient,
    name: &str,
    uid: &str,
    ctx: Context,
) -> Result<Vec<u8>> {
    let issued: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));

    // The condition func of csr.go:242-296.
    let condition: ConditionFunc<CertificateSigningRequest> = {
        let issued = Arc::clone(&issued);
        let (name, uid) = (name.to_string(), uid.to_string());
        Box::new(move |event: &WatchItem<CertificateSigningRequest>| {
            let csr = match event {
                Ok(WatchEvent::Added(csr)) | Ok(WatchEvent::Modified(csr)) => csr,
                Ok(WatchEvent::Deleted(_)) => bail!("csr {name:?} was deleted"),
                _ => return Ok(false),
            };
            match check_csr(csr, &uid)? {
                Some(cert) => {
                    tracing::debug!(
                        "Certificate signing request is issued: {}",
                        csr.metadata.name
                    );
                    *issued.lock().unwrap() = Some(cert);
                    Ok(true)
                }
                None => Ok(false),
            }
        })
    };

    // `UntilWithSync`: the informer produces the events, `UntilWithoutRetry`
    // consumes them. The informer never ends on its own.
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let watcher = Watcher::new(rx, || {});
    let until = until_without_retry(ctx, watcher, vec![condition]);
    let (_, result) = tokio::select! {
        r = until => r,
        _ = informer(client, name, tx) => unreachable!("the informer runs until cancelled"),
    };
    match result {
        Ok(()) => issued
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| anyhow!("certificate signing request was not issued")),
        Err(UntilError::Interrupted) => bail!("timed out waiting for the condition"),
        Err(e) => Err(anyhow!(
            "cannot watch on the certificate signing request: {e}"
        )),
    }
}

/// `r.backoffManager` (reflector.go:282): the reflector's jittered exponential
/// manager, `<-backoffManager.Backoff().C()` as a sleep.
struct InformerBackoff(Mutex<ExponentialBackoffManager>);

impl InformerBackoff {
    fn new() -> Self {
        Self(Mutex::new(ExponentialBackoffManager::for_reflector()))
    }

    async fn backoff(&self) {
        let delay = self.0.lock().unwrap().next_backoff();
        tokio::time::sleep(delay).await;
    }
}

/// The list-watcher selection and informer of `WaitForCertificate`
/// (csr.go:181-234, `cache.NewIndexerInformer` in `UntilWithSync`).
///
/// First, probe whether the v1 API is available, then v1beta1, retrying every
/// second. Then run the reflector: LIST (initial state as Added events, a
/// Deleted event for an object that vanished between lists), WATCH from the
/// list's resourceVersion, and LIST again when the watch cannot continue.
async fn informer(
    client: &dyn CsrClient,
    name: &str,
    tx: tokio::sync::mpsc::Sender<WatchItem<CertificateSigningRequest>>,
) {
    let version = loop {
        // see if the v1 API is available
        match client.list(CsrVersion::V1, name).await {
            Ok(_) => break CsrVersion::V1,
            Err(e) => tracing::debug!("Error fetching v1 certificate signing request: {e}"),
        }
        // see if the v1beta1 API is available
        match client.list(CsrVersion::V1beta1, name).await {
            Ok(_) => break CsrVersion::V1beta1,
            Err(e) => tracing::debug!("Error fetching v1beta1 certificate signing request: {e}"),
        }
        // wait and try again
        tokio::time::sleep(Duration::from_secs(1)).await;
    };

    // `r.backoffManager` (reflector.go:282): 800ms..30s, factor 2, jitter 1.0.
    // Like upstream it is ONE manager for the whole lifecycle: `RunWithContext`
    // (reflector.go:351-365) runs `ListAndWatch` under `wait.BackoffUntil`
    // (sliding), so every return to LIST waits on it, and `watch` waits on the
    // same manager for 429 / connection refused.
    let backoff = InformerBackoff::new();
    // The informer's store: the object, once known.
    let mut known: Option<CertificateSigningRequest> = None;
    let send = |item: WatchItem<CertificateSigningRequest>| {
        let tx = tx.clone();
        async move { tx.send(item).await.is_ok() }
    };
    loop {
        let list = match client.list(version, name).await {
            Ok(list) => list,
            Err(e) => {
                tracing::debug!("Failed to list certificate signing request: {e}");
                // ListAndWatch returned an error: BackoffUntil waits.
                backoff.backoff().await;
                continue;
            }
        };
        // DeltaFIFO.Replace: Sync/Replaced for what the list has, Deleted for
        // what the store had and the list no longer has.
        let event = match (list.items.into_iter().next(), known.take()) {
            (Some(csr), None) => Some(WatchEvent::Added(csr)),
            (Some(csr), Some(_)) => Some(WatchEvent::Modified(csr)),
            // DeletedFinalStateUnknown: the last known state is delivered.
            (None, Some(last)) => Some(WatchEvent::Deleted(last)),
            (None, None) => None,
        };
        if let Some(WatchEvent::Added(o) | WatchEvent::Modified(o)) = &event {
            known = Some(o.clone());
        }
        if let Some(event) = event {
            if !send(Ok(event)).await {
                return;
            }
        }

        let mut rv = list.resource_version;
        loop {
            let mut stream = match client.watch(version, name, &rv).await {
                Ok(s) => s,
                // `Reflector.watch` (reflector.go:537-549): a failure to START the
                // watch that `isWatchErrorRetriable` accepts (429, connection
                // refused) backs off and watches again from the same
                // resourceVersion, without a LIST; any other error returns to
                // the LIST cycle.
                Err(e) if is_watch_error_retriable(&e) => {
                    tracing::debug!("Watch failed - backing off: {e}");
                    backoff.backoff().await;
                    continue;
                }
                Err(e) => {
                    tracing::debug!("Failed to watch certificate signing request: {e}");
                    break;
                }
            };
            // `Reflector.watch` (reflector.go:558-582): after a watch error the
            // reflector returns to LIST, except for 429 (back off and watch
            // again) and an internal error while `MaxInternalErrorRetryDuration`
            // allows retrying (zero by default, so it relists too). Expired,
            // too-large resourceVersion and every other error relist.
            let mut relist = false;
            let mut too_many_requests = false;
            // handleWatch's `start` and `eventCount` (reflector.go:987-990).
            let watch_start = tokio::time::Instant::now();
            let mut events = 0usize;
            while let Some(ev) = stream.next().await {
                if ev.is_ok() {
                    events += 1;
                }
                let item: WatchItem<CertificateSigningRequest> = match ev {
                    Ok(WatchEvent::Added(o)) | Ok(WatchEvent::Modified(o)) => {
                        rv = o.0.metadata.resource_version.clone().unwrap_or(rv);
                        let event = if known.is_some() {
                            WatchEvent::Modified(o.0.clone())
                        } else {
                            WatchEvent::Added(o.0.clone())
                        };
                        known = Some(o.0);
                        Ok(event)
                    }
                    Ok(WatchEvent::Deleted(o)) => {
                        known = None;
                        Ok(WatchEvent::Deleted(o.0))
                    }
                    Ok(WatchEvent::Bookmark(o)) => {
                        rv = o.0.metadata.resource_version.clone().unwrap_or(rv);
                        continue;
                    }
                    Ok(WatchEvent::BookmarkResourceVersion(v)) => {
                        rv = v;
                        continue;
                    }
                    Err(e) => {
                        tracing::debug!("certificate signing request watch ended: {e}");
                        too_many_requests = is_too_many_requests(&e);
                        relist = !too_many_requests;
                        break;
                    }
                };
                if !send(item).await {
                    return;
                }
            }
            if relist {
                break;
            }
            if too_many_requests {
                // reflector.go:566-573: back off and watch again from the last
                // seen resourceVersion.
                backoff.backoff().await;
                continue;
            }
            // handleWatch: a watch closed within a second without an event is
            // `VeryShortWatchError` (reflector.go:987-990); `watch` returns and
            // ListAndWatch goes back to LIST.
            if events == 0 && watch_start.elapsed() < Duration::from_secs(1) {
                break;
            }
            // The watch ended normally (server timeout): `watch` loops and
            // watches again at once from the last seen resourceVersion.
        }
        // ListAndWatch returned: `BackoffUntil` (sliding) waits before the
        // next run.
        backoff.backoff().await;
    }
}
