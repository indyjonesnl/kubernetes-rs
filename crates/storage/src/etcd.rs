use crate::corrupt_obj::{Corruption, ListErrorAggregator};
use crate::{Storage, WatchEvent, WatchStream};
use async_trait::async_trait;
use etcd_client::{
    Client, Compare, CompareOp, GetOptions, KvClient, PutOptions, TxnOp, WatchClient, WatchOptions,
};
use futures::StreamExt;
use kubernetes_rs_common::{authz::AuthzStorage, Error, Result};
use serde::{de::DeserializeOwned, Serialize};
use tracing::{debug, error, info};

/// TLS client configuration for the etcd backend, mirroring upstream
/// `storagebackend.TransportConfig` (`--etcd-certfile` / `--etcd-keyfile` /
/// `--etcd-cafile`, staging/src/k8s.io/apiserver/pkg/server/options/etcd.go:177-183).
///
/// `cert_pem` and `key_pem` are a pair: both present (a client identity) or
/// both absent (no client identity, only CA verification). Upstream fails
/// construction with a half-set pair (`baseConfig()`: "KeyFile and CertFile
/// must both be present", vendor/go.etcd.io/etcd/client/pkg/v3/transport/
/// listener.go:370). `ca_pem` is optional both ways.
#[derive(Clone)]
pub struct EtcdTlsConfig {
    pub cert_pem: Option<Vec<u8>>,
    pub key_pem: Option<Vec<u8>>,
    pub ca_pem: Option<Vec<u8>>,
}

impl EtcdTlsConfig {
    /// Build from the three flag values. Returns `None` only when no flag is
    /// set at all; a half-set cert/key pair is an error, mirroring upstream.
    pub fn from_parts(
        cert_pem: Option<Vec<u8>>,
        key_pem: Option<Vec<u8>>,
        ca_pem: Option<Vec<u8>>,
    ) -> Result<Option<Self>> {
        if cert_pem.is_some() != key_pem.is_some() {
            return Err(Error::Storage(
                "KeyFile and CertFile must both be present".to_string(),
            ));
        }
        if cert_pem.is_none() && key_pem.is_none() && ca_pem.is_none() {
            return Ok(None);
        }
        Ok(Some(Self {
            cert_pem,
            key_pem,
            ca_pem,
        }))
    }

    /// Build the tonic client TLS config this backend connects with.
    ///
    /// Mirrors upstream `TLSInfo.ClientConfig()`: a present pair becomes the
    /// client identity (`baseConfig()`); a missing pair is no identity at all
    /// (upstream then uses a `tls.Config{ServerName}` only); the CA file is
    /// applied via RootCAs either way, and without one the system trust store. Parsing errors surface at connect
    /// time; the PEM contents are validated at startup by the caller
    /// (`UpstreamCompatArgs::etcd_tls`), like upstream's fail-fast
    /// `tlsutil.NewCert`/`NewCertPool`. `server_name` overrides the verified
    /// certificate name (unix-socket endpoints).
    pub fn build(&self, server_name: Option<&str>) -> Option<tonic::transport::ClientTlsConfig> {
        let mut config = tonic::transport::ClientTlsConfig::new();
        let mut any = false;
        if let Some(ca) = &self.ca_pem {
            config = config.ca_certificate(tonic::transport::Certificate::from_pem(ca.clone()));
            any = true;
        }
        if let (Some(cert), Some(key)) = (&self.cert_pem, &self.key_pem) {
            config = config.identity(tonic::transport::Identity::from_pem(
                cert.clone(),
                key.clone(),
            ));
            any = true;
        }
        if !any {
            return None;
        }
        // No `--etcd-cafile` leaves `RootCAs` nil: the system trust store.
        if self.ca_pem.is_none() {
            config = config.with_native_roots();
        }
        // `translateEndpoint`'s `serverName` for unix sockets.
        if let Some(name) = server_name {
            config = config.domain_name(name);
        }
        Some(config)
    }
}

/// `credentials.NewTransportCredential(nil)` (client/v3/credentials): an empty
/// `tls.Config`, which verifies against the system trust store.
fn default_tls_config(server_name: Option<&str>) -> tonic::transport::ClientTlsConfig {
    let config = tonic::transport::ClientTlsConfig::new().with_native_roots();
    match server_name {
        Some(name) => config.domain_name(name),
        None => config,
    }
}

/// EtcdStorage implements the Storage trait using etcd as the backend.
///
/// The etcd `Client` is `Clone` and internally uses gRPC/tonic which
/// multiplexes requests over a single HTTP/2 connection. No mutex is needed —
/// cloning the client is cheap and allows fully concurrent access.
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

pub struct EtcdStorage {
    /// `--etcd-servers-overrides`: the storage of each overridden
    /// group/resource (see [`crate::etcd_overrides`]).
    overrides: Arc<Vec<(crate::etcd_overrides::ServerOverride, EtcdStorage)>>,
    /// `storagebackend.Config.Prefix` (`--etcd-prefix`): replaces the
    /// `/registry` that callers address keys with.
    key_prefix: Arc<str>,
    client: Client,
    /// The resolved endpoints and dial options of `client`, for
    /// [`EtcdStorage::wait_for_ready`].
    dial_target: Arc<(Vec<String>, etcd_client::ConnectOptions)>,
    /// The endpoints as configured (`client.Endpoints()`), one per resolved
    /// endpoint of `dial_target`.
    servers: Arc<Vec<String>>,
    /// The database size monitors started for this storage, aborted with it:
    /// `stopDBSizeMonitor` of its destroy function (factory/etcd3.go
    /// `newETCD3Storage`). See [`crate::db_size_monitor`].
    pub(crate) db_size_monitors: std::sync::Mutex<tokio::task::JoinSet<()>>,
    /// Keeps the loopback bridges of any `unix:` endpoints alive (see
    /// `etcd_endpoint`); aborted when the last clone of the storage drops.
    _unix_bridges: Arc<Vec<crate::etcd_endpoint::UnixBridge>>,
    /// Highest revision the backend is known to have compacted away, or 0 when
    /// nothing is known yet.
    ///
    /// Upstream keeps exactly this — an in-process integer behind a lock,
    /// `compactor.compactRevision`, read via `CompactRevision()`
    /// (staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go:133-141) and
    /// exposed on the storage interface itself
    /// (`storage/interfaces.go:278`). It is answered from memory; upstream
    /// never asks the backend "is this revision compacted?".
    ///
    /// We used to ask, once per watch reconnect. Measured on a live kine
    /// cluster: 43 rejected `Range /registry/` calls per second, sustained,
    /// with kine pegged at ~1468% CPU (14.7 of 24 cores) — enough to push a
    /// 406-spec conformance phase from 27 minutes past 107, at which point
    /// specs fail on `context deadline exceeded` and read as product defects.
    compact_revision: Arc<AtomicI64>,
    /// Page size for prefix scans in [`Storage::list`]. Defaults to
    /// [`DEFAULT_LIST_PAGE_SIZE`]; overridable so tests can walk several pages
    /// without seeding hundreds of keys.
    page_size: i64,
    /// Grants the leases TTL'd writes attach (`etcd3.store.leaseManager`).
    leases: Arc<LeaseManager>,
    /// Per-key object sizes behind `Storage::stats` (stats.go
    /// `resourceSizeEstimator`), fed by the reads and writes that hold the
    /// encoded value.
    sizes: Arc<crate::size_estimator::SizeEstimator>,
    /// Keeps the per-endpoint compactor reachable for the storage's lifetime
    /// (`etcd3.StartCompactorPerEndpoint`, factory/etcd3.go:427).
    _compactor: Arc<crate::etcd_compactor::Compactor>,
    /// Encryption at rest (`--encryption-provider-config`): upstream's etcd3
    /// store runs `transformer.TransformToStorage` before every write and
    /// `TransformFromStorage` after every read, with the storage key as the
    /// authenticated data (`etcd3/store.go` `Create`/`GuaranteedUpdate`
    /// `getState`, `decoder.go`, `watcher.go` `prepareObjs`). `None` stores
    /// values as plain JSON.
    transformers: Option<crate::transform::TransformerHandle>,
}

/// `defaultLeaseReuseDurationSeconds` and `defaultLeaseMaxObjectCount`
/// (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/lease_manager.go:29-30`).
const LEASE_REUSE_DURATION_SECONDS: i64 = 60;
const LEASE_MAX_OBJECT_COUNT: i64 = 1000;
/// `newDefaultLeaseManager` passes 0.05 as `leaseReuseDurationPercent`.
const LEASE_REUSE_DURATION_PERCENT: f64 = 0.05;

/// Port of `etcd3.leaseManager` (`lease_manager.go`). Lease operations are
/// expensive in etcd, so a write that needs a lease expiring about when the
/// previous one does reuses it instead of granting its own: every event has
/// the same TTL, and one lease per event would be one `LeaseGrant` per event.
/// Only the single previous lease is kept.
struct LeaseManager {
    /// `ReuseDurationSeconds`, `--lease-reuse-duration-seconds`.
    max_reuse_seconds: i64,
    state: std::sync::Mutex<LeaseState>,
}

#[derive(Default)]
struct LeaseState {
    prev_lease_id: i64,
    prev_expiration: Option<std::time::Instant>,
    attached_object_count: i64,
}

impl LeaseManager {
    fn new(max_reuse_seconds: i64) -> Self {
        Self {
            max_reuse_seconds,
            state: std::sync::Mutex::new(LeaseState::default()),
        }
    }

    /// `getReuseDurationSecondsLocked`.
    fn reuse_duration_seconds(&self, ttl: i64) -> i64 {
        ((LEASE_REUSE_DURATION_PERCENT * ttl as f64) as i64).min(self.max_reuse_seconds)
    }

    /// The reusable previous lease for `ttl`, if there is one (the first half
    /// of `GetLease`): it must outlive the TTL (`valid`) by no more than the
    /// reuse window (`sufficient`), and carry fewer than the maximum object
    /// count. Every call counts as an attached object, success or failure.
    fn reusable(&self, ttl: i64, now: std::time::Instant) -> Option<i64> {
        let reuse = self.reuse_duration_seconds(ttl);
        let mut st = self.state.lock().unwrap();
        st.attached_object_count += 1;
        let expiration = st.prev_expiration?;
        let valid = now + std::time::Duration::from_secs(ttl as u64) < expiration;
        let sufficient = now
            + std::time::Duration::from_secs(ttl.saturating_add(reuse).max(0) as u64)
            > expiration;
        (valid && sufficient && st.attached_object_count <= LEASE_MAX_OBJECT_COUNT)
            .then_some(st.prev_lease_id)
    }

    /// Cache a freshly granted lease (the second half of `GetLease`).
    fn granted(&self, id: i64, ttl: i64, now: std::time::Instant) {
        let mut st = self.state.lock().unwrap();
        st.prev_lease_id = id;
        st.prev_expiration = Some(now + std::time::Duration::from_secs(ttl.max(0) as u64));
        st.attached_object_count = 1;
    }
}

/// `interpretWatchError` for `etcdrpc.ErrCompacted`
/// (staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go:31-35): a watch
/// response carrying `CompactRevision != 0` (`WatchResponse.Err()`,
/// client/v3/watch.go) is a ResourceExpired 410 whose message is below, which
/// the watch handler turns into an ERROR event.
pub(crate) fn compacted_watch_error() -> Error {
    Error::Status(Box::new(kubernetes_rs_common::types::Status::failure(
        "The resourceVersion for the provided watch is too old.",
        "Expired",
        410,
    )))
}

/// End the stream right after the compaction error, as upstream's
/// `startWatching` does (`etcd3/watcher.go:389-400`): on `wres.Err()` it calls
/// `wc.sendError(err)` and `return`s, so no event with a higher
/// resourceVersion than the error is ever delivered.
///
/// A stored value the codec cannot decode ends the stream the same way: the
/// watcher's `prepareObjs` returns the transformer/codec error and
/// `serialProcessEvents` calls `sendError` and returns (`etcd3/watcher.go`), so
/// neither later events of the same response nor later responses are delivered.
pub(crate) fn end_after_compaction(stream: WatchStream) -> WatchStream {
    Box::pin(futures::stream::unfold(
        (stream, false),
        |(mut stream, done)| async move {
            if done {
                return None;
            }
            let item = stream.next().await?;
            let done = matches!(
                &item,
                Err(e) if e.reason() == "Expired" || crate::codec::is_decode_error(e)
            );
            Some((item, (stream, done)))
        },
    ))
}

/// Whether a cached compaction floor alone settles "is `revision` compacted?".
///
/// `Some(true)` means answer from memory; `None` means the floor cannot tell
/// and the backend must be asked. A floor of 0 means "nothing observed yet".
///
/// Compaction is monotonic — a revision below a floor already observed can
/// never become readable again — which is what makes the cached answer safe.
/// Upstream relies on the same monotonicity, keeping the floor with a `max`
/// (`UpdateCompactRevision`, etcd3/compact.go:139-146).
pub fn floor_settles_compaction(floor: i64, revision: i64) -> Option<bool> {
    if floor > 0 && revision <= floor {
        Some(true)
    } else {
        None
    }
}

/// etcd client dial/keepalive settings from `storagebackend/factory/etcd3.go`
/// (:63-71, applied in `newETCD3Client` :346-348).
///
/// "The short keepalive timeout and interval have been chosen to aggressively
/// detect a failed etcd server without introducing much overhead."
pub const KEEPALIVE_TIME: std::time::Duration = std::time::Duration::from_secs(30);
/// See [`KEEPALIVE_TIME`].
pub const KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// `dialTimeout`: 20s, because shorter times make TLS connections fail on
/// heavily loaded arm64 CPUs (upstream issue #64649) -- relevant to a Pi.
pub const DIAL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);
/// Pause between the attempts of [`EtcdStorage::wait_for_ready`] (gRPC backs
/// off inside the channel; etcd-client leaves that to the caller).
const DIAL_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(250);

/// Keys fetched per `RangeRequest` when listing a prefix, chosen to stay well
/// under the default 4MB gRPC message limit.
const DEFAULT_LIST_PAGE_SIZE: i64 = 500;

/// `maxLimit` (etcd3/store.go:61): the cap on a doubled LIST page.
const MAX_LIMIT: i64 = 10000;

/// Client-side gRPC message limits, ported from etcd's `clientv3`
/// (`client/v3/options.go:34-40`):
///
/// * `defaultMaxCallSendMsgSize = grpc.MaxCallSendMsgSize(2 * 1024 * 1024)`
/// * `defaultMaxCallRecvMsgSize = grpc.MaxCallRecvMsgSize(math.MaxInt32)`,
///   "because range response can easily exceed request send limits".
///
/// `clientv3` applies both to every call of every service it dials
/// (`client.go:417-430`, `defaultCallOpts`). tonic's own defaults (4 MiB
/// decode) would fail a page of large objects (helm release Secrets) with
/// `decoded message length too large`.
pub const MAX_CALL_SEND_MSG_SIZE: usize = 2 * 1024 * 1024;
/// See [`MAX_CALL_SEND_MSG_SIZE`].
pub const MAX_CALL_RECV_MSG_SIZE: usize = i32::MAX as usize;

/// The KV service client with the `clientv3` call limits applied.
///
/// `etcd-client` 0.14 only exposes the limit setters on its `KvClient` (both
/// directions) and `WatchClient` (decode); its lease and maintenance clients
/// have none, so those keep tonic's defaults. Every KV and watch call in this
/// file goes through [`kv_client`] / [`watch_client`], the single place the
/// limits are applied.
pub fn kv_client(client: &Client) -> KvClient {
    client
        .kv_client()
        .max_decoding_message_size(MAX_CALL_RECV_MSG_SIZE)
        .max_encoding_message_size(MAX_CALL_SEND_MSG_SIZE)
}

/// The watch service client with the `clientv3` receive limit applied
/// (see [`kv_client`]).
pub fn watch_client(client: &Client) -> WatchClient {
    client
        .watch_client()
        .max_decoding_message_size(MAX_CALL_RECV_MSG_SIZE)
}

/// The exclusive upper bound of a prefix range, computed the way etcd's
/// `WithPrefix` does: the prefix with its last non-`0xff` byte incremented. An
/// empty or all-`0xff` prefix has no finite bound, which etcd spells as the
/// single zero byte "scan to the end of the keyspace".
fn prefix_range_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xff {
            end.push(last + 1);
            return end;
        }
    }
    vec![0]
}

/// The `/registry` prefix every caller of [`Storage`] addresses keys with, and
/// the default of `--etcd-prefix` (`kubeoptions.DefaultEtcdPathPrefix`,
/// `pkg/kubeapiserver/options/options.go`).
pub const DEFAULT_KEY_PREFIX: &str = "/registry";

/// The etcd key for `key`: upstream's `path.Join(prefix, resourceKey)` in
/// `etcd3/store.go` `prepareKey` (`storagebackend.Config.Prefix`,
/// `--etcd-prefix`). Callers here address keys under [`DEFAULT_KEY_PREFIX`];
/// that leading segment is swapped for the configured prefix.
/// `path.Join("/", prefix)` (etcd3/store.go `New`: `pathPrefix`), i.e.
/// Go's `path.Clean("/" + prefix)`: a leading `/`, empty and `.` elements
/// dropped, `..` resolved lexically (it cannot rise above the root), no
/// trailing `/` (`"/"` for an empty prefix). `--etcd-prefix=tenant` becomes
/// `/tenant`, `/a/../b` becomes `/b`.
pub fn clean_prefix(prefix: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for elem in prefix.split('/') {
        match elem {
            "" | "." => {}
            ".." => {
                out.pop();
            }
            e => out.push(e),
        }
    }
    format!("/{}", out.join("/"))
}

pub fn to_etcd_key<'a>(prefix: &str, key: &'a str) -> std::borrow::Cow<'a, str> {
    if prefix == DEFAULT_KEY_PREFIX {
        return std::borrow::Cow::Borrowed(key);
    }
    match key.strip_prefix(DEFAULT_KEY_PREFIX) {
        Some(rest) if rest.is_empty() || rest.starts_with('/') => {
            std::borrow::Cow::Owned(format!("{}{}", prefix.trim_end_matches('/'), rest))
        }
        _ => std::borrow::Cow::Borrowed(key),
    }
}

/// Inverse of [`to_etcd_key`], for keys read back from etcd (watch events).
pub fn from_etcd_key(prefix: &str, key: &str) -> String {
    if prefix == DEFAULT_KEY_PREFIX {
        return key.to_string();
    }
    let prefix = prefix.trim_end_matches('/');
    match key.strip_prefix(prefix) {
        Some(rest) if rest.is_empty() || rest.starts_with('/') => {
            format!("{DEFAULT_KEY_PREFIX}{rest}")
        }
        _ => key.to_string(),
    }
}

impl EtcdStorage {
    /// Apply `--etcd-prefix` (`storagebackend.Config.Prefix`).
    pub fn with_key_prefix(mut self, prefix: &str) -> Self {
        self.key_prefix = Arc::from(clean_prefix(prefix));
        self
    }

    /// Give each overridden group/resource its own servers, with this
    /// storage's prefix, TLS files and transformers; each storage destination
    /// (see [`crate::etcd_overrides::storage_destinations`]) gets its own
    /// compactor (`startCompactorOnce`). Opens no connection: see
    /// [`EtcdStorage::wait_for_ready`].
    pub async fn with_server_overrides(
        mut self,
        overrides: Vec<crate::etcd_overrides::ServerOverride>,
        compaction_interval: std::time::Duration,
        tls: Option<EtcdTlsConfig>,
    ) -> Result<Self> {
        let destinations = crate::etcd_overrides::storage_destinations(overrides.iter());
        let mut targets = Vec::with_capacity(overrides.len());
        for (i, o) in overrides.into_iter().enumerate() {
            // The others are only health checked and reported in
            // componentstatuses: nothing compacts them.
            let mut target = Self::build(
                o.servers.clone(),
                destinations.contains(&i).then_some(compaction_interval),
                tls.clone(),
            )
            .await?;
            target.key_prefix = Arc::clone(&self.key_prefix);
            target.transformers = self.transformers.clone();
            // `LeaseManagerConfig` is part of every resource's storage config;
            // apply `with_lease_reuse_duration_seconds` before this.
            target.leases = Arc::new(LeaseManager::new(self.leases.max_reuse_seconds));
            targets.push((o, target));
        }
        self.overrides = Arc::new(targets);
        Ok(self)
    }

    /// The override storages to health check, one per distinct server list
    /// (see [`crate::etcd_overrides::distinct_server_lists`]).
    pub fn override_health_targets(&self) -> Vec<&EtcdStorage> {
        crate::etcd_overrides::distinct_server_lists(self.overrides.iter().map(|(o, _)| o))
            .into_iter()
            .map(|i| &self.overrides[i].1)
            .collect()
    }

    /// One monitor per server, each owning what it dials so that it does not
    /// borrow the storage.
    pub(crate) fn endpoint_monitors(&self) -> Vec<EndpointMonitor> {
        self.servers
            .iter()
            .zip(&self.dial_target.0)
            .map(|(server, address)| EndpointMonitor {
                server: server.clone(),
                address: address.clone(),
                options: self.dial_target.1.clone(),
                _unix_bridges: self._unix_bridges.clone(),
            })
            .collect()
    }

    /// The override storage destinations (`StorageFactory.Configs` without the
    /// default one).
    pub fn override_config_targets(&self) -> Vec<&EtcdStorage> {
        crate::etcd_overrides::configured_overrides(self.overrides.iter().map(|(o, _)| o))
            .into_iter()
            .map(|i| &self.overrides[i].1)
            .collect()
    }

    /// Block until the default servers, and those of every override storage
    /// destination, are connected: `newETCD3Client` (factory/etcd3.go) dials
    /// with `grpc.WithBlock()` and `DialTimeout: dialTimeout`, and
    /// `newETCD3Storage` returns that error, so the api-server does not start.
    pub async fn wait_for_ready(&self) -> Result<()> {
        self.wait_for_ready_within(DIAL_TIMEOUT).await
    }

    async fn wait_for_ready_within(&self, timeout: std::time::Duration) -> Result<()> {
        wait_for_connection(&self.dial_target, timeout).await?;
        for i in crate::etcd_overrides::storage_destinations(self.overrides.iter().map(|(o, _)| o))
        {
            wait_for_connection(&self.overrides[i].1.dial_target, timeout).await?;
        }
        Ok(())
    }

    /// The overriding storage of `key`, if its resource has one.
    fn override_for(&self, key: &str) -> Option<&EtcdStorage> {
        let targets = self
            .overrides
            .iter()
            .map(|(o, _)| (o.group.as_str(), o.resource.as_str()));
        crate::etcd_overrides::override_index(targets, key).map(|i| &self.overrides[i].1)
    }

    fn etcd_key<'a>(&self, key: &'a str) -> std::borrow::Cow<'a, str> {
        to_etcd_key(&self.key_prefix, key)
    }
}

impl EtcdStorage {
    /// Create a new EtcdStorage instance
    pub async fn new(endpoints: Vec<String>) -> Result<Self> {
        Self::new_with_compaction_interval(
            endpoints,
            crate::etcd_compactor::DEFAULT_COMPACT_INTERVAL,
            None,
        )
        .await
    }

    /// [`EtcdStorage::new`] with an explicit `CompactionInterval`
    /// (`storagebackend.Config.CompactionInterval`); zero disables compaction.
    /// `tls` is the client TLS configuration from `--etcd-certfile` /
    /// `--etcd-keyfile` / `--etcd-cafile`; with `None`, `https://` and `unixs:`
    /// endpoints use TLS against the system trust store and the rest none.
    pub async fn new_with_compaction_interval(
        endpoints: Vec<String>,
        compaction_interval: std::time::Duration,
        tls: Option<EtcdTlsConfig>,
    ) -> Result<Self> {
        Self::build(endpoints, Some(compaction_interval), tls).await
    }

    /// The client of one server list, with a compactor when
    /// `compaction_interval` is set. No connection is opened.
    async fn build(
        endpoints: Vec<String>,
        compaction_interval: Option<std::time::Duration>,
        tls: Option<EtcdTlsConfig>,
    ) -> Result<Self> {
        // tonic's rustls needs a process-default CryptoProvider. Both aws-lc-rs and
        // ring are linked in, so rustls cannot choose and panics inside
        // `Client::connect` on any https:// etcd endpoint, with or without
        // `--etcd-cafile/--etcd-certfile/--etcd-keyfile`. Go's crypto/tls has a
        // built-in provider, so upstream has no equivalent; this is Rust-specific.
        // An error means a provider is already installed, which is fine.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        // `credentialsForEndpoint` (etcd client.go:353-368): `http://` drops
        // the credentials, `https://`/`unixs:` require them and fall back to
        // the default TLS config, `unix:` and bare `host:port` use them if
        // supplied.
        let creds_required = endpoints
            .iter()
            .any(|ep| crate::etcd_endpoint::requires_credentials(ep));
        let tls_config = if tls.is_some() || creds_required {
            match crate::etcd_endpoint::plan_tls(&endpoints)? {
                crate::etcd_endpoint::TlsPlan::Drop => {
                    tracing::warn!(
                        "etcd TLS credentials ignored: every endpoint is http:// (upstream CredsDrop)"
                    );
                    None
                }
                crate::etcd_endpoint::TlsPlan::Use { server_name } => match tls.as_ref() {
                    Some(t) => t.build(server_name.as_deref()),
                    None => Some(default_tls_config(server_name.as_deref())),
                },
            }
        } else {
            None
        };
        let servers = Arc::new(endpoints.clone());
        let (endpoints, bridges) =
            crate::etcd_endpoint::resolve_endpoints(endpoints, tls_config.is_some()).await?;
        let options = dial_options(tls_config);
        let dial_target = Arc::new((endpoints.clone(), options.clone()));
        let client = Client::connect(endpoints.clone(), Some(options))
            .await
            .map_err(|e| Error::Storage(format!("Failed to connect to etcd: {}", e)))?;

        // The compactor owns the compaction floor the storage answers from.
        let backend = Arc::new(crate::etcd_compactor::EtcdCompactBackend::new(
            client.clone(),
            endpoints,
        ));
        let compactor = match compaction_interval {
            Some(interval) => {
                crate::etcd_compactor::start_compactor_per_endpoint(backend, interval)
            }
            None => crate::etcd_compactor::Compactor::new(
                backend,
                std::time::Duration::ZERO,
                false,
                None,
            ),
        };

        Ok(Self {
            overrides: Default::default(),
            key_prefix: Arc::from(DEFAULT_KEY_PREFIX),
            client,
            dial_target,
            servers,
            db_size_monitors: Default::default(),
            _unix_bridges: Arc::new(bridges),
            page_size: DEFAULT_LIST_PAGE_SIZE,
            compact_revision: compactor.compact_revision_handle(),
            _compactor: compactor,
            leases: Arc::new(LeaseManager::new(LEASE_REUSE_DURATION_SECONDS)),
            sizes: Default::default(),
            transformers: None,
        })
    }

    /// `LeaseManagerConfig.ReuseDurationSeconds`
    /// (`--lease-reuse-duration-seconds`, default 60): the cap on how long one
    /// lease is reused for further TTL'd writes.
    pub fn with_lease_reuse_duration_seconds(mut self, seconds: i64) -> Self {
        self.leases = Arc::new(LeaseManager::new(seconds));
        self
    }

    /// Apply the value transformers of `--encryption-provider-config` to every
    /// read and write (see the `transformers` field).
    pub fn with_transformers(mut self, transformers: crate::transform::TransformerHandle) -> Self {
        self.transformers = Some(transformers);
        self
    }

    /// `TransformToStorage` for the serialised object at `key`.
    fn encode_value(&self, key: &str, json: &str) -> Result<Vec<u8>> {
        match &self.transformers {
            // Storage codec first (`--storage-media-type`), then the encryption
            // transformers over its bytes, as upstream's codec feeds the
            // transformer in `etcd3/store.go`.
            Some(handle) => handle
                .to_storage_for(
                    &from_etcd_key(&self.key_prefix, key),
                    key,
                    &crate::codec::encode_value(json),
                )
                .map_err(|e| Error::Storage(format!("failed to encode {key}: {e}"))),
            None => Ok(crate::codec::encode_value(json)),
        }
    }

    /// [`Self::decode_value`] of an optional watch-event key-value; empty when
    /// the event carries none (`prepareObjs`, watcher.go).
    fn decode_kv(
        transformers: &Option<crate::transform::TransformerHandle>,
        key_prefix: &str,
        key: &str,
        kv: Option<&etcd_client::KeyValue>,
    ) -> Result<String> {
        match kv {
            Some(kv) => Self::decode_value(transformers, key_prefix, key, kv.value()),
            None => Ok(String::new()),
        }
    }

    /// `TransformFromStorage` for the stored bytes at `key`, as the JSON text
    /// the decoders read.
    fn decode_value(
        transformers: &Option<crate::transform::TransformerHandle>,
        key_prefix: &str,
        key: &str,
        raw: &[u8],
    ) -> Result<String> {
        Ok(Self::decode_value_stale(transformers, key_prefix, key, raw)?.0)
    }

    /// [`Self::decode_value`] plus the `stale` flag of `TransformFromStorage`
    /// (the value was written by a non-primary provider or key).
    fn decode_value_stale(
        transformers: &Option<crate::transform::TransformerHandle>,
        key_prefix: &str,
        key: &str,
        raw: &[u8],
    ) -> Result<(String, bool)> {
        let (bytes, stale) = match transformers {
            Some(handle) if !raw.is_empty() => handle
                .from_storage_for(&from_etcd_key(key_prefix, key), key, raw)
                .map_err(|e| Error::Storage(format!("failed to decode {key}: {e}")))?,
            _ => (raw.to_vec(), false),
        };
        Ok((crate::codec::decode_value(&bytes)?, stale))
    }

    /// The decoded JSON at the logical `key` with its `stale` flag and
    /// `mod_revision`, from ONE read (`getState`, etcd3/store.go). `None` =
    /// no such key. `GuaranteedUpdate` rewrites a stale object even when the
    /// update is otherwise a no-op, which re-encrypts it under the primary
    /// key after a rotation.
    pub async fn get_with_stale(&self, key: &str) -> Result<Option<(Vec<u8>, bool, i64)>> {
        if let Some(other) = self.override_for(key) {
            return Box::pin(other.get_with_stale(key)).await;
        }
        let key = self.etcd_key(key);
        let mut client = kv_client(&self.client);
        let resp = crate::latency::tracked(client.get(key.as_ref(), None))
            .await
            .map_err(|e| Error::Storage(format!("Failed to get resource: {}", e)))?;
        match resp.kvs().first() {
            Some(kv) => {
                let (json, stale) = Self::decode_value_stale(
                    &self.transformers,
                    &self.key_prefix,
                    &key,
                    kv.value(),
                )?;
                Ok(Some((json.into_bytes(), stale, kv.mod_revision())))
            }
            None => Ok(None),
        }
    }

    /// Override the number of keys fetched per page when listing a prefix.
    ///
    /// Production code uses the [`DEFAULT_LIST_PAGE_SIZE`]; tests lower it to
    /// exercise multi-page list behaviour cheaply.
    pub fn with_page_size(mut self, page_size: i64) -> Self {
        self.page_size = page_size;
        self
    }

    /// Helper to serialize a value to JSON
    fn serialize<T: Serialize>(value: &T) -> Result<String> {
        serde_json::to_string(value).map_err(Error::Serialization)
    }

    /// The put a write carries: attached to a lease for `ttl` seconds, or
    /// bare for `ttl == 0` -- `ttlOpts` (`etcd3/store.go`) followed by
    /// `clientv3.OpPut(key, value, opts...)`. A put without a lease detaches
    /// the key from the one it held, which is how a TTL is removed.
    async fn put_op(&self, key: &str, json: &str, ttl: u64) -> Result<TxnOp> {
        let value = self.encode_value(key, json)?;
        if ttl == 0 {
            return Ok(TxnOp::put(key, value, None));
        }
        let ttl = i64::try_from(ttl)
            .map_err(|_| Error::Storage(format!("TTL {ttl}s overflows an etcd lease")))?;
        let now = std::time::Instant::now();
        let lease = match self.leases.reusable(ttl, now) {
            Some(id) => id,
            None => {
                // Grant a little extra, so the lease can be reused.
                let granted_ttl = ttl.saturating_add(self.leases.reuse_duration_seconds(ttl));
                let mut client = self.client.clone();
                let resp = client
                    .lease_grant(granted_ttl, None)
                    .await
                    .map_err(|e| Error::Storage(format!("Failed to grant lease: {}", e)))?;
                self.leases.granted(resp.id(), granted_ttl, now);
                resp.id()
            }
        };
        Ok(TxnOp::put(
            key,
            value,
            Some(PutOptions::new().with_lease(lease)),
        ))
    }

    /// Write an existing key without a caller-supplied resourceVersion,
    /// returning the new `mod_revision`.
    ///
    /// Upstream never issues a bare `Put`: a write with no expected revision
    /// goes through `GuaranteedUpdate` (`etcd3/store.go`), which reads and
    /// decodes the current object (`getState`), applies a `ModRevision`-guarded transaction, and
    /// retries from the top, with no attempt limit (the request context ends
    /// it), when a concurrent writer moves the key underneath it. Mirroring that keeps every mutation inside the upstream RPC subset
    /// *and* closes the lost-update race a bare `Put` leaves open.
    async fn put_guaranteed(&self, key: &str, json: &str, ttl: u64) -> Result<i64> {
        let mut client = kv_client(&self.client);
        let resp = crate::latency::tracked(client.get(key, None))
            .await
            .map_err(|e| Error::Storage(format!("Failed to read resource: {}", e)))?;
        let mut current = resp.kvs().first().cloned();
        loop {
            let kv = current.ok_or_else(|| Error::NotFound(key.to_string()))?;
            // `getState`: what is about to be replaced is transformed and
            // decoded on every round; an unreadable value fails the write.
            let (data, _stale) =
                Self::decode_value_stale(&self.transformers, &self.key_prefix, key, kv.value())?;
            crate::noop_candidate(data.as_bytes(), kv.mod_revision())?;
            let expected = kv.mod_revision();
            // The failure branch's GET is upstream's `GetOnFailure: true`,
            // which `GuaranteedUpdate` always sets — it is part of the
            // recognised update shape, not an optional extra.
            let txn = etcd_client::Txn::new()
                .when(vec![Compare::mod_revision(key, CompareOp::Equal, expected)])
                .and_then(vec![self.put_op(key, json, ttl).await?])
                .or_else(vec![TxnOp::get(key, None)]);
            let resp = crate::latency::tracked(client.txn(txn))
                .await
                .map_err(|e| write_error("Failed to update resource", e))?;
            if resp.succeeded() {
                return Ok(resp.header().map(|h| h.revision()).unwrap_or(0));
            }
            // Lost the race: the next round starts from what the failed
            // transaction returned (`txnResp.KV`).
            current = resp.op_responses().into_iter().find_map(|op| match op {
                etcd_client::TxnOpResponse::Get(get) => get.kvs().first().cloned(),
                _ => None,
            });
        }
    }

    /// The shared paging walk behind [`Storage::list`] and
    /// [`Storage::list_at_revision`] — the only difference between them is
    /// whether the range reads at a pinned `revision` or live.
    ///
    /// Paginate list calls to avoid hitting the default 4MB gRPC message size
    /// limit.
    ///
    /// Every page is an explicit range bounded by the prefix — `[start,
    /// prefix_range_end)` — continuing at `lastKey + "\x00"`, exactly as
    /// upstream does (`etcd3/store.go`: `continueKey = string(lastKey) +
    /// "\x00"`). The previous code combined `with_prefix()` with
    /// `with_from_key()`; the latter wins in `etcd-client`, so page 2 asked for
    /// the unbounded range `[lastKey, +inf)` and relied on a manual prefix
    /// re-check to trim the overshoot. That is outside the RPC subset and, on
    /// backends that do not implement open-ended ranges, silently returned
    /// nothing — truncating long lists to their first page.
    async fn list_inner<T>(&self, prefix: &str, revision: Option<i64>) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        // `GetList`: "Because these metrics are for understanding the costs of
        // handling LIST requests, get them recorded even in error cases"
        // (etcd3/store.go:773-779). This store applies no selector, so every
        // evaluated object is returned.
        let mut num_fetched = 0usize;
        let mut num_evald = 0usize;
        let mut returned = 0usize;
        let r = self
            .list_pages(
                prefix,
                revision,
                &mut num_fetched,
                &mut num_evald,
                &mut returned,
            )
            .await;
        crate::metrics::record_list_for_key(prefix, num_fetched, num_evald, returned);
        r
    }

    async fn list_pages<T>(
        &self,
        prefix: &str,
        revision: Option<i64>,
        num_fetched: &mut usize,
        num_evald: &mut usize,
        returned: &mut usize,
    ) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let mut client = kv_client(&self.client);
        let page_size = self.page_size;
        let range_end = prefix_range_end(prefix.as_bytes());
        let mut results = Vec::new();
        let mut next_start: Vec<u8> = prefix.as_bytes().to_vec();
        let mut aggregator = ListErrorAggregator::from_feature_gates();
        let resource_key = from_etcd_key(&self.key_prefix, prefix);

        loop {
            let mut get_options = GetOptions::new()
                .with_range(range_end.clone())
                .with_limit(page_size);
            if let Some(rev) = revision {
                get_options = get_options.with_revision(rev);
            }

            let resp = crate::latency::tracked(client.get(next_start.clone(), Some(get_options)))
                .await
                .map_err(|e| match revision {
                    Some(rev) => {
                        Error::Storage(format!("Failed to list at revision {}: {}", rev, e))
                    }
                    None => Error::Storage(format!("Failed to list resources: {}", e)),
                })?;

            let kvs = resp.kvs();
            *num_fetched += kvs.len();
            for kv in kvs {
                let key_str = kv
                    .key_str()
                    .map_err(|e| Error::Storage(format!("Invalid UTF-8 in key: {}", e)))?;

                let json = match Self::decode_value(
                    &self.transformers,
                    &self.key_prefix,
                    key_str,
                    kv.value(),
                ) {
                    Ok(json) => json,
                    Err(e) => {
                        let corruption = corruption_of(&e, key_str, kv.mod_revision());
                        aggregator.aggregate(&resource_key, key_str, corruption, e)?;
                        continue;
                    }
                };
                let json = json.as_str();
                let mod_revision = kv.mod_revision();
                self.sizes.update_key(key_str, json.len(), mod_revision);

                // Inject resourceVersion and deserialize in one step.
                // `DecodeListItem` times exactly the codec decode
                // (etcd3/decoder.go:78-84).
                let decoded = crate::latency::tracked_decode(|| {
                    let json_with_rv = Self::inject_resource_version(json, mod_revision);
                    serde_json::from_str::<T>(&json_with_rv)
                });
                match decoded {
                    Ok(value) => {
                        results.push(value);
                        *returned = results.len();
                        *num_evald += 1;
                    }
                    Err(e) => {
                        // `recordDecodeError`, then `abortOnFirstError`
                        // (etcd3/store.go:131-146, 821-839): one bad object
                        // fails the LIST rather than being left out of it.
                        crate::metrics::record_decode_error_for_key(key_str);
                        error!("Failed to deserialize value at {}: {}", key_str, e);
                        aggregator.aggregate(
                            &resource_key,
                            key_str,
                            Corruption::Undecodable(mod_revision),
                            Error::Serialization(e),
                        )?;
                        continue;
                    }
                }
            }

            // A short page means we reached the end of the range.
            if (kvs.len() as i64) < page_size {
                break;
            }

            // Continue immediately after the last key we saw.
            match kvs.last() {
                Some(last_kv) => {
                    next_start = last_kv.key().to_vec();
                    next_start.push(0);
                }
                None => break,
            }
        }

        aggregator.finish(&resource_key)?;
        Ok(results)
    }

    /// Inject resourceVersion into a JSON string by parsing, modifying, and re-serializing.
    ///
    /// This is a single parse→modify→reserialize pass (vs the old code which did
    /// parse→Value→modify→reserialize→from_value = two full cycles). Still faster
    /// than the original approach while being completely safe against edge cases.
    pub fn inject_resource_version(json: &str, mod_revision: i64) -> String {
        let rv_str = crate::concurrency::mod_revision_to_resource_version(mod_revision);
        if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(json) {
            if let Some(metadata) = v.get_mut("metadata") {
                metadata["resourceVersion"] = serde_json::Value::String(rv_str);
            }
            // serde_json::to_string on a Value is infallible in practice
            serde_json::to_string(&v).unwrap_or_else(|_| json.to_string())
        } else {
            // Unparseable JSON — return as-is (should not happen with etcd data)
            json.to_string()
        }
    }
}

/// The key prefix with the trailing "/" `prepareKey` guarantees for a
/// recursive list; continue-token start keys are relative to it.
fn token_base(prefix: &str) -> String {
    if prefix.ends_with('/') {
        prefix.to_string()
    } else {
        format!("{prefix}/")
    }
}

/// One key/value from a ranged read, detached from the etcd response so the
/// page assembly in [`build_list_page`] is testable without an etcd.
#[doc(hidden)]
pub struct RawKv {
    pub key: String,
    /// `kv.Value`: the stored bytes, before `TransformFromStorage`.
    pub value: Vec<u8>,
    pub mod_revision: i64,
}

/// Which `corruptObjectError` a value that did not come through
/// [`EtcdStorage::decode_value`] is. A codec failure is a `DecodeListItem`
/// error, so it is counted too (`recordDecodeError`, store.go:837).
fn corruption_of(e: &Error, key: &str, mod_revision: i64) -> Corruption {
    if crate::codec::is_decode_error(e) {
        crate::metrics::record_decode_error_for_key(key);
        Corruption::Undecodable(mod_revision)
    } else {
        Corruption::Untransformable
    }
}

/// Assembles one `list_paginated` page from a ranged read. Ports the
/// per-response part of `etcd3/store.go` `GetList`:
///
/// * `len(getResp.Kvs) == 0 && hasMore` is an error (store.go:805-807);
/// * a value that fails to decode aborts the LIST with that error
///   (`defaultListErrorAggregatorFactory` -> `abortOnFirstError`,
///   store.go:131-146, 835-839); the decode error is still recorded first
///   (`recordDecodeError`, store.go:847). With the
///   `AllowUnsafeMalformedObjectDeletion` gate on, [`ListErrorAggregator`]
///   collects the errors instead;
/// * the continue token is issued only when `hasMore` (`PrepareContinueToken`).
#[doc(hidden)]
pub fn build_list_page<T>(
    prefix: &str,
    raw: Vec<RawKv>,
    more: bool,
    page_rv: i64,
) -> Result<(Vec<T>, Option<String>)>
where
    T: DeserializeOwned,
{
    let mut aggregator = ListErrorAggregator::from_feature_gates();
    let plain = |_: &str, raw: &[u8]| crate::codec::decode_value(raw);
    let page = build_list_page_with(
        prefix,
        prefix,
        raw,
        more,
        page_rv,
        usize::MAX,
        &plain,
        &mut aggregator,
    )?;
    aggregator.finish(prefix)?;
    Ok(page)
}

/// [`build_list_page`] leaving the errors the `aggregator` kept to the caller,
/// which reads on to fill the page before it reports them. `transform` is
/// `TransformFromStorage` for the bytes stored at a key, and `room` the number
/// of objects the page can still take: no value is evaluated past it.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn build_list_page_with<T>(
    prefix: &str,
    resource_key: &str,
    raw: Vec<RawKv>,
    more: bool,
    page_rv: i64,
    room: usize,
    transform: &dyn Fn(&str, &[u8]) -> Result<String>,
    aggregator: &mut ListErrorAggregator,
) -> Result<(Vec<T>, Option<String>)>
where
    T: DeserializeOwned,
{
    if raw.is_empty() && more {
        return Err(Error::Storage(
            "no results were found, but etcd indicated there were more values remaining"
                .to_string(),
        ));
    }
    let mut out = Vec::with_capacity(raw.len());
    let mut num_evald = 0usize;
    let mut result = Ok(());
    let mut has_more = more;
    let mut last_key = None;
    for kv in &raw {
        // `paging && v.Len() >= limit` (store.go:812-815).
        if out.len() >= room {
            has_more = true;
            break;
        }
        last_key = Some(&kv.key);
        // `TransformFromStorage`, then `DecodeListItem`; either failure goes to
        // the aggregator (store.go:816-846).
        let json = match transform(&kv.key, &kv.value) {
            Ok(json) => json,
            Err(e) => {
                let corruption = corruption_of(&e, &kv.key, kv.mod_revision);
                if let Err(e) = aggregator.aggregate(resource_key, &kv.key, corruption, e) {
                    result = Err(e);
                    break;
                }
                continue;
            }
        };
        let decoded = crate::latency::tracked_decode(|| {
            serde_json::from_str::<T>(&EtcdStorage::inject_resource_version(
                &json,
                kv.mod_revision,
            ))
        });
        match decoded {
            Ok(v) => {
                out.push(v);
                num_evald += 1;
            }
            Err(e) => {
                crate::metrics::record_decode_error_for_key(&kv.key);
                error!("Failed to deserialize value at {}: {}", kv.key, e);
                if let Err(e) = aggregator.aggregate(
                    resource_key,
                    &kv.key,
                    Corruption::Undecodable(kv.mod_revision),
                    Error::Serialization(e),
                ) {
                    result = Err(e);
                    break;
                }
            }
        }
    }
    // Metrics are recorded even in error cases (store.go:782-786).
    crate::metrics::record_list_for_key(prefix, raw.len(), num_evald, out.len());
    result?;
    let next = match (has_more, last_key) {
        (true, Some(last)) => {
            // `EncodeContinue(lastKey+"\x00", keyPrefix, rv)` (continue.go:84).
            let base = token_base(prefix);
            let rel = last.strip_prefix(&base).ok_or_else(|| {
                Error::Storage(
                    "unable to encode next field: the key and key prefix do not match".to_string(),
                )
            })?;
            Some(crate::encode_default_token(&format!("{rel}\0"), page_rv))
        }
        _ => None,
    };
    Ok((out, next))
}

#[async_trait]
impl Storage for EtcdStorage {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.create_with_ttl(key, value, 0).await
    }

    async fn create_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if let Some(other) = self.override_for(key) {
            return other.create_with_ttl(key, value, ttl).await;
        }
        let key = self.etcd_key(key);
        let key = key.as_ref();
        crate::metrics::timed("create", key, async {
            let mut client = kv_client(&self.client);
            // Stamp system-managed creation metadata (uid, creationTimestamp,
            // generation) centrally, mirroring k8s registry.Store.Create.
            let json = {
                let mut raw = Self::serialize(value)?;
                if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(&raw) {
                    crate::metadata::ensure_create_metadata(&mut v);
                    raw = serde_json::to_string(&v).unwrap_or(raw);
                }
                raw
            };

            // Upstream's create is a single-op transaction guarded on the key not
            // existing — `OptimisticPut(key, data, 0)` in
            // `vendor/go.etcd.io/etcd/client/v3/kubernetes/client.go`:
            //
            //     txn.If(clientv3.Compare(clientv3.ModRevision(key), "=", 0))
            //        .Then(clientv3.OpPut(key, value))
            //
            // Two details are deliberate: the guard compares `ModRevision` (not
            // `Version`), and the success branch holds exactly one operation. Any
            // other shape falls outside the subset etcd-API shims implement.
            let txn = etcd_client::Txn::new()
                .when(vec![Compare::mod_revision(key, CompareOp::Equal, 0)])
                .and_then(vec![self.put_op(key, &json, ttl).await?]);

            let txn_resp = crate::latency::tracked(client.txn(txn))
                .await
                .map_err(|e| write_error("Failed to create resource", e))?;

            if !txn_resp.succeeded() {
                return Err(Error::AlreadyExists(key.to_string()));
            }

            debug!("Created resource at key: {}", key);

            // The put is the only operation in the transaction, so the response
            // header's revision *is* the new mod_revision. Upstream reads it the
            // same way (`resp.Revision = txnResp.Header.Revision`), which is why
            // the read-back GET this used to carry was always redundant.
            let mod_revision = txn_resp.header().map(|h| h.revision()).unwrap_or(0);

            self.sizes.update_key(key, json.len(), mod_revision);

            // Inject resourceVersion and deserialize
            let json_with_rv = Self::inject_resource_version(&json, mod_revision);
            serde_json::from_str(&json_with_rv).map_err(Error::Serialization)
        })
        .await
    }

    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        if let Some(other) = self.override_for(key) {
            return Storage::get(other, key).await;
        }
        let key = self.etcd_key(key);
        let key = key.as_ref();
        crate::metrics::timed("get", key, async {
            let mut client = kv_client(&self.client);

            let resp = crate::latency::tracked(client.get(key, None))
                .await
                .map_err(|e| Error::Storage(format!("Failed to get resource: {}", e)))?;

            if let Some(kv) = resp.kvs().first() {
                let mod_revision = kv.mod_revision();
                let json =
                    Self::decode_value(&self.transformers, &self.key_prefix, key, kv.value())
                        .map_err(|e| {
                            let corruption = corruption_of(&e, key, mod_revision);
                            crate::corrupt_obj::get_error(key, corruption, e)
                        })?;

                self.sizes.update_key(key, json.len(), mod_revision);
                let json_with_rv = Self::inject_resource_version(&json, mod_revision);
                serde_json::from_str(&json_with_rv).map_err(|e| {
                    // `recordDecodeError` (store.go:267).
                    crate::metrics::record_decode_error_for_key(key);
                    crate::corrupt_obj::get_error(
                        key,
                        Corruption::Undecodable(mod_revision),
                        Error::Serialization(e),
                    )
                })
            } else {
                Err(Error::NotFound(key.to_string()))
            }
        })
        .await
    }

    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.update_with_ttl(key, value, 0).await
    }

    async fn update_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if let Some(other) = self.override_for(key) {
            return other.update_with_ttl(key, value, ttl).await;
        }
        let key = self.etcd_key(key);
        let key = key.as_ref();
        crate::metrics::timed("update", key, async {
            let mut client = kv_client(&self.client);
            let json = Self::serialize(value)?;

            // Extract resourceVersion from the incoming resource
            let incoming_resource: serde_json::Value =
                serde_json::from_str(&json).map_err(Error::Serialization)?;
            let incoming_rv = crate::concurrency::extract_resource_version(
                incoming_resource
                    .get("metadata")
                    .unwrap_or(&serde_json::json!({})),
            );

            // Validate optimistic concurrency if resourceVersion is provided
            if let Some(incoming_rv) = incoming_rv.as_deref() {
                // Use a transaction to ensure atomic update with version check
                let expected_mod_revision =
                    crate::concurrency::resource_version_to_mod_revision(incoming_rv)?;
                // Upstream `OptimisticPut(key, data, expectedRevision,
                // {GetOnFailure: true})`: one guarded PUT, and a GET only in the
                // failure branch so the conflict error can name the current
                // revision.
                let txn = etcd_client::Txn::new()
                    .when(vec![Compare::mod_revision(
                        key,
                        CompareOp::Equal,
                        expected_mod_revision,
                    )])
                    .and_then(vec![self.put_op(key, &json, ttl).await?])
                    .or_else(vec![TxnOp::get(key, None)]);

                let txn_resp = crate::latency::tracked(client.txn(txn))
                    .await
                    .map_err(|e| write_error("Failed to update resource", e))?;

                if !txn_resp.succeeded() {
                    // Get the current resourceVersion from the failed txn's else branch
                    let current_rv = txn_resp
                        .op_responses()
                        .first()
                        .and_then(|resp| {
                            if let etcd_client::TxnOpResponse::Get(get_resp) = resp {
                                get_resp.kvs().first().map(|kv| {
                                    crate::concurrency::mod_revision_to_resource_version(
                                        kv.mod_revision(),
                                    )
                                })
                            } else {
                                None
                            }
                        })
                        .unwrap_or_else(|| "unknown".to_string());
                    return Err(Error::Conflict(format!(
                    "resourceVersion mismatch: resource was modified (expected: {}, current: {})",
                    incoming_rv, current_rv
                )));
                }

                debug!("Updated resource at key: {}", key);

                // Single-op success branch: the header revision is the new
                // mod_revision.
                let mod_revision = txn_resp.header().map(|h| h.revision()).unwrap_or(0);
                self.sizes.update_key(key, json.len(), mod_revision);

                let json_with_rv = Self::inject_resource_version(&json, mod_revision);
                serde_json::from_str(&json_with_rv).map_err(Error::Serialization)
            } else {
                // No resourceVersion provided — read-modify-write under a guard
                // rather than a bare PUT, matching upstream `GuaranteedUpdate`.
                let mod_revision = self.put_guaranteed(key, &json, ttl).await?;

                debug!("Updated resource at key: {}", key);
                self.sizes.update_key(key, json.len(), mod_revision);

                let json_with_rv = Self::inject_resource_version(&json, mod_revision);
                serde_json::from_str(&json_with_rv).map_err(Error::Serialization)
            }
        })
        .await
    }

    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()> {
        if let Some(other) = self.override_for(key) {
            return other.update_raw(key, value).await;
        }
        let key = self.etcd_key(key);
        let key = key.as_ref();
        let json = serde_json::to_string(value).map_err(Error::Serialization)?;

        self.put_guaranteed(key, &json, 0).await?;

        debug!("Updated resource (raw) at key: {}", key);
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        if let Some(other) = self.override_for(key) {
            return other.delete(key).await;
        }
        let key = self.etcd_key(key);
        let key = key.as_ref();
        crate::metrics::timed("delete", key, async {
            let mut client = kv_client(&self.client);

            // Upstream `OptimisticDelete` (`client/v3/kubernetes/client.go`):
            //
            //     txn.If(clientv3.Compare(clientv3.ModRevision(key), "=", rev))
            //        .Then(clientv3.OpDelete(key))
            //
            // A bare `DeleteRange` would remove a revision we never observed, and
            // sits outside the RPC subset besides. Read the current value, then
            // delete under a guard, retrying for as long as writers beat us to it
            // (`conditionalDelete`, etcd3/store.go; the request context bounds it).
            // `getState` transforms and decodes the value first, so one nothing
            // can read is never removed, unless the delete ignores store read
            // errors (`DeleteOptions.IgnoreStoreReadError`).
            loop {
                let resp = crate::latency::tracked(client.get(key, None))
                    .await
                    .map_err(|e| Error::Storage(format!("Failed to read resource: {}", e)))?;
                let kv = resp
                    .kvs()
                    .first()
                    .ok_or_else(|| Error::NotFound(key.to_string()))?;
                let expected = kv.mod_revision();
                if !crate::corrupt_obj::store_read_error_ignored() {
                    let json =
                        Self::decode_value(&self.transformers, &self.key_prefix, key, kv.value())?;
                    serde_json::from_str::<serde::de::IgnoredAny>(&json)
                        .map_err(Error::Serialization)?;
                }
                let txn = etcd_client::Txn::new()
                    .when(vec![Compare::mod_revision(key, CompareOp::Equal, expected)])
                    .and_then(vec![TxnOp::delete(key, None)])
                    .or_else(vec![TxnOp::get(key, None)]);
                let resp = crate::latency::tracked(client.txn(txn))
                    .await
                    .map_err(|e| Error::Storage(format!("Failed to delete resource: {}", e)))?;
                if resp.succeeded() {
                    debug!("Deleted resource at key: {}", key);
                    let rev = resp.header().map(|h| h.revision()).unwrap_or(0);
                    self.sizes.delete_key(key, rev);
                    return Ok(());
                }
            }
        })
        .await
    }

    /// `etcd3 store.conditionalDelete` (`etcd3/store.go:361-453`): read the
    /// object, `preconditions.Check` it, then `OptimisticDelete` under a
    /// `ModRevision == <revision read>` guard; if a writer moved the revision
    /// the guard fails, so re-read and re-check (a UID/RV that changed in
    /// between is then a precondition failure, never a delete).
    async fn delete_with_preconditions(
        &self,
        key: &str,
        preconditions: &crate::Preconditions,
    ) -> Result<()> {
        self.delete_returning_revision(key, preconditions)
            .await
            .map(drop)
    }

    async fn delete_returning_revision(
        &self,
        key: &str,
        preconditions: &crate::Preconditions,
    ) -> Result<Option<i64>> {
        if let Some(other) = self.override_for(key) {
            return other.delete_returning_revision(key, preconditions).await;
        }
        let key = self.etcd_key(key);
        let key = key.as_ref();
        crate::metrics::timed("delete", key, async {
            let mut client = kv_client(&self.client);
            loop {
                let resp = crate::latency::tracked(client.get(key, None))
                    .await
                    .map_err(|e| Error::Storage(format!("Failed to read resource: {}", e)))?;
                let kv = resp
                    .kvs()
                    .first()
                    .ok_or_else(|| Error::NotFound(key.to_string()))?;
                let expected = kv.mod_revision();
                let json =
                    Self::decode_value(&self.transformers, &self.key_prefix, key, kv.value())?;
                let obj: serde_json::Value =
                    serde_json::from_str(&Self::inject_resource_version(&json, expected))
                        .map_err(Error::Serialization)?;
                preconditions.check(key, &obj)?;

                let txn = etcd_client::Txn::new()
                    .when(vec![Compare::mod_revision(key, CompareOp::Equal, expected)])
                    .and_then(vec![TxnOp::delete(key, None)])
                    .or_else(vec![TxnOp::get(key, None)]);
                let resp = crate::latency::tracked(client.txn(txn))
                    .await
                    .map_err(|e| Error::Storage(format!("Failed to delete resource: {}", e)))?;
                if resp.succeeded() {
                    debug!("Deleted resource at key: {} (preconditions held)", key);
                    let rev = resp.header().map(|h| h.revision()).unwrap_or(0);
                    self.sizes.delete_key(key, rev);
                    return Ok(Some(rev));
                }
            }
        })
        .await
    }

    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if let Some(other) = self.override_for(prefix) {
            return Storage::list(other, prefix).await;
        }
        let prefix = self.etcd_key(prefix);
        let prefix = prefix.as_ref();
        crate::metrics::timed("list", prefix, async {
            let results = self.list_inner(prefix, None).await?;
            debug!("Listed {} resources with prefix: {}", results.len(), prefix);
            Ok(results)
        })
        .await
    }

    async fn list_at_revision<T>(&self, prefix: &str, revision: i64) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if let Some(other) = self.override_for(prefix) {
            return other.list_at_revision(prefix, revision).await;
        }
        let prefix = self.etcd_key(prefix);
        let prefix = prefix.as_ref();
        crate::metrics::timed("list", prefix, async {
            self.list_inner(prefix, Some(revision)).await
        })
        .await
    }

    /// Native paginated list: one ranged read with `limit`, not a full-prefix
    /// read sliced in memory. Ports `etcd3/store.go` `GetList` for the
    /// limit/continue case:
    ///
    /// * the continue token carries the last key returned and the revision of
    ///   the first page (`withRev`, taken from the read's own response header
    ///   `getResp.Header.Revision`); the next page starts at
    ///   `keyPrefix + start` (`continueKey`; `start` already ends in "\x00") and reads at that revision;
    /// * `hasMore` is `getResp.More`: only then is a continue token issued;
    /// * a pinned read below the compaction point is the resumable 410
    ///   (`handleCompactedErrorForPaging`, etcd3/errors.go);
    /// * the token's start key is relative to the prefix and path-cleaned by
    ///   `decode_default_token` (`DecodeContinue`), so it cannot leave the range.
    async fn list_paginated<T>(
        &self,
        prefix: &str,
        limit: usize,
        continue_token: Option<&str>,
    ) -> Result<(Vec<T>, Option<String>)>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if let Some(other) = self.override_for(prefix) {
            return other.list_paginated(prefix, limit, continue_token).await;
        }
        if limit == 0 {
            return Ok((Storage::list(self, prefix).await?, None));
        }
        // `keyPrefix, err := s.prepareKey(key, opts.Recursive)` (`GetList`).
        let prefix = self.etcd_key(prefix);
        let prefix = prefix.as_ref();
        crate::metrics::timed("list", prefix, async {
            let decoded = match continue_token {
                Some(t) => Some(crate::decode_default_token(t)?),
                None => None,
            };
            let mut start: Vec<u8> = prefix.as_bytes().to_vec();
            let mut pinned: Option<i64> = None;
            if let Some(d) = &decoded {
                // `DecodeContinue` (continue.go:51) returns `keyPrefix +
                // cleaned[1:]`: the token's start key is relative to the key
                // prefix and path-cleaned, so it cannot range outside it. The
                // start key already carries the trailing "\x00" that
                // `PrepareContinueToken` appended (`lastKey + "\x00"`).
                start = token_base(prefix).into_bytes();
                start.extend_from_slice(d.start_key.as_bytes());
                pinned = d.compacted_at.filter(|rv| *rv > 0);
                if let Some(rv) = pinned {
                    if self.is_revision_compacted(rv).await.unwrap_or(false) {
                        return Err(crate::compacted_continue_error(&d.start_key, rv));
                    }
                }
            }

            let mut aggregator = ListErrorAggregator::from_feature_gates();
            let resource_key = from_etcd_key(&self.key_prefix, prefix);
            let mut items = Vec::new();
            // The size of the next range read; `limit` stays the page's.
            let mut page_limit = limit as i64;
            loop {
                let mut options = GetOptions::new()
                    .with_range(prefix_range_end(prefix.as_bytes()))
                    .with_limit(page_limit);
                if let Some(rv) = pinned {
                    options = options.with_revision(rv);
                }
                let mut client = kv_client(&self.client);
                let resp =
                    match crate::latency::tracked(client.get(start.clone(), Some(options))).await {
                        Ok(r) => r,
                        Err(e) => {
                            let err = Error::Storage(format!("Failed to list resources: {}", e));
                            if let (Some(rv), Some(d)) = (pinned, &decoded) {
                                if crate::is_compaction_error(&err) {
                                    return Err(crate::compacted_continue_error(&d.start_key, rv));
                                }
                            }
                            return Err(err);
                        }
                    };
                // The first page establishes the pin from its own response header.
                let page_rv = pinned
                    .or_else(|| resp.header().map(|h| h.revision()))
                    .unwrap_or(0);

                let kvs = resp.kvs();
                let mut raw = Vec::with_capacity(kvs.len());
                for kv in kvs {
                    let key = kv
                        .key_str()
                        .map_err(|e| Error::Storage(format!("Invalid UTF-8 in key: {}", e)))?
                        .to_string();
                    let value = kv.value().to_vec();
                    let mod_revision = kv.mod_revision();
                    self.sizes.update_key(&key, value.len(), mod_revision);
                    raw.push(RawKv {
                        key,
                        value,
                        mod_revision,
                    });
                }
                let last_key = raw.last().map(|kv| kv.key.clone());
                let (mut page, next) = build_list_page_with::<T>(
                    prefix,
                    &resource_key,
                    raw,
                    resp.more(),
                    page_rv,
                    limit - items.len(),
                    &|key, raw| Self::decode_value(&self.transformers, &self.key_prefix, key, raw),
                    &mut aggregator,
                )?;
                items.append(&mut page);
                // `GetList` reads on until the page is full or the range ends; a
                // value the aggregator kept does not count towards the limit.
                match last_key {
                    Some(last) if resp.more() && items.len() < limit => {
                        start = last.into_bytes();
                        start.push(0);
                        pinned = Some(page_rv);
                        // "Double page size to reduce total number of calls to
                        // etcd" (store.go:873-880).
                        if page_limit < MAX_LIMIT {
                            page_limit = page_limit.saturating_mul(2).min(MAX_LIMIT);
                        }
                    }
                    _ => {
                        aggregator.finish(&resource_key)?;
                        return Ok((items, next));
                    }
                }
            }
        })
        .await
    }

    /// `storage/etcd3/stats.go` `resourceSizeEstimator.Stats`: a keys-only
    /// read of the prefix for the count, the average size from the per-key
    /// cache. Walks the range in pages like `list_inner`.
    async fn stats(&self, prefix: &str) -> Result<crate::ResourceStats> {
        if let Some(other) = self.override_for(prefix) {
            return other.stats(prefix).await;
        }
        let prefix = self.etcd_key(prefix);
        let prefix = prefix.as_ref();
        let mut client = kv_client(&self.client);
        let page_size = self.page_size;
        let range_end = prefix_range_end(prefix.as_bytes());
        let mut next_start: Vec<u8> = prefix.as_bytes().to_vec();
        let mut keys: Vec<String> = Vec::new();
        loop {
            let opts = GetOptions::new()
                .with_range(range_end.clone())
                .with_limit(page_size)
                .with_keys_only();
            let resp = crate::latency::tracked(client.get(next_start.clone(), Some(opts)))
                .await
                .map_err(|e| Error::Storage(format!("Failed to list keys: {}", e)))?;
            let kvs = resp.kvs();
            for kv in kvs {
                keys.push(
                    kv.key_str()
                        .map_err(|e| Error::Storage(format!("Invalid UTF-8 in key: {}", e)))?
                        .to_string(),
                );
            }
            if (kvs.len() as i64) < page_size {
                break;
            }
            match kvs.last() {
                Some(last) => {
                    next_start = last.key().to_vec();
                    next_start.push(0);
                }
                None => break,
            }
        }
        Ok(self.sizes.stats(prefix, &keys))
    }

    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream> {
        if let Some(other) = self.override_for(prefix) {
            return other.watch_from_revision(prefix, revision).await;
        }
        let prefix = self.etcd_key(prefix);
        let prefix = prefix.as_ref();
        let mut client = watch_client(&self.client);
        let watch_options = WatchOptions::new()
            .with_prefix()
            .with_prev_key()
            .with_start_revision(revision);
        let (watcher, stream) = client
            .watch(prefix, Some(watch_options))
            .await
            .map_err(|e| {
                Error::Storage(format!(
                    "Failed to create watch from revision {}: {}",
                    revision, e
                ))
            })?;
        info!(
            "Started watching prefix: {} from revision {}",
            prefix, revision
        );
        // Use flat_map to handle multiple events per etcd watch response.
        // etcd can batch multiple events into a single response, and we must
        // emit all of them — not just the first one.
        // IMPORTANT: Move `watcher` into the closure to keep the watch alive.
        // Dropping it closes the gRPC stream, which terminates the watch.
        let sizes = self.sizes.clone();
        let key_prefix = self.key_prefix.clone();
        let transformers = self.transformers.clone();
        let watch_stream = stream.flat_map(move |watch_resp| {
            let _ = &watcher;
            let events: Vec<Result<WatchEvent>> = match watch_resp {
                Ok(resp) if resp.compact_revision() != 0 => {
                    vec![Err(compacted_watch_error())]
                }
                Ok(resp) => {
                    resp.events().iter().map(|event| {
                        let key = event
                            .kv()
                            .map(|kv| kv.key_str().unwrap_or("").to_string())
                            .unwrap_or_default();
                        // Feed the size estimator like upstream's watch loop
                        // (storage/etcd3/watcher.go:408-415) (#2991).
                        if let Some(kv) = event.kv() {
                            match event.event_type() {
                                etcd_client::EventType::Put => {
                                    sizes.update_key(&key, kv.value().len(), kv.mod_revision())
                                }
                                etcd_client::EventType::Delete => {
                                    sizes.delete_key(&key, kv.mod_revision())
                                }
                            }
                        }
                        match event.event_type() {
                            etcd_client::EventType::Put => {
                                let raw_value = match Self::decode_kv(&transformers, &key_prefix, &key, event.kv()) {
                                    Ok(v) => v,
                                    Err(e) => return Err(e),
                                };
                                let mod_revision = event.kv().map(|kv| kv.mod_revision()).unwrap_or(0);
                                let value = Self::inject_resource_version(&raw_value, mod_revision);
                                // Distinguish create from update the way
                                // upstream does — `clientv3.Event.IsCreate()`
                                // is `Type == PUT && CreateRevision ==
                                // ModRevision` (`client/v3/watch.go`). Unlike
                                // `prev_kv` it survives compaction of the
                                // previous revision, and unlike the key
                                // `Version` field every etcd-API
                                // implementation populates it.
                                let is_create = event
                                    .kv()
                                    .map(|kv| kv.create_revision() == kv.mod_revision())
                                    .unwrap_or(false);
                                debug!("etcd watch_from_rev event: key={} mod_rev={} type={}",
                                    key, mod_revision,
                                    if is_create { "ADDED" } else { "MODIFIED" });
                                if is_create {
                                    Ok(WatchEvent::Added(from_etcd_key(&key_prefix, &key), value))
                                } else {
                                    Ok(WatchEvent::Modified(from_etcd_key(&key_prefix, &key), value))
                                }
                            }
                            etcd_client::EventType::Delete => {
                                let mod_revision = event.kv().map(|kv| kv.mod_revision()).unwrap_or(0);
                                // Use prev_kv for the deleted object's value.
                                // If prev_kv is missing (etcd compaction), construct a
                                // minimal JSON object with just metadata so watchers
                                // can still deliver the DELETE event.
                                let prev_value = if let Some(prev_kv) = event.prev_kv() {
                                    let raw = match Self::decode_kv(&transformers, &key_prefix, &key, Some(prev_kv)) {
                                        Ok(v) => v,
                                        Err(e) => return Err(e),
                                    };
                                    Self::inject_resource_version(&raw, mod_revision)
                                } else {
                                    // Extract name from key: /registry/{type}/{ns}/{name}
                                    let parts: Vec<&str> = key.split('/').collect();
                                    let name = parts.last().unwrap_or(&"");
                                    let ns = if parts.len() >= 4 { parts[parts.len()-2] } else { "" };
                                    format!(
                                        r#"{{"metadata":{{"name":"{}","namespace":"{}","resourceVersion":"{}"}}}}"#,
                                        name, ns, mod_revision
                                    )
                                };
                                Ok(WatchEvent::Deleted(from_etcd_key(&key_prefix, &key), prev_value))
                            }
                        }
                    }).collect()
                }
                Err(e) => vec![Err(Error::Storage(format!("Watch error: {}", e)))],
            };
            futures::stream::iter(events)
        });
        Ok(end_after_compaction(Box::pin(watch_stream)))
    }

    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        if let Some(other) = self.override_for(prefix) {
            return other.watch(prefix).await;
        }
        let prefix = self.etcd_key(prefix);
        let prefix = prefix.as_ref();
        let mut client = watch_client(&self.client);

        // Enable prev_kv to get the previous value on DELETE events (required for Kubernetes)
        let watch_options = WatchOptions::new().with_prefix().with_prev_key();
        let (watcher, stream) = client
            .watch(prefix, Some(watch_options))
            .await
            .map_err(|e| Error::Storage(format!("Failed to create watch: {}", e)))?;

        info!("Started watching prefix: {}", prefix);

        // Convert etcd watch stream to our WatchStream.
        // Use flat_map to handle multiple events per etcd watch response.
        // IMPORTANT: Move `watcher` into the closure to keep the watch alive.
        // Dropping it closes the gRPC stream, which terminates the watch.
        let sizes = self.sizes.clone();
        let key_prefix = self.key_prefix.clone();
        let transformers = self.transformers.clone();
        let watch_stream = stream.flat_map(move |watch_resp| {
            let _ = &watcher;
            let events: Vec<Result<WatchEvent>> = match watch_resp {
                Ok(resp) if resp.compact_revision() != 0 => {
                    vec![Err(compacted_watch_error())]
                }
                Ok(resp) => resp
                    .events()
                    .iter()
                    .map(|event| {
                        let key = event
                            .kv()
                            .map(|kv| kv.key_str().unwrap_or("").to_string())
                            .unwrap_or_default();

                        // Feed the size estimator like upstream's watch loop
                        // (storage/etcd3/watcher.go:408-415) (#2991).
                        if let Some(kv) = event.kv() {
                            match event.event_type() {
                                etcd_client::EventType::Put => {
                                    sizes.update_key(&key, kv.value().len(), kv.mod_revision())
                                }
                                etcd_client::EventType::Delete => {
                                    sizes.delete_key(&key, kv.mod_revision())
                                }
                            }
                        }
                        match event.event_type() {
                            etcd_client::EventType::Put => {
                                let raw_value = match Self::decode_kv(
                                    &transformers,
                                    &key_prefix,
                                    &key,
                                    event.kv(),
                                ) {
                                    Ok(v) => v,
                                    Err(e) => return Err(e),
                                };

                                let mod_revision =
                                    event.kv().map(|kv| kv.mod_revision()).unwrap_or(0);
                                let value = Self::inject_resource_version(&raw_value, mod_revision);

                                // See `watch_from_revision`: upstream's
                                // `IsCreate()` is `CreateRevision ==
                                // ModRevision`, not `Version == 1`.
                                let is_create = event
                                    .kv()
                                    .map(|kv| kv.create_revision() == kv.mod_revision())
                                    .unwrap_or(false);
                                if is_create {
                                    Ok(WatchEvent::Added(from_etcd_key(&key_prefix, &key), value))
                                } else {
                                    Ok(WatchEvent::Modified(
                                        from_etcd_key(&key_prefix, &key),
                                        value,
                                    ))
                                }
                            }
                            etcd_client::EventType::Delete => {
                                let raw_prev = match Self::decode_kv(
                                    &transformers,
                                    &key_prefix,
                                    &key,
                                    event.prev_kv(),
                                ) {
                                    Ok(v) => v,
                                    Err(e) => return Err(e),
                                };
                                let mod_revision =
                                    event.kv().map(|kv| kv.mod_revision()).unwrap_or(0);
                                let prev_value =
                                    Self::inject_resource_version(&raw_prev, mod_revision);
                                Ok(WatchEvent::Deleted(
                                    from_etcd_key(&key_prefix, &key),
                                    prev_value,
                                ))
                            }
                        }
                    })
                    .collect(),
                Err(e) => vec![Err(Error::Storage(format!("Watch error: {}", e)))],
            };
            futures::stream::iter(events)
        });

        Ok(end_after_compaction(Box::pin(watch_stream)))
    }

    async fn current_revision(&self) -> Result<i64> {
        let mut client = kv_client(&self.client);
        // A single-key GET of a key that does not exist: the response carries
        // the current revision in its header and no payload. (`keys_only`
        // would be a hair cheaper but is outside the RPC subset — and
        // pointless here, since this range matches at most one key.)
        let resp = crate::latency::tracked(client.get("/", None))
            .await
            .map_err(|e| Error::Storage(format!("Failed to get current revision: {}", e)))?;
        Ok(resp.header().map(|h| h.revision()).unwrap_or(0))
    }

    async fn current_revision_of(&self, prefix: &str) -> Result<i64> {
        self.override_for(prefix)
            .unwrap_or(self)
            .current_revision()
            .await
    }

    async fn is_revision_compacted_of(&self, prefix: &str, revision: i64) -> Result<bool> {
        self.override_for(prefix)
            .unwrap_or(self)
            .is_revision_compacted(revision)
            .await
    }

    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        let mut client = kv_client(&self.client);
        // Read a single key at the requested revision. etcd answers a read
        // below its compaction point with `OutOfRange` / "required revision
        // has been compacted"; anything else means the revision is still
        // served.
        //
        // Caveat: an etcd-API shim need not report compaction at all. kine
        // prunes rows on `Compact` and then answers historical reads with
        // whatever survives instead of erroring, so there this always reports
        // "not compacted" and callers fall through to a merely inconsistent
        // list rather than a 410. That is a property of the backend, not a
        // call outside the subset.
        // Answer from the cached floor when we can. Compaction only ever moves
        // forward, so a revision at or below a floor we have already observed
        // is compacted for good and needs no round trip.
        let floor = self.compact_revision.load(Ordering::Relaxed);
        if let Some(answer) = floor_settles_compaction(floor, revision) {
            return Ok(answer);
        }

        let opts = GetOptions::new().with_revision(revision);
        match crate::latency::tracked(
            client.get(self.etcd_key("/registry/").into_owned(), Some(opts)),
        )
        .await
        {
            Ok(_) => Ok(false), // revision still available
            Err(etcd_client::Error::GRpcStatus(status)) => {
                let compacted = status.code() == tonic::Code::OutOfRange
                    || status.message().contains("has been compacted");
                if compacted {
                    // Learn the floor, so every later query at or below this
                    // revision is answered from memory. `fetch_max` mirrors
                    // upstream's `UpdateCompactRevision`, which is also a max:
                    //
                    // ```text
                    // c.compactRevision = max(c.compactRevision, rev)
                    // ```
                    //
                    // (compact.go:139-146) — the floor must never move
                    // backwards on a stale or out-of-order observation.
                    self.compact_revision.fetch_max(revision, Ordering::Relaxed);
                }
                Ok(compacted)
            }
            Err(_) => Ok(false),
        }
    }
}

/// Classify a failed write. Upstream hands the raw etcd error to the handlers,
/// whose `isTooLargeError` (endpoints/handlers/rest.go:457-471) matches either
///
/// ```text
/// etcdErr.Code() == grpccodes.InvalidArgument && etcdErr.Error() == "etcdserver: request is too large"
/// grpcErr.GRPCStatus().Code() == grpccodes.ResourceExhausted && strings.Contains(grpcErr.GRPCStatus().Message(), "trying to send message larger than max")
/// ```
///
/// so the same two are tagged [`Error::StorageTooLarge`] here.
pub fn write_error(what: &str, e: etcd_client::Error) -> Error {
    let too_large = match &e {
        etcd_client::Error::GRpcStatus(status) => status_is_too_large(status),
        _ => false,
    };
    let msg = format!("{what}: {e}");
    if too_large {
        Error::StorageTooLarge(msg)
    } else {
        Error::Storage(msg)
    }
}

pub fn status_is_too_large(status: &tonic::Status) -> bool {
    (status.code() == tonic::Code::InvalidArgument
        && status.message() == "etcdserver: request is too large")
        || (status.code() == tonic::Code::ResourceExhausted
            && status
                .message()
                .contains("trying to send message larger than max"))
}

// Implement AuthzStorage for EtcdStorage
#[async_trait]
impl AuthzStorage for EtcdStorage {
    async fn get<T>(&self, key: &str, namespace: Option<&str>) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        // Build the full key based on the resource type and namespace.
        // IMPORTANT: order matters — `type_name::<RoleBinding>()` also matches
        // `contains("Role")`, so the more-specific `RoleBinding`/`ClusterRoleBinding`
        // checks must come first or they get shadowed.
        let full_key = match namespace {
            Some(ns) => {
                if std::any::type_name::<T>().contains("RoleBinding")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/rolebindings/{}/{}", ns, key)
                } else if std::any::type_name::<T>().contains("Role")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/roles/{}/{}", ns, key)
                } else {
                    format!("/registry/unknown/{}/{}", ns, key)
                }
            }
            None => {
                if std::any::type_name::<T>().contains("ClusterRoleBinding") {
                    format!("/registry/clusterrolebindings/{}", key)
                } else if std::any::type_name::<T>().contains("ClusterRole")
                    && !std::any::type_name::<T>().contains("Binding")
                {
                    format!("/registry/clusterroles/{}", key)
                } else {
                    format!("/registry/unknown/{}", key)
                }
            }
        };

        Storage::get(self, &full_key).await
    }

    async fn list<T>(&self, namespace: Option<&str>) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        // IMPORTANT: order matters — `type_name::<RoleBinding>()` also matches
        // `contains("Role")`, so the more-specific `RoleBinding`/`ClusterRoleBinding`
        // checks must come first or they get shadowed.
        let prefix = match namespace {
            Some(ns) => {
                if std::any::type_name::<T>().contains("RoleBinding")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/rolebindings/{}/", ns)
                } else if std::any::type_name::<T>().contains("Role")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/roles/{}/", ns)
                } else {
                    format!("/registry/unknown/{}/", ns)
                }
            }
            None => {
                if std::any::type_name::<T>().contains("ClusterRoleBinding") {
                    "/registry/clusterrolebindings/".to_string()
                } else if std::any::type_name::<T>().contains("ClusterRole")
                    && !std::any::type_name::<T>().contains("Binding")
                {
                    "/registry/clusterroles/".to_string()
                } else {
                    "/registry/unknown/".to_string()
                }
            }
        };

        Storage::list(self, &prefix).await
    }
}

#[cfg(test)]
mod key_prefix_tests {
    use super::*;

    /// `--etcd-prefix` swaps the `/registry` segment (upstream
    /// `path.Join(prefix, key)` in `etcd3/store.go` `prepareKey`).
    #[test]
    fn prefix_is_joined_like_path_join() {
        assert_eq!(clean_prefix("tenant"), "/tenant");
        assert_eq!(clean_prefix("/tenant/"), "/tenant");
        assert_eq!(clean_prefix("//a//b/"), "/a/b");
        assert_eq!(clean_prefix(""), "/");
        assert_eq!(clean_prefix("/tenant/../other"), "/other");
        assert_eq!(clean_prefix(".."), "/");
        assert_eq!(clean_prefix("registry"), DEFAULT_KEY_PREFIX);
        // Root prefix: keys keep a single leading slash.
        assert_eq!(to_etcd_key("/", "/registry/pods/a"), "/pods/a");
        assert_eq!(from_etcd_key("/", "/pods/a"), "/registry/pods/a");
        assert_eq!(
            to_etcd_key(&clean_prefix("tenant"), "/registry/pods/a"),
            "/tenant/pods/a"
        );
    }

    #[test]
    fn key_prefix_round_trips() {
        assert_eq!(
            to_etcd_key("/registry", "/registry/pods/a"),
            "/registry/pods/a"
        );
        assert_eq!(to_etcd_key("/t1", "/registry/pods/a"), "/t1/pods/a");
        assert_eq!(to_etcd_key("/t1/", "/registry/"), "/t1/");
        assert_eq!(to_etcd_key("/t1", "/registry"), "/t1");
        assert_eq!(to_etcd_key("/t1", "/registryx/a"), "/registryx/a");
        assert_eq!(from_etcd_key("/t1", "/t1/pods/a"), "/registry/pods/a");
        assert_eq!(from_etcd_key("/t1/", "/t1/pods/a"), "/registry/pods/a");
        assert_eq!(
            from_etcd_key("/registry", "/registry/pods/a"),
            "/registry/pods/a"
        );
        assert_eq!(
            to_etcd_key("/registry/t1", "/registry/pods/a"),
            "/registry/t1/pods/a"
        );
    }
}

#[cfg(test)]
mod watch_compaction_tests {
    use super::*;

    /// `interpretWatchError(etcdrpc.ErrCompacted)` is a ResourceExpired 410
    /// (etcd3/errors.go:31-35): code 410, reason `Expired`.
    #[test]
    fn compacted_watch_error_is_410_expired() {
        let e = compacted_watch_error();
        assert_eq!(e.status_code(), 410);
        assert_eq!(e.reason(), "Expired");
        assert_eq!(
            e.to_string(),
            "The resourceVersion for the provided watch is too old."
        );
    }

    fn ev(k: &str) -> Result<WatchEvent> {
        Ok(WatchEvent::Deleted(k.to_string(), "{}".to_string()))
    }

    /// startWatching returns after sendError: nothing follows the error.
    #[tokio::test]
    async fn stream_ends_after_compaction_error() {
        let items = vec![
            ev("a"),
            Err(compacted_watch_error()),
            ev("after"),
            ev("after2"),
        ];
        let out: Vec<_> = end_after_compaction(Box::pin(futures::stream::iter(items)))
            .collect()
            .await;
        assert_eq!(out.len(), 2);
        assert!(matches!(&out[0], Ok(WatchEvent::Deleted(k, _)) if k == "a"));
        let err = out[1].as_ref().unwrap_err();
        assert_eq!((err.status_code(), err.reason()), (410, "Expired"));
    }

    /// A decode failure is terminal like a compaction error: neither later
    /// events of the same response nor later responses follow it.
    #[tokio::test]
    async fn stream_ends_after_decode_error() {
        let bad = crate::codec::decode_value(b"k8s\0\xff\xff").unwrap_err();
        assert!(crate::codec::is_decode_error(&bad));
        let items = vec![ev("a"), Err(bad), ev("after"), ev("after2")];
        let out: Vec<_> = end_after_compaction(Box::pin(futures::stream::iter(items)))
            .collect()
            .await;
        assert_eq!(out.len(), 2);
        assert!(matches!(&out[0], Ok(WatchEvent::Deleted(k, _)) if k == "a"));
        assert!(crate::codec::is_decode_error(out[1].as_ref().unwrap_err()));
    }

    /// Without a compaction error every event passes, including other errors.
    #[tokio::test]
    async fn normal_events_pass_through() {
        let items = vec![ev("a"), Err(Error::Storage("x".into())), ev("b")];
        let out: Vec<_> = end_after_compaction(Box::pin(futures::stream::iter(items)))
            .collect()
            .await;
        assert_eq!(out.len(), 3);
    }
}

/// One server of a storage, see [`EtcdStorage::endpoint_monitors`].
pub(crate) struct EndpointMonitor {
    /// The endpoint as configured.
    pub(crate) server: String,
    /// What is dialled for it: the bridge of a `unix:` endpoint.
    address: String,
    options: etcd_client::ConnectOptions,
    _unix_bridges: Arc<Vec<crate::etcd_endpoint::UnixBridge>>,
}

impl EndpointMonitor {
    /// The database size `Status` reports, asked of this server alone so the
    /// answer is that member's.
    pub(crate) async fn db_size(&self) -> Result<i64> {
        let status = async {
            let mut client =
                Client::connect([self.address.as_str()], Some(self.options.clone())).await?;
            client.status().await
        };
        match status.await {
            Ok(status) => Ok(status.db_size()),
            Err(e) => Err(Error::Storage(e.to_string())),
        }
    }
}

/// `grpc.WithBlock()` under a `DialTimeout`: return once any endpoint of the
/// list answers, retrying until `timeout`. etcd-client has no blocking dial,
/// so a `Status` call stands in for waiting on the channel state; any answer
/// from a server, an error included, means the connection is up.
async fn wait_for_connection(
    target: &(Vec<String>, etcd_client::ConnectOptions),
    timeout: std::time::Duration,
) -> Result<()> {
    let (endpoints, options) = target;
    let probes = endpoints.iter().map(|endpoint| {
        Box::pin(async move {
            loop {
                if let Ok(mut client) = Client::connect([endpoint], Some(options.clone())).await {
                    match client.status().await {
                        Ok(_) => break,
                        // A status without a source came from the server; the
                        // transport's own errors carry one.
                        Err(etcd_client::Error::GRpcStatus(s))
                            if std::error::Error::source(&s).is_none() =>
                        {
                            break
                        }
                        Err(_) => {}
                    }
                }
                tokio::time::sleep(DIAL_RETRY_DELAY).await;
            }
            Ok::<(), Error>(())
        })
    });
    match tokio::time::timeout(timeout, futures::future::select_ok(probes)).await {
        Ok(result) => result.map(drop),
        Err(_) => Err(Error::Storage(format!(
            "Failed to connect to etcd {endpoints:?}: context deadline exceeded"
        ))),
    }
}

/// The `clientv3.Config` dial settings of `newETCD3Client`
/// (factory/etcd3.go:342-352).
fn dial_options(tls: Option<tonic::transport::ClientTlsConfig>) -> etcd_client::ConnectOptions {
    let options = etcd_client::ConnectOptions::new()
        .with_connect_timeout(DIAL_TIMEOUT)
        .with_keep_alive(KEEPALIVE_TIME, KEEPALIVE_TIMEOUT)
        // `PermitWithoutStream` is never set, so the Go client does not probe
        // when no RPC stream is active; etcd-client defaults it to true.
        .with_keep_alive_while_idle(false);
    match tls {
        Some(tls) => options.with_tls(tls),
        None => options,
    }
}

#[cfg(test)]
mod wait_for_ready_tests {
    use super::*;
    use crate::etcd_overrides::ServerOverride;
    use std::net::{SocketAddr, TcpListener};
    use std::time::Duration;

    const SHORT: Duration = Duration::from_millis(500);
    const LONG: Duration = Duration::from_secs(10);

    /// Bound then dropped: connections are refused.
    fn free_addr() -> SocketAddr {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    /// A gRPC server that answers every call `Unimplemented`.
    async fn serve(addr: SocketAddr) {
        let _ = tonic::transport::Server::builder()
            .add_routes(tonic::service::Routes::default())
            .serve(addr)
            .await;
    }

    fn server() -> String {
        let addr = free_addr();
        tokio::spawn(serve(addr));
        format!("http://{addr}")
    }

    async fn storage(endpoints: Vec<String>) -> EtcdStorage {
        EtcdStorage::new(endpoints).await.unwrap()
    }

    fn entry(resource: &str, server: &str) -> ServerOverride {
        ServerOverride {
            group: String::new(),
            resource: resource.to_string(),
            servers: vec![server.to_string()],
        }
    }

    /// Refused, and accepted but never answered (`grpc.WithBlock` waits for
    /// the server's side of the handshake).
    #[tokio::test]
    async fn unreachable_servers_time_out() {
        // Accepts TCP connections (kernel backlog) and never speaks.
        let silent = TcpListener::bind("127.0.0.1:0").unwrap();
        for addr in [free_addr(), silent.local_addr().unwrap()] {
            let storage = storage(vec![format!("http://{addr}")]).await;
            let err = storage.wait_for_ready_within(SHORT).await.unwrap_err();
            assert!(
                err.to_string().contains("context deadline exceeded"),
                "{err}"
            );
        }
    }

    #[tokio::test]
    async fn a_server_that_starts_late_is_waited_for() {
        let addr = free_addr();
        let storage = storage(vec![format!("http://{addr}")]).await;
        tokio::spawn(async move {
            tokio::time::sleep(SHORT).await;
            serve(addr).await;
        });
        storage.wait_for_ready_within(LONG).await.unwrap();
    }

    #[tokio::test]
    async fn one_reachable_endpoint_of_a_list_is_enough() {
        let storage = storage(vec![format!("http://{}", free_addr()), server()]).await;
        storage.wait_for_ready_within(LONG).await.unwrap();
    }

    #[tokio::test]
    async fn an_unreachable_override_destination_fails() {
        let storage = storage(vec![server()])
            .await
            .with_server_overrides(
                vec![entry("events", &format!("http://{}", free_addr()))],
                Duration::ZERO,
                None,
            )
            .await
            .unwrap();
        storage.wait_for_ready_within(SHORT).await.unwrap_err();
    }

    /// A shadowed entry, and one for a resource that is not stored, have no
    /// storage to dial; each server list is still health checked
    /// (`addEtcdHealthEndpoint` walks the flag entries). Their client is there
    /// for that check only: `Client::connect` opens no connection.
    #[tokio::test]
    async fn entries_without_a_storage_are_not_dialled() {
        let listen = || {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            (listener, url)
        };
        let (shadowed_server, shadowed) = listen();
        let (unknown_server, unknown) = listen();
        let used = server();
        let storage = storage(vec![server()])
            .await
            .with_lease_reuse_duration_seconds(7)
            .with_server_overrides(
                vec![
                    entry("events", &shadowed),
                    entry("events", &used),
                    entry("nosuchresources", &unknown),
                ],
                Duration::from_secs(300),
                None,
            )
            .await
            .unwrap();
        storage.wait_for_ready_within(LONG).await.unwrap();
        assert_eq!(storage.override_health_targets().len(), 3);
        assert_eq!(storage.override_config_targets().len(), 2);
        for target in storage.override_config_targets() {
            assert_eq!(target.leases.max_reuse_seconds, 7);
        }
        // Time for any background dial to arrive.
        tokio::time::sleep(SHORT).await;
        for listener in [shadowed_server, unknown_server] {
            let err = listener.accept().expect_err("a connection was opened");
            assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
        }
    }
}

#[cfg(test)]
mod dial_options_tests {
    use super::*;

    /// Pins the values of `factory/etcd3.go` `keepaliveTime`,
    /// `keepaliveTimeout` and `dialTimeout`.
    #[test]
    fn dial_options_match_upstream_constants() {
        assert_eq!(KEEPALIVE_TIME.as_secs(), 30);
        assert_eq!(KEEPALIVE_TIMEOUT.as_secs(), 10);
        assert_eq!(DIAL_TIMEOUT.as_secs(), 20);
    }

    /// The constants reach the client options. `ConnectOptions` has no
    /// getters, so this reads its derived `Debug` output.
    #[test]
    fn dial_options_apply_upstream_settings() {
        let options = format!("{:?}", dial_options(None));
        for field in [
            "keep_alive: Some((30s, 10s))",
            "keep_alive_while_idle: false",
            "connect_timeout: Some(20s)",
        ] {
            assert!(options.contains(field), "{field} missing in {options}");
        }
    }
}

#[cfg(test)]
mod lease_reuse_tests {
    use super::*;
    use std::time::{Duration, Instant};

    /// `--lease-reuse-duration-seconds` caps the reuse window
    /// (`getReuseDurationSecondsLocked`, etcd3/lease_manager.go:126-133).
    #[test]
    fn the_configured_duration_caps_the_reuse_window() {
        let leases = LeaseManager::new(10);
        assert_eq!(leases.reuse_duration_seconds(3600), 10);
        // 5% of the TTL where that is smaller.
        assert_eq!(leases.reuse_duration_seconds(100), 5);

        let now = Instant::now();
        leases.granted(7, 3610, now);
        assert_eq!(leases.reusable(3600, now + Duration::from_secs(9)), Some(7));
        assert_eq!(leases.reusable(3600, now + Duration::from_secs(11)), None);
    }
}
