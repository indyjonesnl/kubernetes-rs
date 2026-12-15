//! Client side of the DRA kubelet plugin API.
//!
//! Port of the parts of `pkg/kubelet/cm/dra/plugin` that talk to a DRA driver:
//!
//! - `dra_plugin.go`: `DRAPlugin` (`NodePrepareResources`,
//!   `NodeUnprepareResources`, chosen-service dispatch, `defaultClientCallTimeout`,
//!   dialing the driver's unix socket) and `servicesSupportedByKubelet`.
//! - `dra_plugin_manager.go`: `DRAPluginManager` as a plugin-manager handler
//!   (`ValidatePlugin`, `RegisterPlugin`, `DeRegisterPlugin`, `add`, `remove`,
//!   `get`, `GetPlugin`) and `validateSupportedServices`.
//! - `staging/src/k8s.io/kubelet/pkg/apis/dra/v1beta1/conversion.go`
//!   (`V1Beta1ClientWrapper`): a plugin that only serves `v1beta1.DRAPlugin` is
//!   called through that service and its messages are converted to and from v1.
//!
//! - `monitoredPlugin` (`HandleConn`): the connection state of every plugin,
//!   which `get` uses to prefer a connected plugin (see [`ConnectionMonitor`]).
//!
//! Not ported here (later slices of the DRA kubelet work): the ResourceSlice
//! wiping the connection state drives (`sync`, `pendingWipes`), the
//! `DRAResourceHealth` stream (`NodeWatchResources`) and the gRPC metrics
//! interceptor.

use crate::pluginmanager::cache::PluginHandler;
use async_trait::async_trait;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

/// Generated from `proto/dra/v1/api.proto` (package
/// `k8s.io.kubelet.pkg.apis.dra.v1`).
#[allow(clippy::result_large_err, clippy::large_enum_variant)]
pub mod v1 {
    tonic::include_proto!("k8s.io.kubelet.pkg.apis.dra.v1");
}

/// Generated from `proto/dra/v1beta1/api.proto` (package
/// `k8s.io.kubelet.pkg.apis.dra.v1beta1`).
#[allow(clippy::result_large_err, clippy::large_enum_variant)]
pub mod v1beta1 {
    tonic::include_proto!("k8s.io.kubelet.pkg.apis.dra.v1beta1");
}

/// `drapbv1.DRAPluginService` (`kubelet/pkg/apis/dra/v1/types.go`).
pub const DRA_PLUGIN_SERVICE_V1: &str = "v1.DRAPlugin";
/// `drapbv1beta1.DRAPluginService` (`kubelet/pkg/apis/dra/v1beta1/types.go`).
pub const DRA_PLUGIN_SERVICE_V1BETA1: &str = "v1beta1.DRAPlugin";

/// `defaultClientCallTimeout` (`dra_plugin.go`): how long a DRA driver has to
/// answer any of the gRPC calls; half of the kubelet retry period.
pub const DEFAULT_CLIENT_CALL_TIMEOUT: Duration = Duration::from_secs(45);

/// `servicesSupportedByKubelet` (`dra_plugin.go`): all API versions supported
/// by the wrapper, most recent first.
pub const SERVICES_SUPPORTED_BY_KUBELET: [&str; 2] =
    [DRA_PLUGIN_SERVICE_V1, DRA_PLUGIN_SERVICE_V1BETA1];

/// `DRAPluginManager.validateSupportedServices` (`dra_plugin_manager.go`):
/// the highest supported gRPC service for `NodePrepareResources` and
/// `NodeUnprepareResources`, or an error if the plugin is unusable.
pub fn validate_supported_services(supported_services: &[String]) -> Result<String, String> {
    if supported_services.is_empty() {
        return Err("empty list of supported gRPC services (aka supported versions)".to_string());
    }
    // Pick most recent version if available: the plugin's own order decides,
    // as upstream iterates over `supportedServices`.
    for service in supported_services {
        if SERVICES_SUPPORTED_BY_KUBELET.contains(&service.as_str()) {
            return Ok(service.clone());
        }
    }
    Err(format!(
        "none of services supported by the plugin ({supported_services:?}) are supported by the kubelet ({SERVICES_SUPPORTED_BY_KUBELET:?})"
    ))
}

/// `DRAPlugin` (`dra_plugin.go`): one registered plugin of a DRA driver. It
/// implements the kubelet operations for preparing/unpreparing by calling the
/// gRPC interface the plugin implements.
#[derive(Clone, Debug)]
pub struct DraPlugin {
    driver_name: String,
    endpoint: String,
    /// e.g. [`DRA_PLUGIN_SERVICE_V1`]
    chosen_service: String,
    client_call_timeout: Duration,
    channel: Channel,
    /// `monitoredPlugin.connected`.
    monitor: Arc<ConnectionMonitor>,
}

impl DraPlugin {
    /// Whether the plugin's gRPC connection is currently established
    /// (`monitoredPlugin.connected`).
    pub fn connected(&self) -> bool {
        self.monitor.state.connected.load(Ordering::SeqCst)
    }

    pub fn driver_name(&self) -> &str {
        &self.driver_name
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn chosen_service(&self) -> &str {
        &self.chosen_service
    }

    pub fn client_call_timeout(&self) -> Duration {
        self.client_call_timeout
    }

    fn request<T>(&self, msg: T) -> tonic::Request<T> {
        // `context.WithTimeout(ctx, p.clientCallTimeout)`: tonic sends the
        // deadline as `grpc-timeout` and enforces it client side (reported as
        // `Cancelled`, which `deadline` maps to `DeadlineExceeded`).
        let mut req = tonic::Request::new(msg);
        req.set_timeout(self.client_call_timeout);
        req
    }

    /// `DRAPlugin.NodePrepareResources`.
    #[allow(clippy::result_large_err)] // tonic::Status is tonic's own error type
    pub async fn node_prepare_resources(
        &self,
        req: v1::NodePrepareResourcesRequest,
    ) -> Result<v1::NodePrepareResourcesResponse, tonic::Status> {
        match self.chosen_service.as_str() {
            DRA_PLUGIN_SERVICE_V1BETA1 => {
                let mut client =
                    v1beta1::dra_plugin_client::DraPluginClient::new(self.channel.clone());
                let resp = client
                    .node_prepare_resources(self.request(prepare_request_to_v1beta1(req)))
                    .await
                    .map_err(deadline)?
                    .into_inner();
                Ok(prepare_response_from_v1beta1(resp))
            }
            DRA_PLUGIN_SERVICE_V1 => {
                let mut client = v1::dra_plugin_client::DraPluginClient::new(self.channel.clone());
                Ok(client
                    .node_prepare_resources(self.request(req))
                    .await
                    .map_err(deadline)?
                    .into_inner())
            }
            other => Err(unsupported_service(other)),
        }
    }

    /// `DRAPlugin.NodeUnprepareResources`.
    #[allow(clippy::result_large_err)] // tonic::Status is tonic's own error type
    pub async fn node_unprepare_resources(
        &self,
        req: v1::NodeUnprepareResourcesRequest,
    ) -> Result<v1::NodeUnprepareResourcesResponse, tonic::Status> {
        match self.chosen_service.as_str() {
            DRA_PLUGIN_SERVICE_V1BETA1 => {
                let mut client =
                    v1beta1::dra_plugin_client::DraPluginClient::new(self.channel.clone());
                let resp = client
                    .node_unprepare_resources(self.request(unprepare_request_to_v1beta1(req)))
                    .await
                    .map_err(deadline)?
                    .into_inner();
                Ok(unprepare_response_from_v1beta1(resp))
            }
            DRA_PLUGIN_SERVICE_V1 => {
                let mut client = v1::dra_plugin_client::DraPluginClient::new(self.channel.clone());
                Ok(client
                    .node_unprepare_resources(self.request(req))
                    .await
                    .map_err(deadline)?
                    .into_inner())
            }
            other => Err(unsupported_service(other)),
        }
    }
}

/// Go's gRPC client reports an expired `context.WithTimeout` as
/// `DeadlineExceeded`; tonic's client-side timeout surfaces as `Cancelled`
/// ("Timeout expired"), so normalise it.
fn deadline(err: tonic::Status) -> tonic::Status {
    if err.code() == tonic::Code::Cancelled && err.message() == "Timeout expired" {
        return tonic::Status::deadline_exceeded("context deadline exceeded");
    }
    err
}

/// Shouldn't happen: `validate_supported_services` only returns services we
/// support.
fn unsupported_service(service: &str) -> tonic::Status {
    tonic::Status::internal(format!(
        "internal error: unsupported chosen service: {service:?}"
    ))
}

// `Convert_v1_*_To_v1beta1_*` / `Convert_v1beta1_*_To_v1_*`
// (`dra/v1beta1/zz_generated.conversion.go`, `conversion_internal.go`). The
// only field without a peer is `Device.share_id`, which v1beta1 lacks.

fn claims_to_v1beta1(claims: Vec<v1::Claim>) -> Vec<v1beta1::Claim> {
    claims
        .into_iter()
        .map(|c| v1beta1::Claim {
            namespace: c.namespace,
            uid: c.uid,
            name: c.name,
        })
        .collect()
}

fn prepare_request_to_v1beta1(
    req: v1::NodePrepareResourcesRequest,
) -> v1beta1::NodePrepareResourcesRequest {
    v1beta1::NodePrepareResourcesRequest {
        claims: claims_to_v1beta1(req.claims),
    }
}

fn unprepare_request_to_v1beta1(
    req: v1::NodeUnprepareResourcesRequest,
) -> v1beta1::NodeUnprepareResourcesRequest {
    v1beta1::NodeUnprepareResourcesRequest {
        claims: claims_to_v1beta1(req.claims),
    }
}

fn prepare_response_from_v1beta1(
    resp: v1beta1::NodePrepareResourcesResponse,
) -> v1::NodePrepareResourcesResponse {
    v1::NodePrepareResourcesResponse {
        claims: resp
            .claims
            .into_iter()
            .map(|(uid, r)| {
                (
                    uid,
                    v1::NodePrepareResourceResponse {
                        devices: r
                            .devices
                            .into_iter()
                            .map(|d| v1::Device {
                                request_names: d.request_names,
                                pool_name: d.pool_name,
                                device_name: d.device_name,
                                cdi_device_ids: d.cdi_device_ids,
                                share_id: None,
                            })
                            .collect(),
                        error: r.error,
                    },
                )
            })
            .collect(),
    }
}

fn unprepare_response_from_v1beta1(
    resp: v1beta1::NodeUnprepareResourcesResponse,
) -> v1::NodeUnprepareResourcesResponse {
    v1::NodeUnprepareResourcesResponse {
        claims: resp
            .claims
            .into_iter()
            .map(|(uid, r)| (uid, v1::NodeUnprepareResourceResponse { error: r.error }))
            .collect(),
    }
}

/// `DRAPluginManager` (`dra_plugin_manager.go`), the registration half: keeps
/// track of how to reach plugins registered for DRA drivers. Each plugin has a
/// gRPC endpoint; there may be more than one plugin per driver.
#[derive(Default)]
pub struct DraPluginManager {
    /// driver name -> plugins in the order in which they got added.
    store: Mutex<HashMap<String, Vec<DraPlugin>>>,
}

impl DraPluginManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// `DRAPluginManager.add`: store a newly registered plugin under its driver
    /// name. The gRPC connection is created once; it connects to the plugin on
    /// demand (`grpc.NewClient` is lazy as well).
    pub fn add(
        &self,
        driver_name: &str,
        endpoint: &str,
        chosen_service: &str,
        client_call_timeout: Duration,
    ) -> Result<(), String> {
        let mut store = self.store.lock().unwrap();
        let plugins = store.entry(driver_name.to_string()).or_default();
        if plugins.iter().any(|p| p.endpoint == endpoint) {
            // One plugin instance cannot hijack the endpoint of another instance.
            return Err(format!(
                "endpoint {endpoint} already registered for DRA driver plugin {driver_name}"
            ));
        }
        let monitor = Arc::new(ConnectionMonitor::default());
        let channel = dial_unix(endpoint, Arc::clone(&monitor.state)).map_err(|e| {
            format!("create gRPC connection to DRA driver {driver_name} plugin at endpoint {endpoint}: {e}")
        })?;
        // `conn.Connect()` (dra_plugin_manager.go:415): make gRPC connect even
        // if no method is called, to detect early whether a plugin is available.
        monitor.spawn_connector(channel.clone());
        plugins.push(DraPlugin {
            driver_name: driver_name.to_string(),
            endpoint: endpoint.to_string(),
            chosen_service: chosen_service.to_string(),
            client_call_timeout,
            channel,
            monitor,
        });
        Ok(())
    }

    /// `DRAPluginManager.remove`; a no-op if the plugin is unknown.
    pub fn remove(&self, driver_name: &str, endpoint: &str) {
        let mut store = self.store.lock().unwrap();
        if let Some(plugins) = store.get_mut(driver_name) {
            plugins.retain(|p| p.endpoint != endpoint);
            if plugins.is_empty() {
                store.remove(driver_name);
            }
        }
    }

    /// `DRAPluginManager.get`: heuristic: pick the most recent plugin of the
    /// driver. It is most likely the newest, except when kubelet got restarted
    /// and registered all running plugins in random order. Plugins which are
    /// connected are preferred, otherwise also disconnected ones.
    pub fn get(&self, driver_name: &str) -> Option<DraPlugin> {
        let store = self.store.lock().unwrap();
        let plugins = store.get(driver_name).filter(|p| !p.is_empty())?;
        plugins
            .iter()
            .rev()
            .find(|p| p.connected())
            .or_else(|| plugins.last())
            .cloned()
    }

    /// `DRAPluginManager.GetPlugin`: like [`Self::get`] with an informative
    /// error explaining why the driver is not usable.
    pub fn get_plugin(&self, driver_name: &str) -> Result<DraPlugin, String> {
        if driver_name.is_empty() {
            return Err("DRA driver name is empty".to_string());
        }
        self.get(driver_name)
            .ok_or_else(|| format!("DRA driver {driver_name} is not registered"))
    }
}

/// `monitoredPlugin` (`dra_plugin_manager.go:84-140`): tracks whether the gRPC
/// connection of a plugin is currently connected. Go gets `ConnBegin` /
/// `ConnEnd` from a `grpcstats.Handler`; tonic has no such hook, so the
/// connector hands out [`MonitoredStream`]s that report the same two events:
/// the stream being created (`ConnBegin`) and being dropped (`ConnEnd`).
#[derive(Default)]
struct ConnectionMonitor {
    state: Arc<ConnState>,
    /// Stops the reconnect task when the last handle to the plugin is dropped.
    /// Only `DraPlugin` holds the monitor; the channel (and so the reconnect
    /// task) holds just the [`ConnState`], which avoids a reference cycle.
    shutdown: CancellationToken,
}

/// The part of the monitor shared with the connector and the reconnect task.
#[derive(Default)]
struct ConnState {
    /// `monitoredPlugin.connected`.
    connected: AtomicBool,
    /// Signalled on `ConnEnd`.
    ended: Notify,
}

impl Drop for ConnectionMonitor {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl std::fmt::Debug for ConnectionMonitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionMonitor")
            .field("connected", &self.state.connected.load(Ordering::SeqCst))
            .finish()
    }
}

impl ConnectionMonitor {
    /// `conn.Connect()` on creation and `go m.conn.Connect()` on `ConnEnd`
    /// (dra_plugin_manager.go:127,415): gRPC does not reconnect on its own while
    /// idle, so without it a restart of the plugin would go unnoticed. The
    /// upstream comment names the alternative used here: "sending a fake gRPC
    /// method call". It fails with `Unimplemented` once connected, or
    /// `Unavailable` while the plugin is down (retried every second, bounded by
    /// the removal of the plugin).
    fn spawn_connector(&self, channel: Channel) {
        let state = Arc::clone(&self.state);
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            loop {
                if state.connected.load(Ordering::SeqCst) {
                    // Wait for `ConnEnd`; `notify_one` stores a permit, so an
                    // end that raced with the check above is not lost.
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        _ = state.ended.notified() => {}
                    }
                    continue;
                }
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = connect_once(channel.clone()) => {}
                }
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        });
    }
}

/// One call to a method no DRA driver serves; it only makes the channel connect.
async fn connect_once(channel: Channel) {
    let mut grpc = tonic::client::Grpc::new(channel);
    if grpc.ready().await.is_err() {
        return;
    }
    let path = tonic::codegen::http::uri::PathAndQuery::from_static(
        "/k8s.io.kubelet.pkg.apis.dra.v1.DRAPlugin/Connect",
    );
    let _ = tokio::time::timeout(
        Duration::from_secs(5),
        grpc.unary::<(), (), _>(
            tonic::Request::new(()),
            path,
            tonic::codec::ProstCodec::default(),
        ),
    )
    .await;
}

/// A unix socket connection that reports `ConnBegin` when it is created and
/// `ConnEnd` when it is dropped (`monitoredPlugin.HandleConn`).
struct MonitoredStream {
    inner: tokio::net::UnixStream,
    state: Arc<ConnState>,
}

impl MonitoredStream {
    fn new(inner: tokio::net::UnixStream, state: Arc<ConnState>) -> Self {
        state.connected.store(true, Ordering::SeqCst);
        Self { inner, state }
    }
}

impl Drop for MonitoredStream {
    fn drop(&mut self) {
        self.state.connected.store(false, Ordering::SeqCst);
        self.state.ended.notify_one();
    }
}

impl AsyncRead for MonitoredStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for MonitoredStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// `grpc.NewClient("unix:"+endpoint)`: a lazily connecting channel over the
/// driver's unix socket. tonic 0.12 rides hyper 1.x, so the monitored stream is
/// wrapped in `TokioIo` (as in `volume_plugins::csi_client`).
fn dial_unix(endpoint: &str, state: Arc<ConnState>) -> Result<Channel, tonic::transport::Error> {
    let path = endpoint
        .strip_prefix("unix:")
        .unwrap_or(endpoint)
        .to_string();
    // The URI is a placeholder; the connector always dials `path`.
    let ep = Endpoint::try_from("http://[::]:50051")?;
    Ok(ep.connect_with_connector_lazy(service_fn(move |_: Uri| {
        let path = path.clone();
        let state = Arc::clone(&state);
        async move {
            let stream = tokio::net::UnixStream::connect(path).await?;
            Ok::<_, std::io::Error>(TokioIo::new(MonitoredStream::new(stream, state)))
        }
    })))
}

#[async_trait]
impl PluginHandler for DraPluginManager {
    /// `ValidatePlugin`: called when the plugin manager detects a new
    /// registration socket opened by a DRA plugin.
    fn validate_plugin(
        &self,
        driver_name: &str,
        endpoint: &str,
        supported_services: &[String],
    ) -> Result<(), String> {
        validate_supported_services(supported_services).map(|_| ()).map_err(|e| {
            format!(
                "invalid supported gRPC versions of DRA driver plugin {driver_name} at endpoint {endpoint}: {e}"
            )
        })
    }

    /// `RegisterPlugin`: plugins of a DRA driver register under the name of the
    /// driver. The version array of the registration API enumerates the gRPC
    /// services the plugin provides, as `<gRPC package>.<service>` (e.g.
    /// `v1beta1.DRAPlugin`).
    async fn register_plugin(
        &self,
        driver_name: &str,
        endpoint: &str,
        supported_services: &[String],
        plugin_client_timeout: Option<Duration>,
    ) -> Result<(), String> {
        let chosen_service = validate_supported_services(supported_services).map_err(|e| {
            format!(
                "invalid supported gRPC versions of DRA driver plugin {driver_name} at endpoint {endpoint}: {e}"
            )
        })?;
        let timeout = plugin_client_timeout.unwrap_or(DEFAULT_CLIENT_CALL_TIMEOUT);
        self.add(driver_name, endpoint, &chosen_service, timeout)
    }

    /// `DeRegisterPlugin`: called after the plugin manager detected that the
    /// plugin removed its registration socket.
    async fn deregister_plugin(&self, driver_name: &str, endpoint: &str) {
        self.remove(driver_name, endpoint);
    }
}
