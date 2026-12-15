//! Port of `pkg/kubelet/cm/devicemanager/plugin/v1beta1/client.go` and the
//! `ClientHandler` interface from `handler.go`: the gRPC client that dials a
//! registered device plugin's unix socket and runs its `ListAndWatch` stream.
//!
//! `Disconnect` closes the `grpc.ClientConn`, which fails every RPC and ends
//! every stream issued through clones of the stub handed out by `API()`.
//! tonic channels are reference counted, so dropping our handle would leave the
//! transport up for clones held elsewhere (the endpoint). `dial` therefore
//! hands the channel a connector whose IO is tied to a shared
//! `CancellationToken` (the `ClientConn`'s lifetime): `disconnect` cancels it,
//! the transport fails with `ConnectionAborted`, in-flight RPCs and the
//! `ListAndWatch` stream end, and the channel cannot redial (the connector
//! refuses once closed), like a closed `ClientConn`.
//!
//! Go's `context.Context` parameters (`Connect(ctx)`, `endpoint.allocate(ctx,
//! ...)`) map to future cancellation: dropping the future returned by
//! `connect`, `allocate`, ... aborts the dial / cancels the RPC (tonic resets the
//! stream on drop). Callers bound them with `tokio::time::timeout`/`select!`.

use super::pluginapi::device_plugin_client::DevicePluginClient;
use super::pluginapi::{Empty, ListAndWatchResponse};
use async_trait::async_trait;
use hyper_util::rt::TokioIo;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

/// `errFailedToDialDevicePlugin` (`handler.go`).
pub const ERR_FAILED_TO_DIAL_DEVICE_PLUGIN: &str = "failed to dial device plugin:";
/// The dial `context.WithTimeout(ctx, 10*time.Second)` in `dial`.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// `plugin.DevicePlugin`: access to a connected plugin's API, resource and socket.
pub trait DevicePlugin: Send + Sync {
    fn api(&self) -> Option<DevicePluginClient<Channel>>;
    fn resource(&self) -> &str;
    fn socket_path(&self) -> &str;
}

/// `plugin.ClientHandler` (`handler.go`).
#[async_trait]
pub trait ClientHandler: Send + Sync {
    async fn plugin_connected(
        &self,
        resource: &str,
        plugin: Arc<dyn DevicePlugin>,
    ) -> Result<(), PluginError>;
    fn plugin_disconnected(&self, resource: &str);
    fn plugin_list_and_watch_receiver(&self, resource: &str, response: ListAndWatchResponse);
}

#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    #[error("{ERR_FAILED_TO_DIAL_DEVICE_PLUGIN} {0}")]
    Dial(String),
    #[error("{0}")]
    Handler(String),
}

/// `client` (`NewPluginClient`).
pub struct PluginClient {
    resource: String,
    socket: String,
    handler: Arc<dyn ClientHandler>,
    api: Mutex<Option<DevicePluginClient<Channel>>>,
    /// `grpc *grpc.ClientConn`: cancelled by `disconnect` to close the transport.
    conn: Mutex<Option<CancellationToken>>,
}

impl PluginClient {
    /// `NewPluginClient`.
    pub fn new(resource: &str, socket_path: &str, handler: Arc<dyn ClientHandler>) -> Arc<Self> {
        Arc::new(Self {
            resource: resource.to_string(),
            socket: socket_path.to_string(),
            handler,
            api: Mutex::new(None),
            conn: Mutex::new(None),
        })
    }

    /// `Connect`: dial the plugin socket, then tell the handler.
    pub async fn connect(self: &Arc<Self>) -> Result<(), PluginError> {
        let (api, conn) = dial(&self.socket).await.inspect_err(|e| {
            tracing::error!(path = %self.socket, error = %e, "Unable to connect to device plugin client with socket path");
        })?;
        *self.conn.lock().unwrap() = Some(conn);
        *self.api.lock().unwrap() = Some(api);
        self.handler
            .plugin_connected(&self.resource, self.clone())
            .await
    }

    /// `Run`: consume the `ListAndWatch` stream, handing every response to the
    /// handler, until the stream or the call ends.
    pub async fn run(&self) {
        let Some(mut api) = self.api() else {
            return;
        };
        let mut stream = match api.list_and_watch(Empty {}).await {
            Ok(r) => r.into_inner(),
            Err(e) => {
                tracing::error!(resource = %self.resource, error = %e, "ListAndWatch ended unexpectedly for device plugin");
                return;
            }
        };
        loop {
            match stream.message().await {
                Ok(Some(response)) => {
                    tracing::debug!(resource = %self.resource, resource_capacity = response.devices.len(), "State pushed for device plugin");
                    self.handler
                        .plugin_list_and_watch_receiver(&self.resource, response);
                }
                Ok(None) => {
                    tracing::error!(resource = %self.resource, "ListAndWatch ended unexpectedly for device plugin");
                    return;
                }
                Err(e) => {
                    tracing::error!(resource = %self.resource, error = %e, "ListAndWatch ended unexpectedly for device plugin");
                    return;
                }
            }
        }
    }

    /// `Disconnect`.
    pub fn disconnect(&self) {
        // `c.grpc.Close()`: tears down the transport under every clone of the stub.
        if let Some(conn) = self.conn.lock().unwrap().take() {
            conn.cancel();
        }
        self.api.lock().unwrap().take();
        self.handler.plugin_disconnected(&self.resource);
        tracing::debug!(resource = %self.resource, "Device plugin disconnected");
    }
}

impl DevicePlugin for PluginClient {
    fn api(&self) -> Option<DevicePluginClient<Channel>> {
        self.api.lock().unwrap().clone()
    }
    fn resource(&self) -> &str {
        &self.resource
    }
    fn socket_path(&self) -> &str {
        &self.socket
    }
}

/// `dial`: blocking connect to the plugin's unix socket with a 10s timeout.
/// Returns the stub and the token that closes its connection.
async fn dial(
    unix_socket_path: &str,
) -> Result<(DevicePluginClient<Channel>, CancellationToken), PluginError> {
    let path = PathBuf::from(unix_socket_path);
    let conn = CancellationToken::new();
    let connector_conn = conn.clone();
    // The URI is a placeholder; the connector always dials `path`.
    let endpoint = Endpoint::try_from("http://localhost")
        .map_err(|e| PluginError::Dial(e.to_string()))?
        .connect_timeout(DIAL_TIMEOUT);
    let channel = tokio::time::timeout(
        DIAL_TIMEOUT,
        endpoint.connect_with_connector(service_fn(move |_: Uri| {
            let path = path.clone();
            let conn = connector_conn.clone();
            async move {
                if conn.is_cancelled() {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        "grpc: the client connection is closing",
                    ));
                }
                let stream = tokio::net::UnixStream::connect(path).await?;
                Ok::<_, io::Error>(ClosableIo::new(TokioIo::new(stream), conn))
            }
        })),
    )
    .await
    .map_err(|_| PluginError::Dial("context deadline exceeded".to_string()))?
    .map_err(|e| PluginError::Dial(e.to_string()))?;
    Ok((DevicePluginClient::new(channel), conn))
}

/// Transport IO that fails once its connection token is cancelled: the
/// `grpc.ClientConn.Close()` equivalent for every clone of a tonic channel.
struct ClosableIo<T> {
    inner: T,
    closed: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl<T> ClosableIo<T> {
    fn new(inner: T, conn: CancellationToken) -> Self {
        Self {
            inner,
            closed: Box::pin(conn.cancelled_owned()),
        }
    }

    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<io::Error> {
        self.closed
            .as_mut()
            .poll(cx)
            .map(|()| io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed"))
    }
}

impl<T: hyper::rt::Read + Unpin> hyper::rt::Read for ClosableIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        if let Poll::Ready(e) = self.poll_closed(cx) {
            return Poll::Ready(Err(e));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<T: hyper::rt::Write + Unpin> hyper::rt::Write for ClosableIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let Poll::Ready(e) = self.poll_closed(cx) {
            return Poll::Ready(Err(e));
        }
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Poll::Ready(e) = self.poll_closed(cx) {
            return Poll::Ready(Err(e));
        }
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if let Poll::Ready(e) = self.poll_closed(cx) {
            return Poll::Ready(Err(e));
        }
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }
}
