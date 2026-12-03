//! Port of `pkg/kubelet/cm/devicemanager/plugin/v1beta1/client.go` and the
//! `ClientHandler` interface from `handler.go`: the gRPC client that dials a
//! registered device plugin's unix socket and runs its `ListAndWatch` stream.
//!
//! Deviation: Go's `Disconnect` closes the `grpc.ClientConn`, which also fails
//! RPCs issued through clones of the stub handed out by `API()`. tonic channels
//! are reference counted, so `disconnect` drops this client's channel and
//! notifies the handler; clones held elsewhere (the endpoint) live until dropped.

use super::pluginapi::device_plugin_client::DevicePluginClient;
use super::pluginapi::{Empty, ListAndWatchResponse};
use async_trait::async_trait;
use hyper_util::rt::TokioIo;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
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
}

impl PluginClient {
    /// `NewPluginClient`.
    pub fn new(resource: &str, socket_path: &str, handler: Arc<dyn ClientHandler>) -> Arc<Self> {
        Arc::new(Self {
            resource: resource.to_string(),
            socket: socket_path.to_string(),
            handler,
            api: Mutex::new(None),
        })
    }

    /// `Connect`: dial the plugin socket, then tell the handler.
    pub async fn connect(self: &Arc<Self>) -> Result<(), PluginError> {
        let api = dial(&self.socket).await.inspect_err(|e| {
            tracing::error!(path = %self.socket, error = %e, "Unable to connect to device plugin client with socket path");
        })?;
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
async fn dial(unix_socket_path: &str) -> Result<DevicePluginClient<Channel>, PluginError> {
    let path = PathBuf::from(unix_socket_path);
    // The URI is a placeholder; the connector always dials `path`.
    let endpoint = Endpoint::try_from("http://localhost")
        .map_err(|e| PluginError::Dial(e.to_string()))?
        .connect_timeout(DIAL_TIMEOUT);
    let channel = tokio::time::timeout(
        DIAL_TIMEOUT,
        endpoint.connect_with_connector(service_fn(move |_: Uri| {
            let path = path.clone();
            async move {
                let stream = tokio::net::UnixStream::connect(path).await?;
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        })),
    )
    .await
    .map_err(|_| PluginError::Dial("context deadline exceeded".to_string()))?
    .map_err(|e| PluginError::Dial(e.to_string()))?;
    Ok(DevicePluginClient::new(channel))
}
