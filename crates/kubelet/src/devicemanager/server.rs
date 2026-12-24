//! Port of `pkg/kubelet/cm/devicemanager/plugin/v1beta1/{server.go,handler.go,api.go}`:
//! the device-plugin `Registration` gRPC server the kubelet serves on its
//! `device-plugins/kubelet.sock`, plus the `RegistrationHandler` interface and
//! the plugin-manager (`cache.PluginHandler`) entry points.
//!
//! Deviations from upstream:
//! - tonic stops accepting on shutdown rather than `grpc.Server.Stop` severing
//!   live connections; the registration RPC is unary so this is equivalent.

use super::plugin::{ClientHandler, PluginClient};
use super::pluginapi::registration_server::{Registration, RegistrationServer};
use super::pluginapi::{Empty, RegisterRequest, SUPPORTED_VERSIONS, VERSION};
use crate::pluginmanager::cache::PluginHandler;
use async_trait::async_trait;
use kubernetes_rs_common::quota::is_extended_resource_name;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

/// `errBadSocket` (`api.go`).
pub const ERR_BAD_SOCKET: &str = "bad socketPath, must be an absolute path:";

/// `errUnsupportedVersion` (`api.go`), `%q` for the version and for
/// `api.SupportedVersions`.
fn err_unsupported_version(version: &str) -> String {
    format!(
        "requested API version {version:?} is not supported by kubelet. Supported version is {SUPPORTED_VERSIONS:?}"
    )
}

/// `errInvalidResourceName` (`api.go`).
fn err_invalid_resource_name(name: &str) -> String {
    format!("the ResourceName {name:?} is invalid")
}

/// `RegistrationHandler` (`api.go`): cleans the plugin directory on start.
pub trait RegistrationHandler: Send + Sync {
    fn cleanup_plugin_directory(&self, dir: &Path) -> Result<(), String>;
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("{ERR_BAD_SOCKET} {0}")]
    BadSocket(String),
    #[error("{0}")]
    Handler(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

struct Running {
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

struct Inner {
    socket_name: String,
    socket_dir: PathBuf,
    rhandler: Arc<dyn RegistrationHandler>,
    chandler: Arc<dyn ClientHandler>,
    clients: Mutex<HashMap<String, Arc<PluginClient>>>,
    running: tokio::sync::Mutex<Option<Running>>,
    /// `lastError`: the server is healthy until the gRPC server fails.
    last_error: Mutex<Option<String>>,
}

/// `server`: the device plugin registration server. Cheap to clone.
#[derive(Clone)]
pub struct Server(Arc<Inner>);

impl Server {
    /// `NewServer`: `socket_path` must be absolute.
    pub fn new(
        socket_path: &str,
        rh: Arc<dyn RegistrationHandler>,
        ch: Arc<dyn ClientHandler>,
    ) -> Result<Self, ServerError> {
        let path = Path::new(socket_path);
        if socket_path.is_empty() || !path.is_absolute() {
            return Err(ServerError::BadSocket(socket_path.to_string()));
        }
        let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(ServerError::BadSocket(socket_path.to_string()));
        };
        tracing::debug!(
            version = VERSION,
            socket = socket_path,
            "Creating device plugin registration server"
        );
        Ok(Self(Arc::new(Inner {
            socket_name: name.to_string_lossy().into_owned(),
            socket_dir: dir.to_path_buf(),
            rhandler: rh,
            chandler: ch,
            clients: Mutex::new(HashMap::new()),
            running: tokio::sync::Mutex::new(None),
            last_error: Mutex::new(None),
        })))
    }

    /// `GetPluginHandler` (`handler.go`): leaves the `DEPRECATION` marker
    /// in the socket directory, which tells a plugin not to register over
    /// `kubelet.sock` (`stub.go`), then returns the server as the plugin
    /// manager's handler.
    pub fn get_plugin_handler(&self) -> Arc<dyn PluginHandler> {
        let marker = self.0.socket_dir.join("DEPRECATION");
        match std::fs::File::create(&marker) {
            Ok(_) => tracing::debug!(path = %marker.display(), "Created deprecation file"),
            Err(e) => {
                tracing::error!(path = %self.0.socket_dir.display(), error = %e, "Failed to create deprecation file at socket dir")
            }
        }
        Arc::new(self.clone())
    }

    /// `SocketPath`.
    pub fn socket_path(&self) -> PathBuf {
        self.0.socket_dir.join(&self.0.socket_name)
    }

    /// `Start`: create the socket directory, let the handler clean it, listen
    /// on the unix socket and serve `Registration`.
    pub async fn start(&self) -> Result<(), ServerError> {
        tracing::debug!("Starting device plugin registration server");
        let dir = &self.0.socket_dir;
        // `os.MkdirAll(s.socketDir, 0750)`.
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o750)
                .create(dir)
                .inspect_err(|e| {
                    tracing::error!(directory = %dir.display(), error = %e, "Failed to create the device plugin socket directory");
                })?;
        }
        if crate::go_selinux::get_enabled() {
            if let Err(e) = crate::go_selinux::set_file_label(
                &dir.to_string_lossy(),
                crate::go_selinux::KUBELET_PLUGINS_DIR_SELINUX_LABEL,
            ) {
                tracing::error!(path = %dir.display(), error = %e, "Unprivileged containerized plugins might not work. Could not set selinux context on socket dir");
            }
        }
        // The Handler owns cleanup of the whole directory: it stores its
        // checkpoint file (amongst others) in here.
        self.0.rhandler.cleanup_plugin_directory(dir).map_err(|e| {
            tracing::error!(directory = %dir.display(), error = %e, "Failed to cleanup the device plugin directory");
            ServerError::Handler(e)
        })?;
        let listener = tokio::net::UnixListener::bind(self.socket_path()).inspect_err(|e| {
            tracing::error!(error = %e, "Failed to listen to socket while starting device plugin registry");
        })?;

        let (shutdown, shutdown_rx) = oneshot::channel::<()>();
        let this = self.clone();
        let task = tokio::spawn(async move {
            this.set_healthy();
            let res = tonic::transport::Server::builder()
                .add_service(RegistrationServer::new(RegistrationService(this.clone())))
                .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async {
                    let _ = shutdown_rx.await;
                })
                .await;
            if let Err(e) = res {
                this.set_unhealthy(Some(&e.to_string()));
                tracing::error!(error = %e, "Error while serving device plugin registration grpc server");
            }
        });
        *self.0.running.lock().await = Some(Running { shutdown, task });
        Ok(())
    }

    /// `Stop`: disconnect every client, then stop serving. Idempotent.
    pub async fn stop(&self) -> Result<(), ServerError> {
        let clients: Vec<_> = self.0.clients.lock().unwrap().clone().into_iter().collect();
        for (r, c) in clients {
            self.disconnect_client(&r, &c);
        }
        let Some(running) = self.0.running.lock().await.take() else {
            return Ok(());
        };
        let _ = running.shutdown.send(());
        let _ = running.task.await;
        // During kubelet termination the registration server is not needed and
        // the kubelet is considered healthy even when it is down.
        self.set_healthy();
        tracing::debug!("Stopping device plugin registration server");
        Ok(())
    }

    /// `healthz.HealthChecker.Name`.
    pub fn name(&self) -> &'static str {
        "device-plugin"
    }

    /// `healthz.HealthChecker.Check`: the last serve error, if any.
    pub fn check(&self) -> Result<(), String> {
        match &*self.0.last_error.lock().unwrap() {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    fn set_healthy(&self) {
        *self.0.last_error.lock().unwrap() = None;
    }

    fn set_unhealthy(&self, err: Option<&str>) {
        const MSG: &str = "device registration error: device plugin registration gRPC server failed and no device plugins can register";
        *self.0.last_error.lock().unwrap() = Some(match err {
            None => MSG.to_string(),
            Some(e) => format!("{MSG}: {e}"),
        });
    }

    /// `isVersionCompatibleWithPlugin`.
    fn is_version_compatible_with_plugin(versions: &[&str]) -> bool {
        // Upstream TODO(vikasc): with a single supported version a plain
        // membership test suffices.
        versions.iter().any(|v| SUPPORTED_VERSIONS.contains(v))
    }

    /// `Register`: validate the request, then dial the plugin's socket (which
    /// lives under the device-plugins directory).
    pub async fn register(&self, r: &RegisterRequest) -> Result<(), String> {
        tracing::info!(resource_name = %r.resource_name, "Got registration request from device plugin with resource");
        crate::server_metrics::DEVICE_PLUGIN_REGISTRATION_COUNT
            .with_label_values(&[&r.resource_name])
            .inc();
        if !Self::is_version_compatible_with_plugin(&[r.version.as_str()]) {
            let err = err_unsupported_version(&r.version);
            tracing::error!(resource_name = %r.resource_name, error = %err, "Bad registration request from device plugin with resource");
            return Err(err);
        }
        if !is_extended_resource_name(&r.resource_name) {
            let err = err_invalid_resource_name(&r.resource_name);
            tracing::error!(error = %err, "Bad registration request from device plugin");
            return Err(err);
        }
        // `filepath.Join(socketDir, r.Endpoint)` concatenates even for an
        // absolute endpoint.
        let endpoint = self.0.socket_dir.join(r.endpoint.trim_start_matches('/'));
        self.connect_client(&r.resource_name, &endpoint.to_string_lossy())
            .await
            .inspect_err(
                |e| tracing::error!(error = %e, "Error connecting to device plugin client"),
            )
    }

    /// `connectClient`.
    async fn connect_client(&self, name: &str, socket_path: &str) -> Result<(), String> {
        let c = PluginClient::new(name, socket_path, self.0.chandler.clone());
        self.register_client(name, c.clone());
        if let Err(e) = c.connect().await {
            self.deregister_client(name);
            tracing::error!(resource = name, error = %e, "Failed to connect to new client");
            return Err(e.to_string());
        }
        tracing::debug!(resource = name, "Connected to new client");
        let this = self.clone();
        let name = name.to_string();
        tokio::spawn(async move { this.run_client(&name, &c).await });
        Ok(())
    }

    /// `disconnectClient`.
    fn disconnect_client(&self, name: &str, c: &Arc<PluginClient>) {
        self.deregister_client(name);
        c.disconnect();
    }

    fn register_client(&self, name: &str, c: Arc<PluginClient>) {
        self.0.clients.lock().unwrap().insert(name.to_string(), c);
        tracing::debug!(name, "Registered client");
    }

    fn deregister_client(&self, name: &str) {
        self.0.clients.lock().unwrap().remove(name);
        tracing::debug!(name, "Deregistered client");
    }

    /// `runClient`: run the client until its stream ends, then disconnect
    /// whichever client is registered under `name` (as upstream, this is the
    /// current registration, not necessarily `c`).
    async fn run_client(&self, name: &str, c: &Arc<PluginClient>) {
        c.run().await;
        if let Some(current) = self.get_client(name) {
            self.disconnect_client(name, &current);
        }
    }

    /// `getClient`.
    pub fn get_client(&self, name: &str) -> Option<Arc<PluginClient>> {
        self.0.clients.lock().unwrap().get(name).cloned()
    }
}

/// `handler.go`: the server as a plugin-manager `cache.PluginHandler`, used
/// for plugin discovery through the plugins_registry watcher.
#[async_trait]
impl PluginHandler for Server {
    /// `ValidatePlugin`.
    fn validate_plugin(
        &self,
        plugin_name: &str,
        endpoint: &str,
        versions: &[String],
    ) -> Result<(), String> {
        tracing::debug!(
            plugin = plugin_name,
            endpoint,
            ?versions,
            "Got plugin at endpoint with versions"
        );
        let v: Vec<&str> = versions.iter().map(String::as_str).collect();
        if !Self::is_version_compatible_with_plugin(&v) {
            return Err(format!(
                "manager version, {VERSION}, is not among plugin supported versions {versions:?}"
            ));
        }
        if !is_extended_resource_name(plugin_name) {
            return Err(format!(
                "invalid name of device plugin socket: {}",
                err_invalid_resource_name(plugin_name)
            ));
        }
        tracing::debug!(
            plugin = plugin_name,
            endpoint,
            ?versions,
            "Device plugin validated"
        );
        Ok(())
    }

    /// `RegisterPlugin`.
    async fn register_plugin(
        &self,
        plugin_name: &str,
        endpoint: &str,
        _versions: &[String],
        _plugin_client_timeout: Option<Duration>,
    ) -> Result<(), String> {
        tracing::debug!(
            plugin = plugin_name,
            endpoint,
            "Registering plugin at endpoint"
        );
        self.connect_client(plugin_name, endpoint).await
    }

    /// `DeRegisterPlugin`.
    async fn deregister_plugin(&self, plugin_name: &str, endpoint: &str) {
        tracing::debug!(plugin = plugin_name, endpoint, "Deregistering plugin");
        if let Some(c) = self.get_client(plugin_name) {
            self.disconnect_client(plugin_name, &c);
        }
    }
}

/// `api.RegisterRegistrationServer(s.grpc, s)`. Errors surface as gRPC
/// `Unknown`, the code grpc-go assigns a plain Go `error`.
struct RegistrationService(Server);

#[tonic::async_trait]
impl Registration for RegistrationService {
    async fn register(&self, req: Request<RegisterRequest>) -> Result<Response<Empty>, Status> {
        self.0
            .register(req.get_ref())
            .await
            .map(|()| Response::new(Empty {}))
            .map_err(Status::unknown)
    }
}
