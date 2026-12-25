//! Tests for the device-plugin `Registration` server, ported from the
//! registration paths of `plugin/v1beta1/server.go` as exercised by
//! `pkg/kubelet/cm/devicemanager/manager_test.go` (`TestNewManagerImplStart`,
//! `TestDevicePluginReRegistration`: stop is idempotent, register connects the
//! plugin and delivers its ListAndWatch state, re-registration replaces the
//! client) plus the request validation of `Server.Register` / `ValidatePlugin`.

#![allow(clippy::result_large_err)] // tonic::Status is tonic's own error type

use async_trait::async_trait;
use hyper_util::rt::TokioIo;
use kubernetes_rs_kubelet::devicemanager::plugin::{
    ClientHandler, DevicePlugin, PluginError, ERR_FAILED_TO_DIAL_DEVICE_PLUGIN,
};
use kubernetes_rs_kubelet::devicemanager::pluginapi::device_plugin_server::{
    DevicePlugin as DevicePluginService, DevicePluginServer,
};
use kubernetes_rs_kubelet::devicemanager::pluginapi::registration_client::RegistrationClient;
use kubernetes_rs_kubelet::devicemanager::pluginapi::*;
use kubernetes_rs_kubelet::devicemanager::server::{
    RegistrationHandler, Server, ServerError, ERR_BAD_SOCKET,
};
use kubernetes_rs_kubelet::pluginmanager::cache::PluginHandler;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, UnixListenerStream};
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Request, Response, Status};

type UpdateTx = mpsc::UnboundedSender<(String, Vec<Device>)>;

const TEST_RESOURCE: &str = "fake-domain/resource";

struct Plugin {
    devs: Vec<Device>,
}

#[tonic::async_trait]
impl DevicePluginService for Plugin {
    type ListAndWatchStream =
        Pin<Box<dyn futures::Stream<Item = Result<ListAndWatchResponse, Status>> + Send>>;

    async fn get_device_plugin_options(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<DevicePluginOptions>, Status> {
        Ok(Response::new(DevicePluginOptions::default()))
    }

    async fn list_and_watch(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ListAndWatchStream>, Status> {
        let (tx, rx) = mpsc::channel(1);
        let first = ListAndWatchResponse {
            devices: self.devs.clone(),
        };
        tokio::spawn(async move {
            let _ = tx.send(Ok(first)).await;
            // Keep the stream open, as a live plugin does.
            std::future::pending::<()>().await;
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn get_preferred_allocation(
        &self,
        _: Request<PreferredAllocationRequest>,
    ) -> Result<Response<PreferredAllocationResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn allocate(
        &self,
        _: Request<AllocateRequest>,
    ) -> Result<Response<AllocateResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn pre_start_container(
        &self,
        _: Request<PreStartContainerRequest>,
    ) -> Result<Response<PreStartContainerResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

/// Start a fake device plugin on `dir/name`.
pub(crate) fn start_plugin(dir: &Path, name: &str, ids: &[&str]) {
    let devs = ids
        .iter()
        .map(|id| Device {
            id: id.to_string(),
            health: HEALTHY.to_string(),
            ..Default::default()
        })
        .collect();
    let listener = tokio::net::UnixListener::bind(dir.join(name)).unwrap();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(DevicePluginServer::new(Plugin { devs }))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });
}

#[derive(Default)]
struct Handler {
    cleaned: Mutex<Vec<PathBuf>>,
    cleanup_error: Mutex<Option<String>>,
    connected: AtomicUsize,
    disconnected: AtomicUsize,
    updates: Mutex<Option<UpdateTx>>,
}

impl RegistrationHandler for Handler {
    fn cleanup_plugin_directory(&self, dir: &Path) -> Result<(), String> {
        self.cleaned.lock().unwrap().push(dir.to_path_buf());
        match self.cleanup_error.lock().unwrap().clone() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl ClientHandler for Handler {
    async fn plugin_connected(&self, _: &str, _: Arc<dyn DevicePlugin>) -> Result<(), PluginError> {
        self.connected.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn plugin_disconnected(&self, _: &str) {
        self.disconnected.fetch_add(1, Ordering::SeqCst);
    }
    fn plugin_list_and_watch_receiver(&self, r: &str, resp: ListAndWatchResponse) {
        if let Some(tx) = self.updates.lock().unwrap().as_ref() {
            let _ = tx.send((r.to_string(), resp.devices));
        }
    }
}

/// `tmpSocketDir`.
fn tmp_socket_dir() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir
        .path()
        .join("server.sock")
        .to_string_lossy()
        .into_owned();
    (dir, socket)
}

fn new_server(socket: &str, h: &Arc<Handler>) -> Server {
    Server::new(socket, h.clone(), h.clone()).unwrap()
}

pub(crate) async fn registration_client(socket: &str) -> RegistrationClient<Channel> {
    let path = socket.to_string();
    let channel = Endpoint::try_from("http://localhost")
        .unwrap()
        .connect_with_connector(tower::service_fn(move |_: Uri| {
            let path = path.clone();
            async move {
                Ok::<_, std::io::Error>(TokioIo::new(tokio::net::UnixStream::connect(path).await?))
            }
        }))
        .await
        .unwrap();
    RegistrationClient::new(channel)
}

pub(crate) fn request(version: &str, endpoint: &str, resource: &str) -> RegisterRequest {
    RegisterRequest {
        version: version.to_string(),
        endpoint: endpoint.to_string(),
        resource_name: resource.to_string(),
        options: None,
    }
}

#[test]
fn new_server_rejects_non_absolute_socket_path() {
    let h = Arc::new(Handler::default());
    for bad in ["", "server.sock", "./dp/server.sock"] {
        match Server::new(bad, h.clone(), h.clone()) {
            Err(e @ ServerError::BadSocket(_)) => {
                assert_eq!(e.to_string(), format!("{ERR_BAD_SOCKET} {bad}"));
            }
            _ => panic!("{bad:?} must be rejected"),
        }
    }
    let s = Server::new("/var/lib/kubelet/device-plugins/kubelet.sock", h.clone(), h).unwrap();
    assert_eq!(
        s.socket_path(),
        Path::new("/var/lib/kubelet/device-plugins/kubelet.sock")
    );
    assert_eq!(s.name(), "device-plugin");
    assert!(s.check().is_ok());
}

/// `TestNewManagerImplStart`: start, then stop twice.
#[tokio::test]
async fn start_creates_socket_and_stop_is_idempotent() {
    let (dir, socket) = tmp_socket_dir();
    let nested = dir.path().join("a/b/kubelet.sock");
    let h = Arc::new(Handler::default());
    let s = new_server(nested.to_str().unwrap(), &h);
    s.start().await.unwrap();
    assert!(nested.exists());
    assert_eq!(*h.cleaned.lock().unwrap(), vec![dir.path().join("a/b")]);
    assert!(s.check().is_ok());
    s.stop().await.unwrap();
    s.stop().await.unwrap();
    assert!(s.check().is_ok());
    drop(socket);
}

#[tokio::test]
async fn start_fails_when_cleanup_fails() {
    let (dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    *h.cleanup_error.lock().unwrap() = Some("boom".to_string());
    let s = new_server(&socket, &h);
    let err = s.start().await.unwrap_err();
    assert_eq!(err.to_string(), "boom");
    assert!(!dir.path().join("server.sock").exists());
}

#[tokio::test]
async fn register_rejects_unsupported_version() {
    let (_dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    let s = new_server(&socket, &h);
    s.start().await.unwrap();
    let mut c = registration_client(&socket).await;
    let err = c
        .register(request("v1alpha1", "dp.sock", TEST_RESOURCE))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unknown);
    assert_eq!(
        err.message(),
        r#"requested API version "v1alpha1" is not supported by kubelet. Supported version is ["v1beta1"]"#
    );
    assert_eq!(h.connected.load(Ordering::SeqCst), 0);
    s.stop().await.unwrap();
}

#[tokio::test]
async fn register_rejects_invalid_resource_name() {
    let (_dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    let s = new_server(&socket, &h);
    s.start().await.unwrap();
    let mut c = registration_client(&socket).await;
    // Empty, native (unqualified or kubernetes.io/), and `requests.`-prefixed
    // names are not extended resources.
    for name in ["", "cpu", "kubernetes.io/foo", "requests.example.com/gpu"] {
        let err = c
            .register(request(VERSION, "dp.sock", name))
            .await
            .unwrap_err();
        assert_eq!(
            err.message(),
            format!("the ResourceName {name:?} is invalid")
        );
    }
    s.stop().await.unwrap();
}

#[tokio::test]
async fn register_reports_dial_failure() {
    let (_dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    let s = new_server(&socket, &h);
    s.start().await.unwrap();
    let mut c = registration_client(&socket).await;
    let err = c
        .register(request(VERSION, "missing.sock", TEST_RESOURCE))
        .await
        .unwrap_err();
    assert!(err.message().starts_with(ERR_FAILED_TO_DIAL_DEVICE_PLUGIN));
    assert!(s.get_client(TEST_RESOURCE).is_none());
    s.stop().await.unwrap();
}

/// `TestDevicePluginReRegistration`: a registered plugin's devices reach the
/// handler; a second registration of the same resource replaces the client.
#[tokio::test]
async fn register_connects_plugin_and_reregistration_replaces_client() {
    let (dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    let (tx, mut rx) = mpsc::unbounded_channel();
    *h.updates.lock().unwrap() = Some(tx);
    let s = new_server(&socket, &h);
    s.start().await.unwrap();
    let mut c = registration_client(&socket).await;

    start_plugin(dir.path(), "dp1.sock", &["Dev1", "Dev2"]);
    // The endpoint is relative to the device-plugins directory.
    c.register(request(VERSION, "dp1.sock", TEST_RESOURCE))
        .await
        .unwrap();
    let (r, devs) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timeout while waiting for manager update")
        .unwrap();
    assert_eq!(r, TEST_RESOURCE);
    assert_eq!(devs.len(), 2);
    let first = s.get_client(TEST_RESOURCE).unwrap();
    assert_eq!(
        first.socket_path(),
        dir.path().join("dp1.sock").to_str().unwrap()
    );

    start_plugin(dir.path(), "dp2.sock", &["Dev3"]);
    c.register(request(VERSION, "dp2.sock", TEST_RESOURCE))
        .await
        .unwrap();
    let (_, devs) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timeout while waiting for manager update")
        .unwrap();
    assert_eq!(devs.len(), 1);
    let second = s.get_client(TEST_RESOURCE).unwrap();
    assert_eq!(
        second.socket_path(),
        dir.path().join("dp2.sock").to_str().unwrap()
    );
    assert_eq!(h.connected.load(Ordering::SeqCst), 2);

    // Stop disconnects the registered client.
    s.stop().await.unwrap();
    assert!(s.get_client(TEST_RESOURCE).is_none());
    assert!(h.disconnected.load(Ordering::SeqCst) >= 1);
}

/// `ValidatePlugin` (`handler.go`).
#[test]
fn validate_plugin() {
    let h = Arc::new(Handler::default());
    let s = Server::new("/tmp/x/server.sock", h.clone(), h).unwrap();
    let v = |vs: &[&str]| vs.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert!(s
        .validate_plugin(TEST_RESOURCE, "e", &v(&["v1alpha1", "v1beta1"]))
        .is_ok());
    assert_eq!(
        s.validate_plugin(TEST_RESOURCE, "e", &v(&["v1alpha1"]))
            .unwrap_err(),
        r#"manager version, v1beta1, is not among plugin supported versions ["v1alpha1"]"#
    );
    assert_eq!(
        s.validate_plugin("cpu", "e", &v(&["v1beta1"])).unwrap_err(),
        r#"invalid name of device plugin socket: the ResourceName "cpu" is invalid"#
    );
}

/// `RegisterPlugin` / `DeRegisterPlugin` (`handler.go`), the plugin-manager path.
#[tokio::test]
async fn plugin_manager_register_and_deregister() {
    let (dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    let s = new_server(&socket, &h);
    start_plugin(dir.path(), "dp.sock", &["Dev1"]);
    let endpoint = dir.path().join("dp.sock").to_string_lossy().into_owned();
    s.register_plugin(TEST_RESOURCE, &endpoint, &["v1beta1".to_string()], None)
        .await
        .unwrap();
    assert!(s.get_client(TEST_RESOURCE).is_some());
    s.deregister_plugin(TEST_RESOURCE, &endpoint).await;
    assert!(s.get_client(TEST_RESOURCE).is_none());
    assert_eq!(h.disconnected.load(Ordering::SeqCst), 1);
    // Deregistering an unknown plugin is a no-op.
    s.deregister_plugin("other.io/x", &endpoint).await;
}

#[tokio::test]
async fn get_plugin_handler_writes_the_deprecation_marker() {
    let (dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    let s = new_server(&socket, &h);
    assert!(!dir.path().join("DEPRECATION").exists());
    let _handler = s.get_plugin_handler();
    assert!(dir.path().join("DEPRECATION").exists());
}

#[tokio::test]
async fn register_counts_every_request_per_resource() {
    let (_dir, socket) = tmp_socket_dir();
    let h = Arc::new(Handler::default());
    let s = new_server(&socket, &h);
    let counter = kubernetes_rs_kubelet::server_metrics::DEVICE_PLUGIN_REGISTRATION_COUNT
        .with_label_values(&["counted.example/resource"]);
    // Counted before validation, as in `Server.Register`.
    let bad = request("v0", "plugin.sock", "counted.example/resource");
    assert!(s.register(&bad).await.is_err());
    assert_eq!(counter.get(), 1.0);
}
