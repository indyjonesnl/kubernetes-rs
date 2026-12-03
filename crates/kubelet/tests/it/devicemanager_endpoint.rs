//! Ports of `pkg/kubelet/cm/devicemanager/endpoint_test.go` (`TestNewEndpoint`,
//! `TestRun`, `TestAllocate`, `TestGetPreferredAllocation`), using a tonic fake
//! device plugin (the `plugin/v1beta1/stub.go` `Stub`) over a unix socket.
//! Also covers the stop-time behaviour `endpoint.go` implements.

#![allow(clippy::result_large_err)] // tonic::Status is tonic's own error type

use async_trait::async_trait;
use kubernetes_rs_kubelet::devicemanager::endpoint::{
    Endpoint, EndpointError, EndpointImpl, ENDPOINT_STOP_GRACE_PERIOD,
};
use kubernetes_rs_kubelet::devicemanager::plugin::{
    ClientHandler, DevicePlugin, PluginClient, PluginError,
};
use kubernetes_rs_kubelet::devicemanager::pluginapi::device_plugin_server::{
    DevicePlugin as DevicePluginService, DevicePluginServer,
};
use kubernetes_rs_kubelet::devicemanager::pluginapi::*;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::{ReceiverStream, UnixListenerStream};
use tonic::{Request, Response, Status};

type AllocFunc = Box<dyn Fn(&AllocateRequest) -> Result<AllocateResponse, Status> + Send + Sync>;
type PreferredFunc = Box<
    dyn Fn(&PreferredAllocationRequest) -> Result<PreferredAllocationResponse, Status>
        + Send
        + Sync,
>;

/// Fake plugin service: `Stub`.
struct StubService {
    devs: Vec<Device>,
    update_rx: Mutex<Option<mpsc::UnboundedReceiver<Vec<Device>>>>,
    stop: watch::Receiver<bool>,
    alloc: Arc<Mutex<Option<AllocFunc>>>,
    preferred: Arc<Mutex<Option<PreferredFunc>>>,
}

#[tonic::async_trait]
impl DevicePluginService for StubService {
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
        let mut rx = self
            .update_rx
            .lock()
            .unwrap()
            .take()
            .expect("single watcher");
        let mut stop = self.stop.clone();
        let first = self.devs.clone();
        let (tx, out) = mpsc::channel(8);
        tokio::spawn(async move {
            let _ = tx.send(Ok(ListAndWatchResponse { devices: first })).await;
            loop {
                tokio::select! {
                    _ = stop.changed() => return,
                    Some(devices) = rx.recv() => {
                        let _ = tx.send(Ok(ListAndWatchResponse { devices })).await;
                    }
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(out))))
    }

    async fn get_preferred_allocation(
        &self,
        r: Request<PreferredAllocationRequest>,
    ) -> Result<Response<PreferredAllocationResponse>, Status> {
        let guard = self.preferred.lock().unwrap();
        let f = guard.as_ref().expect("preferred func set");
        f(r.get_ref()).map(Response::new)
    }

    async fn allocate(
        &self,
        r: Request<AllocateRequest>,
    ) -> Result<Response<AllocateResponse>, Status> {
        let guard = self.alloc.lock().unwrap();
        let f = guard.as_ref().expect("alloc func set");
        f(r.get_ref()).map(Response::new)
    }

    async fn pre_start_container(
        &self,
        _: Request<PreStartContainerRequest>,
    ) -> Result<Response<PreStartContainerResponse>, Status> {
        Ok(Response::new(PreStartContainerResponse {}))
    }
}

struct Stub {
    update_tx: mpsc::UnboundedSender<Vec<Device>>,
    stop_tx: watch::Sender<bool>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    server: tokio::task::JoinHandle<()>,
    socket: std::path::PathBuf,
    alloc: Arc<Mutex<Option<AllocFunc>>>,
    preferred: Arc<Mutex<Option<PreferredFunc>>>,
}

impl Stub {
    /// `NewDevicePluginStub` + `Start`.
    async fn start(devs: Vec<Device>, socket: &std::path::Path) -> Self {
        let (update_tx, update_rx) = mpsc::unbounded_channel();
        let (stop_tx, stop_rx) = watch::channel(false);
        let alloc = Arc::new(Mutex::new(None));
        let preferred = Arc::new(Mutex::new(None));
        let svc = StubService {
            devs,
            update_rx: Mutex::new(Some(update_rx)),
            stop: stop_rx,
            alloc: alloc.clone(),
            preferred: preferred.clone(),
        };
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(DevicePluginServer::new(svc))
                .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });
        Self {
            update_tx,
            stop_tx,
            shutdown: Some(shutdown),
            server,
            socket: socket.to_path_buf(),
            alloc,
            preferred,
        }
    }

    /// `Update`.
    fn update(&self, devs: Vec<Device>) {
        self.update_tx.send(devs).unwrap();
    }

    /// `Stop`.
    async fn stop(mut self) {
        let _ = self.stop_tx.send(true);
        let _ = self.shutdown.take().unwrap().send(());
        let _ = self.server.await;
        let _ = std::fs::remove_file(&self.socket);
    }
}

type Callback = Box<dyn Fn(&str, Vec<Device>) + Send + Sync>;

/// `mockPluginManager`.
struct MockHandler {
    plugin: Mutex<Option<Arc<dyn DevicePlugin>>>,
    callback: Callback,
    disconnected: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

#[async_trait]
impl ClientHandler for MockHandler {
    async fn plugin_connected(&self, _: &str, p: Arc<dyn DevicePlugin>) -> Result<(), PluginError> {
        *self.plugin.lock().unwrap() = Some(p);
        Ok(())
    }
    fn plugin_disconnected(&self, _: &str) {
        if let Some(f) = self.disconnected.lock().unwrap().as_ref() {
            f();
        }
    }
    fn plugin_list_and_watch_receiver(&self, r: &str, resp: ListAndWatchResponse) {
        (self.callback)(r, resp.devices);
    }
}

fn socket_path(dir: &tempfile::TempDir) -> std::path::PathBuf {
    dir.path().join("mock.sock")
}

fn dev(id: &str, health: &str) -> Device {
    Device {
        id: id.to_string(),
        health: health.to_string(),
        topology: None,
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    stub: Stub,
    endpoint: Arc<EndpointImpl>,
    client: Arc<PluginClient>,
}

/// `esetup`.
async fn esetup(devs: Vec<Device>, callback: Callback) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_path(&dir);
    let stub = Stub::start(devs, &socket).await;
    let handler = Arc::new(MockHandler {
        plugin: Mutex::new(None),
        callback,
        disconnected: Mutex::new(None),
    });
    let client = PluginClient::new("mock", socket.to_str().unwrap(), handler.clone());
    client.connect().await.unwrap();
    let dp = handler.plugin.lock().unwrap().clone().expect("connected");
    let endpoint = Arc::new(EndpointImpl::new(dp.as_ref()));
    let e = endpoint.clone();
    *handler.disconnected.lock().unwrap() = Some(Box::new(move || {
        e.set_stop_time(Some(Instant::now()));
    }));
    Fixture {
        _dir: dir,
        stub,
        endpoint,
        client,
    }
}

/// `ecleanup`.
async fn ecleanup(f: Fixture) {
    f.stub.stop().await;
    f.client.disconnect();
}

fn noop_callback() -> Callback {
    Box::new(|_, _| {})
}

/// `TestNewEndpoint`.
#[tokio::test]
async fn test_new_endpoint() {
    let f = esetup(vec![dev("ADeviceId", HEALTHY)], noop_callback()).await;
    assert!(!f.endpoint.is_stopped());
    ecleanup(f).await;
}

/// `TestRun`: one callback for registration, one for the update.
#[tokio::test]
async fn test_run() {
    let devs = vec![
        dev("ADeviceId", HEALTHY),
        dev("AnotherDeviceId", HEALTHY),
        dev("AThirdDeviceId", UNHEALTHY),
    ];
    let updated = vec![
        dev("ADeviceId", UNHEALTHY),
        dev("AThirdDeviceId", HEALTHY),
        dev("AFourthDeviceId", HEALTHY),
    ];
    let (tx, mut rx) = mpsc::unbounded_channel();
    let f = esetup(
        devs.clone(),
        Box::new(move |n, d| {
            assert_eq!(n, "mock");
            tx.send(d).unwrap();
        }),
    )
    .await;

    let client = f.client.clone();
    tokio::spawn(async move { client.run().await });

    let first = rx.recv().await.unwrap();
    assert_eq!(first, devs);

    f.stub.update(updated.clone());
    let second = rx.recv().await.unwrap();
    assert_eq!(second, updated);

    ecleanup(f).await;
    assert!(rx.try_recv().is_err());
}

/// `TestAllocate`.
#[tokio::test]
async fn test_allocate() {
    let count = Arc::new(AtomicUsize::new(0));
    let c = count.clone();
    let f = esetup(
        vec![dev("ADeviceId", HEALTHY)],
        Box::new(move |_, _| {
            c.fetch_add(1, Ordering::SeqCst);
        }),
    )
    .await;

    let resp = AllocateResponse {
        container_responses: vec![ContainerAllocateResponse {
            devices: vec![
                DeviceSpec {
                    container_path: "/dev/aaa".into(),
                    host_path: "/dev/aaa".into(),
                    permissions: "mrw".into(),
                },
                DeviceSpec {
                    container_path: "/dev/bbb".into(),
                    host_path: "/dev/bbb".into(),
                    permissions: "mrw".into(),
                },
            ],
            mounts: vec![Mount {
                container_path: "/container_dir1/file1".into(),
                host_path: "host_dir1/file1".into(),
                read_only: true,
            }],
            ..Default::default()
        }],
    };
    let want = resp.clone();
    *f.stub.alloc.lock().unwrap() = Some(Box::new(move |req| {
        assert_eq!(req.container_requests.len(), 1);
        assert_eq!(req.container_requests[0].devices_ids, vec!["ADeviceId"]);
        Ok(resp.clone())
    }));

    let client = f.client.clone();
    tokio::spawn(async move { client.run().await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while count.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("callback issued");

    let out = f
        .endpoint
        .allocate(&["ADeviceId".to_string()])
        .await
        .unwrap();
    assert_eq!(out, want);
    ecleanup(f).await;
}

/// `TestGetPreferredAllocation`.
#[tokio::test]
async fn test_get_preferred_allocation() {
    let f = esetup(vec![], noop_callback()).await;
    let resp = PreferredAllocationResponse {
        container_responses: vec![ContainerPreferredAllocationResponse {
            device_i_ds: vec!["device0".into(), "device1".into(), "device2".into()],
        }],
    };
    let want = resp.clone();
    *f.stub.preferred.lock().unwrap() = Some(Box::new(move |req| {
        let r = &req.container_requests[0];
        assert_eq!(r.available_device_i_ds, vec!["a"]);
        assert_eq!(r.must_include_device_i_ds, vec!["m"]);
        assert_eq!(r.allocation_size, -1);
        Ok(resp.clone())
    }));

    let out = f
        .endpoint
        .get_preferred_allocation(&["a".to_string()], &["m".to_string()], -1)
        .await
        .unwrap();
    assert_eq!(out, want);
    ecleanup(f).await;
}

/// `PreStartContainer` reaches the plugin.
#[tokio::test]
async fn test_pre_start_container() {
    let f = esetup(vec![], noop_callback()).await;
    f.endpoint
        .pre_start_container(&["ADeviceId".to_string()])
        .await
        .unwrap();
    ecleanup(f).await;
}

/// The disconnect hook in `esetup` stops the endpoint; RPCs on a stopped
/// endpoint fail with `errEndpointStopped`.
#[tokio::test]
async fn test_disconnect_stops_endpoint() {
    let f = esetup(vec![], noop_callback()).await;
    assert!(!f.endpoint.is_stopped());
    f.client.disconnect();
    assert!(f.endpoint.is_stopped());
    let err = f.endpoint.allocate(&["x".to_string()]).await.unwrap_err();
    assert!(matches!(err, EndpointError::Stopped(ref r) if r == "mock"));
    assert_eq!(err.to_string(), "endpoint mock has been stopped");
    f.stub.stop().await;
}

/// `stopGracePeriodExpired` / `setStopTime` / `newStoppedEndpointImpl`.
#[tokio::test]
async fn test_stop_grace_period() {
    let e = EndpointImpl::new_stopped("res");
    assert!(e.is_stopped());
    assert!(!e.stop_grace_period_expired());
    e.set_stop_time(
        Instant::now().checked_sub(ENDPOINT_STOP_GRACE_PERIOD + Duration::from_secs(10)),
    );
    assert!(e.stop_grace_period_expired());
    e.set_stop_time(None);
    assert!(!e.is_stopped());
    assert!(!e.stop_grace_period_expired());
    assert!(matches!(
        e.allocate(&[]).await,
        Err(EndpointError::Stopped(_)) // no plugin api behind a restart-stub
    ));
}
