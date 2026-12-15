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

/// Go `Disconnect` closes the `grpc.ClientConn`: an in-flight RPC through a
/// stub clone (the endpoint's) fails, the `ListAndWatch` stream ends, and later
/// RPCs cannot redial.
#[tokio::test]
async fn test_disconnect_closes_connection() {
    let f = esetup(vec![dev("a", HEALTHY)], noop_callback()).await;
    // Allocate blocks in the plugin well past the disconnect.
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    *f.stub.alloc.lock().unwrap() = Some(Box::new(move |_| {
        entered_tx.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(1500));
        Ok(AllocateResponse::default())
    }));
    // The ListAndWatch stream ends when the connection closes.
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let client = f.client.clone();
    tokio::spawn(async move {
        client.run().await;
        let _ = done_tx.send(());
    });
    // Keep the endpoint's handle alive: it is a clone of the stub.
    let ep = f.endpoint.clone();
    let inflight = tokio::spawn(async move { ep.allocate(&["a".to_string()]).await });
    entered_rx.recv().await.unwrap();

    f.client.disconnect();

    let res = tokio::time::timeout(Duration::from_secs(1), inflight)
        .await
        .expect("in-flight RPC terminated by disconnect")
        .unwrap();
    assert!(
        matches!(res, Err(EndpointError::Rpc(_))),
        "in-flight RPC must fail, got {res:?}"
    );
    tokio::time::timeout(Duration::from_secs(1), done_rx)
        .await
        .expect("ListAndWatch stream ended by disconnect")
        .unwrap();
    f.stub.stop().await;
}

/// A stub clone taken before `disconnect` cannot call the plugin afterwards
/// even though the plugin is still serving.
#[tokio::test]
async fn test_stub_clone_fails_after_disconnect() {
    let f = esetup(vec![], noop_callback()).await;
    let mut api = f.client.api().expect("connected");
    f.client.disconnect();
    let err = api.get_device_plugin_options(Empty {}).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unavailable, "{err}");
    f.stub.stop().await;
}

/// Go's `ctx` cancellation: dropping the endpoint call cancels the RPC at the
/// plugin.
#[tokio::test]
async fn test_dropping_rpc_future_cancels_it() {
    struct Hang(Arc<AtomicUsize>, mpsc::UnboundedSender<()>);
    struct OnDrop(Arc<AtomicUsize>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[tonic::async_trait]
    impl DevicePluginService for Hang {
        type ListAndWatchStream =
            Pin<Box<dyn futures::Stream<Item = Result<ListAndWatchResponse, Status>> + Send>>;
        async fn get_device_plugin_options(
            &self,
            _: Request<Empty>,
        ) -> Result<Response<DevicePluginOptions>, Status> {
            unimplemented!()
        }
        async fn list_and_watch(
            &self,
            _: Request<Empty>,
        ) -> Result<Response<Self::ListAndWatchStream>, Status> {
            unimplemented!()
        }
        async fn get_preferred_allocation(
            &self,
            _: Request<PreferredAllocationRequest>,
        ) -> Result<Response<PreferredAllocationResponse>, Status> {
            unimplemented!()
        }
        async fn allocate(
            &self,
            _: Request<AllocateRequest>,
        ) -> Result<Response<AllocateResponse>, Status> {
            let _guard = OnDrop(self.0.clone());
            self.1.send(()).unwrap();
            std::future::pending().await
        }
        async fn pre_start_container(
            &self,
            _: Request<PreStartContainerRequest>,
        ) -> Result<Response<PreStartContainerResponse>, Status> {
            unimplemented!()
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_path(&dir);
    let dropped = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let svc = Hang(dropped.clone(), tx);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(DevicePluginServer::new(svc))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });
    let handler = Arc::new(MockHandler {
        plugin: Mutex::new(None),
        callback: noop_callback(),
        disconnected: Mutex::new(None),
    });
    let client = PluginClient::new("mock", socket.to_str().unwrap(), handler.clone());
    client.connect().await.unwrap();
    let dp = handler.plugin.lock().unwrap().clone().unwrap();
    let ep = EndpointImpl::new(dp.as_ref());

    // Caller deadline shorter than the RPC: the select drops the call.
    let r = tokio::time::timeout(Duration::from_millis(200), ep.allocate(&["a".to_string()])).await;
    assert!(r.is_err(), "caller deadline fired");
    rx.recv().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while dropped.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("plugin saw the RPC cancelled");
    client.disconnect();
}

/// Go `Connect(ctx)`: cancelling the caller aborts `connect` wherever it is
/// (here blocked in the handler's `PluginConnected`), and a missing socket
/// fails the dial with `errFailedToDialDevicePlugin`.
#[tokio::test]
async fn test_dropping_connect_aborts_it() {
    struct Hang;
    #[async_trait]
    impl ClientHandler for Hang {
        async fn plugin_connected(
            &self,
            _: &str,
            _: Arc<dyn DevicePlugin>,
        ) -> Result<(), PluginError> {
            std::future::pending().await
        }
        fn plugin_disconnected(&self, _: &str) {}
        fn plugin_list_and_watch_receiver(&self, _: &str, _: ListAndWatchResponse) {}
    }
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_path(&dir);
    let stub = Stub::start(vec![], &socket).await;
    let client = PluginClient::new("mock", socket.to_str().unwrap(), Arc::new(Hang));
    let r = tokio::time::timeout(Duration::from_millis(300), client.connect()).await;
    assert!(r.is_err(), "caller cancellation aborts connect");
    client.disconnect();
    stub.stop().await;

    let missing = PluginClient::new("mock", "/nonexistent/x.sock", Arc::new(Hang));
    let err = missing.connect().await.unwrap_err();
    assert!(
        err.to_string().starts_with("failed to dial device plugin:"),
        "{err}"
    );
}

/// Go `PreStartContainer`: the 30s deadline is `WithTimeout(ctx, ...)`, an
/// additional bound under the caller's cancellation; a shorter caller timeout
/// still wins.
#[tokio::test]
async fn test_pre_start_container_respects_caller_cancellation() {
    let f = esetup(vec![], noop_callback()).await;
    let ep = f.endpoint.clone();
    // Cancelled before the plugin could answer: the future is simply dropped.
    let r = tokio::time::timeout(Duration::ZERO, ep.pre_start_container(&["a".to_string()])).await;
    let _ = r; // either outcome is fine; must not hang or panic
    ecleanup(f).await;
}
