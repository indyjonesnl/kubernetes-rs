//! Port of pkg/proxy/healthcheck/service_health.go and the listener/HTTP
//! server seams of pkg/proxy/healthcheck/common.go (release-1.35).
//!
//! `ServiceHealthServer` serves one HTTP endpoint per Service that has a
//! `healthCheckNodePort` (type=LoadBalancer, externalTrafficPolicy=Local).
//! Load balancers poll it to learn whether this node has local ready
//! endpoints: 503 when there are none (or kube-proxy itself is unhealthy),
//! 200 otherwise.
//!
//! Deviations, each because the Rust stack has no equivalent of the Go one:
//! - `newServiceHealthServer` takes the already-resolved `node_ips`; the
//!   caller computes them with [`node_ips_for_health`], which ports the
//!   `nodePortAddresses` branch of service_health.go:62-74.
//! - `events.EventRecorder` is the small [`EventRecorder`] trait below.
//! - `http.Server` is an axum server on tokio; `Serve` runs on a spawned task
//!   (the goroutine upstream) and `Close` interrupts it.

use crate::serve_metrics::{ProxyHealth, ProxyHealthServer};
use axum::{
    http::{header::CONTENT_TYPE, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use futures::future::BoxFuture;
use std::{
    any::Any,
    collections::HashMap,
    fmt, io,
    net::{IpAddr, SocketAddr, TcpListener},
    sync::{Arc, RwLock},
};
use tokio::sync::Notify;
use tracing::{debug, error, info, warn};

/// `types.NamespacedName`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NamespacedName {
    pub namespace: String,
    pub name: String,
}

impl NamespacedName {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
        }
    }
}

impl fmt::Display for NamespacedName {
    /// `NamespacedName.String()`: `namespace/name`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.name)
    }
}

/// `healthcheck.ServiceHealthServer` (service_health.go:41-55).
pub trait ServiceHealthServer: Send + Sync {
    /// Make the new set of services be active. Services that were open before
    /// will be closed. Services that are new will be opened. Service that
    /// existed and are in the new set will be left alone. The value of the map
    /// is the healthcheck-port to listen on.
    fn sync_services(&self, new_services: &HashMap<NamespacedName, u16>) -> io::Result<()>;
    /// Make the new set of endpoints be active. Endpoints for services that do
    /// not exist will be dropped. The value of the map is the number of
    /// endpoints the service has on this node.
    fn sync_endpoints(&self, new_endpoints: &HashMap<NamespacedName, usize>) -> io::Result<()>;
}

/// `proxyHealthChecker` (service_health.go:57-60).
pub trait ProxyHealthChecker: Send + Sync {
    /// Health returns the proxy's health state and last updated time.
    fn health(&self) -> ProxyHealth;
}

impl ProxyHealthChecker for ProxyHealthServer {
    fn health(&self) -> ProxyHealth {
        ProxyHealthServer::health(self)
    }
}

/// The subset of `events.EventRecorder.Eventf` used by SyncServices.
pub trait EventRecorder: Send + Sync {
    /// A Warning event regarding the v1 Service `namespace/name`.
    fn warning(&self, namespace: &str, name: &str, reason: &str, action: &str, note: &str);
}

/// `--kube-proxy`'s reporting component for service-healthcheck events.
/// Upstream: `cmd/kube-proxy/app/server.go:83-84` (`kubeProxy = "kube-proxy"`),
/// handed to the event broadcaster as the reporting controller.
pub const KUBE_PROXY_COMPONENT: &str = "kube-proxy";

/// The component/reporting-instance the storage-backed recorder stamps on
/// its events: the reporting controller (`cmd/kube-proxy/app/server.go:234-235`
/// passes `"kube-proxy"`) and the node name, mirroring the kubelet's
/// in-process recorder convention (`image_gc_cri.rs` /
/// `runtime_state.rs`).
///
/// Upstream builds its recorder from the client-go broadcaster
/// (`cmd/kube-proxy/app/server.go:234-235`); the all-in-one binary is one
/// process with one storage backend, so the shared storage recorder is reused
/// instead (the kubelet convention). The sync trait is implemented
/// fire-and-forget — the storage recorder is async — so `warning` spawns the
/// emit on the current runtime and logs rather than propagates failures,
/// matching upstream's `Eventf`, which dispatches through a goroutine.
pub struct StorageEventRecorder<S: kubernetes_rs_storage::Storage + ?Sized> {
    recorder: kubernetes_rs_storage::EventRecorder<S>,
    component: String,
    reporting_instance: String,
}

impl<S: kubernetes_rs_storage::Storage + ?Sized + 'static> StorageEventRecorder<S> {
    /// `NewRecorder(scheme, reportingController)` (client-go
    /// events/event_broadcaster.go:164-168): the reporting controller is
    /// `component` and the reporting instance is `component + "-" +
    /// os.Hostname()`. `makeEvent` (event_recorder.go) populates no legacy
    /// core/v1 `source.host`, so none is set here.
    pub fn new(storage: Arc<S>, component: &str) -> Self {
        Self::with_hostname(storage, component, &os_hostname())
    }

    /// [`Self::new`] with an explicit `os.Hostname()` (for tests).
    pub fn with_hostname(storage: Arc<S>, component: &str, hostname: &str) -> Self {
        Self {
            recorder: kubernetes_rs_storage::EventRecorder::new(storage),
            component: component.to_string(),
            reporting_instance: format!("{component}-{hostname}"),
        }
    }
}

impl<S: kubernetes_rs_storage::Storage + ?Sized + 'static> StorageEventRecorder<S> {
    /// A Warning event regarding the Node `name`.
    pub fn node_warning(
        &self,
        name: &str,
        reason: &str,
        action: &str,
        note: &str,
    ) -> tokio::task::JoinHandle<()> {
        let node = kubernetes_rs_common::resources::ObjectReference {
            api_version: Some("v1".to_string()),
            kind: Some("Node".to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        };
        self.spawn_warning(node, reason, action, note)
    }

    /// A Normal event regarding the Node `name`.
    pub fn node_normal(
        &self,
        name: &str,
        reason: &str,
        action: &str,
        note: &str,
    ) -> tokio::task::JoinHandle<()> {
        let node = kubernetes_rs_common::resources::ObjectReference {
            api_version: Some("v1".to_string()),
            kind: Some("Node".to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        };
        let normal = kubernetes_rs_common::resources::EventType::Normal;
        self.spawn_event(node, normal, reason, action, note)
    }

    fn spawn_warning(
        &self,
        involved: kubernetes_rs_common::resources::ObjectReference,
        reason: &str,
        action: &str,
        note: &str,
    ) -> tokio::task::JoinHandle<()> {
        let warning = kubernetes_rs_common::resources::EventType::Warning;
        self.spawn_event(involved, warning, reason, action, note)
    }

    fn spawn_event(
        &self,
        involved: kubernetes_rs_common::resources::ObjectReference,
        event_type: kubernetes_rs_common::resources::EventType,
        reason: &str,
        action: &str,
        note: &str,
    ) -> tokio::task::JoinHandle<()> {
        let details = kubernetes_rs_storage::EventDetails {
            action: Some(action.to_string()),
            reporting_component: Some(self.component.clone()),
            reporting_instance: Some(self.reporting_instance.clone()),
            related: None,
        };
        let (recorder, reason, note) =
            (self.recorder.clone(), reason.to_string(), note.to_string());
        tokio::spawn(async move {
            // An error means the event was dropped, which is logged.
            let _ = recorder
                .event_with_details(&involved, event_type, &reason, &note, &details)
                .await;
        })
    }
}

/// `os.Hostname()` (empty on error, as `hostname, _ := os.Hostname()`).
fn os_hostname() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: `buf` is a valid writable buffer of the given length.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc != 0 {
        return String::new();
    }
    let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..end]).into_owned()
}

impl<S: kubernetes_rs_storage::Storage + ?Sized + 'static> EventRecorder
    for StorageEventRecorder<S>
{
    /// `Eventf(svc, nil, Warning, reason, action, note)`: the action (e.g.
    /// "Listen"), the reporting controller and the reporting instance are
    /// persisted on the event along with the reason and message.
    fn warning(&self, namespace: &str, name: &str, reason: &str, action: &str, note: &str) {
        let involved = kubernetes_rs_common::resources::ObjectReference {
            api_version: Some("v1".to_string()),
            kind: Some("Service".to_string()),
            namespace: Some(namespace.to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        };
        self.spawn_warning(involved, reason, action, note);
    }
}

/// `healthcheck.listener` (common.go:28-33). `Listen` is fixed to "tcp".
pub trait Listener: Send + Sync {
    fn listen(&self, addr: &str) -> io::Result<Box<dyn NetListener>>;
}

/// `net.Listener`.
pub trait NetListener: Send {
    fn addr(&self) -> String;
    /// The real socket, for [`StdHttpServer`]; fakes return `None`.
    fn into_tcp(self: Box<Self>) -> Option<TcpListener>;
}

/// `healthcheck.httpServerFactory` (common.go:35-40).
pub trait HttpServerFactory: Send + Sync {
    fn new_server(&self, handler: Router) -> Arc<dyn HttpServer>;
}

/// `healthcheck.httpServer` (common.go:42-47).
pub trait HttpServer: Send + Sync {
    /// Runs until the server is closed; a closed server returns `Ok(())`
    /// (`http.ErrServerClosed` is not an error to the caller).
    fn serve(&self, listener: Box<dyn NetListener>) -> BoxFuture<'static, io::Result<()>>;
    fn close(&self) -> io::Result<()>;
    fn as_any(&self) -> &dyn Any;
}

/// `stdNetListener` (common.go:49-56).
pub struct StdNetListener;

struct StdListener(TcpListener);

impl NetListener for StdListener {
    fn addr(&self) -> String {
        self.0
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_default()
    }
    fn into_tcp(self: Box<Self>) -> Option<TcpListener> {
        Some(self.0)
    }
}

impl Listener for StdNetListener {
    fn listen(&self, addr: &str) -> io::Result<Box<dyn NetListener>> {
        let listener = listen_tcp(addr)?;
        listener.set_nonblocking(true)?;
        Ok(Box::new(StdListener(listener)))
    }
}

/// Go's `net.Listen("tcp", addr)`: the IPv4 wildcard is a dual-stack socket
/// where the host has IPv6 ("go treats them all the same",
/// service_health.go:63-65).
fn listen_tcp(addr: &str) -> io::Result<TcpListener> {
    use socket2::{Domain, Socket, Type};
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

    if let Ok(SocketAddr::V4(v4)) = addr.parse() {
        if v4.ip() == &Ipv4Addr::UNSPECIFIED {
            if let Ok(socket) = Socket::new(Domain::IPV6, Type::STREAM, None) {
                socket.set_only_v6(false)?;
                // As std's and Go's listeners do on Linux.
                socket.set_reuse_address(true)?;
                socket.bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, v4.port())).into())?;
                socket.listen(1024)?;
                return Ok(socket.into());
            }
        }
    }
    TcpListener::bind(addr)
}

/// `stdHTTPServerFactory` (common.go:58-66).
pub struct StdHttpServerFactory;

impl HttpServerFactory for StdHttpServerFactory {
    fn new_server(&self, handler: Router) -> Arc<dyn HttpServer> {
        Arc::new(StdHttpServer {
            handler,
            closed: Arc::new(Notify::new()),
        })
    }
}

/// `http.Server` stand-in.
pub struct StdHttpServer {
    handler: Router,
    closed: Arc<Notify>,
}

impl HttpServer for StdHttpServer {
    fn serve(&self, listener: Box<dyn NetListener>) -> BoxFuture<'static, io::Result<()>> {
        let handler = self.handler.clone();
        let closed = Arc::clone(&self.closed);
        Box::pin(async move {
            let Some(tcp) = listener.into_tcp() else {
                return Ok(());
            };
            let tcp = tokio::net::TcpListener::from_std(tcp)?;
            tokio::select! {
                result = axum::serve(tcp, handler) => result,
                // notify_one stores a permit, so a Close that races ahead of
                // this task still stops it.
                _ = closed.notified() => Ok(()),
            }
        })
    }

    fn close(&self) -> io::Result<()> {
        self.closed.notify_one();
        Ok(())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Default)]
struct HcInstance {
    port: u16,
    http_servers: Vec<Arc<dyn HttpServer>>,
    /// number of local endpoints for a service
    endpoints: usize,
}

type Services = HashMap<NamespacedName, HcInstance>;

impl HcInstance {
    /// `closeAll`: errors are logged and aggregated.
    fn close_all(&self, nsn: &NamespacedName) -> io::Result<()> {
        let mut errors = Vec::new();
        for server in &self.http_servers {
            if let Err(err) = server.close() {
                error!(error = %err, service = %nsn, "Error closing server for health check service");
                errors.push(err.to_string());
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(io::Error::other(errors.join("; ")))
        }
    }
}

struct Shared {
    healthz_server: Arc<dyn ProxyHealthChecker>,
    services: RwLock<Services>,
}

/// `healthcheck.server` (service_health.go:99-109).
pub struct Server {
    node_name: String,
    /// node addresses where health check port will listen on
    node_ips: Vec<IpAddr>,
    recorder: Option<Arc<dyn EventRecorder>>,
    listener: Arc<dyn Listener>,
    http_factory: Arc<dyn HttpServerFactory>,
    shared: Arc<Shared>,
}

/// `newServiceHealthServer` (service_health.go:62-85), with `node_ips`
/// already resolved (see the module docs).
pub fn new_service_health_server(
    node_name: &str,
    recorder: Option<Arc<dyn EventRecorder>>,
    listener: Arc<dyn Listener>,
    factory: Arc<dyn HttpServerFactory>,
    node_ips: Vec<IpAddr>,
    healthz_server: Arc<dyn ProxyHealthChecker>,
) -> Server {
    Server {
        node_name: node_name.to_owned(),
        node_ips,
        recorder,
        listener,
        http_factory: factory,
        shared: Arc::new(Shared {
            healthz_server,
            services: RwLock::new(HashMap::new()),
        }),
    }
}

/// The listen addresses `newServiceHealthServer` derives from
/// `nodePortAddresses` (service_health.go:62-74): `[0.0.0.0]` (go treats
/// `0.0.0.0`, `::` and `` alike) unless `--nodeport-addresses` narrows it, in
/// which case the matched node IPs; on a lookup error all addresses are used.
pub fn node_ips_for_health(
    npa: &crate::nodeport_addresses::NodePortAddresses,
    nw: &dyn crate::nodeport_addresses::NetworkInterfacer,
) -> Vec<IpAddr> {
    let mut node_ips = vec![IpAddr::from([0, 0, 0, 0])];
    if !npa.match_all() {
        match npa.get_node_ips(nw) {
            Ok(ips) => node_ips = ips,
            Err(err) => warn!(
                nodePortAddresses = %npa,
                "Failed to get node ip address matching node port addresses, health check port will listen to all node addresses: {err}"
            ),
        }
    }
    node_ips
}

/// `NewServiceHealthServer` (service_health.go:87-90). `node_ips` is
/// `[0.0.0.0]` unless `--nodeport-addresses` narrows it (service_health.go:63-74).
pub fn new_std_service_health_server(
    node_name: &str,
    recorder: Option<Arc<dyn EventRecorder>>,
    node_ips: Vec<IpAddr>,
    healthz_server: Arc<dyn ProxyHealthChecker>,
) -> Server {
    new_service_health_server(
        node_name,
        recorder,
        Arc::new(StdNetListener),
        Arc::new(StdHttpServerFactory),
        node_ips,
        healthz_server,
    )
}

/// `net.JoinHostPort(ip.String(), port)`.
fn join_host_port(ip: &IpAddr, port: u16) -> String {
    SocketAddr::new(*ip, port).to_string()
}

impl Server {
    /// `hcInstance.listenAndServeAll` (service_health.go:154-195).
    fn listen_and_serve_all(&self, nsn: &NamespacedName, hci: &mut HcInstance) -> io::Result<()> {
        hci.http_servers = Vec::with_capacity(self.node_ips.len());
        // for each of the node addresses start listening and serving
        for ip in &self.node_ips {
            let addr = join_host_port(ip, hci.port);
            // create http server
            let http_srv = self
                .http_factory
                .new_server(handler_router(nsn.clone(), Arc::clone(&self.shared)));
            // start listener
            let listener = match self.listener.listen(&addr) {
                Ok(l) => l,
                Err(err) => {
                    // must close whatever have been previously opened
                    // to allow a retry/or port ownership change as needed
                    let _ = hci.close_all(nsn);
                    return Err(err);
                }
            };
            // start serving
            let nsn = nsn.clone();
            debug!(service = %nsn, address = %listener.addr(), "Starting goroutine for healthcheck");
            let serving = http_srv.serve(listener);
            tokio::spawn(async move {
                // Serve() will exit and return ErrServerClosed when the http
                // server is closed.
                match serving.await {
                    Err(err) => error!(error = %err, service = %nsn, "Healthcheck closed"),
                    Ok(()) => debug!(service = %nsn, "Healthcheck closed"),
                }
            });
            hci.http_servers.push(http_srv);
        }
        Ok(())
    }
}

impl ServiceHealthServer for Server {
    /// service_health.go:111-152.
    fn sync_services(&self, new_services: &HashMap<NamespacedName, u16>) -> io::Result<()> {
        let mut services = self.shared.services.write().expect("healthcheck lock");

        // Remove any that are not needed any more.
        services.retain(|nsn, svc| {
            if new_services.get(nsn).is_some_and(|port| *port == svc.port) {
                return true;
            }
            info!(service = %nsn, port = svc.port, "Closing healthcheck");
            // errors are logged in close_all()
            let _ = svc.close_all(nsn);
            false
        });

        // Add any that are needed.
        for (nsn, port) in new_services {
            if services.contains_key(nsn) {
                debug!(service = %nsn, port, "Existing healthcheck");
                continue;
            }

            info!(service = %nsn, port, "Opening healthcheck");

            let mut svc = HcInstance {
                port: *port,
                ..Default::default()
            };
            if let Err(err) = self.listen_and_serve_all(nsn, &mut svc) {
                let msg = format!(
                    "node {} failed to start healthcheck {:?} on port {}: {}",
                    self.node_name,
                    nsn.to_string(),
                    port,
                    err
                );
                if let Some(recorder) = &self.recorder {
                    recorder.warning(
                        &nsn.namespace,
                        &nsn.name,
                        "FailedToStartServiceHealthcheck",
                        "Listen",
                        &msg,
                    );
                }
                error!(error = %err, node = %self.node_name, service = %nsn, port, "Failed to start healthcheck");
                continue;
            }
            services.insert(nsn.clone(), svc);
        }
        Ok(())
    }

    /// service_health.go:259-276.
    fn sync_endpoints(&self, new_endpoints: &HashMap<NamespacedName, usize>) -> io::Result<()> {
        let mut services = self.shared.services.write().expect("healthcheck lock");

        for (nsn, count) in new_endpoints {
            let Some(svc) = services.get_mut(nsn) else {
                continue;
            };
            debug!(endpoint_count = count, service = %nsn, "Reporting endpoints for healthcheck");
            svc.endpoints = *count;
        }
        for (nsn, hci) in services.iter_mut() {
            if !new_endpoints.contains_key(nsn) {
                hci.endpoints = 0;
            }
        }
        Ok(())
    }
}

/// `hcHandler.ServeHTTP` (service_health.go:197-257): every path and method
/// reaches the same handler.
fn handler_router(name: NamespacedName, shared: Arc<Shared>) -> Router {
    Router::new().fallback(move || {
        let (name, shared) = (name.clone(), Arc::clone(&shared));
        async move { serve_http(&name, &shared) }
    })
}

fn serve_http(name: &NamespacedName, shared: &Shared) -> Response {
    let count = {
        let services = shared.services.read().expect("healthcheck lock");
        match services.get(name) {
            Some(svc) => svc.endpoints,
            None => {
                // Go returns without writing: an empty 200.
                error!(service = %name, "Received request for closed healthcheck");
                return StatusCode::OK.into_response();
            }
        }
    };
    let kube_proxy_healthy = shared.healthz_server.health().healthy;

    let status = if count != 0 && kube_proxy_healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    // dedent + Trim "\n" of the Go raw string.
    let body = format!(
        "{{\n\t\"service\": {{\n\t\t\"namespace\": {},\n\t\t\"name\": {}\n\t}},\n\t\"localEndpoints\": {},\n\t\"serviceProxyHealthy\": {}\n}}",
        serde_json::Value::from(name.namespace.as_str()),
        serde_json::Value::from(name.name.as_str()),
        count,
        kube_proxy_healthy
    );
    let mut resp = (status, body).into_response();
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(
        "X-Content-Type-Options",
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        "X-Load-Balancing-Endpoint-Weight",
        HeaderValue::from_str(&count.to_string()).expect("digits"),
    );
    resp
}

/// `FakeServiceHealthServer` (service_health.go:278-291).
pub struct FakeServiceHealthServer;

impl ServiceHealthServer for FakeServiceHealthServer {
    fn sync_services(&self, _: &HashMap<NamespacedName, u16>) -> io::Result<()> {
        Ok(())
    }
    fn sync_endpoints(&self, _: &HashMap<NamespacedName, usize>) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    //! Port of TestServer and TestServerWithSelectiveListeningAddress
    //! (pkg/proxy/healthcheck/healthcheck_test.go:148-432, 958-1006). They
    //! live in-module because upstream's tests inspect `hcs.services`.
    use super::*;

    /// Go's `net.Listen("tcp", "0.0.0.0:port")` accepts both families
    /// (service_health.go:63-65: "go treats them all the same").
    #[tokio::test]
    async fn the_ipv4_wildcard_listens_on_both_families() {
        if std::net::TcpListener::bind("[::1]:0").is_err() {
            return;
        }
        let listener = super::Listener::listen(&super::StdNetListener, "0.0.0.0:0").unwrap();
        let port = listener
            .addr()
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port();
        for host in ["127.0.0.1", "::1"] {
            std::net::TcpStream::connect((host, port))
                .unwrap_or_else(|e| panic!("connect {host}: {e}"));
        }
    }
    use std::collections::HashSet;
    use std::sync::Mutex;
    use tower::ServiceExt;

    #[derive(Default)]
    struct FakeListener {
        open_ports: Arc<Mutex<HashSet<String>>>,
    }

    struct FakeNetListener;

    impl NetListener for FakeNetListener {
        fn addr(&self) -> String {
            "<test>".into()
        }
        fn into_tcp(self: Box<Self>) -> Option<TcpListener> {
            None
        }
    }

    impl Listener for FakeListener {
        fn listen(&self, addr: &str) -> io::Result<Box<dyn NetListener>> {
            self.open_ports.lock().unwrap().insert(addr.to_owned());
            Ok(Box::new(FakeNetListener))
        }
    }

    struct FakeHttpServer {
        handler: Router,
    }

    impl HttpServer for FakeHttpServer {
        fn serve(&self, _: Box<dyn NetListener>) -> BoxFuture<'static, io::Result<()>> {
            Box::pin(async { Ok(()) }) // Cause the goroutine to return
        }
        fn close(&self) -> io::Result<()> {
            Ok(())
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    struct FakeHttpServerFactory;

    impl HttpServerFactory for FakeHttpServerFactory {
        fn new_server(&self, handler: Router) -> Arc<dyn HttpServer> {
            Arc::new(FakeHttpServer { handler })
        }
    }

    struct FakeProxyHealthChecker(Mutex<bool>);

    impl ProxyHealthChecker for FakeProxyHealthChecker {
        fn health(&self) -> ProxyHealth {
            // we only need "healthy" field for testing service healthchecks.
            ProxyHealth::for_test(*self.0.lock().unwrap())
        }
    }

    fn mknsn(ns: &str, name: &str) -> NamespacedName {
        NamespacedName::new(ns, name)
    }

    fn setup(node_ips: Vec<IpAddr>) -> (Server, Arc<FakeListener>, Arc<FakeProxyHealthChecker>) {
        let listener = Arc::new(FakeListener::default());
        let checker = Arc::new(FakeProxyHealthChecker(Mutex::new(true)));
        let hcs = new_service_health_server(
            "hostname",
            None,
            listener.clone(),
            Arc::new(FakeHttpServerFactory),
            node_ips,
            checker.clone(),
        );
        (hcs, listener, checker)
    }

    fn nservices(hcs: &Server) -> usize {
        hcs.shared.services.read().unwrap().len()
    }

    fn endpoints(hcs: &Server, nsn: &NamespacedName) -> usize {
        hcs.shared.services.read().unwrap()[nsn].endpoints
    }

    fn open_ports(l: &FakeListener) -> usize {
        l.open_ports.lock().unwrap().len()
    }

    async fn t_handler(
        hcs: &Server,
        nsn: &NamespacedName,
        status: u16,
        endpoints: usize,
        kube_proxy_healthy: bool,
    ) {
        let handlers: Vec<Router> = hcs.shared.services.read().unwrap()[nsn]
            .http_servers
            .iter()
            .map(|h| {
                h.as_any()
                    .downcast_ref::<FakeHttpServer>()
                    .unwrap()
                    .handler
                    .clone()
            })
            .collect();
        for handler in handlers {
            let req = axum::http::Request::get("/healthz")
                .body(axum::body::Body::empty())
                .unwrap();
            let resp = handler.oneshot(req).await.unwrap();
            assert_eq!(resp.status().as_u16(), status);
            let headers = resp.headers().clone();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(payload["service"]["name"], nsn.name.as_str());
            assert_eq!(payload["service"]["namespace"], nsn.namespace.as_str());
            assert_eq!(payload["localEndpoints"], endpoints);
            assert_eq!(payload["serviceProxyHealthy"], kube_proxy_healthy);
            assert_eq!(headers.get_all("Content-Type").iter().count(), 1);
            assert_eq!(headers["Content-Type"], "application/json");
            assert_eq!(headers["X-Content-Type-Options"], "nosniff");
            assert_eq!(
                headers["X-Load-Balancing-Endpoint-Weight"],
                endpoints.to_string().as_str()
            );
        }
    }

    async fn test_handler(hcs: &Server, nsn: &NamespacedName, status: u16, endpoints: usize) {
        t_handler(hcs, nsn, status, endpoints, true).await;
    }

    fn svcs(v: &[(&NamespacedName, u16)]) -> HashMap<NamespacedName, u16> {
        v.iter().map(|(n, p)| ((*n).clone(), *p)).collect()
    }

    fn eps(v: &[(&NamespacedName, usize)]) -> HashMap<NamespacedName, usize> {
        v.iter().map(|(n, p)| ((*n).clone(), *p)).collect()
    }

    #[tokio::test]
    async fn test_server() {
        let (hcs, listener, checker) = setup(vec![IpAddr::from([0, 0, 0, 0])]);
        assert_eq!(nservices(&hcs), 0);

        // sync nothing
        hcs.sync_services(&HashMap::new()).unwrap();
        assert_eq!(nservices(&hcs), 0);
        hcs.sync_endpoints(&HashMap::new()).unwrap();
        assert_eq!(nservices(&hcs), 0);

        // sync unknown endpoints, should be dropped
        hcs.sync_endpoints(&eps(&[(&mknsn("a", "b"), 93)])).unwrap();
        assert_eq!(nservices(&hcs), 0);

        // sync a real service
        let nsn = mknsn("a", "b");
        hcs.sync_services(&svcs(&[(&nsn, 9376)])).unwrap();
        assert_eq!(nservices(&hcs), 1);
        assert_eq!(endpoints(&hcs, &nsn), 0);
        assert_eq!(open_ports(&listener), 1);
        assert!(listener.open_ports.lock().unwrap().contains("0.0.0.0:9376"));
        test_handler(&hcs, &nsn, 503, 0).await;

        // sync an endpoint
        hcs.sync_endpoints(&eps(&[(&nsn, 18)])).unwrap();
        assert_eq!(nservices(&hcs), 1);
        assert_eq!(endpoints(&hcs, &nsn), 18);
        test_handler(&hcs, &nsn, 200, 18).await;

        // sync zero endpoints
        hcs.sync_endpoints(&eps(&[(&nsn, 0)])).unwrap();
        assert_eq!(endpoints(&hcs, &nsn), 0);
        test_handler(&hcs, &nsn, 503, 0).await;

        // put the endpoint back
        hcs.sync_endpoints(&eps(&[(&nsn, 11)])).unwrap();
        assert_eq!(endpoints(&hcs, &nsn), 11);
        // sync nil endpoints
        hcs.sync_endpoints(&HashMap::new()).unwrap();
        assert_eq!(nservices(&hcs), 1);
        assert_eq!(endpoints(&hcs, &nsn), 0);
        test_handler(&hcs, &nsn, 503, 0).await;

        // put the endpoint back
        hcs.sync_endpoints(&eps(&[(&nsn, 18)])).unwrap();
        assert_eq!(endpoints(&hcs, &nsn), 18);
        // delete the service
        hcs.sync_services(&HashMap::new()).unwrap();
        assert_eq!(nservices(&hcs), 0);

        // sync multiple services
        let nsn1 = mknsn("a", "b");
        let nsn2 = mknsn("c", "d");
        let nsn3 = mknsn("e", "f");
        let nsn4 = mknsn("g", "h");
        hcs.sync_services(&svcs(&[(&nsn1, 9376), (&nsn2, 12909), (&nsn3, 11113)]))
            .unwrap();
        assert_eq!(nservices(&hcs), 3);
        for n in [&nsn1, &nsn2, &nsn3] {
            assert_eq!(endpoints(&hcs, n), 0);
        }
        // fakeHTTPServer.Close does not close the fake listener, so the
        // 0.0.0.0:9376 entry from the first service is the same string as
        // nsn1's; upstream asserts the same count.
        assert_eq!(open_ports(&listener), 3);
        for n in [&nsn1, &nsn2, &nsn3] {
            test_handler(&hcs, n, 503, 0).await;
        }

        // sync endpoints
        hcs.sync_endpoints(&eps(&[(&nsn1, 9), (&nsn2, 3), (&nsn3, 7)]))
            .unwrap();
        assert_eq!(nservices(&hcs), 3);
        assert_eq!(endpoints(&hcs, &nsn1), 9);
        assert_eq!(endpoints(&hcs, &nsn2), 3);
        assert_eq!(endpoints(&hcs, &nsn3), 7);
        test_handler(&hcs, &nsn1, 200, 9).await;
        test_handler(&hcs, &nsn2, 200, 3).await;
        test_handler(&hcs, &nsn3, 200, 7).await;

        // sync new services
        hcs.sync_services(&svcs(&[
            // (&nsn1, 9376), // remove it
            (&nsn2, 12909), // leave it
            (&nsn3, 11114), // change it
            (&nsn4, 11878), // add it
        ]))
        .unwrap();
        assert_eq!(nservices(&hcs), 3);
        assert_eq!(endpoints(&hcs, &nsn2), 3);
        assert_eq!(endpoints(&hcs, &nsn3), 0);
        assert_eq!(endpoints(&hcs, &nsn4), 0);
        test_handler(&hcs, &nsn2, 200, 3).await;
        test_handler(&hcs, &nsn3, 503, 0).await;
        test_handler(&hcs, &nsn4, 503, 0).await;

        // sync endpoints
        hcs.sync_endpoints(&eps(&[(&nsn1, 9), (&nsn2, 3), (&nsn3, 7), (&nsn4, 6)]))
            .unwrap();
        assert_eq!(nservices(&hcs), 3);
        assert_eq!(endpoints(&hcs, &nsn2), 3);
        assert_eq!(endpoints(&hcs, &nsn3), 7);
        assert_eq!(endpoints(&hcs, &nsn4), 6);
        test_handler(&hcs, &nsn2, 200, 3).await;
        test_handler(&hcs, &nsn3, 200, 7).await;
        test_handler(&hcs, &nsn4, 200, 6).await;

        // sync endpoints, missing nsn2
        hcs.sync_endpoints(&eps(&[(&nsn3, 7), (&nsn4, 6)])).unwrap();
        assert_eq!(nservices(&hcs), 3);
        assert_eq!(endpoints(&hcs, &nsn2), 0);
        assert_eq!(endpoints(&hcs, &nsn3), 7);
        assert_eq!(endpoints(&hcs, &nsn4), 6);
        test_handler(&hcs, &nsn2, 503, 0).await;
        test_handler(&hcs, &nsn3, 200, 7).await;
        test_handler(&hcs, &nsn4, 200, 6).await;

        // fake a temporary unhealthy proxy
        *checker.0.lock().unwrap() = false;
        t_handler(&hcs, &nsn2, 503, 0, false).await;
        t_handler(&hcs, &nsn3, 503, 7, false).await;
        t_handler(&hcs, &nsn4, 503, 6, false).await;

        // fake a healthy proxy
        *checker.0.lock().unwrap() = true;
        t_handler(&hcs, &nsn2, 503, 0, true).await;
        t_handler(&hcs, &nsn3, 200, 7, true).await;
        t_handler(&hcs, &nsn4, 200, 6, true).await;
    }

    #[tokio::test]
    async fn test_server_with_selective_listening_address() {
        // limiting addresses to loop back (upstream resolves 127.0.0.0/8 to
        // 127.0.0.1 through NodePortAddresses.GetNodeIPs).
        let (hcs, listener, _) = setup(vec![IpAddr::from([127, 0, 0, 1])]);
        assert_eq!(nservices(&hcs), 0);

        hcs.sync_services(&HashMap::new()).unwrap();
        assert_eq!(nservices(&hcs), 0);
        hcs.sync_endpoints(&HashMap::new()).unwrap();
        assert_eq!(nservices(&hcs), 0);

        // sync unknown endpoints, should be dropped
        hcs.sync_endpoints(&eps(&[(&mknsn("a", "b"), 93)])).unwrap();
        assert_eq!(nservices(&hcs), 0);

        // sync a real service
        let nsn = mknsn("a", "b");
        hcs.sync_services(&svcs(&[(&nsn, 9376)])).unwrap();
        assert_eq!(nservices(&hcs), 1);
        assert_eq!(endpoints(&hcs, &nsn), 0);
        assert_eq!(open_ports(&listener), 1);
        assert!(listener
            .open_ports
            .lock()
            .unwrap()
            .contains("127.0.0.1:9376"));
        test_handler(&hcs, &nsn, 503, 0).await;
    }

    struct Fixed(Result<Vec<IpAddr>, String>);
    impl crate::nodeport_addresses::NetworkInterfacer for Fixed {
        fn interface_addrs(&self) -> Result<Vec<IpAddr>, String> {
            self.0.clone()
        }
    }

    type CapturedCall = (String, String, String, String, String);

    struct CapturingRecorder(Mutex<Vec<CapturedCall>>);

    impl EventRecorder for CapturingRecorder {
        fn warning(&self, namespace: &str, name: &str, reason: &str, action: &str, note: &str) {
            self.0.lock().unwrap().push((
                namespace.to_string(),
                name.to_string(),
                reason.to_string(),
                action.to_string(),
                note.to_string(),
            ));
        }
    }

    struct FailingListener;

    impl Listener for FailingListener {
        fn listen(&self, _addr: &str) -> io::Result<Box<dyn NetListener>> {
            Err(io::Error::other("boom"))
        }
    }

    // A listener failing on open must surface a warning event through the
    // recorder (upstream `pkg/proxy/healthcheck/service_health.go:133-143`).
    #[tokio::test]
    async fn sync_services_records_warning_event_on_listen_failure() {
        let recorder = Arc::new(CapturingRecorder(Mutex::new(Vec::new())));
        let hcs = new_service_health_server(
            "hostname",
            Some(recorder.clone()),
            Arc::new(FailingListener),
            Arc::new(FakeHttpServerFactory),
            vec![IpAddr::from([0, 0, 0, 0])],
            Arc::new(FakeProxyHealthChecker(Mutex::new(true))),
        );
        let nsn = mknsn("a", "b");
        hcs.sync_services(&svcs(&[(&nsn, 9376)])).unwrap();
        // the service is not registered (listen failed)
        assert_eq!(nservices(&hcs), 0);

        let calls = recorder.0.lock().unwrap();
        assert_eq!(calls.len(), 1, "one warning event should be recorded");
        let (ns, name, reason, action, note) = &calls[0];
        assert_eq!(ns, "a");
        assert_eq!(name, "b");
        assert_eq!(reason, "FailedToStartServiceHealthcheck");
        assert_eq!(action, "Listen");
        assert!(
            note.contains("hostname"),
            "note should carry the node name: {note}"
        );
        assert!(
            note.contains("a/b"),
            "note should carry the service: {note}"
        );
        assert!(note.contains("9376"), "note should carry the port: {note}");
    }

    // The storage-backed adapter persists a Warning event about the v1
    // Service through the shared correlator (kubelet convention), with the
    // reporting controller and the node name stamped on the source.
    #[tokio::test]
    async fn storage_event_recorder_persists_warning_event() {
        use kubernetes_rs_common::resources::{Event, EventType, ObjectReference};
        use kubernetes_rs_storage::{Storage, StorageBackend};

        let storage = Arc::new(StorageBackend::new_memory());
        let adapter = StorageEventRecorder::with_hostname(
            Arc::clone(&storage),
            KUBE_PROXY_COMPONENT,
            "host-1",
        );
        adapter.warning(
            "a",
            "b",
            "FailedToStartServiceHealthcheck",
            "Listen",
            "node node-x failed to start healthcheck \"a/b\" on port 9376: boom",
        );

        let involved = ObjectReference {
            api_version: Some("v1".into()),
            kind: Some("Service".into()),
            namespace: Some("a".into()),
            name: Some("b".into()),
            ..Default::default()
        };
        let _ = &involved;

        // fire-and-forget: poll until the spawned emit lands
        let mut ev: Option<Event> = None;
        for _ in 0..200 {
            if let Ok(mut l) = storage.list::<Event>("/registry/events/a/").await {
                if let Some(e) = l.pop() {
                    ev = Some(e);
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let ev = ev.expect("event should be persisted");
        assert_eq!(ev.reason, "FailedToStartServiceHealthcheck");
        assert_eq!(
            ev.message,
            "node node-x failed to start healthcheck \"a/b\" on port 9376: boom"
        );
        assert_eq!(ev.event_type, EventType::Warning);
        // events.k8s.io metadata (event_recorder.go makeEvent)
        assert_eq!(ev.action.as_deref(), Some("Listen"));
        assert_eq!(ev.reporting_component.as_deref(), Some("kube-proxy"));
        assert_eq!(ev.reporting_instance.as_deref(), Some("kube-proxy-host-1"));
        let v1 = ev.to_events_v1();
        let v1 = serde_json::to_value(&v1).unwrap();
        assert_eq!(v1["reportingController"], "kube-proxy");
        assert_eq!(v1["reportingInstance"], "kube-proxy-host-1");
        assert_eq!(v1["action"], "Listen");
        assert_eq!(
            ev.source.component, "",
            "makeEvent sets no source.component"
        );
        assert_eq!(
            v1["deprecatedSource"]["component"].as_str().unwrap_or(""),
            ""
        );
        assert_eq!(ev.source.host, None, "makeEvent sets no source.host");
        assert_eq!(ev.involved_object.kind.as_deref(), Some("Service"));
        assert_eq!(ev.involved_object.namespace.as_deref(), Some("a"));
        assert_eq!(ev.involved_object.name.as_deref(), Some("b"));
        assert_eq!(ev.count, 0, "deprecatedCount stays unset");
        assert!(ev.event_time.is_some());
        assert_eq!(ev.series, None);
    }

    /// Upstream's isomorphic-event identity (client-go `getKey`) includes the
    /// reporting instance: two kube-proxy instances reporting the same Service
    /// and reason stay two events, and a repeat from one instance bumps its own.
    #[tokio::test]
    async fn storage_event_recorder_keeps_reporting_instances_distinct() {
        use kubernetes_rs_common::resources::Event;
        use kubernetes_rs_storage::{Storage, StorageBackend};

        let storage = Arc::new(StorageBackend::new_memory());
        let a = StorageEventRecorder::with_hostname(
            Arc::clone(&storage),
            KUBE_PROXY_COMPONENT,
            "host-a",
        );
        let b = StorageEventRecorder::with_hostname(
            Arc::clone(&storage),
            KUBE_PROXY_COMPONENT,
            "host-b",
        );
        for r in [&a, &b] {
            r.warning(
                "a",
                "b",
                "FailedToStartServiceHealthcheck",
                "Listen",
                "boom",
            );
        }
        // a repeat from host-a updates its own event
        a.warning(
            "a",
            "b",
            "FailedToStartServiceHealthcheck",
            "Listen",
            "boom",
        );

        let mut events = vec![];
        for _ in 0..300 {
            events = storage.list::<Event>("/registry/events/a/").await.unwrap();
            if events.len() == 2 && events.iter().any(|e| e.series.is_some()) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(events.len(), 2, "one event per reporting instance");
        let mut by_instance: Vec<(String, Option<i32>)> = events
            .iter()
            .map(|e| {
                let series = e.series.as_ref().map(|s| s.count);
                (e.reporting_instance.clone().unwrap(), series)
            })
            .collect();
        by_instance.sort();
        assert_eq!(
            by_instance,
            vec![
                ("kube-proxy-host-a".to_string(), Some(2)),
                ("kube-proxy-host-b".to_string(), None)
            ]
        );
    }

    /// `getKey` also includes the event type: otherwise identical events
    /// differing in it stay separate.
    #[tokio::test]
    async fn storage_event_recorder_identity_includes_type() {
        use kubernetes_rs_common::resources::{Event, EventType, ObjectReference};
        use kubernetes_rs_storage::{EventDetails, EventRecorder, Storage, StorageBackend};

        let storage = Arc::new(StorageBackend::new_memory());
        let rec = EventRecorder::new(Arc::clone(&storage));
        let involved = ObjectReference {
            kind: Some("Service".into()),
            namespace: Some("a".into()),
            name: Some("b".into()),
            ..Default::default()
        };
        let details = EventDetails {
            action: Some("Listen".into()),
            reporting_component: Some("kube-proxy".into()),
            reporting_instance: Some("kube-proxy-h".into()),
            related: None,
        };
        for t in [EventType::Warning, EventType::Normal] {
            rec.event_with_details(&involved, t, "R", "m", &details)
                .await
                .unwrap();
        }
        let events = storage.list::<Event>("/registry/events/a/").await.unwrap();
        assert_eq!(events.len(), 2, "the type is part of the identity");
    }

    /// service_health.go:62-74: all addresses when MatchAll, else the matched
    /// node IPs, and all addresses again if the lookup fails.
    #[test]
    fn service_health_node_ips_follow_nodeport_addresses() {
        use crate::nodeport_addresses::{IpFamily as F, NodePortAddresses as N};
        let nw = Fixed(Ok(vec![
            "10.1.1.1".parse().unwrap(),
            "192.168.0.1".parse().unwrap(),
        ]));
        let zero: IpAddr = [0, 0, 0, 0].into();
        assert_eq!(node_ips_for_health(&N::new(F::IPv4, &[]), &nw), vec![zero]);
        assert_eq!(
            node_ips_for_health(&N::new(F::IPv4, &["10.0.0.0/8".to_string()]), &nw),
            vec!["10.1.1.1".parse::<IpAddr>().unwrap()]
        );
        let bad = Fixed(Err("boom".into()));
        assert_eq!(
            node_ips_for_health(&N::new(F::IPv4, &["10.0.0.0/8".to_string()]), &bad),
            vec![zero]
        );
    }
}
