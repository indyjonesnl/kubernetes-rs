//! PodResources v1 API: the `List` RPC logic.
//!
//! Port of `pkg/kubelet/apis/podresources/server_v1.go` (`v1PodResourcesServer`,
//! `List`, `getContainerResources`) and the provider interfaces in
//! `pkg/kubelet/apis/podresources/types.go`. The wire types come from
//! `staging/src/k8s.io/kubelet/pkg/apis/podresources/v1/api.proto`.
//!
//! Also `Get`, `GetAllocatableResources`, the tonic `PodResourcesLister`
//! service, the unix-socket listener (`pkg/kubelet/server/server.go`
//! `ListenAndServePodResources`, started from `main.rs`) and the
//! `PodResourcesEndpoint*` metrics (`pkg/kubelet/metrics/metrics.go`).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use prometheus::{IntCounterVec, Opts, Registry};
use tonic::{Request, Response, Status};

use kubernetes_rs_common::resources::pod::{Container, Pod};

use crate::cri_runtime::runtime::is_restartable_init_container;

/// Generated from `proto/podresources/v1/api.proto` (package `v1`).
#[allow(clippy::result_large_err)] // tonic::Status is tonic's own error type
pub mod api {
    tonic::include_proto!("v1");
}

use api::pod_resources_lister_server::{PodResourcesLister, PodResourcesListerServer};
use api::{
    AllocatableResourcesRequest, AllocatableResourcesResponse, ContainerDevices, ContainerMemory,
    ContainerResources, DynamicResource, GetPodResourcesRequest, GetPodResourcesResponse,
    ListPodResourcesRequest, ListPodResourcesResponse, PodResources,
};

/// `Socket`: name of the podresources server socket (`constants.go`).
pub const SOCKET: &str = "kubelet";
/// `DefaultQPS` (`constants.go`).
pub const DEFAULT_QPS: u32 = 100;
/// `DefaultBurstTokens` (`constants.go`).
pub const DEFAULT_BURST_TOKENS: u32 = 10;
/// `DefaultKubeletPodResourcesDirName` (`pkg/kubelet/kubeletconfig/defaults.go`).
pub const POD_RESOURCES_DIR_NAME: &str = "pod-resources";

/// `PodsProvider`.
pub trait PodsProvider: Send + Sync {
    fn get_active_pods(&self) -> Vec<Arc<Pod>>;
    fn get_pods(&self) -> Vec<Arc<Pod>>;
    fn get_pod_by_name(&self, namespace: &str, name: &str) -> Option<Arc<Pod>>;
}

/// `DevicesProvider`.
pub trait DevicesProvider: Send + Sync {
    /// Frees any devices bound to terminated pods.
    fn update_allocated_devices(&self);
    fn get_devices(&self, pod_uid: &str, container_name: &str) -> Vec<ContainerDevices>;
    fn get_allocatable_devices(&self) -> Vec<ContainerDevices>;
}

/// `CPUsProvider`.
pub trait CpusProvider: Send + Sync {
    fn get_cpus(&self, pod_uid: &str, container_name: &str) -> Vec<i64>;
    fn get_allocatable_cpus(&self) -> Vec<i64>;
}

/// `MemoryProvider`.
pub trait MemoryProvider: Send + Sync {
    fn get_memory(&self, pod_uid: &str, container_name: &str) -> Vec<ContainerMemory>;
    fn get_allocatable_memory(&self) -> Vec<ContainerMemory>;
}

/// `DynamicResourcesProvider`.
pub trait DynamicResourcesProvider: Send + Sync {
    fn get_dynamic_resources(&self, pod: &Pod, container: &Container) -> Vec<DynamicResource>;
}

/// Provider for managers this kubelet does not run (no device manager, CPU
/// manager, memory manager or DRA manager yet): everything is empty.
#[derive(Debug, Default, Clone, Copy)]
pub struct EmptyProvider;

impl DevicesProvider for EmptyProvider {
    fn update_allocated_devices(&self) {}
    fn get_devices(&self, _: &str, _: &str) -> Vec<ContainerDevices> {
        Vec::new()
    }
    fn get_allocatable_devices(&self) -> Vec<ContainerDevices> {
        Vec::new()
    }
}

impl CpusProvider for EmptyProvider {
    fn get_cpus(&self, _: &str, _: &str) -> Vec<i64> {
        Vec::new()
    }
    fn get_allocatable_cpus(&self) -> Vec<i64> {
        Vec::new()
    }
}

impl MemoryProvider for EmptyProvider {
    fn get_memory(&self, _: &str, _: &str) -> Vec<ContainerMemory> {
        Vec::new()
    }
    fn get_allocatable_memory(&self) -> Vec<ContainerMemory> {
        Vec::new()
    }
}

impl DynamicResourcesProvider for EmptyProvider {
    fn get_dynamic_resources(&self, _: &Pod, _: &Container) -> Vec<DynamicResource> {
        Vec::new()
    }
}

/// `PodResourcesProviders`.
#[derive(Clone)]
pub struct PodResourcesProviders {
    pub pods: Arc<dyn PodsProvider>,
    pub devices: Arc<dyn DevicesProvider>,
    pub cpus: Arc<dyn CpusProvider>,
    pub memory: Arc<dyn MemoryProvider>,
    pub dynamic_resources: Arc<dyn DynamicResourcesProvider>,
}

/// The feature gates `server_v1.go` consults. All default to on in 1.35
/// (`KubeletPodResourcesListUseActivePods` Deprecated/true,
/// `KubeletPodResourcesDynamicResources` Beta/true,
/// `KubeletPodResourcesGet` Beta/true).
#[derive(Debug, Clone, Copy)]
pub struct PodResourcesOptions {
    pub use_active_pods: bool,
    pub dynamic_resources: bool,
    pub get: bool,
}

impl Default for PodResourcesOptions {
    fn default() -> Self {
        Self {
            use_active_pods: true,
            dynamic_resources: true,
            get: true,
        }
    }
}

impl PodResourcesOptions {
    /// The gates as `server_v1.go` evaluates them with
    /// `utilfeature.DefaultFeatureGate.Enabled(...)` (`:48`, `:123`, `:166`),
    /// read from the process-wide gate state (`--feature-gates` and the
    /// kubelet configuration's `featureGates`, both applied before the
    /// listener starts) instead of assuming the defaults.
    pub fn from_feature_gates() -> Self {
        use kubernetes_rs_common::feature_gates::gate_enabled;
        let on = |name: &str| gate_enabled(name).unwrap_or(false);
        Self {
            use_active_pods: on("KubeletPodResourcesListUseActivePods"),
            dynamic_resources: on("KubeletPodResourcesDynamicResources"),
            get: on("KubeletPodResourcesGet"),
        }
    }
}

/// The `PodResourcesEndpoint*` counters of `pkg/kubelet/metrics/metrics.go`
/// (`:517-598`), all `kubelet_pod_resources_endpoint_*` with the single label
/// `server_api_version`. Upstream keeps them as package globals registered in
/// `legacyregistry`; the kubelet's `/metrics` endpoint here serves a
/// `prometheus::Registry`, so the counters are owned by this struct and
/// registered through [`PodResourcesMetrics::register`].
pub struct PodResourcesMetrics {
    requests_total: IntCounterVec,
    requests_list: IntCounterVec,
    requests_get_allocatable: IntCounterVec,
    errors_list: IntCounterVec,
    errors_get_allocatable: IntCounterVec,
    requests_get: IntCounterVec,
    errors_get: IntCounterVec,
}

/// The `server_api_version` label value of the v1 server.
const SERVER_API_VERSION_V1: &str = "v1";

fn endpoint_counter(name: &str, help: &str) -> IntCounterVec {
    IntCounterVec::new(
        Opts::new(name, help).subsystem("kubelet"),
        &["server_api_version"],
    )
    .expect("static metric opts are valid")
}

impl PodResourcesMetrics {
    pub fn new() -> Self {
        Self {
            requests_total: endpoint_counter(
                "pod_resources_endpoint_requests_total",
                "Cumulative number of requests to the PodResource endpoint. Broken down by server api version.",
            ),
            requests_list: endpoint_counter(
                "pod_resources_endpoint_requests_list",
                "Number of requests to the PodResource List endpoint. Broken down by server api version.",
            ),
            requests_get_allocatable: endpoint_counter(
                "pod_resources_endpoint_requests_get_allocatable",
                "Number of requests to the PodResource GetAllocatableResources endpoint. Broken down by server api version.",
            ),
            errors_list: endpoint_counter(
                "pod_resources_endpoint_errors_list",
                "Number of requests to the PodResource List endpoint which returned error. Broken down by server api version.",
            ),
            errors_get_allocatable: endpoint_counter(
                "pod_resources_endpoint_errors_get_allocatable",
                "Number of requests to the PodResource GetAllocatableResources endpoint which returned error. Broken down by server api version.",
            ),
            requests_get: endpoint_counter(
                "pod_resources_endpoint_requests_get",
                "Number of requests to the PodResource Get endpoint. Broken down by server api version.",
            ),
            errors_get: endpoint_counter(
                "pod_resources_endpoint_errors_get",
                "Number of requests to the PodResource Get endpoint which returned error. Broken down by server api version.",
            ),
        }
    }

    /// The `legacyregistry.MustRegister` block (`metrics.go:1245-1253`): the
    /// `Get` counters are registered only with `KubeletPodResourcesGet` on.
    pub fn register(&self, registry: &Registry, get_enabled: bool) -> prometheus::Result<()> {
        registry.register(Box::new(self.requests_total.clone()))?;
        registry.register(Box::new(self.requests_list.clone()))?;
        registry.register(Box::new(self.requests_get_allocatable.clone()))?;
        registry.register(Box::new(self.errors_list.clone()))?;
        registry.register(Box::new(self.errors_get_allocatable.clone()))?;
        if get_enabled {
            registry.register(Box::new(self.requests_get.clone()))?;
            registry.register(Box::new(self.errors_get.clone()))?;
        }
        Ok(())
    }
}

impl Default for PodResourcesMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// `v1PodResourcesServer`.
pub struct PodResourcesServer {
    providers: PodResourcesProviders,
    options: PodResourcesOptions,
    metrics: Arc<PodResourcesMetrics>,
}

impl PodResourcesServer {
    /// `NewV1PodResourcesServer`, with counters nobody scrapes.
    pub fn new(providers: PodResourcesProviders, options: PodResourcesOptions) -> Self {
        Self::with_metrics(providers, options, Arc::new(PodResourcesMetrics::new()))
    }

    /// `NewV1PodResourcesServer` reporting into `metrics`.
    pub fn with_metrics(
        providers: PodResourcesProviders,
        options: PodResourcesOptions,
        metrics: Arc<PodResourcesMetrics>,
    ) -> Self {
        Self {
            providers,
            options,
            metrics,
        }
    }

    /// `List`: the resources assigned to each pod on the node.
    pub fn list(&self) -> ListPodResourcesResponse {
        self.metrics
            .requests_total
            .with_label_values(&[SERVER_API_VERSION_V1])
            .inc();
        self.metrics
            .requests_list
            .with_label_values(&[SERVER_API_VERSION_V1])
            .inc();

        let pods = if self.options.use_active_pods {
            // GetActivePods already filters out terminal pods.
            self.providers.pods.get_active_pods()
        } else {
            self.providers.pods.get_pods()
        };

        self.providers.devices.update_allocated_devices();

        let pod_resources = pods.iter().map(|pod| self.pod_resources(pod)).collect();

        ListPodResourcesResponse { pod_resources }
    }

    /// `GetAllocatableResources`: everything the server knows about, closer to
    /// capacity than to the amount currently free.
    pub fn get_allocatable_resources(&self) -> AllocatableResourcesResponse {
        self.metrics
            .requests_total
            .with_label_values(&[SERVER_API_VERSION_V1])
            .inc();
        self.metrics
            .requests_get_allocatable
            .with_label_values(&[SERVER_API_VERSION_V1])
            .inc();

        AllocatableResourcesResponse {
            devices: self.providers.devices.get_allocatable_devices(),
            cpu_ids: self.providers.cpus.get_allocatable_cpus(),
            memory: self.providers.memory.get_allocatable_memory(),
        }
    }

    /// `Get`: the resources assigned to one pod. Errors carry the exact
    /// upstream `fmt.Errorf` messages (gRPC code Unknown).
    #[allow(clippy::result_large_err)] // tonic::Status is tonic's own error type
    pub fn get(&self, req: &GetPodResourcesRequest) -> Result<GetPodResourcesResponse, Status> {
        self.metrics
            .requests_total
            .with_label_values(&[SERVER_API_VERSION_V1])
            .inc();
        self.metrics
            .requests_get
            .with_label_values(&[SERVER_API_VERSION_V1])
            .inc();

        if !self.options.get {
            self.metrics
                .errors_get
                .with_label_values(&[SERVER_API_VERSION_V1])
                .inc();
            return Err(Status::unknown("PodResources API Get method disabled"));
        }
        let Some(pod) = self
            .providers
            .pods
            .get_pod_by_name(&req.pod_namespace, &req.pod_name)
        else {
            self.metrics
                .errors_get
                .with_label_values(&[SERVER_API_VERSION_V1])
                .inc();
            return Err(Status::unknown(format!(
                "pod {} in namespace {} not found",
                req.pod_name, req.pod_namespace
            )));
        };
        Ok(GetPodResourcesResponse {
            pod_resources: Some(self.pod_resources(&pod)),
        })
    }

    /// The body shared by `List` and `Get`: restartable init containers first,
    /// then regular containers.
    fn pod_resources(&self, pod: &Pod) -> PodResources {
        let spec = pod.spec.as_ref();
        let init = spec
            .and_then(|s| s.init_containers.as_ref())
            .into_iter()
            .flatten()
            .filter(|c| is_restartable_init_container(c));
        let containers = init
            .chain(spec.map(|s| s.containers.as_slice()).unwrap_or_default())
            .map(|c| self.container_resources(pod, c))
            .collect();
        PodResources {
            name: pod.metadata.name.clone(),
            namespace: pod.metadata.namespace.clone().unwrap_or_default(),
            containers,
        }
    }

    /// `getContainerResources`.
    fn container_resources(&self, pod: &Pod, container: &Container) -> ContainerResources {
        let uid = pod.metadata.uid.as_str();
        ContainerResources {
            name: container.name.clone(),
            devices: self.providers.devices.get_devices(uid, &container.name),
            cpu_ids: self.providers.cpus.get_cpus(uid, &container.name),
            memory: self.providers.memory.get_memory(uid, &container.name),
            dynamic_resources: if self.options.dynamic_resources {
                self.providers
                    .dynamic_resources
                    .get_dynamic_resources(pod, container)
            } else {
                Vec::new()
            },
        }
    }
}

/// Token bucket standing in for `golang.org/x/time/rate.Limiter`, as used by
/// `pkg/kubelet/apis/grpc/ratelimit.go` (`WithRateLimiter`).
pub struct RateLimiter {
    qps: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl RateLimiter {
    pub fn new(qps: u32, burst: u32) -> Self {
        Self {
            qps: f64::from(qps),
            burst: f64::from(burst),
            state: Mutex::new((f64::from(burst), Instant::now())),
        }
    }

    /// `Allow`: reports whether an event may happen now.
    pub fn allow(&self) -> bool {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let elapsed = now.duration_since(st.1).as_secs_f64();
        st.0 = (st.0 + elapsed * self.qps).min(self.burst);
        st.1 = now;
        if st.0 >= 1.0 {
            st.0 -= 1.0;
            true
        } else {
            false
        }
    }
}

#[tonic::async_trait]
impl PodResourcesLister for PodResourcesServer {
    async fn list(
        &self,
        _: Request<ListPodResourcesRequest>,
    ) -> Result<Response<ListPodResourcesResponse>, Status> {
        Ok(Response::new(PodResourcesServer::list(self)))
    }

    async fn get_allocatable_resources(
        &self,
        _: Request<AllocatableResourcesRequest>,
    ) -> Result<Response<AllocatableResourcesResponse>, Status> {
        Ok(Response::new(
            PodResourcesServer::get_allocatable_resources(self),
        ))
    }

    async fn get(
        &self,
        req: Request<GetPodResourcesRequest>,
    ) -> Result<Response<GetPodResourcesResponse>, Status> {
        PodResourcesServer::get(self, req.get_ref()).map(Response::new)
    }
}

/// `LocalEndpoint(getPodResourcesDir(), podresources.Socket)`: the socket path
/// `<root_dir>/pod-resources/kubelet.sock`.
pub fn pod_resources_socket_path(root_dir: &Path) -> PathBuf {
    root_dir
        .join(POD_RESOURCES_DIR_NAME)
        .join(format!("{SOCKET}.sock"))
}

/// `CreateListener` (`staging/src/k8s.io/cri-client/pkg/util/util_unix.go`):
/// unlink a stale socket, create the directory (0750), bind on a temp path and
/// rename it into place so an improper cleanup never leaves a half-made socket.
fn create_listener(addr: &Path) -> std::io::Result<tokio::net::UnixListener> {
    use std::os::unix::fs::DirBuilderExt;

    match std::fs::remove_file(addr) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let dir = addr.parent().unwrap_or_else(|| Path::new("."));
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o750)
        .create(dir)?;
    // `os.CreateTemp(filepath.Dir(addr), "")` + `os.Remove`: the temp file is
    // created exclusively (O_EXCL, random name, retried on collision) so the
    // name is unique, then removed so the socket can be bound on it.
    let tmp = tempfile::Builder::new().prefix("").tempfile_in(dir)?;
    let tmp_path = tmp.path().to_path_buf();
    tmp.close()?;
    let l = tokio::net::UnixListener::bind(&tmp_path)?;
    std::fs::rename(&tmp_path, addr)?;
    Ok(l)
}

/// `kubeletPodsProvider` (`pkg/kubelet/kubelet.go:3181-3203`) over the
/// kubelet's pod cache (`kl.podManager`) and pod worker states
/// (`kl.podWorkers`).
pub struct KubeletPodsProvider {
    pub pod_manager: Arc<dyn crate::podcertificate::PodManager>,
    pub node_name: String,
    pub pod_states: crate::nodeshutdown::wiring::PodStates,
}

impl KubeletPodsProvider {
    /// `kl.podManager.GetPods()`: the cache also holds pods of other nodes,
    /// which the kubelet's pod manager never sees.
    fn node_pods(&self) -> Vec<Arc<Pod>> {
        self.pod_manager
            .get_pods()
            .into_iter()
            .filter(|p| {
                p.spec.as_ref().and_then(|s| s.node_name.as_deref())
                    == Some(self.node_name.as_str())
            })
            .collect()
    }
}

impl PodsProvider for KubeletPodsProvider {
    /// `kl.GetActivePods()` (`kubelet_pods.go:218`).
    fn get_active_pods(&self) -> Vec<Arc<Pod>> {
        crate::nodeshutdown::wiring::filter_out_inactive_pods(self.node_pods(), &self.pod_states)
    }

    fn get_pods(&self) -> Vec<Arc<Pod>> {
        self.node_pods()
    }

    /// `GetPodByName` uses "the same filtering logic as GetActivePods".
    fn get_pod_by_name(&self, namespace: &str, name: &str) -> Option<Arc<Pod>> {
        let pod = self.node_pods().into_iter().find(|p| {
            p.metadata.name == name
                && p.metadata.namespace.as_deref().unwrap_or_default() == namespace
        })?;
        if crate::nodeshutdown::wiring::is_pod_inactive(&pod, &self.pod_states) {
            return None;
        }
        Some(pod)
    }
}

/// `server.ListenAndServePodResources`: serve the PodResources v1 service on
/// `socket` with `DefaultQPS`/`DefaultBurstTokens` rate limiting until
/// `shutdown` resolves. The kubelet starts it from `main`, as
/// `startKubelet` does (`cmd/kubelet/app/server.go:1273`).
#[allow(clippy::result_large_err)] // the interceptor returns tonic::Status
pub async fn listen_and_serve_pod_resources(
    socket: &Path,
    providers: PodResourcesProviders,
    options: PodResourcesOptions,
    metrics: Arc<PodResourcesMetrics>,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let limiter = Arc::new(RateLimiter::new(DEFAULT_QPS, DEFAULT_BURST_TOKENS));
    // `LimiterUnaryServerInterceptor`: ResourceExhausted "rejected by rate limit".
    let svc = PodResourcesListerServer::with_interceptor(
        PodResourcesServer::with_metrics(providers, options, metrics),
        move |req: Request<()>| {
            if limiter.allow() {
                Ok(req)
            } else {
                Err(Status::resource_exhausted("rejected by rate limit"))
            }
        },
    );
    let listener = create_listener(socket)?;
    tracing::info!(endpoint = %socket.display(), "Starting to serve the podresources API");
    tonic::transport::Server::builder()
        .add_service(svc)
        .serve_with_incoming_shutdown(
            tokio_stream::wrappers::UnixListenerStream::new(listener),
            shutdown,
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod gate_tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::{reset_to_defaults, set_from_str};
    use serial_test::serial;

    /// Defaults of `kube_features.go:1453-1465` (1.35): Get Beta/true,
    /// DynamicResources Beta/true, ListUseActivePods Deprecated/true.
    #[test]
    #[serial]
    fn options_follow_upstream_defaults() {
        reset_to_defaults();
        let o = PodResourcesOptions::from_feature_gates();
        assert!(o.get && o.dynamic_resources && o.use_active_pods);
    }

    #[test]
    #[serial]
    fn options_follow_configured_gates() {
        reset_to_defaults();
        set_from_str(
            "KubeletPodResourcesGet=false,KubeletPodResourcesDynamicResources=false,\
             KubeletPodResourcesListUseActivePods=false",
        )
        .unwrap();
        let o = PodResourcesOptions::from_feature_gates();
        reset_to_defaults();
        assert!(!o.get && !o.dynamic_resources && !o.use_active_pods);
    }
}
