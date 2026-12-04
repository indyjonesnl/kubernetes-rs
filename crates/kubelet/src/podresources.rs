//! PodResources v1 API: the `List` RPC logic.
//!
//! Port of `pkg/kubelet/apis/podresources/server_v1.go` (`v1PodResourcesServer`,
//! `List`, `getContainerResources`) and the provider interfaces in
//! `pkg/kubelet/apis/podresources/types.go`. The wire types come from
//! `staging/src/k8s.io/kubelet/pkg/apis/podresources/v1/api.proto`.
//!
//! Also `Get`, `GetAllocatableResources`, the tonic `PodResourcesLister`
//! service and the unix-socket listener (`pkg/kubelet/server/server.go`
//! `ListenAndServePodResources`). The listener is not started from the kubelet
//! yet, and the `PodResourcesEndpoint*` metrics are not ported.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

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

/// `v1PodResourcesServer`.
pub struct PodResourcesServer {
    providers: PodResourcesProviders,
    options: PodResourcesOptions,
}

impl PodResourcesServer {
    /// `NewV1PodResourcesServer`.
    pub fn new(providers: PodResourcesProviders, options: PodResourcesOptions) -> Self {
        Self { providers, options }
    }

    /// `List`: the resources assigned to each pod on the node.
    pub fn list(&self) -> ListPodResourcesResponse {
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
        if !self.options.get {
            return Err(Status::unknown("PodResources API Get method disabled"));
        }
        let pod = self
            .providers
            .pods
            .get_pod_by_name(&req.pod_namespace, &req.pod_name)
            .ok_or_else(|| {
                Status::unknown(format!(
                    "pod {} in namespace {} not found",
                    req.pod_name, req.pod_namespace
                ))
            })?;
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
    // os.CreateTemp + Remove in upstream; a unique pid/time name has the same effect.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let tmp_path = dir.join(format!(".{SOCKET}-{}-{nanos}.tmp", std::process::id()));
    let l = tokio::net::UnixListener::bind(&tmp_path)?;
    std::fs::rename(&tmp_path, addr)?;
    Ok(l)
}

/// `server.ListenAndServePodResources`: serve the PodResources v1 service on
/// `socket` with `DefaultQPS`/`DefaultBurstTokens` rate limiting until
/// `shutdown` resolves. Not yet started from the kubelet.
#[allow(clippy::result_large_err)] // the interceptor returns tonic::Status
pub async fn listen_and_serve_pod_resources(
    socket: &Path,
    providers: PodResourcesProviders,
    options: PodResourcesOptions,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let limiter = Arc::new(RateLimiter::new(DEFAULT_QPS, DEFAULT_BURST_TOKENS));
    // `LimiterUnaryServerInterceptor`: ResourceExhausted "rejected by rate limit".
    let svc = PodResourcesListerServer::with_interceptor(
        PodResourcesServer::new(providers, options),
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
