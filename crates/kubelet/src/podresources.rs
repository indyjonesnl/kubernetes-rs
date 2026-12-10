//! PodResources v1 API: the `List` RPC logic.
//!
//! Port of `pkg/kubelet/apis/podresources/server_v1.go` (`v1PodResourcesServer`,
//! `List`, `getContainerResources`) and the provider interfaces in
//! `pkg/kubelet/apis/podresources/types.go`. The wire types come from
//! `staging/src/k8s.io/kubelet/pkg/apis/podresources/v1/api.proto`.
//!
//! This slice has no socket listener, no metrics and no `Get` /
//! `GetAllocatableResources`; those are separate slices.

use std::sync::Arc;

use kubernetes_rs_common::resources::pod::{Container, Pod};

use crate::cri_runtime::runtime::is_restartable_init_container;

/// Generated from `proto/podresources/v1/api.proto` (package `v1`).
pub mod api {
    tonic::include_proto!("v1");
}

use api::{
    ContainerDevices, ContainerMemory, ContainerResources, DynamicResource,
    ListPodResourcesResponse, PodResources,
};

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

/// The feature gates `server_v1.go` consults. Both default to on in 1.35
/// (`KubeletPodResourcesListUseActivePods` Deprecated/true,
/// `KubeletPodResourcesDynamicResources` Beta/true).
#[derive(Debug, Clone, Copy)]
pub struct PodResourcesOptions {
    pub use_active_pods: bool,
    pub dynamic_resources: bool,
}

impl Default for PodResourcesOptions {
    fn default() -> Self {
        Self {
            use_active_pods: true,
            dynamic_resources: true,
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

        let pod_resources = pods
            .iter()
            .map(|pod| {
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
            })
            .collect();

        ListPodResourcesResponse { pod_resources }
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
