//! `UpdatePluginResources`, `GetDeviceRunContainerOptions` and
//! `ShouldResetExtendedResourceCapacity` of `ManagerImpl`
//! (`pkg/kubelet/cm/devicemanager/manager.go`).

use async_trait::async_trait;
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::{Container, Node, Pod};

use super::Manager;
use crate::cri_runtime::container_resources::{ContainerResources, DeviceRunContainerOptions};

impl Manager {
    /// `UpdatePluginResources` with `sanitizeNodeAllocatable`: a pod holding
    /// devices must pass the predicates although its plugin is gone, so
    /// allocatable is raised to at least what is allocated.
    pub fn update_plugin_resources(&self, node: &mut Node, pod_uid: &str) {
        if !self.state.pod_devices.has_pod(pod_uid) {
            return;
        }
        let devices = self.state.devices.lock().unwrap();
        let allocatable = node
            .status
            .get_or_insert_with(Default::default)
            .allocatable
            .get_or_insert_with(Default::default);
        for (resource, ids) in &devices.allocated {
            let needed = ids.len() as i64;
            let enough = allocatable
                .get(resource)
                .and_then(|q| Quantity::parse(q).ok())
                .is_some_and(|q| q.value() >= needed.into());
            if !enough {
                allocatable.insert(resource.clone(), needed.to_string());
            }
        }
    }

    /// `ShouldResetExtendedResourceCapacity`: an empty checkpoint directory
    /// (`FileStore.List`) means the node was recreated.
    pub fn should_reset_extended_resource_capacity(&self) -> bool {
        let Some(dir) = self.state.checkpoint.parent() else {
            return false;
        };
        match std::fs::read_dir(dir) {
            Ok(mut entries) => {
                entries.all(|e| e.is_ok_and(|e| e.file_name().to_string_lossy().starts_with('.')))
            }
            Err(_) => false,
        }
    }

    /// `isDevicePluginResource`: registered now, or allocated before.
    fn is_device_plugin_resource(&self, resource: &str) -> bool {
        let devices = self.state.devices.lock().unwrap();
        devices.healthy.contains_key(resource) || devices.allocated.contains_key(resource)
    }

    /// `callPreStartContainerIfNeeded`.
    async fn pre_start_container(
        &self,
        pod_uid: &str,
        container: &str,
        resource: &str,
    ) -> Result<(), String> {
        let (endpoint, ids) = {
            let devices = self.state.devices.lock().unwrap();
            let Some(info) = devices.endpoints.get(resource) else {
                return Err(format!(
                    "endpoint not found in cache for a registered resource: {resource}"
                ));
            };
            if !info.options.pre_start_required {
                return Ok(());
            }
            let Some(ids) = self
                .state
                .pod_devices
                .container_devices(pod_uid, container, resource)
            else {
                return Err(format!(
                    "no devices found allocated in local cache for pod {pod_uid}, container {container}, resource {resource}"
                ));
            };
            (info.endpoint.clone(), ids.into_iter().collect::<Vec<_>>())
        };
        endpoint
            .pre_start_container(&ids)
            .await
            .map(|_| ())
            .map_err(|e| format!("device plugin PreStartContainer rpc failed with err: {e}"))
    }

    /// `GetDeviceRunContainerOptions`: `None` when the container has no
    /// devices.
    pub async fn device_run_container_options(
        &self,
        pod: &Pod,
        container: &Container,
    ) -> Result<Option<DeviceRunContainerOptions>, String> {
        let uid = pod.metadata.uid.as_str();
        let mut reallocate = false;
        let limits = container.resources.as_ref().and_then(|r| r.limits.as_ref());
        for (resource, quantity) in limits.into_iter().flatten() {
            let zero = Quantity::parse(quantity).is_ok_and(|q| q.value() == 0);
            if zero || !self.is_device_plugin_resource(resource) {
                continue;
            }
            self.pre_start_container(uid, &container.name, resource)
                .await?;
            // `checkPodActive`.
            if !(self.state.view().active_pods)().contains(uid) {
                continue;
            }
            // Allocations lost across a node restart are requested again.
            if self
                .state
                .pod_devices
                .container_devices(uid, &container.name, resource)
                .is_none()
            {
                reallocate = true;
            }
        }
        if reallocate {
            self.allocate(pod, container).await?;
        }
        Ok(self
            .state
            .pod_devices
            .device_run_container_options(uid, &container.name))
    }
}

#[async_trait]
impl ContainerResources for Manager {
    async fn get_resources(
        &self,
        pod: &Pod,
        container: &Container,
    ) -> Result<Option<DeviceRunContainerOptions>, String> {
        self.device_run_container_options(pod, container).await
    }
}
