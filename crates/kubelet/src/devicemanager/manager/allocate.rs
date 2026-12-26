//! `Allocate` and the checkpoint file of `ManagerImpl`
//! (`pkg/kubelet/cm/devicemanager/manager.go`).
//!
//! The topology manager is not ported, so no allocation has an affinity hint,
//! and `filterByAffinity` then puts every available device in its "no
//! affinity" set: what is left here is that set alone.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use kubernetes_rs_common::feature_gates::{enabled, Feature};
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::{Container, Pod};

use super::super::checkpoint::{Data, DevicesPerNuma, RegisteredDevices};
use super::super::endpoint::{Endpoint, EndpointImpl};
use super::super::pluginapi::DevicePluginOptions;
use super::{Devices, EndpointInfo, Manager, ServerError, State};
use crate::cri_runtime::runtime::is_restartable_init_container;

/// `nodeWithoutTopology` (`manager.go`).
const NODE_WITHOUT_TOPOLOGY: i64 = -1;

/// Device IDs by resource name.
type ResourceDevices = HashMap<String, HashSet<String>>;

/// A container the runtime already had when the kubelet started.
#[derive(Debug, Clone)]
pub struct InitialContainer {
    pub pod_uid: String,
    pub name: String,
    pub id: String,
}

/// What `Start` is given about the rest of the kubelet. The defaults are
/// upstream's `newManagerImpl` stubs: no active pods, all sources ready.
#[derive(Clone)]
pub struct KubeletView {
    /// `ActivePodsFunc`, as pod UIDs.
    pub active_pods: Arc<dyn Fn() -> HashSet<String> + Send + Sync>,
    /// `config.SourcesReady.AllReady`.
    pub sources_ready: Arc<dyn Fn() -> bool + Send + Sync>,
    /// `containermap.ContainerMap` of the initial containers.
    pub initial_containers: Vec<InitialContainer>,
    /// The IDs of the initial containers that were running.
    pub initial_running: HashSet<String>,
}

impl Default for KubeletView {
    fn default() -> Self {
        Self {
            active_pods: Arc::new(HashSet::new),
            sources_ready: Arc::new(|| true),
            initial_containers: Vec::new(),
            initial_running: HashSet::new(),
        }
    }
}

impl KubeletView {
    /// `isContainerAlreadyRunning`.
    fn is_container_running(&self, pod_uid: &str, name: &str) -> bool {
        self.initial_containers
            .iter()
            .any(|c| c.pod_uid == pod_uid && c.name == name && self.initial_running.contains(&c.id))
    }
}

/// `isDRAExtendedResource`.
fn is_dra_extended_resource(pod: &Pod, container: &str, resource: &str) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.extended_resource_claim_status.as_ref())
        .is_some_and(|s| {
            s.request_mappings
                .iter()
                .any(|m| m.container_name == container && m.resource_name == resource)
        })
}

/// Moves devices of `from` into `allocated` until `needed` is zero
/// (`allocateRemainingFrom` in `devicesToAllocate`).
fn allocate_from<'a>(
    devices: &mut Devices,
    resource: &str,
    allocated: &mut HashSet<String>,
    needed: &mut i64,
    from: impl IntoIterator<Item = &'a String>,
) -> bool {
    // Recreated if `UpdateAllocatedDevices` dropped it while unlocked.
    let in_use = devices.allocated.entry(resource.to_string()).or_default();
    for device in from {
        if !allocated.contains(device) {
            in_use.insert(device.clone());
            allocated.insert(device.clone());
            *needed -= 1;
            if *needed == 0 {
                return true;
            }
        }
    }
    false
}

impl State {
    pub(super) fn view(&self) -> KubeletView {
        self.view.lock().unwrap().clone()
    }

    /// `writeCheckpoint`.
    pub(super) fn write_checkpoint(&self) -> Result<(), String> {
        let mut data = {
            let devices = self.devices.lock().unwrap();
            let registered: RegisteredDevices = devices
                .healthy
                .iter()
                .map(|(resource, ids)| {
                    let mut ids: Vec<String> = ids.iter().cloned().collect();
                    ids.sort();
                    (resource.clone(), Some(ids))
                })
                .collect();
            Data::new(self.pod_devices.to_checkpoint_data(), Some(registered))
        };
        let mut write = || -> std::io::Result<()> {
            let blob = data.marshal_checkpoint()?;
            if let Some(dir) = self.checkpoint.parent() {
                std::fs::create_dir_all(dir)?;
            }
            crate::nodeshutdown::storage::atomic_write(&self.checkpoint, &blob, 0o600)
        };
        write().map_err(|e| {
            let file = super::CHECKPOINT_FILE;
            tracing::error!(error = %e, "Failed to write checkpoint file");
            format!("failed to write checkpoint file {file:?}: {e}")
        })
    }

    /// `readCheckpoint`: restores the allocations, and lists each registered
    /// resource with no devices behind a stopped endpoint until its plugin
    /// registers again. A missing file is not an error.
    pub(super) fn read_checkpoint(&self) -> Result<(), String> {
        let blob = match std::fs::read(&self.checkpoint) {
            Ok(blob) => blob,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::error!("Failed to read data from checkpoint: checkpoint is not found");
                return Ok(());
            }
            Err(e) => return Err(e.to_string()),
        };
        let data = Data::unmarshal_checkpoint(&blob).map_err(|e| e.to_string())?;
        data.verify_checksum().map_err(|e| e.to_string())?;

        let mut devices = self.devices.lock().unwrap();
        let (entries, registered) = data.get_data();
        self.pod_devices
            .from_checkpoint_data(entries.unwrap_or_default().to_vec());
        devices.allocated = self.pod_devices.devices();
        for resource in registered.into_iter().flat_map(|r| r.keys()) {
            devices.healthy.insert(resource.clone(), HashSet::new());
            devices.unhealthy.insert(resource.clone(), HashSet::new());
            devices.endpoints.insert(
                resource.clone(),
                EndpointInfo {
                    endpoint: Arc::new(EndpointImpl::new_stopped(resource)),
                    options: DevicePluginOptions::default(),
                },
            );
        }
        Ok(())
    }

    /// `UpdateAllocatedDevices`: frees the devices of pods no longer active.
    fn update_allocated_devices(&self) {
        let view = self.view();
        let active = (view.active_pods)();
        if !(view.sources_ready)() {
            return;
        }
        let mut devices = self.devices.lock().unwrap();
        let removed: Vec<String> = self
            .pod_devices
            .pods()
            .difference(&active)
            .cloned()
            .collect();
        if removed.is_empty() {
            return;
        }
        tracing::debug!(pod_uids = ?removed, "Pods to be removed");
        self.pod_devices.delete(&removed);
        devices.allocated = self.pod_devices.devices();
    }

    /// `devicesToAllocate`: the device IDs still to be requested from the
    /// plugin for the container; `None` when there is nothing to do.
    async fn devices_to_allocate(
        &self,
        pod_uid: &str,
        container: &str,
        resource: &str,
        required: i64,
        reusable: &HashSet<String>,
    ) -> Result<Option<HashSet<String>>, String> {
        let view = self.view();
        let mut needed = required;
        let mut allocated = HashSet::new();
        let (available, endpoint, options) = {
            let mut devices = self.devices.lock().unwrap();
            // Already allocated, as when a container restarts.
            let previous = self
                .pod_devices
                .container_devices(pod_uid, container, resource);
            if let Some(previous) = &previous {
                needed -= previous.len() as i64;
                if needed != 0 {
                    return Err(format!(
                        "pod {pod_uid:?} container {container:?} changed request for resource {resource:?} from {} to {required}",
                        previous.len()
                    ));
                }
            }
            // A kubelet restart: a running container already has its devices.
            if !(view.sources_ready)() && view.is_container_running(pod_uid, container) {
                return Ok(None);
            }
            // Health and registration are checked before the count
            // (kubernetes#109595): after a reboot the plugin may not be back.
            let Some(healthy) = devices.healthy.get(resource) else {
                return Err(format!("cannot allocate unregistered device {resource}"));
            };
            if healthy.is_empty() {
                return Err(format!(
                    "no healthy devices present; cannot allocate unhealthy devices {resource}"
                ));
            }
            if previous.is_some_and(|p| !p.is_subset(healthy)) {
                return Err(format!(
                    "previously allocated devices are no longer healthy; cannot allocate unhealthy devices {resource}"
                ));
            }
            if needed == 0 {
                return Ok(None);
            }
            if allocate_from(
                &mut devices,
                resource,
                &mut allocated,
                &mut needed,
                reusable,
            ) {
                return Ok(Some(allocated));
            }
            let in_use = devices.allocated.get(resource);
            let available: HashSet<String> = devices
                .healthy
                .get(resource)
                .into_iter()
                .flatten()
                .filter(|id| !in_use.is_some_and(|u| u.contains(*id)))
                .cloned()
                .collect();
            if (available.len() as i64) < needed {
                return Err(format!(
                    "requested number of devices unavailable for {resource}. Requested: {needed}, Available: {}",
                    available.len()
                ));
            }
            let Some(info) = devices.endpoints.get(resource) else {
                return Err(format!(
                    "endpoint not found in cache for a registered resource: {resource}"
                ));
            };
            (available, info.endpoint.clone(), info.options)
        };

        // The plugin may choose among the available devices.
        let preferred = preferred_allocation(
            endpoint.as_ref(),
            &options,
            available.union(&allocated),
            &allocated,
            required,
        )
        .await?;
        let mut devices = self.devices.lock().unwrap();
        if allocate_from(
            &mut devices,
            resource,
            &mut allocated,
            &mut needed,
            preferred.intersection(&available),
        ) || allocate_from(
            &mut devices,
            resource,
            &mut allocated,
            &mut needed,
            &available,
        ) {
            return Ok(Some(allocated));
        }
        Err(format!(
            "unexpectedly allocated less resources than required. Requested: {required}, Got: {}",
            required - needed
        ))
    }

    /// The NUMA layout of `ids` as the plugin reported it.
    fn devices_per_numa(&self, resource: &str, ids: &HashSet<String>) -> DevicesPerNuma {
        let devices = self.devices.lock().unwrap();
        let mut layout = std::collections::BTreeMap::<i64, Vec<String>>::new();
        for id in ids {
            let nodes = devices
                .all
                .get(resource)
                .and_then(|all| all.get(id))
                .and_then(|d| d.topology.as_ref())
                .map(|t| t.nodes.as_slice())
                .unwrap_or_default();
            if nodes.is_empty() {
                layout
                    .entry(NODE_WITHOUT_TOPOLOGY)
                    .or_default()
                    .push(id.clone());
            }
            for node in nodes {
                layout.entry(node.id).or_default().push(id.clone());
            }
        }
        DevicesPerNuma(Some(
            layout.into_iter().map(|(k, v)| (k, Some(v))).collect(),
        ))
    }

    /// `allocateContainerResources`: one `Allocate` call per device-plugin
    /// resource in the container's limits, then the checkpoint.
    async fn allocate_container_resources(
        &self,
        pod: &Pod,
        container: &Container,
        reusable: &ResourceDevices,
    ) -> Result<(), String> {
        let pod_uid = pod.metadata.uid.as_str();
        let limits = container.resources.as_ref().and_then(|r| r.limits.as_ref());
        let mut collected = false;
        let mut changed = false;
        for (resource, quantity) in limits.into_iter().flatten() {
            if enabled(Feature::DRAExtendedResource)
                && is_dra_extended_resource(pod, &container.name, resource)
            {
                continue;
            }
            // `isDevicePluginResource`: registered now, or allocated before.
            {
                let devices = self.devices.lock().unwrap();
                if !devices.healthy.contains_key(resource)
                    && !devices.allocated.contains_key(resource)
                {
                    continue;
                }
            }
            let needed = Quantity::parse(quantity).map_err(|e| e.to_string())?;
            let needed = i64::try_from(needed.value()).map_err(|e| e.to_string())?;
            if !collected {
                self.update_allocated_devices();
                collected = true;
            }
            let none = HashSet::new();
            let Some(ids) = self
                .devices_to_allocate(
                    pod_uid,
                    &container.name,
                    resource,
                    needed,
                    reusable.get(resource).unwrap_or(&none),
                )
                .await?
                .filter(|ids| !ids.is_empty())
            else {
                continue;
            };
            changed = true;

            // A failure may leave earlier resources allocated;
            // `UpdateAllocatedDevices` collects them later.
            let endpoint = self
                .devices
                .lock()
                .unwrap()
                .endpoints
                .get(resource)
                .map(|e| e.endpoint.clone());
            let requested: Vec<String> = ids.iter().cloned().collect();
            let response = match endpoint {
                Some(endpoint) => endpoint
                    .allocate(&requested)
                    .await
                    .map_err(|e| e.to_string()),
                None => Err(format!("unknown Device Plugin {resource}")),
            };
            let response = match response {
                Ok(response) => response,
                Err(e) => {
                    let allocated = self.pod_devices.devices();
                    self.devices.lock().unwrap().allocated = allocated;
                    return Err(e);
                }
            };
            let Some(first) = response.container_responses.first() else {
                return Err(format!(
                    "no containers return in allocation response {response:?}"
                ));
            };
            let layout = self.devices_per_numa(resource, &ids);
            self.pod_devices.insert(
                pod_uid,
                &container.name,
                resource,
                layout,
                Some(first.clone()),
            );
        }
        if changed {
            self.write_checkpoint()?;
        }
        Ok(())
    }
}

/// `callGetPreferredAllocationIfAvailable`.
async fn preferred_allocation<'a>(
    endpoint: &dyn Endpoint,
    options: &DevicePluginOptions,
    available: impl Iterator<Item = &'a String>,
    must_include: &HashSet<String>,
    size: i64,
) -> Result<HashSet<String>, String> {
    if !options.get_preferred_allocation_available {
        return Ok(HashSet::new());
    }
    let available: Vec<String> = available.cloned().collect();
    let must_include: Vec<String> = must_include.iter().cloned().collect();
    let size = i32::try_from(size).map_err(|e| e.to_string())?;
    let response = endpoint
        .get_preferred_allocation(&available, &must_include, size)
        .await
        .map_err(|e| format!("device plugin GetPreferredAllocation rpc failed with err: {e}"))?;
    Ok(response
        .container_responses
        .into_iter()
        .next()
        .map(|r| r.device_i_ds.into_iter().collect())
        .unwrap_or_default())
}

impl Manager {
    /// `Start`: load the checkpoint, then serve registrations.
    pub async fn start(&self, view: KubeletView) -> Result<(), ServerError> {
        *self.state.view.lock().unwrap() = view;
        if let Err(e) = self.state.read_checkpoint() {
            tracing::error!(error = %e, "Continue after failing to read checkpoint file. Device allocation info may NOT be up-to-date");
        }
        self.server.start().await
    }

    /// `Allocate`: reserve and allocate the device-plugin resources of one
    /// container. The caller passes a pod's init containers first, in order;
    /// the devices of a non-restartable one are reused by those after it.
    pub async fn allocate(&self, pod: &Pod, container: &Container) -> Result<(), String> {
        let uid = pod.metadata.uid.clone();
        let mut reuse = self.reusable.lock().await;
        reuse.retain(|other, _| *other == uid);
        let reusable = reuse.entry(uid.clone()).or_default();
        self.state
            .allocate_container_resources(pod, container, reusable)
            .await?;
        let init = pod
            .spec
            .as_ref()
            .and_then(|s| s.init_containers.as_ref())
            .and_then(|init| init.iter().find(|c| c.name == container.name));
        if init.is_some_and(|c| !is_restartable_init_container(c)) {
            self.state.pod_devices.add_container_allocated_resources(
                &uid,
                &container.name,
                reusable,
            );
        } else {
            self.state.pod_devices.remove_container_allocated_resources(
                &uid,
                &container.name,
                reusable,
            );
        }
        Ok(())
    }

    /// `UpdateAllocatedDevices`.
    pub fn update_allocated_devices(&self) {
        self.state.update_allocated_devices();
    }
}

#[cfg(test)]
#[path = "allocate_tests.rs"]
mod tests;
