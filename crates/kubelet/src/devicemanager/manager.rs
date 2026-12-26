//! The device registry half of `ManagerImpl`
//! (`pkg/kubelet/cm/devicemanager/manager.go`): plugin registration and
//! disconnection, the `ListAndWatch` device state and `GetCapacity`.
//! `Allocate` and the checkpoint file are in `allocate`, what the kubelet asks
//! about an admitted pod in `run_options`.
//!
//! Not ported yet (#4871): the topology manager, `GetDevices` for the
//! PodResources API and `UpdateAllocatedResourcesStatus`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::mpsc;

use super::endpoint::{Endpoint, EndpointImpl};
use super::plugin::{ClientHandler, DevicePlugin, PluginError};
use super::pluginapi::{Device, DevicePluginOptions, Empty, ListAndWatchResponse, HEALTHY};
use super::pod_devices::{PodDevices, ResourceDeviceInstances};
use super::server::{RegistrationHandler, Server, ServerError};

mod allocate;
mod run_options;
pub use allocate::{InitialContainer, KubeletView};

/// `kubeletDeviceManagerCheckpoint` (`types.go`).
const CHECKPOINT_FILE: &str = "kubelet_internal_checkpoint";
/// The capacity of the health update channel (`newManagerImpl`).
const UPDATE_CHANNEL_SIZE: usize = 100;

/// `GetCapacity`'s results: device counts by resource name.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DeviceCapacity {
    pub capacity: BTreeMap<String, i64>,
    pub allocatable: BTreeMap<String, i64>,
    /// Previously registered resources that are gone.
    pub removed: Vec<String>,
}

struct EndpointInfo {
    endpoint: Arc<dyn Endpoint>,
    options: DevicePluginOptions,
}

/// The maps `ManagerImpl.mutex` guards.
#[derive(Default)]
struct Devices {
    endpoints: HashMap<String, EndpointInfo>,
    all: HashMap<String, HashMap<String, Device>>,
    healthy: HashMap<String, HashSet<String>>,
    unhealthy: HashMap<String, HashSet<String>>,
    /// `allocatedDevices`: the IDs in use, by resource.
    allocated: HashMap<String, HashSet<String>>,
}

impl Devices {
    /// `markResourceUnhealthy`.
    fn mark_resource_unhealthy(&mut self, resource: &str) {
        let healthy = self
            .healthy
            .get_mut(resource)
            .map(std::mem::take)
            .unwrap_or_default();
        self.unhealthy
            .entry(resource.to_string())
            .or_default()
            .extend(healthy);
    }
}

struct State {
    devices: Mutex<Devices>,
    pod_devices: PodDevices,
    checkpoint: PathBuf,
    updates: mpsc::Sender<Vec<String>>,
    view: Mutex<KubeletView>,
}

impl RegistrationHandler for State {
    /// `CleanupPluginDirectory`: remove the sockets left in the directory.
    fn cleanup_plugin_directory(&self, dir: &Path) -> Result<(), String> {
        let entries = std::fs::read_dir(dir).map_err(|e| e.to_string())?;
        let mut errors = Vec::new();
        for entry in entries {
            let path = entry.map_err(|e| e.to_string())?.path();
            if path == self.checkpoint {
                continue;
            }
            let metadata = match std::fs::metadata(&path) {
                Ok(m) => m,
                Err(e) => {
                    tracing::error!(path = %path.display(), error = %e, "Failed to stat file");
                    continue;
                }
            };
            if !metadata.file_type().is_socket() {
                continue;
            }
            if let Err(e) = std::fs::remove_file(&path) {
                tracing::error!(path = %path.display(), error = %e, "Failed to remove file");
                errors.push(e.to_string());
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join(", "))
        }
    }
}

#[async_trait]
impl ClientHandler for State {
    /// `PluginConnected`.
    async fn plugin_connected(
        &self,
        resource: &str,
        plugin: Arc<dyn DevicePlugin>,
    ) -> Result<(), PluginError> {
        let failed =
            |e: String| PluginError::Handler(format!("failed to get device plugin options: {e}"));
        let mut api = plugin.api().ok_or_else(|| failed("not connected".into()))?;
        let options = api
            .get_device_plugin_options(Empty {})
            .await
            .map_err(|e| failed(e.to_string()))?
            .into_inner();
        let endpoint = Arc::new(EndpointImpl::new(plugin.as_ref()));
        self.devices
            .lock()
            .unwrap()
            .endpoints
            .insert(resource.to_string(), EndpointInfo { endpoint, options });
        tracing::debug!(resource, "Device plugin connected");
        Ok(())
    }

    /// `PluginDisconnected`: the devices stay, unhealthy, for the endpoint's
    /// grace period.
    fn plugin_disconnected(&self, resource: &str) {
        let mut devices = self.devices.lock().unwrap();
        let Some(endpoint) = devices.endpoints.get(resource).map(|e| e.endpoint.clone()) else {
            return;
        };
        devices.mark_resource_unhealthy(resource);
        tracing::debug!(resource, "Endpoint became unhealthy");
        endpoint.set_stop_time(Some(Instant::now()));
    }

    /// `PluginListAndWatchReceiver` / `genericDeviceUpdateCallback`.
    fn plugin_list_and_watch_receiver(&self, resource: &str, response: ListAndWatchResponse) {
        let report_health = kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::ResourceHealthStatus,
        );
        let mut pods_to_update = HashSet::new();
        {
            let mut devices = self.devices.lock().unwrap();
            let old = devices.all.remove(resource).unwrap_or_default();
            let (mut all, mut healthy, mut unhealthy) =
                (HashMap::new(), HashSet::new(), HashSet::new());
            for dev in response.devices {
                // A changed or reappeared device may be assigned to a pod.
                if report_health && old.get(&dev.id).is_none_or(|o| o.health != dev.health) {
                    let (pod, _) = self.pod_devices.get_pod_and_container_for_device(&dev.id);
                    if !pod.is_empty() {
                        pods_to_update.insert(pod);
                    }
                }
                if dev.health == HEALTHY {
                    healthy.insert(dev.id.clone());
                } else {
                    unhealthy.insert(dev.id.clone());
                }
                all.insert(dev.id.clone(), dev);
            }
            tracing::debug!(
                resource,
                total = all.len(),
                healthy = healthy.len(),
                "Processed device updates for resource"
            );
            devices.all.insert(resource.to_string(), all);
            devices.healthy.insert(resource.to_string(), healthy);
            devices.unhealthy.insert(resource.to_string(), unhealthy);
        }
        if !pods_to_update.is_empty()
            && self
                .updates
                .try_send(pods_to_update.into_iter().collect())
                .is_err()
        {
            tracing::error!("device update channel is full, discarding pods info");
        }
        // Failures are logged by `write_checkpoint`.
        let _ = self.write_checkpoint();
    }
}

/// `ManagerImpl`.
pub struct Manager {
    state: Arc<State>,
    server: Server,
    /// `devicesToReuse`, by pod UID. Held across `Allocate`.
    reusable: tokio::sync::Mutex<HashMap<String, HashMap<String, HashSet<String>>>>,
}

impl Manager {
    /// `newManagerImpl`. The receiver is `Updates()`: UIDs of pods whose
    /// device health changed.
    pub fn new(socket_path: &str) -> Result<(Self, mpsc::Receiver<Vec<String>>), ServerError> {
        let (updates, receiver) = mpsc::channel(UPDATE_CHANNEL_SIZE);
        let checkpoint = Path::new(socket_path)
            .parent()
            .unwrap_or(Path::new("/"))
            .join(CHECKPOINT_FILE);
        let state = Arc::new(State {
            devices: Mutex::default(),
            pod_devices: PodDevices::new(),
            checkpoint,
            updates,
            view: Mutex::default(),
        });
        let server = Server::new(socket_path, state.clone(), state.clone())?;
        let reusable = tokio::sync::Mutex::default();
        let manager = Self {
            state,
            server,
            reusable,
        };
        Ok((manager, receiver))
    }

    /// The registration server (`GetWatcherHandler`, `Start`, `Stop`).
    pub fn server(&self) -> &Server {
        &self.server
    }

    /// The allocation table.
    pub fn pod_devices(&self) -> &PodDevices {
        &self.state.pod_devices
    }

    /// The manager as the registration server's handler.
    pub fn client_handler(&self) -> Arc<dyn ClientHandler> {
        self.state.clone()
    }

    /// `GetCapacity`: capacity counts every device, allocatable the healthy
    /// ones. A resource whose endpoint stayed stopped past its grace period
    /// is dropped.
    pub fn get_capacity(&self) -> DeviceCapacity {
        let mut result = DeviceCapacity::default();
        let mut devices = self.state.devices.lock().unwrap();
        let mut removed = HashSet::new();
        let gone = |devices: &Devices, resource: &str| {
            devices
                .endpoints
                .get(resource)
                .is_none_or(|e| e.endpoint.stop_grace_period_expired())
        };
        for (resource, healthy) in &devices.healthy {
            if gone(&devices, resource) {
                removed.insert(resource.clone());
            } else {
                let count = healthy.len() as i64;
                result.capacity.insert(resource.clone(), count);
                result.allocatable.insert(resource.clone(), count);
            }
        }
        for (resource, unhealthy) in &devices.unhealthy {
            if gone(&devices, resource) {
                removed.insert(resource.clone());
            } else {
                *result.capacity.entry(resource.clone()).or_insert(0) += unhealthy.len() as i64;
            }
        }
        for resource in &removed {
            devices.endpoints.remove(resource);
            devices.healthy.remove(resource);
            devices.unhealthy.remove(resource);
        }
        drop(devices);
        if !removed.is_empty() {
            let _ = self.state.write_checkpoint();
        }
        result.removed = removed.into_iter().collect();
        result.removed.sort();
        result
    }

    /// `GetDevices`: the devices used by the container.
    pub fn get_devices(&self, pod_uid: &str, container_name: &str) -> ResourceDeviceInstances {
        self.state
            .pod_devices
            .get_container_devices(pod_uid, container_name)
    }

    /// `GetAllocatableDevices`: the healthy devices by resource and ID.
    pub fn allocatable_devices(&self) -> HashMap<String, HashMap<String, Device>> {
        let devices = self.state.devices.lock().unwrap();
        devices
            .all
            .iter()
            .filter_map(|(resource, all)| {
                let healthy = devices.healthy.get(resource)?;
                let kept = all
                    .iter()
                    .filter(|(id, _)| healthy.contains(*id))
                    .map(|(id, d)| (id.clone(), d.clone()))
                    .collect();
                Some((resource.clone(), kept))
            })
            .collect()
    }
}
