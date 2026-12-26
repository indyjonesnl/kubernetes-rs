//! Where the kubelet calls its device manager: `containerManager.Start`
//! (`pkg/kubelet/cm/container_manager_linux.go:640-710`), the allocate
//! admit handler (`topologymanager/scope.go:143-163`), `UpdatePluginResources`
//! and the device half of `nodestatus.MachineInfo` (`setters.go:202-320`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use kubernetes_rs_common::quota::is_extended_resource_name;
use kubernetes_rs_common::resources::{Node, NodeStatus, Pod};
use kubernetes_rs_storage::Storage;

use super::Kubelet;
use crate::devicemanager::manager::{DeviceCapacity, InitialContainer, KubeletView, Manager};
use crate::devicemanager::pluginapi::Device;
use crate::nodeshutdown::wiring::is_pod_known_terminated;
use crate::podresources::api::{self, ContainerDevices};
use crate::podresources::{DevicesProvider, KubeletPodsProvider, PodsProvider};

/// `ErrorReasonUnexpected` (`cm/admission/errors.go`).
pub const UNEXPECTED_ADMISSION_ERROR: &str = "UnexpectedAdmissionError";
/// `pluginapi.KubeletSocket` (`deviceplugin/v1beta1/constants.go`), whatever
/// `--root-dir` is.
const DEVICE_PLUGIN_KUBELET_SOCKET: &str = "/var/lib/kubelet/device-plugins/kubelet.sock";

/// `containerDevicesFromResourceDeviceInstances` (`cm/container_manager.go`):
/// one entry per device and NUMA node; a device without topology is listed
/// once, without it.
fn container_devices<D>(resources: impl IntoIterator<Item = (String, D)>) -> Vec<ContainerDevices>
where
    D: IntoIterator<Item = (String, Device)>,
{
    let mut ret = Vec::new();
    for (resource_name, devices) in resources {
        // Go ranges over maps; sorted here so that the order is stable.
        for (id, device) in devices.into_iter().collect::<BTreeMap<_, _>>() {
            let entry = |topology| ContainerDevices {
                resource_name: resource_name.clone(),
                device_ids: vec![id.clone()],
                topology,
            };
            match device.topology {
                None => ret.push(entry(None)),
                Some(topology) => ret.extend(topology.nodes.iter().map(|node| {
                    entry(Some(api::TopologyInfo {
                        nodes: vec![api::NumaNode { id: node.id }],
                    }))
                })),
            }
        }
    }
    ret
}

/// `containerManagerImpl`'s device half of `podresources.DevicesProvider`
/// (`container_manager_linux.go` `GetDevices`, `GetAllocatableDevices`,
/// `UpdateAllocatedDevices`).
impl DevicesProvider for Manager {
    fn update_allocated_devices(&self) {
        Manager::update_allocated_devices(self);
    }

    fn get_devices(&self, pod_uid: &str, container_name: &str) -> Vec<ContainerDevices> {
        container_devices(Manager::get_devices(self, pod_uid, container_name))
    }

    fn get_allocatable_devices(&self) -> Vec<ContainerDevices> {
        let sorted: BTreeMap<_, _> = self.allocatable_devices().into_iter().collect();
        container_devices(sorted)
    }
}

/// The device manager and the pod UIDs the last admission took as active.
pub(super) struct Devices {
    pub(super) manager: Arc<Manager>,
    active: Arc<Mutex<HashSet<String>>>,
}

impl Kubelet {
    /// Hand the kubelet its device manager, before [`Self::run`].
    pub fn set_device_manager(&self, manager: Arc<Manager>) {
        let _ = self.runtime.container_resources.set(manager.clone());
        let _ = self.devices.set(Devices {
            manager,
            active: Arc::default(),
        });
    }

    /// `devicemanager.NewManagerImpl` (`container_manager_linux.go:301`) on
    /// `pluginapi.KubeletSocket`, handed to this kubelet.
    pub(crate) fn create_device_manager(&self) -> anyhow::Result<Arc<Manager>> {
        let (manager, mut updates) = Manager::new(DEVICE_PLUGIN_KUBELET_SOCKET)
            .map_err(|e| anyhow::anyhow!("create device manager: {e}"))?;
        // Health changes only carry `UpdateAllocatedResourcesStatus`, which is
        // not ported; the channel is drained so that it does not fill.
        tokio::spawn(async move { while updates.recv().await.is_some() {} });
        let manager = Arc::new(manager);
        self.set_device_manager(manager.clone());
        Ok(manager)
    }

    /// `containerManager.Start`'s device half, once the runtime is up: the
    /// checkpoint is read and the registration socket served.
    pub async fn start_device_manager(&self) -> anyhow::Result<()> {
        let Some(devices) = self.devices.get() else {
            return Ok(());
        };
        // `buildContainerMapAndRunningSetFromRuntime` (kubelet.go).
        let containers = self
            .runtime
            .cri_client()
            .list_containers(None)
            .await
            .map_err(|e| anyhow::anyhow!("list containers for the device manager: {e}"))?;
        let mut initial_containers = Vec::new();
        let mut initial_running = HashSet::new();
        for c in containers {
            if c.state == kubernetes_rs_cri::v1::ContainerState::ContainerRunning as i32 {
                initial_running.insert(c.id.clone());
            }
            let label = |key| c.labels.get(key).cloned().unwrap_or_default();
            initial_containers.push(InitialContainer {
                pod_uid: label(crate::labels::POD_UID_LABEL),
                name: label(crate::labels::CONTAINER_NAME_LABEL),
                id: c.id,
            });
        }
        let synced = self.pods_synced.clone();
        let view = KubeletView {
            active_pods: self.device_active_pods(devices),
            sources_ready: Arc::new(move || synced.load(Ordering::SeqCst)),
            initial_containers,
            initial_running,
        };
        devices
            .manager
            .start(view)
            .await
            .map_err(|e| anyhow::anyhow!("start device manager: {e}"))
    }

    /// `ActivePodsFunc` (`kl.GetActivePods`), read at every call: the pod
    /// manager's pods, plus those of the last admission, which the pod
    /// manager may not hold yet.
    fn device_active_pods(
        &self,
        devices: &Devices,
    ) -> Arc<dyn Fn() -> HashSet<String> + Send + Sync> {
        let admitted = devices.active.clone();
        let pod_states = self.pod_states.clone();
        let rejected = self.rejected_pods.clone();
        let pods = KubeletPodsProvider {
            pod_manager: self.pod_cache.clone(),
            node_name: self.node_name.clone(),
            pod_states: self.pod_states.clone(),
        };
        Arc::new(move || {
            let mut active = admitted.lock().unwrap().clone();
            active.extend(
                pods.get_active_pods()
                    .iter()
                    .map(|p| p.metadata.uid.clone()),
            );
            let rejected = rejected.lock().unwrap();
            active.retain(|uid| {
                !rejected.contains(uid) && !is_pod_known_terminated(&pod_states, uid)
            });
            active
        })
    }

    /// A pod that left the node no longer counts as admitted.
    pub(super) fn forget_device_pod(&self, pod_uid: &str) {
        if let Some(devices) = self.devices.get() {
            devices.active.lock().unwrap().remove(pod_uid);
        }
    }

    /// `admitPolicyNone`: allocate the devices of every container, init
    /// containers first. The error is the `UnexpectedAdmissionError` message.
    pub(super) async fn allocate_devices(&self, pod: &Pod) -> Result<(), String> {
        let Some(devices) = self.devices.get() else {
            return Ok(());
        };
        // `GetActivePods`: every pod of the node that is not terminal or
        // rejected, terminating ones included.
        let mut active: HashSet<String> = self
            .node_pods_for_devices()
            .await
            .into_iter()
            .map(|p| p.metadata.uid)
            .collect();
        active.extend(
            self.static_pods
                .lock()
                .unwrap()
                .values()
                .map(|p| p.metadata.uid.clone()),
        );
        {
            let rejected = self.rejected_pods.lock().unwrap();
            active.retain(|uid| !rejected.contains(uid));
        }
        active.insert(pod.metadata.uid.clone());
        *devices.active.lock().unwrap() = active;

        let Some(spec) = &pod.spec else {
            return Ok(());
        };
        for container in spec
            .init_containers
            .iter()
            .flatten()
            .chain(&spec.containers)
        {
            devices
                .manager
                .allocate(pod, container)
                .await
                .map_err(|e| format!("Allocate failed due to {e}, which is unexpected"))?;
        }
        Ok(())
    }

    async fn node_pods_for_devices(&self) -> Vec<Pod> {
        let mut pods: Vec<Pod> = self
            .storage
            .list(&kubernetes_rs_storage::build_prefix("pods", None))
            .await
            .unwrap_or_default();
        pods.retain(|p| {
            p.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(self.node_name.as_str())
                && !super::phase_is_terminal(p.status.as_ref().and_then(|s| s.phase.as_ref()))
        });
        pods
    }

    /// The predicate handler's `pluginResourceUpdateFunc` (`predicate.go`).
    pub(super) fn update_plugin_resources(&self, node: &mut Node, pod_uid: &str) {
        if let Some(devices) = self.devices.get() {
            devices.manager.update_plugin_resources(node, pod_uid);
        }
    }

    /// `reconcileExtendedResource` (`kubelet_node_status.go:198-211`): a
    /// recreated node advertises no devices until their plugins return.
    pub(super) fn reconcile_extended_resources(&self, node: &mut Node) -> bool {
        let reset = self
            .devices
            .get()
            .is_some_and(|d| d.manager.should_reset_extended_resource_capacity());
        let Some(status) = node.status.as_mut().filter(|_| reset) else {
            return false;
        };
        let names: Vec<String> = status
            .capacity
            .iter()
            .flatten()
            .map(|(name, _)| name.clone())
            .filter(|name| is_extended_resource_name(name))
            .collect();
        for name in &names {
            for list in [&mut status.capacity, &mut status.allocatable] {
                list.get_or_insert_with(HashMap::new)
                    .insert(name.clone(), "0".to_string());
            }
        }
        !names.is_empty()
    }

    /// `devicePluginResourceCapacityFunc` with its capacity half applied. A
    /// removed resource stays, at zero.
    pub(super) fn set_device_capacity(&self, status: &mut NodeStatus) -> DeviceCapacity {
        let Some(devices) = self.devices.get() else {
            return DeviceCapacity::default();
        };
        let found = devices.manager.get_capacity();
        let capacity = status.capacity.get_or_insert_with(HashMap::new);
        for (name, count) in &found.capacity {
            capacity.insert(name.clone(), count.to_string());
        }
        for name in &found.removed {
            capacity.insert(name.clone(), "0".to_string());
        }
        found
    }

    /// The allocatable half: healthy devices only, after allocatable has been
    /// copied from capacity.
    pub(super) fn set_device_allocatable(status: &mut NodeStatus, found: &DeviceCapacity) {
        let allocatable = status.allocatable.get_or_insert_with(HashMap::new);
        for (name, count) in &found.allocatable {
            allocatable.insert(name.clone(), count.to_string());
        }
    }
}
