//! Port of `pkg/kubelet/cm/devicemanager/pod_devices.go`: the table of devices
//! allocated per pod UID -> container name -> resource name, plus its
//! conversion to and from checkpoint entries.

use super::checkpoint::{DevicesPerNuma, PodDevicesEntry};
use super::pluginapi::{ContainerAllocateResponse, Device, NumaNode, TopologyInfo};
use crate::cri_runtime::container_resources::DeviceRunContainerOptions;
use kubernetes_rs_cri::v1;
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::RwLock;

/// `nodeWithoutTopology` (`manager.go`): the NUMA key of a device whose
/// plugin reports no topology.
const NODE_WITHOUT_TOPOLOGY: i64 = -1;

/// `deviceAllocateInfo`.
#[derive(Debug, Clone)]
struct DeviceAllocateInfo {
    /// `deviceIds`: device ids allocated to this container for the resource.
    device_ids: DevicesPerNuma,
    /// `allocResp`: the cached rpc `AllocateResponse`.
    alloc_resp: Option<ContainerAllocateResponse>,
}

/// `resourceAllocateInfo`, keyed by resource name.
type ResourceAllocateInfo = HashMap<String, DeviceAllocateInfo>;
/// `containerDevices`, keyed by container name.
type ContainerDevices = HashMap<String, ResourceAllocateInfo>;

/// `ResourceDeviceInstances` (`types.go`): resource name -> device ID ->
/// plugin device data.
pub type ResourceDeviceInstances = BTreeMap<String, BTreeMap<String, Device>>;

/// `podDevices`: guarded by its own `RwLock`; keyed by pod UID.
#[derive(Debug, Default)]
pub struct PodDevices {
    devs: RwLock<HashMap<String, ContainerDevices>>,
}

impl PodDevices {
    /// `newPodDevices`.
    pub fn new() -> Self {
        Self::default()
    }

    /// `pods`: the UIDs of all tracked pods.
    pub fn pods(&self) -> HashSet<String> {
        self.devs.read().unwrap().keys().cloned().collect()
    }

    /// `size`.
    pub fn size(&self) -> usize {
        self.devs.read().unwrap().len()
    }

    /// `hasPod`.
    pub fn has_pod(&self, pod_uid: &str) -> bool {
        self.devs.read().unwrap().contains_key(pod_uid)
    }

    /// `insert`: records (replacing) the allocation for the triple.
    pub fn insert(
        &self,
        pod_uid: &str,
        cont_name: &str,
        resource: &str,
        devices: DevicesPerNuma,
        resp: Option<ContainerAllocateResponse>,
    ) {
        let mut devs = self.devs.write().unwrap();
        devs.entry(pod_uid.to_string())
            .or_default()
            .entry(cont_name.to_string())
            .or_default()
            .insert(
                resource.to_string(),
                DeviceAllocateInfo {
                    device_ids: devices,
                    alloc_resp: resp,
                },
            );
    }

    /// `delete`: drops all state for the given pods.
    pub fn delete(&self, pods: &[String]) {
        let mut devs = self.devs.write().unwrap();
        for uid in pods {
            devs.remove(uid);
        }
    }

    /// `podDevices`: device ids allocated to the pod for the resource (empty
    /// when there is no cached state).
    pub fn pod_devices(&self, pod_uid: &str, resource: &str) -> HashSet<String> {
        let devs = self.devs.read().unwrap();
        let mut ret = HashSet::new();
        if let Some(containers) = devs.get(pod_uid) {
            for resources in containers.values() {
                if let Some(info) = resources.get(resource) {
                    ret.extend(info.device_ids.devices());
                }
            }
        }
        ret
    }

    /// `containerDevices`: device ids allocated to the container for the
    /// resource; `None` (Go `nil`) when there is no cached state for the
    /// `<podUID, contName, resource>` triple.
    pub fn container_devices(
        &self,
        pod_uid: &str,
        cont_name: &str,
        resource: &str,
    ) -> Option<HashSet<String>> {
        let devs = self.devs.read().unwrap();
        devs.get(pod_uid)?
            .get(cont_name)?
            .get(resource)
            .map(|d| d.device_ids.devices())
    }

    /// `getContainerDevices`: the container's devices with the NUMA nodes
    /// they were allocated on. Only the ID's topology is meaningful.
    pub fn get_container_devices(&self, pod_uid: &str, cont_name: &str) -> ResourceDeviceInstances {
        let devs = self.devs.read().unwrap();
        let mut ret = ResourceDeviceInstances::new();
        let Some(resources) = devs.get(pod_uid).and_then(|c| c.get(cont_name)) else {
            return ret;
        };
        for (resource, info) in resources {
            let Some(numa_nodes) = info.device_ids.0.as_ref().filter(|m| !m.is_empty()) else {
                continue;
            };
            let mut instances: BTreeMap<String, Device> = BTreeMap::new();
            for (&numa, ids) in numa_nodes {
                for id in ids.iter().flatten() {
                    let topology = (numa != NODE_WITHOUT_TOPOLOGY).then(|| {
                        let mut nodes = vec![NumaNode { id: numa }];
                        if let Some(seen) = instances.get(id).and_then(|d| d.topology.as_ref()) {
                            nodes.extend(seen.nodes.iter().cloned());
                        }
                        TopologyInfo { nodes }
                    });
                    // ID and Health are not relevant here.
                    instances.insert(
                        id.clone(),
                        Device {
                            topology,
                            ..Default::default()
                        },
                    );
                }
            }
            ret.insert(resource.clone(), instances);
        }
        ret
    }

    /// `addContainerAllocatedResources`: unions the container's devices into
    /// `allocated_resources`.
    pub fn add_container_allocated_resources(
        &self,
        pod_uid: &str,
        cont_name: &str,
        allocated_resources: &mut HashMap<String, HashSet<String>>,
    ) {
        let devs = self.devs.read().unwrap();
        let Some(resources) = devs.get(pod_uid).and_then(|c| c.get(cont_name)) else {
            return;
        };
        for (resource, devices) in resources {
            allocated_resources
                .entry(resource.clone())
                .or_default()
                .extend(devices.device_ids.devices());
        }
    }

    /// `removeContainerAllocatedResources`: removes the container's devices
    /// from `allocated_resources`. As upstream, a missing resource key stays
    /// missing in Go terms but is created empty here (a nil set is empty).
    pub fn remove_container_allocated_resources(
        &self,
        pod_uid: &str,
        cont_name: &str,
        allocated_resources: &mut HashMap<String, HashSet<String>>,
    ) {
        let devs = self.devs.read().unwrap();
        let Some(resources) = devs.get(pod_uid).and_then(|c| c.get(cont_name)) else {
            return;
        };
        for (resource, devices) in resources {
            let set = allocated_resources.entry(resource.clone()).or_default();
            for d in devices.device_ids.devices() {
                set.remove(&d);
            }
        }
    }

    /// `deviceRunContainerOptions`: what the cached `Allocate` responses add
    /// to the container, the first resource winning a conflict. Resources are
    /// taken by name (upstream ranges over a map).
    pub fn device_run_container_options(
        &self,
        pod_uid: &str,
        cont_name: &str,
    ) -> Option<DeviceRunContainerOptions> {
        let devs = self.devs.read().unwrap();
        let resources: BTreeMap<_, _> = devs.get(pod_uid)?.get(cont_name)?.iter().collect();
        let mut opts = DeviceRunContainerOptions::default();
        let mut devices = BTreeSet::new();
        let mut mounts = BTreeSet::new();
        let mut envs = BTreeSet::new();
        let mut annotations = BTreeSet::new();
        let mut cdi_devices = BTreeSet::new();
        for info in resources.values() {
            let Some(resp) = &info.alloc_resp else {
                continue;
            };
            for (key, value) in resp.envs.iter().collect::<BTreeMap<_, _>>() {
                if envs.insert(key.clone()) {
                    opts.envs.push(v1::KeyValue {
                        key: key.clone(),
                        value: value.clone().into_bytes(),
                    });
                }
            }
            for dev in &resp.devices {
                if devices.insert(dev.container_path.clone()) {
                    opts.devices.push(v1::Device {
                        container_path: dev.container_path.clone(),
                        host_path: dev.host_path.clone(),
                        permissions: dev.permissions.clone(),
                    });
                }
            }
            for mount in &resp.mounts {
                if mounts.insert(mount.container_path.clone()) {
                    opts.mounts.push(v1::Mount {
                        container_path: mount.container_path.clone(),
                        host_path: mount.host_path.clone(),
                        readonly: mount.read_only,
                        ..Default::default()
                    });
                }
            }
            for (key, value) in resp.annotations.iter().collect::<BTreeMap<_, _>>() {
                if annotations.insert(key.clone()) {
                    opts.annotations.push((key.clone(), value.clone()));
                }
            }
            // `getCDIDeviceInfo`.
            for dev in &resp.cdi_devices {
                if cdi_devices.insert(dev.name.clone()) {
                    opts.cdi_devices.push(v1::CdiDevice {
                        name: dev.name.clone(),
                    });
                }
            }
        }
        Some(opts)
    }

    /// `devices`: all devices allocated to tracked pods, keyed by resource
    /// name. A resource whose every entry lacks a cached response maps to an
    /// empty set, as upstream.
    pub fn devices(&self) -> HashMap<String, HashSet<String>> {
        let devs = self.devs.read().unwrap();
        let mut ret: HashMap<String, HashSet<String>> = HashMap::new();
        for containers in devs.values() {
            for resources in containers.values() {
                for (resource, devices) in resources {
                    let set = ret.entry(resource.clone()).or_default();
                    if devices.alloc_resp.is_some() {
                        set.extend(devices.device_ids.devices());
                    }
                }
            }
        }
        ret
    }

    /// `getPodAndContainerForDevice`: the owner of a device, or empty strings.
    pub fn get_pod_and_container_for_device(&self, device_id: &str) -> (String, String) {
        let devs = self.devs.read().unwrap();
        for (pod_uid, containers) in devs.iter() {
            for (container_name, resources) in containers {
                for info in resources.values() {
                    if info.device_ids.devices().contains(device_id) {
                        return (pod_uid.clone(), container_name.clone());
                    }
                }
            }
        }
        (String::new(), String::new())
    }

    /// `toCheckpointData`: entries without a cached response are skipped
    /// (upstream logs an error). Order is unspecified, as with Go map
    /// iteration. Marshalling a prost message cannot fail.
    ///
    /// Upstream declares `var data []checkpoint.PodDevicesEntry` (pod_devices.go
    /// `toCheckpointData`), so no entries yields a nil slice: `None`.
    pub fn to_checkpoint_data(&self) -> Option<Vec<PodDevicesEntry>> {
        let devs = self.devs.read().unwrap();
        let mut data: Option<Vec<PodDevicesEntry>> = None;
        for (pod_uid, containers) in devs.iter() {
            for (con_name, resources) in containers {
                for (resource, devices) in resources {
                    let Some(resp) = &devices.alloc_resp else {
                        tracing::error!(
                            pod_uid = %pod_uid, container_name = %con_name, resource_name = %resource,
                            "Can't marshal allocResp, allocation response is missing"
                        );
                        continue;
                    };
                    data.get_or_insert_with(Vec::new).push(PodDevicesEntry {
                        pod_uid: pod_uid.clone(),
                        container_name: con_name.clone(),
                        resource_name: resource.clone(),
                        device_ids: devices.device_ids.clone(),
                        alloc_resp: Some(resp.encode_to_vec()),
                    });
                }
            }
        }
        data
    }

    /// `fromCheckpointData`: entries whose response fails to decode are
    /// skipped (upstream logs an error).
    pub fn from_checkpoint_data(&self, data: Vec<PodDevicesEntry>) {
        for entry in data {
            tracing::debug!(
                pod_uid = %entry.pod_uid, container_name = %entry.container_name,
                resource_name = %entry.resource_name, "Get checkpoint entry"
            );
            let resp = match ContainerAllocateResponse::decode(
                entry.alloc_resp.as_deref().unwrap_or_default(),
            ) {
                Ok(r) => r,
                Err(err) => {
                    tracing::error!(
                        %err, pod_uid = %entry.pod_uid, container_name = %entry.container_name,
                        resource_name = %entry.resource_name, "Can't unmarshal allocResp"
                    );
                    continue;
                }
            };
            self.insert(
                &entry.pod_uid,
                &entry.container_name,
                &entry.resource_name,
                entry.device_ids,
                Some(resp),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::devicemanager::pluginapi::Mount;

    fn resp() -> ContainerAllocateResponse {
        // newContainerAllocateResponse(withMounts(...)) from the Go test helpers.
        ContainerAllocateResponse {
            mounts: vec![Mount {
                container_path: "/usr/r1lib1".into(),
                host_path: "/home/r1lib1".into(),
                read_only: false,
            }],
            ..Default::default()
        }
    }

    fn set(items: &[&str]) -> HashSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    fn numa() -> DevicesPerNuma {
        DevicesPerNuma::from([(0, vec!["dev1".into()]), (1, vec!["dev1".into()])])
    }

    // TestGetContainerDevices
    #[test]
    fn get_container_devices() {
        let pd = PodDevices::new();
        pd.insert(
            "pod1",
            "con1",
            "domain1.com/resource1",
            numa(),
            Some(resp()),
        );
        pd.insert(
            "pod1",
            "con1",
            "domain1.com/resource2",
            DevicesPerNuma::from([(-1, vec!["dev2".into()])]),
            Some(resp()),
        );

        let got = pd.get_container_devices("pod1", "con1");
        let nodes: Vec<i64> = got["domain1.com/resource1"]["dev1"]
            .topology
            .as_ref()
            .unwrap()
            .nodes
            .iter()
            .map(|n| n.id)
            .collect();
        // One entry per NUMA node the device was allocated on.
        assert_eq!(nodes.len(), 2);
        assert!(nodes.contains(&0) && nodes.contains(&1));
        // `nodeWithoutTopology`.
        assert!(got["domain1.com/resource2"]["dev2"].topology.is_none());
        assert!(pd.get_container_devices("pod1", "other").is_empty());
        assert!(pd.get_container_devices("other", "con1").is_empty());
    }

    // TestGetPodAndContainerForDevice
    #[test]
    fn get_pod_and_container_for_device() {
        let pd = PodDevices::new();
        pd.insert(
            "pod1",
            "con1",
            "domain1.com/resource1",
            numa(),
            Some(resp()),
        );

        let (pod, _) = pd.get_pod_and_container_for_device("dev2");
        assert_eq!(pod, "");
        let (pod, cont) = pd.get_pod_and_container_for_device("dev1");
        assert_eq!((pod.as_str(), cont.as_str()), ("pod1", "con1"));
    }

    #[test]
    fn insert_lookup_and_delete() {
        let pd = PodDevices::new();
        assert_eq!(pd.size(), 0);
        pd.insert(
            "p",
            "c1",
            "r",
            DevicesPerNuma::from([(0, vec!["a".into()])]),
            Some(resp()),
        );
        pd.insert(
            "p",
            "c2",
            "r",
            DevicesPerNuma::from([(0, vec!["b".into()])]),
            Some(resp()),
        );
        pd.insert(
            "q",
            "c1",
            "r",
            DevicesPerNuma::from([(0, vec!["c".into()])]),
            Some(resp()),
        );

        assert_eq!(pd.size(), 2);
        assert!(pd.has_pod("p"));
        assert_eq!(pd.pods(), set(&["p", "q"]));
        assert_eq!(pd.pod_devices("p", "r"), set(&["a", "b"]));
        assert_eq!(pd.pod_devices("p", "other"), set(&[]));
        assert_eq!(pd.container_devices("p", "c1", "r"), Some(set(&["a"])));
        assert_eq!(pd.container_devices("p", "c3", "r"), None);
        assert_eq!(pd.container_devices("nope", "c1", "r"), None);

        pd.delete(&["p".to_string(), "missing".to_string()]);
        assert!(!pd.has_pod("p"));
        assert_eq!(pd.size(), 1);
    }

    #[test]
    fn container_allocated_resources_add_and_remove() {
        let pd = PodDevices::new();
        pd.insert(
            "p",
            "c",
            "r",
            DevicesPerNuma::from([(0, vec!["a".into(), "b".into()])]),
            Some(resp()),
        );

        let mut allocated = HashMap::from([("r".to_string(), set(&["z"]))]);
        pd.add_container_allocated_resources("p", "c", &mut allocated);
        assert_eq!(allocated["r"], set(&["z", "a", "b"]));
        pd.remove_container_allocated_resources("p", "c", &mut allocated);
        assert_eq!(allocated["r"], set(&["z"]));

        // Unknown container is a no-op.
        pd.add_container_allocated_resources("p", "x", &mut allocated);
        assert_eq!(allocated.len(), 1);
    }

    #[test]
    fn devices_skips_entries_without_response() {
        let pd = PodDevices::new();
        pd.insert(
            "p",
            "c",
            "with",
            DevicesPerNuma::from([(0, vec!["a".into()])]),
            Some(resp()),
        );
        pd.insert(
            "p",
            "c",
            "without",
            DevicesPerNuma::from([(0, vec!["b".into()])]),
            None,
        );
        let d = pd.devices();
        assert_eq!(d["with"], set(&["a"]));
        assert_eq!(d["without"], set(&[]));
    }

    // `var data []checkpoint.PodDevicesEntry`: nothing to checkpoint is nil.
    #[test]
    fn to_checkpoint_data_is_nil_when_no_entries() {
        let pd = PodDevices::new();
        assert_eq!(pd.to_checkpoint_data(), None);
        pd.insert("p", "c", "missing", numa(), None);
        assert_eq!(pd.to_checkpoint_data(), None);
    }

    #[test]
    fn checkpoint_round_trip_skips_missing_and_corrupt() {
        let pd = PodDevices::new();
        pd.insert("p", "c", "r", numa(), Some(resp()));
        pd.insert("p", "c", "missing", numa(), None);

        let data = pd.to_checkpoint_data().unwrap();
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].resource_name, "r");

        let mut with_bad = data.clone();
        with_bad.push(PodDevicesEntry {
            pod_uid: "bad".into(),
            container_name: "c".into(),
            resource_name: "r".into(),
            device_ids: numa(),
            // field 1, length-delimited, truncated payload
            alloc_resp: Some(vec![0x0a, 0x05, 0x01]),
        });

        let restored = PodDevices::new();
        restored.from_checkpoint_data(with_bad);
        assert!(!restored.has_pod("bad"));
        assert_eq!(
            restored.container_devices("p", "c", "r"),
            Some(set(&["dev1"]))
        );
        assert_eq!(restored.to_checkpoint_data(), Some(data));
    }
}
