//! `TestPodContainerDeviceAllocation`, `TestPodContainerDeviceToAllocate`,
//! `TestInitContainerDeviceAllocation`,
//! `TestRestartableInitContainerDeviceAllocation` and `TestCheckpoint`
//! (`pkg/kubelet/cm/devicemanager/manager_test.go`).

use std::sync::Mutex;
use std::time::Instant;

use async_trait::async_trait;
use serde_json::json;

use super::super::super::endpoint::EndpointError;
use super::super::super::pluginapi::{
    AllocateResponse, ContainerAllocateResponse, ContainerPreferredAllocationResponse, Device,
    ListAndWatchResponse, PreStartContainerResponse, PreferredAllocationResponse, HEALTHY,
};
use super::*;

const R1: &str = "domain1.com/resource1";
const R2: &str = "domain2.com/resource2";

#[derive(Default)]
struct FakeEndpoint {
    fail: bool,
    preferred: Vec<String>,
    requests: Mutex<Vec<Vec<String>>>,
}

#[async_trait]
impl Endpoint for FakeEndpoint {
    async fn get_preferred_allocation(
        &self,
        _: &[String],
        _: &[String],
        _: i32,
    ) -> Result<PreferredAllocationResponse, EndpointError> {
        Ok(PreferredAllocationResponse {
            container_responses: vec![ContainerPreferredAllocationResponse {
                device_i_ds: self.preferred.clone(),
            }],
        })
    }

    async fn allocate(&self, devs: &[String]) -> Result<AllocateResponse, EndpointError> {
        self.requests.lock().unwrap().push(devs.to_vec());
        if self.fail {
            return Err(EndpointError::Stopped(R1.into()));
        }
        Ok(AllocateResponse {
            container_responses: vec![ContainerAllocateResponse::default()],
        })
    }

    async fn pre_start_container(
        &self,
        _: &[String],
    ) -> Result<PreStartContainerResponse, EndpointError> {
        Ok(PreStartContainerResponse::default())
    }

    fn set_stop_time(&self, _: Option<Instant>) {}
    fn is_stopped(&self) -> bool {
        false
    }
    fn stop_grace_period_expired(&self) -> bool {
        false
    }
}

fn manager(dir: &std::path::Path) -> Manager {
    let socket = dir.join("kubelet.sock");
    Manager::new(socket.to_str().unwrap()).unwrap().0
}

fn register(m: &Manager, resource: &str, ids: &[&str], endpoint: Arc<FakeEndpoint>) {
    let preferred = !endpoint.preferred.is_empty();
    let mut devices = m.state.devices.lock().unwrap();
    devices.endpoints.insert(
        resource.into(),
        EndpointInfo {
            endpoint,
            options: DevicePluginOptions {
                get_preferred_allocation_available: preferred,
                ..Default::default()
            },
        },
    );
    devices.healthy.insert(resource.into(), set(ids));
    devices.all.insert(
        resource.into(),
        ids.iter()
            .map(|id| {
                let device = Device {
                    id: id.to_string(),
                    health: HEALTHY.into(),
                    ..Default::default()
                };
                (id.to_string(), device)
            })
            .collect(),
    );
}

fn set(ids: &[&str]) -> HashSet<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

fn container(name: &str, limits: &[(&str, &str)]) -> serde_json::Value {
    let limits: HashMap<_, _> = limits.iter().copied().collect();
    json!({"name": name, "image": "i", "resources": {"limits": limits}})
}

fn pod(uid: &str, init: Vec<serde_json::Value>, containers: Vec<serde_json::Value>) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": uid, "uid": uid},
        "spec": {"initContainers": init, "containers": containers},
    }))
    .unwrap()
}

fn activate(m: &Manager, uids: &[&str]) {
    let active = set(uids);
    m.state.view.lock().unwrap().active_pods = Arc::new(move || active.clone());
}

async fn allocate(m: &Manager, pod: &Pod, index: usize) -> Result<(), String> {
    let spec = pod.spec.as_ref().unwrap();
    let all: Vec<&Container> = spec
        .init_containers
        .iter()
        .flatten()
        .chain(&spec.containers)
        .collect();
    m.allocate(pod, all[index]).await
}

fn in_use(m: &Manager, resource: &str) -> usize {
    let devices = m.state.devices.lock().unwrap();
    devices.allocated.get(resource).map_or(0, HashSet::len)
}

#[tokio::test]
async fn allocates_until_the_devices_run_out() {
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path());
    register(&m, R1, &["dev1", "dev2"], Arc::default());
    register(&m, R2, &["dev3", "dev4"], Arc::default());
    activate(&m, &["p1", "p2", "p3"]);

    let first = pod(
        "p1",
        vec![],
        vec![container("c", &[(R1, "2"), ("cpu", "2"), (R2, "1")])],
    );
    allocate(&m, &first, 0).await.unwrap();
    assert_eq!((in_use(&m, R1), in_use(&m, R2)), (2, 1));
    assert!(dir.path().join("kubelet_internal_checkpoint").exists());

    let second = pod("p2", vec![], vec![container("c", &[(R1, "1")])]);
    assert_eq!(
        allocate(&m, &second, 0).await.unwrap_err(),
        "requested number of devices unavailable for domain1.com/resource1. Requested: 1, Available: 0"
    );

    let third = pod("p3", vec![], vec![container("c", &[(R2, "1")])]);
    allocate(&m, &third, 0).await.unwrap();
    assert_eq!((in_use(&m, R1), in_use(&m, R2)), (2, 2));
}

#[tokio::test]
async fn rejects_devices_that_cannot_be_had() {
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path());
    m.state.pod_devices.insert(
        "pod3",
        "c",
        R2,
        DevicesPerNuma::from([(-1, vec!["dev5".into()])]),
        Some(ContainerAllocateResponse::default()),
    );
    register(&m, R1, &[], Arc::default());
    let none = HashSet::new();

    let got = m.state.devices_to_allocate("pod1", "c", R1, 2, &none).await;
    assert_eq!(
        got.unwrap_err(),
        "no healthy devices present; cannot allocate unhealthy devices domain1.com/resource1"
    );
    let got = m.state.devices_to_allocate("pod2", "c", R2, 1, &none).await;
    assert_eq!(
        got.unwrap_err(),
        "cannot allocate unregistered device domain2.com/resource2"
    );
    register(&m, R2, &["dev7", "dev8"], Arc::default());
    let got = m.state.devices_to_allocate("pod3", "c", R2, 1, &none).await;
    assert_eq!(
        got.unwrap_err(),
        "previously allocated devices are no longer healthy; cannot allocate unhealthy devices domain2.com/resource2"
    );
    let got = m.state.devices_to_allocate("pod3", "c", R2, 2, &none).await;
    assert_eq!(
        got.unwrap_err(),
        "pod \"pod3\" container \"c\" changed request for resource \"domain2.com/resource2\" from 1 to 2"
    );
}

/// The devices of an init container go to the containers after it, unless the
/// init container keeps running.
#[tokio::test]
async fn init_container_devices_are_reused() {
    for (restart, want) in [(None, 2), (Some("Always"), 4)] {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path());
        register(&m, R1, &["a", "b", "c", "d"], Arc::default());
        activate(&m, &["p"]);
        let mut init = container("init", &[(R1, "2")]);
        if let Some(policy) = restart {
            init["restartPolicy"] = json!(policy);
        }
        let p = pod("p", vec![init], vec![container("c", &[(R1, "2")])]);
        allocate(&m, &p, 0).await.unwrap();
        allocate(&m, &p, 1).await.unwrap();
        assert_eq!(in_use(&m, R1), want, "{restart:?}");
    }
}

#[tokio::test]
async fn the_plugin_preference_is_honoured() {
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path());
    let endpoint = Arc::new(FakeEndpoint {
        preferred: vec!["c".into()],
        ..Default::default()
    });
    register(&m, R1, &["a", "b", "c", "d"], endpoint.clone());
    activate(&m, &["p"]);
    let p = pod("p", vec![], vec![container("c", &[(R1, "1")])]);
    allocate(&m, &p, 0).await.unwrap();
    assert_eq!(*endpoint.requests.lock().unwrap(), [vec!["c".to_string()]]);
    // A restarted container keeps its devices without a new call.
    allocate(&m, &p, 0).await.unwrap();
    assert_eq!(endpoint.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_failed_plugin_call_frees_the_devices() {
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path());
    let endpoint = Arc::new(FakeEndpoint {
        fail: true,
        ..Default::default()
    });
    register(&m, R1, &["a"], endpoint);
    activate(&m, &["p"]);
    let p = pod("p", vec![], vec![container("c", &[(R1, "1")])]);
    assert!(allocate(&m, &p, 0).await.is_err());
    assert_eq!(in_use(&m, R1), 0);
}

#[tokio::test]
async fn devices_of_gone_pods_are_freed() {
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path());
    register(&m, R1, &["a"], Arc::default());
    activate(&m, &["p1"]);
    let p1 = pod("p1", vec![], vec![container("c", &[(R1, "1")])]);
    allocate(&m, &p1, 0).await.unwrap();

    activate(&m, &["p2"]);
    let p2 = pod("p2", vec![], vec![container("c", &[(R1, "1")])]);
    allocate(&m, &p2, 0).await.unwrap();
    assert!(!m.pod_devices().has_pod("p1"));
    assert_eq!(in_use(&m, R1), 1);
}

#[tokio::test]
async fn the_checkpoint_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let before = manager(dir.path());
    register(&before, R1, &["a", "b"], Arc::default());
    activate(&before, &["p"]);
    let p = pod("p", vec![], vec![container("c", &[(R1, "1")])]);
    allocate(&before, &p, 0).await.unwrap();

    let after = manager(dir.path());
    after.state.read_checkpoint().unwrap();
    assert_eq!(
        after.pod_devices().devices(),
        before.pod_devices().devices()
    );
    assert_eq!(in_use(&after, R1), 1);
    // The resource is listed with no devices until the plugin is back.
    let capacity = after.get_capacity();
    assert_eq!(capacity.capacity[R1], 0);
    assert_eq!(capacity.allocatable[R1], 0);

    // A running container of a restarted kubelet needs nothing.
    let view = KubeletView {
        sources_ready: Arc::new(|| false),
        initial_containers: vec![InitialContainer {
            pod_uid: "other".into(),
            name: "c".into(),
            id: "id".into(),
        }],
        initial_running: set(&["id"]),
        ..Default::default()
    };
    *after.state.view.lock().unwrap() = view;
    let other = pod("other", vec![], vec![container("c", &[(R1, "1")])]);
    allocate(&after, &other, 0).await.unwrap();
    assert!(!after.pod_devices().has_pod("other"));
}

#[test]
fn a_missing_checkpoint_is_fine_and_a_corrupt_one_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path());
    m.state.read_checkpoint().unwrap();
    std::fs::write(
        dir.path().join("kubelet_internal_checkpoint"),
        r#"{"Data":{"PodDeviceEntries":null,"RegisteredDevices":{}},"Checksum":1}"#,
    )
    .unwrap();
    assert_eq!(
        m.state.read_checkpoint().unwrap_err(),
        "checkpoint is corrupted"
    );
}

#[tokio::test]
async fn a_device_update_is_checkpointed() {
    let dir = tempfile::tempdir().unwrap();
    let before = manager(dir.path());
    let device = Device {
        id: "a".into(),
        health: HEALTHY.into(),
        ..Default::default()
    };
    before.client_handler().plugin_list_and_watch_receiver(
        R1,
        ListAndWatchResponse {
            devices: vec![device],
        },
    );

    let after = manager(dir.path());
    after.state.read_checkpoint().unwrap();
    assert!(after.get_capacity().capacity.contains_key(R1));
}

#[tokio::test]
async fn a_removed_resource_leaves_the_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let before = manager(dir.path());
    register(&before, R1, &["a"], Arc::default());
    register(&before, R2, &["b"], Arc::default());
    activate(&before, &["p"]);
    let p = pod("p", vec![], vec![container("c", &[(R2, "1")])]);
    allocate(&before, &p, 0).await.unwrap();
    before.state.devices.lock().unwrap().endpoints.remove(R1);
    assert_eq!(before.get_capacity().removed, [R1]);

    let after = manager(dir.path());
    after.state.read_checkpoint().unwrap();
    let capacity = after.get_capacity().capacity;
    assert!(!capacity.contains_key(R1));
    assert!(capacity.contains_key(R2));
}
