//! `TestUpdateCapacityAllocatable` and `TestNewManagerImplStart`
//! (`pkg/kubelet/cm/devicemanager/manager_test.go`).

#![allow(clippy::result_large_err)] // tonic::Status is tonic's own error type

use std::time::Duration;

use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_kubelet::devicemanager::manager::{DeviceCapacity, Manager};
use kubernetes_rs_kubelet::devicemanager::pluginapi::*;
use kubernetes_rs_kubelet::podresources::api::ContainerDevices;
use kubernetes_rs_kubelet::podresources::DevicesProvider;

use crate::devicemanager_server::{registration_client, request, start_plugin};

const R1: &str = "domain1.com/resource1";

fn devices(list: &[(&str, &str)]) -> ListAndWatchResponse {
    ListAndWatchResponse {
        devices: list
            .iter()
            .map(|(id, health)| Device {
                id: id.to_string(),
                health: health.to_string(),
                ..Default::default()
            })
            .collect(),
    }
}

fn counts(capacity: &DeviceCapacity, resource: &str) -> (i64, i64) {
    (
        capacity.capacity[resource],
        capacity.allocatable.get(resource).copied().unwrap_or(0),
    )
}

async fn wait_for(manager: &Manager, resource: &str, want: (i64, i64)) {
    for _ in 0..500 {
        let got = manager.get_capacity();
        if got.capacity.contains_key(resource) && counts(&got, resource) == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{resource}: {:?}", manager.get_capacity());
}

#[tokio::test]
async fn capacity_follows_the_registered_plugin() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let socket = socket.to_str().unwrap();
    // A socket left by an earlier run is removed, other files stay.
    let stale = dir.path().join("stale.sock");
    drop(std::os::unix::net::UnixListener::bind(&stale).unwrap());
    let checkpoint = dir.path().join("kubelet_internal_checkpoint");
    std::fs::write(&checkpoint, "{}").unwrap();

    let (manager, _updates) = Manager::new(socket).unwrap();
    manager.server().start().await.unwrap();
    assert!(!stale.exists());
    assert!(checkpoint.exists());

    start_plugin(dir.path(), "dp.sock", &["Dev1", "Dev2"]);
    let mut client = registration_client(socket).await;
    client
        .register(request(VERSION, "dp.sock", R1))
        .await
        .unwrap();
    wait_for(&manager, R1, (2, 2)).await;
    let handler = manager.client_handler();

    // Capacity counts the unhealthy device, allocatable does not.
    handler.plugin_list_and_watch_receiver(
        R1,
        devices(&[("Dev1", HEALTHY), ("Dev2", UNHEALTHY), ("Dev3", HEALTHY)]),
    );
    assert_eq!(counts(&manager.get_capacity(), R1), (3, 2));
    let allocatable = manager.allocatable_devices();
    let mut ids: Vec<_> = allocatable[R1].keys().collect();
    ids.sort();
    assert_eq!(ids, ["Dev1", "Dev3"]);

    // A disconnected plugin keeps its devices, all unhealthy, for the grace
    // period.
    handler.plugin_disconnected(R1);
    let got = manager.get_capacity();
    assert_eq!(counts(&got, R1), (3, 0));
    assert!(got.removed.is_empty());
    manager.server().stop().await.unwrap();
}

/// `containerManager.GetDevices` / `GetAllocatableDevices` for the
/// PodResources API (`containerDevicesFromResourceDeviceInstances`):
/// `TestGetAllocatableDevicesMultipleResources` plus one entry per NUMA node,
/// and one without topology for a plugin that reports none.
#[tokio::test]
async fn pod_resources_devices_come_from_the_manager() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let (manager, _updates) = Manager::new(socket.to_str().unwrap()).unwrap();
    let mut listed = devices(&[("Dev1", HEALTHY), ("Dev2", HEALTHY), ("Dev3", UNHEALTHY)]);
    listed.devices[1].topology = Some(TopologyInfo {
        nodes: vec![NumaNode { id: 0 }, NumaNode { id: 1 }],
    });
    manager
        .client_handler()
        .plugin_list_and_watch_receiver(R1, listed);
    manager.pod_devices().insert(
        "pod1",
        "c",
        R1,
        kubernetes_rs_kubelet::devicemanager::checkpoint::DevicesPerNuma::from([(
            1,
            vec!["Dev2".to_string()],
        )]),
        None,
    );
    let provider: &dyn DevicesProvider = &manager;
    let flat = |list: Vec<ContainerDevices>| -> Vec<(String, Vec<String>, Option<Vec<i64>>)> {
        list.into_iter()
            .map(|d| {
                let nodes = d.topology.map(|t| t.nodes.iter().map(|n| n.id).collect());
                (d.resource_name, d.device_ids, nodes)
            })
            .collect()
    };
    let entry =
        |id: &str, node: Option<i64>| (R1.to_string(), vec![id.to_string()], node.map(|n| vec![n]));
    assert_eq!(
        flat(provider.get_allocatable_devices()),
        [
            entry("Dev1", None),
            entry("Dev2", Some(0)),
            entry("Dev2", Some(1))
        ]
    );
    assert_eq!(
        flat(provider.get_devices("pod1", "c")),
        [entry("Dev2", Some(1))]
    );
    assert!(provider.get_devices("pod1", "other").is_empty());
}

/// Devices reported for a resource with no endpoint are dropped and the
/// resource is reported as removed.
#[tokio::test]
async fn resource_without_endpoint_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let (manager, _updates) = Manager::new(socket.to_str().unwrap()).unwrap();
    manager
        .client_handler()
        .plugin_list_and_watch_receiver(R1, devices(&[("Dev1", HEALTHY)]));
    let got = manager.get_capacity();
    assert_eq!(got.removed, [R1]);
    assert!(got.capacity.is_empty() && got.allocatable.is_empty());
    assert!(manager.get_capacity().removed.is_empty());
}

/// `genericDeviceUpdateCallback` under `ResourceHealthStatus`: a health
/// change names the pod holding the device.
#[tokio::test]
#[serial_test::serial]
async fn health_change_of_an_allocated_device_is_reported() {
    let _gate = with_feature(Feature::ResourceHealthStatus, true);
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let (manager, mut updates) = Manager::new(socket.to_str().unwrap()).unwrap();
    manager.pod_devices().insert(
        "pod1",
        "c",
        R1,
        kubernetes_rs_kubelet::devicemanager::checkpoint::DevicesPerNuma::from([(
            0,
            vec!["Dev1".to_string()],
        )]),
        None,
    );
    let handler = manager.client_handler();
    handler.plugin_list_and_watch_receiver(R1, devices(&[("Dev1", HEALTHY)]));
    assert_eq!(updates.try_recv().unwrap(), ["pod1"]);
    handler.plugin_list_and_watch_receiver(R1, devices(&[("Dev1", HEALTHY)]));
    assert!(updates.try_recv().is_err());
    handler.plugin_list_and_watch_receiver(R1, devices(&[("Dev1", UNHEALTHY)]));
    assert_eq!(updates.try_recv().unwrap(), ["pod1"]);
}
