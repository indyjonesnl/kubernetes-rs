//! Tests for the device-manager checkpoint (`checkpoint/checkpoint.go`
//! `Data`, `checkpointmanager` `CreateCheckpoint`/`GetCheckpoint`), after
//! `manager_test.go` `TestCheckpoint` (write, clear, read back the pod
//! devices) and the corrupt-checkpoint paths of
//! `checkpointmanager/checkpoint_manager_test.go`.
//!
//! The golden checksums were produced by running upstream's
//! `checksum.New` (spew `dump.ForHash` + FNV-32a) on the same
//! `checkpointData` values with Go 1.24 / go-spew v1.1.1.

use kubernetes_rs_kubelet::allocation::state::{CheckpointItem, CheckpointManager, StateError};
use kubernetes_rs_kubelet::devicemanager::checkpoint::{
    dump_for_hash, Data, DevicesPerNuma, PodDevicesEntry,
};
use kubernetes_rs_kubelet::devicemanager::pluginapi::ContainerAllocateResponse;
use kubernetes_rs_kubelet::devicemanager::pod_devices::PodDevices;
use std::collections::BTreeMap;

const KEY: &str = "kubelet_internal_checkpoint";

fn golden_data() -> Data {
    let entries = vec![
        PodDevicesEntry {
            pod_uid: "pod1".into(),
            container_name: "cont1".into(),
            resource_name: "r1".into(),
            device_ids: DevicesPerNuma::from([
                (0, vec!["dev1".into(), "dev2".into()]),
                (1, vec!["dev3".into()]),
            ]),
            alloc_resp: vec![1, 2, 3],
        },
        PodDevicesEntry {
            pod_uid: "pod2".into(),
            container_name: "c".into(),
            resource_name: "r2".into(),
            device_ids: DevicesPerNuma::new(),
            alloc_resp: vec![],
        },
    ];
    let devices = BTreeMap::from([
        (
            "r1".to_string(),
            vec!["dev1".to_string(), "dev2".into(), "dev3".into()],
        ),
        ("r0".to_string(), vec![]),
    ]);
    Data::new(entries, devices)
}

fn checksum_of_blob(blob: &[u8]) -> u64 {
    let v: serde_json::Value = serde_json::from_slice(blob).unwrap();
    v["Checksum"].as_u64().unwrap()
}

#[test]
fn dump_for_hash_matches_spew() {
    let blob = golden_data().marshal_checkpoint().unwrap();
    let v: serde_json::Value = serde_json::from_slice(&blob).unwrap();
    assert_eq!(
        dump_for_hash(&v["Data"]),
        "(checkpoint.checkpointData){PodDeviceEntries:([]checkpoint.PodDevicesEntry)[{PodUID:(string)pod1 ContainerName:(string)cont1 ResourceName:(string)r1 DeviceIDs:(checkpoint.DevicesPerNUMA)map[0:[dev1 dev2] 1:[dev3]] AllocResp:([]uint8)[1 2 3]} {PodUID:(string)pod2 ContainerName:(string)c ResourceName:(string)r2 DeviceIDs:(checkpoint.DevicesPerNUMA)map[] AllocResp:([]uint8)[]}] RegisteredDevices:(map[string][]string)map[r0:[] r1:[dev1 dev2 dev3]]}"
    );
    assert_eq!(v["Checksum"].as_u64().unwrap(), 1423919580);
}

#[test]
fn checksum_matches_go_for_empty_and_nil() {
    // New([]PodDevicesEntry{}, map[string][]string{})
    let mut empty = Data::new(vec![], BTreeMap::new());
    assert_eq!(
        checksum_of_blob(&empty.marshal_checkpoint().unwrap()),
        2932075448
    );
    // A Go kubelet with nothing allocated writes `null` for the nil
    // slice and map; its checksum covers the nil values.
    let mut nil = Data::default();
    let blob =
        br#"{"Data":{"PodDeviceEntries":null,"RegisteredDevices":null},"Checksum":1944006890}"#;
    nil.unmarshal_checkpoint(blob).unwrap();
    nil.verify_checksum().unwrap();
    assert!(nil.get_data().0.is_empty());
}

#[test]
fn negative_numa_node_sorts_numerically() {
    // nodeWithoutTopology (-1) must sort before 0 in the spew dump.
    let v = serde_json::json!({
        "PodDeviceEntries": [{
            "PodUID": "p", "ContainerName": "c", "ResourceName": "r",
            "DeviceIDs": {"0": ["a"], "-1": ["b"], "10": ["c"], "2": ["d"]},
            "AllocResp": null
        }],
        "RegisteredDevices": null
    });
    assert!(dump_for_hash(&v).contains(
        "DeviceIDs:(checkpoint.DevicesPerNUMA)map[-1:[b] 0:[a] 2:[d] 10:[c]] AllocResp:([]uint8)<nil>}"
    ));
}

#[test]
fn marshal_unmarshal_verify_round_trip() {
    let mut cp = golden_data();
    let blob = cp.marshal_checkpoint().unwrap();
    let mut read = Data::default();
    read.unmarshal_checkpoint(&blob).unwrap();
    read.verify_checksum().unwrap();
    assert_eq!(read.get_data(), cp.get_data());
}

#[test]
fn modified_data_fails_verification() {
    let blob = golden_data().marshal_checkpoint().unwrap();
    let tampered = String::from_utf8(blob).unwrap().replace("dev3", "devX");
    let mut read = Data::default();
    read.unmarshal_checkpoint(tampered.as_bytes()).unwrap();
    assert!(matches!(
        read.verify_checksum(),
        Err(StateError::CorruptCheckpoint { .. })
    ));
}

/// `TestCheckpoint`: pod devices written through the checkpoint manager
/// and read back after clearing the table.
#[test]
fn checkpoint_file_round_trips_pod_devices() {
    let dir = tempfile::tempdir().unwrap();
    let ckm = CheckpointManager::new(dir.path()).unwrap();
    let resp = |path: &str| ContainerAllocateResponse {
        devices: vec![
            kubernetes_rs_kubelet::devicemanager::pluginapi::DeviceSpec {
                container_path: path.into(),
                host_path: path.into(),
                permissions: String::new(),
            },
        ],
        ..Default::default()
    };
    let pd = PodDevices::new();
    pd.insert(
        "pod1",
        "con1",
        "domain1.com/resource1",
        DevicesPerNuma::from([(0, vec!["dev1".into(), "dev2".into()])]),
        Some(resp("/dev/r1dev1")),
    );
    pd.insert(
        "pod3",
        "con3",
        "domain2.com/resource3",
        DevicesPerNuma::from([(-1, vec!["dev5".into()])]),
        Some(resp("/dev/r3dev5")),
    );
    let registered = BTreeMap::from([("domain1.com/resource1".to_string(), vec!["dev1".into()])]);

    let mut cp = Data::new(pd.to_checkpoint_data(), registered.clone());
    ckm.create_checkpoint(KEY, &mut cp).unwrap();

    let restored = PodDevices::new();
    let mut read = Data::new(vec![], BTreeMap::new());
    ckm.get_checkpoint_into(KEY, &mut read).unwrap();
    let (entries, devs) = read.get_data();
    restored.from_checkpoint_data(entries.to_vec());
    assert_eq!(devs, &registered);
    assert_eq!(restored.size(), pd.size());
    assert_eq!(restored.devices(), pd.devices());
    assert_eq!(
        restored.container_devices("pod3", "con3", "domain2.com/resource3"),
        pd.container_devices("pod3", "con3", "domain2.com/resource3")
    );
}

#[test]
fn missing_and_corrupt_checkpoint_files() {
    let dir = tempfile::tempdir().unwrap();
    let ckm = CheckpointManager::new(dir.path()).unwrap();
    let mut read = Data::default();
    assert!(matches!(
        ckm.get_checkpoint_into(KEY, &mut read),
        Err(StateError::CheckpointNotFound)
    ));

    let mut cp = golden_data();
    ckm.create_checkpoint(KEY, &mut cp).unwrap();
    let path = dir.path().join(KEY);
    let tampered = std::fs::read_to_string(&path)
        .unwrap()
        .replace("pod1", "podZ");
    std::fs::write(&path, tampered).unwrap();
    assert!(matches!(
        ckm.get_checkpoint_into(KEY, &mut Data::default()),
        Err(StateError::CorruptCheckpoint { .. })
    ));
}
