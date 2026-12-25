//! Port of `pkg/kubelet/cm/devicemanager/checkpoint/checkpoint.go`: the
//! checkpoint entry types, `DevicesPerNUMA` and `Data` with its checksum.
//!
//! The checksum (`checkpointmanager/checksum`) is FNV-32a of spew's `%#v` of
//! `checkpointData` (`dump.ForHash`), so a file written by either kubelet
//! verifies in the other. Nothing reads or writes the file yet:
//! `writeCheckpoint` / `readCheckpoint` are part of #4871.

use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

/// `DevicesPerNUMA`: device ids obtained from a device plugin per NUMA node
/// id. JSON object keys are the decimal node ids, as with Go's `map[int64]`.
///
/// Go `encoding/json` keeps nil (`null`) distinct from empty (`{}` / `[]`),
/// and the checkpoint checksum (spew-based `DeepHashObject`) sees the
/// difference, so nil maps and slices are `None` here and round-trip as null.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DevicesPerNuma(pub Option<BTreeMap<i64, Option<Vec<String>>>>);

impl DevicesPerNuma {
    /// `NewDevicesPerNUMA`: an initialised, empty map (`make(map...)`).
    pub fn new() -> Self {
        Self(Some(BTreeMap::new()))
    }

    /// `Devices`: all device ids for all NUMA nodes as a set.
    pub fn devices(&self) -> HashSet<String> {
        self.0
            .iter()
            .flat_map(|m| m.values())
            .flatten()
            .flatten()
            .cloned()
            .collect()
    }
}

impl<const N: usize> From<[(i64, Vec<String>); N]> for DevicesPerNuma {
    fn from(v: [(i64, Vec<String>); N]) -> Self {
        Self(Some(v.into_iter().map(|(k, v)| (k, Some(v))).collect()))
    }
}

/// `PodDevicesEntry`: connects pod information to devices. `AllocResp` is a
/// marshalled `ContainerAllocateResponse` (base64 in JSON, like Go `[]byte`;
/// `None` is a nil slice, JSON null).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct PodDevicesEntry {
    #[serde(rename = "PodUID", deserialize_with = "null_default")]
    pub pod_uid: String,
    #[serde(deserialize_with = "null_default")]
    pub container_name: String,
    #[serde(deserialize_with = "null_default")]
    pub resource_name: String,
    #[serde(rename = "DeviceIDs")]
    pub device_ids: DevicesPerNuma,
    #[serde(with = "go_bytes")]
    pub alloc_resp: Option<Vec<u8>>,
}

/// `map[string][]string` of registered devices by resource; `None` is nil.
pub type RegisteredDevices = BTreeMap<String, Option<Vec<String>>>;

/// `checkpointData`: pod to device allocation information stored in a
/// checkpoint file. `None` is a nil slice / map (JSON null or omitted).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CheckpointData {
    pub pod_device_entries: Option<Vec<PodDevicesEntry>>,
    pub registered_devices: Option<RegisteredDevices>,
}

/// `Data`: checkpoint data and its checksum.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct Data {
    pub data: CheckpointData,
    pub checksum: u64,
}

/// The checksum does not match (`errors.CorruptCheckpointError`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("checkpoint is corrupted")]
pub struct CorruptCheckpoint {
    pub actual: u64,
    pub expected: u64,
}

impl Data {
    /// `New`; the checksum is set by `marshal_checkpoint`.
    pub fn new(
        pod_device_entries: Option<Vec<PodDevicesEntry>>,
        registered_devices: Option<RegisteredDevices>,
    ) -> Self {
        Self {
            data: CheckpointData {
                pod_device_entries,
                registered_devices,
            },
            checksum: 0,
        }
    }

    /// `MarshalCheckpoint`.
    pub fn marshal_checkpoint(&mut self) -> serde_json::Result<Vec<u8>> {
        self.checksum = checksum(&self.data);
        serde_json::to_vec(self)
    }

    /// `UnmarshalCheckpoint`.
    pub fn unmarshal_checkpoint(blob: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(blob)
    }

    /// `GetData`: device entries and registered devices.
    pub fn get_data(&self) -> (Option<&[PodDevicesEntry]>, Option<&RegisteredDevices>) {
        (
            self.data.pod_device_entries.as_deref(),
            self.data.registered_devices.as_ref(),
        )
    }

    /// `VerifyChecksum`.
    pub fn verify_checksum(&self) -> Result<(), CorruptCheckpoint> {
        let actual = checksum(&self.data);
        if actual == self.checksum {
            Ok(())
        } else {
            Err(CorruptCheckpoint {
                actual,
                expected: self.checksum,
            })
        }
    }
}

/// `checksum.New`: `fnv.New32a` over `dump.ForHash(data)`.
fn checksum(data: &CheckpointData) -> u64 {
    let hash = for_hash(data).bytes().fold(0x811c_9dc5_u32, |h, b| {
        (h ^ u32::from(b)).wrapping_mul(0x0100_0193)
    });
    u64::from(hash)
}

/// What spew's `%#v` prints for `checkpointData` with the `ForHash` config
/// (`apimachinery/pkg/util/dump`): types on struct fields only, `<nil>` for a
/// nil slice or map, map keys sorted.
fn for_hash(data: &CheckpointData) -> String {
    let entries = dump_nil(data.pod_device_entries.as_ref(), |entries| {
        let entries: Vec<String> = entries.iter().map(dump_entry).collect();
        format!("[{}]", entries.join(" "))
    });
    let registered = dump_nil(data.registered_devices.as_ref(), |m| {
        dump_map(m, |ids| dump_nil(ids.as_ref(), |v| dump_list(v)))
    });
    format!(
        "(checkpoint.checkpointData){{PodDeviceEntries:([]checkpoint.PodDevicesEntry){entries} \
         RegisteredDevices:(map[string][]string){registered}}}"
    )
}

fn dump_entry(e: &PodDevicesEntry) -> String {
    let device_ids = dump_nil(e.device_ids.0.as_ref(), |m| {
        dump_map(m, |ids| dump_nil(ids.as_ref(), |v| dump_list(v)))
    });
    let alloc_resp = dump_nil(e.alloc_resp.as_ref(), |b| dump_list(b));
    format!(
        "{{PodUID:(string){} ContainerName:(string){} ResourceName:(string){} \
         DeviceIDs:(checkpoint.DevicesPerNUMA){device_ids} AllocResp:([]uint8){alloc_resp}}}",
        e.pod_uid, e.container_name, e.resource_name
    )
}

fn dump_nil<T>(value: Option<&T>, dump: impl FnOnce(&T) -> String) -> String {
    value.map_or_else(|| "<nil>".to_string(), dump)
}

fn dump_list<T: std::fmt::Display>(values: &[T]) -> String {
    let values: Vec<String> = values.iter().map(T::to_string).collect();
    format!("[{}]", values.join(" "))
}

fn dump_map<K: std::fmt::Display, V>(map: &BTreeMap<K, V>, dump: impl Fn(&V) -> String) -> String {
    let items: Vec<String> = map
        .iter()
        .map(|(k, v)| format!("{k}:{}", dump(v)))
        .collect();
    format!("map[{}]", items.join(" "))
}

/// Go `encoding/json` decodes JSON `null` into a string's zero value; an
/// omitted field is likewise left at its zero value.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

mod go_bytes {
    use super::*;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(b: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match b {
            None => s.serialize_none(),
            Some(b) => s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b)),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        // Go `[]byte`: JSON null decodes to a nil slice.
        Option::<String>::deserialize(d)?
            .map(|s| {
                base64::engine::general_purpose::STANDARD
                    .decode(s)
                    .map_err(serde::de::Error::custom)
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn devices_flattens_all_numa_nodes() {
        let d = DevicesPerNuma::from([(0, vec!["a".into(), "b".into()]), (1, vec!["b".into()])]);
        assert_eq!(
            d.devices(),
            ["a", "b"].iter().map(|s| s.to_string()).collect()
        );
    }

    #[test]
    fn entry_json_uses_go_field_names_and_base64() {
        let e = PodDevicesEntry {
            pod_uid: "p".into(),
            container_name: "c".into(),
            resource_name: "r".into(),
            device_ids: DevicesPerNuma::from([(1, vec!["d".into()])]),
            alloc_resp: Some(vec![1, 2, 3]),
        };
        let j = serde_json::to_string(&e).unwrap();
        assert_eq!(
            j,
            r#"{"PodUID":"p","ContainerName":"c","ResourceName":"r","DeviceIDs":{"1":["d"]},"AllocResp":"AQID"}"#
        );
        assert_eq!(serde_json::from_str::<PodDevicesEntry>(&j).unwrap(), e);
    }

    // Go encoding/json: null -> nil, omitted -> nil, {} / [] -> empty non-nil.
    #[test]
    fn json_preserves_nil_versus_empty() {
        let e: PodDevicesEntry = serde_json::from_str(
            r#"{"PodUID":"p","ContainerName":null,"DeviceIDs":null,"AllocResp":null}"#,
        )
        .unwrap();
        assert_eq!(e.pod_uid, "p");
        assert_eq!(e.container_name, "");
        assert_eq!(e.resource_name, "");
        assert_eq!(e.device_ids, DevicesPerNuma(None));
        assert_eq!(e.alloc_resp, None);
        assert_eq!(
            serde_json::to_string(&e).unwrap(),
            r#"{"PodUID":"p","ContainerName":"","ResourceName":"","DeviceIDs":null,"AllocResp":null}"#
        );

        let e: PodDevicesEntry =
            serde_json::from_str(r#"{"DeviceIDs":{"0":null,"1":[]},"AllocResp":""}"#).unwrap();
        assert_eq!(
            e.device_ids.0.as_ref().unwrap(),
            &BTreeMap::from([(0, None), (1, Some(vec![]))])
        );
        assert_eq!(e.alloc_resp, Some(vec![]));
        assert_eq!(
            serde_json::from_str::<PodDevicesEntry>(&serde_json::to_string(&e).unwrap()).unwrap(),
            e
        );

        let d: CheckpointData = serde_json::from_str(r#"{"PodDeviceEntries":null}"#).unwrap();
        assert_eq!(d, CheckpointData::default());
        let d: CheckpointData = serde_json::from_str(
            r#"{"PodDeviceEntries":[],"RegisteredDevices":{"r":null,"s":[]}}"#,
        )
        .unwrap();
        assert_eq!(d.pod_device_entries, Some(vec![]));
        let rd = d.registered_devices.as_ref().unwrap();
        assert_eq!(rd["r"], None);
        assert_eq!(rd["s"], Some(vec![]));
    }

    fn strings(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    // The expected strings and checksums are the output of upstream's
    // `checkpoint.New(..).MarshalCheckpoint()` and `dump.ForHash` (release-1.35).
    #[test]
    fn checksum_of_nil_and_empty_data_matches_upstream() {
        let mut nil = Data::new(None, None);
        assert_eq!(
            for_hash(&nil.data),
            "(checkpoint.checkpointData){PodDeviceEntries:([]checkpoint.PodDevicesEntry)<nil> RegisteredDevices:(map[string][]string)<nil>}"
        );
        nil.marshal_checkpoint().unwrap();
        assert_eq!(nil.checksum, 1944006890);

        let mut empty = Data::new(Some(vec![]), Some(BTreeMap::new()));
        empty.marshal_checkpoint().unwrap();
        assert_eq!(empty.checksum, 2932075448);
    }

    #[test]
    fn upstream_checkpoint_verifies_and_round_trips() {
        let blob = br#"{"Data":{"PodDeviceEntries":[{"PodUID":"pod1","ContainerName":"con1","ResourceName":"domain1.com/resource1","DeviceIDs":{"0":["dev1","dev2"],"1":["dev3"]},"AllocResp":"AQL6"},{"PodUID":"","ContainerName":"c\u003c\u0026\u003e","ResourceName":"r","DeviceIDs":null,"AllocResp":null},{"PodUID":"p","ContainerName":"c","ResourceName":"r","DeviceIDs":{"-1":null,"2":[]},"AllocResp":""}],"RegisteredDevices":{"a.com/r":null,"b.com/r":["y","x"],"c":[]}},"Checksum":1527887996}"#;
        let mut cp = Data::unmarshal_checkpoint(blob).unwrap();
        assert_eq!(cp.verify_checksum(), Ok(()));
        assert_eq!(
            cp.data.registered_devices.as_ref().unwrap()["b.com/r"],
            Some(strings(&["y", "x"]))
        );
        let written = cp.marshal_checkpoint().unwrap();
        assert_eq!(cp.checksum, 1527887996);
        assert_eq!(Data::unmarshal_checkpoint(&written).unwrap(), cp);
    }

    // `dump.ForHash` neither quotes nor escapes strings, and prints bytes as
    // decimals; output of the same upstream calls.
    #[test]
    fn checksum_of_special_characters_matches_upstream() {
        let entry = PodDevicesEntry {
            pod_uid: "a\"b\\c".into(),
            container_name: "d\ne".into(),
            resource_name: "é {}".into(),
            device_ids: DevicesPerNuma(None),
            alloc_resp: Some(vec![0, 255]),
        };
        let mut cp = Data::new(
            Some(vec![entry]),
            Some(BTreeMap::from([("k y".into(), Some(strings(&["\t"])))])),
        );
        assert_eq!(
            for_hash(&cp.data),
            "(checkpoint.checkpointData){PodDeviceEntries:([]checkpoint.PodDevicesEntry)[{PodUID:(string)a\"b\\c ContainerName:(string)d\ne ResourceName:(string)é {} DeviceIDs:(checkpoint.DevicesPerNUMA)<nil> AllocResp:([]uint8)[0 255]}] RegisteredDevices:(map[string][]string)map[k y:[\t]]}"
        );
        cp.marshal_checkpoint().unwrap();
        assert_eq!(cp.checksum, 1667695031);
    }

    #[test]
    fn changed_data_fails_verification() {
        let mut cp = Data::new(None, None);
        cp.marshal_checkpoint().unwrap();
        cp.data.pod_device_entries = Some(vec![]);
        assert_eq!(
            cp.verify_checksum(),
            Err(CorruptCheckpoint {
                actual: checksum(&cp.data),
                expected: 1944006890
            })
        );
    }
}
