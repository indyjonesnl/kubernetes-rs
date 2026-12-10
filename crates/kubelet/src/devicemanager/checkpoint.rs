//! Port of `pkg/kubelet/cm/devicemanager/checkpoint/checkpoint.go`: the
//! checkpoint entry types and `DevicesPerNUMA`.
//!
//! Not ported yet: `Data`/`New`/`MarshalCheckpoint`/`VerifyChecksum`, which
//! need `checksum.New` over the whole `checkpointData` struct (spew-based
//! upstream); that lands with the checkpoint file I/O slice.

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

/// `checkpointData`: pod to device allocation information stored in a
/// checkpoint file. `None` is a nil slice / map (JSON null or omitted).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CheckpointData {
    pub pod_device_entries: Option<Vec<PodDevicesEntry>>,
    pub registered_devices: Option<BTreeMap<String, Option<Vec<String>>>>,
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
}
