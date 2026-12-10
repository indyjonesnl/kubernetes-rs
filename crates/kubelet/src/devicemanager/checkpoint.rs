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
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DevicesPerNuma(#[serde(deserialize_with = "null_map")] pub BTreeMap<i64, Vec<String>>);

impl DevicesPerNuma {
    /// `NewDevicesPerNUMA`.
    pub fn new() -> Self {
        Self::default()
    }

    /// `Devices`: all device ids for all NUMA nodes as a set.
    pub fn devices(&self) -> HashSet<String> {
        self.0.values().flatten().cloned().collect()
    }
}

impl<const N: usize> From<[(i64, Vec<String>); N]> for DevicesPerNuma {
    fn from(v: [(i64, Vec<String>); N]) -> Self {
        Self(v.into_iter().collect())
    }
}

/// `PodDevicesEntry`: connects pod information to devices. `AllocResp` is a
/// marshalled `ContainerAllocateResponse` (base64 in JSON, like Go `[]byte`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct PodDevicesEntry {
    #[serde(rename = "PodUID", deserialize_with = "null_default")]
    pub pod_uid: String,
    #[serde(deserialize_with = "null_default")]
    pub container_name: String,
    #[serde(deserialize_with = "null_default")]
    pub resource_name: String,
    #[serde(rename = "DeviceIDs", deserialize_with = "null_default")]
    pub device_ids: DevicesPerNuma,
    #[serde(with = "go_bytes")]
    pub alloc_resp: Vec<u8>,
}

/// `checkpointData`: pod to device allocation information stored in a
/// checkpoint file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CheckpointData {
    #[serde(deserialize_with = "null_default")]
    pub pod_device_entries: Vec<PodDevicesEntry>,
    #[serde(deserialize_with = "null_map")]
    pub registered_devices: BTreeMap<String, Vec<String>>,
}

/// Go `encoding/json` (used by checkpoint.go via json.Unmarshal) decodes JSON `null` into a nil map, slice or string
/// (the zero value); an omitted field is likewise left at its zero value.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// `null_default` for maps whose values are themselves nullable slices.
fn null_map<'de, D, K, V>(d: D) -> Result<BTreeMap<K, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    K: Ord + Deserialize<'de>,
    V: Default + Deserialize<'de>,
{
    let m = Option::<BTreeMap<K, Option<V>>>::deserialize(d)?.unwrap_or_default();
    Ok(m.into_iter()
        .map(|(k, v)| (k, v.unwrap_or_default()))
        .collect())
}

mod go_bytes {
    use super::*;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(b: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        // Go `[]byte`: JSON null decodes to a nil slice.
        let s = Option::<String>::deserialize(d)?.unwrap_or_default();
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(serde::de::Error::custom)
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
            alloc_resp: vec![1, 2, 3],
        };
        let j = serde_json::to_string(&e).unwrap();
        assert_eq!(
            j,
            r#"{"PodUID":"p","ContainerName":"c","ResourceName":"r","DeviceIDs":{"1":["d"]},"AllocResp":"AQID"}"#
        );
        assert_eq!(serde_json::from_str::<PodDevicesEntry>(&j).unwrap(), e);
    }

    // Go encoding/json: null -> zero value, omitted field -> zero value.
    #[test]
    fn json_null_and_omitted_fields_decode_to_zero_values() {
        let e: PodDevicesEntry = serde_json::from_str(
            r#"{"PodUID":"p","ContainerName":null,"DeviceIDs":null,"AllocResp":null}"#,
        )
        .unwrap();
        assert_eq!(e.pod_uid, "p");
        assert_eq!(e.container_name, "");
        assert_eq!(e.resource_name, "");
        assert_eq!(e.device_ids, DevicesPerNuma::new());
        assert!(e.alloc_resp.is_empty());

        let e: PodDevicesEntry = serde_json::from_str(r#"{"DeviceIDs":{"0":null}}"#).unwrap();
        assert_eq!(e.device_ids, DevicesPerNuma::from([(0, vec![])]));

        let d: CheckpointData = serde_json::from_str(r#"{"PodDeviceEntries":null}"#).unwrap();
        assert_eq!(d, CheckpointData::default());
        let d: CheckpointData =
            serde_json::from_str(r#"{"RegisteredDevices":{"r":null}}"#).unwrap();
        assert_eq!(d.registered_devices["r"], Vec::<String>::new());
    }
}
