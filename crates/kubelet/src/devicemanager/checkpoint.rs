//! Port of `pkg/kubelet/cm/devicemanager/checkpoint/checkpoint.go`: the
//! checkpoint entry types and `DevicesPerNUMA`.
//!
//! Also holds `Data`/`New`/`MarshalCheckpoint`/`UnmarshalCheckpoint`/
//! `VerifyChecksum`/`GetData`. `checksum.New(cp.Data)` is FNV-32a over
//! `dump.ForHash` (spew `%#v`) of the Go `checkpointData` value; the Rust
//! side renders that exact text from the JSON form of the data (see
//! [`dump_for_hash`]), so checkpoints written by the Go kubelet verify here
//! and vice versa. Working from JSON keeps Go's nil-vs-empty distinction
//! (`null` vs `[]`), which spew prints differently.

use crate::allocation::state::{fnv32a, CheckpointItem, StateError};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

/// `DevicesPerNUMA`: device ids obtained from a device plugin per NUMA node
/// id. JSON object keys are the decimal node ids, as with Go's `map[int64]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DevicesPerNuma(pub BTreeMap<i64, Vec<String>>);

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
#[serde(rename_all = "PascalCase")]
pub struct PodDevicesEntry {
    #[serde(rename = "PodUID")]
    pub pod_uid: String,
    pub container_name: String,
    pub resource_name: String,
    #[serde(rename = "DeviceIDs", default, deserialize_with = "null_default")]
    pub device_ids: DevicesPerNuma,
    #[serde(with = "go_bytes", default)]
    pub alloc_resp: Vec<u8>,
}

/// `checkpointData`: pod to device allocation information stored in a
/// checkpoint file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct CheckpointData {
    #[serde(default, deserialize_with = "null_default")]
    pub pod_device_entries: Vec<PodDevicesEntry>,
    #[serde(default, deserialize_with = "null_default")]
    pub registered_devices: BTreeMap<String, Vec<String>>,
}

/// Go encodes a nil slice or map as `null`; treat it as empty.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// `Data`: checkpoint data and its checksum (`New` returns one of these).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Data {
    data: CheckpointData,
    checksum: u64,
    /// Checksum of the blob last passed to `unmarshal_checkpoint`,
    /// computed from its JSON (see the module docs).
    unmarshalled_checksum: Option<u64>,
}

#[derive(Serialize)]
struct DataOut<'a> {
    #[serde(rename = "Data")]
    data: &'a CheckpointData,
    #[serde(rename = "Checksum")]
    checksum: u64,
}

impl Data {
    /// `New` / `newV2`.
    pub fn new(dev_entries: Vec<PodDevicesEntry>, devices: BTreeMap<String, Vec<String>>) -> Self {
        Self {
            data: CheckpointData {
                pod_device_entries: dev_entries,
                registered_devices: devices,
            },
            checksum: 0,
            unmarshalled_checksum: None,
        }
    }

    /// `GetData`: device entries and registered devices.
    pub fn get_data(&self) -> (&[PodDevicesEntry], &BTreeMap<String, Vec<String>>) {
        (&self.data.pod_device_entries, &self.data.registered_devices)
    }

    fn data_checksum(&self) -> Result<u64, StateError> {
        let v = serde_json::to_value(&self.data).map_err(StateError::Serialize)?;
        Ok(checksum_of_value(&v))
    }
}

impl CheckpointItem for Data {
    /// `MarshalCheckpoint`: refreshes the checksum, then JSON-encodes.
    fn marshal_checkpoint(&mut self) -> Result<Vec<u8>, StateError> {
        self.checksum = self.data_checksum()?;
        serde_json::to_vec(&DataOut {
            data: &self.data,
            checksum: self.checksum,
        })
        .map_err(StateError::Serialize)
    }

    /// `UnmarshalCheckpoint`.
    fn unmarshal_checkpoint(&mut self, blob: &[u8]) -> Result<(), StateError> {
        let root: Value = serde_json::from_slice(blob).map_err(StateError::Deserialize)?;
        let data = root.get("Data").cloned().unwrap_or(Value::Null);
        self.data = match &data {
            Value::Null => CheckpointData::default(),
            v => serde_json::from_value(v.clone()).map_err(StateError::Deserialize)?,
        };
        self.checksum = root.get("Checksum").and_then(Value::as_u64).unwrap_or(0);
        self.unmarshalled_checksum = Some(checksum_of_value(&data));
        Ok(())
    }

    /// `VerifyChecksum` (`Checksum.Verify`): `CorruptCheckpointError` on
    /// mismatch.
    fn verify_checksum(&self) -> Result<(), StateError> {
        let actual = match self.unmarshalled_checksum {
            Some(c) => c,
            None => self.data_checksum()?,
        };
        if actual != self.checksum {
            return Err(StateError::CorruptCheckpoint {
                actual,
                expected: self.checksum,
            });
        }
        Ok(())
    }
}

/// `checksum.New(checkpointData)`: FNV-32a over [`dump_for_hash`].
pub fn checksum_of_value(data: &Value) -> u64 {
    fnv32a(dump_for_hash(data).bytes())
}

/// `dump.ForHash(checkpointData{..})`, i.e. spew's `%#v` with
/// `SortKeys`/`DisablePointerAddresses`/`DisableCapacities` (staging
/// apimachinery `util/dump/dump.go`), for the shape of `checkpointData` as
/// JSON. `null` or a missing field is a nil slice or map (`<nil>`).
pub fn dump_for_hash(data: &Value) -> String {
    let field = |o: &Value, k: &str| o.get(k).cloned().unwrap_or(Value::Null);
    let entries = match field(data, "PodDeviceEntries") {
        Value::Array(a) => {
            let items: Vec<String> = a.iter().map(dump_entry).collect();
            format!("[{}]", items.join(" "))
        }
        _ => "<nil>".to_string(),
    };
    let registered = match field(data, "RegisteredDevices") {
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let items: Vec<String> = keys
                .into_iter()
                .map(|k| format!("{k}:{}", dump_strings(&m[k])))
                .collect();
            format!("map[{}]", items.join(" "))
        }
        _ => "<nil>".to_string(),
    };
    format!(
        "(checkpoint.checkpointData){{PodDeviceEntries:([]checkpoint.PodDevicesEntry){entries} \
         RegisteredDevices:(map[string][]string){registered}}}"
    )
}

/// A `[]string`: `<nil>` for null, else `[a b]`.
fn dump_strings(v: &Value) -> String {
    match v {
        Value::Array(a) => {
            let items: Vec<&str> = a.iter().filter_map(Value::as_str).collect();
            format!("[{}]", items.join(" "))
        }
        _ => "<nil>".to_string(),
    }
}

fn dump_entry(e: &Value) -> String {
    let s = |k: &str| e.get(k).and_then(Value::as_str).unwrap_or("");
    let ids = match e.get("DeviceIDs") {
        Some(Value::Object(m)) => {
            let mut nodes: Vec<(i64, &Value)> = m
                .iter()
                .filter_map(|(k, v)| k.parse::<i64>().ok().map(|n| (n, v)))
                .collect();
            nodes.sort_by_key(|(n, _)| *n);
            let items: Vec<String> = nodes
                .into_iter()
                .map(|(n, v)| format!("{n}:{}", dump_strings(v)))
                .collect();
            format!("map[{}]", items.join(" "))
        }
        _ => "<nil>".to_string(),
    };
    let resp = match e.get("AllocResp").and_then(Value::as_str) {
        Some(b64) => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .unwrap_or_default();
            let items: Vec<String> = bytes.iter().map(u8::to_string).collect();
            format!("[{}]", items.join(" "))
        }
        None => "<nil>".to_string(),
    };
    format!(
        "{{PodUID:(string){} ContainerName:(string){} ResourceName:(string){} \
         DeviceIDs:(checkpoint.DevicesPerNUMA){ids} AllocResp:([]uint8){resp}}}",
        s("PodUID"),
        s("ContainerName"),
        s("ResourceName"),
    )
}

mod go_bytes {
    use super::*;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(b: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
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
}
