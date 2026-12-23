//! Port of `pkg/kubelet/cm/dra/claiminfo.go` (release-1.35) together with the
//! `pkg/kubelet/cm/dra/state` package it persists through (`state.go`,
//! `checkpoint.go`, `checkpointer.go`).
//!
//! Not yet ported: the `claimInfoCollector` metrics collector, the
//! `ClaimsInUseDelta` logging in `withLock`, `cdiDevicesAsList` and the
//! `DevicesHealthMap` types. Those belong to later DRA slices.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};

use kubernetes_rs_common::resources::ResourceClaim;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::allocation::state::{validate_key, StateError};

// ---------------------------------------------------------------------------
// state/state.go
// ---------------------------------------------------------------------------

/// `state.Device`: how a DRA driver described an allocated device to kubelet.
/// Go has no JSON tags, so the field names are the Go identifiers.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Device {
    #[serde(rename = "PoolName", default)]
    pub pool_name: String,
    #[serde(rename = "DeviceName", default)]
    pub device_name: String,
    #[serde(rename = "ShareID", default)]
    pub share_id: Option<String>,
    #[serde(
        rename = "RequestNames",
        default,
        deserialize_with = "null_default",
        serialize_with = "nil_if_empty"
    )]
    pub request_names: Vec<String>,
    #[serde(
        rename = "CDIDeviceIDs",
        default,
        deserialize_with = "null_default",
        serialize_with = "nil_if_empty"
    )]
    pub cdi_device_ids: Vec<String>,
}

/// `state.DriverState`: per-driver claim info state in a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DriverState {
    #[serde(
        rename = "Devices",
        default,
        deserialize_with = "null_default",
        serialize_with = "nil_if_empty"
    )]
    pub devices: Vec<Device>,
}

/// `sets.Set[string]`: JSON-encoded as an object of empty structs.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StringSet(BTreeSet<String>);

impl StringSet {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn insert(&mut self, s: impl Into<String>) {
        self.0.insert(s.into());
    }
    pub fn has(&self, s: &str) -> bool {
        self.0.contains(s)
    }
    pub fn delete(&mut self, s: &str) {
        self.0.remove(s);
    }
}

impl<const N: usize> From<[&str; N]> for StringSet {
    fn from(a: [&str; N]) -> Self {
        Self(a.iter().map(|s| s.to_string()).collect())
    }
}

impl Serialize for StringSet {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let m: BTreeMap<&String, BTreeMap<(), ()>> =
            self.0.iter().map(|k| (k, BTreeMap::new())).collect();
        m.serialize(s)
    }
}

impl<'de> Deserialize<'de> for StringSet {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let m: Option<BTreeMap<String, serde::de::IgnoredAny>> = Option::deserialize(d)?;
        Ok(Self(m.unwrap_or_default().into_keys().collect()))
    }
}

/// Go marshals nil slices/maps as `null`; accept that as the empty value.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// These slices are nil in Go whenever they are empty (they come from protobuf
/// repeated fields, `append`, or `Devices = nil`), and nil marshals as `null`.
/// Writing the same bytes keeps the checkpoint CRC equal to the kubelet's.
fn nil_if_empty<T: Serialize, S: Serializer>(v: &Vec<T>, s: S) -> Result<S::Ok, S::Error> {
    (!v.is_empty()).then_some(v).serialize(s)
}

/// `state.ClaimInfoState`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ClaimInfoState {
    /// UID of the resource claim.
    #[serde(rename = "ClaimUID", default)]
    pub claim_uid: String,
    #[serde(rename = "ClaimName", default)]
    pub claim_name: String,
    #[serde(rename = "Namespace", default)]
    pub namespace: String,
    /// Pod UIDs that reference the claim.
    #[serde(rename = "PodUIDs", default)]
    pub pod_uids: StringSet,
    /// All drivers which have allocation results in the claim, even if they
    /// don't provide devices for their results.
    #[serde(rename = "DriverState", default, deserialize_with = "null_default")]
    pub driver_state: BTreeMap<String, DriverState>,
}

// ---------------------------------------------------------------------------
// state/checkpoint.go + checkpointer.go
// ---------------------------------------------------------------------------

pub const CHECKPOINT_API_GROUP: &str = "checkpoint.dra.kubelet.k8s.io";
pub const CHECKPOINT_KIND: &str = "DRACheckpoint";
pub const CHECKPOINT_API_VERSION: &str = "checkpoint.dra.kubelet.k8s.io/v1";

#[derive(Serialize, Deserialize)]
struct CheckpointData {
    #[serde(rename = "kind", default)]
    kind: String,
    #[serde(rename = "apiVersion", default)]
    api_version: String,
    #[serde(
        rename = "ClaimInfoStateList",
        default,
        deserialize_with = "null_default"
    )]
    claim_info_state_list: Vec<ClaimInfoState>,
}

/// `state.Checkpoint`: JSON data plus its IEEE CRC-32.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    #[serde(rename = "Data")]
    data: String,
    #[serde(rename = "Checksum")]
    checksum: u32,
}

/// `crc32.ChecksumIEEE`.
fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

impl Checkpoint {
    /// `state.NewCheckpoint`.
    pub fn new(list: Vec<ClaimInfoState>) -> Result<Self, StateError> {
        let cp = CheckpointData {
            kind: CHECKPOINT_KIND.into(),
            api_version: CHECKPOINT_API_VERSION.into(),
            claim_info_state_list: list,
        };
        let data = serde_json::to_string(&cp).map_err(StateError::Serialize)?;
        Ok(Self {
            checksum: crc32_ieee(data.as_bytes()),
            data,
        })
    }

    /// `VerifyChecksum`.
    pub fn verify_checksum(&self) -> Result<(), StateError> {
        let expected = crc32_ieee(self.data.as_bytes());
        if expected != self.checksum {
            return Err(StateError::CorruptCheckpoint {
                actual: self.checksum as u64,
                expected: expected as u64,
            });
        }
        Ok(())
    }

    /// `GetClaimInfoStateList`.
    pub fn get_claim_info_state_list(&self) -> Result<Vec<ClaimInfoState>, StateError> {
        let d: CheckpointData =
            serde_json::from_str(&self.data).map_err(StateError::Deserialize)?;
        Ok(d.claim_info_state_list)
    }
}

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// `state.Checkpointer` backed by a `checkpointmanager` file store: atomic
/// temp-file + fsync + rename writes, checksum verified on read.
#[derive(Debug)]
pub struct Checkpointer {
    dir: PathBuf,
    name: String,
    lock: Mutex<()>,
}

impl Checkpointer {
    /// `state.NewCheckpointer`.
    pub fn new(state_dir: &str, checkpoint_name: &str) -> Result<Self, String> {
        if checkpoint_name.is_empty() {
            return Err("received empty string instead of checkpointName".into());
        }
        if state_dir.is_empty() {
            return Err("failed to initialize checkpoint manager: empty state dir".into());
        }
        fs::create_dir_all(state_dir)
            .map_err(|e| format!("failed to initialize checkpoint manager: {e}"))?;
        Ok(Self {
            dir: PathBuf::from(state_dir),
            name: checkpoint_name.to_string(),
            lock: Mutex::new(()),
        })
    }

    /// `GetOrCreate`: read the checkpoint or store an empty one if missing.
    pub fn get_or_create(&self) -> Result<Checkpoint, String> {
        let _g = self.lock.lock().unwrap();
        match self.read() {
            Err(StateError::CheckpointNotFound) => {
                let cp = Checkpoint::new(Vec::new())
                    .map_err(|e| format!("failed to create new checkpoint: {e}"))?;
                self.write(&cp)
                    .map_err(|e| format!("failed to store checkpoint {}: {e}", self.name))?;
                Ok(cp)
            }
            Err(e) => Err(format!("failed to get checkpoint {}: {e}", self.name)),
            Ok(cp) => Ok(cp),
        }
    }

    /// `Store`.
    pub fn store(&self, cp: &Checkpoint) -> Result<(), String> {
        let _g = self.lock.lock().unwrap();
        self.write(cp)
            .map_err(|e| format!("could not save checkpoint {}: {e}", self.name))
    }

    fn write(&self, cp: &Checkpoint) -> Result<(), StateError> {
        validate_key(&self.name)?;
        let blob = serde_json::to_vec(cp).map_err(StateError::Serialize)?;
        let tmp = self.dir.join(format!(
            ".{}-{}",
            std::process::id(),
            TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let res = (|| -> std::io::Result<()> {
            let mut f = fs::File::create(&tmp)?;
            f.write_all(&blob)?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp, self.dir.join(&self.name))
        })();
        res.inspect_err(|_| {
            let _ = fs::remove_file(&tmp);
        })?;
        Ok(())
    }

    fn read(&self) -> Result<Checkpoint, StateError> {
        validate_key(&self.name)?;
        let blob = match fs::read(self.dir.join(&self.name)) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(StateError::CheckpointNotFound)
            }
            Err(e) => return Err(e.into()),
        };
        let cp: Checkpoint = serde_json::from_slice(&blob).map_err(StateError::Deserialize)?;
        cp.verify_checksum()?;
        Ok(cp)
    }
}

// ---------------------------------------------------------------------------
// claiminfo.go
// ---------------------------------------------------------------------------

/// `ClaimInfo`: information required to prepare and unprepare a resource
/// claim.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClaimInfo {
    pub state: ClaimInfoState,
    prepared: bool,
}

impl ClaimInfo {
    /// `newClaimInfoFromClaim`: verifies that the kubelet can handle the claim.
    pub fn from_claim(claim: &ResourceClaim) -> Result<Self, String> {
        let allocation = claim
            .status
            .as_ref()
            .and_then(|s| s.allocation.as_ref())
            .ok_or_else(|| "not allocated".to_string())?;
        let mut state = ClaimInfoState {
            claim_uid: claim.metadata.uid.clone(),
            claim_name: claim.metadata.name.clone(),
            namespace: claim.metadata.namespace.clone().unwrap_or_default(),
            ..Default::default()
        };
        for result in &allocation.devices.results {
            state
                .driver_state
                .insert(result.driver.clone(), DriverState::default());
        }
        Ok(Self {
            state,
            prepared: false,
        })
    }

    /// `newClaimInfoFromState`.
    pub fn from_state(state: &ClaimInfoState) -> Self {
        Self {
            state: state.clone(),
            prepared: false,
        }
    }

    /// `addDevice`.
    pub fn add_device(&mut self, driver_name: &str, device: Device) {
        self.state
            .driver_state
            .entry(driver_name.to_string())
            .or_default()
            .devices
            .push(device);
    }

    /// `resetDevices` (pkg/kubelet/cm/dra/claiminfo.go:97-111): clear the
    /// device list for a driver, keeping its `DriverState` entry; no-op if
    /// the driver has no entry.
    pub fn reset_devices(&mut self, driver_name: &str) {
        if let Some(ds) = self.state.driver_state.get_mut(driver_name) {
            ds.devices.clear();
        }
    }

    pub fn add_pod_reference(&mut self, pod_uid: &str) {
        self.state.pod_uids.insert(pod_uid);
    }

    pub fn has_pod_reference(&self, pod_uid: &str) -> bool {
        self.state.pod_uids.has(pod_uid)
    }

    pub fn delete_pod_reference(&mut self, pod_uid: &str) {
        self.state.pod_uids.delete(pod_uid);
    }

    pub fn set_prepared(&mut self) {
        self.prepared = true;
    }

    pub fn is_prepared(&self) -> bool {
        self.prepared
    }
}

fn key(namespace: &str, claim_name: &str) -> String {
    format!("{namespace}/{claim_name}")
}

/// The map guarded by the cache lock; Go's `claimInfoCache.claimInfo` with the
/// methods that require the lock to be held.
#[derive(Debug, Default)]
pub struct ClaimInfoMap {
    claim_info: HashMap<String, ClaimInfo>,
}

impl ClaimInfoMap {
    /// `add`.
    pub fn add(&mut self, info: ClaimInfo) {
        self.claim_info
            .insert(key(&info.state.namespace, &info.state.claim_name), info);
    }

    /// `contains`.
    pub fn contains(&self, claim_name: &str, namespace: &str) -> bool {
        self.claim_info.contains_key(&key(namespace, claim_name))
    }

    /// `get`.
    pub fn get(&self, claim_name: &str, namespace: &str) -> Option<&ClaimInfo> {
        self.claim_info.get(&key(namespace, claim_name))
    }

    /// `get` for callers that mutate the entry in place (Go returns a pointer).
    pub fn get_mut(&mut self, claim_name: &str, namespace: &str) -> Option<&mut ClaimInfo> {
        self.claim_info.get_mut(&key(namespace, claim_name))
    }

    /// `delete`.
    pub fn delete(&mut self, claim_name: &str, namespace: &str) {
        self.claim_info.remove(&key(namespace, claim_name));
    }

    /// `hasPodReference`: whether any claim is referenced by the pod.
    pub fn has_pod_reference(&self, uid: &str) -> bool {
        self.claim_info.values().any(|c| c.has_pod_reference(uid))
    }

    /// `claimsInUse`: number of prepared claims per driver, with the total
    /// under [`DRA_RESOURCE_CLAIMS_IN_USE_ANY_DRIVER`].
    pub fn claims_in_use(&self) -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        let mut total = 0;
        for info in self.claim_info.values().filter(|i| i.is_prepared()) {
            total += 1;
            for driver in info.state.driver_state.keys() {
                *counts.entry(driver.clone()).or_insert(0) += 1;
            }
        }
        counts.insert(DRA_RESOURCE_CLAIMS_IN_USE_ANY_DRIVER.to_string(), total);
        counts
    }

    /// Full cache state as checkpoint input.
    fn state_list(&self) -> Vec<ClaimInfoState> {
        self.claim_info.values().map(|i| i.state.clone()).collect()
    }
}

/// `kubeletmetrics.DRAResourceClaimsInUseAnyDriver`.
pub const DRA_RESOURCE_CLAIMS_IN_USE_ANY_DRIVER: &str = "<any>";

/// `claimInfoCache`: processed resource claims keyed by `namespace/claimname`.
#[derive(Debug)]
pub struct ClaimInfoCache {
    checkpointer: Checkpointer,
    claim_info: RwLock<ClaimInfoMap>,
}

impl ClaimInfoCache {
    /// `newClaimInfoCache`: pre-populated from the checkpoint, if present.
    pub fn new(state_dir: &str, checkpoint_name: &str) -> Result<Self, String> {
        let checkpointer = Checkpointer::new(state_dir, checkpoint_name).map_err(|e| {
            format!("could not initialize checkpoint manager, please drain node and remove DRA state file, err: {e}")
        })?;
        let checkpoint = checkpointer
            .get_or_create()
            .map_err(|e| format!("GetOrCreate() on checkpoint state: {e}"))?;
        let entries = checkpoint
            .get_claim_info_state_list()
            .map_err(|e| format!("GetEntries() on checkpoint: {e}"))?;
        let mut map = ClaimInfoMap::default();
        for entry in &entries {
            map.add(ClaimInfo::from_state(entry));
        }
        Ok(Self {
            checkpointer,
            claim_info: RwLock::new(map),
        })
    }

    /// `withLock`: run `f` holding the write lock.
    pub fn with_lock<R, E>(
        &self,
        f: impl FnOnce(&mut ClaimInfoMap) -> Result<R, E>,
    ) -> Result<R, E> {
        let mut g = self.claim_info.write().unwrap_or_else(|e| e.into_inner());
        f(&mut g)
    }

    /// `withRLock`: run `f` holding the read lock.
    pub fn with_rlock<R, E>(&self, f: impl FnOnce(&ClaimInfoMap) -> Result<R, E>) -> Result<R, E> {
        let g = self.claim_info.read().unwrap_or_else(|e| e.into_inner());
        f(&g)
    }

    /// `syncToCheckpoint`: store the full cache state; caller holds the lock
    /// and passes the guarded map.
    pub fn sync_to_checkpoint(&self, map: &ClaimInfoMap) -> Result<(), String> {
        let cp = Checkpoint::new(map.state_list()).map_err(|e| e.to_string())?;
        self.checkpointer.store(&cp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::resources::dra::{
        AllocationResult, DeviceAllocationResult, DeviceRequestAllocationResult,
        ResourceClaimStatus,
    };

    const NAMESPACE: &str = "test-namespace";
    const DRIVER: &str = "test-driver";
    const CLAIM_NAME: &str = "test-claim";
    const CLAIM_UID: &str = "test-claim-uid";
    const POD_UID: &str = "test-pod-uid";

    /// The two-claim case of `state/checkpointer_test.go`
    /// `TestCheckpointGetOrCreate`: nil slices are `null`, byte for byte.
    #[test]
    fn nil_slices_are_written_as_null() {
        const GO: &str = r#"{"Data":"{\"kind\":\"DRACheckpoint\",\"apiVersion\":\"checkpoint.dra.kubelet.k8s.io/v1\",\"ClaimInfoStateList\":[{\"ClaimUID\":\"067798be-454e-4be4-9047-1aa06aea63f7\",\"ClaimName\":\"example-1\",\"Namespace\":\"default\",\"PodUIDs\":{\"139cdb46-f989-4f17-9561-ca10cfb509a6\":{}},\"DriverState\":{\"test-driver.cdi.k8s.io\":{\"Devices\":[{\"PoolName\":\"worker-1\",\"DeviceName\":\"dev-1\",\"ShareID\":null,\"RequestNames\":[\"test request\"],\"CDIDeviceIDs\":[\"example.com/example=cdi-example\"]}]}}},{\"ClaimUID\":\"4cf8db2d-06c0-7d70-1a51-e59b25b2c16c\",\"ClaimName\":\"example-2\",\"Namespace\":\"default\",\"PodUIDs\":{\"139cdb46-f989-4f17-9561-ca10cfb509a6\":{}},\"DriverState\":{\"test-driver.cdi.k8s.io\":{\"Devices\":[{\"PoolName\":\"worker-1\",\"DeviceName\":\"dev-2\",\"ShareID\":null,\"RequestNames\":null,\"CDIDeviceIDs\":null}]}}}]}","Checksum":2820117767}"#;
        let state = |claim_uid: &str, claim_name: &str, device: Device| ClaimInfoState {
            claim_uid: claim_uid.into(),
            claim_name: claim_name.into(),
            namespace: "default".into(),
            pod_uids: StringSet::from(["139cdb46-f989-4f17-9561-ca10cfb509a6"]),
            driver_state: BTreeMap::from([(
                "test-driver.cdi.k8s.io".to_string(),
                DriverState {
                    devices: vec![device],
                },
            )]),
        };
        let cp = Checkpoint::new(vec![
            state(
                "067798be-454e-4be4-9047-1aa06aea63f7",
                "example-1",
                Device {
                    pool_name: "worker-1".into(),
                    device_name: "dev-1".into(),
                    share_id: None,
                    request_names: vec!["test request".into()],
                    cdi_device_ids: vec!["example.com/example=cdi-example".into()],
                },
            ),
            state(
                "4cf8db2d-06c0-7d70-1a51-e59b25b2c16c",
                "example-2",
                Device {
                    pool_name: "worker-1".into(),
                    device_name: "dev-2".into(),
                    ..Default::default()
                },
            ),
        ])
        .unwrap();
        assert_eq!(serde_json::to_string(&cp).unwrap(), GO);
        assert_eq!(
            serde_json::to_string(&DriverState::default()).unwrap(),
            r#"{"Devices":null}"#
        );
    }

    fn device() -> Device {
        Device {
            pool_name: "test-pool".into(),
            device_name: "test-device".into(),
            request_names: vec!["test-request".into()],
            cdi_device_ids: vec!["test-driver/test=cdi-test-device".into()],
            ..Default::default()
        }
    }

    fn info(pods: &[&str]) -> ClaimInfo {
        let mut i = ClaimInfo {
            state: ClaimInfoState {
                claim_uid: CLAIM_UID.into(),
                claim_name: CLAIM_NAME.into(),
                namespace: NAMESPACE.into(),
                ..Default::default()
            },
            ..Default::default()
        };
        for p in pods {
            i.add_pod_reference(p);
        }
        i
    }

    fn claim(allocated: bool) -> ResourceClaim {
        let mut c: ResourceClaim = serde_json::from_str("{}").unwrap();
        c.metadata.uid = CLAIM_UID.into();
        c.metadata.name = CLAIM_NAME.into();
        c.metadata.namespace = Some(NAMESPACE.into());
        if allocated {
            c.status = Some(ResourceClaimStatus {
                allocation: Some(AllocationResult {
                    devices: DeviceAllocationResult {
                        results: vec![DeviceRequestAllocationResult {
                            request: "test-request".into(),
                            driver: DRIVER.into(),
                            pool: "test-pool".into(),
                            device: "test-device".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    node_selector: None,
                    allocation_timestamp: None,
                }),
                ..Default::default()
            });
        }
        c
    }

    // TestNewClaimInfoFromClaim
    #[test]
    fn new_claim_info_from_claim() {
        let got = ClaimInfo::from_claim(&claim(true)).unwrap();
        let mut want = info(&[]);
        want.state
            .driver_state
            .insert(DRIVER.into(), DriverState::default());
        assert_eq!(got, want);
        // "empty allocation": allocation present without results.
        let mut c = claim(true);
        c.status
            .as_mut()
            .unwrap()
            .allocation
            .as_mut()
            .unwrap()
            .devices = Default::default();
        assert_eq!(ClaimInfo::from_claim(&c).unwrap(), info(&[]));
        // "claim not allocated"
        assert_eq!(
            ClaimInfo::from_claim(&claim(false)).unwrap_err(),
            "not allocated"
        );
    }

    // TestNewClaimInfoFromState
    #[test]
    fn new_claim_info_from_state() {
        let mut st = info(&[]).state;
        st.driver_state.insert(
            DRIVER.into(),
            DriverState {
                devices: vec![device()],
            },
        );
        let got = ClaimInfo::from_state(&st);
        assert_eq!(got.state, st);
        assert!(!got.is_prepared());
    }

    // resetDevices: existing driver keeps its entry with no devices; missing
    // driver is a no-op (claiminfo.go:97-111).
    #[test]
    fn claim_info_reset_devices() {
        let mut i = info(&[]);
        i.add_device(DRIVER, device());
        i.add_device("other-driver", device());
        i.reset_devices(DRIVER);
        assert!(i.state.driver_state.contains_key(DRIVER));
        assert!(i.state.driver_state[DRIVER].devices.is_empty());
        assert_eq!(i.state.driver_state["other-driver"].devices, vec![device()]);
        let before = i.state.clone();
        i.reset_devices("missing");
        assert_eq!(i.state, before);
        let mut empty = info(&[]);
        empty.state.driver_state.clear();
        empty.reset_devices(DRIVER);
        assert!(empty.state.driver_state.is_empty());
    }

    // TestClaimInfoAddDevice
    #[test]
    fn claim_info_add_device() {
        let mut i = info(&[]);
        i.add_device(DRIVER, device());
        assert_eq!(i.state.driver_state[DRIVER].devices, vec![device()]);
        let other = Device {
            device_name: "other".into(),
            ..device()
        };
        i.add_device(DRIVER, other.clone());
        assert_eq!(i.state.driver_state[DRIVER].devices, vec![device(), other]);
    }

    // TestClaimInfoAddPodReference / HasPodReference / DeletePodReference
    #[test]
    fn claim_info_pod_references() {
        let mut i = ClaimInfo::default();
        assert!(!i.has_pod_reference(POD_UID));
        i.add_pod_reference(POD_UID);
        assert!(i.has_pod_reference(POD_UID));
        i.add_pod_reference("second");
        assert_eq!(i.state.pod_uids, StringSet::from([POD_UID, "second"]));
        i.delete_pod_reference("absent");
        assert!(i.has_pod_reference(POD_UID));
        i.delete_pod_reference(POD_UID);
        assert!(!i.has_pod_reference(POD_UID));
        assert!(i.has_pod_reference("second"));
    }

    // TestClaimInfoSetPrepared / IsPrepared
    #[test]
    fn claim_info_prepared() {
        let mut i = ClaimInfo::default();
        assert!(!i.is_prepared());
        i.set_prepared();
        assert!(i.is_prepared());
        i.set_prepared();
        assert!(i.is_prepared());
    }

    // TestNewClaimInfoCache
    #[test]
    fn new_claim_info_cache() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().to_str().unwrap();
        assert!(ClaimInfoCache::new(d, "test-checkpoint").is_ok());
        assert!(ClaimInfoCache::new("", "").is_err());
        assert!(ClaimInfoCache::new(d, "").is_err());
        let bad = dir.path().join("incorrect checkpoint");
        assert!(ClaimInfoCache::new(bad.to_str().unwrap(), "").is_err());
    }

    fn cache() -> (tempfile::TempDir, ClaimInfoCache) {
        let dir = tempfile::tempdir().unwrap();
        let c = ClaimInfoCache::new(dir.path().to_str().unwrap(), "test-checkpoint").unwrap();
        (dir, c)
    }

    // TestClaimInfoCacheWithLock
    #[test]
    fn cache_with_lock() {
        let (_d, c) = cache();
        let r: Result<(), String> = c.with_lock(|_| {
            if c.claim_info.try_write().is_ok() || c.claim_info.try_read().is_ok() {
                return Err("lock succeeded".into());
            }
            Ok(())
        });
        assert!(r.is_ok());
        assert_eq!(c.with_lock(|_| Ok::<_, String>(7)), Ok(7));
        assert_eq!(c.with_lock::<(), _>(|_| Err("boom")), Err("boom"));
    }

    // TestClaimInfoCacheWithRLock
    #[test]
    fn cache_with_rlock() {
        let (_d, c) = cache();
        let r: Result<(), String> = c.with_rlock(|_| {
            if c.claim_info.try_read().is_err() {
                return Err("RLock should allow another RLock".into());
            }
            if c.claim_info.try_write().is_ok() {
                return Err("write lock succeeded under RLock".into());
            }
            Ok(())
        });
        assert!(r.is_ok());
        assert_eq!(c.with_rlock::<(), _>(|_| Err("boom")), Err("boom"));
    }

    // TestClaimInfoCacheAdd / Contains / Get / Delete
    #[test]
    fn cache_add_contains_get_delete() {
        let (_d, c) = cache();
        c.with_lock(|m| {
            assert!(!m.contains(CLAIM_NAME, NAMESPACE));
            assert!(m.get(CLAIM_NAME, NAMESPACE).is_none());
            m.delete(CLAIM_NAME, NAMESPACE); // not in cache: no-op
            let mut i = info(&[]);
            i.set_prepared();
            m.add(i.clone());
            assert!(m.contains(CLAIM_NAME, NAMESPACE));
            assert_eq!(m.get(CLAIM_NAME, NAMESPACE), Some(&i));
            m.get_mut(CLAIM_NAME, NAMESPACE)
                .unwrap()
                .add_pod_reference(POD_UID);
            assert!(m.has_pod_reference(POD_UID));
            m.delete(CLAIM_NAME, NAMESPACE);
            assert!(!m.contains(CLAIM_NAME, NAMESPACE));
            Ok::<_, String>(())
        })
        .unwrap();
    }

    // TestClaimInfoCacheHasPodReference
    #[test]
    fn cache_has_pod_reference() {
        let mut m = ClaimInfoMap::default();
        assert!(!m.has_pod_reference(POD_UID));
        m.add(info(&[POD_UID]));
        assert!(m.has_pod_reference(POD_UID));
        assert!(!m.has_pod_reference("other"));
    }

    // claimsInUse (exercised through TestClaimInfoCacheAdd/Delete metrics)
    #[test]
    fn claims_in_use() {
        let mut m = ClaimInfoMap::default();
        assert_eq!(m.claims_in_use()["<any>"], 0);
        let mut i = info(&[]);
        i.add_device(DRIVER, device());
        i.set_prepared();
        m.add(i);
        let mut unprepared = info(&[]);
        unprepared.state.claim_name = "other".into();
        m.add(unprepared);
        let u = m.claims_in_use();
        assert_eq!(u["<any>"], 1);
        assert_eq!(u[DRIVER], 1);
    }

    // TestSyncToCheckpoint, plus a restore round trip through a new cache.
    #[test]
    fn sync_to_checkpoint_and_restore() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().to_str().unwrap();
        let c = ClaimInfoCache::new(d, "test-checkpoint").unwrap();
        c.with_lock(|m| {
            let mut i = info(&[POD_UID]);
            i.add_device(DRIVER, device());
            i.set_prepared();
            m.add(i);
            c.sync_to_checkpoint(m)
        })
        .unwrap();
        let restored = ClaimInfoCache::new(d, "test-checkpoint").unwrap();
        restored
            .with_rlock(|m| {
                let got = m.get(CLAIM_NAME, NAMESPACE).unwrap();
                assert!(got.has_pod_reference(POD_UID));
                assert_eq!(got.state.driver_state[DRIVER].devices, vec![device()]);
                assert!(!got.is_prepared(), "prepared is not checkpointed");
                Ok::<_, String>(())
            })
            .unwrap();
    }

    #[test]
    fn checkpoint_checksum_and_wire_format() {
        // crc32.ChecksumIEEE("123456789") == 0xCBF43926
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
        let cp = Checkpoint::new(vec![info(&[POD_UID]).state]).unwrap();
        assert!(cp.data.contains(r#""kind":"DRACheckpoint""#));
        assert!(cp.data.contains(r#""PodUIDs":{"test-pod-uid":{}}"#));
        cp.verify_checksum().unwrap();
        let mut bad = cp.clone();
        bad.checksum ^= 1;
        assert!(matches!(
            bad.verify_checksum(),
            Err(StateError::CorruptCheckpoint { .. })
        ));
        // Go-style null slices/maps decode to empty values.
        let list = Checkpoint::new(Vec::new()).unwrap();
        let go = Checkpoint {
            data: r#"{"kind":"DRACheckpoint","apiVersion":"checkpoint.dra.kubelet.k8s.io/v1","ClaimInfoStateList":[{"ClaimUID":"u","ClaimName":"c","Namespace":"n","PodUIDs":null,"DriverState":{"d":{"Devices":[{"PoolName":"p","DeviceName":"x","ShareID":null,"RequestNames":null,"CDIDeviceIDs":["a"]}]}}}]}"#.into(),
            checksum: 0,
        };
        let parsed = go.get_claim_info_state_list().unwrap();
        assert_eq!(
            parsed[0].driver_state["d"].devices[0].cdi_device_ids,
            vec!["a"]
        );
        assert!(list.get_claim_info_state_list().unwrap().is_empty());
    }
}
