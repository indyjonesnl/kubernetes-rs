//! Port of pkg/controller/endpointslicemirroring/reconciler.go and
//! reconciler_helpers.go.

use super::events::{INVALID_IP_ADDRESS, TOO_MANY_ADDRESSES_TO_MIRROR};
use super::metrics::{self, EfficiencyInfo};
use super::utils::{
    address_to_endpoint, endpoint_slice_ports, new_endpoint_slice, ANNOTATIONS_NOT_MIRRORED,
};
use crate::endpointslice::{MANAGED_BY_LABEL, SERVICE_NAME_LABEL};
use crate::endpointslice_tracker::EndpointSliceTracker;
use crate::repack::repack_subsets;
use anyhow::{anyhow, Result};
use kubernetes_rs_common::names::simple_name_generator;
use kubernetes_rs_common::resources::endpointslice::{Endpoint, EndpointPort};
use kubernetes_rs_common::resources::event::{EventSource, EventType};
use kubernetes_rs_common::resources::service_account::ObjectReference;
use kubernetes_rs_common::resources::{EndpointSlice, Endpoints};
use kubernetes_rs_controller_support::pod_creation::is_namespace_terminating_rejection;
use kubernetes_rs_storage::{build_key, EventRecorder, Storage};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tracing::{info, warn};

/// The event source component (`NewController`).
const EVENT_SOURCE: &str = "endpoint-slice-mirroring-controller";

/// `addrTypePortMapKey`: the address type and the port set, in any order.
type AddrTypePortMapKey = (String, Vec<String>);

fn addr_type_port_map_key(ports: &[EndpointPort], address_type: &str) -> AddrTypePortMapKey {
    let mut key: Vec<String> = ports
        .iter()
        .map(|p| serde_json::to_string(p).unwrap_or_default())
        .collect();
    key.sort();
    (address_type.to_string(), key)
}

/// `endpointHashObj` (staging/src/k8s.io/endpointslice/util/endpointset.go):
/// addresses, hostname, target namespace and name.
type EndpointKey = (Vec<String>, String, String, String);

/// `EndpointSet`.
type EndpointSet = BTreeMap<EndpointKey, Endpoint>;

fn endpoint_key(endpoint: &Endpoint) -> EndpointKey {
    let mut addresses = endpoint.addresses.clone();
    addresses.sort();
    let target = endpoint.target_ref.as_ref();
    (
        addresses,
        endpoint.hostname.clone().unwrap_or_default(),
        target.and_then(|t| t.namespace.clone()).unwrap_or_default(),
        target.and_then(|t| t.name.clone()).unwrap_or_default(),
    )
}

/// `EndpointsEqualBeyondHash` (util/controller_utils.go).
fn endpoints_equal_beyond_hash(a: &Endpoint, b: &Endpoint) -> bool {
    let conditions = |e: &Endpoint| {
        e.conditions
            .as_ref()
            .map(|c| (c.ready, c.serving, c.terminating))
            .unwrap_or_default()
    };
    let target = |e: &Endpoint| {
        e.target_ref.clone().map(|mut t| {
            t.resource_version = None;
            t
        })
    };
    a.node_name == b.node_name
        && a.zone == b.zone
        && conditions(a) == conditions(b)
        && target(a) == target(b)
}

/// `slicesByAction`.
#[derive(Debug, Default)]
pub struct SlicesByAction {
    pub to_create: Vec<EndpointSlice>,
    pub to_update: Vec<EndpointSlice>,
    pub to_delete: Vec<EndpointSlice>,
}

/// `totalsByAction`.
#[derive(Debug, Default, Clone, Copy)]
struct TotalsByAction {
    added: usize,
    updated: usize,
    removed: usize,
}

/// `recycleSlices`: replace creates with updates of slices of the same address
/// type that would otherwise be deleted.
///
/// Upstream finds the create to drop by name, and every create has the empty
/// name, so with two address types it can drop the other family's create. Here
/// the create that is turned into an update is the one removed.
///
/// A deliberate fix of an upstream bug (`removeSlice`, reconciler_helpers.go:121):
/// on stock kube-controller-manager it leaves mirrored slices stale. Reported as
/// kubernetes/kubernetes issue 145285, with the same fix proposed in PR 145286.
pub fn recycle_slices(slices: &mut SlicesByAction) {
    let mut creates = Vec::new();
    for mut slice in std::mem::take(&mut slices.to_create) {
        let recyclable = slices
            .to_delete
            .iter()
            .position(|d| d.address_type == slice.address_type);
        match recyclable {
            Some(i) => {
                slice.metadata.name = slices.to_delete.remove(i).metadata.name;
                slices.to_update.push(slice);
            }
            None => creates.push(slice),
        }
    }
    slices.to_create = creates;
}

/// `totalChanges`: what it takes to turn `existing` into `desired`.
fn total_changes(existing: &EndpointSlice, desired: &EndpointSet) -> TotalsByAction {
    let mut totals = TotalsByAction::default();
    let mut matches = 0;
    for endpoint in &existing.endpoints {
        match desired.get(&endpoint_key(endpoint)) {
            None => totals.removed += 1,
            Some(wanted) => {
                matches += 1;
                if !endpoints_equal_beyond_hash(wanted, endpoint) {
                    totals.updated += 1;
                }
            }
        }
    }
    totals.added = desired.len().saturating_sub(matches);
    totals
}

/// `needRebuildExistingSlices`: the slice belongs to an earlier Endpoints of
/// the same name.
fn needs_rebuild(endpoints: &Endpoints, existing: &EndpointSlice) -> bool {
    existing
        .metadata
        .owner_references
        .iter()
        .flatten()
        .any(|o| {
            o.kind == "Endpoints"
                && o.name == endpoints.metadata.name
                && o.uid != endpoints.metadata.uid
        })
}

/// Whether the slice already carries the labels and annotations a new one
/// would get. Go's `Semantic.DeepEqual` treats a nil and an empty map alike.
fn metadata_matches(endpoints: &Endpoints, existing: &EndpointSlice) -> bool {
    let mut labels = existing.metadata.labels.clone().unwrap_or_default();
    labels.remove(MANAGED_BY_LABEL);
    labels.remove(SERVICE_NAME_LABEL);
    let mut annotations = endpoints.metadata.annotations.clone().unwrap_or_default();
    annotations.retain(|k, _| !ANNOTATIONS_NOT_MIRRORED.contains(&k.as_str()));
    endpoints.metadata.labels.clone().unwrap_or_default() == labels
        && existing.metadata.annotations.clone().unwrap_or_default() == annotations
}

/// `reconciler`.
pub struct Reconciler<S: Storage> {
    storage: Arc<S>,
    pub tracker: Arc<EndpointSliceTracker>,
    recorder: EventRecorder<S>,
    max_endpoints_per_subset: usize,
    metrics_cache: metrics::Cache,
}

impl<S: Storage> Reconciler<S> {
    pub fn new(
        storage: Arc<S>,
        tracker: Arc<EndpointSliceTracker>,
        max_endpoints_per_subset: usize,
    ) -> Self {
        metrics::register_metrics();
        Self {
            recorder: EventRecorder::new(Arc::clone(&storage)),
            storage,
            tracker,
            max_endpoints_per_subset,
            metrics_cache: metrics::Cache::new(max_endpoints_per_subset),
        }
    }

    /// Recording an event must not fail the sync.
    async fn event(&self, endpoints: &Endpoints, reason: &str, message: &str) {
        let involved = ObjectReference {
            kind: Some("Endpoints".to_string()),
            api_version: Some("v1".to_string()),
            namespace: endpoints.metadata.namespace.clone(),
            name: Some(endpoints.metadata.name.clone()),
            uid: Some(endpoints.metadata.uid.clone()),
            resource_version: endpoints.metadata.resource_version.clone(),
            ..Default::default()
        };
        let source = EventSource {
            component: EVENT_SOURCE.to_string(),
            host: None,
        };
        if let Err(e) = self
            .recorder
            .event(&involved, &source, EventType::Warning, reason, message)
            .await
        {
            warn!("Failed to record {reason} event: {e}");
        }
    }

    /// `reconcile`: create, update and delete slices until they represent the
    /// addresses of `endpoints`.
    pub async fn reconcile(
        &self,
        endpoints: &Endpoints,
        existing: Vec<EndpointSlice>,
    ) -> Result<()> {
        // `desiredCalc`.
        let mut desired: BTreeMap<AddrTypePortMapKey, (Vec<EndpointPort>, EndpointSet)> =
            BTreeMap::new();
        let mut invalid = 0;
        let mut skipped = 0;
        let max = self.max_endpoints_per_subset;

        for subset in repack_subsets(&endpoints.subsets) {
            let ports = endpoint_slice_ports(subset.ports.as_deref().unwrap_or_default());
            // `initPorts`: both address types exist, possibly empty.
            for address_type in [
                crate::address_type::ADDRESS_TYPE_IPV4,
                crate::address_type::ADDRESS_TYPE_IPV6,
            ] {
                desired
                    .entry(addr_type_port_map_key(&ports, address_type))
                    .or_insert_with(|| (ports.clone(), EndpointSet::new()));
            }

            let ready = subset.addresses.iter().flatten().map(|a| (a, true));
            let not_ready = subset
                .not_ready_addresses
                .iter()
                .flatten()
                .map(|a| (a, false));
            let mut total = 0;
            let mut added = 0;
            for (address, is_ready) in ready.chain(not_ready) {
                total += 1;
                if added >= max {
                    continue;
                }
                let Some((endpoint, address_type)) = address_to_endpoint(address, is_ready) else {
                    invalid += 1;
                    info!(
                        "Address {:?} in Endpoints {}/{} is not a valid IP, it will not be mirrored to an EndpointSlice",
                        address.ip,
                        endpoints.metadata.namespace.as_deref().unwrap_or_default(),
                        endpoints.metadata.name
                    );
                    continue;
                };
                if let Some((_, set)) =
                    desired.get_mut(&addr_type_port_map_key(&ports, address_type))
                {
                    set.insert(endpoint_key(&endpoint), endpoint);
                    added += 1;
                }
            }
            skipped += total - added;
        }

        metrics::ADDRESSES_SKIPPED_PER_SYNC
            .with_label_values::<&str>(&[])
            .observe(skipped as f64);
        if invalid > 0 {
            let message =
                format!("Skipped {invalid} invalid IP addresses when mirroring to EndpointSlices");
            self.event(endpoints, INVALID_IP_ADDRESS, &message).await;
        }
        if skipped > invalid {
            let message = format!(
                "A max of {max} addresses can be mirrored to EndpointSlices per Endpoints subset. {skipped} addresses were skipped"
            );
            self.event(endpoints, TOO_MANY_ADDRESSES_TO_MIRROR, &message)
                .await;
        }

        // `endpointSlicesByKey`.
        let mut existing_by_key: HashMap<AddrTypePortMapKey, Vec<EndpointSlice>> = HashMap::new();
        for slice in existing {
            existing_by_key
                .entry(addr_type_port_map_key(&slice.ports, &slice.address_type))
                .or_default()
                .push(slice);
        }

        let mut slices = SlicesByAction::default();
        let mut totals = TotalsByAction::default();
        let mut efficiency = Vec::new();
        for (key, (ports, wanted)) in desired {
            let current = existing_by_key.remove(&key).unwrap_or_default();
            let count = current.len();
            let num_endpoints = wanted.len();
            let (actions, changes) =
                self.reconcile_by_port_mapping(endpoints, current, wanted, ports, &key.0);
            efficiency.push(EfficiencyInfo {
                endpoints: num_endpoints,
                slices: (count + actions.to_create.len()).saturating_sub(actions.to_delete.len()),
            });
            slices.to_create.extend(actions.to_create);
            slices.to_update.extend(actions.to_update);
            slices.to_delete.extend(actions.to_delete);
            totals.added += changes.added;
            totals.updated += changes.updated;
            totals.removed += changes.removed;
        }
        // Port sets that are no longer wanted.
        slices
            .to_delete
            .extend(existing_by_key.into_values().flatten());

        for (histogram, value) in [
            (&metrics::ENDPOINTS_ADDED_PER_SYNC, totals.added),
            (&metrics::ENDPOINTS_UPDATED_PER_SYNC, totals.updated),
            (&metrics::ENDPOINTS_REMOVED_PER_SYNC, totals.removed),
        ] {
            histogram
                .with_label_values::<&str>(&[])
                .observe(value as f64);
        }
        self.metrics_cache.update_endpoint_port_cache(
            (
                endpoints.metadata.namespace.clone().unwrap_or_default(),
                endpoints.metadata.name.clone(),
            ),
            efficiency,
        );

        self.finalize(endpoints, slices).await
    }

    /// `reconcileByPortMapping`: at most one slice per port map.
    fn reconcile_by_port_mapping(
        &self,
        endpoints: &Endpoints,
        mut existing: Vec<EndpointSlice>,
        desired: EndpointSet,
        ports: Vec<EndpointPort>,
        address_type: &str,
    ) -> (SlicesByAction, TotalsByAction) {
        let mut slices = SlicesByAction::default();
        let mut totals = TotalsByAction::default();

        if desired.is_empty() {
            totals.removed = existing.iter().map(|s| s.endpoints.len()).sum();
            slices.to_delete = existing;
            return (slices, totals);
        }

        let mut current = None;
        if existing.is_empty() {
            totals.added = desired.len();
        } else {
            // Keep the first slice, delete the others.
            slices.to_delete = existing.split_off(1);
            let first = existing.remove(0);
            totals = total_changes(&first, &desired);
            if totals.added == 0
                && totals.updated == 0
                && totals.removed == 0
                && metadata_matches(endpoints, &first)
                && !needs_rebuild(endpoints, &first)
            {
                if !self.tracker.has(&first) {
                    self.tracker.update(&first);
                }
                return (slices, totals);
            }
            current = Some(first);
        }

        let name = current.as_ref().map(|s| s.metadata.name.as_str());
        let mut slice = new_endpoint_slice(endpoints, ports, address_type, name);
        slice.endpoints = desired
            .into_values()
            .take(self.max_endpoints_per_subset)
            .collect();
        match current {
            Some(current) => {
                // Keep the stored identity; the update itself is
                // unconditional, as upstream's is.
                slice.metadata.uid = current.metadata.uid;
                slice.metadata.creation_timestamp = current.metadata.creation_timestamp;
                slice.metadata.generation = current.metadata.generation;
                slices.to_update.push(slice);
            }
            None => slices.to_create.push(slice),
        }
        (slices, totals)
    }

    /// `finalize`.
    async fn finalize(&self, endpoints: &Endpoints, mut slices: SlicesByAction) -> Result<()> {
        recycle_slices(&mut slices);
        let namespace = endpoints.metadata.namespace.as_deref().unwrap_or_default();
        let name = &endpoints.metadata.name;
        let key = |slice: &str| build_key("endpointslices", Some(namespace), slice);
        let changes = |operation: &str| {
            metrics::ENDPOINT_SLICE_CHANGES
                .with_label_values(&[operation])
                .inc()
        };

        // No new slices while the Endpoints is being deleted.
        if endpoints.metadata.deletion_timestamp.is_none() {
            for mut slice in slices.to_create {
                // The name the API server would generate from `generateName`:
                // the storage key needs it up front.
                if slice.metadata.name.is_empty() {
                    let prefix = slice.metadata.generate_name.clone().unwrap_or_default();
                    slice.metadata.name = simple_name_generator(&prefix);
                }
                slice.metadata.ensure_uid();
                match self
                    .storage
                    .create(&key(&slice.metadata.name), &slice)
                    .await
                {
                    Ok(created) => {
                        self.tracker.update(&created);
                        changes("create");
                    }
                    // A terminating namespace rejects every create: drop it.
                    Err(e) if is_namespace_terminating_rejection(&e) => return Ok(()),
                    Err(e) => {
                        return Err(anyhow!(
                            "failed to create EndpointSlice for Endpoints {namespace}/{name}: {e}"
                        ))
                    }
                }
            }
        }

        for slice in slices.to_update {
            let slice_name = &slice.metadata.name;
            let updated = self
                .storage
                .update(&key(slice_name), &slice)
                .await
                .map_err(|e| {
                    anyhow!(
                        "failed to update {slice_name} EndpointSlice for Endpoints {namespace}/{name}: {e}"
                    )
                })?;
            self.tracker.update(&updated);
            changes("update");
        }

        for slice in slices.to_delete {
            let slice_name = &slice.metadata.name;
            self.storage.delete(&key(slice_name)).await.map_err(|e| {
                anyhow!(
                    "failed to delete {slice_name} EndpointSlice for Endpoints {namespace}/{name}: {e}"
                )
            })?;
            self.tracker.expect_deletion(&slice);
            changes("delete");
        }
        Ok(())
    }

    /// `deleteEndpoints`: every delete is attempted.
    pub async fn delete_endpoints(
        &self,
        namespace: &str,
        name: &str,
        slices: Vec<EndpointSlice>,
    ) -> Result<()> {
        self.metrics_cache
            .delete_endpoints(&(namespace.to_string(), name.to_string()));
        let total = slices.len();
        let mut errors = Vec::new();
        for slice in slices {
            let key = build_key("endpointslices", Some(namespace), &slice.metadata.name);
            if let Err(e) = self.storage.delete(&key).await {
                errors.push(e.to_string());
            }
        }
        match errors.first() {
            None => Ok(()),
            Some(first) => Err(anyhow!(
                "error(s) deleting {}/{total} EndpointSlices for {namespace}/{name} Endpoints, including: {first}",
                errors.len()
            )),
        }
    }
}
