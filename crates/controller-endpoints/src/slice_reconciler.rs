//! Port of the EndpointSlice `Reconciler` (#5700)
//! (`staging/src/k8s.io/endpointslice/reconciler.go` and `utils.go`): which
//! slices to create, update and delete so that a Service's slices of one
//! address type hold its desired endpoints, at most
//! `maxEndpointsPerSlice` each, with as little churn as possible.
//!
//! The decision is pure; `endpointslice.rs` performs the writes.

use kubernetes_rs_common::names::simple_name_generator;
use kubernetes_rs_common::resources::endpointslice::{Endpoint, EndpointPort};
use kubernetes_rs_common::resources::{EndpointSlice, Service};
use kubernetes_rs_common::types::OwnerReference;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// `discovery.LabelManagedBy`.
pub const MANAGED_BY_LABEL: &str = "endpointslice.kubernetes.io/managed-by";
/// `discovery.LabelServiceName`.
pub const SERVICE_NAME_LABEL: &str = "kubernetes.io/service-name";
/// `v1.IsHeadlessService`.
pub const HEADLESS_SERVICE_LABEL: &str = "service.kubernetes.io/headless";
/// The controller's `managed-by` value.
pub const CONTROLLER_NAME: &str = "endpointslice-controller.k8s.io";

/// The writes `reconcileByAddressType` hands to `finalize`. A slice to create
/// has `metadata.name` already drawn from its `generateName`.
#[derive(Debug, Default)]
pub struct SlicePlan {
    pub create: Vec<EndpointSlice>,
    pub update: Vec<EndpointSlice>,
    pub delete: Vec<EndpointSlice>,
    /// `unchangedSlices` (utils.go:337-353), for the hints step.
    pub unchanged: Vec<EndpointSlice>,
}

/// The pods' endpoints that serve one set of ports.
pub type PortGroup = (Vec<EndpointPort>, Vec<Endpoint>);

/// `NewPortMapKey` (util/controller_utils.go:161-164): the same ports in any
/// order are the same key.
type PortMapKey = Vec<String>;

fn port_map_key(ports: &[EndpointPort]) -> PortMapKey {
    let mut key: Vec<String> = ports
        .iter()
        .map(|p| serde_json::to_string(p).unwrap_or_default())
        .collect();
    key.sort();
    key
}

/// `hashEndpoint` (util/endpointset.go:36-48): an endpoint is identified by its
/// addresses, hostname and target.
type EndpointKey = (Vec<String>, String, Option<String>, Option<String>);

fn endpoint_key(endpoint: &Endpoint) -> EndpointKey {
    let mut addresses = endpoint.addresses.clone();
    addresses.sort();
    let target = endpoint.target_ref.as_ref();
    (
        addresses,
        endpoint.hostname.clone().unwrap_or_default(),
        target.and_then(|t| t.namespace.clone()),
        target.and_then(|t| t.name.clone()),
    )
}

/// `EndpointsEqualBeyondHash` (util/controller_utils.go:295-321).
///
/// Hints are not compared: the desired endpoints have none, they are
/// reconciled afterwards.
fn endpoints_equal_beyond_hash(a: &Endpoint, b: &Endpoint) -> bool {
    // `semanticIgnoreResourceVersion`.
    let target = |e: &Endpoint| {
        e.target_ref.clone().map(|mut t| {
            t.resource_version = None;
            t
        })
    };
    a.node_name == b.node_name
        && a.zone == b.zone
        && a.conditions == b.conditions
        && target(a) == target(b)
}

/// `ownedBy` (utils.go:158-165).
pub fn owned_by(slice: &EndpointSlice, service: &Service) -> bool {
    slice
        .metadata
        .owner_references
        .iter()
        .flatten()
        .any(|o| o.uid == service.metadata.uid && o.kind == "Service" && o.api_version == "v1")
}

fn is_reserved_label_key(key: &str) -> bool {
    key == SERVICE_NAME_LABEL || key == MANAGED_BY_LABEL || key == HEADLESS_SERVICE_LABEL
}

/// `setEndpointSliceLabels` (utils.go:215-256): the labels the slice should
/// have, and whether the Service's own labels differ from the slice's.
fn set_endpoint_slice_labels(
    slice: Option<&EndpointSlice>,
    service: &Service,
) -> (HashMap<String, String>, bool) {
    let unreserved = |labels: Option<&HashMap<String, String>>| -> HashMap<String, String> {
        labels
            .into_iter()
            .flatten()
            .filter(|(k, _)| !is_reserved_label_key(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    };
    let slice_labels = unreserved(slice.and_then(|s| s.metadata.labels.as_ref()));
    let mut labels = unreserved(service.metadata.labels.as_ref());
    let updated = slice_labels != labels;

    // `isServiceIPSet` (utils.go:373-375).
    let cluster_ip = service.spec.cluster_ip.as_deref().unwrap_or_default();
    if cluster_ip.is_empty() || cluster_ip == "None" {
        labels.insert(HEADLESS_SERVICE_LABEL.to_string(), String::new());
    }
    labels.insert(
        SERVICE_NAME_LABEL.to_string(),
        service.metadata.name.clone(),
    );
    labels.insert(MANAGED_BY_LABEL.to_string(), CONTROLLER_NAME.to_string());
    (labels, updated)
}

/// `newEndpointSlice` (utils.go:126-144), with the name the API server would
/// draw from `generateName` (`getEndpointSlicePrefix`, :147-154).
fn new_endpoint_slice(
    service: &Service,
    address_type: &str,
    ports: Vec<EndpointPort>,
) -> EndpointSlice {
    let prefix = format!("{}-", service.metadata.name);
    let mut slice = EndpointSlice::new(simple_name_generator(&prefix), address_type);
    slice.metadata.generate_name = Some(prefix);
    slice.metadata.namespace = service.metadata.namespace.clone();
    slice.metadata.labels = Some(set_endpoint_slice_labels(None, service).0);
    slice.metadata.owner_references = Some(vec![OwnerReference {
        api_version: "v1".to_string(),
        kind: "Service".to_string(),
        name: service.metadata.name.clone(),
        uid: service.metadata.uid.clone(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }]);
    slice.ports = ports;
    slice.endpoints = Vec::new();
    slice
}

/// `placeholderSliceCompare` (reconciler.go:381-403).
fn is_placeholder(slice: &EndpointSlice, placeholder: &EndpointSlice) -> bool {
    slice.address_type == placeholder.address_type
        && slice.ports.is_empty()
        && slice.endpoints.is_empty()
        && slice.metadata.namespace == placeholder.metadata.namespace
        && slice.metadata.labels == placeholder.metadata.labels
}

/// `reconcileByPortMapping` (reconciler.go:503-648) for the slices and desired
/// endpoints of one set of ports.
fn reconcile_by_port_mapping(
    service: &Service,
    address_type: &str,
    ports: &[EndpointPort],
    existing: Vec<EndpointSlice>,
    mut desired: BTreeMap<EndpointKey, Endpoint>,
    max_endpoints: usize,
    plan: &mut SlicePlan,
) {
    let mut slices: BTreeMap<String, EndpointSlice> = BTreeMap::new();
    let mut unchanged: BTreeSet<String> = BTreeSet::new();
    let mut to_update: BTreeSet<String> = BTreeSet::new();
    let mut to_delete: BTreeSet<String> = BTreeSet::new();

    // 1. Drop the endpoints no longer desired, update the ones that changed.
    for mut slice in existing {
        let name = slice.metadata.name.clone();
        let mut kept = Vec::with_capacity(slice.endpoints.len());
        let mut endpoint_updated = false;
        for endpoint in &slice.endpoints {
            if let Some(got) = desired.remove(&endpoint_key(endpoint)) {
                endpoint_updated |= !endpoints_equal_beyond_hash(&got, endpoint);
                kept.push(got);
            }
        }
        let (labels, labels_changed) = set_endpoint_slice_labels(Some(&slice), service);
        if endpoint_updated || slice.endpoints.len() != kept.len() {
            if kept.is_empty() {
                to_delete.insert(name.clone());
            } else {
                slice.endpoints = kept;
                slice.metadata.labels = Some(labels);
                to_update.insert(name.clone());
            }
        } else if labels_changed {
            slice.metadata.labels = Some(labels);
            to_update.insert(name.clone());
        } else {
            unchanged.insert(name.clone());
        }
        slices.insert(name, slice);
    }

    let mut desired = desired.into_values().peekable();

    // 2. Fill up the slices already marked for update, the fullest first.
    let mut fill: Vec<(usize, String)> = to_update
        .iter()
        .map(|name| (slices[name].endpoints.len(), name.clone()))
        .collect();
    fill.sort_by_key(|(len, _)| std::cmp::Reverse(*len));
    for (_, name) in fill {
        if let Some(slice) = slices.get_mut(&name) {
            let room = max_endpoints.saturating_sub(slice.endpoints.len());
            slice.endpoints.extend(desired.by_ref().take(room));
        }
    }

    // 3. Put what is left into one unchanged slice with room, else new slices.
    let mut left: Vec<Endpoint> = desired.collect();
    while !left.is_empty() {
        let mut slice_to_fill = None;
        if left.len() < max_endpoints {
            // `getSliceToFill` (utils.go:170-184): the one closest to full.
            slice_to_fill = unchanged
                .iter()
                .filter_map(|name| {
                    let room =
                        max_endpoints.checked_sub(left.len() + slices[name].endpoints.len())?;
                    (room < max_endpoints).then_some((room, name.clone()))
                })
                .min()
                .map(|(_, name)| name);
        }
        match slice_to_fill.and_then(|name| slices.get_mut(&name)) {
            Some(slice) => {
                let room = max_endpoints.saturating_sub(slice.endpoints.len());
                slice.endpoints.extend(left.drain(..room.min(left.len())));
                unchanged.remove(&slice.metadata.name);
                to_update.insert(slice.metadata.name.clone());
            }
            None => {
                let mut slice = new_endpoint_slice(service, address_type, ports.to_vec());
                slice.endpoints = left.drain(..max_endpoints.min(left.len())).collect();
                plan.create.push(slice);
            }
        }
    }

    for (name, slice) in slices {
        if to_update.contains(&name) {
            plan.update.push(slice);
        } else if to_delete.contains(&name) {
            plan.delete.push(slice);
        } else {
            plan.unchanged.push(slice);
        }
    }
}

/// `reconcileByAddressType` (reconciler.go:171-362) followed by the recycling
/// half of `finalize` (:413-437).
///
/// `existing` are the controller's slices of `address_type` for the Service;
/// `desired` are the endpoints of its pods, one entry per pod port mapping
/// (entries with the same ports are merged).
pub fn reconcile_address_type(
    service: &Service,
    address_type: &str,
    existing: Vec<EndpointSlice>,
    desired: Vec<PortGroup>,
    max_endpoints: usize,
    hints: impl FnOnce(&mut SlicePlan),
) -> SlicePlan {
    // `maxEndpointsPerSlice` is validated to 1..=1000; never loop on 0.
    let max_endpoints = max_endpoints.max(1);
    let existing_count = existing.len();
    let mut plan = SlicePlan::default();

    let mut existing_by_ports: BTreeMap<PortMapKey, Vec<EndpointSlice>> = BTreeMap::new();
    for slice in existing {
        if owned_by(&slice, service) {
            existing_by_ports
                .entry(port_map_key(&slice.ports))
                .or_default()
                .push(slice);
        } else {
            plan.delete.push(slice);
        }
    }

    let mut desired_by_ports: BTreeMap<
        PortMapKey,
        (Vec<EndpointPort>, BTreeMap<EndpointKey, Endpoint>),
    > = BTreeMap::new();
    for (ports, endpoints) in desired {
        let group = desired_by_ports
            .entry(port_map_key(&ports))
            .or_insert_with(|| (ports, BTreeMap::new()));
        group
            .1
            .extend(endpoints.into_iter().map(|e| (endpoint_key(&e), e)));
    }

    for (key, (ports, endpoints)) in desired_by_ports {
        let slices = existing_by_ports.remove(&key).unwrap_or_default();
        reconcile_by_port_mapping(
            service,
            address_type,
            &ports,
            slices,
            endpoints,
            max_endpoints,
            &mut plan,
        );
    }
    // Sets of ports nobody serves any more.
    plan.delete
        .extend(existing_by_ports.into_values().flatten());

    // With no slice left there must be a placeholder (:269-283).
    if existing_count == plan.delete.len() && plan.create.is_empty() {
        let placeholder = new_endpoint_slice(service, address_type, Vec::new());
        if plan.delete.len() == 1 && is_placeholder(&plan.delete[0], &placeholder) {
            plan.unchanged.append(&mut plan.delete);
        } else {
            plan.create.push(placeholder);
        }
    }

    // Topology hints (:290-348) come before the recycling in `finalize`.
    hints(&mut plan);
    recycle(service, &mut plan);
    plan
}

/// `finalize` (reconciler.go:413-437): a slice that would be created takes over
/// one that would be deleted, turning two writes into one update.
fn recycle(service: &Service, plan: &mut SlicePlan) {
    let mut i = 0;
    while i < plan.delete.len() {
        let Some(last) = plan.create.last() else {
            break;
        };
        let old = &plan.delete[i];
        if old.address_type != last.address_type || !owned_by(old, service) {
            i += 1;
            continue;
        }
        let old = plan.delete.remove(i);
        if let Some(mut slice) = plan.create.pop() {
            // The API server keeps the stored identity of an update that names
            // none; storage does not, so carry it over.
            slice.metadata.name = old.metadata.name;
            slice.metadata.generate_name = old.metadata.generate_name;
            slice.metadata.uid = old.metadata.uid;
            slice.metadata.creation_timestamp = old.metadata.creation_timestamp;
            slice.metadata.resource_version = old.metadata.resource_version;
            slice.metadata.generation = old.metadata.generation;
            plan.update.push(slice);
        }
    }
}
