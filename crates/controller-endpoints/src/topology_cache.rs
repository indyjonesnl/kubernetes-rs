//! Port of `staging/src/k8s.io/endpointslice/topologycache/`
//! (`topologycache.go`, `sliceinfo.go`, `utils.go`, `event.go`): the zone
//! hints of the `service.kubernetes.io/topology-mode: Auto` annotation,
//! allocated in proportion to each zone's allocatable CPU.

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::endpointslice::{Endpoint, EndpointHints, ForZone};
use kubernetes_rs_common::resources::{EndpointSlice, EventType, Node};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

/// `overloadThreshold`: the maximum overload of an individual endpoint.
const OVERLOAD_THRESHOLD: f64 = 0.2;

const NO_ZONE_SPECIFIED: &str = "One or more endpoints do not have a zone specified";
const NO_ALLOCATED_HINTS_FOR_ZONES: &str = "No hints allocated for zones";
const HINTS_ENABLED: &str = "Topology Aware Hints has been enabled";
pub const HINTS_DISABLED: &str = "Topology Aware Hints has been disabled";
const INSUFFICIENT_NODE_INFO: &str =
    "Insufficient Node information: allocatable CPU or zone not specified on one or more nodes";
const NODES_READY_IN_ONE_ZONE_ONLY: &str = "Nodes only ready in one zone";
const INSUFFICIENT_NUMBER_OF_ENDPOINTS: &str = "Insufficient number of endpoints";
const MIN_ALLOCATION_EXCEEDS_THRESHOLD: &str = "Unable to allocate minimum required endpoints to each zone without exceeding overload threshold";

/// `EventBuilder`.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub event_type: EventType,
    pub reason: &'static str,
    pub message: String,
}

impl Event {
    /// A `TopologyAwareHintsDisabled` Warning, `FormatWithAddressType`.
    pub fn disabled(message: &str, address_type: &str) -> Self {
        Event {
            event_type: EventType::Warning,
            reason: "TopologyAwareHintsDisabled",
            message: format!("{message}, addressType: {address_type}"),
        }
    }
}

/// `SliceInfo`.
#[derive(Debug, Default)]
pub struct SliceInfo {
    pub service_key: String,
    pub address_type: String,
    pub to_create: Vec<EndpointSlice>,
    pub to_update: Vec<EndpointSlice>,
    pub unchanged: Vec<EndpointSlice>,
}

/// Endpoints per zone.
type EndpointZoneInfo = BTreeMap<String, i64>;

struct Allocation {
    maximum: i64,
    minimum: i64,
    desired: f64,
}

#[derive(Default)]
struct Inner {
    /// `None` while the Node information is insufficient.
    cpu_ratios_by_zone: Option<BTreeMap<String, f64>>,
    endpoints_by_service: HashMap<String, HashMap<String, EndpointZoneInfo>>,
    hints_populated_by_service: BTreeSet<String>,
}

/// `TopologyCache`: the distribution of Nodes and endpoints across zones.
#[derive(Default)]
pub struct TopologyCache {
    inner: Mutex<Inner>,
}

fn ready(endpoint: &Endpoint) -> bool {
    endpoint.conditions.as_ref().and_then(|c| c.ready) == Some(true)
}

fn zone_hint(zone: &str) -> Option<EndpointHints> {
    Some(EndpointHints {
        for_zones: Some(vec![ForZone {
            name: zone.to_string(),
        }]),
        for_nodes: None,
    })
}

/// `isNodeReady`.
pub fn is_node_ready(node: &Node) -> bool {
    node.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|c| c.iter().find(|c| c.condition_type == "Ready"))
        .is_some_and(|c| c.status == "True")
}

/// `hasExcludedLabels`: control plane nodes add no capacity.
fn has_excluded_labels(node: &Node) -> bool {
    node.metadata.labels.as_ref().is_some_and(|l| {
        l.contains_key("node-role.kubernetes.io/control-plane")
            || l.contains_key("node-role.kubernetes.io/master")
    })
}

impl TopologyCache {
    /// `SetNodes`.
    pub fn set_nodes<'a>(&self, nodes: impl IntoIterator<Item = &'a Node>) {
        let mut cpu_by_zone: BTreeMap<String, i128> = BTreeMap::new();
        let mut sufficient = true;
        for node in nodes {
            if has_excluded_labels(node) || !is_node_ready(node) {
                continue;
            }
            let cpu = node
                .status
                .as_ref()
                .and_then(|s| s.allocatable.as_ref())
                .and_then(|a| a.get("cpu"))
                .and_then(|q| Quantity::parse(q).ok())
                .map_or(0, |q| q.milli_value());
            let zone = node
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("topology.kubernetes.io/zone"))
                .filter(|z| !z.is_empty());
            // One Node without the information disables hints altogether.
            match zone {
                Some(zone) if cpu != 0 => *cpu_by_zone.entry(zone.clone()).or_default() += cpu,
                _ => {
                    sufficient = false;
                    break;
                }
            }
        }
        let total: i128 = cpu_by_zone.values().sum();
        let ratios = (total != 0 && sufficient && cpu_by_zone.len() >= 2).then(|| {
            cpu_by_zone
                .into_iter()
                .map(|(zone, cpu)| (zone, cpu as f64 / total as f64))
                .collect()
        });
        self.inner.lock().unwrap().cpu_ratios_by_zone = ratios;
    }

    /// `GetOverloadedServices`.
    pub fn get_overloaded_services(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        inner
            .endpoints_by_service
            .iter()
            .filter(|(_, by_type)| {
                by_type
                    .values()
                    .any(|ezi| service_overloaded(ezi, inner.cpu_ratios_by_zone.as_ref()))
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// `HasPopulatedHints`.
    pub fn has_populated_hints(&self, service_key: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.hints_populated_by_service.contains(service_key)
    }

    /// `RemoveHints`.
    pub fn remove_hints(&self, service_key: &str, address_type: &str) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(by_type) = inner.endpoints_by_service.get_mut(service_key) {
            by_type.remove(address_type);
            if by_type.is_empty() {
                inner.endpoints_by_service.remove(service_key);
            }
        }
        inner.hints_populated_by_service.remove(service_key);
    }

    /// `getAllocations`: the endpoints each zone should get, or why hints
    /// cannot be given.
    fn get_allocations(&self, endpoints: i64) -> Result<BTreeMap<String, Allocation>, String> {
        let inner = self.inner.lock().unwrap();
        let Some(ratios) = &inner.cpu_ratios_by_zone else {
            return Err(INSUFFICIENT_NODE_INFO.to_string());
        };
        if ratios.len() < 2 {
            return Err(NODES_READY_IN_ONE_ZONE_ONLY.to_string());
        }
        let counts = format!("({endpoints} endpoints, {} zones)", ratios.len());
        if ratios.len() as i64 > endpoints {
            return Err(format!("{INSUFFICIENT_NUMBER_OF_ENDPOINTS} {counts}"));
        }
        let mut remaining = endpoints;
        let mut allocations = BTreeMap::new();
        for (zone, ratio) in ratios {
            let desired = ratio * endpoints as f64;
            let minimum = (desired * (1.0 / (1.0 + OVERLOAD_THRESHOLD))).ceil() as i64;
            remaining -= minimum;
            if remaining < 0 {
                return Err(format!("{MIN_ALLOCATION_EXCEEDS_THRESHOLD} {counts}"));
            }
            allocations.insert(
                zone.clone(),
                Allocation {
                    minimum,
                    maximum: 0,
                    desired: desired.max(minimum as f64),
                },
            );
        }
        for allocation in allocations.values_mut() {
            allocation.maximum = allocation.minimum + remaining;
        }
        Ok(allocations)
    }

    /// `AddHints`: hints for the slices to create and update; unchanged slices
    /// whose hints no longer fit join the update list.
    pub fn add_hints(&self, si: &mut SliceInfo) -> Vec<Event> {
        let allocations = match self.get_allocations(total_ready_endpoints(si)) {
            Ok(allocations) => allocations,
            Err(message) => return self.disable(si, &message),
        };
        let mut allocated = allocated_hints_by_zone(si, &allocations);

        // Step 1: same-zone hints for all endpoints as a starting point.
        // An unready endpoint keeps the hints it has: upstream's
        // `endpoint.Hints = nil` (topologycache.go:113-116, and utils.go:84-87 in
        // `redistributeHints`) assigns to the `range` copy, not to
        // `slice.Endpoints[i]`, so it changes nothing.
        for slice in si.to_create.iter_mut().chain(si.to_update.iter_mut()) {
            for endpoint in slice.endpoints.iter_mut().filter(|e| ready(e)) {
                let Some(zone) = endpoint.zone.clone().filter(|z| !z.is_empty()) else {
                    return self.disable(si, NO_ZONE_SPECIFIED);
                };
                endpoint.hints = zone_hint(&zone);
                *allocated.entry(zone).or_default() += 1;
            }
        }

        // Steps 2 and 3: move hints from the zones with too many endpoints to
        // the zones with too few.
        let (giving, receiving) = giving_and_receiving_zones(&allocations, &allocated);
        for (zone, diff) in redistribute_hints(si, giving, receiving) {
            *allocated.entry(zone).or_default() += diff;
        }
        if allocated.is_empty() {
            return self.disable(si, NO_ALLOCATED_HINTS_FOR_ZONES);
        }

        let mut inner = self.inner.lock().unwrap();
        let enabled = inner.hints_populated_by_service.contains(&si.service_key);
        inner
            .endpoints_by_service
            .entry(si.service_key.clone())
            .or_default()
            .insert(si.address_type.clone(), allocated);
        inner
            .hints_populated_by_service
            .insert(si.service_key.clone());
        if enabled {
            return Vec::new();
        }
        vec![Event {
            event_type: EventType::Normal,
            reason: "TopologyAwareHintsEnabled",
            message: format!("{HINTS_ENABLED}, addressType: {}", si.address_type),
        }]
    }

    fn disable(&self, si: &mut SliceInfo, message: &str) -> Vec<Event> {
        self.remove_hints(&si.service_key, &si.address_type);
        remove_hints_from_slices(si);
        vec![Event::disabled(message, &si.address_type)]
    }
}

/// `RemoveHintsFromSlices`.
pub fn remove_hints_from_slices(si: &mut SliceInfo) {
    for slice in si.to_create.iter_mut().chain(si.to_update.iter_mut()) {
        slice.endpoints.iter_mut().for_each(|e| e.hints = None);
    }
    for mut slice in std::mem::take(&mut si.unchanged) {
        if slice.endpoints.iter().any(|e| e.hints.is_some()) {
            slice.endpoints.iter_mut().for_each(|e| e.hints = None);
            si.to_update.push(slice);
        } else {
            si.unchanged.push(slice);
        }
    }
}

fn total_ready_endpoints(si: &SliceInfo) -> i64 {
    si.to_create
        .iter()
        .chain(&si.to_update)
        .chain(&si.unchanged)
        .flat_map(|s| &s.endpoints)
        .filter(|e| ready(e))
        .count() as i64
}

/// `getAllocatedHintsByZone`: the hints of the slices that can stay unchanged.
fn allocated_hints_by_zone(
    si: &mut SliceInfo,
    allocations: &BTreeMap<String, Allocation>,
) -> EndpointZoneInfo {
    let mut allocated = EndpointZoneInfo::new();
    for slice in std::mem::take(&mut si.unchanged) {
        match hints_by_zone(&slice, &allocated, allocations) {
            Some(hints) => {
                for (zone, n) in hints {
                    *allocated.entry(zone).or_default() += n;
                }
                si.unchanged.push(slice);
            }
            None => si.to_update.push(slice),
        }
    }
    allocated
}

/// `getHintsByZone`: `None` when the slice has to be updated.
fn hints_by_zone(
    slice: &EndpointSlice,
    allocated: &EndpointZoneInfo,
    allocations: &BTreeMap<String, Allocation>,
) -> Option<EndpointZoneInfo> {
    let mut by_zone = EndpointZoneInfo::new();
    for endpoint in slice.endpoints.iter().filter(|e| ready(e)) {
        let zones = endpoint.hints.as_ref()?.for_zones.as_ref()?;
        if zones.is_empty() {
            return None;
        }
        for zone in zones {
            allocations.get(&zone.name)?;
            *by_zone.entry(zone.name.clone()).or_default() += 1;
        }
    }
    for (zone, n) in &by_zone {
        if n + allocated.get(zone).copied().unwrap_or(0) > allocations.get(zone)?.maximum {
            return None;
        }
    }
    Some(by_zone)
}

/// `getMost`.
fn most(zones: &BTreeMap<&str, f64>) -> (Option<String>, f64) {
    zones.iter().fold((None, 0.0), |(zone, num), (z, n)| {
        if *n > num {
            (Some(z.to_string()), *n)
        } else {
            (zone, num)
        }
    })
}

/// `getGivingAndReceivingZones`.
fn giving_and_receiving_zones(
    allocations: &BTreeMap<String, Allocation>,
    allocated: &EndpointZoneInfo,
) -> (EndpointZoneInfo, EndpointZoneInfo) {
    let mut giving_desired = BTreeMap::new();
    let mut receiving_desired = BTreeMap::new();
    for (zone, allocation) in allocations {
        let have = allocated.get(zone).copied().unwrap_or(0) as f64;
        if have > allocation.desired {
            giving_desired.insert(zone.as_str(), have - allocation.desired);
        } else if have < allocation.desired {
            receiving_desired.insert(zone.as_str(), allocation.desired - have);
        }
    }
    let (mut giving, mut receiving) = (EndpointZoneInfo::new(), EndpointZoneInfo::new());
    loop {
        let (from, give) = most(&giving_desired);
        let (to, receive) = most(&receiving_desired);
        let (Some(from), Some(to)) = (from, to) else {
            break;
        };
        if (give < 1.0 && receive < 1.0) || give < 0.5 || receive < 0.5 {
            break;
        }
        if let Some(n) = giving_desired.get_mut(from.as_str()) {
            *n -= 1.0;
        }
        if let Some(n) = receiving_desired.get_mut(to.as_str()) {
            *n -= 1.0;
        }
        *giving.entry(from).or_default() += 1;
        *receiving.entry(to).or_default() += 1;
    }
    (giving, receiving)
}

/// `redistributeHints`: the change in allocated endpoints by zone.
fn redistribute_hints(
    si: &mut SliceInfo,
    mut giving: EndpointZoneInfo,
    mut receiving: EndpointZoneInfo,
) -> EndpointZoneInfo {
    let mut redistributions = EndpointZoneInfo::new();
    for slice in si.to_create.iter_mut().chain(si.to_update.iter_mut()) {
        for endpoint in slice.endpoints.iter_mut().filter(|e| ready(e)) {
            if giving.is_empty() || receiving.is_empty() {
                return redistributions;
            }
            let Some(from) = endpoint.zone.clone().filter(|z| !z.is_empty()) else {
                continue;
            };
            if giving.get(&from).copied().unwrap_or(0) <= 0 {
                continue;
            }
            let Some(to) = receiving
                .iter()
                .find(|(_, n)| **n > 0)
                .map(|(zone, _)| zone.clone())
            else {
                continue;
            };
            endpoint.hints = zone_hint(&to);
            for (zones, zone) in [(&mut giving, &from), (&mut receiving, &to)] {
                if let Some(n) = zones.get_mut(zone) {
                    *n -= 1;
                    if *n == 0 {
                        zones.remove(zone);
                    }
                }
            }
            *redistributions.entry(to).or_default() += 1;
            *redistributions.entry(from).or_default() -= 1;
        }
    }
    redistributions
}

/// `serviceOverloaded`.
fn service_overloaded(ezi: &EndpointZoneInfo, ratios: Option<&BTreeMap<String, f64>>) -> bool {
    if ezi.is_empty() {
        return false;
    }
    let Some(ratios) = ratios.filter(|r| !r.is_empty()) else {
        return true;
    };
    let total: i64 = ezi.values().sum();
    ratios.iter().any(|(zone, ratio)| {
        let minimum = (total as f64 * ratio * (1.0 / (1.0 + OVERLOAD_THRESHOLD))).ceil() as i64;
        ezi.get(zone).is_none_or(|n| *n < minimum)
    })
}
