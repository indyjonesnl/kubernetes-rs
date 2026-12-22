//! Port of `RepackSubsets` (pkg/api/v1/endpoints/util.go): the canonical
//! layout of `Endpoints.subsets`.
//!
//! Subsets and ports are ordered as upstream orders them (`SortSubsets`): by the
//! FNV-128a hash of their Go dump (`dump.ForHash`, pkg/util/hash).

use kubernetes_rs_common::resources::{
    EndpointAddress, EndpointPort, EndpointReference, EndpointSubset,
};
use std::collections::{BTreeMap, HashMap};

/// `addressKey`: addresses are de-duplicated by IP and target UID, so two
/// endpoints sharing an IP stay distinct (`mapAddressByPort`).
type AddressKey = (String, Option<String>);

fn address_key(address: &EndpointAddress) -> AddressKey {
    let uid = address.target_ref.as_ref().and_then(|t| t.uid.clone());
    (address.ip.clone(), uid)
}

/// Address -> ready.
type Addresses = BTreeMap<AddressKey, bool>;
/// The ports offered by one set of addresses.
type PortGroup = (Addresses, Vec<EndpointPort>);

/// `hash/fnv` `New128a`.
fn fnv128a(data: &[u8]) -> u128 {
    const OFFSET_BASIS: u128 = 0x6c62272e07bb014262b821756295c58d;
    const PRIME: u128 = 0x0000000001000000000000000000013b;
    data.iter().fold(OFFSET_BASIS, |hash, byte| {
        (hash ^ u128::from(*byte)).wrapping_mul(PRIME)
    })
}

/// A nil pointer or slice dumps as `<nil>`.
fn dump_option<T>(value: Option<&T>, dump: impl FnOnce(&T) -> String) -> String {
    value.map_or_else(|| "<nil>".to_string(), dump)
}

fn dump_slice<T>(values: &[T], dump: impl Fn(&T) -> String) -> String {
    let items: Vec<String> = values.iter().map(dump).collect();
    format!("[{}]", items.join(" "))
}

/// `dump.ForHash` of a `v1.EndpointPort`, without the type prefix.
fn dump_port_fields(port: &EndpointPort) -> String {
    format!(
        "{{Name:(string){} Port:(int32){} Protocol:(v1.Protocol){} AppProtocol:(*string){}}}",
        port.name.as_deref().unwrap_or_default(),
        port.port,
        port.protocol,
        dump_option(port.app_protocol.as_ref(), Clone::clone),
    )
}

fn dump_reference_fields(reference: &EndpointReference) -> String {
    let field = |f: &Option<String>| f.clone().unwrap_or_default();
    format!(
        "{{Kind:(string){} Namespace:(string){} Name:(string){} UID:(types.UID){} \
         APIVersion:(string){} ResourceVersion:(string){} FieldPath:(string){}}}",
        field(&reference.kind),
        field(&reference.namespace),
        field(&reference.name),
        field(&reference.uid),
        field(&reference.api_version),
        field(&reference.resource_version),
        field(&reference.field_path),
    )
}

fn dump_address_fields(address: &EndpointAddress) -> String {
    format!(
        "{{IP:(string){} Hostname:(string){} NodeName:(*string){} TargetRef:(*v1.ObjectReference){}}}",
        address.ip,
        address.hostname.as_deref().unwrap_or_default(),
        dump_option(address.node_name.as_ref(), Clone::clone),
        dump_option(address.target_ref.as_ref(), dump_reference_fields),
    )
}

/// The hash `portsByHash` orders by.
pub fn port_hash(port: &EndpointPort) -> u128 {
    fnv128a(format!("(v1.EndpointPort){}", dump_port_fields(port)).as_bytes())
}

/// The hash `subsetsByHash` orders by.
pub fn subset_hash(subset: &EndpointSubset) -> u128 {
    let addresses = |list: Option<&Vec<EndpointAddress>>| {
        dump_option(list, |l| dump_slice(l, dump_address_fields))
    };
    let dump = format!(
        "(v1.EndpointSubset){{Addresses:([]v1.EndpointAddress){} \
         NotReadyAddresses:([]v1.EndpointAddress){} Ports:([]v1.EndpointPort){}}}",
        addresses(subset.addresses.as_ref()),
        addresses(subset.not_ready_addresses.as_ref()),
        dump_option(subset.ports.as_ref(), |p| dump_slice(p, dump_port_fields)),
    );
    fnv128a(dump.as_bytes())
}

/// `RepackSubsets`: expand every subset to (port, address) pairs and pack them
/// again, one subset per distinct set of addresses. A not-ready address wins
/// over the same ready one. A subset without ports is kept; one without
/// addresses is dropped.
pub fn repack_subsets(subsets: &[EndpointSubset]) -> Vec<EndpointSubset> {
    let mut all_addresses: HashMap<AddressKey, &EndpointAddress> = HashMap::new();
    // Port (`None` is upstream's `Port: -1` sentinel) -> address -> ready.
    let mut by_port: HashMap<String, (Option<EndpointPort>, BTreeMap<AddressKey, bool>)> =
        HashMap::new();

    for (subset_index, subset) in subsets.iter().enumerate() {
        let ports: Vec<Option<&EndpointPort>> = match subset.ports.as_deref() {
            Some(ports) if !ports.is_empty() => ports.iter().map(Some).collect(),
            _ => vec![None],
        };
        for (port_index, port) in ports.into_iter().enumerate() {
            let ready = subset.addresses.iter().flatten().map(|a| (a, true));
            let not_ready = subset
                .not_ready_addresses
                .iter()
                .flatten()
                .map(|a| (a, false));
            for (address, is_ready) in ready.chain(not_ready) {
                let key = address_key(address);
                all_addresses.entry(key.clone()).or_insert(address);
                // Upstream keys this map by the `v1.EndpointPort` struct, whose
                // `AppProtocol` is a pointer: a port that sets it equals only
                // itself, not another port with the same values.
                let mut port_key = port.map(dump_port_fields).unwrap_or_default();
                if port.is_some_and(|p| p.app_protocol.is_some()) {
                    port_key = format!("{port_key}{subset_index}/{port_index}");
                }
                let (_, addresses) = by_port
                    .entry(port_key)
                    .or_insert_with(|| (port.cloned(), BTreeMap::new()));
                let was_ready = addresses.entry(key).or_insert(is_ready);
                *was_ready &= is_ready;
            }
        }
    }

    // Group the ports by the set of addresses they offer (`hashAddresses`
    // ignores readiness, as `lessAddrReady` does, but hashes it: the dump
    // includes the `ready` field).
    let mut by_addresses: BTreeMap<Vec<(AddressKey, bool)>, PortGroup> = BTreeMap::new();
    for (port, addresses) in by_port.into_values() {
        let key = addresses.iter().map(|(a, r)| (a.clone(), *r)).collect();
        let (_, ports) = by_addresses
            .entry(key)
            .or_insert_with(|| (addresses, Vec::new()));
        if let Some(port) = port.filter(|p| p.port > 0) {
            ports.push(port);
        }
    }

    let mut repacked: Vec<EndpointSubset> = by_addresses
        .into_values()
        .map(|(addresses, mut ports)| {
            ports.sort_by_cached_key(port_hash);
            // `addrsByIPAndUID`: the map is already in (IP, UID) order.
            let pick = |want: bool| {
                let picked: Vec<EndpointAddress> = addresses
                    .iter()
                    .filter(|(_, ready)| **ready == want)
                    .filter_map(|(key, _)| all_addresses.get(key).map(|a| (*a).clone()))
                    .collect();
                (!picked.is_empty()).then_some(picked)
            };
            EndpointSubset {
                addresses: pick(true),
                not_ready_addresses: pick(false),
                ports: (!ports.is_empty()).then_some(ports),
            }
        })
        .collect();
    repacked.sort_by_cached_key(subset_hash);
    repacked
}
