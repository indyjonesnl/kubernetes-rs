//! Port of pkg/controller/endpointslicemirroring/utils.go.

use crate::address_type::{ADDRESS_TYPE_IPV4, ADDRESS_TYPE_IPV6};
use kubernetes_rs_common::resources::endpointslice::{
    Endpoint, EndpointConditions, EndpointPort, EndpointReference,
};
use kubernetes_rs_common::resources::{
    EndpointAddress, EndpointPort as CoreEndpointPort, EndpointSlice, Endpoints,
};
use kubernetes_rs_common::types::OwnerReference;
use kubernetes_rs_validation_base::ip::parse_ip_sloppy;
use std::collections::HashMap;
use std::net::IpAddr;

/// `ControllerName`: the `managed-by` value of mirrored EndpointSlices.
pub const CONTROLLER_NAME: &str = "endpointslicemirroring-controller.k8s.io";
/// `discovery.LabelSkipMirror`.
pub const LABEL_SKIP_MIRROR: &str = "endpointslice.kubernetes.io/skip-mirror";
/// `resourcelock.LeaderElectionRecordAnnotationKey`.
pub const LEADER_ELECTION_ANNOTATION: &str = "control-plane.alpha.kubernetes.io/leader";
/// `corev1.EndpointsLastChangeTriggerTime`.
const LAST_CHANGE_TRIGGER_TIME: &str = "endpoints.kubernetes.io/last-change-trigger-time";
/// `corev1.LastAppliedConfigAnnotation`.
const LAST_APPLIED_CONFIG: &str = "kubectl.kubernetes.io/last-applied-configuration";

pub(super) const ANNOTATIONS_NOT_MIRRORED: [&str; 2] =
    [LAST_CHANGE_TRIGGER_TIME, LAST_APPLIED_CONFIG];

/// `newEndpointSlice`. A `None` name asks for a new slice: `generateName` is
/// set and the name is left empty.
pub fn new_endpoint_slice(
    endpoints: &Endpoints,
    ports: Vec<EndpointPort>,
    address_type: &str,
    name: Option<&str>,
) -> EndpointSlice {
    let mut slice = EndpointSlice::new(name.unwrap_or_default(), address_type);
    slice.ports = ports;
    slice.metadata.namespace = endpoints.metadata.namespace.clone();
    slice.metadata.owner_references = Some(vec![OwnerReference {
        api_version: "v1".to_string(),
        kind: "Endpoints".to_string(),
        name: endpoints.metadata.name.clone(),
        uid: endpoints.metadata.uid.clone(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }]);

    let mut labels = endpoints.metadata.labels.clone().unwrap_or_default();
    labels.insert(
        crate::endpointslice::SERVICE_NAME_LABEL.to_string(),
        endpoints.metadata.name.clone(),
    );
    labels.insert(
        crate::endpointslice::MANAGED_BY_LABEL.to_string(),
        CONTROLLER_NAME.to_string(),
    );
    slice.metadata.labels = Some(labels);

    let mut annotations: HashMap<String, String> =
        endpoints.metadata.annotations.clone().unwrap_or_default();
    annotations.retain(|k, _| !ANNOTATIONS_NOT_MIRRORED.contains(&k.as_str()));
    slice.metadata.annotations = Some(annotations);

    if name.is_none() {
        slice.metadata.generate_name = Some(endpoint_slice_prefix(&endpoints.metadata.name));
    }
    slice
}

/// `getEndpointSlicePrefix`: "name-", unless that is too long to be a valid
/// name prefix (253 characters).
pub fn endpoint_slice_prefix(service_name: &str) -> String {
    let prefix = format!("{service_name}-");
    if prefix.len() > 253 {
        service_name.to_string()
    } else {
        prefix
    }
}

/// `addressToEndpoint`: `None` when the address is not an IP.
pub fn address_to_endpoint(
    address: &EndpointAddress,
    ready: bool,
) -> Option<(Endpoint, &'static str)> {
    // An IPv4-mapped IPv6 address is IPv4 (`ip.To4() != nil`).
    let ip = match parse_ip_sloppy(&address.ip)? {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 => v4,
    };
    let address_type = if ip.is_ipv6() {
        ADDRESS_TYPE_IPV6
    } else {
        ADDRESS_TYPE_IPV4
    };
    let endpoint = Endpoint {
        addresses: vec![ip.to_string()],
        conditions: Some(EndpointConditions {
            ready: Some(ready),
            serving: None,
            terminating: None,
        }),
        hostname: address.hostname.clone().filter(|h| !h.is_empty()),
        target_ref: address.target_ref.as_ref().map(|t| EndpointReference {
            kind: t.kind.clone(),
            api_version: t.api_version.clone(),
            namespace: t.namespace.clone(),
            name: t.name.clone(),
            uid: t.uid.clone(),
            resource_version: t.resource_version.clone(),
            field_path: t.field_path.clone(),
        }),
        node_name: address.node_name.clone(),
        zone: None,
        hints: None,
        deprecated_topology: None,
    };
    Some((endpoint, address_type))
}

/// `epPortsToEpsPorts`: `name` is always set, "" for an unnamed port.
pub fn endpoint_slice_ports(ports: &[CoreEndpointPort]) -> Vec<EndpointPort> {
    ports
        .iter()
        .map(|p| EndpointPort {
            name: Some(p.name.clone().unwrap_or_default()),
            port: Some(i32::from(p.port)),
            protocol: p.protocol.clone(),
            app_protocol: p.app_protocol.clone(),
        })
        .collect()
}

/// `skipMirror`.
pub fn skip_mirror(labels: Option<&HashMap<String, String>>) -> bool {
    labels
        .and_then(|l| l.get(LABEL_SKIP_MIRROR))
        .is_some_and(|v| v == "true")
}

/// `hasLeaderElection`.
pub fn has_leader_election(annotations: Option<&HashMap<String, String>>) -> bool {
    annotations.is_some_and(|a| a.contains_key(LEADER_ELECTION_ANNOTATION))
}

/// `shouldMirror` (endpointslicemirroring_controller.go). Whether a Service
/// without a selector exists is checked separately.
pub fn should_mirror(endpoints: &Endpoints) -> bool {
    !skip_mirror(endpoints.metadata.labels.as_ref())
        && !has_leader_election(endpoints.metadata.annotations.as_ref())
}

/// `managedByController`.
pub fn managed_by_controller(slice: &EndpointSlice) -> bool {
    slice
        .metadata
        .labels
        .as_ref()
        .and_then(|l| l.get(crate::endpointslice::MANAGED_BY_LABEL))
        .is_some_and(|v| v == CONTROLLER_NAME)
}

/// The `kubernetes.io/service-name` label.
pub fn service_name_label(slice: &EndpointSlice) -> Option<&str> {
    slice
        .metadata
        .labels
        .as_ref()?
        .get(crate::endpointslice::SERVICE_NAME_LABEL)
        .map(String::as_str)
}

/// `endpointsControllerKey`.
pub fn endpoints_controller_key(slice: &EndpointSlice) -> Option<String> {
    let name = service_name_label(slice).filter(|n| !n.is_empty())?;
    Some(format!(
        "{}/{}",
        slice.metadata.namespace.as_deref().unwrap_or_default(),
        name
    ))
}
