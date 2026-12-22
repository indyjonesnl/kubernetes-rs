//! Event reasons (pkg/controller/endpointslicemirroring/events.go).

/// An IP address found in an Endpoints resource is invalid.
pub const INVALID_IP_ADDRESS: &str = "InvalidIPAddress";
/// Some addresses were not mirrored: an EndpointSubset has more of them than
/// `MaxEndpointsPerSubset` allows.
pub const TOO_MANY_ADDRESSES_TO_MIRROR: &str = "TooManyAddressesToMirror";
