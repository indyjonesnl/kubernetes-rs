//! Tests for EndpointSlice field validation.
//!
//! Mirrors the core of upstream `ValidateEndpointSlice`
//! (`pkg/apis/discovery/validation/validation.go`, release-1.35).

use kubernetes_rs_common::resources::endpointslice::EndpointSlice;
use kubernetes_rs_common::validation::endpointslice::{
    validate_endpoint_slice, validate_endpoint_slice_strict, MAX_ENDPOINTS, MAX_PORTS,
};
use kubernetes_rs_common::validation::field::{Error, ErrorType};
use serde_json::json;

fn es(v: serde_json::Value) -> EndpointSlice {
    let mut obj = json!({
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSlice",
        "metadata": {"name": "es", "namespace": "default"}
    });
    for (k, val) in v.as_object().unwrap() {
        obj[k] = val.clone();
    }
    serde_json::from_value(obj).unwrap()
}

fn has(errs: &[Error], field: &str, ty: ErrorType) -> bool {
    errs.iter().any(|e| e.field == field && e.error_type == ty)
}

#[test]
fn valid_ipv4_slice_passes() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": ["10.0.0.1"]}],
        "ports": [{"name": "http", "port": 80, "protocol": "TCP"}]
    })));
    assert!(errs.is_empty(), "unexpected errors: {errs:?}");
}

#[test]
fn unknown_address_type_rejected() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "Bogus",
        "endpoints": [],
        "ports": []
    })));
    assert!(
        has(&errs, "addressType", ErrorType::NotSupported),
        "got: {errs:?}"
    );
}

#[test]
fn empty_addresses_required() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": []}],
        "ports": []
    })));
    assert!(
        has(&errs, "endpoints[0].addresses", ErrorType::Required),
        "got: {errs:?}"
    );
}

#[test]
fn ipv6_address_in_ipv4_slice_rejected() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": ["2001:db8::1"]}],
        "ports": []
    })));
    // Upstream reports the family mismatch on the un-indexed `addresses` path
    // (validation.go:122).
    assert!(
        has(&errs, "endpoints[0].addresses", ErrorType::Invalid),
        "got: {errs:?}"
    );
}

#[test]
fn non_ip_in_ipv4_slice_rejected() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": ["not-an-ip"]}],
        "ports": []
    })));
    assert!(
        has(&errs, "endpoints[0].addresses[0]", ErrorType::Invalid),
        "got: {errs:?}"
    );
}

#[test]
fn valid_ipv6_slice_passes() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv6",
        "endpoints": [{"addresses": ["2001:db8::1"]}],
        "ports": []
    })));
    assert!(errs.is_empty(), "unexpected errors: {errs:?}");
}

#[test]
fn bad_port_protocol_rejected() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": ["10.0.0.1"]}],
        "ports": [{"port": 80, "protocol": "ICMP"}]
    })));
    assert!(
        has(&errs, "ports[0].protocol", ErrorType::NotSupported),
        "got: {errs:?}"
    );
}

// `validatePorts` (validation.go:126-177) does not range-check `port`.
#[test]
fn port_number_is_not_range_checked() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": ["10.0.0.1"]}],
        "ports": [{"port": 99999, "protocol": "TCP"}]
    })));
    assert!(errs.is_empty(), "got: {errs:?}");
}

// TestValidateEndpointSlice "app-protocols" / "bad-app-protocol" (validation_test.go:111, :506).
#[test]
fn app_protocols() {
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": ["10.0.0.1"]}],
        "ports": [
            {"name": "one", "protocol": "TCP", "appProtocol": "HTTP"},
            {"name": "two", "protocol": "TCP", "appProtocol": "https"},
            {"name": "three", "protocol": "TCP", "appProtocol": "my-protocol"},
            {"name": "four", "protocol": "TCP", "appProtocol": "example.com/custom-protocol"}
        ]
    })));
    assert!(errs.is_empty(), "got: {errs:?}");

    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "endpoints": [{"addresses": ["10.0.0.1"]}],
        "ports": [{"name": "http", "protocol": "TCP", "appProtocol": "--"}]
    })));
    assert_eq!(errs.len(), 1, "got: {errs:?}");
    assert!(
        has(&errs, "ports[0].appProtocol", ErrorType::Invalid),
        "got: {errs:?}"
    );
}

// "too-many-ports" / "too-many-endpoints": TooMany is the only error, the
// per-item checks are skipped (validation_test.go:323, :331; validation.go:97, :127).
#[test]
fn too_many_ports_and_endpoints_return_early() {
    let ports: Vec<_> = (0..=MAX_PORTS)
        .map(|_| json!({"port": 80, "protocol": "TCP"}))
        .collect();
    let errs = validate_endpoint_slice(&es(json!({"addressType": "IPv4", "ports": ports})));
    assert_eq!(errs.len(), 1, "got: {:?}", &errs[..errs.len().min(3)]);
    assert!(has(&errs, "ports", ErrorType::TooMany));

    let endpoints: Vec<_> = (0..=MAX_ENDPOINTS).map(|_| json!({})).collect();
    let errs = validate_endpoint_slice(&es(json!({
        "addressType": "IPv4",
        "ports": [{"port": 80, "protocol": "TCP"}],
        "endpoints": endpoints
    })));
    assert_eq!(errs.len(), 1, "got: {:?}", &errs[..errs.len().min(3)]);
    assert!(has(&errs, "endpoints", ErrorType::TooMany));
}

// `validateAddressType` (validation.go:203): empty is Required, not NotSupported.
#[test]
fn empty_address_type_is_required() {
    let errs = validate_endpoint_slice(&es(json!({"addressType": ""})));
    assert!(
        has(&errs, "addressType", ErrorType::Required),
        "got: {errs:?}"
    );
    assert_eq!(errs.len(), 1, "got: {errs:?}");
}

fn addr_slice(address_type: &str, addrs: serde_json::Value) -> Vec<Error> {
    validate_endpoint_slice(&es(json!({
        "addressType": address_type,
        "ports": [{"name": "http", "protocol": "TCP"}],
        "endpoints": [{"addresses": addrs, "hostname": "valid-123"}]
    })))
}

// TestValidateEndpointSlice address cases (validation_test.go:75 "good-fqdns",
// :243 "legacy-ip-with-legacy-validation", :431 "bad-ip", :446-:490 "bad-ipv4",
// "bad-ipv6", :491 "bad-fqdns"); validation.go:112-135.
#[test]
fn good_fqdns() {
    let errs = addr_slice(
        "FQDN",
        json!([
            "foo.example.com",
            "example.com",
            "example.com.",
            "hyphens-are-good.example.com"
        ]),
    );
    assert!(errs.is_empty(), "got: {errs:?}");
}

#[test]
fn bad_fqdns() {
    let errs = addr_slice(
        "FQDN",
        json!([
            "foo.*",
            "FOO.example.com",
            "underscores_are_bad.example.com",
            "*.example.com"
        ]),
    );
    assert_eq!(errs.len(), 4, "got: {errs:?}");
    // A single-label name is not a fully qualified domain name.
    assert_eq!(addr_slice("FQDN", json!(["localhost"])).len(), 1);
}

#[test]
fn bad_ip_and_mismatched_family() {
    assert_eq!(addr_slice("IPv4", json!(["123.456.789.012"])).len(), 1);
    // bad-ipv4: invalid IP, plus a valid IPv6 address in an IPv4 slice.
    let errs = addr_slice("IPv4", json!(["123.456.789.012", "2001:4860:4860::8888"]));
    assert_eq!(errs.len(), 2, "got: {errs:?}");
    assert!(has(&errs, "endpoints[0].addresses", ErrorType::Invalid));
    // bad-ipv6
    let errs = addr_slice("IPv6", json!(["123.456.789.012", "2001:4860:4860:defg"]));
    assert_eq!(errs.len(), 2, "got: {errs:?}");
}

// StrictIPCIDRValidation is off by default in 1.35: leading 0s are accepted
// for IPv4 ("legacy-ip-with-legacy-validation").
#[test]
fn legacy_ipv4_leading_zeros_accepted() {
    let errs = addr_slice("IPv4", json!(["012.034.056.078"]));
    assert!(errs.is_empty(), "got: {errs:?}");
}

// `StrictIPCIDRValidation` (pkg/features/kube_features.go:1844, alpha, default
// off): the upstream test sets the gate per case (validation_test.go:709).
// "legacy-ip-with-strict-validation" (:446) is one error, with the gate on.
#[test]
fn strict_ip_validation_gate() {
    let slice = |addrs: serde_json::Value| {
        es(json!({
            "addressType": "IPv4",
            "ports": [{"name": "http", "protocol": "TCP"}],
            "endpoints": [{"addresses": addrs, "hostname": "valid-123"}]
        }))
    };
    let legacy = slice(json!(["012.034.056.078"]));
    assert!(validate_endpoint_slice_strict(&legacy, false).is_empty());
    let errs = validate_endpoint_slice_strict(&legacy, true);
    assert_eq!(errs.len(), 1, "got: {errs:?}");
    assert!(has(&errs, "endpoints[0].addresses[0]", ErrorType::Invalid));
    assert!(errs[0].detail.contains("leading 0s"), "{errs:?}");

    // IPv4-mapped IPv6 passes the legacy check only without the gate.
    let mapped = slice(json!(["::ffff:10.1.2.3"]));
    assert!(validate_endpoint_slice_strict(&mapped, false).is_empty());
    assert_eq!(validate_endpoint_slice_strict(&mapped, true).len(), 1);

    // Default gate is off: the entry point matches the non-strict result.
    assert!(validate_endpoint_slice(&legacy).is_empty());
    // Strict canonical addresses stay valid.
    assert!(validate_endpoint_slice_strict(&slice(json!(["10.1.2.3"])), true).is_empty());
}

// IPv6 goes through the strict `IsValidIP`: canonical form only.
#[test]
fn ipv6_must_be_canonical() {
    let errs = addr_slice("IPv6", json!(["2001:4860:4860:0:0:0:0:8888"]));
    assert_eq!(errs.len(), 1, "got: {errs:?}");
    assert!(has(&errs, "endpoints[0].addresses[0]", ErrorType::Invalid));
    assert!(addr_slice("IPv6", json!(["2001:4860:4860::8888"])).is_empty());
}

// `ValidateEndpointIP` (core validation.go:8314): unspecified, loopback and
// link-local addresses are rejected.
#[test]
fn endpoint_ip_restrictions() {
    for (ty, ip) in [
        ("IPv4", "0.0.0.0"),
        ("IPv4", "127.0.0.1"),
        ("IPv4", "169.254.1.1"),
        ("IPv4", "224.0.0.5"),
        ("IPv6", "::"),
        ("IPv6", "::1"),
        ("IPv6", "fe80::1"),
        ("IPv6", "ff02::1"),
    ] {
        let errs = addr_slice(ty, json!([ip]));
        assert!(
            has(&errs, "endpoints[0].addresses[0]", ErrorType::Invalid),
            "{ip}: {errs:?}"
        );
    }
}

// TestValidateEndpointSlice (discovery/validation/validation_test.go:34-): nodeName,
// hostname, deprecatedTopology and hints.
fn ep(v: serde_json::Value) -> EndpointSlice {
    es(json!({"addressType": "IPv4", "endpoints": [v]}))
}

#[test]
fn endpointslice_endpoints_node_name_and_hostname() {
    let errs = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"], "nodeName": "Bad_Node", "hostname": "bad.host"
    })));
    assert!(
        has(&errs, "endpoints[0].nodeName", ErrorType::Invalid),
        "{errs:?}"
    );
    assert!(
        has(&errs, "endpoints[0].hostname", ErrorType::Invalid),
        "{errs:?}"
    );
    let ok = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"], "nodeName": "node-1.example", "hostname": "pod-1"
    })));
    assert!(ok.is_empty(), "{ok:?}");
}

#[test]
fn endpointslice_endpoints_deprecated_topology() {
    let errs = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"],
        "deprecatedTopology": {"topology.kubernetes.io/zone": "a", "bad key!": "v"}
    })));
    assert!(
        has(
            &errs,
            "endpoints[0].deprecatedTopology[topology.kubernetes.io/zone]",
            ErrorType::Internal
        ),
        "{errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.field == "endpoints[0].deprecatedTopology"
                && e.error_type == ErrorType::Invalid),
        "{errs:?}"
    );
    let many: serde_json::Map<String, serde_json::Value> =
        (0..17).map(|i| (format!("k{i}"), json!("v"))).collect();
    let errs = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"], "deprecatedTopology": many
    })));
    assert!(
        has(&errs, "endpoints[0].deprecatedTopology", ErrorType::TooMany),
        "{errs:?}"
    );
}

#[test]
fn endpointslice_endpoints_hints() {
    let ok = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"],
        "hints": {"forZones": [{"name": "zone-a"}], "forNodes": [{"name": "node-1"}]}
    })));
    assert!(ok.is_empty(), "{ok:?}");
    let errs = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"],
        "hints": {"forZones": [{"name": "a"}, {"name": "a"}, {"name": "bad zone"}],
                  "forNodes": [{"name": "n"}, {"name": "n"}, {"name": "Bad_Node"}]}
    })));
    assert!(
        has(
            &errs,
            "endpoints[0].hints.forZones[1].name",
            ErrorType::Duplicate
        ),
        "{errs:?}"
    );
    assert!(
        has(
            &errs,
            "endpoints[0].hints.forZones[2].name",
            ErrorType::Invalid
        ),
        "{errs:?}"
    );
    assert!(
        has(
            &errs,
            "endpoints[0].hints.forNodes[1].name",
            ErrorType::Duplicate
        ),
        "{errs:?}"
    );
    assert!(
        has(
            &errs,
            "endpoints[0].hints.forNodes[2].name",
            ErrorType::Invalid
        ),
        "{errs:?}"
    );
    // A cap violation returns before forNodes is looked at.
    let zones: Vec<_> = (0..9).map(|i| json!({"name": format!("z{i}")})).collect();
    let errs = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"],
        "hints": {"forZones": zones, "forNodes": [{"name": "Bad_Node"}]}
    })));
    assert!(
        has(&errs, "endpoints[0].hints.forZones", ErrorType::TooMany),
        "{errs:?}"
    );
    assert!(
        !errs.iter().any(|e| e.field.contains("forNodes")),
        "{errs:?}"
    );
    let nodes: Vec<_> = (0..9).map(|i| json!({"name": format!("n{i}")})).collect();
    let errs = validate_endpoint_slice(&ep(json!({
        "addresses": ["10.1.2.3"], "hints": {"forNodes": nodes}
    })));
    assert!(
        has(&errs, "endpoints[0].hints.forNodes", ErrorType::TooMany),
        "{errs:?}"
    );
}
