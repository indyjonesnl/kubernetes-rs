//! Cases of `TestPackSubsets` (pkg/api/v1/endpoints/util_test.go).

use kubernetes_rs_common::resources::{EndpointPort, EndpointSubset};
use kubernetes_rs_controller_endpoints::repack::{port_hash, repack_subsets, subset_hash};
use serde_json::{json, Value};

fn repack(input: Value) -> Vec<Value> {
    let subsets: Vec<EndpointSubset> = serde_json::from_value(input).unwrap();
    let mut out: Vec<Value> = repack_subsets(&subsets)
        .iter()
        .map(|s| serde_json::to_value(s).unwrap())
        .collect();
    out.sort_by_key(Value::to_string);
    out
}

fn sorted(mut values: Vec<Value>) -> Vec<Value> {
    values.sort_by_key(Value::to_string);
    values
}

fn port(n: u16) -> Value {
    json!({"port": n, "protocol": "TCP"})
}

fn ip(ip: &str) -> Value {
    json!({"ip": ip})
}

#[test]
fn a_subset_without_addresses_is_dropped() {
    assert!(repack(json!([{"ports": [port(111)]}])).is_empty());
}

#[test]
fn a_subset_without_ports_is_kept() {
    let got = repack(json!([{"addresses": [ip("1.2.3.4")]}]));
    assert_eq!(got, [json!({"addresses": [ip("1.2.3.4")]})]);
}

#[test]
fn not_ready_wins_over_ready() {
    let got = repack(json!([
        {"addresses": [ip("1.2.3.4")], "ports": [port(111)]},
        {"notReadyAddresses": [ip("1.2.3.4")], "ports": [port(111)]},
    ]));
    assert_eq!(
        got,
        [json!({"notReadyAddresses": [ip("1.2.3.4")], "ports": [port(111)]})]
    );
}

#[test]
fn ports_of_the_same_addresses_are_packed() {
    let got = repack(json!([
        {"addresses": [ip("1.2.3.4")], "ports": [port(111)]},
        {"addresses": [ip("1.2.3.4")], "ports": [port(222)]},
    ]));
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["ports"].as_array().unwrap().len(), 2);
}

#[test]
fn addresses_of_the_same_port_are_merged_and_sorted() {
    let got = repack(json!([
        {"addresses": [ip("5.6.7.8")], "ports": [port(111)]},
        {"addresses": [ip("1.2.3.4")], "ports": [port(111)]},
    ]));
    assert_eq!(
        got,
        sorted(vec![
            json!({"addresses": [ip("1.2.3.4"), ip("5.6.7.8")], "ports": [port(111)]})
        ])
    );
}

#[test]
fn two_targets_sharing_an_ip_stay_apart() {
    let got = repack(json!([
        {"addresses": [{"ip": "1.2.3.4", "targetRef": {"uid": "a"}}], "ports": [port(111)]},
        {"addresses": [{"ip": "1.2.3.4", "targetRef": {"uid": "b"}}], "ports": [port(111)]},
    ]));
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["addresses"].as_array().unwrap().len(), 2);
}

/// The hashes Go computes for the same values (`hashutil.DeepHashObject` over
/// release-1.35's `v1` types, FNV-128a).
#[test]
fn port_hashes_match_go() {
    for (value, want) in [
        (port(80), 0x19cbad1834a78abad87a093580858485_u128),
        (
            json!({"name": "a", "port": 8080, "protocol": "UDP", "appProtocol": "h2c"}),
            0xadf7f42cce47e4b9f9aedd0c26466f06,
        ),
        (
            json!({"port": 443, "protocol": "", "appProtocol": ""}),
            0xd5f3b34a7232afcaf172e1117b8606b6,
        ),
    ] {
        let port: EndpointPort = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(port_hash(&port), want, "{value}");
    }
}

#[test]
fn subset_hashes_match_go() {
    let full = json!({
        "ip": "10.0.0.1", "hostname": "h", "nodeName": "n1",
        "targetRef": {"kind": "Pod", "namespace": "ns", "name": "p", "uid": "u1",
            "apiVersion": "v1", "resourceVersion": "5", "fieldPath": "f"},
    });
    for (value, want) in [
        (json!({}), 0x5ae23ef3811b585a8fa9bd9f2392e5f3_u128),
        (
            json!({"addresses": [ip("10.0.0.2")]}),
            0xf19f22bc46bb2b55ffec002abcb9ac7a,
        ),
        (
            json!({
                "addresses": [full, {"ip": "2001:db8::1", "targetRef": {}}],
                "notReadyAddresses": [ip("10.0.0.3")],
                "ports": [port(80),
                    {"name": "a", "port": 8080, "protocol": "UDP", "appProtocol": "h2c"}],
            }),
            0xb3c0e9e87ad50dd958e180e566b7c85e,
        ),
    ] {
        let subset: EndpointSubset = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(subset_hash(&subset), want, "{value}");
    }
}

/// `RepackSubsets` in Go: `AppProtocol` pointers make equal ports distinct.
#[test]
fn equal_ports_with_an_app_protocol_stay_distinct() {
    let web = json!({"name": "web", "port": 80, "protocol": "TCP", "appProtocol": "http"});
    let subset = |address: &str| json!({"addresses": [ip(address)], "ports": [web]});

    let got = repack(json!([subset("10.0.0.1"), subset("10.0.0.1")]));
    assert_eq!(
        got,
        [json!({"addresses": [ip("10.0.0.1")], "ports": [web, web]})]
    );

    let got = repack(json!([subset("10.0.0.1"), subset("10.0.0.2")]));
    assert_eq!(got, sorted(vec![subset("10.0.0.1"), subset("10.0.0.2")]));
}
