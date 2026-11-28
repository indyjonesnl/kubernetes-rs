//! Ports of TestDescribeIngress / TestDescribeIngressClass /
//! TestDescribeNetworkPolicies / TestDescribeEndpointSlice (describe_test.go)
//! plus describeEndpoints and formatEndpointSlices.
use chrono::Utc;
use kubernetes_rs_kubectl::commands::describe::network::*;
use serde_json::{json, Value};

fn no_lookup(name: &str) -> Result<(Vec<Value>, Value), String> {
    Err(format!("services \"{name}\" not found"))
}

fn ingress(default: Option<Value>, backend: Value) -> Value {
    let mut spec = json!({
        "ingressClassName": "test",
        "rules": [{"host": "foo.bar.com", "http": {"paths": [{"path": "/foo", "backend": backend}]}}]
    });
    if let Some(d) = default {
        spec["defaultBackend"] = d;
    }
    json!({"metadata": {"name": "bar", "namespace": "foo"}, "spec": spec})
}

fn svc_backend() -> Value {
    json!({"service": {"name": "default-backend", "port": {"number": 80}}})
}

fn res_backend(group: Option<&str>) -> Value {
    let mut r = json!({"kind": "foo", "name": "bar"});
    if let Some(g) = group {
        r["apiGroup"] = json!(g);
    }
    json!({ "resource": r })
}

fn head(default: &str) -> String {
    format!("Name:             bar\nLabels:           <none>\nNamespace:        foo\nAddress:          \nIngress Class:    test\nDefault backend:  {default}\nRules:\n  Host         Path  Backends\n  ----         ----  --------\n  foo.bar.com  \n")
}
const TAIL: &str = "Annotations:   <none>\nEvents:        <none>\n";

#[test]
fn describe_network_ingress_service_backend_error() {
    let out = describe_ingress(
        &ingress(None, svc_backend()),
        &no_lookup,
        Some(&[]),
        Utc::now(),
    );
    let want = format!(
        "{}               /foo   default-backend:80 (<error: services \"default-backend\" not found>)\n{TAIL}",
        head("<default>")
    );
    assert_eq!(out, want);
}

#[test]
fn describe_network_ingress_resource_backends() {
    let out = describe_ingress(
        &ingress(None, res_backend(Some("example.com"))),
        &no_lookup,
        Some(&[]),
        Utc::now(),
    );
    assert_eq!(
        out,
        format!(
            "{}               /foo   APIGroup: example.com, Kind: foo, Name: bar\n{TAIL}",
            head("<default>")
        )
    );
    let out = describe_ingress(
        &ingress(None, res_backend(None)),
        &no_lookup,
        Some(&[]),
        Utc::now(),
    );
    assert!(
        out.contains("APIGroup: <none>, Kind: foo, Name: bar"),
        "{out}"
    );
}

#[test]
fn describe_network_ingress_default_backend_and_service_endpoints() {
    let obj = ingress(Some(res_backend(Some("example.com"))), svc_backend());
    let lookup = |_: &str| -> Result<(Vec<Value>, Value), String> {
        Ok((
            vec![json!({
                "ports": [{"name": "http", "port": 8080}],
                "endpoints": [{"addresses": ["10.0.0.1"]}, {"addresses": ["10.0.0.2"], "conditions": {"ready": false}}]
            })],
            json!({"spec": {"ports": [{"name": "http", "port": 80}]}}),
        ))
    };
    let out = describe_ingress(&obj, &lookup, Some(&[]), Utc::now());
    assert!(
        out.contains("Default backend:  APIGroup: example.com, Kind: foo, Name: bar\n"),
        "{out}"
    );
    assert!(out.contains("default-backend:80 (10.0.0.1:8080)"), "{out}");
}

#[test]
fn describe_network_ingress_tls_and_no_rules() {
    let obj = json!({
        "metadata": {"name": "bar", "namespace": "foo"},
        "spec": {"tls": [{"secretName": "sec", "hosts": ["a", "b"]}, {"hosts": ["c"]}],
                 "defaultBackend": res_backend(None)},
        "status": {"loadBalancer": {"ingress": [{"ip": "2.2.2.2"}, {"hostname": "h"}, {"ip": "1.1.1.1"}]}}
    });
    let out = describe_ingress(&obj, &no_lookup, None, Utc::now());
    assert!(
        out.contains("Address:          1.1.1.1,2.2.2.2,h\n"),
        "{out}"
    );
    assert!(
        out.contains("TLS:\n  sec terminates a,b\n  SNI routes c\n"),
        "{out}"
    );
    assert!(
        out.contains("  *           *     APIGroup: <none>, Kind: foo, Name: bar\n"),
        "{out}"
    );
    assert!(!out.contains("Events:"));
}

#[test]
fn describe_network_ingress_class() {
    let obj = json!({
        "metadata": {"name": "example-class"},
        "spec": {"controller": "example.com/controller",
                 "parameters": {"apiGroup": "v1", "kind": "ConfigMap", "name": "example-parameters"}}
    });
    assert_eq!(
        describe_ingress_class(&obj, None, Utc::now()),
        "Name:         example-class\nLabels:       <none>\nAnnotations:  <none>\nController:   example.com/controller\nParameters:\n  APIGroup:  v1\n  Kind:      ConfigMap\n  Name:      example-parameters\n"
    );
}

fn peers(kind: &str) -> Value {
    json!([
        {"podSelector": {"matchLabels": {"id": "pod1", "id2": "pod2"}}, "namespaceSelector": {"matchLabels": {"id": "ns1", "id2": "ns2"}}},
        {"podSelector": {"matchLabels": {"id": "app2", "id2": "app3"}}},
        {"namespaceSelector": {"matchLabels": {"id": "app2", "id2": "app3"}}},
        {"namespaceSelector": {"matchLabels": {"id": "app2", "id2": "app3"},
            "matchExpressions": [{"key": "foo", "operator": "In", "values": ["bar1", "bar2"]}]}},
        {"ipBlock": {"cidr": "192.168.0.0/16", "except": ["192.168.3.0/24", "192.168.4.0/24"]}}
    ])
    .as_array()
    .map(|a| json!({"ports": [{"port": 80}, {"port": 82, "protocol": "TCP"}], kind: a}))
    .unwrap()
}

#[test]
fn describe_network_network_policy_ingress_and_egress() {
    let obj = json!({
        "metadata": {"name": "network-policy-1", "namespace": "default",
                     "creationTimestamp": "2017-06-05T04:45:56Z"},
        "spec": {
            "podSelector": {"matchLabels": {"id1": "app1", "id2": "app2"},
                "matchExpressions": [
                    {"key": "foo", "operator": "In", "values": ["bar1", "bar2"]},
                    {"key": "foo2", "operator": "NotIn", "values": ["bar1", "bar2"]}]},
            "ingress": [peers("from"), {}],
            "egress": [peers("to"), {}],
            "policyTypes": ["Ingress", "Egress"]
        }
    });
    let side = |dir: &str, word: &str, any: &str| {
        format!("    To Port: 80/TCP\n    To Port: 82/TCP\n    {word}:\n      NamespaceSelector: id=ns1,id2=ns2\n      PodSelector: id=pod1,id2=pod2\n    {word}:\n      PodSelector: id=app2,id2=app3\n    {word}:\n      NamespaceSelector: id=app2,id2=app3\n    {word}:\n      NamespaceSelector: foo in (bar1,bar2),id=app2,id2=app3\n    {word}:\n      IPBlock:\n        CIDR: 192.168.0.0/16\n        Except: 192.168.3.0/24, 192.168.4.0/24\n    ----------\n    To Port: <any> (traffic allowed to all ports)\n    {any}\n{}",
            if dir == "e" { "  Policy Types: Ingress, Egress\n" } else { "" })
    };
    let want = format!(
        "Name:         network-policy-1\nNamespace:    default\nCreated on:   2017-06-05 04:45:56 +0000 UTC\nLabels:       <none>\nAnnotations:  <none>\nSpec:\n  PodSelector:     foo in (bar1,bar2),foo2 notin (bar1,bar2),id1=app1,id2=app2\n  Allowing ingress traffic:\n{}  Allowing egress traffic:\n{}",
        side("i", "From", "From: <any> (traffic not restricted by source)"),
        side("e", "To", "To: <any> (traffic not restricted by destination)")
    );
    assert_eq!(describe_network_policy(&obj), want);
}

#[test]
fn describe_network_network_policy_not_affecting_and_isolated() {
    let obj = json!({
        "metadata": {"name": "p", "namespace": "d", "creationTimestamp": "2017-06-05T04:45:56Z"},
        "spec": {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": [{"port": 80, "endPort": 90}]}]}
    });
    let out = describe_network_policy(&obj);
    assert!(out.contains("PodSelector:     <none> (Allowing the specific traffic to all pods in this namespace)\n"), "{out}");
    assert!(out.contains("Not affecting ingress traffic\n"), "{out}");
    assert!(out.contains("To Port Range: 80-90/TCP\n"), "{out}");
    let iso =
        json!({"metadata": {"name": "p"}, "spec": {"podSelector": {}, "policyTypes": ["Ingress"]}});
    let out = describe_network_policy(&iso);
    assert!(
        out.contains("<none> (Selected pods are isolated for ingress connectivity)\n"),
        "{out}"
    );
    assert!(out.contains("Policy Types: Ingress\n"), "{out}");
    let none = json!({"metadata": {"name": "p"}, "spec": {"podSelector": {}}});
    assert!(describe_network_policy(&none).contains("Policy Types: <none>\n"));
}

#[test]
fn describe_network_endpoint_slice() {
    let obj = json!({
        "metadata": {"name": "foo.123", "namespace": "bar"},
        "addressType": "IPv4",
        "endpoints": [
            {"addresses": ["1.2.3.4", "1.2.3.5"], "conditions": {"ready": true},
             "targetRef": {"kind": "Pod", "name": "test-123"}, "zone": "us-central1-a", "nodeName": "node-1"},
            {"addresses": ["1.2.3.6", "1.2.3.7"], "conditions": {"ready": true},
             "targetRef": {"kind": "Pod", "name": "test-124"}, "nodeName": "node-2"}],
        "ports": [{"protocol": "TCP", "port": 80}]
    });
    let want = "Name:         foo.123\nNamespace:    bar\nLabels:       <none>\nAnnotations:  <none>\nAddressType:  IPv4\nPorts:\n  Name     Port  Protocol\n  ----     ----  --------\n  <unset>  80    TCP\nEndpoints:\n  - Addresses:  1.2.3.4, 1.2.3.5\n    Conditions:\n      Ready:    true\n    Hostname:   <unset>\n    TargetRef:  Pod/test-123\n    NodeName:   node-1\n    Zone:       us-central1-a\n  - Addresses:  1.2.3.6, 1.2.3.7\n    Conditions:\n      Ready:    true\n    Hostname:   <unset>\n    TargetRef:  Pod/test-124\n    NodeName:   node-2\n    Zone:       <unset>\nEvents:         <none>\n";
    assert_eq!(describe_endpoint_slice(&obj, Some(&[]), Utc::now()), want);
}

#[test]
fn describe_network_endpoint_slice_empty() {
    let obj = json!({"metadata": {"name": "e", "namespace": "n"}, "addressType": "IPv6"});
    let out = describe_endpoint_slice(&obj, None, Utc::now());
    assert!(out.contains("Ports: <unset>\nEndpoints: <none>\n"), "{out}");
}

#[test]
fn describe_network_endpoints() {
    let obj = json!({
        "metadata": {"name": "ep", "namespace": "ns"},
        "subsets": [
            {"addresses": [{"ip": "10.0.0.1"}, {"ip": "10.0.0.2"}],
             "ports": [{"port": 80, "protocol": "TCP"}, {"name": "https", "port": 443, "protocol": "TCP"}]},
            {"notReadyAddresses": [{"ip": "10.0.0.3"}]}]
    });
    let want = "Name:         ep\nNamespace:    ns\nLabels:       <none>\nAnnotations:  <none>\nSubsets:\n  Addresses:          10.0.0.1,10.0.0.2\n  NotReadyAddresses:  <none>\n  Ports:\n    Name     Port  Protocol\n    ----     ----  --------\n    <unset>  80    TCP\n    https    443   TCP\n\n  Addresses:          <none>\n  NotReadyAddresses:  10.0.0.3\n\nEvents:  <none>\n";
    assert_eq!(describe_endpoints(&obj, Some(&[]), Utc::now()), want);
}

#[test]
fn describe_network_format_endpoint_slices() {
    use std::collections::BTreeSet;
    assert_eq!(format_endpoint_slices(&[], None), "<none>");
    let eps: Vec<Value> = (1..=5)
        .map(|i| json!({"addresses": [format!("10.0.0.{i}")]}))
        .collect();
    let s = json!({"ports": [{"name": "a", "port": 1}], "endpoints": eps});
    let only_a: BTreeSet<String> = ["a".to_string()].into();
    assert_eq!(
        format_endpoint_slices(std::slice::from_ref(&s), Some(&only_a)),
        "10.0.0.1:1,10.0.0.2:1,10.0.0.3:1 + 2 more..."
    );
    let only_b: BTreeSet<String> = ["b".to_string()].into();
    assert_eq!(format_endpoint_slices(&[s], Some(&only_b)), "");
    // Headless: no ports, not-ready skipped, IPv6 host bracketed with a port.
    let h = json!({"endpoints": [{"addresses": ["::1"]}, {"addresses": ["10.0.0.9"], "conditions": {"ready": false}}]});
    assert_eq!(format_endpoint_slices(&[h], None), "::1");
    let v6 =
        json!({"ports": [{"name": "", "port": 80}], "endpoints": [{"addresses": ["fd00::1"]}]});
    assert_eq!(format_endpoint_slices(&[v6], None), "[fd00::1]:80");
}
