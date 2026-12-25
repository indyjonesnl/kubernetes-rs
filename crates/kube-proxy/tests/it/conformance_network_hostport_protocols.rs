//! Scoped mirror of the Kubernetes v1.35 conformance suite for
//! [sig-network] multi-protocol service routing.
//!
//! Source of truth: Ginkgo descriptors at
//! https://github.com/kubernetes/kubernetes/tree/release-1.35/test/e2e/network/
//! (`service.go`)
//!
//! These tests call `build_nat_rules` and assert the resulting
//! `iptables-restore` string contains the expected rules. hostPort is not here:
//! it is the CNI portmap plugin's job, as upstream.

use kubernetes_rs_common::resources::endpointslice::EndpointPort as ESEndpointPort;
use kubernetes_rs_common::resources::{
    Endpoint, EndpointConditions, EndpointSlice, IntOrString, Service, ServicePort, ServiceSpec,
    ServiceType,
};
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_kube_proxy::iptables::IptablesManager;
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn test_iptables() -> IptablesManager {
    IptablesManager::for_testing(true)
}

fn cluster_ip_service(
    name: &str,
    namespace: &str,
    cluster_ip: &str,
    port: u16,
    target_port: u16,
) -> Service {
    Service {
        type_meta: TypeMeta {
            kind: "Service".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new(name).with_namespace(namespace),
        spec: ServiceSpec {
            selector: Some(HashMap::new()),
            ports: vec![ServicePort {
                name: Some("http".to_string()),
                port: port.into(),
                target_port: Some(IntOrString::Int(target_port as i32)),
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            service_type: Some(ServiceType::ClusterIP),
            cluster_ip: Some(cluster_ip.to_string()),
            ..ServiceSpec::default()
        },
        status: None,
    }
}

fn endpoint_slice_with_proto(
    namespace: &str,
    service_name: &str,
    addresses: &[&str],
    port_name: Option<&str>,
    port_num: i32,
    protocol: &str,
) -> EndpointSlice {
    let mut labels = HashMap::new();
    labels.insert(
        "kubernetes.io/service-name".to_string(),
        service_name.to_string(),
    );
    let mut es = EndpointSlice::new(format!("{}-abc12", service_name), "IPv4");
    es.metadata.namespace = Some(namespace.to_string());
    es.metadata.labels = Some(labels);
    es.endpoints = addresses
        .iter()
        .map(|a| Endpoint {
            addresses: vec![(*a).to_string()],
            conditions: Some(EndpointConditions {
                ready: Some(true),
                serving: Some(true),
                terminating: Some(false),
            }),
            hostname: None,
            target_ref: None,
            node_name: None,
            zone: None,
            hints: None,
            deprecated_topology: None,
        })
        .collect();
    es.ports = vec![ESEndpointPort {
        name: port_name.map(String::from),
        port: Some(port_num),
        protocol: protocol.to_string(),
        app_protocol: None,
    }];
    es
}

fn endpointslice_map(
    slices: &[EndpointSlice],
) -> HashMap<String, Vec<(String, Option<String>, u16)>> {
    let mut map: HashMap<String, Vec<(String, Option<String>, u16)>> = HashMap::new();
    for es in slices {
        let namespace = es.metadata.namespace.as_deref().unwrap_or("default");
        let service_name = es
            .metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("kubernetes.io/service-name"))
            .cloned()
            .unwrap_or_else(|| es.metadata.name.clone());
        let key = format!("{}/{}", namespace, service_name);

        let mut ready_addrs: Vec<String> = Vec::new();
        for endpoint in &es.endpoints {
            if let Some(conds) = &endpoint.conditions {
                if conds.ready == Some(false) {
                    continue;
                }
            }
            for addr in &endpoint.addresses {
                ready_addrs.push(addr.clone());
            }
        }

        // Mirror the canonical helper in conformance_network_services_proxy.rs:
        // a slice with no ports still contributes its ready addresses with a
        // null port name and port 0.
        if es.ports.is_empty() {
            for addr in &ready_addrs {
                map.entry(key.clone())
                    .or_default()
                    .push((addr.clone(), None, 0));
            }
        } else {
            for es_port in &es.ports {
                let port_num = es_port.port.unwrap_or(0) as u16;
                let port_name = es_port.name.clone();
                for addr in &ready_addrs {
                    map.entry(key.clone()).or_default().push((
                        addr.clone(),
                        port_name.clone(),
                        port_num,
                    ));
                }
            }
        }
    }
    map
}

// ---------------------------------------------------------------------------
// Services — same port different protocols (kube-proxy NAT rules)
// Upstream: test/e2e/network/service.go:2398
// ---------------------------------------------------------------------------

/// [sig-network] Services should serve endpoints on same port and different
/// protocols [Conformance] — kube-proxy half
///
/// Upstream: k8s.io/kubernetes/test/e2e/network/service.go:2398
/// Sonobuoy (Round 160): FAIL (failing.txt)
///
/// kube-proxy must emit DNAT rules for both a TCP and UDP service that
/// share the same port number. The rules are independent entries in the
/// iptables-restore blob — they must not clobber each other.
#[tokio::test]
async fn services_endpoints_same_port_different_protocols_iptables() {
    // TCP service on port 80, ClusterIP 10.97.0.1
    let svc_tcp = cluster_ip_service("dual-tcp", "default", "10.97.0.1", 80, 8080);
    // UDP service on port 80, ClusterIP 10.97.0.2
    let mut svc_udp = cluster_ip_service("dual-udp", "default", "10.97.0.2", 80, 8080);
    svc_udp.spec.ports[0].protocol = "UDP".to_string();

    let tcp_slice = endpoint_slice_with_proto(
        "default",
        "dual-tcp",
        &["10.244.60.1"],
        Some("http"),
        8080,
        "TCP",
    );
    let udp_slice = endpoint_slice_with_proto(
        "default",
        "dual-udp",
        &["10.244.60.2"],
        Some("http"),
        8080,
        "UDP",
    );

    let map = endpointslice_map(&[tcp_slice, udp_slice]);
    let rules = test_iptables()
        .build_nat_rules(&[svc_tcp, svc_udp], &map, "test-node")
        .await;

    // TCP service ClusterIP DNAT rule must be present.
    assert!(
        rules.contains("-d 10.97.0.1 --dport"),
        "TCP ClusterIP rule missing: {}",
        rules
    );
    // UDP service ClusterIP DNAT rule must be present.
    assert!(
        rules.contains("-d 10.97.0.2 --dport"),
        "UDP ClusterIP rule missing: {}",
        rules
    );
    // Both DNAT targets.
    assert!(
        rules.contains("--to-destination 10.244.60.1:8080"),
        "TCP DNAT target missing: {}",
        rules
    );
    assert!(
        rules.contains("--to-destination 10.244.60.2:8080"),
        "UDP DNAT target missing: {}",
        rules
    );
}

/// [sig-network] Services should serve endpoints on same port and different
/// protocols [Conformance] — per-protocol endpoint selection
///
/// Upstream: k8s.io/kubernetes/test/e2e/network/service.go:2398
/// Sonobuoy (Round 160): FAIL (failing.txt)
///
/// In-process equivalent of the upstream dual-socket dial. The upstream test
/// uses a SINGLE service exposing the same port number on both TCP and UDP,
/// each protocol backed by its own named endpoint, then dials both sockets
/// and asserts independent routing. The mechanism is two DNAT rules sharing
/// the ClusterIP+dport but differing in `-p tcp` / `-p udp`, each selecting
/// its OWN protocol's endpoint. This asserts that per-protocol target
/// selection — strictly stronger than the sibling
/// `services_endpoints_same_port_different_protocols_iptables`, which only
/// checks two *separate* services' rules coexist. The privileged live dial
/// belongs to the e2e suite.
#[tokio::test]
async fn services_same_port_dual_protocol_routes_to_correct_target() {
    // One service, ClusterIP 10.97.5.1, exposing port 80 on BOTH protocols.
    // Each protocol uses a distinct named port so it resolves to its own
    // backend endpoint (TCP -> :8080, UDP -> :9090).
    let mut svc = cluster_ip_service("dual", "default", "10.97.5.1", 80, 8080);
    svc.spec.ports = vec![
        ServicePort {
            name: Some("tcp-p".to_string()),
            port: 80,
            target_port: Some(IntOrString::Int(8080)),
            protocol: "TCP".to_string(),
            node_port: None,
            app_protocol: None,
        },
        ServicePort {
            name: Some("udp-p".to_string()),
            port: 80,
            target_port: Some(IntOrString::Int(9090)),
            protocol: "UDP".to_string(),
            node_port: None,
            app_protocol: None,
        },
    ];

    // Two slices for the SAME service, one per protocol/named-port.
    let tcp_slice = endpoint_slice_with_proto(
        "default",
        "dual",
        &["10.244.70.1"],
        Some("tcp-p"),
        8080,
        "TCP",
    );
    let udp_slice = endpoint_slice_with_proto(
        "default",
        "dual",
        &["10.244.70.2"],
        Some("udp-p"),
        9090,
        "UDP",
    );

    // Both slices map under key `default/dual` (keyed by the service-name
    // label), so their endpoints merge — the per-port-name filter in
    // build_nat_rules is what splits them back apart per protocol.
    let map = endpointslice_map(&[tcp_slice, udp_slice]);
    let rules = test_iptables()
        .build_nat_rules(&[svc], &map, "test-node")
        .await;

    // Isolate the TCP and UDP ClusterIP rules for the shared dport 80.
    let tcp_rule = rules
        .lines()
        .find(|l| {
            l.starts_with("-A KUBERNETES_RS-SERVICES ")
                && l.contains("-d 10.97.5.1 --dport")
                && l.contains("-p tcp")
                && l.contains("--dport 80")
        })
        .unwrap_or_else(|| panic!("TCP ClusterIP rule for dport 80 missing: {}", rules));
    let udp_rule = rules
        .lines()
        .find(|l| {
            l.starts_with("-A KUBERNETES_RS-SERVICES ")
                && l.contains("-d 10.97.5.1 --dport")
                && l.contains("-p udp")
                && l.contains("--dport 80")
        })
        .unwrap_or_else(|| panic!("UDP ClusterIP rule for dport 80 missing: {}", rules));

    // Each protocol must route to its OWN endpoint — not the other's. The
    // ClusterIP rule jumps to the service chain; follow it down to the DNAT.
    let tcp_dests = dnat_destinations(&rules, tcp_rule);
    let udp_dests = dnat_destinations(&rules, udp_rule);
    assert_eq!(
        tcp_dests,
        vec!["10.244.70.1:8080".to_string()],
        "TCP rule must DNAT only to the TCP backend: {rules}"
    );
    assert_eq!(
        udp_dests,
        vec!["10.244.70.2:9090".to_string()],
        "UDP rule must DNAT only to the UDP backend: {rules}"
    );
}

/// DNAT destinations reachable from a `-A <chain> ... -j <target>` rule line,
/// following `KUBE-SVC-`/`KUBE-SVL-`/`KUBE-SEP-` jumps.
fn dnat_destinations(rules: &str, rule: &str) -> Vec<String> {
    fn walk(rules: &str, line: &str, out: &mut Vec<String>) {
        if let Some((_, dest)) = line.split_once("--to-destination ") {
            out.push(dest.split_whitespace().next().unwrap().to_string());
            return;
        }
        let Some((_, target)) = line.rsplit_once(" -j ") else {
            return;
        };
        let target = target.trim();
        if !(target.starts_with("KUBE-SVC-")
            || target.starts_with("KUBE-SVL-")
            || target.starts_with("KUBE-SEP-"))
        {
            return;
        }
        let prefix = format!("-A {target} ");
        for l in rules.lines().filter(|l| l.starts_with(&prefix)) {
            walk(rules, l, out);
        }
    }
    let mut out = Vec::new();
    walk(rules, rule, &mut out);
    out
}

// ---------------------------------------------------------------------------
// Services NodePort — functioning service iptables assertion
// Upstream: test/e2e/network/service.go
// ---------------------------------------------------------------------------

/// [sig-network] Services should be able to create a functioning NodePort
/// service [Conformance] — iptables-rule assertion
///
/// Upstream: k8s.io/kubernetes/test/e2e/network/service.go:1687
/// Sonobuoy (Round 160): FAIL (failing.txt)
///
/// kube-proxy must program both the SERVICES (ClusterIP) and NODEPORTS
/// chains for a NodePort service. This is the iptables half — no live dial
/// required.
#[tokio::test]
async fn services_functioning_nodeport_iptables_rules_present() {
    let mut sel = HashMap::new();
    sel.insert("app".to_string(), "echo".to_string());
    let svc = Service {
        type_meta: TypeMeta {
            kind: "Service".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new("fnp-svc").with_namespace("default"),
        spec: ServiceSpec {
            selector: Some(sel),
            ports: vec![ServicePort {
                name: Some("http".to_string()),
                port: 80,
                target_port: Some(IntOrString::Int(8080)),
                protocol: "TCP".to_string(),
                node_port: Some(31234),
                app_protocol: None,
            }],
            service_type: Some(ServiceType::NodePort),
            cluster_ip: Some("10.97.1.1".to_string()),
            ..ServiceSpec::default()
        },
        status: None,
    };
    let slice = endpoint_slice_with_proto(
        "default",
        "fnp-svc",
        &["10.244.61.1"],
        Some("http"),
        8080,
        "TCP",
    );
    let map = endpointslice_map(&[slice]);
    let rules = test_iptables()
        .build_nat_rules(&[svc], &map, "test-node")
        .await;

    assert!(
        rules.contains("-d 10.97.1.1 --dport"),
        "NodePort SERVICES chain rule: {}",
        rules
    );
    assert!(
        rules.contains("-m tcp -p tcp --dport 31234 -j KUBE-EXT-"),
        "NodePort NODEPORTS chain rule: {}",
        rules
    );
    assert!(
        rules.contains("--to-destination 10.244.61.1:8080"),
        "NodePort DNAT target: {}",
        rules
    );
}

/// `route_localnet` must be enabled so a DNAT'd
/// packet whose destination was 127.0.0.1 can leave a non-loopback interface.
///
/// Upstream: k8s.io/kubernetes/pkg/proxy/iptables/proxier.go:240
/// > // Set the route_localnet sysctl we need for exposing NodePorts on loopback addresses
/// > if err := proxyutil.EnsureSysctl(sysctl, sysctlRouteLocalnet, 1); err != nil {
///
/// Without it, localhost NodePorts never match.
#[test]
fn route_localnet_is_a_required_sysctl() {
    assert!(
        IptablesManager::required_sysctls().contains(&"/proc/sys/net/ipv4/conf/all/route_localnet"),
        "route_localnet must be in the sysctls kube-proxy enables: {:?}",
        IptablesManager::required_sysctls()
    );
}
