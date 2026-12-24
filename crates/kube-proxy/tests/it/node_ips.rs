//! Ports of `cmd/kube-proxy/app/server_test.go` `Test_detectNodeIPs`,
//! `Test_checkBadConfig` and `Test_checkBadIPConfig`, plus the
//! `nodePortAddresses: ["primary"]` expansion and the node-IP wait.

use kubernetes_rs_common::resources::Node;
use kubernetes_rs_kube_proxy::node_ips::{
    check_bad_config, check_bad_ip_config, detect_node_ips, dual_stack_supported,
    resolve_node_port_addresses, wait_for_node_ips, IpConfig,
};
use kubernetes_rs_kube_proxy::nodeport_addresses::{
    nodeport_destinations, IpFamily, NetworkInterfacer, NodePortAddresses,
};
use kubernetes_rs_storage::{MemoryStorage, Storage};
use std::net::IpAddr;
use std::time::Duration;

fn ips(list: &[&str]) -> Vec<IpAddr> {
    list.iter().map(|s| s.parse().unwrap()).collect()
}

fn strings(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

#[test]
fn detect_node_ips_cases() {
    use IpFamily::{IPv4 as V4, IPv6 as V6};
    let cases: &[(&[&str], &str, IpFamily, &str, &str)] = &[
        (&[], "10.0.0.1", V4, "10.0.0.1", "::1"),
        (&[], "fd00:4321::2", V6, "127.0.0.1", "fd00:4321::2"),
        (&[], "", V4, "127.0.0.1", "::1"),
        (&[], "0.0.0.0", V4, "127.0.0.1", "::1"),
        (&["192.168.1.1"], "0.0.0.0", V4, "192.168.1.1", "::1"),
        (&["192.168.1.1"], "::", V4, "192.168.1.1", "::1"),
        (
            &["fd00:1234::1"],
            "0.0.0.0",
            V6,
            "127.0.0.1",
            "fd00:1234::1",
        ),
        (&["fd00:1234::1"], "::", V6, "127.0.0.1", "fd00:1234::1"),
        (
            &["90.90.90.90", "2001:db8::2"],
            "::",
            V4,
            "90.90.90.90",
            "2001:db8::2",
        ),
        (
            &["2001:db8::2", "90.90.90.90"],
            "0.0.0.0",
            V6,
            "90.90.90.90",
            "2001:db8::2",
        ),
        (
            &["2001:db8::2", "90.90.90.90"],
            "80.80.80.80",
            V4,
            "80.80.80.80",
            "2001:db8::2",
        ),
        (
            &["90.90.90.90", "2001:db8::2"],
            "2001:db8::555",
            V6,
            "90.90.90.90",
            "2001:db8::555",
        ),
        (
            &["2001:db8::2", "90.90.90.90"],
            "127.0.0.1",
            V4,
            "127.0.0.1",
            "2001:db8::2",
        ),
        (
            &["90.90.90.90", "2001:db8::2"],
            "::1",
            V6,
            "90.90.90.90",
            "::1",
        ),
    ];
    for (raw, bind, family, v4, v6) in cases {
        let got = detect_node_ips(&ips(raw), bind);
        assert_eq!(got.primary_family, *family, "{raw:?} {bind}");
        assert_eq!(got.ipv4.to_string(), *v4, "{raw:?} {bind}");
        assert_eq!(got.ipv6.to_string(), *v6, "{raw:?} {bind}");
    }
}

struct Addrs(Vec<IpAddr>);

impl NetworkInterfacer for Addrs {
    fn interface_addrs(&self) -> Result<Vec<IpAddr>, String> {
        Ok(self.0.clone())
    }
}

#[test]
fn primary_node_port_addresses_select_the_node_ip() {
    let node_ips = detect_node_ips(&ips(&["192.168.1.1"]), "0.0.0.0");
    let resolved = resolve_node_port_addresses(&strings(&["primary"]), &node_ips);
    assert_eq!(resolved, strings(&["192.168.1.1/32"]));

    // The NodePorts jump then matches that address and no other.
    let npa = NodePortAddresses::new(IpFamily::IPv4, &resolved);
    let host = Addrs(ips(&["127.0.0.1", "192.168.1.1", "10.244.0.1"]));
    let mut errors = Vec::new();
    let rules = nodeport_destinations(&npa, IpFamily::IPv4, true, &host, &mut errors);
    assert_eq!(rules, vec![strings(&["-d", "192.168.1.1"])]);

    let dual = detect_node_ips(&ips(&["192.168.1.1", "fd00::1"]), "");
    assert_eq!(
        resolve_node_port_addresses(&strings(&["primary"]), &dual),
        strings(&["192.168.1.1/32", "fd00::1/128"])
    );
    let unknown = detect_node_ips(&[], "");
    assert!(resolve_node_port_addresses(&strings(&["primary"]), &unknown).is_empty());
    let cidrs = strings(&["10.0.0.0/8"]);
    assert_eq!(resolve_node_port_addresses(&cidrs, &node_ips), cidrs);
}

#[test]
fn check_bad_config_cases() {
    use IpFamily::{IPv4 as V4, IPv6 as V6};
    let dual: &[&str] = &["10.0.0.0/8", "fd09::/64"];
    let cases: &[(IpFamily, &[&str], &[&str], bool)] = &[
        (V4, &["10.0.0.0/8"], &["192.168.0.0/24"], false),
        (V4, dual, &["192.168.0.0/24", "fd03::/64"], false),
        (V4, &[], &[], true),
        (V4, dual, &["192.168.0.0/24"], true),
        (V6, &["fd09::/64"], &["192.168.0.0/24"], true),
    ];
    for (family, cluster, node_port, err) in cases {
        let got = check_bad_config(*family, &strings(cluster), &strings(node_port), &[], &[]);
        assert_eq!(got.is_err(), *err, "{cluster:?} {node_port:?}: {got:?}");
    }
}

#[test]
fn dual_stack_needs_both_iptables_and_kernel_ipv6() {
    let kernel = tempfile::NamedTempFile::new().unwrap();
    let missing = std::path::Path::new("/nonexistent/if_inet6");
    assert!(dual_stack_supported(|_| true, kernel.path()));
    assert!(!dual_stack_supported(|_| true, missing));
    for absent in ["iptables", "ip6tables"] {
        assert!(!dual_stack_supported(|b| b != absent, kernel.path()));
    }
}

#[test]
fn ipvs_exclude_cidrs_alone_show_dual_stack() {
    let node_port = strings(&["192.168.0.0/24"]);
    let exclude = strings(&["10.0.0.0/8", "fd09::/64"]);
    let got = check_bad_config(IpFamily::IPv4, &[], &node_port, &exclude, &[]);
    assert!(got.unwrap_err().contains("appears to be dual-stack"));
}

#[test]
fn ipvs_and_winkernel_families_are_checked() {
    let v4 = strings(&["10.0.0.0/8", "192.168.0.0/24"]);
    // (primary, excludeCIDRs, sourceVip, single-stack error, dual-stack error)
    let cases: &[(IpFamily, &[String], &str, bool, bool)] = &[
        (IpFamily::IPv4, &v4, "", false, false),
        (IpFamily::IPv6, &v4, "", true, false),
        (IpFamily::IPv4, &[], "10.0.0.1", false, false),
        (IpFamily::IPv4, &[], "fd01:2345::1", true, true),
    ];
    for (primary, ipvs_exclude_cidrs, winkernel_source_vip, single, dual) in cases {
        let config = IpConfig {
            ipvs_exclude_cidrs,
            winkernel_source_vip,
            ..Default::default()
        };
        for (supported, want) in [(false, single), (true, dual)] {
            let got = check_bad_ip_config(*primary, supported, &config);
            assert_eq!(got.is_err(), *want, "{config:?} dual={supported}");
            assert!(got.err().is_none_or(|(_, fatal)| !fatal), "{config:?}");
        }
    }
}

#[test]
fn check_bad_ip_config_cases() {
    use IpFamily::{IPv4 as V4, IPv6 as V6};
    // (primary, mode, clusterCIDRs, podCIDRs, metrics, single, dual): each
    // outcome is None for no error, else whether it is fatal.
    type Case<'a> = (
        IpFamily,
        &'a str,
        &'a [&'a str],
        &'a [&'a str],
        &'a str,
        Option<bool>,
        Option<bool>,
    );
    let v4: &[&str] = &["10.0.0.0/8"];
    let v6: &[&str] = &["fd01:2345::/64"];
    let both: &[&str] = &["10.0.0.0/8", "fd01:2345::/64"];
    let reversed: &[&str] = &["fd01:2345::/64", "10.0.0.0/8"];
    let cases: &[Case] = &[
        (V4, "", &[], &[], "", None, None),
        (V4, "", v4, &[], "", None, None),
        (V4, "", both, &[], "", None, None),
        (V4, "", reversed, &[], "", None, None),
        (V4, "", v6, &[], "", Some(false), Some(false)),
        (V4, "ClusterCIDR", v6, &[], "", Some(true), Some(false)),
        (V4, "NodeCIDR", &[], v4, "", None, None),
        (V4, "NodeCIDR", &[], both, "", None, None),
        (V4, "NodeCIDR", &[], reversed, "", None, None),
        (V4, "NodeCIDR", &[], v6, "", Some(true), Some(true)),
        (V4, "", &[], &[], "10.0.0.1:9999", None, None),
        (V6, "", &[], &[], "[fd01:2345::1]:9999", None, None),
        (V6, "", &[], &[], "0.0.0.0:9999", None, None),
        (V6, "", &[], &[], "10.0.0.1:9999", Some(false), None),
    ];
    for (primary, mode, cluster, pod, metrics, single, dual) in cases {
        let (cluster, pod) = (strings(cluster), strings(pod));
        let config = IpConfig {
            detect_local_mode: mode,
            cluster_cidrs: &cluster,
            pod_cidrs: &pod,
            metrics_bind_address: metrics,
            ..Default::default()
        };
        for (supported, want) in [(false, single), (true, dual)] {
            let got = check_bad_ip_config(*primary, supported, &config)
                .err()
                .map(|(_, fatal)| fatal);
            assert_eq!(got, *want, "{config:?} dual={supported}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn waits_for_the_node_to_get_addresses() {
    let storage = std::sync::Arc::new(MemoryStorage::new());
    let second = Duration::from_secs(1);
    let none = wait_for_node_ips(storage.as_ref(), "n", second, 3 * second).await;
    assert!(none.is_empty());

    let writer = std::sync::Arc::clone(&storage);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let node: Node = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n"},
            "status": {"addresses": [
                {"type": "Hostname", "address": "n"},
                {"type": "InternalIP", "address": "192.168.1.1"}
            ]}
        }))
        .unwrap();
        writer.create("/registry/nodes/n", &node).await.unwrap();
    });
    let found = wait_for_node_ips(storage.as_ref(), "n", second, 30 * second).await;
    assert_eq!(found, ips(&["192.168.1.1"]));
}
