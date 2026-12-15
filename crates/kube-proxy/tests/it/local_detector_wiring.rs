//! Port of `Test_getLocalDetectors` (cmd/kube-proxy/app/server_linux_test.go:107-434)
//! plus the iptables proxier's use of the detector (pkg/proxy/iptables/proxier.go:1195-1205).

use kubernetes_rs_common::resources::{
    IntOrString, Service, ServicePort, ServiceSpec, ServiceType,
};
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_kube_proxy::iptables::{get_local_detectors, IptablesManager};
use kubernetes_rs_kube_proxy::localdetector::*;
use std::collections::HashMap;

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

#[test]
fn local_detector_wiring_cluster_cidr() {
    let noop = new_no_op_local_detector();
    let (v4, v6) = get_local_detectors("ClusterCIDR", &s(&["10.0.0.0/14"]), &[], "", "");
    assert_eq!(v4, new_detect_local_by_cidr("10.0.0.0/14"));
    assert_eq!(v6, noop);

    let (v4, v6) = get_local_detectors("ClusterCIDR", &s(&["2002:0:0:1234::/64"]), &[], "", "");
    assert_eq!(v4, noop);
    assert_eq!(v6, new_detect_local_by_cidr("2002:0:0:1234::/64"));

    // Dual stack, either order; and only the first CIDR of a family counts.
    for cidrs in [
        s(&["10.0.0.0/14", "2002:0:0:1234::/64"]),
        s(&["2002:0:0:1234::/64", "10.0.0.0/14"]),
    ] {
        let (v4, v6) = get_local_detectors("ClusterCIDR", &cidrs, &[], "", "");
        assert_eq!(v4, new_detect_local_by_cidr("10.0.0.0/14"));
        assert_eq!(v6, new_detect_local_by_cidr("2002:0:0:1234::/64"));
    }
    let (v4, _) = get_local_detectors(
        "ClusterCIDR",
        &s(&["10.0.0.0/14", "10.4.0.0/14"]),
        &[],
        "",
        "",
    );
    assert_eq!(v4, new_detect_local_by_cidr("10.0.0.0/14"));

    // No CIDRs configured: no detection.
    let (v4, v6) = get_local_detectors("ClusterCIDR", &[], &[], "", "");
    assert_eq!((v4, v6), (noop.clone(), noop));
}

#[test]
fn local_detector_wiring_node_cidr() {
    let noop = new_no_op_local_detector();
    // NodeCIDR uses the node's podCIDRs, not the cluster CIDRs.
    let (v4, v6) = get_local_detectors(
        "NodeCIDR",
        &s(&["10.0.0.0/14"]),
        &s(&["10.0.0.0/24"]),
        "",
        "",
    );
    assert_eq!(v4, new_detect_local_by_cidr("10.0.0.0/24"));
    assert_eq!(v6, noop);

    // The configured string is kept verbatim (non-canonical v6 form).
    let (v4, v6) = get_local_detectors(
        "NodeCIDR",
        &[],
        &s(&["2002::1234:abcd:ffff:0:0/96"]),
        "",
        "",
    );
    assert_eq!(v4, noop);
    assert_eq!(v6, new_detect_local_by_cidr("2002::1234:abcd:ffff:0:0/96"));
}

#[test]
fn local_detector_wiring_interfaces_and_unspecified() {
    let (v4, v6) = get_local_detectors("BridgeInterface", &[], &[], "cbr0", "");
    assert_eq!(v4, new_detect_local_by_bridge_interface("cbr0"));
    assert_eq!(v6, v4);
    let (v4, v6) = get_local_detectors("InterfaceNamePrefix", &[], &[], "", "eth");
    assert_eq!(v4, new_detect_local_by_interface_name_prefix("eth"));
    assert_eq!(v6, v4);
    let noop = new_no_op_local_detector();
    for mode in ["", "bogus"] {
        let (v4, v6) = get_local_detectors(mode, &s(&["10.0.0.0/14"]), &[], "cbr0", "eth");
        assert_eq!((v4, v6), (noop.clone(), noop.clone()));
    }
}

fn svc() -> Service {
    Service {
        type_meta: TypeMeta {
            kind: "Service".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new("web").with_namespace("default"),
        spec: ServiceSpec {
            ports: vec![ServicePort {
                name: Some("http".to_string()),
                port: 80,
                target_port: Some(IntOrString::Int(8080)),
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            selector: Some(HashMap::new()),
            service_type: Some(ServiceType::ClusterIP),
            cluster_ip: Some("10.96.0.50".to_string()),
            ..ServiceSpec::default()
        },
        status: None,
    }
}

#[tokio::test]
async fn local_detector_wiring_marks_masq_for_non_local_sources() {
    // proxier.go:1137-1148: the masquerade rule is in the service's internal
    // traffic chain (KUBE-SVC-*), and only exists when there are endpoints.
    let tail = "-m tcp -p tcp -d 10.96.0.50 --dport 80 ! -s 10.244.0.0/16 -j KUBE-MARK-MASQ";
    let eps: HashMap<String, Vec<(String, Option<String>, u16)>> = HashMap::from([(
        "default/web".to_string(),
        vec![("10.244.1.1".to_string(), Some("http".to_string()), 8080)],
    )]);
    let (v4, _) = get_local_detectors("ClusterCIDR", &s(&["10.244.0.0/16"]), &[], "", "");
    let with = IptablesManager::for_testing(true).with_local_detector(v4);
    let rules = with.build_nat_rules(&[svc()], &eps, &[], "n").await;
    assert!(
        rules
            .lines()
            .any(|l| l.starts_with("-A KUBE-SVC-") && l.ends_with(tail)),
        "{rules}"
    );

    // No detector: the rule is not emitted.
    let rules = IptablesManager::for_testing(true)
        .build_nat_rules(&[svc()], &eps, &[], "n")
        .await;
    assert!(!rules.contains("! -s"), "{rules}");

    // No endpoints: no cluster IP capture at all (REJECT is in the filter table).
    let rules = IptablesManager::for_testing(true)
        .build_nat_rules(&[svc()], &HashMap::new(), &[], "n")
        .await;
    assert!(!rules.contains("-A KUBERNETES_RS-SERVICES"), "{rules}");
}

/// proxier.go:1131-1155: `--masquerade-all` marks all traffic to a cluster IP
/// for SNAT (in the service's internal traffic chain, only when it has
/// endpoints) and takes precedence over the local detector's `IfNotLocal` arm.
#[tokio::test]
async fn masquerade_all_marks_every_cluster_ip_packet() {
    let tail = "-m tcp -p tcp -d 10.96.0.50 --dport 80 -j KUBE-MARK-MASQ";
    let eps: HashMap<String, Vec<(String, Option<String>, u16)>> = HashMap::from([(
        "default/web".to_string(),
        vec![("10.244.1.1".to_string(), Some("http".to_string()), 8080)],
    )]);
    let has_all = |rules: &str| {
        rules
            .lines()
            .any(|l| l.starts_with("-A KUBE-SVC-") && l.ends_with(tail))
    };

    let rules = IptablesManager::for_testing(true)
        .with_masquerade_all(true)
        .build_nat_rules(&[svc()], &eps, &[], "n")
        .await;
    assert!(has_all(&rules), "{rules}");

    // Without the flag and without a detector there is no masquerade rule.
    let rules = IptablesManager::for_testing(true)
        .build_nat_rules(&[svc()], &eps, &[], "n")
        .await;
    assert!(!has_all(&rules), "{rules}");

    // With a local detector the flag still wins: no `! -s` arm.
    let (v4, _) = get_local_detectors("ClusterCIDR", &s(&["10.244.0.0/16"]), &[], "", "");
    let rules = IptablesManager::for_testing(true)
        .with_local_detector(v4)
        .with_masquerade_all(true)
        .build_nat_rules(&[svc()], &eps, &[], "n")
        .await;
    assert!(has_all(&rules), "{rules}");
    assert!(!rules.contains("! -s 10.244.0.0/16"), "{rules}");

    // No endpoints: no cluster IP capture at all.
    let rules = IptablesManager::for_testing(true)
        .with_masquerade_all(true)
        .build_nat_rules(&[svc()], &HashMap::new(), &[], "n")
        .await;
    assert!(!has_all(&rules), "{rules}");
}
