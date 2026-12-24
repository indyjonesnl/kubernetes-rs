//! Ports of `pkg/proxy/iptables/proxier_test.go` `TestOverallIPTablesRules`
//! (the per-service part of its expected output: top-level chains, the
//! postrouting/KUBE-FORWARD/KUBE-FIREWALL rules and the nfacct localhost
//! NodePort rules are not rendered by `render_service_rules`),
//! `TestNoEndpointsReject`, and the `ExternalTrafficPolicy`/`InternalTrafficPolicy`
//! no-local-endpoints DROP cases.

mod service_rules {
    use kubernetes_rs_common::resources::{EndpointSlice, Service};
    use kubernetes_rs_kube_proxy::endpointslice_cache::endpoints_map_from_slices;
    use kubernetes_rs_kube_proxy::iptables::IpFamily;
    use kubernetes_rs_kube_proxy::iptables::IptablesManager;
    use kubernetes_rs_kube_proxy::localdetector::new_detect_local_by_cidr;
    use kubernetes_rs_kube_proxy::proxier_rules::{render_service_rules, RenderInput};
    use kubernetes_rs_kube_proxy::service_map::service_port_map_from_services;
    use serde_json::{json, Value};
    use std::collections::BTreeMap;

    const NODE: &str = "test-node";

    fn svc(ns: &str, name: &str, spec: Value, status: Value) -> Service {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": {"name": name, "namespace": ns},
            "spec": spec, "status": status,
        }))
        .unwrap()
    }

    fn slice(ns: &str, name: &str, endpoints: Value) -> EndpointSlice {
        serde_json::from_value(json!({
            "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
            "metadata": {"name": format!("{name}-1"), "namespace": ns,
                "labels": {"kubernetes.io/service-name": name}},
            "addressType": "IPv4",
            "ports": [{"name": "p80", "port": 80, "protocol": "TCP"}],
            "endpoints": endpoints,
        }))
        .unwrap()
    }

    fn p80(node_port: u16) -> Value {
        let mut p = json!({"name": "p80", "port": 80, "protocol": "TCP", "targetPort": 80});
        if node_port != 0 {
            p["nodePort"] = node_port.into();
        }
        p
    }

    fn render(
        services: &[Service],
        slices: &[EndpointSlice],
        node_ip: Option<&str>,
        detector: bool,
    ) -> (Vec<String>, Vec<String>) {
        let svc_map = service_port_map_from_services(services, IpFamily::V4);
        let ep_map = endpoints_map_from_slices(NODE, "IPv4", slices);
        let labels = BTreeMap::new();
        let det = if detector {
            new_detect_local_by_cidr("10.0.0.0/8")
        } else {
            Default::default()
        };
        let input = RenderInput {
            localhost_nodeports_nfacct: false,
            services_chain: "KUBE-SERVICES",
            external_services_chain: "KUBE-EXTERNAL-SERVICES",
            nodeports_chain: "KUBE-NODEPORTS",
            firewall_chain: "KUBE-PROXY-FIREWALL",
            node_name: NODE,
            node_ip: node_ip.map(|s| s.parse().unwrap()),
            topology_labels: &labels,
            local_detector: &det,
            masquerade_all: false,
            recent_available: true,
            large_cluster_mode: false,
            updated_services: None,
        };
        let r = render_service_rules(&input, &svc_map, &ep_map);
        let mut nat: Vec<String> = r
            .nat_chains
            .lines()
            .chain(r.nat_rules.lines())
            .map(String::from)
            .collect();
        nat.sort();
        let mut filter: Vec<String> = r.filter_rules.lines().map(String::from).collect();
        filter.sort();
        (nat, filter)
    }

    fn sorted(text: &str) -> Vec<String> {
        let mut v: Vec<String> = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect();
        v.sort();
        v
    }

    /// `largeClusterMode` (`TestSyncProxyRulesLargeClusterMode`): the
    /// per-endpoint rules lose their comments, the others keep them
    /// (`appendServiceCommentLocked`, proxier.go:711-719).
    #[test]
    fn large_cluster_mode_drops_endpoint_comments() {
        let services = vec![svc(
            "ns1",
            "svc1",
            json!({"clusterIP": "172.30.0.41", "clusterIPs": ["172.30.0.41"],
            "sessionAffinity": "ClientIP",
            "ports": [{"name": "p80", "port": 80, "protocol": "TCP"}]}),
            json!({}),
        )];
        let slices = vec![slice(
            "ns1",
            "svc1",
            json!([{"addresses": ["10.180.0.1"]}, {"addresses": ["10.180.0.2"]}]),
        )];
        let svc_map = service_port_map_from_services(&services, IpFamily::V4);
        let ep_map = endpoints_map_from_slices(NODE, "IPv4", &slices);
        let topology = BTreeMap::new();
        let mut manager = IptablesManager::for_testing(true);
        manager.set_sync_period(std::time::Duration::from_secs(30));
        let lines = |m: &IptablesManager| {
            let (nat, _) = m.build_proxier_rules(&svc_map, &ep_map, &topology, NODE);
            nat.lines()
                .filter(|l| l.starts_with("-A KUBE-SEP-") || l.starts_with("-A KUBE-SVC-"))
                .map(String::from)
                .collect::<Vec<_>>()
        };
        let per_endpoint = |l: &String| l.starts_with("-A KUBE-SEP-") || l.contains("-j KUBE-SEP-");

        assert!(lines(&manager)
            .iter()
            .filter(|l| per_endpoint(l))
            .all(|l| l.contains("--comment")));

        manager.set_large_cluster_mode(true);
        let large = lines(&manager);
        assert_eq!(
            large.iter().filter(|l| per_endpoint(l)).count(),
            8,
            "{large:?}"
        );
        assert!(
            large
                .iter()
                .filter(|l| per_endpoint(l))
                .all(|l| !l.contains("--comment")),
            "{large:?}"
        );
    }

    #[test]
    fn overall_iptables_rules() {
        let services = vec![
            svc(
                "ns1",
                "svc1",
                json!({"clusterIP": "172.30.0.41", "clusterIPs": ["172.30.0.41"],
                "ports": [{"name": "p80", "port": 80, "protocol": "TCP"}]}),
                json!({}),
            ),
            svc(
                "ns2",
                "svc2",
                json!({"type": "LoadBalancer", "externalTrafficPolicy": "Local",
                "clusterIP": "172.30.0.42", "clusterIPs": ["172.30.0.42"],
                "ports": [p80(3001)], "externalIPs": ["192.168.99.22"],
                "healthCheckNodePort": 30000}),
                json!({"loadBalancer": {"ingress": [{"ip": "1.2.3.4"}]}}),
            ),
            svc(
                "ns3",
                "svc3",
                json!({"type": "NodePort", "clusterIP": "172.30.0.43",
                "clusterIPs": ["172.30.0.43"], "ports": [p80(3003)]}),
                json!({}),
            ),
            svc(
                "ns4",
                "svc4",
                json!({"type": "NodePort", "clusterIP": "172.30.0.44",
                "clusterIPs": ["172.30.0.44"], "externalIPs": ["192.168.99.33"],
                "ports": [p80(0)]}),
                json!({}),
            ),
            svc(
                "ns5",
                "svc5",
                json!({"type": "LoadBalancer", "externalTrafficPolicy": "Cluster",
                "clusterIP": "172.30.0.45", "clusterIPs": ["172.30.0.45"],
                "ports": [p80(3002)], "healthCheckNodePort": 30000,
                "loadBalancerSourceRanges": [" 203.0.113.0/25"],
                "sessionAffinity": "ClientIP",
                "sessionAffinityConfig": {"clientIP": {"timeoutSeconds": 10800}}}),
                json!({"loadBalancer": {"ingress": [{"ip": "5.6.7.8"}]}}),
            ),
            svc(
                "ns6",
                "svc6",
                json!({"type": "ClusterIP", "clusterIP": "172.30.0.46",
                "clusterIPs": ["172.30.0.46"], "ports": [p80(0)]}),
                json!({}),
            ),
        ];
        let slices = vec![
            slice("ns1", "svc1", json!([{"addresses": ["10.180.0.1"]}])),
            slice("ns2", "svc2", json!([{"addresses": ["10.180.0.2"]}])),
            slice("ns3", "svc3", json!([{"addresses": ["10.180.0.3"]}])),
            slice(
                "ns4",
                "svc4",
                json!([{"addresses": ["10.180.0.4"]},
                {"addresses": ["10.180.0.5"], "nodeName": NODE}]),
            ),
            slice("ns5", "svc5", json!([{"addresses": ["10.180.0.3"]}])),
        ];
        let (nat, filter) = render(&services, &slices, None, true);

        let expected_filter = r#"
            -A KUBE-NODEPORTS -m comment --comment "ns2/svc2:p80 health check node port" -m tcp -p tcp --dport 30000 -j ACCEPT
            -A KUBE-SERVICES -m comment --comment "ns6/svc6:p80 has no endpoints" -m tcp -p tcp -d 172.30.0.46 --dport 80 -j REJECT
            -A KUBE-EXTERNAL-SERVICES -m comment --comment "ns2/svc2:p80 has no local endpoints" -m tcp -p tcp -d 192.168.99.22 --dport 80 -j DROP
            -A KUBE-EXTERNAL-SERVICES -m comment --comment "ns2/svc2:p80 has no local endpoints" -m tcp -p tcp -d 1.2.3.4 --dport 80 -j DROP
            -A KUBE-EXTERNAL-SERVICES -m comment --comment "ns2/svc2:p80 has no local endpoints" -m addrtype --dst-type LOCAL -m tcp -p tcp --dport 3001 -j DROP
            -A KUBE-PROXY-FIREWALL -m comment --comment "ns5/svc5:p80 traffic not accepted by KUBE-FW-NUKIZ6OKUXPJNT4C" -m tcp -p tcp -d 5.6.7.8 --dport 80 -j DROP
        "#;
        assert_eq!(filter, sorted(expected_filter));

        let expected_nat = r#"
            :KUBE-EXT-4SW47YFZTEDKD3PK - [0:0]
            :KUBE-EXT-GNZBNJ2PO5MGZ6GT - [0:0]
            :KUBE-EXT-NUKIZ6OKUXPJNT4C - [0:0]
            :KUBE-EXT-X27LE4BHSL4DOUIK - [0:0]
            :KUBE-FW-NUKIZ6OKUXPJNT4C - [0:0]
            :KUBE-SEP-C6EBXVWJJZMIWKLZ - [0:0]
            :KUBE-SEP-I77PXRDZVX7PMWMN - [0:0]
            :KUBE-SEP-OYPFS5VJICHGATKP - [0:0]
            :KUBE-SEP-RS4RBKLTHTF2IUXJ - [0:0]
            :KUBE-SEP-SXIVWICOYRO3J4NJ - [0:0]
            :KUBE-SEP-UKSFD7AGPMPPLUHC - [0:0]
            :KUBE-SVC-4SW47YFZTEDKD3PK - [0:0]
            :KUBE-SVC-GNZBNJ2PO5MGZ6GT - [0:0]
            :KUBE-SVC-NUKIZ6OKUXPJNT4C - [0:0]
            :KUBE-SVC-X27LE4BHSL4DOUIK - [0:0]
            :KUBE-SVC-XPGD46QRK7WJZT7O - [0:0]
            -A KUBE-NODEPORTS -m comment --comment ns2/svc2:p80 -m tcp -p tcp --dport 3001 -j KUBE-EXT-GNZBNJ2PO5MGZ6GT
            -A KUBE-NODEPORTS -m comment --comment ns3/svc3:p80 -m tcp -p tcp --dport 3003 -j KUBE-EXT-X27LE4BHSL4DOUIK
            -A KUBE-NODEPORTS -m comment --comment ns5/svc5:p80 -m tcp -p tcp --dport 3002 -j KUBE-EXT-NUKIZ6OKUXPJNT4C
            -A KUBE-SERVICES -m comment --comment "ns1/svc1:p80 cluster IP" -m tcp -p tcp -d 172.30.0.41 --dport 80 -j KUBE-SVC-XPGD46QRK7WJZT7O
            -A KUBE-SERVICES -m comment --comment "ns2/svc2:p80 cluster IP" -m tcp -p tcp -d 172.30.0.42 --dport 80 -j KUBE-SVC-GNZBNJ2PO5MGZ6GT
            -A KUBE-SERVICES -m comment --comment "ns2/svc2:p80 external IP" -m tcp -p tcp -d 192.168.99.22 --dport 80 -j KUBE-EXT-GNZBNJ2PO5MGZ6GT
            -A KUBE-SERVICES -m comment --comment "ns2/svc2:p80 loadbalancer IP" -m tcp -p tcp -d 1.2.3.4 --dport 80 -j KUBE-EXT-GNZBNJ2PO5MGZ6GT
            -A KUBE-SERVICES -m comment --comment "ns3/svc3:p80 cluster IP" -m tcp -p tcp -d 172.30.0.43 --dport 80 -j KUBE-SVC-X27LE4BHSL4DOUIK
            -A KUBE-SERVICES -m comment --comment "ns4/svc4:p80 cluster IP" -m tcp -p tcp -d 172.30.0.44 --dport 80 -j KUBE-SVC-4SW47YFZTEDKD3PK
            -A KUBE-SERVICES -m comment --comment "ns4/svc4:p80 external IP" -m tcp -p tcp -d 192.168.99.33 --dport 80 -j KUBE-EXT-4SW47YFZTEDKD3PK
            -A KUBE-SERVICES -m comment --comment "ns5/svc5:p80 cluster IP" -m tcp -p tcp -d 172.30.0.45 --dport 80 -j KUBE-SVC-NUKIZ6OKUXPJNT4C
            -A KUBE-SERVICES -m comment --comment "ns5/svc5:p80 loadbalancer IP" -m tcp -p tcp -d 5.6.7.8 --dport 80 -j KUBE-FW-NUKIZ6OKUXPJNT4C
            -A KUBE-EXT-4SW47YFZTEDKD3PK -m comment --comment "masquerade traffic for ns4/svc4:p80 external destinations" -j KUBE-MARK-MASQ
            -A KUBE-EXT-4SW47YFZTEDKD3PK -j KUBE-SVC-4SW47YFZTEDKD3PK
            -A KUBE-EXT-GNZBNJ2PO5MGZ6GT -m comment --comment "pod traffic for ns2/svc2:p80 external destinations" -s 10.0.0.0/8 -j KUBE-SVC-GNZBNJ2PO5MGZ6GT
            -A KUBE-EXT-GNZBNJ2PO5MGZ6GT -m comment --comment "masquerade LOCAL traffic for ns2/svc2:p80 external destinations" -m addrtype --src-type LOCAL -j KUBE-MARK-MASQ
            -A KUBE-EXT-GNZBNJ2PO5MGZ6GT -m comment --comment "route LOCAL traffic for ns2/svc2:p80 external destinations" -m addrtype --src-type LOCAL -j KUBE-SVC-GNZBNJ2PO5MGZ6GT
            -A KUBE-EXT-NUKIZ6OKUXPJNT4C -m comment --comment "masquerade traffic for ns5/svc5:p80 external destinations" -j KUBE-MARK-MASQ
            -A KUBE-EXT-NUKIZ6OKUXPJNT4C -j KUBE-SVC-NUKIZ6OKUXPJNT4C
            -A KUBE-EXT-X27LE4BHSL4DOUIK -m comment --comment "masquerade traffic for ns3/svc3:p80 external destinations" -j KUBE-MARK-MASQ
            -A KUBE-EXT-X27LE4BHSL4DOUIK -j KUBE-SVC-X27LE4BHSL4DOUIK
            -A KUBE-FW-NUKIZ6OKUXPJNT4C -m comment --comment "ns5/svc5:p80 loadbalancer IP" -s 203.0.113.0/25 -j KUBE-EXT-NUKIZ6OKUXPJNT4C
            -A KUBE-FW-NUKIZ6OKUXPJNT4C -m comment --comment "other traffic to ns5/svc5:p80 will be dropped by KUBE-PROXY-FIREWALL"
            -A KUBE-SEP-C6EBXVWJJZMIWKLZ -m comment --comment ns4/svc4:p80 -s 10.180.0.5 -j KUBE-MARK-MASQ
            -A KUBE-SEP-C6EBXVWJJZMIWKLZ -m comment --comment ns4/svc4:p80 -m tcp -p tcp -j DNAT --to-destination 10.180.0.5:80
            -A KUBE-SEP-I77PXRDZVX7PMWMN -m comment --comment ns5/svc5:p80 -s 10.180.0.3 -j KUBE-MARK-MASQ
            -A KUBE-SEP-I77PXRDZVX7PMWMN -m comment --comment ns5/svc5:p80 -m recent --name KUBE-SEP-I77PXRDZVX7PMWMN --set -m tcp -p tcp -j DNAT --to-destination 10.180.0.3:80
            -A KUBE-SEP-OYPFS5VJICHGATKP -m comment --comment ns3/svc3:p80 -s 10.180.0.3 -j KUBE-MARK-MASQ
            -A KUBE-SEP-OYPFS5VJICHGATKP -m comment --comment ns3/svc3:p80 -m tcp -p tcp -j DNAT --to-destination 10.180.0.3:80
            -A KUBE-SEP-RS4RBKLTHTF2IUXJ -m comment --comment ns2/svc2:p80 -s 10.180.0.2 -j KUBE-MARK-MASQ
            -A KUBE-SEP-RS4RBKLTHTF2IUXJ -m comment --comment ns2/svc2:p80 -m tcp -p tcp -j DNAT --to-destination 10.180.0.2:80
            -A KUBE-SEP-SXIVWICOYRO3J4NJ -m comment --comment ns1/svc1:p80 -s 10.180.0.1 -j KUBE-MARK-MASQ
            -A KUBE-SEP-SXIVWICOYRO3J4NJ -m comment --comment ns1/svc1:p80 -m tcp -p tcp -j DNAT --to-destination 10.180.0.1:80
            -A KUBE-SEP-UKSFD7AGPMPPLUHC -m comment --comment ns4/svc4:p80 -s 10.180.0.4 -j KUBE-MARK-MASQ
            -A KUBE-SEP-UKSFD7AGPMPPLUHC -m comment --comment ns4/svc4:p80 -m tcp -p tcp -j DNAT --to-destination 10.180.0.4:80
            -A KUBE-SVC-4SW47YFZTEDKD3PK -m comment --comment "ns4/svc4:p80 cluster IP" -m tcp -p tcp -d 172.30.0.44 --dport 80 ! -s 10.0.0.0/8 -j KUBE-MARK-MASQ
            -A KUBE-SVC-4SW47YFZTEDKD3PK -m comment --comment "ns4/svc4:p80 -> 10.180.0.4:80" -m statistic --mode random --probability 0.5000000000 -j KUBE-SEP-UKSFD7AGPMPPLUHC
            -A KUBE-SVC-4SW47YFZTEDKD3PK -m comment --comment "ns4/svc4:p80 -> 10.180.0.5:80" -j KUBE-SEP-C6EBXVWJJZMIWKLZ
            -A KUBE-SVC-GNZBNJ2PO5MGZ6GT -m comment --comment "ns2/svc2:p80 cluster IP" -m tcp -p tcp -d 172.30.0.42 --dport 80 ! -s 10.0.0.0/8 -j KUBE-MARK-MASQ
            -A KUBE-SVC-GNZBNJ2PO5MGZ6GT -m comment --comment "ns2/svc2:p80 -> 10.180.0.2:80" -j KUBE-SEP-RS4RBKLTHTF2IUXJ
            -A KUBE-SVC-NUKIZ6OKUXPJNT4C -m comment --comment "ns5/svc5:p80 cluster IP" -m tcp -p tcp -d 172.30.0.45 --dport 80 ! -s 10.0.0.0/8 -j KUBE-MARK-MASQ
            -A KUBE-SVC-NUKIZ6OKUXPJNT4C -m comment --comment "ns5/svc5:p80 -> 10.180.0.3:80" -m recent --name KUBE-SEP-I77PXRDZVX7PMWMN --rcheck --seconds 10800 --reap -j KUBE-SEP-I77PXRDZVX7PMWMN
            -A KUBE-SVC-NUKIZ6OKUXPJNT4C -m comment --comment "ns5/svc5:p80 -> 10.180.0.3:80" -j KUBE-SEP-I77PXRDZVX7PMWMN
            -A KUBE-SVC-X27LE4BHSL4DOUIK -m comment --comment "ns3/svc3:p80 cluster IP" -m tcp -p tcp -d 172.30.0.43 --dport 80 ! -s 10.0.0.0/8 -j KUBE-MARK-MASQ
            -A KUBE-SVC-X27LE4BHSL4DOUIK -m comment --comment "ns3/svc3:p80 -> 10.180.0.3:80" -j KUBE-SEP-OYPFS5VJICHGATKP
            -A KUBE-SVC-XPGD46QRK7WJZT7O -m comment --comment "ns1/svc1:p80 cluster IP" -m tcp -p tcp -d 172.30.0.41 --dport 80 ! -s 10.0.0.0/8 -j KUBE-MARK-MASQ
            -A KUBE-SVC-XPGD46QRK7WJZT7O -m comment --comment "ns1/svc1:p80 -> 10.180.0.1:80" -j KUBE-SEP-SXIVWICOYRO3J4NJ
        "#;
        assert_eq!(nat, sorted(expected_nat));
    }

    /// An internalTrafficPolicy=Local service with only remote endpoints:
    /// ClusterIP traffic is dropped (`has no local endpoints`), not rejected.
    #[test]
    fn internal_policy_local_without_local_endpoints_drops() {
        let services = vec![svc(
            "ns1",
            "svc1",
            json!({"clusterIP": "172.30.0.41", "clusterIPs": ["172.30.0.41"],
                "internalTrafficPolicy": "Local", "ports": [p80(0)]}),
            json!({}),
        )];
        let slices = vec![slice("ns1", "svc1", json!([{"addresses": ["10.180.0.1"]}]))];
        let (nat, filter) = render(&services, &slices, None, false);
        assert_eq!(
            filter,
            vec![r#"-A KUBE-SERVICES -m comment --comment "ns1/svc1:p80 has no local endpoints" -m tcp -p tcp -d 172.30.0.41 --dport 80 -j DROP"#.to_string()]
        );
        // No cluster IP capture and no KUBE-SVL chain without local endpoints.
        assert!(!nat.iter().any(|l| l.contains("cluster IP")), "{nat:?}");
        assert!(!nat.iter().any(|l| l.contains("KUBE-SVL-")), "{nat:?}");
    }

    /// internalTrafficPolicy=Local with a local endpoint dispatches the
    /// ClusterIP to the KUBE-SVL chain holding only local endpoints.
    #[test]
    fn internal_policy_local_uses_svl_chain() {
        let services = vec![svc(
            "ns1",
            "svc1",
            json!({"clusterIP": "172.30.0.41", "clusterIPs": ["172.30.0.41"],
                "internalTrafficPolicy": "Local", "ports": [p80(0)]}),
            json!({}),
        )];
        let slices = vec![slice(
            "ns1",
            "svc1",
            json!([{"addresses": ["10.180.0.1"]},
                {"addresses": ["10.180.0.2"], "nodeName": NODE}]),
        )];
        let (nat, _) = render(&services, &slices, None, false);
        let svl: Vec<&String> = nat.iter().filter(|l| l.contains("-j KUBE-SVL-")).collect();
        assert_eq!(svl.len(), 1, "{nat:?}");
        assert!(svl[0].starts_with("-A KUBE-SERVICES "), "{svl:?}");
        assert!(nat.iter().any(|l| l.contains("-> 10.180.0.2:80")));
        assert!(!nat.iter().any(|l| l.contains("10.180.0.1:80")));
    }

    /// `allowFromNode`: a source range containing the node IP also admits the
    /// load-balancer VIP itself as a source.
    #[test]
    fn firewall_allows_vip_when_node_in_source_range() {
        let services = vec![svc(
            "ns1",
            "svc1",
            json!({"type": "LoadBalancer", "clusterIP": "172.30.0.41",
                "clusterIPs": ["172.30.0.41"], "ports": [p80(3001)],
                "loadBalancerSourceRanges": ["192.168.0.0/24"]}),
            json!({"loadBalancer": {"ingress": [{"ip": "1.2.3.4"}]}}),
        )];
        let slices = vec![slice("ns1", "svc1", json!([{"addresses": ["10.180.0.1"]}]))];
        let (with_node, _) = render(&services, &slices, Some("192.168.0.2"), false);
        assert!(with_node
            .iter()
            .any(|l| l.contains("-s 1.2.3.4 -j KUBE-EXT-")));
        let (without, _) = render(&services, &slices, Some("10.9.9.9"), false);
        assert!(!without
            .iter()
            .any(|l| l.contains("-s 1.2.3.4 -j KUBE-EXT-")));
    }

    /// `serviceNoLocalEndpointsTotalInternal/External` (proxier.go:1031,1037)
    /// count the DROPped service ports.
    #[test]
    fn counts_services_without_local_endpoints() {
        let services = vec![
            svc(
                "ns1",
                "svc1",
                json!({"clusterIP": "172.30.0.41", "clusterIPs": ["172.30.0.41"],
                "internalTrafficPolicy": "Local", "ports": [p80(0)]}),
                json!({}),
            ),
            svc(
                "ns2",
                "svc2",
                json!({"type": "NodePort", "externalTrafficPolicy": "Local",
                "clusterIP": "172.30.0.42", "clusterIPs": ["172.30.0.42"],
                "ports": [p80(3001)]}),
                json!({}),
            ),
        ];
        let slices = vec![
            slice("ns1", "svc1", json!([{"addresses": ["10.180.0.1"]}])),
            slice("ns2", "svc2", json!([{"addresses": ["10.180.0.2"]}])),
        ];
        let svc_map = service_port_map_from_services(&services, IpFamily::V4);
        let ep_map = endpoints_map_from_slices(NODE, "IPv4", &slices);
        let labels = BTreeMap::new();
        let det = Default::default();
        let input = RenderInput {
            localhost_nodeports_nfacct: false,
            services_chain: "KUBE-SERVICES",
            external_services_chain: "KUBE-EXTERNAL-SERVICES",
            nodeports_chain: "KUBE-NODEPORTS",
            firewall_chain: "KUBE-PROXY-FIREWALL",
            node_name: NODE,
            node_ip: None,
            topology_labels: &labels,
            local_detector: &det,
            masquerade_all: false,
            recent_available: true,
            large_cluster_mode: false,
            updated_services: None,
        };
        let r = render_service_rules(&input, &svc_map, &ep_map);
        assert_eq!(r.no_local_endpoints_internal, 1);
        assert_eq!(r.no_local_endpoints_external, 1);
    }
}
