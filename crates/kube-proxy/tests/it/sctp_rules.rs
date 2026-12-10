//! SCTP Services render like TCP/UDP ones (iptables/proxier.go:932
//! `protocol := strings.ToLower(string(svcInfo.Protocol()))`, `-p <protocol>`
//! on every capture rule, including NodePort :1139-1145).

use kubernetes_rs_common::resources::{
    IntOrString, Service, ServicePort, ServiceSpec, ServiceType,
};
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_kube_proxy::iptables::IptablesManager;
use std::collections::HashMap;

fn sctp_service() -> Service {
    Service {
        type_meta: TypeMeta {
            kind: "Service".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new("sctp").with_namespace("default"),
        spec: ServiceSpec {
            ports: vec![ServicePort {
                name: Some("s".to_string()),
                port: 9999,
                target_port: Some(IntOrString::Int(9999)),
                protocol: "SCTP".to_string(),
                node_port: Some(30999),
                app_protocol: None,
            }],
            service_type: Some(ServiceType::NodePort),
            cluster_ip: Some("10.96.0.60".to_string()),
            ..ServiceSpec::default()
        },
        status: None,
    }
}

#[tokio::test]
async fn sctp_service_is_captured_with_sctp_protocol() {
    let mut eps = HashMap::new();
    eps.insert(
        "default/sctp".to_string(),
        vec![("10.244.0.9".to_string(), Some("s".to_string()), 9999u16)],
    );
    let rules = IptablesManager::for_testing(true)
        .build_nat_rules(&[sctp_service()], &eps, &[], "n")
        .await;
    for expected in [
        // ClusterIP capture, NodePort capture and the endpoint DNAT, as
        // proxier.go:1131-1145 / writeServiceToEndpointRules render them.
        "-A KUBERNETES_RS-SERVICES -m comment --comment \"default/sctp:s cluster IP\" -m sctp -p sctp -d 10.96.0.60 --dport 9999",
        "-A KUBERNETES_RS-NODEPORTS -m comment --comment default/sctp:s -m sctp -p sctp --dport 30999",
        "-m sctp -p sctp -j DNAT --to-destination 10.244.0.9:9999",
    ] {
        assert!(rules.contains(expected), "missing {expected:?} in\n{rules}");
    }
    assert!(!rules.contains("-p tcp"), "{rules}");
}
