//! Unit tests moved from `src/commands/expose.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use kubernetes_rs_client::http::ApiClient;
    pub use serde_json::{json, Value};
    pub use std::collections::BTreeMap;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::expose::*;
    use serde_json::json;

    #[test]
    fn test_extract_selector_deployment() {
        let deployment = json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "nginx",
                "labels": {"app": "nginx"}
            },
            "spec": {
                "selector": {
                    "matchLabels": {
                        "app": "nginx"
                    }
                },
                "template": {
                    "spec": {
                        "containers": [{"name": "nginx", "image": "nginx", "ports": [{"containerPort": 80}]}]
                    }
                }
            }
        });

        let selector = extract_selector("deployment", &deployment).unwrap();
        let mut expected = BTreeMap::new();
        expected.insert("app".to_string(), "nginx".to_string());
        assert_eq!(selector, expected);
    }

    #[test]
    fn test_extract_selector_pod() {
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "nginx",
                "labels": {
                    "app": "nginx",
                    "tier": "frontend"
                }
            },
            "spec": {
                "containers": [{"name": "nginx", "image": "nginx"}]
            }
        });

        let selector = extract_selector("pod", &pod).unwrap();
        assert_eq!(selector.get("app").unwrap(), "nginx");
        assert_eq!(selector.get("tier").unwrap(), "frontend");
        assert_eq!(selector.len(), 2);
    }

    #[test]
    fn test_extract_selector_replication_controller() {
        let rc = json!({
            "apiVersion": "v1",
            "kind": "ReplicationController",
            "metadata": {"name": "nginx"},
            "spec": {
                "selector": {
                    "app": "nginx"
                },
                "template": {
                    "spec": {
                        "containers": [{"name": "nginx", "image": "nginx"}]
                    }
                }
            }
        });

        let selector = extract_selector("rc", &rc).unwrap();
        let mut expected = BTreeMap::new();
        expected.insert("app".to_string(), "nginx".to_string());
        assert_eq!(selector, expected);
    }

    #[test]
    fn test_extract_selector_replicaset() {
        let rs = json!({
            "apiVersion": "apps/v1",
            "kind": "ReplicaSet",
            "metadata": {"name": "nginx"},
            "spec": {
                "selector": {
                    "matchLabels": {
                        "app": "nginx",
                        "version": "v1"
                    }
                }
            }
        });

        let selector = extract_selector("rs", &rs).unwrap();
        assert_eq!(selector.get("app").unwrap(), "nginx");
        assert_eq!(selector.get("version").unwrap(), "v1");
    }

    #[test]
    fn test_extract_selector_service() {
        let svc = json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": "nginx"},
            "spec": {
                "selector": {
                    "app": "nginx"
                },
                "ports": [{"port": 80}]
            }
        });

        let selector = extract_selector("svc", &svc).unwrap();
        let mut expected = BTreeMap::new();
        expected.insert("app".to_string(), "nginx".to_string());
        assert_eq!(selector, expected);
    }

    #[test]
    fn test_extract_selector_missing_labels_fails() {
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "nginx"},
            "spec": {}
        });

        let result = extract_selector("pod", &pod);
        assert!(result.is_err());
    }

    #[test]
    fn test_build_service_basic() {
        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "nginx".to_string());

        let svc = build_service("nginx", "default", &selector, 80, None, "TCP", None);

        assert_eq!(svc["metadata"]["name"], "nginx");
        assert_eq!(svc["metadata"]["namespace"], "default");
        assert_eq!(svc["spec"]["selector"]["app"], "nginx");
        assert_eq!(svc["spec"]["ports"][0]["port"], 80);
        assert_eq!(svc["spec"]["ports"][0]["targetPort"], 80);
        assert_eq!(svc["spec"]["ports"][0]["protocol"], "TCP");
        assert!(svc["spec"]["type"].is_null());
    }

    #[test]
    fn test_build_service_with_target_port() {
        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "web".to_string());

        let svc = build_service(
            "web-svc",
            "production",
            &selector,
            80,
            Some(8080),
            "TCP",
            None,
        );

        assert_eq!(svc["spec"]["ports"][0]["port"], 80);
        assert_eq!(svc["spec"]["ports"][0]["targetPort"], 8080);
    }

    #[test]
    fn test_build_service_with_type() {
        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "frontend".to_string());

        let svc = build_service(
            "frontend",
            "default",
            &selector,
            443,
            None,
            "TCP",
            Some("NodePort"),
        );

        assert_eq!(svc["spec"]["type"], "NodePort");
    }

    #[test]
    fn test_build_service_udp_protocol() {
        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "dns".to_string());

        let svc = build_service("dns-svc", "kube-system", &selector, 53, None, "UDP", None);

        assert_eq!(svc["spec"]["ports"][0]["protocol"], "UDP");
    }

    #[test]
    fn test_build_service_with_custom_name() {
        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "nginx".to_string());

        let svc = build_service(
            "my-custom-name",
            "default",
            &selector,
            80,
            None,
            "TCP",
            Some("LoadBalancer"),
        );

        assert_eq!(svc["metadata"]["name"], "my-custom-name");
        assert_eq!(svc["spec"]["type"], "LoadBalancer");
    }

    #[test]
    fn test_extract_ports_from_pod() {
        let pod = json!({
            "spec": {
                "containers": [{
                    "name": "nginx",
                    "ports": [{"containerPort": 80}, {"containerPort": 443}]
                }]
            }
        });

        let ports = extract_ports(&pod);
        assert_eq!(ports, vec![80, 443]);
    }

    #[test]
    fn test_extract_ports_from_deployment_template() {
        let deploy = json!({
            "spec": {
                "template": {
                    "spec": {
                        "containers": [{
                            "name": "app",
                            "ports": [{"containerPort": 8080}]
                        }]
                    }
                }
            }
        });

        let ports = extract_ports(&deploy);
        assert_eq!(ports, vec![8080]);
    }

    #[test]
    fn test_extract_ports_no_ports() {
        let resource = json!({
            "spec": {
                "containers": [{
                    "name": "app"
                }]
            }
        });

        let ports = extract_ports(&resource);
        assert!(ports.is_empty());
    }

    #[test]
    fn test_resource_path_valid_types() {
        assert_eq!(
            resource_path("pod", "default", "nginx").unwrap(),
            "/api/v1/namespaces/default/pods/nginx"
        );
        assert_eq!(
            resource_path("deploy", "prod", "web").unwrap(),
            "/apis/apps/v1/namespaces/prod/deployments/web"
        );
        assert_eq!(
            resource_path("rc", "default", "app").unwrap(),
            "/api/v1/namespaces/default/replicationcontrollers/app"
        );
        assert_eq!(
            resource_path("rs", "default", "app").unwrap(),
            "/apis/apps/v1/namespaces/default/replicasets/app"
        );
        assert_eq!(
            resource_path("svc", "default", "app").unwrap(),
            "/api/v1/namespaces/default/services/app"
        );
    }

    #[test]
    fn test_resource_path_invalid_type() {
        assert!(resource_path("configmap", "default", "foo").is_err());
    }

    #[test]
    fn test_extract_selector_unsupported_type() {
        let resource = json!({"spec": {}});
        let result = extract_selector("configmap", &resource);
        assert!(result.is_err());
    }

    #[test]
    fn test_extract_selector_empty_labels_fails() {
        let pod = json!({
            "metadata": {
                "labels": {}
            }
        });
        let result = extract_selector("pod", &pod);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("selectors"));
    }

    #[test]
    fn test_extract_ports_multiple_containers() {
        let resource = json!({
            "spec": {
                "containers": [
                    {"name": "web", "ports": [{"containerPort": 80}]},
                    {"name": "api", "ports": [{"containerPort": 8080}]}
                ]
            }
        });
        let ports = extract_ports(&resource);
        assert_eq!(ports, vec![80, 8080]);
    }

    #[test]
    fn test_extract_ports_no_containers() {
        let resource = json!({"spec": {}});
        let ports = extract_ports(&resource);
        assert!(ports.is_empty());
    }

    #[test]
    fn test_build_service_multiple_selectors() {
        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "web".to_string());
        selector.insert("version".to_string(), "v2".to_string());

        let svc = build_service(
            "web",
            "staging",
            &selector,
            443,
            Some(8443),
            "TCP",
            Some("ClusterIP"),
        );
        assert_eq!(svc["spec"]["selector"]["app"], "web");
        assert_eq!(svc["spec"]["selector"]["version"], "v2");
        assert_eq!(svc["spec"]["type"], "ClusterIP");
        assert_eq!(svc["metadata"]["namespace"], "staging");
    }

    #[test]
    fn test_resource_path_all_aliases() {
        // Test all aliases resolve correctly
        assert_eq!(
            resource_path("po", "default", "x").unwrap(),
            "/api/v1/namespaces/default/pods/x"
        );
        assert_eq!(
            resource_path("pods", "default", "x").unwrap(),
            "/api/v1/namespaces/default/pods/x"
        );
        assert_eq!(
            resource_path("services", "default", "x").unwrap(),
            "/api/v1/namespaces/default/services/x"
        );
        assert_eq!(
            resource_path("replicationcontrollers", "default", "x").unwrap(),
            "/api/v1/namespaces/default/replicationcontrollers/x"
        );
        assert_eq!(
            resource_path("deployments", "default", "x").unwrap(),
            "/apis/apps/v1/namespaces/default/deployments/x"
        );
        assert_eq!(
            resource_path("replicasets", "default", "x").unwrap(),
            "/apis/apps/v1/namespaces/default/replicasets/x"
        );
    }

    #[test]
    fn test_extract_selector_deployment_missing_match_labels() {
        let deploy = json!({
            "spec": {
                "selector": {
                    "matchExpressions": [{"key": "app", "operator": "In", "values": ["nginx"]}]
                }
            }
        });
        let result = extract_selector("deployment", &deploy);
        assert!(result.is_err());
    }

    #[test]
    fn test_extract_ports_empty_ports_array() {
        let resource = json!({
            "spec": {
                "containers": [{
                    "name": "app",
                    "ports": []
                }]
            }
        });
        let ports = extract_ports(&resource);
        assert!(ports.is_empty());
    }

    #[test]
    fn test_build_service_apiversion_and_kind() {
        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "test".to_string());

        let svc = build_service("test", "default", &selector, 80, None, "TCP", None);
        assert_eq!(svc["apiVersion"], "v1");
        assert_eq!(svc["kind"], "Service");
    }

    #[test]
    fn test_extract_selector_service_missing_selector() {
        let svc = json!({
            "spec": {
                "ports": [{"port": 80}]
            }
        });
        let result = extract_selector("svc", &svc);
        assert!(result.is_err());
    }

    #[test]
    fn test_resource_path_rc_aliases() {
        // Both "replicationcontroller" and "rc" must resolve to the core v1 API path
        assert_eq!(
            resource_path("replicationcontroller", "default", "my-rc").unwrap(),
            "/api/v1/namespaces/default/replicationcontrollers/my-rc"
        );
        assert_eq!(
            resource_path("rc", "my-ns", "web-rc").unwrap(),
            "/api/v1/namespaces/my-ns/replicationcontrollers/web-rc"
        );
        assert_eq!(
            resource_path("replicationcontrollers", "prod", "app").unwrap(),
            "/api/v1/namespaces/prod/replicationcontrollers/app"
        );
    }

    #[test]
    fn test_extract_selector_rc_uses_spec_selector() {
        // RC selectors live at .spec.selector (flat map), not .spec.selector.matchLabels
        let rc = json!({
            "apiVersion": "v1",
            "kind": "ReplicationController",
            "metadata": {"name": "web-rc"},
            "spec": {
                "selector": {
                    "app": "web",
                    "tier": "frontend"
                },
                "template": {
                    "spec": {
                        "containers": [{"name": "nginx", "image": "nginx"}]
                    }
                }
            }
        });

        // All three aliases should work
        for alias in &["replicationcontroller", "replicationcontrollers", "rc"] {
            let selector = extract_selector(alias, &rc).unwrap();
            assert_eq!(selector.get("app").unwrap(), "web");
            assert_eq!(selector.get("tier").unwrap(), "frontend");
            assert_eq!(selector.len(), 2);
        }
    }
}

/// Ports of the extra-flag handling in expose.go `parseLabels` (:581) and
/// generate/versioned/service.go `generateService` (:200-247).
mod expose_extras {
    use kubernetes_rs_kubectl::commands::expose::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn base() -> serde_json::Value {
        build_service("s", "ns", &BTreeMap::new(), 80, None, "TCP", None)
    }

    #[test]
    fn parse_label_spec_matches_upstream_errors() {
        let m = parse_label_spec("a=b,c=d").unwrap();
        assert_eq!(m["a"], "b");
        assert_eq!(m["c"], "d");
        assert_eq!(parse_label_spec("").unwrap_err(), "no label spec passed");
        assert_eq!(
            parse_label_spec("a=b=c").unwrap_err(),
            "unexpected label spec: a=b=c"
        );
        assert_eq!(
            parse_label_spec("=x").unwrap_err(),
            "unexpected empty label key"
        );
    }

    #[test]
    fn extras_set_ips_affinity_and_labels() {
        let mut svc = base();
        svc["spec"]["type"] = json!("LoadBalancer");
        let labels = parse_label_spec("app=web").unwrap();
        let extras = ExposeExtras {
            external_ip: Some("1.2.3.4".into()),
            load_balancer_ip: Some("5.6.7.8".into()),
            session_affinity: Some("ClientIP".into()),
            cluster_ip: Some("None".into()),
            ..Default::default()
        };
        apply_extras(&mut svc, Some(&labels), &extras).unwrap();
        assert_eq!(svc["metadata"]["labels"]["app"], "web");
        assert_eq!(svc["spec"]["externalIPs"][0], "1.2.3.4");
        assert_eq!(svc["spec"]["loadBalancerIP"], "5.6.7.8");
        assert_eq!(svc["spec"]["sessionAffinity"], "ClientIP");
        assert_eq!(svc["spec"]["clusterIP"], "None");
    }

    #[test]
    fn load_balancer_ip_is_ignored_for_other_types_and_bad_affinity_errors() {
        let mut svc = base();
        let extras = ExposeExtras {
            load_balancer_ip: Some("5.6.7.8".into()),
            ..Default::default()
        };
        apply_extras(&mut svc, None, &extras).unwrap();
        assert!(svc["spec"].get("loadBalancerIP").is_none());
        let bad = ExposeExtras {
            session_affinity: Some("Sticky".into()),
            ..Default::default()
        };
        assert_eq!(
            apply_extras(&mut svc, None, &bad).unwrap_err(),
            "unknown session affinity: Sticky"
        );
    }

    #[test]
    fn test_resolve_ports_headless_allows_zero_ports() {
        // expose.go:336-352
        assert_eq!(resolve_ports(None, &[], true).unwrap(), Vec::<i32>::new());
        assert_eq!(
            resolve_ports(None, &[], false).unwrap_err().to_string(),
            "couldn't find port via --port flag or introspection"
        );
        assert_eq!(resolve_ports(Some(8080), &[], true).unwrap(), vec![8080]);
        assert_eq!(resolve_ports(None, &[80], false).unwrap(), vec![80]);
        // multiple introspected ports are all reused
        assert_eq!(
            resolve_ports(None, &[80, 443], false).unwrap(),
            vec![80, 443]
        );
    }

    #[test]
    fn test_extract_ports_dedupes_and_reads_services() {
        let pod = json!({"spec": {"containers": [
            {"ports": [{"containerPort": 80}, {"containerPort": 80, "protocol": "UDP"}]},
            {"ports": [{"containerPort": 80}]}
        ]}});
        assert_eq!(extract_ports(&pod), vec![80]);
        let svc = json!({"kind": "Service", "spec": {"ports": [
            {"port": 80, "targetPort": 8080}, {"port": 53, "protocol": "UDP"}]}});
        assert_eq!(extract_ports(&svc), vec![80, 53]);
        assert_eq!(extract_protocols(&svc)[&53], vec!["UDP".to_string()]);
        assert_eq!(extract_protocols(&svc)[&80], vec!["TCP".to_string()]);
    }

    #[test]
    fn test_build_service_ports_multi_names_and_protocols() {
        // expose.go:456-522: port-N names, per-port protocol from the object
        let pod = json!({"spec": {"containers": [{"ports": [
            {"containerPort": 80}, {"containerPort": 53, "protocol": "UDP"}]}]}});
        let ports = extract_ports(&pod);
        let got = build_service_ports(&ports, "", &extract_protocols(&pod), None);
        assert_eq!(
            got,
            vec![
                json!({"name": "port-1", "port": 80, "protocol": "TCP", "targetPort": 80}),
                json!({"name": "port-2", "port": 53, "protocol": "UDP", "targetPort": 53}),
            ]
        );
        // --protocol stomps the object's protocols; --target-port is shared
        let got = build_service_ports(&ports, "SCTP", &extract_protocols(&pod), Some(9000));
        assert!(got
            .iter()
            .all(|p| p["protocol"] == "SCTP" && p["targetPort"] == 9000));
        // a single port is unnamed
        let got = build_service_ports(&[80], "", &BTreeMap::new(), None);
        assert_eq!(
            got,
            vec![json!({"port": 80, "protocol": "TCP", "targetPort": 80})]
        );
    }

    #[test]
    fn test_build_service_ports_same_port_two_protocols() {
        let mut m = BTreeMap::new();
        m.insert(53, vec!["TCP".to_string(), "UDP".to_string()]);
        let got = build_service_ports(&[53], "", &m, None);
        assert_eq!(got[0]["name"], "port-1-tcp");
        assert_eq!(got[1]["name"], "port-1-udp");
        assert_eq!(got[1]["protocol"], "UDP");
    }
}
