//! Unit tests moved from `src/commands/port_forward.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use kubernetes_rs_client::http::ApiClient;
    pub use kubernetes_rs_kubectl::websocket;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::port_forward::*;

    #[test]
    fn test_parse_port_mapping_local_remote() {
        let (local, remote) = parse_port_mapping("8080:80").unwrap();
        assert_eq!(local, 8080);
        assert_eq!(remote, 80);
    }

    #[test]
    fn test_parse_port_mapping_same_port() {
        let (local, remote) = parse_port_mapping("3000").unwrap();
        assert_eq!(local, 3000);
        assert_eq!(remote, 3000);
    }

    #[test]
    fn test_parse_port_mapping_invalid() {
        let result = parse_port_mapping("abc");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_port_mapping_invalid_local() {
        let result = parse_port_mapping("abc:80");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_port_mapping_invalid_remote() {
        let result = parse_port_mapping("80:abc");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_port_mapping_high_port() {
        let (local, remote) = parse_port_mapping("65535:443").unwrap();
        assert_eq!(local, 65535);
        assert_eq!(remote, 443);
    }

    #[test]
    fn test_parse_port_mapping_overflow_fails() {
        // Port number exceeding u16 max should fail
        let result = parse_port_mapping("70000");
        assert!(result.is_err());
    }

    // ---- ported from portforward_test.go (release-1.35) ----

    use kubernetes_rs_common::resources::{Pod, Service};
    use serde_json::{json, Value};

    fn svc(cluster_ip: Option<&str>, ports: Value) -> Service {
        let mut spec = json!({ "ports": ports });
        if let Some(ip) = cluster_ip {
            spec["clusterIP"] = json!(ip);
        }
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": {"name": "svc"}, "spec": spec
        }))
        .unwrap()
    }

    fn pod(ports: Value) -> Pod {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "pod"},
            "spec": {"containers": [{"name": "c", "image": "i", "ports": ports}]}
        }))
        .unwrap()
    }

    fn v(s: &[&str]) -> Vec<String> {
        s.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn test_port_forward_translate_service_port_to_target_port() {
        let http_pod = pod(json!([{"name": "http", "containerPort": 8080}]));
        let named_pod = pod(json!([
            {"name": "http", "containerPort": 8080},
            {"name": "https", "containerPort": 8443}
        ]));
        let unnamed_pod = pod(json!([{"containerPort": 8080}, {"containerPort": 8443}]));
        let two = |named: bool, target_named: bool| {
            let t = |n: &str, i: i32| if target_named { json!(n) } else { json!(i) };
            let mk = |port: i32, name: &str, tp: Value| {
                let mut o = json!({"port": port, "targetPort": tp});
                if named {
                    o["name"] = json!(name);
                }
                o
            };
            json!([
                mk(80, "http", t("http", 8080)),
                mk(443, "https", t("https", 8443))
            ])
        };
        let http80_pod = pod(json!([{"name": "http", "containerPort": 80}]));
        let one = |tp: Value| json!([{"port": 80, "targetPort": tp}]);

        let ok: Vec<(Service, &Pod, Vec<&str>, Vec<&str>)> = vec![
            (
                svc(None, one(json!(8080))),
                &http_pod,
                vec!["80"],
                vec!["80:8080"],
            ),
            (
                svc(None, one(json!(8080))),
                &http_pod,
                vec![":80"],
                vec![":8080"],
            ),
            (
                svc(None, json!([{"port": 8080, "targetPort": 8080}])),
                &http_pod,
                vec!["8000:8080"],
                vec!["8000:8080"],
            ),
            (
                svc(Some("None"), one(json!(8080))),
                &http_pod,
                vec!["80"],
                vec!["80"],
            ),
            (
                svc(Some("None"), one(json!(8080))),
                &http_pod,
                vec![":80"],
                vec![":80"],
            ),
            (
                svc(None, two(false, true)),
                &named_pod,
                vec!["80", "443"],
                vec!["80:8080", "443:8443"],
            ),
            (
                svc(None, two(false, true)),
                &named_pod,
                vec![":80", ":443"],
                vec![":8080", ":8443"],
            ),
            (
                svc(None, two(true, false)),
                &unnamed_pod,
                vec!["http", "https"],
                vec!["80:8080", "443:8443"],
            ),
            (
                svc(None, two(true, false)),
                &unnamed_pod,
                vec![":http", ":https"],
                vec![":8080", ":8443"],
            ),
            (
                svc(
                    None,
                    json!([{"port": 80, "name": "http", "targetPort": "http"}]),
                ),
                &http80_pod,
                vec!["http"],
                vec!["80"],
            ),
            // targetPort omitted
            (
                svc(None, json!([{"port": 80}])),
                &http_pod,
                vec!["80"],
                vec!["80"],
            ),
            (
                svc(None, json!([{"port": 80}])),
                &http_pod,
                vec![":80"],
                vec![":80"],
            ),
        ];
        for (i, (s, p, ports, want)) in ok.iter().enumerate() {
            let got = translate_service_port_to_target_port(&v(ports), s, p).unwrap();
            assert_eq!(got, v(want), "case {i}");
        }

        // failures: unresolvable named target port, unknown service port name,
        // service port not declared.
        assert!(translate_service_port_to_target_port(
            &v(&["80"]),
            &svc(None, one(json!("http"))),
            &pod(json!([]))
        )
        .is_err());
        assert!(translate_service_port_to_target_port(
            &v(&["https"]),
            &svc(
                None,
                json!([{"port": 80, "name": "http", "targetPort": 8080}])
            ),
            &http_pod
        )
        .is_err());
        let e = translate_service_port_to_target_port(
            &v(&["443"]),
            &svc(None, one(json!(8080))),
            &http_pod,
        )
        .unwrap_err();
        assert_eq!(
            e.to_string(),
            "Service svc does not have a service port 443"
        );
    }

    #[test]
    fn test_port_forward_convert_pod_named_port_to_number() {
        let p = pod(json!([{"name": "http", "containerPort": 80}]));
        for (ports, want) in [
            (vec!["80"], vec!["80"]),
            (vec!["8000:80"], vec!["8000:80"]),
            (vec![":80"], vec![":80"]),
            (vec!["http"], vec!["80"]),
            (vec!["8000:http"], vec!["8000:80"]),
            (vec![":http"], vec![":80"]),
        ] {
            assert_eq!(
                convert_pod_named_port_to_number(&v(&ports), &p).unwrap(),
                v(&want),
                "{ports:?}"
            );
        }
        let none = pod(json!([]));
        assert!(convert_pod_named_port_to_number(&v(&["http"]), &none).is_err());
        assert!(convert_pod_named_port_to_number(&v(&["https", "http"]), &p).is_err());
        let e = convert_pod_named_port_to_number(&v(&["28015:"]), &p).unwrap_err();
        assert_eq!(e.to_string(), "remote port cannot be empty");
    }

    #[test]
    fn test_port_forward_udp_ports_rejected() {
        let udp_pod = pod(json!([{"name": "dns", "containerPort": 53, "protocol": "UDP"}]));
        for ports in [vec!["53"], vec!["dns"]] {
            let e = check_udp_port_in_pod(&v(&ports), &udp_pod).unwrap_err();
            assert!(e
                .to_string()
                .starts_with("UDP protocol is not supported for"));
        }
        let both = pod(json!([
            {"containerPort": 53, "protocol": "UDP"},
            {"containerPort": 53, "protocol": "TCP"}
        ]));
        assert!(check_udp_port_in_pod(&v(&[":53"]), &both).is_ok());

        let udp_svc = svc(
            None,
            json!([{"name": "dns", "port": 53, "protocol": "UDP"}]),
        );
        assert!(check_udp_port_in_service(&v(&["53"]), &udp_svc).is_err());
        assert!(check_udp_port_in_service(&v(&["10053:dns"]), &udp_svc).is_err());
        let both_svc = svc(
            None,
            json!([{"port": 53, "protocol": "UDP"}, {"port": 53, "protocol": "TCP"}]),
        );
        assert!(check_udp_port_in_service(&v(&["53"]), &both_svc).is_ok());
    }

    #[test]
    fn test_port_forward_parse_ports() {
        assert_eq!(
            parse_ports(&v(&["5000", "6000:80", ":5001"])).unwrap(),
            vec![(5000, 5000), (6000, 80), (0, 5001)]
        );
        for bad in ["1:2:3", "x:80", "80:x", "80:0", "70000", ":0", ""] {
            assert!(parse_ports(&v(&[bad])).is_err(), "{bad}");
        }
        assert_eq!(
            parse_ports(&v(&["80:0"])).unwrap_err().to_string(),
            "remote port must be > 0"
        );
        assert_eq!(split_port("a:b"), ("a".to_string(), "b".to_string()));
        assert_eq!(split_port("a"), ("a".to_string(), "a".to_string()));
    }

    fn ipv4() -> Vec<ListenAddress> {
        parse_addresses(&v(&["127.0.0.1"])).unwrap()
    }

    /// portforward_test.go `TestParsePortsAndNew`, the address cases.
    #[test]
    fn test_parse_addresses() {
        let parsed = |a: &[&str]| -> Vec<(String, bool)> {
            parse_addresses(&v(a))
                .unwrap()
                .into_iter()
                .map(|a| (a.address, a.loopback_default))
                .collect()
        };
        let want = |a: &[(&str, bool)]| -> Vec<(String, bool)> {
            a.iter().map(|(a, all)| (a.to_string(), *all)).collect()
        };
        assert_eq!(
            parsed(&["localhost"]),
            want(&[("127.0.0.1", true), ("::1", true)])
        );
        assert_eq!(
            parsed(&["localhost", "127.0.0.1"]),
            want(&[("127.0.0.1", false), ("::1", true)])
        );
        assert_eq!(
            parsed(&["127.0.0.1", "::1", "localhost"]),
            want(&[("127.0.0.1", false), ("::1", false)])
        );
        assert_eq!(
            parsed(&["localhost", "127.0.0.1", "10.10.10.1"]),
            want(&[("10.10.10.1", false), ("127.0.0.1", false), ("::1", true)])
        );
        for bad in ["127.0.0.257", "::g", "domain.invalid"] {
            assert_eq!(
                parse_addresses(&v(&[bad])).unwrap_err().to_string(),
                format!("{bad} is not a valid IP")
            );
        }
    }

    /// `listenOnPort`: an explicit address that cannot be listened on fails
    /// its port; one of the `localhost` pair does not.
    #[tokio::test]
    async fn test_bind_forwards_failure_modes() {
        struct Port;
        impl LocalPort for Port {
            fn local_port(&self) -> u16 {
                4000
            }
        }
        let fail_v6 = |_, _, a: ListenAddress| async move {
            anyhow::ensure!(a.address != "::1", "no v6");
            Ok(Port)
        };
        let mut err = Vec::new();
        let localhost = parse_addresses(&v(&["localhost"])).unwrap();
        let bound = bind_forwards(&[(0, 80)], &localhost, &mut err, fail_v6)
            .await
            .unwrap();
        assert_eq!((bound.len(), bound[0].0), (1, 4000));
        assert!(err.is_empty());

        let explicit = parse_addresses(&v(&["127.0.0.1", "::1"])).unwrap();
        let e = bind_forwards(&[(0, 80)], &explicit, &mut err, fail_v6)
            .await
            .err()
            .unwrap();
        assert_eq!(
            e.to_string(),
            "unable to listen on any of the requested ports: [{4000 80}]"
        );
        assert_eq!(
            String::from_utf8(err).unwrap(),
            "Unable to listen on port 4000: Listeners failed to create with the following \
             errors: [no v6]\n"
        );
    }

    /// `::` listens on IPv6 only, so `0.0.0.0` can take the same port.
    #[tokio::test]
    async fn test_bind_forwards_both_wildcards() {
        let mut err = Vec::new();
        let both = parse_addresses(&v(&["0.0.0.0", "::"])).unwrap();
        let bound = bind_forwards(&[(0, 80)], &both, &mut err, bind)
            .await
            .unwrap();
        assert_eq!(bound.len(), 2, "{}", String::from_utf8_lossy(&err));
        assert_eq!(bound[0].0, bound[1].0);
    }

    async fn bind(
        local: u16,
        remote: u16,
        addr: ListenAddress,
    ) -> anyhow::Result<tokio::net::TcpListener> {
        websocket::bind_port_forward_listener(local, remote, &addr).await
    }

    #[tokio::test]
    async fn test_bind_forwards_independent_listeners() {
        let mut err = Vec::new();
        let bound = bind_forwards(&[(0, 80), (0, 81)], &ipv4(), &mut err, bind)
            .await
            .unwrap();
        assert_eq!(bound.len(), 2);
        assert_ne!(bound[0].0, bound[1].0);
        assert!(err.is_empty());
    }

    #[tokio::test]
    async fn test_bind_forwards_remote_only_reports_ephemeral_port() {
        let mut err = Vec::new();
        let bound = bind_forwards(&[(0, 5001)], &ipv4(), &mut err, bind)
            .await
            .unwrap();
        assert_ne!(bound[0].0, 0);
        assert_eq!(bound[0].1, 5001);
    }

    #[tokio::test]
    async fn test_bind_forwards_occupied_port_does_not_stop_others() {
        let busy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let busy_port = busy.local_addr().unwrap().port();
        let mut err = Vec::new();
        let bound = bind_forwards(&[(busy_port, 80), (0, 81)], &ipv4(), &mut err, bind)
            .await
            .unwrap();
        assert_eq!(bound.len(), 1);
        assert_eq!(bound[0].1, 81);
        let msg = String::from_utf8(err).unwrap();
        assert!(
            msg.starts_with(&format!("Unable to listen on port {busy_port}: ")),
            "{msg}"
        );
    }

    #[tokio::test]
    async fn test_bind_forwards_duplicate_local_port_second_fails() {
        // Upstream binds each spec in turn: the second bind of the same
        // non-zero local port fails with a warning, the first keeps serving.
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        let mut err = Vec::new();
        let bound = bind_forwards(&[(port, 80), (port, 81)], &ipv4(), &mut err, bind)
            .await
            .unwrap();
        assert_eq!(bound.len(), 1);
        assert_eq!(bound[0].1, 80);
        assert!(String::from_utf8(err)
            .unwrap()
            .contains(&format!("Unable to listen on port {port}")));
    }

    #[tokio::test]
    async fn test_bind_forwards_all_fail_errors() {
        let busy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p = busy.local_addr().unwrap().port();
        let mut err = Vec::new();
        let e = bind_forwards(&[(p, 80)], &ipv4(), &mut err, bind)
            .await
            .err()
            .unwrap();
        assert_eq!(
            e.to_string(),
            format!("unable to listen on any of the requested ports: [{{{p} 80}}]")
        );
    }

    struct FailingAccept;
    impl websocket::PortForwardAccept for FailingAccept {
        async fn accept_conn(&mut self) -> std::io::Result<tokio::net::TcpStream> {
            Err(std::io::Error::other("boom"))
        }
    }

    #[tokio::test]
    async fn test_accept_failure_ends_only_that_listener() {
        let healthy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hp = healthy.local_addr().unwrap().port();
        let client = std::sync::Arc::new(
            kubernetes_rs_client::http::ApiClient::new("http://127.0.0.1:1", false, None).unwrap(),
        );
        let c = client.clone();
        let failing = tokio::spawn(async move {
            websocket::serve_port_forward_listener(FailingAccept, &c, 1, "/x", 80).await
        });
        let ok = tokio::spawn(async move {
            websocket::serve_port_forward_listener(healthy, &client, hp, "/x", 81).await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), failing)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!ok.is_finished(), "healthy listener must keep serving");
        // and it still accepts connections
        tokio::net::TcpStream::connect(("127.0.0.1", hp))
            .await
            .unwrap();
        ok.abort();
    }

    #[test]
    fn selector_for_object_follows_selectors_for_object() {
        use serde_json::json;
        let svc = json!({"spec": {"selector": {"b": "2", "a": "1"}}});
        assert_eq!(selector_for_object(&svc, "services").unwrap(), "a=1,b=2");
        let dep = json!({"spec": {"selector": {
            "matchLabels": {"app": "x"},
            "matchExpressions": [{"key": "tier", "operator": "In", "values": ["a", "b"]}, {"key": "env", "operator": "DoesNotExist"}]
        }}});
        assert_eq!(
            selector_for_object(&dep, "deployments").unwrap(),
            "!env,app=x,tier in (a,b)"
        );
        assert!(selector_for_object(&json!({"spec": {}}), "services").is_err());
    }

    #[test]
    fn pod_choice_follows_reverse_active_pods() {
        use serde_json::json;
        let pod = |name: &str, deleted: bool, restarts: i64, created: &str| {
            let mut p = json!({
                "metadata": {"name": name, "creationTimestamp": created},
                "spec": {"nodeName": "n"},
                "status": {
                    "phase": "Running",
                    "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "2026-01-01T00:00:00Z"}],
                    "containerStatuses": [{"name": "c", "restartCount": restarts}]
                }
            });
            if deleted {
                p["metadata"]["deletionTimestamp"] = json!("2026-01-02T00:00:00Z");
            }
            p
        };
        let mut pods = vec![
            pod("deleting", true, 0, "2026-01-01T00:00:00Z"),
            pod("restarted", false, 5, "2026-01-01T00:00:00Z"),
            pod("newer", false, 0, "2026-01-03T00:00:00Z"),
            pod("older", false, 0, "2026-01-01T00:00:00Z"),
        ];
        kubernetes_rs_kubectl::commands::exec::sort_active_pods_reverse(&mut pods);
        let names: Vec<&str> = pods
            .iter()
            .map(|p| p["metadata"]["name"].as_str().unwrap())
            .collect();
        // Reverse of ActivePods: not deleting first, fewer restarts, older first.
        assert_eq!(names, ["older", "newer", "restarted", "deleting"]);
    }

    #[test]
    fn run_requires_running_pod() {
        use kubernetes_rs_common::resources::Pod;
        let pod = |phase: &str| -> Pod {
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": "p"}, "spec": {"containers": []}, "status": {"phase": phase}
            }))
            .unwrap()
        };
        assert!(check_pod_running_phase(&pod("Running")).is_ok());
        let err = check_pod_running_phase(&pod("Pending")).unwrap_err();
        assert_eq!(
            err.to_string(),
            "unable to forward port because pod is not running. Current status=Pending"
        );
    }
}
