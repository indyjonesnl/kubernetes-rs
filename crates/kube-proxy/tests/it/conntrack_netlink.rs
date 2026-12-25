//! The netlink-backed conntrack `Interface` (pkg/proxy/conntrack/conntrack.go
//! `conntracker`) over the nfnetlink wire format of vishvananda/netlink
//! `conntrack_linux.go`, tested without root against a mock handler.
use kubernetes_rs_common::resources::{EndpointSlice, Service};
use kubernetes_rs_kube_proxy::conntrack::*;
use kubernetes_rs_kube_proxy::endpointslice_cache::endpoints_map_from_slices;
use kubernetes_rs_kube_proxy::iptables;
use kubernetes_rs_kube_proxy::service_map::service_port_map_from_services;
use std::net::IpAddr;

fn nla(ty: u16, nested: bool, value: &[u8]) -> Vec<u8> {
    let len = 4 + value.len();
    let mut v = (len as u16).to_ne_bytes().to_vec();
    v.extend_from_slice(&(if nested { ty | 0x8000 } else { ty }).to_ne_bytes());
    v.extend_from_slice(value);
    while !v.len().is_multiple_of(4) {
        v.push(0);
    }
    v
}

fn tuple(src: &str, dst: &str, proto: u8, sport: u16, dport: u16) -> Vec<u8> {
    let ip = |s: &str| match s.parse::<IpAddr>().unwrap() {
        IpAddr::V4(a) => a.octets().to_vec(),
        IpAddr::V6(a) => a.octets().to_vec(),
    };
    let v4 = src.parse::<IpAddr>().unwrap().is_ipv4();
    let mut ips = nla(if v4 { 1 } else { 3 }, false, &ip(src));
    ips.extend(nla(if v4 { 2 } else { 4 }, false, &ip(dst)));
    let mut p = nla(1, false, &[proto]);
    p.extend(nla(2, false, &sport.to_be_bytes()));
    p.extend(nla(3, false, &dport.to_be_bytes()));
    let mut t = nla(1, true, &ips);
    t.extend(nla(2, true, &p));
    t
}

/// A dumped message body: netfilter header + ORIG and REPLY tuples + a mark.
fn dumped(orig: Vec<u8>, reply: Vec<u8>) -> Vec<u8> {
    let mut m = vec![2, 0, 0, 0];
    m.extend(nla(1, true, &orig));
    m.extend(nla(2, true, &reply));
    m.extend(nla(8, false, &7u32.to_be_bytes()));
    m
}

fn udp_flow(dst: &str, dport: u16, reply_src: &str, reply_port: u16) -> Vec<u8> {
    dumped(
        tuple("10.0.0.9", dst, 17, 40000, dport),
        tuple(reply_src, "10.0.0.9", 17, reply_port, 40000),
    )
}

#[test]
fn conntrack_cleanup_netlink_parse_flow() {
    let flow = parse_flow(&udp_flow("10.96.0.10", 53, "10.244.0.5", 5353));
    assert_eq!(flow.forward.protocol, IPPROTO_UDP);
    assert_eq!(flow.forward.dst_ip, Some("10.96.0.10".parse().unwrap()));
    assert_eq!(flow.forward.dst_port, 53);
    assert_eq!(flow.forward.src_port, 40000);
    assert_eq!(flow.reverse.src_ip, Some("10.244.0.5".parse().unwrap()));
    assert_eq!(flow.reverse.src_port, 5353);
}

#[test]
fn conntrack_cleanup_netlink_parse_flow_ipv6_and_non_tcp_udp_ports() {
    let f = parse_flow(&dumped(
        tuple("fd00::9", "fd00::10", 17, 1, 53),
        tuple("fd00::5", "fd00::9", 17, 53, 1),
    ));
    assert_eq!(f.forward.dst_ip, Some("fd00::10".parse().unwrap()));
    // SCTP: ports are not parsed (parseIpTuple only reads TCP/UDP ports).
    let f = parse_flow(&dumped(
        tuple("10.0.0.9", "10.96.0.10", 132, 1, 2),
        tuple("10.0.0.5", "10.0.0.9", 132, 2, 1),
    ));
    assert_eq!((f.forward.protocol, f.forward.dst_port), (132, 0));
}

#[test]
fn conntrack_cleanup_netlink_request_layout() {
    let r = conntrack_request(IpFamily::IPv4, 1, 0x300, 7, &[]);
    assert_eq!(r.len(), 20);
    assert_eq!(u32::from_ne_bytes(r[0..4].try_into().unwrap()), 20);
    // (NFNL_SUBSYS_CTNETLINK << 8) | IPCTNL_MSG_CT_GET
    assert_eq!(u16::from_ne_bytes(r[4..6].try_into().unwrap()), 0x101);
    // NLM_F_REQUEST | NLM_F_DUMP
    assert_eq!(u16::from_ne_bytes(r[6..8].try_into().unwrap()), 0x301);
    assert_eq!(u32::from_ne_bytes(r[8..12].try_into().unwrap()), 7);
    assert_eq!(&r[16..20], &[2, 0, 0, 0]);
    let d = conntrack_request(IpFamily::IPv6, 2, 0x4, 1, &[1, 2, 3, 4]);
    assert_eq!(d.len(), 24);
    assert_eq!(u16::from_ne_bytes(d[4..6].try_into().unwrap()), 0x102);
    assert_eq!(d[16], 10);
    assert_eq!(&d[20..], &[1, 2, 3, 4]);
}

fn msg(ty: u16, flags: u16, seq: u32, body: &[u8]) -> Vec<u8> {
    let len = 16 + body.len();
    let mut m = (len as u32).to_ne_bytes().to_vec();
    m.extend_from_slice(&ty.to_ne_bytes());
    m.extend_from_slice(&flags.to_ne_bytes());
    m.extend_from_slice(&seq.to_ne_bytes());
    m.extend_from_slice(&0u32.to_ne_bytes());
    m.extend_from_slice(body);
    while !m.len().is_multiple_of(4) {
        m.push(0);
    }
    m
}

#[test]
fn conntrack_cleanup_netlink_collect_replies() {
    let body = udp_flow("10.96.0.10", 53, "10.244.0.5", 53);
    let mut buf = msg(0x100, 2, 5, &body);
    buf.extend(msg(0x100, 2, 99, &body)); // another request's reply: skipped
    buf.extend(msg(0x100, 2 | 0x10, 5, &body)); // dump interrupted
    let (mut msgs, mut intr) = (Vec::new(), false);
    assert_eq!(
        collect_replies(&buf, 5, &mut msgs, &mut intr),
        Ok(Replies::More)
    );
    assert_eq!((msgs.len(), intr), (2, true));
    assert_eq!(
        collect_replies(&msg(3, 2, 5, &[0; 4]), 5, &mut msgs, &mut intr),
        Ok(Replies::Done)
    );
    // ACK and error
    let ack = msg(2, 0, 5, &0i32.to_ne_bytes());
    assert_eq!(
        collect_replies(&ack, 5, &mut msgs, &mut intr),
        Ok(Replies::Done)
    );
    let enoent = msg(2, 0, 5, &(-2i32).to_ne_bytes());
    assert_eq!(collect_replies(&enoent, 5, &mut msgs, &mut intr), Err(2));
    // A non-multipart data message is the whole reply.
    assert_eq!(
        collect_replies(&msg(0x100, 0, 5, &body), 5, &mut msgs, &mut intr),
        Ok(Replies::Done)
    );
}

type Dump = (Vec<Vec<u8>>, Result<(), i32>);

/// Scripted handler: dump results in order, deletes recorded.
#[derive(Default)]
struct Mock {
    dumps: Vec<Dump>,
    dump_calls: usize,
    deleted: Vec<Vec<u8>>,
    delete_result: Vec<Result<(), i32>>,
}

impl NetlinkHandler for Mock {
    fn dump(&mut self, _: IpFamily) -> (Vec<Vec<u8>>, Result<(), i32>) {
        let i = self.dump_calls.min(self.dumps.len() - 1);
        self.dump_calls += 1;
        self.dumps[i].clone()
    }
    fn delete(&mut self, _: IpFamily, d: &[u8]) -> Result<(), i32> {
        self.deleted.push(d.to_vec());
        if self.delete_result.is_empty() {
            Ok(())
        } else {
            self.delete_result.remove(0)
        }
    }
}

#[test]
fn conntrack_cleanup_netlink_list_retries_on_eintr() {
    let m = Mock {
        dumps: vec![(vec![udp_flow("10.96.0.10", 53, "10.244.0.5", 53)], Err(4))],
        ..Default::default()
    };
    let mut ct = Conntracker::with_handler(m);
    let (flows, r) = ct.list_entries(IpFamily::IPv4);
    assert_eq!(r, Err(ConntrackError::Interrupted));
    assert_eq!(flows.len(), 1, "partial result is kept");
    assert_eq!(ct.handler().dump_calls, MAX_ATTEMPTS_EINTR);
}

#[test]
fn conntrack_cleanup_netlink_list_stops_on_success_and_hard_error() {
    let ok = Mock {
        dumps: vec![
            (vec![], Err(4)),
            (vec![udp_flow("1.1.1.1", 1, "2.2.2.2", 2)], Ok(())),
        ],
        ..Default::default()
    };
    let (flows, r) = Conntracker::with_handler(ok).list_entries(IpFamily::IPv4);
    assert_eq!((flows.len(), r), (1, Ok(())));
    let bad = Mock {
        dumps: vec![(vec![], Err(1))],
        ..Default::default()
    };
    let (_, r) = Conntracker::with_handler(bad).list_entries(IpFamily::IPv4);
    assert!(matches!(r, Err(ConntrackError::Other(_))));
}

#[test]
fn conntrack_cleanup_netlink_clear_deletes_only_matches() {
    let stale = udp_flow("10.96.0.10", 53, "10.244.0.5", 53);
    let live = udp_flow("10.96.0.10", 53, "10.244.0.6", 53);
    let m = Mock {
        dumps: vec![(vec![stale.clone(), live], Ok(()))],
        ..Default::default()
    };
    let mut ct = Conntracker::with_handler(m);
    let filter = filter_for_ip_port_nat(
        "10.96.0.10".parse().unwrap(),
        53,
        "10.244.0.5".parse().unwrap(),
        53,
        "UDP",
    );
    assert_eq!(ct.clear_entries(IpFamily::IPv4, &[filter]), Ok(1));
}

#[test]
fn conntrack_cleanup_netlink_clear_no_filters_does_nothing() {
    let m = Mock {
        dumps: vec![(vec![udp_flow("1.1.1.1", 1, "2.2.2.2", 2)], Ok(()))],
        ..Default::default()
    };
    let mut ct = Conntracker::with_handler(m);
    assert_eq!(ct.clear_entries(IpFamily::IPv4, &[]), Ok(0));
}

#[test]
fn conntrack_cleanup_netlink_clear_enoent_counts_and_failures_error() {
    let a = udp_flow("10.96.0.10", 53, "10.244.0.5", 53);
    let b = udp_flow("10.96.0.10", 53, "10.244.0.7", 53);
    let filter = ConntrackFilter {
        protocol: IPPROTO_UDP,
        ..Default::default()
    };
    let m = Mock {
        dumps: vec![(vec![a.clone(), b.clone()], Ok(()))],
        delete_result: vec![Err(2), Ok(())],
        ..Default::default()
    };
    assert_eq!(
        Conntracker::with_handler(m).clear_entries(IpFamily::IPv4, std::slice::from_ref(&filter)),
        Ok(2)
    );
    let m = Mock {
        dumps: vec![(vec![a, b], Ok(()))],
        delete_result: vec![Err(1), Ok(())],
        ..Default::default()
    };
    let r = Conntracker::with_handler(m).clear_entries(IpFamily::IPv4, &[filter]);
    let Err(ConntrackError::Other(e)) = r else {
        panic!("expected an error, got {r:?}");
    };
    assert!(
        e.contains("failed to delete 1 conntrack flows with 1 filters"),
        "{e}"
    );
}

fn svc(json: serde_json::Value) -> Service {
    serde_json::from_value(json).unwrap()
}

fn slice(json: serde_json::Value) -> EndpointSlice {
    serde_json::from_value(json).unwrap()
}

#[test]
fn conntrack_cleanup_netlink_service_infos_from_objects() {
    let services = vec![
        svc(serde_json::json!({
            "apiVersion": "v1", "kind": "Service", "metadata": {"name": "dns", "namespace": "kube-system"},
            "spec": {"clusterIP": "10.96.0.10", "externalIPs": ["192.0.2.1", "fd00::1"],
                     "ports": [{"name": "dns", "port": 53, "protocol": "UDP", "nodePort": 30053}]},
            "status": {"loadBalancer": {"ingress": [{"ip": "198.51.100.1"}, {"ip": "198.51.100.2", "ipMode": "Proxy"}]}}
        })),
        svc(serde_json::json!({
            "apiVersion": "v1", "kind": "Service", "metadata": {"name": "ext", "namespace": "d"},
            "spec": {"type": "ExternalName", "externalName": "x.example", "ports": [{"port": 1}]}
        })),
    ];
    let slices = vec![slice(serde_json::json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": {"name": "dns-a", "namespace": "kube-system", "labels": {"kubernetes.io/service-name": "dns"}},
        "addressType": "IPv4",
        "ports": [{"name": "dns", "port": 5353, "protocol": "UDP"}, {"name": "dns", "port": 5353, "protocol": "TCP"}],
        "endpoints": [{"addresses": ["10.244.0.5"]},
                      {"addresses": ["10.244.0.6"], "conditions": {"serving": false}},
                      {"addresses": ["10.244.0.5"]}]
    }))];
    let service_map = service_port_map_from_services(&services, iptables::IpFamily::V4);
    let endpoints_map = endpoints_map_from_slices("n", "IPv4", &slices);
    let infos = service_conntrack_infos(&service_map, &endpoints_map, IpFamily::IPv4);
    assert_eq!(infos.len(), 1, "ExternalName is skipped");
    let i = &infos[0];
    assert_eq!(
        (i.protocol.as_str(), i.port, i.node_port),
        ("UDP", 53, 30053)
    );
    assert_eq!(i.cluster_ip, "10.96.0.10".parse::<IpAddr>().unwrap());
    assert_eq!(i.external_ips, vec!["192.0.2.1".parse::<IpAddr>().unwrap()]);
    assert_eq!(
        i.load_balancer_ips,
        vec!["198.51.100.1".parse::<IpAddr>().unwrap()]
    );
    assert_eq!(i.endpoints.len(), 2, "duplicate endpoint collapsed");
    assert!(i.endpoints.iter().any(|e| e.port == 5353 && e.serving));
    assert!(i.endpoints.iter().any(|e| !e.serving));
    assert!(service_conntrack_infos(&service_map, &endpoints_map, IpFamily::IPv6).is_empty());
}

#[test]
fn conntrack_cleanup_netlink_end_to_end_and_metrics() {
    let infos = vec![ServiceConntrackInfo {
        protocol: "UDP".into(),
        port: 53,
        cluster_ip: "10.96.0.10".parse().unwrap(),
        load_balancer_ips: vec![],
        external_ips: vec![],
        node_port: 0,
        endpoints: vec![EndpointInfo {
            ip: "10.244.0.6".parse().unwrap(),
            port: 53,
            serving: true,
        }],
    }];
    let m = Mock {
        dumps: vec![(
            vec![
                udp_flow("10.96.0.10", 53, "10.244.0.5", 53), // stale
                udp_flow("10.96.0.10", 53, "10.244.0.6", 53), // serving
            ],
            Ok(()),
        )],
        ..Default::default()
    };
    let before = kubernetes_rs_kube_proxy::serve_metrics::kube_proxy_metrics()
        .reconcile_conntrack_flows_deleted_entries_total
        .with_label_values(&["IPv4"])
        .get();
    let mut ct = Conntracker::with_handler(m);
    assert_eq!(clean_stale_entries(&mut ct, IpFamily::IPv4, &infos), 1);
    let after = kubernetes_rs_kube_proxy::serve_metrics::kube_proxy_metrics()
        .reconcile_conntrack_flows_deleted_entries_total
        .with_label_values(&["IPv4"])
        .get();
    assert!(after > before);
}

/// The raw socket path against the real kernel: a dump either works (root /
/// CAP_NET_ADMIN with nf_conntrack loaded) or fails with an errno, but it must
/// terminate and never panic.
#[test]
fn conntrack_cleanup_netlink_libc_dump_smoke() {
    let mut h = LibcNetlink::default();
    let (msgs, r) = h.dump(IpFamily::IPv4);
    match r {
        Ok(()) | Err(4) => {
            for m in &msgs {
                let _ = parse_flow(m);
            }
        }
        Err(errno) => assert!(errno > 0, "errno {errno}"),
    }
}
