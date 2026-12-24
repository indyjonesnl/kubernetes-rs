//! Per-service iptables rule generation: the service loop of
//! `syncProxyRules`, `pkg/proxy/iptables/proxier.go` (release-1.35)
//! `:894-1347` (KUBE-SERVICES / KUBE-EXT / KUBE-FW / KUBE-SVC / KUBE-SVL /
//! KUBE-SEP chains and the filter-table REJECT/DROP/firewall rules) and
//! `writeServiceToEndpointRules` (`:1543-1587`).
//!
//! The top-level chains, the masquerade block and the jump rules stay in
//! `iptables.rs`; only the part that depends on the Service and Endpoints
//! maps lives here, as a pure function over [`ServicePortMap`] /
//! [`EndpointsMap`] so it can be tested like `TestOverallIPTablesRules`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::net::IpAddr;

use sha2::{Digest, Sha256};

use crate::endpointslice_cache::{EndpointInfo, EndpointsMap, NamespacedName};
use crate::iptables::{port_proto_hash, MARK_MASQ_CHAIN};
use crate::localdetector::{DetectLocal, LocalTrafficDetector};
use crate::service_map::{BaseServicePortInfo, IpNet, ServicePortMap};
use crate::topology::categorize_endpoints;

/// `servicePortPolicyLocalChainName`: the `KUBE-SVL-` chain.
pub(crate) fn local_policy_chain_name(service_port_name: &str, protocol: &str) -> String {
    format!("KUBE-SVL-{}", port_proto_hash(service_port_name, protocol))
}

/// `serviceFirewallChainName`: the `KUBE-FW-` chain.
pub(crate) fn firewall_chain_name(service_port_name: &str, protocol: &str) -> String {
    format!("KUBE-FW-{}", port_proto_hash(service_port_name, protocol))
}

/// `servicePortEndpointChainName` (proxier.go:690-695): `KUBE-SEP-` plus the
/// first 16 base32 characters of `sha256(servicePortName + protocol +
/// endpoint)`.
pub(crate) fn endpoint_chain_name(
    service_port_name: &str,
    protocol: &str,
    endpoint: &str,
) -> String {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let digest = Sha256::digest(format!("{service_port_name}{protocol}{endpoint}").as_bytes());
    let bits = digest[..10]
        .iter()
        .fold(0u128, |acc, b| (acc << 8) | u128::from(*b));
    let suffix: String = (0..16)
        .map(|i| ALPHABET[((bits >> (75 - 5 * i)) & 31) as usize] as char)
        .collect();
    format!("KUBE-SEP-{suffix}")
}

/// `isServiceChainName` (proxier.go:697-708), plus the legacy `KUBE-NP-SEP-`
/// chains of the fallback rebuild path.
pub(crate) fn is_service_chain_name(chain: &str) -> bool {
    [
        "KUBE-SVC-",
        "KUBE-SVL-",
        "KUBE-SEP-",
        "KUBE-FW-",
        "KUBE-EXT-",
        "KUBE-NP-SEP-",
    ]
    .iter()
    .any(|p| chain.starts_with(p))
}

/// What the renderer needs besides the two maps.
pub struct RenderInput<'a> {
    /// `kubeServicesChain` (nat and filter table).
    pub services_chain: &'a str,
    /// `kubeExternalServicesChain` (filter table).
    pub external_services_chain: &'a str,
    /// `kubeNodePortsChain` (nat table; also the filter table's
    /// health-check chain).
    pub nodeports_chain: &'a str,
    /// `kubeProxyFirewallChain` (filter table).
    pub firewall_chain: &'a str,
    pub node_name: &'a str,
    /// `proxier.nodeIP`.
    pub node_ip: Option<IpAddr>,
    pub topology_labels: &'a BTreeMap<String, String>,
    pub local_detector: &'a DetectLocal,
    /// `proxier.masqueradeAll` (`--masquerade-all`).
    pub masquerade_all: bool,
    /// Whether xt_recent exists; without it session affinity is not rendered
    /// (the restore would fail on the unknown match).
    pub recent_available: bool,
    /// `proxier.largeClusterMode`: drop the per-endpoint rule comments.
    pub large_cluster_mode: bool,
    /// Count the packets accepted on localhost NodePorts: localhost
    /// NodePorts are on, this is the IPv4 proxier and the nfacct counter
    /// exists (proxier.go:1128).
    pub localhost_nodeports_nfacct: bool,
    /// A partial sync (`!doFullSync`): only these services' chains are
    /// written. `None` is a full sync.
    pub updated_services: Option<&'a BTreeSet<NamespacedName>>,
}

/// The no-local-endpoints counts published by `sync_proxy_rules_no_local_endpoints_total`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NoLocalEndpoints {
    pub internal: usize,
    pub external: usize,
}

/// The rendered per-service parts of the two tables.
#[derive(Debug, Default, Clone)]
pub struct ServiceRules {
    /// `natChains`: `:CHAIN - [0:0]` lines of the service chains.
    pub nat_chains: String,
    /// `natRules`.
    pub nat_rules: String,
    /// `filterRules`.
    pub filter_rules: String,
    /// `skippedNatChains`: chain lines of the unchanged services a partial
    /// sync leaves out. Those chains are still active.
    pub skipped_nat_chains: String,
    /// `skippedNatRules.Lines()`.
    pub skipped_nat_rules: usize,
    /// `serviceNoLocalEndpointsTotalInternal` (proxier.go:991).
    pub no_local_endpoints_internal: usize,
    /// `serviceNoLocalEndpointsTotalExternal` (proxier.go:992).
    pub no_local_endpoints_external: usize,
}

fn cidr_string(c: &IpNet) -> String {
    format!("{}/{}", c.addr, c.prefix)
}

/// `net.IPNet.Contains`.
fn cidr_contains(c: &IpNet, ip: &IpAddr) -> bool {
    match (c.addr, ip) {
        (IpAddr::V4(n), IpAddr::V4(i)) => {
            let m = if c.prefix == 0 {
                0
            } else {
                u32::MAX << (32 - u32::from(c.prefix))
            };
            u32::from(n) & m == u32::from(*i) & m
        }
        (IpAddr::V6(n), IpAddr::V6(i)) => {
            let m = if c.prefix == 0 {
                0
            } else {
                u128::MAX << (128 - u32::from(c.prefix))
            };
            u128::from(n) & m == u128::from(*i) & m
        }
        _ => false,
    }
}

/// `proxier.probability(n)`.
fn probability(n: usize) -> String {
    format!("{:.10}", 1.0 / n as f64)
}

/// `appendServiceCommentLocked` (proxier.go:711-719): large clusters drop the
/// per-endpoint comments, which shrinks the restore payload by 40%+. The
/// returned text goes right after the chain name.
fn service_comment(large_cluster_mode: bool, comment: &str) -> String {
    if large_cluster_mode {
        String::new()
    } else {
        format!(" -m comment --comment {comment}")
    }
}

/// `writeServiceToEndpointRules` (proxier.go:1543-1587).
#[allow(clippy::too_many_arguments)]
fn write_service_to_endpoint_rules(
    out: &mut String,
    spn: &str,
    protocol: &str,
    info: &BaseServicePortInfo,
    svc_chain: &str,
    endpoints: &[EndpointInfo],
    affinity: bool,
    large_cluster_mode: bool,
) {
    // First write session affinity rules, if applicable.
    if affinity {
        for ep in endpoints {
            let ep_chain = endpoint_chain_name(spn, protocol, &ep.endpoint());
            let comment = service_comment(
                large_cluster_mode,
                &format!("\"{spn} -> {}\"", ep.endpoint()),
            );
            let _ = writeln!(
                out,
                "-A {svc_chain}{comment} -m recent --name {ep_chain} --rcheck --seconds {} --reap -j {ep_chain}",
                info.sticky_max_age_seconds
            );
        }
    }
    // Now write loadbalancing rules.
    let n = endpoints.len();
    for (i, ep) in endpoints.iter().enumerate() {
        let ep_chain = endpoint_chain_name(spn, protocol, &ep.endpoint());
        let comment = service_comment(
            large_cluster_mode,
            &format!("\"{spn} -> {}\"", ep.endpoint()),
        );
        let _ = write!(out, "-A {svc_chain}{comment}");
        if i < n - 1 {
            // Each rule is a probabilistic match.
            let _ = write!(
                out,
                " -m statistic --mode random --probability {}",
                probability(n - i)
            );
        }
        // The final (or only if n == 1) rule is a guaranteed match.
        let _ = writeln!(out, " -j {ep_chain}");
    }
}

/// The service loop of `syncProxyRules` (proxier.go:894-1347).
pub fn render_service_rules(
    input: &RenderInput<'_>,
    svc_port_map: &ServicePortMap,
    endpoints_map: &EndpointsMap,
) -> ServiceRules {
    let mut r = ServiceRules::default();
    let svc_chain_decl = |r: &mut ServiceRules, chain: &str| {
        let _ = writeln!(r.nat_chains, ":{chain} - [0:0]");
    };

    for (svc_name, svc) in svc_port_map {
        let protocol = svc.protocol.to_lowercase();
        let spn = svc_name.to_string();
        let cluster_ip = svc.cluster_ip.to_string();
        let port = svc.port;
        let affinity = svc.session_affinity_type == "ClientIP" && input.recent_available;

        let all_endpoints = endpoints_map
            .get(svc_name)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let categorized = categorize_endpoints(
            all_endpoints,
            svc,
            input.node_name,
            input.topology_labels,
            true,
        );
        let cluster_endpoints = &categorized.cluster;
        let local_endpoints = &categorized.local;
        let has_endpoints = categorized.has_any_endpoints;

        let cluster_policy_chain = crate::iptables::cluster_policy_chain_name(&spn, &protocol);
        let uses_cluster_policy_chain =
            !cluster_endpoints.is_empty() && svc.uses_cluster_endpoints();
        let local_policy_chain = local_policy_chain_name(&spn, &protocol);
        let uses_local_policy_chain = !local_endpoints.is_empty() && svc.uses_local_endpoints();

        let mut internal_policy_chain = cluster_policy_chain.clone();
        let mut has_internal_endpoints = has_endpoints;
        if svc.internal_policy_local {
            internal_policy_chain = local_policy_chain.clone();
            if local_endpoints.is_empty() {
                has_internal_endpoints = false;
            }
        }
        let internal_traffic_chain = internal_policy_chain;

        let mut external_policy_chain = cluster_policy_chain.clone();
        let mut has_external_endpoints = has_endpoints;
        if svc.external_policy_local {
            external_policy_chain = local_policy_chain.clone();
            if local_endpoints.is_empty() {
                has_external_endpoints = false;
            }
        }
        let external_traffic_chain = crate::iptables::external_chain_name(&spn, &protocol);
        let uses_external_traffic_chain = has_endpoints && svc.externally_accessible();

        let fw_chain = firewall_chain_name(&spn, &protocol);
        let uses_fw_chain = has_endpoints
            && !svc.load_balancer_vips.is_empty()
            && !svc.load_balancer_source_ranges.is_empty();
        let load_balancer_traffic_chain = if uses_fw_chain {
            fw_chain.clone()
        } else {
            external_traffic_chain.clone()
        };

        let (mut internal_filter_target, mut internal_filter_comment) = ("", String::new());
        let (mut external_filter_target, mut external_filter_comment) = ("", String::new());
        if !has_endpoints {
            internal_filter_target = "REJECT";
            internal_filter_comment = format!("\"{spn} has no endpoints\"");
            external_filter_target = "REJECT";
            external_filter_comment = internal_filter_comment.clone();
        } else {
            if !has_internal_endpoints {
                internal_filter_target = "DROP";
                internal_filter_comment = format!("\"{spn} has no local endpoints\"");
                r.no_local_endpoints_internal += 1;
            }
            if !has_external_endpoints {
                external_filter_target = "DROP";
                external_filter_comment = format!("\"{spn} has no local endpoints\"");
                r.no_local_endpoints_external += 1;
            }
        }

        let svc_services = input.services_chain;
        let dport = port;

        // Capture the clusterIP.
        if has_internal_endpoints {
            let _ = writeln!(
                r.nat_rules,
                "-A {svc_services} -m comment --comment \"{spn} cluster IP\" -m {protocol} -p {protocol} -d {cluster_ip} --dport {dport} -j {internal_traffic_chain}"
            );
        } else {
            let _ = writeln!(
                r.filter_rules,
                "-A {svc_services} -m comment --comment {internal_filter_comment} -m {protocol} -p {protocol} -d {cluster_ip} --dport {dport} -j {internal_filter_target}"
            );
        }

        // Capture externalIPs.
        for external_ip in &svc.external_ips {
            if has_endpoints {
                let _ = writeln!(
                    r.nat_rules,
                    "-A {svc_services} -m comment --comment \"{spn} external IP\" -m {protocol} -p {protocol} -d {external_ip} --dport {dport} -j {external_traffic_chain}"
                );
            }
            if !has_external_endpoints {
                let _ = writeln!(
                    r.filter_rules,
                    "-A {} -m comment --comment {external_filter_comment} -m {protocol} -p {protocol} -d {external_ip} --dport {dport} -j {external_filter_target}",
                    input.external_services_chain
                );
            }
        }

        // Capture load-balancer ingress.
        for lbip in &svc.load_balancer_vips {
            if has_endpoints {
                let _ = writeln!(
                    r.nat_rules,
                    "-A {svc_services} -m comment --comment \"{spn} loadbalancer IP\" -m {protocol} -p {protocol} -d {lbip} --dport {dport} -j {load_balancer_traffic_chain}"
                );
            }
            if uses_fw_chain {
                let _ = writeln!(
                    r.filter_rules,
                    "-A {} -m comment --comment \"{spn} traffic not accepted by {fw_chain}\" -m {protocol} -p {protocol} -d {lbip} --dport {dport} -j DROP",
                    input.firewall_chain
                );
            }
        }
        if !has_external_endpoints {
            for lbip in &svc.load_balancer_vips {
                let _ = writeln!(
                    r.filter_rules,
                    "-A {} -m comment --comment {external_filter_comment} -m {protocol} -p {protocol} -d {lbip} --dport {dport} -j {external_filter_target}",
                    input.external_services_chain
                );
            }
        }

        // Capture nodeports.
        if svc.node_port != 0 {
            if has_endpoints {
                if input.localhost_nodeports_nfacct {
                    let _ = writeln!(
                        r.nat_rules,
                        "-A {} -m comment --comment {spn} -m {protocol} -p {protocol} -d 127.0.0.0/8 --dport {} -m nfacct --nfacct-name {} -j {external_traffic_chain}",
                        input.nodeports_chain,
                        svc.node_port,
                        crate::nfacct::LOCALHOST_NODEPORT_ACCEPTED_COUNTER
                    );
                }
                let _ = writeln!(
                    r.nat_rules,
                    "-A {} -m comment --comment {spn} -m {protocol} -p {protocol} --dport {} -j {external_traffic_chain}",
                    input.nodeports_chain, svc.node_port
                );
            }
            if !has_external_endpoints {
                let _ = writeln!(
                    r.filter_rules,
                    "-A {} -m comment --comment {external_filter_comment} -m addrtype --dst-type LOCAL -m {protocol} -p {protocol} --dport {} -j {external_filter_target}",
                    input.external_services_chain, svc.node_port
                );
            }
        }

        // Capture healthCheckNodePorts: accept even when the node has no
        // local endpoints.
        if svc.health_check_node_port != 0 {
            let _ = writeln!(
                r.filter_rules,
                "-A {} -m comment --comment \"{spn} health check node port\" -m tcp -p tcp --dport {} -j ACCEPT",
                input.nodeports_chain, svc.health_check_node_port
            );
        }

        // Everything below writes the service's own chains.
        let (own_chains, own_rules) = (r.nat_chains.len(), r.nat_rules.len());

        // Set up internal traffic handling (proxier.go:1131-1155).
        if has_internal_endpoints {
            if input.masquerade_all {
                // `--masquerade-all`: mark every packet to the cluster IP for SNAT.
                let _ = writeln!(
                    r.nat_rules,
                    "-A {internal_traffic_chain} -m comment --comment \"{spn} cluster IP\" -m {protocol} -p {protocol} -d {cluster_ip} --dport {dport} -j {MARK_MASQ_CHAIN}"
                );
            } else if input.local_detector.is_implemented() {
                // Masquerade off-cluster traffic to a service VIP (the
                // `localDetector.IsImplemented()` arm).
                let _ = writeln!(
                    r.nat_rules,
                    "-A {internal_traffic_chain} -m comment --comment \"{spn} cluster IP\" -m {protocol} -p {protocol} -d {cluster_ip} --dport {dport} {} -j {MARK_MASQ_CHAIN}",
                    input.local_detector.if_not_local().join(" ")
                );
            }
        }

        // Set up external traffic handling.
        if uses_external_traffic_chain {
            svc_chain_decl(&mut r, &external_traffic_chain);
            if !svc.external_policy_local {
                // Non-local endpoints: masquerade in case we cross nodes.
                let _ = writeln!(
                    r.nat_rules,
                    "-A {external_traffic_chain} -m comment --comment \"masquerade traffic for {spn} external destinations\" -j {MARK_MASQ_CHAIN}"
                );
            } else {
                if input.local_detector.is_implemented() {
                    // Pod -> external destination traffic is subject to
                    // neither traffic policy.
                    let _ = writeln!(
                        r.nat_rules,
                        "-A {external_traffic_chain} -m comment --comment \"pod traffic for {spn} external destinations\" {} -j {cluster_policy_chain}",
                        input.local_detector.if_local().join(" ")
                    );
                }
                // The host node's own traffic still needs masquerade.
                let _ = writeln!(
                    r.nat_rules,
                    "-A {external_traffic_chain} -m comment --comment \"masquerade LOCAL traffic for {spn} external destinations\" -m addrtype --src-type LOCAL -j {MARK_MASQ_CHAIN}"
                );
                let _ = writeln!(
                    r.nat_rules,
                    "-A {external_traffic_chain} -m comment --comment \"route LOCAL traffic for {spn} external destinations\" -m addrtype --src-type LOCAL -j {cluster_policy_chain}"
                );
            }
            // Anything else falls thru to the appropriate policy chain.
            if has_external_endpoints {
                let _ = writeln!(
                    r.nat_rules,
                    "-A {external_traffic_chain} -j {external_policy_chain}"
                );
            }
        }

        // Set up firewall chain, if needed.
        if uses_fw_chain {
            svc_chain_decl(&mut r, &fw_chain);
            let prefix = format!("-A {fw_chain} -m comment --comment \"{spn} loadbalancer IP\"");
            let mut allow_from_node = false;
            for cidr in &svc.load_balancer_source_ranges {
                let _ = writeln!(
                    r.nat_rules,
                    "{prefix} -s {} -j {external_traffic_chain}",
                    cidr_string(cidr)
                );
                if input.node_ip.is_some_and(|ip| cidr_contains(cidr, &ip)) {
                    allow_from_node = true;
                }
            }
            // A request from the node to a locally-routed VIP loops back with
            // the VIP as its source address.
            if allow_from_node {
                for lbip in &svc.load_balancer_vips {
                    let _ = writeln!(
                        r.nat_rules,
                        "{prefix} -s {lbip} -j {external_traffic_chain}"
                    );
                }
            }
            // Reaching the end means the packet was not DNATed, so it matches
            // the KUBE-PROXY-FIREWALL drop rule.
            let _ = writeln!(
                r.nat_rules,
                "-A {fw_chain} -m comment --comment \"other traffic to {spn} will be dropped by KUBE-PROXY-FIREWALL\""
            );
        }

        if uses_cluster_policy_chain {
            svc_chain_decl(&mut r, &cluster_policy_chain);
            write_service_to_endpoint_rules(
                &mut r.nat_rules,
                &spn,
                &protocol,
                svc,
                &cluster_policy_chain,
                cluster_endpoints,
                affinity,
                input.large_cluster_mode,
            );
        }
        if uses_local_policy_chain {
            svc_chain_decl(&mut r, &local_policy_chain);
            write_service_to_endpoint_rules(
                &mut r.nat_rules,
                &spn,
                &protocol,
                svc,
                &local_policy_chain,
                local_endpoints,
                affinity,
                input.large_cluster_mode,
            );
        }

        // Generate the per-endpoint chains.
        for ep in &categorized.all_reachable {
            let ep_chain = endpoint_chain_name(&spn, &protocol, &ep.endpoint());
            svc_chain_decl(&mut r, &ep_chain);
            let comment = service_comment(input.large_cluster_mode, &spn);
            let _ = writeln!(
                r.nat_rules,
                "-A {ep_chain}{comment} -s {} -j {MARK_MASQ_CHAIN}",
                ep.ip
            );
            let mut line = format!("-A {ep_chain}{comment}");
            if affinity {
                let _ = write!(line, " -m recent --name {ep_chain} --set");
            }
            let _ = writeln!(
                r.nat_rules,
                "{line} -m {protocol} -p {protocol} -j DNAT --to-destination {}",
                ep.endpoint()
            );
        }

        // "If the SVC/SVL/EXT/FW/SEP chains have not changed since the last
        // sync then we can omit them from the restore input"
        // (proxier.go:1119-1127).
        if input
            .updated_services
            .is_some_and(|updated| !updated.contains(&svc_name.namespaced_name))
        {
            r.skipped_nat_chains.push_str(&r.nat_chains[own_chains..]);
            r.nat_chains.truncate(own_chains);
            r.skipped_nat_rules += r.nat_rules[own_rules..].lines().count();
            r.nat_rules.truncate(own_rules);
        }
    }
    r
}
