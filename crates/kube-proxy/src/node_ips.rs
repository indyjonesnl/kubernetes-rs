//! The node-IP steps of `newProxyServer` (cmd/kube-proxy/app/server.go):
//! `NewNodeManager`'s wait for the node's addresses (pkg/proxy/node.go:90-98),
//! `detectNodeIPs`, the `nodePortAddresses: ["primary"]` expansion,
//! `checkBadConfig` and `checkBadIPConfig`.
//!
//! Deviation: the proxier is IPv4 only (#4005), so `platformCheckSupported`'s
//! refusal of an unsupported primary IP family is not ported.

use crate::config::{LOCAL_MODE_CLUSTER_CIDR, LOCAL_MODE_NODE_CIDR, NODE_PORT_ADDRESSES_PRIMARY};
use crate::nodeport_addresses::IpFamily;
use crate::serve_metrics::DiagnosticsOptions;
use crate::service_map::{parse_cidr_sloppy, parse_ip_sloppy};
use crate::KubeProxyConfig;
use kubernetes_rs_common::node_util::get_node_host_ips;
use kubernetes_rs_common::resources::Node;
use kubernetes_rs_storage::Storage;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::time::Duration;
use tracing::{error, info};

/// The node's addresses, one per family, and which family is primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeIps {
    pub primary_family: IpFamily,
    pub ipv4: IpAddr,
    pub ipv6: IpAddr,
}

fn family_of(ip: IpAddr) -> IpFamily {
    if ip.is_ipv4() {
        IpFamily::IPv4
    } else {
        IpFamily::IPv6
    }
}

fn family_of_cidr(cidr: &str) -> Option<IpFamily> {
    parse_cidr_sloppy(cidr).map(|net| family_of(net.addr))
}

fn name(family: IpFamily) -> &'static str {
    match family {
        IpFamily::IPv4 => "IPv4",
        IpFamily::IPv6 => "IPv6",
    }
}

fn other(family: IpFamily) -> IpFamily {
    match family {
        IpFamily::IPv4 => IpFamily::IPv6,
        IpFamily::IPv6 => IpFamily::IPv4,
    }
}

/// Poll the Node until it has host IPs. Like upstream, carry on with none
/// after `timeout`.
pub async fn wait_for_node_ips<S: Storage + Send + Sync>(
    storage: &S,
    node_name: &str,
    poll_interval: Duration,
    timeout: Duration,
) -> Vec<IpAddr> {
    let key = format!("/registry/nodes/{node_name}");
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let node = storage.get::<Node>(&key).await.ok();
        let exists = node.is_some();
        let ips = node
            .and_then(|n| n.status)
            .and_then(|s| s.addresses)
            .and_then(|a| get_node_host_ips(&a).ok());
        if let Some(ips) = ips {
            info!(NodeIPs = ?ips, "Successfully retrieved NodeIPs");
            return ips;
        }
        if tokio::time::Instant::now() >= deadline {
            if exists {
                error!("Timed out waiting for node {node_name:?} to be assigned IPs");
            } else {
                error!("Timed out waiting for node {node_name:?} to exist");
            }
            return Vec::new();
        }
        tokio::time::sleep(poll_interval).await;
    }
}

/// `detectNodeIPs`: loopback unless the Node says otherwise; a specified
/// `bindAddress` overrides the primary IP.
pub fn detect_node_ips(raw_node_ips: &[IpAddr], bind_address: &str) -> NodeIps {
    let mut ips = NodeIps {
        primary_family: IpFamily::IPv4,
        ipv4: Ipv4Addr::LOCALHOST.into(),
        ipv6: Ipv6Addr::LOCALHOST.into(),
    };
    if let Some(&first) = raw_node_ips.first() {
        ips.primary_family = family_of(first);
    }
    // More than one address is guaranteed to be of different families.
    for &ip in raw_node_ips.iter().take(2) {
        ips.set(ip);
    }
    if let Some(bind_ip) = parse_ip_sloppy(bind_address).filter(|ip| !ip.is_unspecified()) {
        ips.primary_family = family_of(bind_ip);
        ips.set(bind_ip);
    }
    if ips.primary().is_loopback() {
        info!("Can't determine this node's IP, assuming loopback; if this is incorrect, please set the --bind-address flag");
    }
    ips
}

impl NodeIps {
    fn set(&mut self, ip: IpAddr) {
        match family_of(ip) {
            IpFamily::IPv4 => self.ipv4 = ip,
            IpFamily::IPv6 => self.ipv6 = ip,
        }
    }

    fn primary(&self) -> IpAddr {
        match self.primary_family {
            IpFamily::IPv4 => self.ipv4,
            IpFamily::IPv6 => self.ipv6,
        }
    }
}

/// `nodePortAddresses: ["primary"]` becomes a host CIDR for each node IP that
/// is not loopback. Anything else is returned unchanged.
pub fn resolve_node_port_addresses(addresses: &[String], node_ips: &NodeIps) -> Vec<String> {
    if addresses != [NODE_PORT_ADDRESSES_PRIMARY] {
        return addresses.to_vec();
    }
    [(node_ips.ipv4, 32), (node_ips.ipv6, 128)]
        .into_iter()
        .filter(|(ip, _)| !ip.is_loopback())
        .map(|(ip, len)| format!("{ip}/{len}"))
        .collect()
}

/// `checkBadConfig`: `nodePortAddresses` that leaves a family in use open.
pub fn check_bad_config(
    primary: IpFamily,
    cluster_cidrs: &[String],
    node_port_addresses: &[String],
    ipvs_exclude_cidrs: &[String],
    pod_cidrs: &[String],
) -> Result<(), String> {
    // `netutils.IsDualStackCIDRStrings`: every entry parses, both families.
    let dual_stack = |cidrs: &[String]| {
        let families: Option<Vec<_>> = cidrs.iter().map(|c| family_of_cidr(c)).collect();
        families.is_some_and(|f| f.contains(&IpFamily::IPv4) && f.contains(&IpFamily::IPv6))
    };
    let any_dual_stack = [
        cluster_cidrs,
        node_port_addresses,
        ipvs_exclude_cidrs,
        pod_cidrs,
    ]
    .into_iter()
    .any(dual_stack);
    let primary_count = node_port_addresses
        .iter()
        .filter(|c| family_of_cidr(c) == Some(primary))
        .count();
    let (p, o) = (name(primary), name(other(primary)));
    if node_port_addresses.is_empty() {
        Err("nodePortAddresses is unset; NodePort connections will be accepted on all local IPs. Consider using `--nodeport-addresses primary`".to_string())
    } else if any_dual_stack && primary_count == node_port_addresses.len() {
        Err(format!("cluster appears to be dual-stack but nodePortAddresses contains only {p} addresses; NodePort connections will be accepted on all local {o} IPs"))
    } else if primary_count == 0 {
        Err(format!("cluster appears to be {p}-primary but nodePortAddresses contains only {o} addresses; NodePort connections will be accepted on all local {p} IPs"))
    } else {
        Ok(())
    }
}

/// What `checkBadIPConfig` reads from the configuration.
#[derive(Debug, Default)]
pub struct IpConfig<'a> {
    pub detect_local_mode: &'a str,
    pub cluster_cidrs: &'a [String],
    pub pod_cidrs: &'a [String],
    pub healthz_bind_address: &'a str,
    pub metrics_bind_address: &'a str,
    pub ipvs_exclude_cidrs: &'a [String],
    pub winkernel_source_vip: &'a str,
}

/// `checkBadIPConfig`: settings of the wrong IP family. `Err((message,
/// fatal))`; only the CIDRs a configured local detector needs are fatal.
pub fn check_bad_ip_config(
    primary: IpFamily,
    dual_stack_supported: bool,
    config: &IpConfig,
) -> Result<(), (String, bool)> {
    let bad = other(primary);
    let cluster_type = if dual_stack_supported {
        format!("{}-primary", name(primary))
    } else {
        format!("{}-only", name(primary))
    };
    let bad_cidrs = |cidrs: &[String]| {
        !cidrs.is_empty() && cidrs.iter().all(|c| family_of_cidr(c) == Some(bad))
    };
    let only = |what: &str| {
        format!(
            "cluster is {cluster_type} but {what} contains only {} addresses",
            name(bad)
        )
    };
    let mut errors = Vec::new();
    let mut fatal = false;
    if bad_cidrs(config.cluster_cidrs) {
        errors.push(only("clusterCIDRs"));
        fatal |= config.detect_local_mode == LOCAL_MODE_CLUSTER_CIDR && !dual_stack_supported;
    }
    if bad_cidrs(config.pod_cidrs) {
        errors.push(only("node.spec.podCIDRs"));
        fatal |= config.detect_local_mode == LOCAL_MODE_NODE_CIDR;
    }
    if parse_ip_sloppy(config.winkernel_source_vip).is_some_and(|ip| family_of(ip) == bad) {
        errors.push(format!(
            "cluster is {cluster_type} but winkernel.sourceVip is {}",
            name(bad)
        ));
    }
    // These are only a problem when the other family is absent altogether.
    if !dual_stack_supported {
        if bad_cidrs(config.ipvs_exclude_cidrs) {
            errors.push(only("ipvs.excludeCIDRs"));
        }
        for (what, address) in [
            ("healthzBindAddress", config.healthz_bind_address),
            ("metricsBindAddress", config.metrics_bind_address),
        ] {
            // `badBindAddress`: a specified "IP:port" of the wrong family.
            let ip = address.parse::<std::net::SocketAddr>().map(|a| a.ip());
            if ip.is_ok_and(|ip| family_of(ip) == bad && !ip.is_unspecified()) {
                errors.push(format!(
                    "cluster is {cluster_type} but {what} is {}",
                    name(bad)
                ));
            }
        }
    }
    match errors.len() {
        0 => Ok(()),
        1 => Err((errors.remove(0), fatal)),
        _ => Err((format!("[{}]", errors.join(", ")), fatal)),
    }
}

const IF_INET6: &str = "/proc/net/if_inet6";

/// `platformCheckSupported`'s `(ipv4Supported, ipv6Supported)`
/// (server_linux.go:88-125): each family's iptables works, and IPv6 needs the
/// kernel's too. Only the iptables branch: there is no other proxier to run.
pub fn platform_check_supported(present: impl Fn(&str) -> bool, if_inet6: &Path) -> (bool, bool) {
    (
        present("iptables"),
        present("ip6tables") && if_inet6.exists(),
    )
}

/// `dualStackSupported`: both families.
pub fn dual_stack_supported(present: impl Fn(&str) -> bool, if_inet6: &Path) -> bool {
    platform_check_supported(present, if_inet6) == (true, true)
}

/// The proxiers `createProxier` builds (server_linux.go): one per family with
/// dual-stack support, IPv4 first (`NewMetaProxier`), else the primary's.
/// The errors are `newProxyServer`'s (server.go:258-263).
pub(crate) fn proxier_families(
    primary: IpFamily,
    (ipv4, ipv6): (bool, bool),
) -> Result<Vec<crate::iptables::IpFamily>, String> {
    use crate::iptables::IpFamily as Proxier;
    if !ipv4 && !ipv6 {
        return Err("iptables is not available on this host".to_string());
    }
    let (primary_supported, proxier) = match primary {
        IpFamily::IPv4 => (ipv4, Proxier::V4),
        IpFamily::IPv6 => (ipv6, Proxier::V6),
    };
    if !primary_supported {
        return Err(format!(
            "no support for primary IP family \"{}\"",
            name(primary)
        ));
    }
    Ok(if ipv4 && ipv6 {
        vec![Proxier::V4, Proxier::V6]
    } else {
        vec![proxier]
    })
}

/// `platformCheckSupported` on this host.
pub(crate) fn host_families_supported() -> (bool, bool) {
    platform_check_supported(iptables_present, Path::new(IF_INET6))
}

/// `utiliptables.Interface.Present` (iptables.go:756-761) of the backend the
/// proxier will use: the nat table's POSTROUTING chain can be listed.
fn iptables_present(name: &str) -> bool {
    use crate::iptables::IpFamily as Proxier;
    let family = if name == "ip6tables" {
        Proxier::V6
    } else {
        Proxier::V4
    };
    let (binary, _) = crate::iptables::detect_iptables(family);
    std::process::Command::new(binary)
        .args(["-t", "nat", "-S", "POSTROUTING"])
        .output()
        .is_ok_and(|out| out.status.success())
}

/// The two checks as `newProxyServer` reports them.
pub(crate) fn check_startup_config(
    config: &KubeProxyConfig,
    diagnostics: &DiagnosticsOptions,
    node_ips: &NodeIps,
    pod_cidrs: &[String],
    dual_stack_supported: bool,
) -> anyhow::Result<()> {
    const INCOMPLETE: &str = "Kube-proxy configuration may be incomplete or incorrect";
    if let Err(e) = check_bad_config(
        node_ips.primary_family,
        &config.detect_local_cluster_cidrs,
        &config.nodeport_addresses,
        &config.ipvs_exclude_cidrs,
        pod_cidrs,
    ) {
        error!(error = %e, "{INCOMPLETE}");
    }
    let ip_config = IpConfig {
        detect_local_mode: &config.detect_local_mode,
        cluster_cidrs: &config.detect_local_cluster_cidrs,
        pod_cidrs,
        healthz_bind_address: &diagnostics.healthz_bind_address,
        metrics_bind_address: &config.metrics_bind_address,
        ipvs_exclude_cidrs: &config.ipvs_exclude_cidrs,
        winkernel_source_vip: &config.winkernel_source_vip,
    };
    match check_bad_ip_config(node_ips.primary_family, dual_stack_supported, &ip_config) {
        Err((e, true)) => anyhow::bail!("kube-proxy configuration is incorrect: {e}"),
        Err((e, false)) => error!(error = %e, "{INCOMPLETE}"),
        Ok(()) => {}
    }
    Ok(())
}

#[cfg(test)]
mod proxier_family_tests {
    use super::{proxier_families, IpFamily};
    use crate::iptables::IpFamily as Proxier;

    /// `createProxier` (server_linux.go): both families with dual-stack
    /// support, else the primary one.
    #[test]
    fn one_proxier_per_supported_family() {
        for primary in [IpFamily::IPv4, IpFamily::IPv6] {
            assert_eq!(
                proxier_families(primary, (true, true)).unwrap(),
                [Proxier::V4, Proxier::V6]
            );
        }
        assert_eq!(
            proxier_families(IpFamily::IPv4, (true, false)).unwrap(),
            [Proxier::V4]
        );
        assert_eq!(
            proxier_families(IpFamily::IPv6, (false, true)).unwrap(),
            [Proxier::V6]
        );
    }

    /// server.go:258-263.
    #[test]
    fn an_unsupported_primary_family_is_refused() {
        assert_eq!(
            proxier_families(IpFamily::IPv6, (true, false)).unwrap_err(),
            "no support for primary IP family \"IPv6\""
        );
        assert_eq!(
            proxier_families(IpFamily::IPv4, (false, true)).unwrap_err(),
            "no support for primary IP family \"IPv4\""
        );
        assert_eq!(
            proxier_families(IpFamily::IPv4, (false, false)).unwrap_err(),
            "iptables is not available on this host"
        );
    }
}
