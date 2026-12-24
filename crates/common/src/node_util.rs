//! Node helpers shared by the components (upstream `pkg/util/node`).

use kubernetes_rs_resources::NodeAddress;
use kubernetes_rs_validation_base::ip::parse_ip_sloppy;
use std::net::IpAddr;

/// `utilnode.GetNodeHostIPs` (pkg/util/node/node.go:65-97): the primary node
/// IP, InternalIPs before ExternalIPs, followed by the first one of the other
/// family. An IPv4-mapped address counts as IPv4, as `net.IP.To4()` does.
pub fn get_node_host_ips(addresses: &[NodeAddress]) -> Result<Vec<IpAddr>, String> {
    let mut all_ips: Vec<IpAddr> = Vec::with_capacity(addresses.len());
    for kind in ["InternalIP", "ExternalIP"] {
        all_ips.extend(
            addresses
                .iter()
                .filter(|a| a.address_type == kind)
                .filter_map(|a| parse_ip_sloppy(&a.address))
                .map(|ip| ip.to_canonical()),
        );
    }
    let Some(&first) = all_ips.first() else {
        let known: Vec<String> = addresses
            .iter()
            .map(|a| format!("{{{} {}}}", a.address_type, a.address))
            .collect();
        return Err(format!(
            "host IP unknown; known addresses: [{}]",
            known.join(" ")
        ));
    };
    let mut node_ips = vec![first];
    if let Some(&other) = all_ips.iter().find(|ip| ip.is_ipv6() != first.is_ipv6()) {
        node_ips.push(other);
    }
    Ok(node_ips)
}
