//! EndpointSlice address types (#5688): which address types a Service gets
//! slices for, and which pod addresses belong to each.
//!
//! Ported from `staging/src/k8s.io/endpointslice/utils.go`:
//! `getAddressTypesForService` (:279-327) and `getEndpointAddresses`
//! (:105-122), as called from `Reconciler.Reconcile` / `reconcileByAddressType`
//! (`reconciler.go:105-176`).

use kubernetes_rs_common::resources::service::IPFamily;
use kubernetes_rs_common::resources::{PodStatus, Service};
use kubernetes_rs_validation_base::ip::parse_ip_sloppy;
use std::net::IpAddr;

/// `discovery.AddressTypeIPv4`.
pub const ADDRESS_TYPE_IPV4: &str = "IPv4";
/// `discovery.AddressTypeIPv6`.
pub const ADDRESS_TYPE_IPV6: &str = "IPv6";

/// `utilnet.IsIPv6`: an IPv4-mapped IPv6 address is an IPv4 address
/// (`ip.To4() != nil`).
fn is_ipv6(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(_) => false,
        IpAddr::V6(v6) => v6.to_ipv4_mapped().is_none(),
    }
}

/// `utilnet.IsIPv6String` (`ParseIPSloppy` then `IsIPv6`).
fn is_ipv6_string(s: &str) -> bool {
    parse_ip_sloppy(s).is_some_and(|ip| is_ipv6(&ip))
}

/// `getAddressTypesForService`: the address types the Service gets slices for,
/// IPv4 before IPv6 (Go returns a set; a fixed order keeps slice names stable).
///
/// 1. `spec.ipFamilies` when set.
/// 2. Otherwise a headful Service uses the family of its ClusterIP.
/// 3. Otherwise (headless) both, "until api-server default it correctly".
pub fn address_types_for_service(service: &Service) -> Vec<&'static str> {
    let mut v4 = false;
    let mut v6 = false;
    for family in service.spec.ip_families.iter().flatten() {
        match family {
            IPFamily::IPv4 => v4 = true,
            IPFamily::IPv6 => v6 = true,
            IPFamily::Unknown(_) => {}
        }
    }
    if !v4 && !v6 {
        match service.spec.cluster_ip.as_deref() {
            Some(ip) if !ip.is_empty() && ip != "None" => {
                if is_ipv6_string(ip) {
                    v6 = true;
                } else {
                    v4 = true;
                }
            }
            _ => {
                v4 = true;
                v6 = true;
            }
        }
    }
    let mut types = Vec::with_capacity(2);
    if v4 {
        types.push(ADDRESS_TYPE_IPV4);
    }
    if v6 {
        types.push(ADDRESS_TYPE_IPV6);
    }
    types
}

/// `getEndpointAddresses`: the addresses of `status.podIPs` that belong to
/// `address_type`, re-stringified ("in case it is in an irregular format"; the
/// parse is `ParseIPSloppy`, so `010.0.0.1` reads as `10.0.0.1`).
///
/// Deliberate difference: Go's `ParseIPSloppy` returns nil for text that is not
/// an IP, and `IsIPv6(nil)` is false, so such an entry would become the address
/// `"<nil>"` in an IPv4 slice. It is skipped here instead.
pub fn get_endpoint_addresses(status: &PodStatus, address_type: &str) -> Vec<String> {
    let mut addresses = Vec::new();
    for pod_ip in status.pod_i_ps.iter().flatten() {
        let Some(ip) = parse_ip_sloppy(&pod_ip.ip) else {
            continue;
        };
        let v6 = is_ipv6(&ip);
        if (v6 && address_type == ADDRESS_TYPE_IPV6) || (!v6 && address_type == ADDRESS_TYPE_IPV4) {
            // Go's `net.IP.String()` prints an IPv4-mapped address in dotted form.
            let ip = match ip {
                IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
                v4 => v4,
            };
            addresses.push(ip.to_string());
        }
    }
    addresses
}

/// Name of the `idx`-th slice (port group) of `address_type` for a Service.
///
/// Upstream names slices with `GenerateName: <service>-` and finds them again
/// by address type and port map; this controller names them from the group
/// index instead. IPv4 keeps its existing names (`svc`, `svc-1`, ...) so an
/// upgrade does not recreate them; IPv6 gets `svc-ipv6`, `svc-ipv6-1`, ...
pub fn slice_name(service_name: &str, address_type: &str, idx: usize) -> String {
    let base = if address_type == ADDRESS_TYPE_IPV6 {
        format!("{service_name}-ipv6")
    } else {
        service_name.to_string()
    };
    if idx == 0 {
        base
    } else {
        format!("{base}-{idx}")
    }
}
