//! IP parsing shared by the validators.

use std::net::{IpAddr, Ipv4Addr};

/// `netutils.ParseIPSloppy`, including leading zeros in embedded IPv4 tails.
/// Upstream vendor/k8s.io/utils/internal/third_party/forked/golang/net/ip.go:42.
pub fn parse_ip_sloppy(value: &str) -> Option<IpAddr> {
    if let Ok(ip) = value.parse() {
        return Some(ip);
    }
    let (prefix, dotted) = value
        .rsplit_once(':')
        .map_or((None, value), |(prefix, tail)| (Some(prefix), tail));
    let mut parts = dotted.split('.');
    let mut octets = [0; 4];
    for octet in &mut octets {
        let part = parts.next()?;
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *octet = part
            .bytes()
            .try_fold(0u8, |n, b| n.checked_mul(10)?.checked_add(b - b'0'))?;
    }
    if parts.next().is_some() {
        return None;
    }
    let ipv4 = Ipv4Addr::from(octets);
    match prefix {
        Some(prefix) => format!("{prefix}:{ipv4}").parse().ok(),
        None => Some(IpAddr::V4(ipv4)),
    }
}
