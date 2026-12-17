//! The "sloppy" IP and CIDR parsers (`netutils.ParseIPSloppy`, `netutils.ParseCIDRSloppy`): a dotted IPv4
//! address with leading zeros is read as decimal. Distinct from [`crate::ip::parse_ip_sloppy`], which also
//! accepts an IPv4 tail after an IPv6 prefix; the two predate this split and are kept as they were.

use std::net::{IpAddr, Ipv4Addr};

/// `netutils.ParseIPSloppy` (k8s.io/utils/net/parse.go): like
/// `net.ParseIP`, which also accepts IPv4 octets with leading zeros (read
/// as decimal).
pub fn parse_ip_sloppy(value: &str) -> Option<IpAddr> {
    if let Ok(ip) = value.parse::<IpAddr>() {
        return Some(ip);
    }
    let parts: Vec<&str> = value.split('.').collect();
    if parts.len() != 4 {
        return None;
    }
    let mut octets = [0u8; 4];
    for (i, p) in parts.iter().enumerate() {
        if p.is_empty() || p.len() > 3 || !p.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        octets[i] = p.parse::<u16>().ok().filter(|n| *n <= 255)? as u8;
    }
    Some(IpAddr::V4(Ipv4Addr::from(octets)))
}

/// `netutils.ParseCIDRSloppy`: `ip/prefix` with a sloppy IP and a decimal
/// prefix no longer than the address.
pub fn parse_cidr_sloppy(value: &str) -> Option<(IpAddr, u8)> {
    let (ip, prefix) = value.split_once('/')?;
    let ip = parse_ip_sloppy(ip)?;
    if prefix.is_empty() || !prefix.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let prefix: u32 = prefix.parse().ok()?;
    let bits = if ip.is_ipv4() { 32 } else { 128 };
    (prefix <= bits).then_some((ip, prefix as u8))
}
