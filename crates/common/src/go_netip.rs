//! Go's `net/netip.ParseAddr`, with its error text (zones, leading zeros,
//! the `at` suffix), which differs from `std::net`. Go's `%q` is rendered
//! with `{:?}`.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// `parseAddrError.Error`.
fn addr_err(input: &str, msg: &str, at: &[u8]) -> String {
    if at.is_empty() {
        format!("ParseAddr({input:?}): {msg}")
    } else {
        format!(
            "ParseAddr({input:?}): {msg} (at {:?})",
            String::from_utf8_lossy(at)
        )
    }
}

/// `parseIPv4Fields`.
fn parse_ipv4_fields(input: &str, off: usize, end: usize) -> Result<[u8; 4], String> {
    let mut fields = [0u8; 4];
    let s = &input.as_bytes()[off..end];
    let (mut val, mut pos, mut dig_len) = (0u32, 0usize, 0usize);
    for i in 0..s.len() {
        let c = s[i];
        if c.is_ascii_digit() {
            if dig_len == 1 && val == 0 {
                return Err(addr_err(
                    input,
                    "IPv4 field has octet with leading zero",
                    &[],
                ));
            }
            val = val * 10 + (c - b'0') as u32;
            dig_len += 1;
            if val > 255 {
                return Err(addr_err(input, "IPv4 field has value >255", &[]));
            }
        } else if c == b'.' {
            if i == 0 || i == s.len() - 1 || s[i - 1] == b'.' {
                return Err(addr_err(
                    input,
                    "IPv4 field must have at least one digit",
                    &s[i..],
                ));
            }
            if pos == 3 {
                return Err(addr_err(input, "IPv4 address too long", &[]));
            }
            fields[pos] = val as u8;
            pos += 1;
            val = 0;
            dig_len = 0;
        } else {
            return Err(addr_err(input, "unexpected character", &s[i..]));
        }
    }
    if pos < 3 {
        return Err(addr_err(input, "IPv4 address too short", &[]));
    }
    fields[3] = val as u8;
    Ok(fields)
}

/// `parseIPv6`: the address and its zone.
fn parse_ipv6(input: &str) -> Result<(Ipv6Addr, String), String> {
    let mut s = input.as_bytes();
    let mut zone = "";
    if let Some(i) = input.find('%') {
        s = &input.as_bytes()[..i];
        zone = &input[i + 1..];
        if zone.is_empty() {
            return Err(addr_err(input, "zone must be a non-empty string", &[]));
        }
    }
    let mut ip = [0u8; 16];
    let mut ellipsis: isize = -1;
    if s.len() >= 2 && s[0] == b':' && s[1] == b':' {
        ellipsis = 0;
        s = &s[2..];
        if s.is_empty() {
            return Ok((Ipv6Addr::UNSPECIFIED, zone.to_string()));
        }
    }
    let mut i = 0usize;
    while i < 16 {
        let mut off = 0;
        let mut acc: u32 = 0;
        while off < s.len() {
            let c = s[off];
            if c.is_ascii_digit() {
                acc = (acc << 4) + (c - b'0') as u32;
            } else if (b'a'..=b'f').contains(&c) {
                acc = (acc << 4) + (c - b'a' + 10) as u32;
            } else if (b'A'..=b'F').contains(&c) {
                acc = (acc << 4) + (c - b'A' + 10) as u32;
            } else {
                break;
            }
            if off > 3 {
                return Err(addr_err(input, "each group must have 4 or less digits", s));
            }
            if acc > 0xffff {
                return Err(addr_err(input, "IPv6 field has value >=2^16", s));
            }
            off += 1;
        }
        if off == 0 {
            return Err(addr_err(
                input,
                "each colon-separated field must have at least one digit",
                s,
            ));
        }
        if off < s.len() && s[off] == b'.' {
            if ellipsis < 0 && i != 12 {
                return Err(addr_err(
                    input,
                    "embedded IPv4 address must replace the final 2 fields of the address",
                    s,
                ));
            }
            if i + 4 > 16 {
                return Err(addr_err(
                    input,
                    "too many hex fields to fit an embedded IPv4 at the end of the address",
                    s,
                ));
            }
            let mut end = input.len();
            if !zone.is_empty() {
                end -= zone.len() + 1;
            }
            let f = parse_ipv4_fields(input, end - s.len(), end)?;
            ip[i..i + 4].copy_from_slice(&f);
            s = &[];
            i += 4;
            break;
        }
        ip[i] = (acc >> 8) as u8;
        ip[i + 1] = acc as u8;
        i += 2;
        s = &s[off..];
        if s.is_empty() {
            break;
        }
        if s[0] != b':' {
            return Err(addr_err(input, "unexpected character, want colon", s));
        } else if s.len() == 1 {
            return Err(addr_err(
                input,
                "colon must be followed by more characters",
                s,
            ));
        }
        s = &s[1..];
        if s[0] == b':' {
            if ellipsis >= 0 {
                return Err(addr_err(input, "multiple :: in address", s));
            }
            ellipsis = i as isize;
            s = &s[1..];
            if s.is_empty() {
                break;
            }
        }
    }
    if !s.is_empty() {
        return Err(addr_err(input, "trailing garbage after address", s));
    }
    if i < 16 {
        if ellipsis < 0 {
            return Err(addr_err(input, "address string too short", &[]));
        }
        let ellipsis = ellipsis as usize;
        let n = 16 - i;
        for j in (ellipsis..i).rev() {
            ip[j + n] = ip[j];
        }
        for b in &mut ip[ellipsis..ellipsis + n] {
            *b = 0;
        }
    } else if ellipsis >= 0 {
        return Err(addr_err(
            input,
            "the :: must expand to at least one field of zeros",
            &[],
        ));
    }
    Ok((Ipv6Addr::from(ip), zone.to_string()))
}

/// `netip.ParseAddr`: the address and its zone (empty when none).
pub fn parse_addr(s: &str) -> Result<(IpAddr, String), String> {
    for c in s.bytes() {
        match c {
            b'.' => {
                let f = parse_ipv4_fields(s, 0, s.len())?;
                return Ok((IpAddr::V4(Ipv4Addr::from(f)), String::new()));
            }
            b':' => {
                let (a, z) = parse_ipv6(s)?;
                return Ok((IpAddr::V6(a), z));
            }
            b'%' => return Err(addr_err(s, "missing IPv6 address", &[])),
            _ => {}
        }
    }
    Err(addr_err(s, "unable to parse IP", &[]))
}
