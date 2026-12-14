//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/ip.go` and
//! `library/cidr.go` (kubernetes release-1.35): `kubernetes.net.ip` and
//! `kubernetes.net.cidr`, with the `net.IP` / `net.CIDR` value types of
//! `staging/src/k8s.io/apiserver/pkg/cel/ip.go` and `cidr.go`.
//!
//! Functions: `ip(string)`, `isIP(string)`, `ip.isCanonical(string)`,
//! `<IP>.family()`, `isUnspecified`, `isLoopback`, `isLinkLocalMulticast`,
//! `isLinkLocalUnicast`, `isGlobalUnicast`, `string(<IP>)`; `cidr(string)`,
//! `isCIDR(string)`, `<CIDR>.containsIP(string|IP)`,
//! `containsCIDR(string|CIDR)`, `ip()`, `prefixLength()`, `masked()`,
//! `string(<CIDR>)`.
//!
//! Both are registered as typed `Env` overloads over the opaque types
//! `net.IP` and `net.CIDR`, so `ip()` (global on a string, member on a CIDR)
//! and `string()` (next to the standard overloads) coexist as in cel-go.
//!
//! cel-go delegates parsing to Go's `net/netip`; its grammar and error text
//! differ from Rust's `std::net` (zones, leading zeros, `at` suffix), so
//! `netip.ParseAddr` (`parseIPv4Fields`, `parseIPv4`, `parseIPv6`) and
//! `netip.ParsePrefix` are ported here, followed by the library's own
//! `parseIPAddr` / `parseCIDR` rejections (zones, IPv4-mapped IPv6).
//!
//! Differences: Go's `%q` is rendered with Rust's `{:?}`, which differs only
//! for non-ASCII or unusual control characters in the quoted input.
//! Equality (`==`) of two values is the derived equality of the address (and
//! prefix length) as in `IP.Equal` / `CIDR.Equal`; `==` against another type
//! is `false` here and `no such overload` upstream.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use cel::common::types::{CelBool, CelInt, CelString, Type, STRING_TYPE};
use cel::common::value::{CowVal, Val};
use cel::objects::Opaque;
use cel::{Env, ExecutionError, Value};

const IP_TYPE: &str = "net.IP";
const CIDR_TYPE: &str = "net.CIDR";

/// `apiservercel.IP`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct IpVal(IpAddr);

impl Opaque for IpVal {
    fn runtime_type_name(&self) -> &str {
        IP_TYPE
    }
}

/// `apiservercel.CIDR` (`netip.Prefix`: the address is kept unmasked).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CidrVal {
    addr: IpAddr,
    bits: u8,
}

impl Opaque for CidrVal {
    fn runtime_type_name(&self) -> &str {
        CIDR_TYPE
    }
}

fn bit_len(a: &IpAddr) -> u8 {
    match a {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    }
}

fn to_u128(a: &IpAddr) -> u128 {
    match a {
        IpAddr::V4(v) => u32::from(*v) as u128,
        IpAddr::V6(v) => u128::from(*v),
    }
}

fn is_4in6(a: &IpAddr) -> bool {
    matches!(a, IpAddr::V6(v) if v.to_ipv4_mapped().is_some())
}

/// `Prefix.Masked` / `Addr.Prefix`.
fn masked_addr(a: &IpAddr, bits: u8) -> IpAddr {
    let total = bit_len(a);
    let mask: u128 = if bits == 0 {
        0
    } else {
        let all = if total == 32 {
            u32::MAX as u128
        } else {
            u128::MAX
        };
        all << (total - bits) & all
    };
    let v = to_u128(a) & mask;
    match a {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::from(v as u32)),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::from(v)),
    }
}

/// `Prefix.Contains`.
fn prefix_contains(p: &CidrVal, ip: &IpAddr) -> bool {
    if bit_len(&p.addr) != bit_len(ip) {
        return false;
    }
    masked_addr(&p.addr, p.bits) == masked_addr(ip, p.bits)
}

/// `Prefix.Overlaps`.
fn prefix_overlaps(p: &CidrVal, o: &CidrVal) -> bool {
    if p == o {
        return true;
    }
    if bit_len(&p.addr) != bit_len(&o.addr) {
        return false;
    }
    let min_bits = p.bits.min(o.bits);
    if min_bits == 0 {
        return true;
    }
    masked_addr(&p.addr, min_bits) == masked_addr(&o.addr, min_bits)
}

// netip.Addr predicates (net/netip/netip.go). The 4in6 unmapping they begin
// with never applies: the library rejects IPv4-mapped IPv6 addresses.
fn is_unspecified(a: &IpAddr) -> bool {
    match a {
        IpAddr::V4(v) => v.is_unspecified(),
        IpAddr::V6(v) => v.is_unspecified(),
    }
}

fn is_loopback(a: &IpAddr) -> bool {
    match a {
        IpAddr::V4(v) => v.octets()[0] == 127,
        IpAddr::V6(v) => v.is_loopback(),
    }
}

fn is_link_local_multicast(a: &IpAddr) -> bool {
    match a {
        IpAddr::V4(v) => v.octets()[..3] == [224, 0, 0],
        IpAddr::V6(v) => v.segments()[0] & 0xff0f == 0xff02,
    }
}

fn is_link_local_unicast(a: &IpAddr) -> bool {
    match a {
        IpAddr::V4(v) => v.octets()[..2] == [169, 254],
        IpAddr::V6(v) => v.segments()[0] & 0xffc0 == 0xfe80,
    }
}

fn is_multicast(a: &IpAddr) -> bool {
    match a {
        IpAddr::V4(v) => v.octets()[0] & 0xf0 == 0xe0,
        IpAddr::V6(v) => v.octets()[0] == 0xff,
    }
}

fn is_global_unicast(a: &IpAddr) -> bool {
    if let IpAddr::V4(v) = a {
        if v.is_unspecified() || v.octets() == [255, 255, 255, 255] {
            return false;
        }
    }
    !is_unspecified(a) && !is_loopback(a) && !is_multicast(a) && !is_link_local_unicast(a)
}

// ---- netip.ParseAddr / ParsePrefix ----------------------------------------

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
fn netip_parse_addr(s: &str) -> Result<(IpAddr, String), String> {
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

/// `parseIPAddr` (`library/ip.go:320-336`).
fn parse_ip_addr(raw: &str) -> Result<IpAddr, String> {
    let (addr, zone) = netip_parse_addr(raw).map_err(|e| {
        format!("IP Address {raw:?} parse error during conversion from string: {e}")
    })?;
    if !zone.is_empty() {
        return Err(format!("IP address {raw:?} with zone value is not allowed"));
    }
    if is_4in6(&addr) {
        return Err(format!("IPv4-mapped IPv6 address {raw:?} is not allowed"));
    }
    Ok(addr)
}

/// `netip.ParsePrefix`.
fn netip_parse_prefix(s: &str) -> Result<CidrVal, String> {
    let perr = |msg: &str| format!("netip.ParsePrefix({s:?}): {msg}");
    let i = s.rfind('/').ok_or_else(|| perr("no '/'"))?;
    let (addr, zone) = netip_parse_addr(&s[..i]).map_err(|e| perr(&e))?;
    if matches!(addr, IpAddr::V6(_)) && !zone.is_empty() {
        return Err(perr("IPv6 zones cannot be present in a prefix"));
    }
    let bits_str = &s[i + 1..];
    let bad = || perr(&format!("bad bits after slash: {bits_str:?}"));
    if bits_str.len() > 1 && !(b'1'..=b'9').contains(&bits_str.as_bytes()[0]) {
        return Err(bad());
    }
    // strconv.Atoi: optional sign then digits; a sign is excluded above only
    // for multi-character input, so "+" / "-" alone fail here as well.
    let bits: i64 = bits_str.parse().map_err(|_| bad())?;
    let max = i64::from(bit_len(&addr));
    if bits < 0 || bits > max {
        return Err(perr("prefix length out of range"));
    }
    Ok(CidrVal {
        addr,
        bits: bits as u8,
    })
}

/// `parseCIDR` (`library/cidr.go`): the error already carries the prefix
/// "network address parse error during conversion from string: " once, from
/// the `parseCIDR` wrapper, and `stringToCIDR` adds it a second time.
fn parse_cidr(raw: &str) -> Result<CidrVal, String> {
    let net = netip_parse_prefix(raw)
        .map_err(|e| format!("network address parse error during conversion from string: {e}"))?;
    if is_4in6(&net.addr) {
        return Err(format!("IPv4-mapped IPv6 address {raw:?} is not allowed"));
    }
    Ok(net)
}

// ---- Value plumbing -----------------------------------------------------

type CelResult<'b, 'v> = Result<CowVal<'b, 'v>, ExecutionError>;

fn no_such_overload() -> ExecutionError {
    ExecutionError::function_error("kubernetes.net", "no such overload")
}

fn custom(msg: String) -> ExecutionError {
    ExecutionError::function_error("kubernetes.net", msg)
}

fn arg_value(v: &CowVal<'_, '_>) -> Result<Value, ExecutionError> {
    Value::try_from(v.as_ref())
}

fn string_arg(v: &CowVal<'_, '_>) -> Result<Arc<String>, ExecutionError> {
    match arg_value(v)? {
        Value::String(s) => Ok(s),
        _ => Err(no_such_overload()),
    }
}

fn ip_arg(v: &CowVal<'_, '_>) -> Result<IpVal, ExecutionError> {
    match arg_value(v)? {
        Value::Opaque(o) => o
            .downcast_ref::<IpVal>()
            .copied()
            .ok_or_else(no_such_overload),
        _ => Err(no_such_overload()),
    }
}

fn cidr_arg(v: &CowVal<'_, '_>) -> Result<CidrVal, ExecutionError> {
    match arg_value(v)? {
        Value::Opaque(o) => o
            .downcast_ref::<CidrVal>()
            .copied()
            .ok_or_else(no_such_overload),
        _ => Err(no_such_overload()),
    }
}

fn opaque_out<'b, 'v>(o: Arc<dyn Opaque>) -> CelResult<'b, 'v> {
    let b: Box<dyn Val> = Value::Opaque(o).try_into()?;
    Ok(CowVal::Owned(b))
}

fn bool_out<'b, 'v>(b: bool) -> CelResult<'b, 'v> {
    Ok(CowVal::owned(CelBool::from(b)))
}

fn take<'b, 'v, const N: usize>(
    args: Vec<CowVal<'b, 'v>>,
) -> Result<[CowVal<'b, 'v>; N], ExecutionError> {
    args.try_into()
        .map_err(|a: Vec<CowVal<'b, 'v>>| ExecutionError::invalid_argument_count(N, a.len()))
}

macro_rules! ip_predicate {
    ($name:ident, $f:ident) => {
        fn $name<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
            let [a] = take(args)?;
            bool_out($f(&ip_arg(&a)?.0))
        }
    };
}
ip_predicate!(ip_is_unspecified, is_unspecified);
ip_predicate!(ip_is_loopback, is_loopback);
ip_predicate!(ip_is_link_local_multicast, is_link_local_multicast);
ip_predicate!(ip_is_link_local_unicast, is_link_local_unicast);
ip_predicate!(ip_is_global_unicast, is_global_unicast);

// stringToIP
fn string_to_ip<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    let s = string_arg(&a)?;
    opaque_out(Arc::new(IpVal(parse_ip_addr(&s).map_err(custom)?)))
}

// ipToString
fn ip_to_string<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    Ok(CowVal::owned(CelString::from(ip_arg(&a)?.0.to_string())))
}

// family
fn family<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    let n = match ip_arg(&a)?.0 {
        IpAddr::V4(_) => 4,
        IpAddr::V6(_) => 6,
    };
    Ok(CowVal::owned(CelInt::from(n)))
}

// ipIsCanonical: `Addr.String()` is canonical, so compare with the input.
fn ip_is_canonical<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    let s = string_arg(&a)?;
    let addr = parse_ip_addr(&s).map_err(custom)?;
    bool_out(addr.to_string() == *s)
}

// isIP
fn is_ip<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    bool_out(parse_ip_addr(&string_arg(&a)?).is_ok())
}

// stringToCIDR
fn string_to_cidr<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    let s = string_arg(&a)?;
    let net = parse_cidr(&s).map_err(|e| {
        custom(format!(
            "network address parse error during conversion from string: {e}"
        ))
    })?;
    opaque_out(Arc::new(net))
}

fn cidr_string(c: &CidrVal) -> String {
    format!("{}/{}", c.addr, c.bits)
}

// cidrToString
fn cidr_to_string<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    Ok(CowVal::owned(CelString::from(cidr_string(&cidr_arg(&a)?))))
}

// cidrContainsIP / cidrContainsIPString (the string is converted with
// `stringToIP`, so a bad string is that conversion's error).
fn cidr_contains_ip<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [c, o] = take(args)?;
    let cidr = cidr_arg(&c)?;
    let ip = match arg_value(&o)? {
        Value::String(s) => parse_ip_addr(&s).map_err(custom)?,
        _ => ip_arg(&o)?.0,
    };
    bool_out(prefix_contains(&cidr, &ip))
}

// cidrContainsCIDR / cidrContainsCIDRString
fn cidr_contains_cidr<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [c, o] = take(args)?;
    let cidr = cidr_arg(&c)?;
    let other = match arg_value(&o)? {
        Value::String(s) => parse_cidr(&s).map_err(|e| {
            custom(format!(
                "network address parse error during conversion from string: {e}"
            ))
        })?,
        _ => cidr_arg(&o)?,
    };
    bool_out(prefix_overlaps(&cidr, &other) && cidr.bits <= other.bits)
}

// prefixLength
fn prefix_length<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    Ok(CowVal::owned(CelInt::from(i64::from(cidr_arg(&a)?.bits))))
}

// isCIDR
fn is_cidr<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    bool_out(parse_cidr(&string_arg(&a)?).is_ok())
}

// cidrToIP
fn cidr_to_ip<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    opaque_out(Arc::new(IpVal(cidr_arg(&a)?.addr)))
}

// masked
fn masked<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> CelResult<'b, 'v> {
    let [a] = take(args)?;
    let c = cidr_arg(&a)?;
    opaque_out(Arc::new(CidrVal {
        addr: masked_addr(&c.addr, c.bits),
        bits: c.bits,
    }))
}

/// Registers `kubernetes.net.ip` and `kubernetes.net.cidr` on the
/// evaluation [`Env`].
pub fn register(env: &mut Env) {
    // `Type` is not `Clone`: build it where it is needed.
    let ip_t = || Type::new_opaque_type(IP_TYPE);
    let cidr_t = || Type::new_opaque_type(CIDR_TYPE);
    let _ = env.add_type(ip_t());
    let _ = env.add_type(cidr_t());
    macro_rules! decl {
        (global $name:literal, $id:literal, [$($arg:expr),*], $f:expr) => {
            env.add_overload($name, $id, vec![$($arg),*], $f)
                .unwrap_or_else(|e| panic!("cannot declare CEL function {}: {e}", $name))
        };
        (member $name:literal, $id:literal, $target:expr, [$($arg:expr),*], $f:expr) => {
            env.add_member_overload($name, $id, $target, vec![$($arg),*], $f)
                .unwrap_or_else(|e| panic!("cannot declare CEL function {}: {e}", $name))
        };
    }
    // ipLibraryDecls (ip.go:146-188)
    decl!(global "ip", "string_to_ip", [STRING_TYPE], string_to_ip);
    decl!(member "family", "ip_family", ip_t(), [], family);
    decl!(global "ip.isCanonical", "ip_is_canonical", [STRING_TYPE], ip_is_canonical);
    decl!(member "isUnspecified", "ip_is_unspecified", ip_t(), [], ip_is_unspecified);
    decl!(member "isLoopback", "ip_is_loopback", ip_t(), [], ip_is_loopback);
    decl!(member "isLinkLocalMulticast", "ip_is_link_local_multicast", ip_t(), [], ip_is_link_local_multicast);
    decl!(member "isLinkLocalUnicast", "ip_is_link_local_unicast", ip_t(), [], ip_is_link_local_unicast);
    decl!(member "isGlobalUnicast", "ip_is_global_unicast", ip_t(), [], ip_is_global_unicast);
    decl!(global "isIP", "is_ip", [STRING_TYPE], is_ip);
    decl!(global "string", "ip_to_string", [ip_t()], ip_to_string);
    // cidrLibraryDecls (cidr.go:130-176)
    decl!(global "cidr", "string_to_cidr", [STRING_TYPE], string_to_cidr);
    decl!(member "containsIP", "cidr_contains_ip_string", cidr_t(), [STRING_TYPE], cidr_contains_ip);
    decl!(member "containsIP", "cidr_contains_ip_ip", cidr_t(), [ip_t()], cidr_contains_ip);
    decl!(member "containsCIDR", "cidr_contains_cidr_string", cidr_t(), [STRING_TYPE], cidr_contains_cidr);
    decl!(member "containsCIDR", "cidr_contains_cidr", cidr_t(), [cidr_t()], cidr_contains_cidr);
    decl!(member "ip", "cidr_ip", cidr_t(), [], cidr_to_ip);
    decl!(member "prefixLength", "cidr_prefix_length", cidr_t(), [], prefix_length);
    decl!(member "masked", "cidr_masked", cidr_t(), [], masked);
    decl!(global "isCIDR", "is_cidr", [STRING_TYPE], is_cidr);
    decl!(global "string", "cidr_to_string", [cidr_t()], cidr_to_string);
}
