//! Go's `x509.ParseCertificateRequest` (go1.26, the toolchain of kubernetes
//! release-1.35), with the errors it reports: the `encoding/asn1` decoding of
//! `certificateRequest`, `parsePublicKey`, the subject
//! (`pkix.Name.FillFromRDNSequence`), `parseCSRExtensions` and
//! `parseSANExtension`.
//!
//! The signature is not verified, as upstream does not verify it here.

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::go_url::{go_parse, GoUrl};

/// The string fields of `pkix.Name`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Name {
    pub common_name: String,
    pub serial_number: String,
    pub country: Vec<String>,
    pub organization: Vec<String>,
    pub organizational_unit: Vec<String>,
    pub locality: Vec<String>,
    pub province: Vec<String>,
    pub street_address: Vec<String>,
    pub postal_code: Vec<String>,
}

/// The names of the requested subject alternative name extension.
#[derive(Debug, Default)]
pub struct SubjectAltNames {
    pub dns_names: Vec<String>,
    pub email_addresses: Vec<String>,
    pub ip_addresses: Vec<IpAddr>,
    pub uris: Vec<GoUrl>,
}

/// The parts of `x509.CertificateRequest` that are read here.
#[derive(Debug)]
pub struct CertificateRequest {
    pub subject: Name,
    pub names: SubjectAltNames,
}

const UNIVERSAL: u8 = 0;
const CONTEXT: u8 = 2;
const BOOLEAN: u32 = 1;
const INTEGER: u32 = 2;
const BIT_STRING: u32 = 3;
const OCTET_STRING: u32 = 4;
const OID: u32 = 6;
const UTF8_STRING: u32 = 12;
const SEQUENCE: u32 = 16;
const SET: u32 = 17;
const NUMERIC_STRING: u32 = 18;
const PRINTABLE_STRING: u32 = 19;
const T61_STRING: u32 = 20;
const IA5_STRING: u32 = 22;
const BMP_STRING: u32 = 30;

// Contents octets of the object identifiers.
const OID_RSA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
const OID_DSA: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x38, 0x04, 0x01];
const OID_ECDSA: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
const OID_ED25519: &[u8] = &[0x2b, 0x65, 0x70];
const OID_P224: &[u8] = &[0x2b, 0x81, 0x04, 0x00, 0x21];
const OID_P256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
const OID_P384: &[u8] = &[0x2b, 0x81, 0x04, 0x00, 0x22];
const OID_P521: &[u8] = &[0x2b, 0x81, 0x04, 0x00, 0x23];
const OID_EXTENSION_REQUEST: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x09, 0x0e];
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1d, 0x11];

fn syntax(message: &str) -> String {
    format!("asn1: syntax error: {message}")
}

fn structure(message: &str) -> String {
    format!("asn1: structure error: {message}")
}

/// One DER element.
#[derive(Clone, Copy)]
struct Element<'a> {
    class: u8,
    compound: bool,
    tag: u32,
    body: &'a [u8],
    full: &'a [u8],
}

fn byte(data: &[u8], offset: &mut usize) -> Result<u8, String> {
    let b = *data
        .get(*offset)
        .ok_or_else(|| syntax("truncated tag or length"))?;
    *offset += 1;
    Ok(b)
}

/// `parseBase128Int` for a high tag number.
fn high_tag(data: &[u8], offset: &mut usize) -> Result<u32, String> {
    let mut value: u64 = 0;
    for shifted in 0.. {
        let Some(&b) = data.get(*offset) else {
            break;
        };
        if shifted == 5 {
            return Err(structure("base 128 integer too large"));
        }
        if shifted == 0 && b == 0x80 {
            return Err(syntax("integer is not minimally encoded"));
        }
        value = (value << 7) | u64::from(b & 0x7f);
        *offset += 1;
        if b & 0x80 == 0 {
            return u32::try_from(value)
                .ok()
                .filter(|v| *v <= i32::MAX as u32)
                .ok_or_else(|| structure("base 128 integer too large"));
        }
    }
    Err(syntax("truncated base 128 integer"))
}

/// `parseTagAndLength` and the length check of `parseField`.
fn element<'a>(data: &mut &'a [u8]) -> Result<Element<'a>, String> {
    let input: &'a [u8] = data;
    if input.is_empty() {
        return Err(syntax("sequence truncated"));
    }
    let mut offset = 0;
    let first = byte(input, &mut offset)?;
    let mut tag = u32::from(first & 0x1f);
    if tag == 0x1f {
        tag = high_tag(input, &mut offset)?;
        if tag < 0x1f {
            return Err(syntax("non-minimal tag"));
        }
    }
    let lead = byte(input, &mut offset)?;
    let mut length = usize::from(lead & 0x7f);
    if lead & 0x80 != 0 {
        let count = length;
        if count == 0 {
            return Err(syntax("indefinite length found (not DER)"));
        }
        length = 0;
        for _ in 0..count {
            let b = byte(input, &mut offset)?;
            if length >= 1 << 23 {
                return Err(structure("length too large"));
            }
            length = (length << 8) | usize::from(b);
            if length == 0 {
                return Err(structure("superfluous leading zeros in length"));
            }
        }
        if length < 0x80 {
            return Err(structure("non-minimal length"));
        }
    }
    if length > input.len() - offset {
        return Err(syntax("data truncated"));
    }
    let end = offset + length;
    *data = &input[end..];
    Ok(Element {
        class: first >> 6,
        compound: first & 0x20 != 0,
        tag,
        body: &input[offset..end],
        full: &input[..end],
    })
}

/// The next element, which must have this class, tag and form.
fn expect<'a>(
    data: &mut &'a [u8],
    class: u8,
    tag: u32,
    compound: bool,
) -> Result<&'a [u8], String> {
    let e = element(data)?;
    if (e.class, e.tag, e.compound) != (class, tag, compound) {
        return Err(structure("tags don't match"));
    }
    Ok(e.body)
}

fn sequence<'a>(data: &mut &'a [u8]) -> Result<&'a [u8], String> {
    expect(data, UNIVERSAL, SEQUENCE, true)
}

/// The elements of a `SEQUENCE OF` or `SET OF` a structured type
/// (`parseSequenceOf`).
fn elements_of(mut data: &[u8], tag: u32) -> Result<Vec<&[u8]>, String> {
    let mut all = Vec::new();
    while !data.is_empty() {
        let e = element(&mut data)?;
        if (e.class, e.tag, e.compound) != (UNIVERSAL, tag, true) {
            return Err(structure("sequence tag mismatch"));
        }
        all.push(e.body);
    }
    Ok(all)
}

/// `parseObjectIdentifier`: the checked contents octets.
fn object_identifier<'a>(data: &mut &'a [u8]) -> Result<&'a [u8], String> {
    let body = expect(data, UNIVERSAL, OID, false)?;
    if body.is_empty() {
        return Err(syntax("zero length OBJECT IDENTIFIER"));
    }
    let mut start = true;
    for &b in body {
        if start && b == 0x80 {
            return Err(syntax("integer is not minimally encoded"));
        }
        start = b & 0x80 == 0;
    }
    if !start {
        return Err(syntax("truncated base 128 integer"));
    }
    Ok(body)
}

fn minimal_integer(body: &[u8]) -> bool {
    match body {
        [] => false,
        [a, b, ..] => !(*a == 0 && b & 0x80 == 0 || *a == 0xff && b & 0x80 != 0),
        _ => true,
    }
}

/// `parseBitString`: the unused bit count and the bytes.
fn bit_string<'a>(data: &mut &'a [u8]) -> Result<(u8, &'a [u8]), String> {
    let body = expect(data, UNIVERSAL, BIT_STRING, false)?;
    let Some((&padding, bytes)) = body.split_first() else {
        return Err(syntax("zero length BIT STRING"));
    };
    let unused_set = bytes
        .last()
        .is_some_and(|l| padding <= 7 && u16::from(*l) & ((1u16 << padding) - 1) != 0);
    if padding > 7 || (bytes.is_empty() && padding > 0) || unused_set {
        return Err(syntax("invalid padding bits in BIT STRING"));
    }
    Ok((padding, bytes))
}

/// `BitString.RightAlign`.
fn right_align(padding: u8, bytes: &[u8]) -> Vec<u8> {
    if padding == 0 || bytes.is_empty() {
        return bytes.to_vec();
    }
    let mut out = Vec::with_capacity(bytes.len());
    out.push(bytes[0] >> padding);
    for pair in bytes.windows(2) {
        out.push((pair[0] << (8 - padding)) | (pair[1] >> padding));
    }
    out
}

/// `pkix.AlgorithmIdentifier`: the algorithm and the raw parameters.
fn algorithm_identifier<'a>(data: &mut &'a [u8]) -> Result<(&'a [u8], &'a [u8]), String> {
    let mut body = sequence(data)?;
    let algorithm = object_identifier(&mut body)?;
    let parameters = if body.is_empty() {
        body
    } else {
        element(&mut body)?.full
    };
    Ok((algorithm, parameters))
}

/// `cryptobyte.String.ReadAnyASN1`: the identifier octet and the contents.
fn read_any<'a>(data: &mut &'a [u8]) -> Option<(u8, &'a [u8])> {
    let input: &'a [u8] = data;
    let (&tag, &lead) = (input.first()?, input.get(1)?);
    if tag & 0x1f == 0x1f {
        return None;
    }
    let (header, length) = if lead & 0x80 == 0 {
        (2, usize::from(lead))
    } else {
        let count = usize::from(lead & 0x7f);
        if count == 0 || count > 4 || input.len() < 2 + count {
            return None;
        }
        let length = input[2..2 + count]
            .iter()
            .fold(0u32, |n, b| (n << 8) | u32::from(*b));
        if length < 128 || length >> ((count - 1) * 8) == 0 {
            return None;
        }
        (2 + count, usize::try_from(length).ok()?)
    };
    let end = header.checked_add(length)?;
    let body = input.get(header..end)?;
    *data = &input[end..];
    Some((tag, body))
}

fn read_tagged<'a>(data: &mut &'a [u8], tag: u8) -> Option<&'a [u8]> {
    let (found, body) = read_any(data)?;
    (found == tag).then_some(body)
}

/// `ReadASN1Integer`: the minimally encoded contents of an INTEGER.
fn read_integer<'a>(data: &mut &'a [u8]) -> Option<&'a [u8]> {
    read_tagged(data, 0x02).filter(|b| minimal_integer(b))
}

fn positive(integer: &[u8]) -> bool {
    integer.first().is_some_and(|b| b & 0x80 == 0) && integer.iter().any(|b| *b != 0)
}

/// The check of `ecdsa.ParseUncompressedPublicKey`.
fn check_point(curve: &[u8], point: &[u8]) -> Result<(), String> {
    let (name, field, on_curve) = if curve == OID_P224 {
        ("P224", 28, p224::PublicKey::from_sec1_bytes(point).is_ok())
    } else if curve == OID_P256 {
        ("P256", 32, p256::PublicKey::from_sec1_bytes(point).is_ok())
    } else if curve == OID_P384 {
        ("P384", 48, p384::PublicKey::from_sec1_bytes(point).is_ok())
    } else if curve == OID_P521 {
        ("P521", 66, p521::PublicKey::from_sec1_bytes(point).is_ok())
    } else {
        return Err("x509: unsupported elliptic curve".to_string());
    };
    if point.first() != Some(&4) {
        return Err("ecdsa: invalid uncompressed public key".to_string());
    }
    if point.len() != 1 + 2 * field {
        return Err(format!("invalid {name} point encoding"));
    }
    if !on_curve {
        return Err(format!("{name} point not on curve"));
    }
    Ok(())
}

/// `parsePublicKey`, for the algorithms `getPublicKeyAlgorithmFromOID` knows;
/// a key of any other algorithm is not parsed.
fn check_public_key(algorithm: &[u8], parameters: &[u8], key: &[u8]) -> Result<(), String> {
    let fail = |m: &str| Err(format!("x509: {m}"));
    let mut parameters_der = parameters;
    let mut der = key;
    if algorithm == OID_RSA {
        if parameters != [0x05, 0x00] {
            return fail("RSA key missing NULL parameters");
        }
        let Some(mut fields) = read_tagged(&mut der, 0x30) else {
            return fail("invalid RSA public key");
        };
        let Some(modulus) = read_integer(&mut fields) else {
            return fail("invalid RSA modulus");
        };
        // The exponent is read into an `int`.
        let Some(exponent) = read_integer(&mut fields).filter(|e| e.len() <= 8) else {
            return fail("invalid RSA public exponent");
        };
        if !positive(modulus) {
            return fail("RSA modulus is not a positive number");
        }
        if !positive(exponent) {
            return fail("RSA public exponent is not a positive number");
        }
    } else if algorithm == OID_ECDSA {
        let Some(curve) = read_tagged(&mut parameters_der, 0x06) else {
            return fail("invalid ECDSA parameters");
        };
        check_point(curve, key)?;
    } else if algorithm == OID_ED25519 {
        if !parameters.is_empty() {
            return fail("Ed25519 key encoded with illegal parameters");
        }
        if key.len() != 32 {
            return fail("wrong Ed25519 public key size");
        }
    } else if algorithm == OID_DSA {
        let Some(y) = read_integer(&mut der) else {
            return fail("invalid DSA public key");
        };
        let values = read_tagged(&mut parameters_der, 0x30).and_then(|mut p| {
            Some([
                read_integer(&mut p)?,
                read_integer(&mut p)?,
                read_integer(&mut p)?,
            ])
        });
        let Some(values) = values else {
            return fail("invalid DSA parameters");
        };
        if !positive(y) || !values.iter().all(|v| positive(v)) {
            return fail("zero or negative DSA parameter");
        }
    }
    Ok(())
}

/// The string an `any` attribute value decodes to; `None` for another type,
/// which `FillFromRDNSequence` skips.
fn any_string(e: &Element<'_>) -> Result<Option<String>, String> {
    if e.compound || e.class != UNIVERSAL {
        return Ok(None);
    }
    let ascii = |ok: fn(u8) -> bool, message: &str| {
        if e.body.iter().all(|&b| ok(b)) {
            Ok(Some(
                e.body.iter().map(|&b| char::from(b)).collect::<String>(),
            ))
        } else {
            Err(syntax(message))
        }
    };
    match e.tag {
        PRINTABLE_STRING => ascii(
            |b| b.is_ascii_alphanumeric() || b" '()+,-./:=?*&".contains(&b),
            "PrintableString contains invalid character",
        ),
        NUMERIC_STRING => ascii(
            |b| b.is_ascii_digit() || b == b' ',
            "NumericString contains invalid character",
        ),
        IA5_STRING => ascii(|b| b.is_ascii(), "IA5String contains invalid character"),
        // Read as Latin-1.
        T61_STRING => Ok(Some(e.body.iter().map(|&b| char::from(b)).collect())),
        UTF8_STRING => std::str::from_utf8(e.body)
            .map(|s| Some(s.to_string()))
            .map_err(|_| "asn1: invalid UTF-8 string".to_string()),
        BMP_STRING => bmp_string(e.body).map(Some),
        _ => Ok(None),
    }
}

/// `parseBMPString`.
fn bmp_string(mut body: &[u8]) -> Result<String, String> {
    let invalid = || "invalid BMPString".to_string();
    if !body.len().is_multiple_of(2) {
        return Err(invalid());
    }
    body = body.strip_suffix(&[0, 0]).unwrap_or(body);
    let mut units = Vec::with_capacity(body.len() / 2);
    for &pair in body.as_chunks::<2>().0 {
        let point = u16::from_be_bytes(pair);
        if matches!(point, 0xfffe | 0xffff | 0xfdd0..=0xfdef | 0xd800..=0xdfff) {
            return Err(invalid());
        }
        units.push(point);
    }
    Ok(String::from_utf16_lossy(&units))
}

/// Decoding the `pkix.RDNSequence` and `FillFromRDNSequence`.
fn subject_name(mut full: &[u8]) -> Result<Name, String> {
    let mut name = Name::default();
    for rdn in elements_of(sequence(&mut full)?, SET)? {
        for mut attribute in elements_of(rdn, SEQUENCE)? {
            let kind = object_identifier(&mut attribute)?;
            let Some(value) = any_string(&element(&mut attribute)?)? else {
                continue;
            };
            // id-at, 2.5.4.x.
            match kind {
                [0x55, 0x04, 3] => name.common_name = value,
                [0x55, 0x04, 5] => name.serial_number = value,
                [0x55, 0x04, 6] => name.country.push(value),
                [0x55, 0x04, 7] => name.locality.push(value),
                [0x55, 0x04, 8] => name.province.push(value),
                [0x55, 0x04, 9] => name.street_address.push(value),
                [0x55, 0x04, 10] => name.organization.push(value),
                [0x55, 0x04, 11] => name.organizational_unit.push(value),
                [0x55, 0x04, 17] => name.postal_code.push(value),
                _ => {}
            }
        }
    }
    Ok(name)
}

/// One `pkcs10Attribute`; `None` when it does not parse, and is ignored.
///
/// Elements after the values inside the SEQUENCE are allowed, as
/// `encoding/asn1` allows them ("We allow extra bytes at the end of the
/// SEQUENCE", asn1.go, `parseField`). The `len(rest) != 0` of
/// `parseCSRExtensions` counts only bytes after the SEQUENCE.
fn attribute(mut full: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut body = sequence(&mut full).ok()?;
    let id = object_identifier(&mut body).ok()?;
    let mut values = expect(&mut body, UNIVERSAL, SET, true).ok()?;
    let first = element(&mut values).ok()?;
    while !values.is_empty() {
        element(&mut values).ok()?;
    }
    Some((id, first.full))
}

/// A `pkix.Extension`: the id and the value.
fn extension(mut body: &[u8]) -> Result<(&[u8], &[u8]), String> {
    let id = object_identifier(&mut body)?;
    let mut value = element(&mut body)?;
    // `Critical` is optional.
    if (value.class, value.tag, value.compound) == (UNIVERSAL, BOOLEAN, false) {
        if !matches!(value.body, [0] | [0xff]) {
            return Err(syntax("invalid boolean"));
        }
        value = element(&mut body)?;
    }
    if (value.class, value.tag, value.compound) != (UNIVERSAL, OCTET_STRING, false) {
        return Err(structure("tags don't match"));
    }
    Ok((id, value.body))
}

/// An extension's id and value.
type Extension<'a> = (&'a [u8], &'a [u8]);

/// `parseCSRExtensions`.
fn requested_extensions<'a>(attributes: &[&'a [u8]]) -> Result<Vec<Extension<'a>>, String> {
    let mut all = Vec::new();
    let mut seen = BTreeSet::new();
    for &raw in attributes {
        let Some((id, mut value)) = attribute(raw) else {
            continue;
        };
        if id != OID_EXTENSION_REQUEST {
            continue;
        }
        let extensions = elements_of(sequence(&mut value)?, SEQUENCE)?
            .into_iter()
            .map(extension)
            .collect::<Result<Vec<_>, _>>()?;
        for (id, _) in &extensions {
            if !seen.insert(*id) {
                return Err(
                    "x509: certificate request contains duplicate requested extensions".to_string(),
                );
            }
        }
        all.extend(extensions);
    }
    Ok(all)
}

/// `domainNameValid(s, false)`.
fn domain_name_valid(host: &[u8]) -> bool {
    host.is_empty()
        || host
            .split(|&b| b == b'.')
            .all(|label| !label.is_empty() && label.iter().all(|b| (33..=126).contains(b)))
}

/// `forEachSAN` and `parseSANExtension`.
fn subject_alt_names(mut der: &[u8]) -> Result<SubjectAltNames, String> {
    let mut names = SubjectAltNames::default();
    let Some(mut all) = read_tagged(&mut der, 0x30) else {
        return Err("x509: invalid subject alternative names".to_string());
    };
    let ia5 = |data: &[u8], kind: &str| {
        if data.is_ascii() {
            Ok(String::from_utf8_lossy(data).into_owned())
        } else {
            Err(format!("x509: SAN {kind} is malformed"))
        }
    };
    while !all.is_empty() {
        let Some((tag, data)) = read_any(&mut all) else {
            return Err("x509: invalid subject alternative name".to_string());
        };
        // The context-specific tag number of `GeneralName`.
        match tag ^ 0x80 {
            1 => names.email_addresses.push(ia5(data, "rfc822Name")?),
            2 => names.dns_names.push(ia5(data, "dNSName")?),
            6 => {
                let uri = ia5(data, "uniformResourceIdentifier")?;
                let parsed =
                    go_parse(&uri).map_err(|e| format!("x509: cannot parse URI {uri:?}: {e}"))?;
                if !domain_name_valid(&parsed.host) {
                    return Err(format!("x509: cannot parse URI {uri:?}: invalid domain"));
                }
                names.uris.push(parsed);
            }
            7 => {
                let ip = if let Ok(v4) = <[u8; 4]>::try_from(data) {
                    IpAddr::V4(Ipv4Addr::from(v4))
                } else if let Ok(v6) = <[u8; 16]>::try_from(data) {
                    IpAddr::V6(Ipv6Addr::from(v6))
                } else {
                    return Err(format!(
                        "x509: cannot parse IP address of length {}",
                        data.len()
                    ));
                };
                names.ip_addresses.push(ip);
            }
            _ => {}
        }
    }
    Ok(names)
}

/// `x509.ParseCertificateRequest`.
pub fn parse_certificate_request(mut der: &[u8]) -> Result<CertificateRequest, String> {
    let mut outer = sequence(&mut der)?;
    let mut tbs = sequence(&mut outer)?;
    let version = expect(&mut tbs, UNIVERSAL, INTEGER, false)?;
    if version.is_empty() {
        return Err(structure("empty integer"));
    }
    if !minimal_integer(version) {
        return Err(structure("integer not minimally-encoded"));
    }
    if version.len() > 8 {
        return Err(structure("integer too large"));
    }
    let subject = element(&mut tbs)?.full;
    let mut public_key_info = sequence(&mut tbs)?;
    let (algorithm, parameters) = algorithm_identifier(&mut public_key_info)?;
    let (padding, key) = bit_string(&mut public_key_info)?;
    let mut raw_attributes = expect(&mut tbs, CONTEXT, 0, true)?;
    let mut attributes = Vec::new();
    while !raw_attributes.is_empty() {
        attributes.push(element(&mut raw_attributes)?.full);
    }
    algorithm_identifier(&mut outer)?;
    bit_string(&mut outer)?;
    if !der.is_empty() {
        return Err(syntax("trailing data"));
    }

    check_public_key(algorithm, parameters, &right_align(padding, key))?;
    let subject = subject_name(subject)?;
    let mut names = SubjectAltNames::default();
    for (id, value) in requested_extensions(&attributes)? {
        if id == OID_SUBJECT_ALT_NAME {
            names = subject_alt_names(value)?;
        }
    }
    Ok(CertificateRequest { subject, names })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `GeneralNames` with one URI.
    fn uri_san(uri: &str) -> Vec<u8> {
        let mut der = vec![0x30, uri.len() as u8 + 2, 0x86, uri.len() as u8];
        der.extend_from_slice(uri.as_bytes());
        der
    }

    #[test]
    fn a_uri_san_is_parsed_as_net_url_does() {
        for uri in ["spiffe://cluster.local/ns/a", "urn:a..b", "https://u@h:1/x"] {
            let names = subject_alt_names(&uri_san(uri)).unwrap();
            assert_eq!(names.uris[0].to_go_string(), uri);
        }
        // `URL.String` re-escapes and lowercases the scheme.
        let names = subject_alt_names(&uri_san("HTTP://h/a b")).unwrap();
        assert_eq!(names.uris[0].to_go_string(), "http://h/a%20b");
    }

    #[test]
    fn a_uri_san_net_url_rejects_is_an_error() {
        for uri in [
            "https://example.com/%zz",
            "https://example.com/#%z",
            "https://h:x/",
            "https://[foo]/",
            "https://[1.2.3.4]/",
            "https://a[::1]/",
            ":no-scheme",
            "https://a..b/",
            "https://a./",
        ] {
            let err = subject_alt_names(&uri_san(uri)).unwrap_err();
            assert!(err.starts_with("x509: cannot parse URI "), "{uri}: {err}");
        }
    }

    /// `asn1.Unmarshal` returns no error and no rest for a
    /// `pkcs10Attribute` with a further element, so its extensions count.
    #[test]
    fn an_attribute_with_a_further_element_is_read() {
        let raw: &[u8] = &[
            0x30, 0x1c, // the attribute
            0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x09, 0x0e, // id
            0x31, 0x0c, 0x30, 0x0a, // values: one Extensions
            0x30, 0x08, 0x06, 0x03, 0x55, 0x1d, 0x11, 0x04, 0x01, 0x00, // extension
            0x02, 0x01, 0x02, // the further element
        ];
        assert_eq!(
            requested_extensions(&[raw]).unwrap(),
            [(OID_SUBJECT_ALT_NAME, &[0u8][..])]
        );
    }

    /// Both attributes of a multi-valued RDN count, and a BMPString decodes.
    #[test]
    fn subject_attributes() {
        // An odd-length BMPString.
        let short = [
            0x30, 0x0c, 0x31, 0x0a, 0x30, 0x08, 0x06, 0x03, 0x55, 0x04, 0x0a, 0x1e, 0x01, 0x00,
        ];
        assert_eq!(subject_name(&short).unwrap_err(), "invalid BMPString");

        let two = [
            0x30, 0x16, 0x31, 0x14, 0x30, 0x08, 0x06, 0x03, 0x55, 0x04, 0x0a, 0x13, 0x01, b'a',
            0x30, 0x08, 0x06, 0x03, 0x55, 0x04, 0x0a, 0x0c, 0x01, b'b',
        ];
        assert_eq!(subject_name(&two).unwrap().organization, ["a", "b"]);
    }
}
