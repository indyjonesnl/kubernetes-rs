//! Whether a document decodes as `jose.JSONWebKeySet`, the check the JWKS
//! fetch metrics make (oidc.go:538, `gopkg.in/go-jose/go-jose.v2/jwk.go`).
//! One undecodable key fails the whole set.

use aws_lc_rs::{digest, signature};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use num_bigint::BigUint;
use serde::Deserialize;
use serde_json::{Map, Value};
use x509_parser::prelude::{FromDer, X509Certificate};
use x509_parser::public_key::PublicKey;

#[derive(Deserialize)]
struct KeySet {
    keys: Option<Vec<Option<RawKey>>>,
}

/// `rawJSONWebKey`. A `null` member leaves the field unset.
#[derive(Deserialize, Default)]
struct RawKey {
    #[serde(rename = "use")]
    _use: Option<String>,
    kty: Option<String>,
    #[serde(rename = "kid")]
    _kid: Option<String>,
    crv: Option<String>,
    #[serde(rename = "alg")]
    _alg: Option<String>,
    k: Option<String>,
    x: Option<String>,
    y: Option<String>,
    n: Option<String>,
    e: Option<String>,
    d: Option<String>,
    p: Option<String>,
    q: Option<String>,
    dp: Option<String>,
    dq: Option<String>,
    qi: Option<String>,
    x5c: Option<Vec<String>>,
    /// A `*url.URL`, which has no string form for `encoding/json`: only an
    /// object decodes.
    #[serde(rename = "x5u")]
    _x5u: Option<Map<String, Value>>,
    x5t: Option<String>,
    #[serde(rename = "x5t#S256")]
    x5t_s256: Option<String>,
}

/// `byteBuffer`: unpadded base64url; an empty string is an empty buffer.
fn buffer(value: &Option<String>) -> Result<Option<Vec<u8>>, ()> {
    value
        .as_deref()
        .map(|v| URL_SAFE_NO_PAD.decode(v).map_err(drop))
        .transpose()
}

struct Buffers {
    k: Option<Vec<u8>>,
    x: Option<Vec<u8>>,
    y: Option<Vec<u8>>,
    n: Option<Vec<u8>>,
    e: Option<Vec<u8>>,
    d: Option<Vec<u8>>,
    p: Option<Vec<u8>>,
    q: Option<Vec<u8>>,
    dp: Option<Vec<u8>>,
    dq: Option<Vec<u8>>,
    qi: Option<Vec<u8>>,
}

/// The public half of a decoded key, to match against an `x5c` leaf.
enum Public {
    Symmetric,
    Rsa(Vec<u8>, Vec<u8>),
    Point(Vec<u8>),
}

fn trimmed(bytes: &[u8]) -> Vec<u8> {
    bytes.iter().copied().skip_while(|b| *b == 0).collect()
}

/// `rsaPrivateKey`'s `rv.Validate()`: Go's `checkPrivateKey` and
/// `checkPublicKey` (crypto/internal/fips140/rsa) for two primes, with the CRT
/// values of the key when it has all three, else derived from `d`.
fn validate_rsa(n: &[u8], e: &[u8], d: &[u8], b: &Buffers) -> Result<(), ()> {
    let (Some(p), Some(q)) = (&b.p, &b.q) else {
        return Err(());
    };
    let int = |bytes: &[u8]| BigUint::from_bytes_be(bytes);
    let (n, e, d, p, q) = (int(n), int(e), int(d), int(p), int(q));
    let one = BigUint::from(1u8);
    let two = BigUint::from(2u8);
    let odd = |v: &BigUint| v.bit(0) && *v > one;
    let public_ok = odd(&n) && odd(&e) && e.bits() <= 31;
    if !public_ok || !odd(&p) || !odd(&q) || p == q || d >= n || &p * &q != n {
        return Err(());
    }
    let (p1, q1) = (&p - &one, &q - &one);
    let (dp, dq, qi) = match (&b.dp, &b.dq, &b.qi) {
        (Some(dp), Some(dq), Some(qi)) => (int(dp), int(dq), int(qi)),
        _ => (&d % &p1, &d % &q1, (&q % &p).modpow(&(&p - &two), &p)),
    };
    let exponents_ok = dp < p1 && dq < q1 && (&e * &dp) % &p1 == one && (&e * &dq) % &q1 == one;
    if !exponents_ok || qi >= p || (&qi * &q) % &p != one {
        return Err(());
    }
    // Fermat factorization of close primes
    let difference = if p > q { &p - &q } else { &q - &p };
    if difference.bits() as i64 <= n.bits() as i64 / 2 - 100 {
        return Err(());
    }
    // small private exponents are recoverable
    if d.bits() <= n.bits() / 2 {
        return Err(());
    }
    Ok(())
}

/// `ecPublicKey` / `ecPrivateKey`.
fn ec_key(crv: &str, b: &Buffers) -> Result<Public, ()> {
    let (algorithm, size): (&'static dyn signature::VerificationAlgorithm, usize) = match crv {
        "P-256" => (&signature::ECDSA_P256_SHA256_FIXED, 32),
        "P-384" => (&signature::ECDSA_P384_SHA384_FIXED, 48),
        "P-521" => (&signature::ECDSA_P521_SHA512_FIXED, 66),
        _ => return Err(()),
    };
    let (Some(x), Some(y)) = (&b.x, &b.y) else {
        return Err(());
    };
    if x.len() != size || y.len() != size || b.d.as_ref().is_some_and(|d| d.len() != size) {
        return Err(());
    }
    let point = [&[4u8][..], x, y].concat();
    // refuses a point that is not on the curve
    signature::ParsedPublicKey::new(algorithm, &point).map_err(drop)?;
    Ok(Public::Point(point))
}

fn key_of(raw: &RawKey, b: &Buffers) -> Result<Public, ()> {
    let crv = raw.crv.as_deref().unwrap_or("");
    match raw.kty.as_deref().unwrap_or("") {
        "EC" => ec_key(crv, b),
        "RSA" => {
            let (Some(n), Some(e)) = (&b.n, &b.e) else {
                return Err(());
            };
            if let Some(d) = &b.d {
                validate_rsa(n, e, d, b)?;
            }
            Ok(Public::Rsa(trimmed(n), trimmed(e)))
        }
        "oct" => b.k.is_some().then_some(Public::Symmetric).ok_or(()),
        "OKP" if crv == "Ed25519" && b.x.is_some() => {
            let mut x = b.x.clone().unwrap_or_default();
            x.resize(32, 0);
            Ok(Public::Point(x))
        }
        _ => Err(()),
    }
}

/// The leaf of `x5c` must hold the key, and match the thumbprints.
fn matches_leaf(leaf: &[u8], public: &Public) -> Result<(), ()> {
    let (_, cert) = X509Certificate::from_der(leaf).map_err(drop)?;
    let matches = match (cert.public_key().parsed().map_err(drop)?, public) {
        (PublicKey::RSA(rsa), Public::Rsa(n, e)) => {
            trimmed(rsa.modulus) == *n && trimmed(rsa.exponent) == *e
        }
        (PublicKey::EC(_), Public::Point(point))
        | (PublicKey::Unknown(_), Public::Point(point)) => {
            cert.public_key().subject_public_key.data.as_ref() == point.as_slice()
        }
        _ => false,
    };
    matches.then_some(()).ok_or(())
}

/// A thumbprint, raw or as hex, of `size` bytes or absent.
fn thumbprint(value: &Option<String>, size: usize) -> Result<Vec<u8>, ()> {
    let mut bytes = URL_SAFE_NO_PAD
        .decode(value.as_deref().unwrap_or(""))
        .map_err(drop)?;
    if bytes.len() == 2 * size {
        bytes = bytes
            .chunks(2)
            .map(|pair| {
                let pair = std::str::from_utf8(pair).map_err(drop)?;
                u8::from_str_radix(pair, 16).map_err(drop)
            })
            .collect::<Result<_, _>>()?;
    }
    (bytes.is_empty() || bytes.len() == size)
        .then_some(bytes)
        .ok_or(())
}

/// `JSONWebKey.UnmarshalJSON`.
fn check_key(raw: &RawKey) -> Result<(), ()> {
    let buffers = Buffers {
        k: buffer(&raw.k)?,
        x: buffer(&raw.x)?,
        y: buffer(&raw.y)?,
        n: buffer(&raw.n)?,
        e: buffer(&raw.e)?,
        d: buffer(&raw.d)?,
        p: buffer(&raw.p)?,
        q: buffer(&raw.q)?,
        dp: buffer(&raw.dp)?,
        dq: buffer(&raw.dq)?,
        qi: buffer(&raw.qi)?,
    };
    let certificates = raw
        .x5c
        .iter()
        .flatten()
        .map(|c| {
            let der = STANDARD.decode(c).map_err(drop)?;
            X509Certificate::from_der(&der).map_err(drop)?;
            Ok(der)
        })
        .collect::<Result<Vec<_>, ()>>()?;
    let public = key_of(raw, &buffers)?;
    let sha1 = thumbprint(&raw.x5t, 20)?;
    let sha256 = thumbprint(&raw.x5t_s256, 32)?;
    let Some(leaf) = certificates.first() else {
        return Ok(());
    };
    matches_leaf(leaf, &public)?;
    for (want, algorithm) in [
        (sha1, &digest::SHA1_FOR_LEGACY_USE_ONLY),
        (sha256, &digest::SHA256),
    ] {
        if !want.is_empty() && digest::digest(algorithm, leaf).as_ref() != want.as_slice() {
            return Err(());
        }
    }
    Ok(())
}

pub(crate) fn is_key_set(body: &[u8]) -> bool {
    let Ok(set) = serde_json::from_slice::<KeySet>(body) else {
        return false;
    };
    set.keys
        .iter()
        .flatten()
        // `null` reaches `UnmarshalJSON` and has no key type
        .all(|key| key.as_ref().is_some_and(|k| check_key(k).is_ok()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::sa_keys::signing_key_from_pem;
    use serde_json::json;

    fn accepts(key: Value) -> bool {
        is_key_set(json!({ "keys": [key] }).to_string().as_bytes())
    }

    fn fixture(name: &str) -> Value {
        let path = format!(
            "{}/../common/tests/fixtures/sa/{name}",
            env!("CARGO_MANIFEST_DIR")
        );
        let key = signing_key_from_pem(&std::fs::read(path).unwrap()).unwrap();
        serde_json::to_value(key.public.jwk).unwrap()
    }

    #[test]
    fn decodes_the_keys_go_jose_decodes() {
        let rsa = fixture("rsa-pkcs1.key");
        assert!(accepts(rsa.clone()));
        assert!(is_key_set(b"{}"));
        assert!(is_key_set(br#"{"keys":[],"other":1}"#));
        assert!(accepts(json!({"kty": "oct", "k": "c2VjcmV0"})));
        assert!(accepts(
            json!({"kty": "OKP", "crv": "Ed25519", "x": "AAAA"})
        ));
    }

    /// p=61, q=53, e=17, d=2753; dp=53, dq=49, qi=38.
    #[test]
    fn a_private_rsa_key_must_be_consistent() {
        let number = |v: u64| {
            let bytes = v.to_be_bytes();
            json!(URL_SAFE_NO_PAD.encode(trimmed(&bytes)))
        };
        let key = json!({"kty": "RSA", "n": number(3233), "e": number(17),
            "d": number(2753), "p": number(61), "q": number(53)});
        assert!(accepts(key.clone()));
        let mut with_crt = key.clone();
        with_crt["dp"] = number(53);
        with_crt["dq"] = number(49);
        with_crt["qi"] = number(38);
        assert!(accepts(with_crt.clone()));
        // consistent, but d is no longer than half of n
        let mut small_d = key.clone();
        small_d["e"] = number(223);
        small_d["d"] = number(7);
        assert!(!accepts(small_d));
        for (base, member, value) in [
            (&key, "n", 3235),
            (&key, "d", 2751),
            (&key, "d", 2753 + 3233),
            (&key, "e", 16),
            (&key, "q", 61),
            (&with_crt, "dp", 52),
            (&with_crt, "dq", 48),
            (&with_crt, "qi", 37),
        ] {
            let mut bad = base.clone();
            bad[member] = number(value);
            assert!(!accepts(bad.clone()), "{bad}");
        }
    }

    #[test]
    fn one_bad_key_fails_the_set() {
        let rsa = fixture("rsa-pkcs1.key");
        for bad in [
            Value::Null,
            json!({}),
            json!({"kty": 123}),
            json!({"kty": "unknown"}),
            json!({"kty": "RSA", "n": "AQAB"}),
            json!({"kty": "RSA", "n": "AQAB=", "e": "AQAB"}),
            json!({"kty": "oct"}),
            json!({"kty": "OKP", "crv": "X25519", "x": "AAAA"}),
            json!({"kty": "EC", "crv": "secp256k1", "x": "AA", "y": "AA"}),
            // right lengths, not on the curve
            json!({"kty": "EC", "crv": "P-256",
                   "x": URL_SAFE_NO_PAD.encode([1u8; 32]), "y": URL_SAFE_NO_PAD.encode([1u8; 32])}),
        ] {
            assert!(!accepts(bad.clone()), "{bad}");
            let set = json!({"keys": [rsa, bad]}).to_string();
            assert!(!is_key_set(set.as_bytes()), "{set}");
        }
        for (member, value) in [
            ("x5u", json!("https://example.com/cert")),
            ("x5c", json!(["bm90IGEgY2VydA=="])),
            ("x5t", json!("AAAA")),
        ] {
            let mut key = rsa.clone();
            key[member] = value;
            assert!(!accepts(key.clone()), "{key}");
        }
    }

    #[test]
    fn the_certificate_leaf_must_hold_the_key() {
        let tls = kubernetes_rs_common::tls::TlsConfig::generate_self_signed_with(
            "idp",
            vec!["127.0.0.1".into()],
            false,
        )
        .unwrap();
        let der = pem::parse(tls.cert_pem.unwrap()).unwrap().into_contents();
        let (_, cert) = X509Certificate::from_der(&der).unwrap();
        let spki = &cert.public_key().subject_public_key.data;
        let key = match cert.public_key().parsed().unwrap() {
            PublicKey::RSA(rsa) => json!({"kty": "RSA",
                "n": URL_SAFE_NO_PAD.encode(trimmed(rsa.modulus)),
                "e": URL_SAFE_NO_PAD.encode(trimmed(rsa.exponent))}),
            _ => {
                let size = (spki.len() - 1) / 2;
                json!({"kty": "EC", "crv": if size == 32 { "P-256" } else { "P-384" },
                    "x": URL_SAFE_NO_PAD.encode(&spki[1..=size]),
                    "y": URL_SAFE_NO_PAD.encode(&spki[size + 1..])})
            }
        };
        let with_chain = |mut key: Value| {
            key["x5c"] = json!([STANDARD.encode(&der)]);
            key
        };
        let good = with_chain(key);
        assert!(accepts(good.clone()), "{good}");
        assert!(!accepts(with_chain(fixture("rsa-pkcs1.key"))));
        for (thumbprint, ok) in [
            (
                digest::digest(&digest::SHA256, &der).as_ref().to_vec(),
                true,
            ),
            (vec![0; 32], false),
        ] {
            let mut key = good.clone();
            key["x5t#S256"] = json!(URL_SAFE_NO_PAD.encode(thumbprint));
            assert_eq!(accepts(key.clone()), ok, "{key}");
        }
    }
}
