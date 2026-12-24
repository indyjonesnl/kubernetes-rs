//! Service-account token key handling.
//!
//! Ported from:
//! - `staging/src/k8s.io/client-go/util/keyutil/key.go` (`PublicKeysFromFile`,
//!   `ParsePublicKeysPEM`, `ParsePrivateKeyPEM`)
//! - `pkg/serviceaccount/jwt.go` (`keyIDFromPublicKey`, `StaticPublicKeysGetter`,
//!   `signerFromRSAPrivateKey`, `signerFromECDSAPrivateKey`)
//!
//! Supported key types are RSA and ECDSA P-256 / P-384 / P-521. The JWT backend
//! (`jsonwebtoken`) has no ES512, so a P-521 key carries its own
//! [`p521::ecdsa::VerifyingKey`] (`VerificationKey::es512`) and the token
//! manager verifies ES512 signatures itself (go-jose `ES512`: ECDSA over the
//! SHA-512 of the signing input, `r || s` with 66-byte halves). A P-521
//! private key signs the same way ([`Signer::Es512`]).

use crate::error::{Error, Result};
use base64::Engine;
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey};
use sha2::{Digest, Sha256, Sha512};

const OID_RSA: &str = "1.2.840.113549.1.1.1";
const OID_EC: &str = "1.2.840.10045.2.1";
const OID_P256: &str = "1.2.840.10045.3.1.7";
const OID_P384: &str = "1.3.132.0.34";
const OID_P521: &str = "1.3.132.0.35";

/// One public key a service-account token may be verified with
/// (`pkg/serviceaccount/jwt.go` `PublicKey`).
#[derive(Clone)]
pub struct VerificationKey {
    /// `keyIDFromPublicKey`: base64url(sha256(PKIX DER)).
    pub key_id: String,
    /// Signature algorithms a token verified with this key may carry.
    pub algorithms: Vec<Algorithm>,
    pub decoding_key: DecodingKey,
    /// Set for an ECDSA P-521 key (ES512), which `jsonwebtoken` cannot
    /// verify; `algorithms` is empty for such a key.
    pub es512: Option<p521::ecdsa::VerifyingKey>,
    /// The public JWK served at `/openid/v1/jwks` (`jwkFromPublicKey`,
    /// `pkg/serviceaccount/openidmetadata.go:291-309`).
    pub jwk: serde_json::Value,
}

impl std::fmt::Debug for VerificationKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerificationKey")
            .field("key_id", &self.key_id)
            .field("algorithms", &self.algorithms)
            .finish()
    }
}

/// A private key usable for signing (`signerFromRSAPrivateKey` /
/// `signerFromECDSAPrivateKey`).
#[derive(Clone)]
pub struct SigningKey {
    pub key_id: String,
    pub signer: Signer,
    /// The matching verification key.
    pub public: VerificationKey,
}

/// The signing half of a key: `jsonwebtoken`, or ES512, which it lacks.
#[derive(Clone)]
pub enum Signer {
    Jwt(Algorithm, EncodingKey),
    Es512(p521::ecdsa::SigningKey),
}

impl Signer {
    /// The compact JWS of `claims` (`jwt.Signed(signer).Claims(c).Serialize()`,
    /// `pkg/serviceaccount/jwt.go` `GenerateToken`).
    pub fn sign<T: serde::Serialize>(
        &self,
        typ: Option<&str>,
        kid: Option<&str>,
        claims: &T,
    ) -> Result<String> {
        let failed = |e: String| Error::Internal(format!("Failed to sign token: {e}"));
        match self {
            Self::Jwt(algorithm, key) => {
                let mut header = jsonwebtoken::Header::new(*algorithm);
                header.typ = typ.map(str::to_string);
                header.kid = kid.map(str::to_string);
                jsonwebtoken::encode(&header, claims, key).map_err(|e| failed(e.to_string()))
            }
            // go-jose `ES512`: ECDSA P-521 over the SHA-512 of
            // `header.payload`, the signature `r || s`.
            Self::Es512(key) => {
                use p521::ecdsa::signature::Signer as _;
                let b64 = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
                let mut header = serde_json::json!({ "alg": "ES512" });
                if let Some(typ) = typ {
                    header["typ"] = typ.into();
                }
                if let Some(kid) = kid {
                    header["kid"] = kid.into();
                }
                let claims = serde_json::to_vec(claims).map_err(|e| failed(e.to_string()))?;
                let mut token = format!("{}.{}", b64(header.to_string().as_bytes()), b64(&claims));
                let signature: p521::ecdsa::Signature = key
                    .try_sign(token.as_bytes())
                    .map_err(|e| failed(e.to_string()))?;
                token.push('.');
                token.push_str(&b64(&signature.to_bytes()));
                Ok(token)
            }
        }
    }
}

/// `keyIDFromPublicKey` (`pkg/serviceaccount/jwt.go:99-112`) over a PKIX DER.
pub fn key_id_from_spki_der(spki_der: &[u8]) -> String {
    let hash = Sha256::digest(spki_der);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hash)
}

fn pem_encode(label: &str, der: &[u8]) -> String {
    pem::encode(&pem::Pem::new(label, der.to_vec()))
}

/// Build a verification key from a PKIX SubjectPublicKeyInfo DER. Returns
/// `None` for key types we cannot verify with.
fn verification_key_from_spki(spki_der: &[u8]) -> Option<VerificationKey> {
    use x509_parser::prelude::FromDer;
    let (_, spki) = x509_parser::x509::SubjectPublicKeyInfo::from_der(spki_der).ok()?;
    let oid = spki.algorithm.algorithm.to_id_string();
    let pem = pem_encode("PUBLIC KEY", spki_der);
    let b64 = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
    let key_id = key_id_from_spki_der(spki_der);
    let mut jwk = serde_json::json!({ "use": "sig", "kid": key_id });
    let mut es512 = None;
    let (algorithms, decoding_key) = match oid.as_str() {
        OID_RSA => {
            use x509_parser::public_key::PublicKey;
            let PublicKey::RSA(rsa) = spki.parsed().ok()? else {
                return None;
            };
            let strip = |b: &[u8]| -> Vec<u8> {
                let i = b.iter().position(|x| *x != 0).unwrap_or(b.len());
                b[i..].to_vec()
            };
            jwk["kty"] = "RSA".into();
            jwk["alg"] = "RS256".into(); // algorithmFromPublicKey: only RS256
            jwk["n"] = b64(&strip(rsa.modulus)).into();
            jwk["e"] = b64(&strip(rsa.exponent)).into();
            (
                vec![Algorithm::RS256, Algorithm::RS384, Algorithm::RS512],
                DecodingKey::from_rsa_pem(pem.as_bytes()).ok()?,
            )
        }
        OID_EC => {
            let curve = spki
                .algorithm
                .parameters
                .as_ref()
                .and_then(|p| p.as_oid().ok())
                .map(|o| o.to_id_string())?;
            let (alg, alg_name, crv, coord) = match curve.as_str() {
                OID_P256 => (Some(Algorithm::ES256), "ES256", "P-256", 32),
                OID_P384 => (Some(Algorithm::ES384), "ES384", "P-384", 48),
                OID_P521 => (None, "ES512", "P-521", 66),
                _ => return None,
            };
            let point = spki.subject_public_key.data.as_ref();
            if point.len() != 1 + 2 * coord || point[0] != 4 {
                return None;
            }
            jwk["kty"] = "EC".into();
            jwk["alg"] = alg_name.into();
            jwk["crv"] = crv.into();
            jwk["x"] = b64(&point[1..1 + coord]).into();
            jwk["y"] = b64(&point[1 + coord..]).into();
            match alg {
                Some(alg) => (vec![alg], DecodingKey::from_ec_pem(pem.as_bytes()).ok()?),
                None => {
                    es512 = Some(p521::ecdsa::VerifyingKey::from_sec1_bytes(point).ok()?);
                    (Vec::new(), DecodingKey::from_secret(b""))
                }
            }
        }
        _ => return None,
    };
    Some(VerificationKey {
        key_id,
        algorithms,
        decoding_key,
        es512,
        jwk,
    })
}

/// The SPKI DER of a PEM block holding a private key, plus the private key
/// re-encoded for the JWT backend.
struct ParsedPrivate {
    spki_der: Vec<u8>,
    signer: Signer,
}

fn parse_private_block(der: &[u8]) -> Option<ParsedPrivate> {
    // `rsa` is on a newer `pkcs8` than the p256/p384/p521 crates, so its key
    // codec traits are different traits: keep them scoped to the RSA block.
    use p256::pkcs8::{DecodePrivateKey, EncodePublicKey};

    // parseRSAPrivateKey: PKCS#1 then PKCS#8.
    let rsa_key = {
        use rsa::pkcs1::DecodeRsaPrivateKey;
        use rsa::pkcs8::DecodePrivateKey;
        rsa::PrivateKey::from_pkcs1_der(der)
            .or_else(|_| rsa::PrivateKey::from_pkcs8_der(der))
            .ok()
    };
    if let Some(key) = rsa_key {
        use rsa::pkcs1::EncodeRsaPrivateKey;
        use rsa::pkcs8::EncodePublicKey;
        let spki = key.to_public_key().to_public_key_der().ok()?;
        let pkcs1 = key.to_pkcs1_der().ok()?;
        let pem = pem_encode("RSA PRIVATE KEY", pkcs1.as_bytes());
        return Some(ParsedPrivate {
            spki_der: spki.as_bytes().to_vec(),
            signer: Signer::Jwt(
                Algorithm::RS256,
                EncodingKey::from_rsa_pem(pem.as_bytes()).ok()?,
            ),
        });
    }

    // parseECPrivateKey: SEC1 then PKCS#8, P-256, P-384 then P-521.
    {
        use p256::pkcs8::EncodePrivateKey;
        let k = p256::SecretKey::from_sec1_der(der)
            .or_else(|_| p256::SecretKey::from_pkcs8_der(der))
            .ok();
        if let Some(k) = k {
            let spki = k.public_key().to_public_key_der().ok()?;
            let pkcs8 = k.to_pkcs8_der().ok()?;
            let pem = pem_encode("PRIVATE KEY", pkcs8.as_bytes());
            return Some(ParsedPrivate {
                spki_der: spki.as_bytes().to_vec(),
                signer: Signer::Jwt(
                    Algorithm::ES256,
                    EncodingKey::from_ec_pem(pem.as_bytes()).ok()?,
                ),
            });
        }
    }
    {
        use p384::pkcs8::EncodePrivateKey;
        let k = p384::SecretKey::from_sec1_der(der)
            .or_else(|_| p384::SecretKey::from_pkcs8_der(der))
            .ok();
        if let Some(k) = k {
            let spki = k.public_key().to_public_key_der().ok()?;
            let pkcs8 = k.to_pkcs8_der().ok()?;
            let pem = pem_encode("PRIVATE KEY", pkcs8.as_bytes());
            return Some(ParsedPrivate {
                spki_der: spki.as_bytes().to_vec(),
                signer: Signer::Jwt(
                    Algorithm::ES384,
                    EncodingKey::from_ec_pem(pem.as_bytes()).ok()?,
                ),
            });
        }
    }
    {
        use p521::pkcs8::DecodePrivateKey as _;
        let k = p521::SecretKey::from_sec1_der(der)
            .or_else(|_| p521::SecretKey::from_pkcs8_der(der))
            .ok();
        if let Some(k) = k {
            let spki = k.public_key().to_public_key_der().ok()?;
            return Some(ParsedPrivate {
                spki_der: spki.as_bytes().to_vec(),
                signer: Signer::Es512(p521::ecdsa::SigningKey::from_bytes(&k.to_bytes()).ok()?),
            });
        }
    }
    None
}

/// SPKI DER from a public key or certificate block (`parseRSAPublicKey` /
/// `parseECPublicKey`: PKIX, falling back to an x509 certificate's key).
fn spki_from_public_block(der: &[u8]) -> Option<Vec<u8>> {
    use x509_parser::prelude::FromDer;
    if x509_parser::x509::SubjectPublicKeyInfo::from_der(der).is_ok() {
        return Some(der.to_vec());
    }
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(der).ok()?;
    Some(cert.tbs_certificate.subject_pki.raw.to_vec())
}

/// `ParsePublicKeysPEM` (`keyutil/key.go:196-232`): every RSA/ECDSA private or
/// public key (or certificate) in `data`, as public keys. Non-key PEM blocks
/// are tolerated; no key at all is an error.
pub fn parse_public_keys_pem(data: &[u8]) -> Result<Vec<VerificationKey>> {
    let mut keys = Vec::new();
    for block in pem::parse_many(data).unwrap_or_default() {
        let der = block.contents();
        if let Some(private) = parse_private_block(der) {
            if let Some(k) = verification_key_from_spki(&private.spki_der) {
                keys.push(k);
            }
            continue;
        }
        if let Some(k) = spki_from_public_block(der).and_then(|s| verification_key_from_spki(&s)) {
            keys.push(k);
        }
    }
    if keys.is_empty() {
        return Err(Error::InvalidResource(
            "data does not contain any valid RSA or ECDSA public keys".to_string(),
        ));
    }
    Ok(keys)
}

/// `PublicKeysFromFile` (`keyutil/key.go:137-147`).
pub fn public_keys_from_file(path: &str) -> Result<Vec<VerificationKey>> {
    let data = std::fs::read(path)
        .map_err(|e| Error::Internal(format!("error reading public key file {path}: {e}")))?;
    parse_public_keys_pem(&data)
        .map_err(|e| Error::Internal(format!("error reading public key file {path}: {e}")))
}

/// `ParsePrivateKeyPEM` + signer construction: the first private key in
/// `data` (`--service-account-signing-key-file`).
pub fn signing_key_from_pem(data: &[u8]) -> Result<SigningKey> {
    for block in pem::parse_many(data).unwrap_or_default() {
        if let Some(p) = parse_private_block(block.contents()) {
            let public = verification_key_from_spki(&p.spki_der).ok_or_else(|| {
                Error::Internal("failed to derive public key for signing key".to_string())
            })?;
            return Ok(SigningKey {
                key_id: public.key_id.clone(),
                signer: p.signer,
                public,
            });
        }
    }
    Err(Error::InvalidResource(
        "data does not contain a valid RSA or ECDSA private key".to_string(),
    ))
}

/// go-jose `ES512` verification of a compact JWS: ECDSA P-521 over the SHA-512
/// of `header.payload`, the signature being `r || s` with 66-byte halves
/// (`go-jose/v4/asymmetric.go` `ecEncrypterVerifier.verifyPayload`).
pub fn verify_es512(key: &p521::ecdsa::VerifyingKey, signing_input: &[u8], sig: &[u8]) -> bool {
    use p521::ecdsa::signature::hazmat::PrehashVerifier;
    if sig.len() != 132 {
        return false;
    }
    let Ok(sig) = p521::ecdsa::Signature::from_slice(sig) else {
        return false;
    };
    // verify_prehash wants the digest at least half the field size; a SHA-512
    // digest (64 bytes) is left-padded to the 66-byte field size, the same
    // integer Go reads (`hashToNat`).
    let digest = Sha512::digest(signing_input);
    let mut padded = vec![0u8; 66 - digest.len()];
    padded.extend_from_slice(&digest);
    key.verify_prehash(&padded, &sig).is_ok()
}
