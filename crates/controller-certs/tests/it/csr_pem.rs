//! Both CSR parsers read `spec.request` as `ParseCSR` does
//! (pkg/apis/certificates/v1/helpers.go): Go's `pem.Decode`, which skips text
//! that is not a well-formed block and ignores what follows the first one,
//! then `x509.ParseCertificateRequest`, which rejects trailing DER bytes.
//! The expected results come from running those two Go calls.

use kubernetes_rs_controller_certs::{csr_approver_recognizers, csr_signer_verify};
use rcgen::{CertificateParams, KeyPair};

fn good() -> String {
    let key = KeyPair::generate().unwrap();
    let csr = CertificateParams::default()
        .serialize_request(&key)
        .unwrap();
    csr.pem().unwrap()
}

/// Whether the approver's and the signer's parser accept `request`.
fn accepted(request: &str) -> (bool, bool) {
    (
        csr_approver_recognizers::parse_csr(request).is_ok(),
        csr_signer_verify::parse_csr(request.as_bytes()).is_ok(),
    )
}

#[test]
fn what_follows_the_first_block_is_ignored() {
    let good = good();
    assert_eq!(accepted(&format!("{good}junk\n")), (true, true));
    let second = format!("{good}-----BEGIN X-----\nAAAA\n-----END X-----\n");
    assert_eq!(accepted(&second), (true, true));
}

#[test]
fn a_malformed_block_is_skipped() {
    let bad = "-----BEGIN CERTIFICATE REQUEST-----\n!!!\n-----END CERTIFICATE REQUEST-----\n";
    assert_eq!(accepted(&format!("{bad}{}", good())), (true, true));
}

#[test]
fn text_after_the_end_line_spoils_the_block() {
    let request = format!("{} junk\n", good().trim_end());
    assert_eq!(accepted(&request), (false, false));
}

#[test]
fn trailing_der_bytes_are_rejected() {
    let block = pem::parse(good()).unwrap();
    let mut der = block.contents().to_vec();
    der.push(0);
    let request = pem::encode(&pem::Pem::new("CERTIFICATE REQUEST", der));
    assert_eq!(accepted(&request), (false, false));
}
