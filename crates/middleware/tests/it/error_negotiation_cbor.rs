//! `ErrorNegotiated` negotiates with the same serializers as every other write
//! (`negotiation.NegotiateOutputMediaType`, negotiate.go:51-63), so with
//! `CBORServingAndStorage` on an error `Status` is served as CBOR (#6191).

use axum::http::{header, HeaderMap, HeaderValue};
use kubernetes_rs_common::types::Status;
use kubernetes_rs_middleware::negotiated_error::error_negotiated;

fn content_type(accept: &'static str) -> String {
    let status = Status::failure("no", "Forbidden", 403);
    let mut headers = HeaderMap::new();
    headers.insert(header::ACCEPT, HeaderValue::from_static(accept));
    let response = error_negotiated(&status, &headers, None);
    assert_eq!(response.status().as_u16(), 403);
    response.headers()[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .to_string()
}

const GATE: &str = "CBORServingAndStorage";

fn set_cbor_gate(on: bool) {
    kubernetes_rs_common::feature_gates::set_from_map(&[(GATE.to_string(), on)]).unwrap();
}

/// Puts the gate back to what it was when the test ends, passing or not: it is
/// process-global, and has no `Feature` variant for `with_feature`.
struct RestoreGate(bool);

impl Drop for RestoreGate {
    fn drop(&mut self) {
        set_cbor_gate(self.0);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn errors_are_written_as_cbor_only_with_the_gate_on() {
    let previous = kubernetes_rs_common::feature_gates::gate_enabled(GATE).unwrap_or(false);
    let restore = RestoreGate(previous);

    // Not a supported media type: the error is written as raw JSON
    // (writers.go:335-340).
    set_cbor_gate(false);
    assert_eq!(content_type("application/cbor"), "application/json");

    set_cbor_gate(true);
    assert_eq!(content_type("application/cbor"), "application/cbor");
    // `DefaultEndpointRestrictions` refuses a transform, so the next clause
    // wins.
    assert_eq!(
        content_type("application/cbor;as=Table;v=v1;g=meta.k8s.io,application/yaml"),
        "application/yaml"
    );
    // Whatever runs next in this process sees the gate as it was.
    drop(restore);
    assert_eq!(
        kubernetes_rs_common::feature_gates::gate_enabled(GATE).unwrap_or(false),
        previous
    );
}
