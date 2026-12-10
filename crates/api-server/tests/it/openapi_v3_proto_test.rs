//! OpenAPI v3 protobuf content negotiation.
//!
//! Pins the contract that GET `/openapi/v3/<group>/<version>` honours the
//! gnostic v3 proto Accept header
//! (`application/com.github.proto-openapi.spec.v3@v1.0+protobuf`) by emitting
//! the matching content type and a prost-decodable `openapi.v3.Document` body.
//!
//! Upstream surface:
//! - `staging/src/k8s.io/client-go/openapi3/root.go` — issues GETs against
//!   the sub-document URLs with the proto Accept header and decodes the body
//!   with gnostic's openapiv3 schema.
//! - `staging/src/k8s.io/kube-openapi/pkg/handler3` — server side that picks
//!   between JSON and protobuf based on Accept.
//!
//! Harness mirrors `openapi_discovery_test.rs` (in-process axum router over
//! `StorageBackend::Memory`, driven via `tower::ServiceExt::oneshot`).

use axum::http::{header, StatusCode};
use kubernetes_rs_api_server::gnostic::openapi_v3::Document;
use kubernetes_rs_test_support::harness::TestApiServer;
use prost::Message;

// ---------------------------------------------------------------------------
// HTTP harness — thin shims over the shared `TestApiServer`.
// ---------------------------------------------------------------------------

fn spawn_router() -> TestApiServer {
    TestApiServer::new()
}

const V3_PROTO_ACCEPT: &str = "application/com.github.proto-openapi.spec.v3@v1.0+protobuf";

/// GET the v3 sub-doc with an optional `Accept` header; returns
/// `(status, response Content-Type, raw body bytes)`.
async fn get_v3_subdoc(
    router: TestApiServer,
    accept: Option<&str>,
) -> (StatusCode, String, Vec<u8>) {
    let (status, headers, bytes, _) = router
        .send_full("GET", "/openapi/v3/apis/apps/v1", None, accept, None)
        .await;
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    (status, content_type, bytes)
}

async fn get_v3_subdoc_with_accept(
    router: TestApiServer,
    accept: &str,
) -> (StatusCode, String, Vec<u8>) {
    get_v3_subdoc(router, Some(accept)).await
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Baseline: the v3 sub-document is JSON by default (no Accept header).
/// Establishes that the route exists and our proto branch is the divergence,
/// not the default path.
#[tokio::test]
async fn v3_subdoc_defaults_to_json() {
    let router = spawn_router();
    let (status, ct, _body) = get_v3_subdoc(router, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        ct.starts_with("application/json"),
        "default sub-doc Content-Type must be JSON; got {ct}"
    );
}

/// With `Accept: <v3 proto>`, the server must respond with the proto content
/// type and a body that decodes as `openapi.v3.Document`.
#[tokio::test]
async fn v3_subdoc_proto_accept_returns_proto_document() {
    let router = spawn_router();
    let (status, content_type, body) = get_v3_subdoc_with_accept(router, V3_PROTO_ACCEPT).await;

    assert_eq!(
        status,
        StatusCode::OK,
        "v3 proto sub-doc must return 200; body len={}",
        body.len()
    );
    assert!(
        content_type.contains("proto-openapi.spec.v3"),
        "Content-Type must signal v3 proto; got {content_type}"
    );
    assert!(
        content_type.contains("+protobuf"),
        "Content-Type must end in +protobuf; got {content_type}"
    );

    // The body must NOT be a JSON payload. We deliberately do NOT blacklist
    // 0x0a here: that byte is the proto wire tag for Document.openapi field 1,
    // wire type 2 (`(1 << 3) | 2 = 0x0a`), which happens to coincide with
    // ASCII '\n'. serde_json::to_vec never prepends whitespace, so '{' / '['
    // are the safe JSON signatures to reject.
    let first = body.first().copied().unwrap_or(0);
    assert!(
        first != b'{' && first != b'[',
        "body must not start like JSON; first byte={first:#x}"
    );

    // Prost decode — proves the bytes are a valid Document on the gnostic
    // openapi.v3 schema. Same shape as client-go's
    // openapi3.parseGroupVersionPaths consumer.
    let doc = Document::decode(body.as_slice())
        .unwrap_or_else(|e| panic!("body must decode as openapi.v3.Document: {e}"));

    assert!(
        !doc.openapi.is_empty(),
        "Document.openapi version field must be populated"
    );
    assert!(
        doc.openapi.starts_with("3."),
        "Document.openapi must report a 3.x version; got {:?}",
        doc.openapi
    );

    let info = doc.info.expect("Document.info must be present");
    assert!(
        !info.title.is_empty(),
        "Document.info.title must be populated"
    );
    assert!(
        !info.version.is_empty(),
        "Document.info.version must be populated"
    );

    let paths = doc.paths.expect("Document.paths must be present");
    assert!(
        paths.path.iter().all(|p| p.name.starts_with('/')),
        "all path keys must start with '/'; got {:?}",
        paths.path.iter().map(|p| &p.name).collect::<Vec<_>>()
    );
}

/// Client-go always sends `<proto>, application/json` to allow JSON fallback.
/// Server must still pick proto when the first token matches.
#[tokio::test]
async fn v3_subdoc_proto_with_json_fallback_still_picks_proto() {
    let router = spawn_router();
    let accept = format!("{}, application/json", V3_PROTO_ACCEPT);
    let (status, content_type, body) = get_v3_subdoc_with_accept(router, &accept).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.contains("proto-openapi.spec.v3"),
        "Content-Type must remain proto when client lists JSON as fallback; got {content_type}"
    );
    Document::decode(body.as_slice()).expect("body must decode as openapi.v3.Document");
}

/// `Accept: application/json` (no proto token) must keep JSON behaviour.
#[tokio::test]
async fn v3_subdoc_json_accept_unchanged() {
    let router = spawn_router();
    let (status, content_type, body) = get_v3_subdoc_with_accept(router, "application/json").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("application/json"),
        "JSON Accept must yield JSON Content-Type; got {content_type}"
    );
    serde_json::from_slice::<serde_json::Value>(&body)
        .expect("JSON Accept body must parse as JSON");
}

/// handler3.HandleGroupVersion: an Accept header naming neither JSON nor
/// protobuf is a 406; both protobuf spellings answer with the
/// non-deprecated content type; the response carries `Vary: Accept` and an
/// ETag that a matching `If-None-Match` turns into a 304.
#[tokio::test]
async fn v3_subdoc_accept_negotiation_etag_and_406() {
    let router = spawn_router();
    let (status, _, _) = get_v3_subdoc(router.clone(), Some("text/plain")).await;
    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);

    let (status, ct, _) = get_v3_subdoc(router.clone(), Some(V3_PROTO_ACCEPT)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        ct,
        "application/com.github.proto-openapi.spec.v3.v1.0+protobuf"
    );
    let (status, ct, _) = get_v3_subdoc(
        router.clone(),
        Some("application/com.github.proto-openapi.spec.v3.v1.0+protobuf"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        ct,
        "application/com.github.proto-openapi.spec.v3.v1.0+protobuf"
    );

    let (status, headers, _b, _) = router
        .send_full("GET", "/openapi/v3/apis/apps/v1", None, Some("*/*"), None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(header::VARY).unwrap(), "Accept");
    let etag = headers
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let (status, _h, _b, _) = router
        .send_with_headers(
            "GET",
            "/openapi/v3/apis/apps/v1",
            &[("if-none-match", etag.as_str())],
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
}

/// kube-openapi handler.go:141-190 for `/openapi/v2`: 406 for an unserved
/// Accept, ETag/`Vary`/304, protobuf under both v2 spellings answering with
/// `...v2.v1.0+protobuf`.
// Serial: the vendored v2 `paths` follow the `StorageVersionMigrator` gate, which
// the storageversionmigration tests flip; a flip between two requests changes the ETag.
#[serial_test::serial]
#[tokio::test]
async fn v2_spec_accept_negotiation_etag_and_406() {
    let router = spawn_router();
    let get = |accept: &'static str| {
        let router = router.clone();
        async move {
            router
                .send_full("GET", "/openapi/v2", None, Some(accept), None)
                .await
        }
    };
    let (status, ..) = get("text/plain").await;
    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
    for accept in [
        "application/com.github.proto-openapi.spec.v2@v1.0+protobuf",
        "application/com.github.proto-openapi.spec.v2.v1.0+protobuf",
    ] {
        let (status, headers, ..) = get(accept).await;
        assert_eq!(status, StatusCode::OK, "{accept}");
        assert_eq!(
            headers.get(header::CONTENT_TYPE).unwrap(),
            "application/com.github.proto-openapi.spec.v2.v1.0+protobuf"
        );
    }
    let (status, headers, ..) = get("*/*").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    assert_eq!(headers.get(header::VARY).unwrap(), "Accept");
    let etag = headers
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let (status, ..) = router
        .send_with_headers(
            "GET",
            "/openapi/v2",
            &[("if-none-match", etag.as_str())],
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
}

const V2_PROTO_ACCEPT: &str = "application/com.github.proto-openapi.spec.v2@v1.0+protobuf";

/// 406 carries `Vary: Accept` on v2 and v3 (`w.Header().Add("Vary","Accept")`
/// precedes negotiation: handler/handler.go:148, handler3/handler.go:232).
#[tokio::test]
async fn openapi_406_carries_vary_accept() {
    let router = spawn_router();
    for path in ["/openapi/v2", "/openapi/v3/apis/apps/v1"] {
        let (status, headers, ..) = router
            .send_full("GET", path, None, Some("text/plain"), None)
            .await;
        assert_eq!(status, StatusCode::NOT_ACCEPTABLE, "{path}");
        assert_eq!(headers.get(header::VARY).unwrap(), "Accept", "{path}");
    }
}

/// goautoneg.ParseAccept orders clauses by q-value, so the higher-q
/// protobuf clause wins over json;q=0.1; `application/*` matches the first
/// accepted entry (JSON) (handler3/handler.go:246-260).
#[tokio::test]
async fn openapi_accept_q_value_and_wildcard_subtype() {
    let router = spawn_router();
    for (path, proto_accept, proto_ct) in [
        (
            "/openapi/v2",
            V2_PROTO_ACCEPT,
            "application/com.github.proto-openapi.spec.v2.v1.0+protobuf",
        ),
        (
            "/openapi/v3/apis/apps/v1",
            V3_PROTO_ACCEPT,
            "application/com.github.proto-openapi.spec.v3.v1.0+protobuf",
        ),
    ] {
        let accept = format!("application/json;q=0.1, {proto_accept};q=0.9");
        let (status, headers, ..) = router
            .send_full("GET", path, None, Some(&accept), None)
            .await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(headers.get(header::CONTENT_TYPE).unwrap(), proto_ct);

        let accept = format!("application/json;q=0.9, {proto_accept};q=0.1");
        let (_, headers, ..) = router
            .send_full("GET", path, None, Some(&accept), None)
            .await;
        assert_eq!(
            headers.get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );

        let (status, headers, ..) = router
            .send_full("GET", path, None, Some("application/*"), None)
            .await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(
            headers.get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
    }
}

/// `http.ServeContent` compares `If-None-Match` weakly, so `W/"etag"` is a
/// 304; the v2 protobuf cache reuses the JSON ETag (handler/handler.go:96-97).
#[tokio::test]
async fn openapi_v2_weak_if_none_match_and_shared_etag() {
    let router = spawn_router();
    let etag_of = |accept: &'static str| {
        let router = router.clone();
        async move {
            let (_, headers, ..) = router
                .send_full("GET", "/openapi/v2", None, Some(accept), None)
                .await;
            headers
                .get(header::ETAG)
                .unwrap()
                .to_str()
                .unwrap()
                .to_string()
        }
    };
    let json_etag = etag_of("application/json").await;
    let proto_etag = etag_of(V2_PROTO_ACCEPT).await;
    assert_eq!(json_etag, proto_etag);

    let weak = format!("W/{json_etag}");
    for path in ["/openapi/v2", "/openapi/v3/apis/apps/v1"] {
        let etag = if path == "/openapi/v2" {
            weak.clone()
        } else {
            let (_, h, ..) = router.send_full("GET", path, None, None, None).await;
            format!("W/{}", h.get(header::ETAG).unwrap().to_str().unwrap())
        };
        let (status, ..) = router
            .send_with_headers("GET", path, &[("if-none-match", etag.as_str())], None)
            .await;
        assert_eq!(status, StatusCode::NOT_MODIFIED, "{path}");
    }
}
