//! With `CBORServingAndStorage` off (the default) there is no CBOR serializer,
//! so a CBOR request body is a 415 (`NegotiateInputSerializerForMediaType`,
//! apiserver `endpoints/handlers/negotiation/negotiate.go:82-98`).

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use kubernetes_rs_middleware::cbor;
use kubernetes_rs_test_support::harness::{TestApiServer, CLIENT_TOKEN};
use serde_json::{json, Value};
use tower::ServiceExt;

const CONFIGMAPS: &str = "/api/v1/namespaces/default/configmaps";
const UNKNOWN: &str =
    "the body of the request was in an unknown format - accepted media types include: ";

fn configmap() -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c"}})
}

async fn send(s: &TestApiServer, method: &str, uri: &str, content_type: &str) -> (u16, Value) {
    let body = cbor::encode_json_to_cbor(&configmap()).expect("encode CBOR");
    let (status, _, _, value) = s
        .send_with_headers(method, uri, &[("content-type", content_type)], Some(body))
        .await;
    (status.as_u16(), value)
}

#[tokio::test]
async fn a_cbor_body_is_an_unsupported_media_type_without_the_gate() {
    let s = TestApiServer::new();
    let (st, v) = s.post(CONFIGMAPS, &configmap()).await;
    assert_eq!(st, StatusCode::CREATED, "{v}");
    let item = format!("{CONFIGMAPS}/c");

    for (method, uri) in [
        ("POST", CONFIGMAPS),
        ("PUT", item.as_str()),
        ("DELETE", item.as_str()),
        ("DELETE", CONFIGMAPS),
    ] {
        let (st, v) = send(&s, method, uri, "application/cbor").await;
        assert_eq!(st, 415, "{method} {uri}: {v}");
        assert_eq!(v["reason"], "UnsupportedMediaType", "{v}");
        assert_eq!(
            v["message"],
            format!(
                "{UNKNOWN}application/json, application/yaml, application/vnd.kubernetes.protobuf"
            ),
            "{method} {uri}"
        );
    }
    let (st, v) = s.get(&item).await;
    assert_eq!(st, StatusCode::OK, "{v}");

    for content_type in ["application/cbor", "application/apply-patch+cbor"] {
        let (st, v) = send(&s, "PATCH", &item, content_type).await;
        assert_eq!(st, 415, "{content_type}: {v}");
    }
}

#[tokio::test]
async fn a_cbor_body_for_a_custom_resource_is_refused_without_the_gate() {
    let s = TestApiServer::new();
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "spec": {"group": "example.com", "scope": "Namespaced",
            "names": {"plural": "widgets", "kind": "Widget"},
            "versions": [{"name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {"type": "object"}}}]}
    });
    let (st, v) = s
        .post(
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
            &crd,
        )
        .await;
    assert!(st.is_success(), "{st}: {v}");
    s.wait_crd_established("widgets.example.com").await;

    let (st, v) = send(
        &s,
        "POST",
        "/apis/example.com/v1/namespaces/default/widgets",
        "application/cbor",
    )
    .await;
    assert_eq!(st, 415, "{v}");
    assert_eq!(
        v["message"],
        format!("{UNKNOWN}application/json, application/yaml")
    );
}

/// Connect subresources stream the body as it is: no serializer is negotiated.
#[tokio::test]
async fn a_cbor_body_for_a_proxy_subresource_is_not_refused() {
    let s = TestApiServer::new();

    let (st, v) = send(
        &s,
        "POST",
        "/api/v1/namespaces/default/pods/absent/proxy",
        "application/cbor",
    )
    .await;

    assert_eq!(st, 404, "{v}");
}

/// `len(body) > 0`, whatever the framing: a chunked `DELETE` with no bytes,
/// whose size is not known up front, sends no options to decode.
#[tokio::test]
async fn an_empty_streamed_delete_is_not_refused() {
    let s = TestApiServer::new();
    let (st, v) = s.post(CONFIGMAPS, &configmap()).await;
    assert_eq!(st, StatusCode::CREATED, "{v}");

    for uri in [format!("{CONFIGMAPS}/c"), CONFIGMAPS.to_string()] {
        let request = Request::delete(&uri)
            .header("authorization", format!("Bearer {CLIENT_TOKEN}"))
            .header("content-type", "application/cbor")
            .body(Body::from_stream(futures::stream::empty::<
                Result<String, std::io::Error>,
            >()))
            .expect("build request");

        let response = s.router.clone().oneshot(request).await.expect("oneshot");

        assert_eq!(response.status(), StatusCode::OK, "{uri}");
    }
}
