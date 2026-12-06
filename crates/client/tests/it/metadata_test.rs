//! `metadata::get` / `metadata::list` against an in-process HTTP server
//! (client-go metadata/metadata.go `Get` :181, `List` :220, and its
//! metadata_test.go native-vs-fallback decode cases).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::metadata;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn server(body: Value) -> String {
    let body = body.to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    url
}

async fn get(body: Value) -> Result<Value, String> {
    let url = server(body).await;
    let c = ApiClient::new(&url, false, None).unwrap();
    metadata::get(&c, "/api/v1/pods/p")
        .await
        .map_err(|e| e.to_string())
}

async fn list(body: Value) -> Result<Value, String> {
    let url = server(body).await;
    let c = ApiClient::new(&url, false, None).unwrap();
    metadata::list(&c, "/api/v1/pods")
        .await
        .map_err(|e| e.to_string())
}

#[tokio::test]
async fn get_native_returned_as_is_without_likelihood_check() {
    // No uid/name/...: the fallback would reject it, the native path must not.
    let body = json!({
        "apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadata",
        "metadata": {"labels": {"a": "b"}}
    });
    assert_eq!(get(body.clone()).await.unwrap(), body);
}

#[tokio::test]
async fn get_fallback_reduces_full_resource_and_clears_type_meta() {
    let got = get(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "labels": {"a": "b"}},
        "spec": {"containers": []}
    }))
    .await
    .unwrap();
    assert_eq!(
        got,
        json!({"metadata": {"name": "p", "namespace": "ns", "labels": {"a": "b"}}})
    );
}

#[tokio::test]
async fn get_fallback_rejects_invalid_metadata() {
    let err = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {}}))
        .await
        .unwrap_err();
    assert!(
        err.contains("object does not appear to match the ObjectMeta schema"),
        "{err}"
    );
    let err = get(json!({"apiVersion": "v1", "kind": "Pod", "spec": {}}))
        .await
        .unwrap_err();
    assert!(err.contains("does not appear to match"), "{err}");
}

#[tokio::test]
async fn get_fallback_wrongly_typed_metadata_is_decode_error() {
    let err = get(json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": 5}}))
        .await
        .unwrap_err();
    assert!(
        err.contains("unable to decode returned object as PartialObjectMetadata"),
        "{err}"
    );
}

#[tokio::test]
async fn get_unexpected_meta_kind_errors() {
    let err = get(json!({"apiVersion": "meta.k8s.io/v1", "kind": "Table"}))
        .await
        .unwrap_err();
    assert!(
        err.contains("unexpected object, expected PartialObjectMetadata but got Table"),
        "{err}"
    );
}

#[tokio::test]
async fn list_native_returned_as_is() {
    let body = json!({
        "apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadataList",
        "metadata": {"resourceVersion": "9", "continue": "tok"},
        "items": [{"apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadata",
                   "metadata": {"name": "a"}}]
    });
    assert_eq!(list(body.clone()).await.unwrap(), body);
}

#[tokio::test]
async fn list_fallback_keeps_item_type_meta_and_clears_list_type_meta() {
    let got = list(json!({
        "apiVersion": "v1", "kind": "PodList",
        "metadata": {"resourceVersion": "42", "continue": "next"},
        "items": [{"apiVersion": "v1", "kind": "Pod",
                   "metadata": {"name": "a"}, "spec": {"x": 1}}]
    }))
    .await
    .unwrap();
    assert_eq!(
        got,
        json!({
            "metadata": {"resourceVersion": "42", "continue": "next"},
            "items": [{"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "a"}}]
        })
    );
}

#[tokio::test]
async fn list_fallback_missing_or_null_items_is_ok() {
    let got =
        list(json!({"apiVersion": "v1", "kind": "PodList", "metadata": {"resourceVersion": "1"}}))
            .await
            .unwrap();
    assert_eq!(got["metadata"]["resourceVersion"], "1");
    assert!(
        list(json!({"apiVersion": "v1", "kind": "PodList", "items": null}))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn list_fallback_non_array_items_is_decode_error() {
    let err = list(json!({"apiVersion": "v1", "kind": "PodList", "items": "nope"}))
        .await
        .unwrap_err();
    assert!(
        err.contains("unable to decode returned object as PartialObjectMetadataList"),
        "{err}"
    );
}

#[tokio::test]
async fn list_fallback_wrongly_typed_item_metadata_is_decode_error() {
    let err = list(json!({
        "apiVersion": "v1", "kind": "PodList",
        "items": [{"metadata": {"labels": "x"}}]
    }))
    .await
    .unwrap_err();
    assert!(err.contains("unable to decode"), "{err}");
}
