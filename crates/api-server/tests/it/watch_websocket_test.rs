//! `serveWatchHandler`'s WebSocket branch (`endpoints/handlers/watch.go`)
//! through the whole router: one message per `WatchEvent`, encoded as the
//! chunked watch of the same request would encode it.

use std::time::Duration;

use futures::StreamExt;
use kubernetes_rs_api_server::cbor;
use kubernetes_rs_client::content::decode_watch_frame;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

/// The first message of a WebSocket watch of the one ConfigMap.
async fn first_message(accept: &str) -> Message {
    let api = TestApiServer::new();
    let configmap = json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "ws-cm", "namespace": "default"},
    });
    let (status, _) = api
        .post("/api/v1/namespaces/default/configmaps", &configmap)
        .await;
    assert_eq!(status, 201);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = api.router.clone();
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut request = format!("ws://{address}/api/v1/namespaces/default/configmaps?watch=true")
        .into_client_request()
        .unwrap();
    let headers = request.headers_mut();
    headers.insert("origin", "http://localhost".parse().unwrap());
    headers.insert("accept", accept.parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("no watch event within 5s")
        .expect("the watch ended")
        .unwrap();
    server.abort();
    message
}

fn text_event(message: Message) -> Value {
    assert!(message.is_text(), "{message:?}");
    serde_json::from_str(message.to_text().unwrap()).unwrap()
}

#[tokio::test]
async fn cbor_events_are_binary_messages() {
    kubernetes_rs_common::feature_gates::set_from_map(&[(
        "CBORServingAndStorage".to_string(),
        true,
    )])
    .unwrap();
    let message = first_message("application/cbor").await;
    assert!(message.is_binary(), "{message:?}");
    let event = cbor::decode_cbor_to_json(&message.into_data()).unwrap();
    assert_eq!(event["type"], "ADDED");
    assert_eq!(event["object"]["metadata"]["name"], "ws-cm");
}

#[tokio::test]
async fn table_and_metadata_transforms_apply() {
    for (kind, accept) in [
        ("Table", "application/json;as=Table;v=v1;g=meta.k8s.io"),
        (
            "PartialObjectMetadata",
            "application/json;as=PartialObjectMetadata;v=v1;g=meta.k8s.io",
        ),
    ] {
        let event = text_event(first_message(accept).await);
        assert_eq!(event["object"]["kind"], kind);
    }
}

#[tokio::test]
async fn protobuf_events_are_binary_messages_without_the_length() {
    let message = first_message(
        "application/vnd.kubernetes.protobuf;as=PartialObjectMetadata;g=meta.k8s.io;v=v1",
    )
    .await;
    assert!(message.is_binary(), "{message:?}");
    let (kind, object) = decode_watch_frame(&message.into_data()).unwrap();
    assert_eq!(kind, "ADDED");
    assert_eq!(object["metadata"]["name"], "ws-cm");
}
