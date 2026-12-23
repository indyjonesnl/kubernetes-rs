//! #6122: `lib.rs::run` (the all-in-one entry point) runs the
//! `[graceful-termination]` sequence of `RunWithContext`
//! (apiserver/pkg/server/genericapiserver.go:520-700) on its stop signal: it
//! stops listening, lets the requests in flight finish and returns. Port of
//! the shape of `TestGracefulTerminationWithKeepListeningDuringGracefulTerminationDisabled`
//! (genericapiserver_graceful_termination_test.go).

use kubernetes_rs_api_server::{run, ApiServerConfig};
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
use kubernetes_rs_storage::{memory::MemoryStorage, StorageBackend};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn run_drains_the_request_in_flight_on_stop() {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let stop = LifecycleSignal::new("Stop");
    let config = ApiServerConfig {
        bind_address: addr.to_string(),
        stop: stop.clone(),
        ..ApiServerConfig::default()
    };
    let server = tokio::spawn(run(storage, config));

    let mut conn = None;
    for _ in 0..200 {
        if let Ok(c) = TcpStream::connect(addr).await {
            conn = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut conn = conn.expect("the api-server listens");

    // A request whose body is still on its way.
    let body = r#"{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"drained"}}"#;
    let head = format!(
        "POST /api/v1/namespaces HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    conn.write_all(head.as_bytes()).await.unwrap();
    conn.write_all(&body.as_bytes()[..10]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    stop.signal();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !server.is_finished(),
        "run() must wait for the request in flight"
    );
    conn.write_all(&body.as_bytes()[10..]).await.unwrap();

    let mut status = [0u8; 12];
    tokio::time::timeout(Duration::from_secs(10), conn.read_exact(&mut status))
        .await
        .expect("a response")
        .unwrap();
    assert_eq!(&status, b"HTTP/1.1 201");
    drop(conn);
    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("run() must return once drained")
        .unwrap()
        .unwrap();
}
