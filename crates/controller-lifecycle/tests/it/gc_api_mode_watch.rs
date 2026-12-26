//! In API mode the garbage collector reaches the cluster through `ApiStorage`,
//! which has no registry-wide watch. Upstream's `GraphBuilder` watches each
//! resource (`pkg/controller/garbagecollector/graph_builder.go` `syncMonitors`).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_controller_lifecycle::garbage_collector::GarbageCollector;
use kubernetes_rs_storage::api_storage::ApiStorage;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

/// One CustomResourceDefinition, `widgets.example.com`.
const WIDGET_CRDS: &str = r#"{"items":[{"apiVersion":"apiextensions.k8s.io/v1","kind":"CustomResourceDefinition","metadata":{"name":"widgets.example.com"},"spec":{"group":"example.com","names":{"plural":"widgets","kind":"Widget"},"scope":"Namespaced","versions":[{"name":"v1","served":true,"storage":true}]},"status":{"acceptedNames":{"plural":"widgets","kind":"Widget"},"conditions":[{"type":"Established","status":"True"}]}}]}"#;

/// An api-server that serves the custom resource `widgets.example.com`, reports
/// every request line, answers other lists with no items and leaves watches
/// open.
async fn spawn_server() -> (String, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut buf = vec![0; 4096];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let line = request.lines().next().unwrap_or("").to_string();
                let watch = line.contains("watch=true");
                let _ = tx.send(line.clone());
                if watch {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    return;
                }
                let body = match line.split_whitespace().nth(1).unwrap_or("") {
                    path if path
                        .starts_with("/apis/apiextensions.k8s.io/v1/customresourcedefinitions") =>
                    {
                        WIDGET_CRDS
                    }
                    "/api/v1" => {
                        r#"{"resources":[{"name":"pods","namespaced":true,"verbs":["delete","list","watch"]}]}"#
                    }
                    "/apis/apps/v1" => {
                        r#"{"resources":[{"name":"deployments","namespaced":true,"verbs":["delete","list","watch"]},{"name":"replicasets","namespaced":true,"verbs":["delete","list","watch"]}]}"#
                    }
                    "/apis/batch/v1" => {
                        r#"{"resources":[{"name":"jobs","namespaced":true,"verbs":["delete","list","watch"]}]}"#
                    }
                    "/apis" => {
                        r#"{"groups":[{"name":"apps","versions":[{"groupVersion":"apps/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apps/v1","version":"v1"}},{"name":"batch","versions":[{"groupVersion":"batch/v1","version":"v1"}],"preferredVersion":{"groupVersion":"batch/v1","version":"v1"}},{"name":"example.com","versions":[{"groupVersion":"example.com/v1","version":"v1"}],"preferredVersion":{"groupVersion":"example.com/v1","version":"v1"}}]}"#
                    }
                    "/apis/example.com/v1" => {
                        r#"{"resources":[{"name":"widgets","namespaced":true,"verbs":["delete","list","watch"]}]}"#
                    }
                    _ => r#"{"items":[]}"#,
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    (base, rx)
}

#[tokio::test]
async fn api_mode_watches_each_collected_resource() {
    let (base, mut requests) = spawn_server().await;
    let client = Arc::new(ApiClient::new(&base, true, None).unwrap());
    let gc = Arc::new(GarbageCollector::new(Arc::new(ApiStorage::new(client))));
    let run = tokio::spawn(async move { gc.run().await });

    let mut wanted = vec![
        "/api/v1/pods?",
        "/apis/apps/v1/deployments?",
        "/apis/apps/v1/replicasets?",
        "/apis/batch/v1/jobs?",
        // A custom resource, stored as `example_com_widgets`.
        "/apis/example.com/v1/widgets?",
    ];
    let seen = tokio::time::timeout(Duration::from_secs(20), async {
        while !wanted.is_empty() {
            let line = requests.recv().await.expect("server stopped");
            if line.contains("watch=true") {
                wanted.retain(|path| !line.contains(path));
            }
        }
    })
    .await;
    run.abort();
    assert!(seen.is_ok(), "never watched {wanted:?}");
}
