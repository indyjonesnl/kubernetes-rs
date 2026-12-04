//! kube-proxy `NodeManager.OnNodeChange` (pkg/proxy/node.go:175-198) over
//! `ApiStorage`, the storage kube-proxy really uses in a cluster: a Node
//! update that changes `spec.podCIDRs` over the REST watch must trigger exit(1).

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kube_proxy::node_manager::watch_pod_cidrs;
use kubernetes_rs_storage::api_storage::ApiStorage;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::json;

fn node(cidrs: &[&str]) -> serde_json::Value {
    json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1"},
        "spec": {"podCIDR": cidrs[0], "podCIDRs": cidrs},
    })
}

#[tokio::test]
async fn podcidr_change_over_api_storage_exits_with_1() {
    let api = TestApiServer::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = api.router.clone();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let client = Arc::new(ApiClient::new(&format!("http://{address}"), true, None).unwrap());
    let storage = Arc::new(ApiStorage::new(client));

    let (s, b) = api
        .send(
            "POST",
            "/api/v1/nodes",
            Some("application/json"),
            Some(&node(&["10.0.0.0/24"])),
        )
        .await;
    assert!(s.is_success(), "{b}");

    let code = Arc::new(AtomicI32::new(0));
    let c2 = Arc::clone(&code);
    let handle = watch_pod_cidrs(
        storage,
        "n1".into(),
        vec!["10.0.0.0/24".into()],
        Arc::new(move |c| c2.store(c, Ordering::SeqCst)),
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        code.load(Ordering::SeqCst),
        0,
        "unchanged node must not exit"
    );

    let (s, b) = api
        .send(
            "PUT",
            "/api/v1/nodes/n1",
            Some("application/json"),
            Some(&{
                let mut n = node(&["10.0.9.0/24"]);
                let (_, cur) = api.send("GET", "/api/v1/nodes/n1", None, None).await;
                n["metadata"]["resourceVersion"] = cur["metadata"]["resourceVersion"].clone();
                n
            }),
        )
        .await;
    assert!(s.is_success(), "{b}");
    tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("watcher should stop after exit")
        .unwrap();
    assert_eq!(code.load(Ordering::SeqCst), 1);
    server.abort();
}
