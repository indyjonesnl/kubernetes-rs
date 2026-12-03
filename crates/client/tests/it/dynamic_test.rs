//! dynamic client (client-go dynamic/simple.go, client_test.go).

use kubernetes_rs_client::dynamic::{
    is_valid_path_segment_name, DynamicClient, GroupVersionResource,
};
use kubernetes_rs_client::http::ApiClient;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn client() -> DynamicClient {
    DynamicClient::new(ApiClient::new("http://127.0.0.1:1", false, None).unwrap())
}

#[test]
fn url_paths_follow_make_url_segments() {
    let d = client();
    let core = d.resource(GroupVersionResource::new("", "v1", "pods"));
    assert_eq!(core.url_path("", &[]), "/api/v1/pods");
    assert_eq!(
        core.namespace("ns").url_path("p", &["log"]),
        "/api/v1/namespaces/ns/pods/p/log"
    );
    let grp = d.resource(GroupVersionResource::new("apps", "v1", "deployments"));
    assert_eq!(
        grp.namespace("a").url_path("d", &["status"]),
        "/apis/apps/v1/namespaces/a/deployments/d/status"
    );
}

#[test]
fn path_segment_validation() {
    assert_eq!(is_valid_path_segment_name(".."), vec!["may not be '..'"]);
    assert_eq!(
        is_valid_path_segment_name("a/b%"),
        vec!["may not contain '/'", "may not contain '%'"]
    );
    assert!(is_valid_path_segment_name("ok").is_empty());
}

#[tokio::test]
async fn name_is_required_and_namespace_validated() {
    let r = client().resource(GroupVersionResource::new("", "v1", "pods"));
    assert_eq!(
        r.get("", &[], &[]).await.unwrap_err().to_string(),
        "name is required"
    );
    let e = r.namespace("a/b").list(&[]).await.unwrap_err().to_string();
    assert!(e.starts_with("invalid namespace \"a/b\""), "{e}");
    let e = r
        .update(&json!({"metadata": {}}), &[], &[])
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "name is required");
}

#[tokio::test]
async fn get_and_create_hit_the_expected_requests() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let mut seen = Vec::new();
        for _ in 0..2 {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = s.read(&mut buf).await.unwrap();
            seen.push(
                String::from_utf8_lossy(&buf[..n])
                    .lines()
                    .next()
                    .unwrap()
                    .to_string(),
            );
            let body = r#"{"kind":"ConfigMap","metadata":{"name":"c"}}"#;
            s.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        }
        seen
    });
    let d = DynamicClient::new(
        ApiClient::new(&format!("http://127.0.0.1:{port}"), false, None).unwrap(),
    );
    let r = d
        .resource(GroupVersionResource::new("", "v1", "configmaps"))
        .namespace("ns");
    let got = r.get("c", &[("resourceVersion", "0")], &[]).await.unwrap();
    assert_eq!(got["metadata"]["name"], "c");
    r.create(
        &json!({"metadata": {"name": "c"}}),
        &[("fieldManager", "t")],
        &[],
    )
    .await
    .unwrap();
    let seen = server.await.unwrap();
    assert_eq!(
        seen[0],
        "GET /api/v1/namespaces/ns/configmaps/c?resourceVersion=0 HTTP/1.1"
    );
    assert_eq!(
        seen[1],
        "POST /api/v1/namespaces/ns/configmaps?fieldManager=t HTTP/1.1"
    );
}
