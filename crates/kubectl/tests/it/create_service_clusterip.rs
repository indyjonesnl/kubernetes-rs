//! `kubectl create service clusterip --clusterip` and `ServiceOptions.Validate`
//! (create_service.go; create_service_test.go `TestCreateServices`).

use std::sync::{Arc, Mutex};

use clap::Parser;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::create::execute_subcommand;
use kubernetes_rs_kubectl::types::CreateCommands;
use serde_json::{json, Value};
use tokio::net::TcpListener;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: CreateCommands,
}

/// Aggregated discovery with only core `services`.
fn discovery(path: &str) -> Value {
    let items = if path == "/api" {
        json!([{"metadata": {"name": ""}, "versions": [{"version": "v1", "freshness": "Current",
          "resources": [{"resource": "services", "scope": "Namespaced",
            "responseKind": {"group": "", "version": "v1", "kind": "Service"},
            "singularResource": "service", "verbs": ["create"]}]}]}])
    } else {
        json!([])
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": items})
}

/// Runs `kubectl create <argv>` against a server that echoes what it is sent,
/// and returns the specs of the created objects.
async fn create(argv: &[&str]) -> anyhow::Result<Vec<Value>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let seen = seen2.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let seen = seen.clone();
                    async move {
                        let path = req.uri().path().to_string();
                        let post = req.method() == hyper::Method::POST;
                        let body = req.into_body().collect().await?.to_bytes();
                        let mut v: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
                        if post {
                            seen.lock().unwrap().push(v["spec"].clone());
                        } else {
                            v = discovery(&path);
                        }
                        Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from(v.to_string()))))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    let cli = Cli::try_parse_from(["create"].iter().chain(argv))?;
    let client = ApiClient::new(&url, false, None).unwrap();
    execute_subcommand(&client, &cli.command, "default", false).await?;
    let specs = seen.lock().unwrap().clone();
    Ok(specs)
}

#[tokio::test]
async fn create_service_clusterip_none_is_headless_and_needs_no_tcp() {
    let specs = create(&["service", "clusterip", "my-cs", "--clusterip=None"])
        .await
        .unwrap();
    assert_eq!(
        specs,
        [json!({"type": "ClusterIP", "selector": {"app": "my-cs"}, "clusterIP": "None"})]
    );
}

#[tokio::test]
async fn create_service_clusterip_sets_a_requested_address() {
    let specs = create(&[
        "service",
        "clusterip",
        "my-cs",
        "--clusterip",
        "10.96.0.20",
        "--tcp=80:8080",
    ])
    .await
    .unwrap();
    assert_eq!(specs[0]["clusterIP"], "10.96.0.20");
    assert_eq!(specs[0]["ports"][0]["port"], 80);
}

#[tokio::test]
async fn create_service_clusterip_without_none_still_needs_tcp() {
    for argv in [
        &["service", "clusterip", "my-cs"][..],
        &["service", "clusterip", "my-cs", "--clusterip=10.96.0.20"],
    ] {
        let e = create(argv).await.unwrap_err().to_string();
        assert_eq!(e, "at least one tcp port specifier must be provided");
    }
}

#[tokio::test]
async fn create_service_externalname_rejects_an_invalid_name() {
    let e = create(&["service", "externalname", "x", "--external-name=Bad_Name"])
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(e, "invalid service external name Bad_Name");
}
