//! `--record` on the commands that create an object: `expose`
//! (`kubectl/pkg/cmd/expose/expose.go:386`) `Record`s the generated
//! object before creating it. Driven against an in-process API server.

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::expose;
use kubernetes_rs_kubectl::commands::expose::ExposeOptions;
use kubernetes_rs_kubectl::record::Recorder;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// Returns the URL and the bodies of the POSTs received.
async fn start() -> (String, Arc<Mutex<Vec<Value>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let posted: Arc<Mutex<Vec<Value>>> = Arc::default();
    let posted2 = posted.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let posted = posted2.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let posted = posted.clone();
                    async move {
                        let post = req.method() == Method::POST;
                        let path = req.uri().path().to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let reply = if path == "/api" || path == "/apis" {
                            let group = if path == "/api" { "" } else { "apps" };
                            // `RunExpose` maps the Service it creates.
                            let resources = if path == "/api" {
                                json!([{"resource": "services", "scope": "Namespaced",
                                    "singularResource": "service", "verbs": ["create"],
                                    "responseKind": {"group": "", "version": "v1",
                                        "kind": "Service"}}])
                            } else {
                                json!([{"resource": "deployments", "scope": "Namespaced",
                                    "singularResource": "deployment", "verbs": ["get"],
                                    "responseKind": {"group": "apps", "version": "v1",
                                        "kind": "Deployment"}}])
                            };
                            json!({"apiVersion": "apidiscovery.k8s.io/v2",
                                "kind": "APIGroupDiscoveryList",
                                "items": [{"metadata": {"name": group}, "versions": [
                                    {"version": "v1", "resources": resources}]}]})
                        } else if post {
                            let v: Value = serde_json::from_slice(&body).unwrap();
                            posted.lock().unwrap().push(v.clone());
                            v
                        } else {
                            json!({"apiVersion": "apps/v1", "kind": "Deployment",
                                "metadata": {"name": "web", "namespace": "ns"},
                                "spec": {"selector": {"matchLabels": {"app": "web"}}}})
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(reply.to_string())))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (url, posted)
}

fn change_cause(posted: &Mutex<Vec<Value>>) -> Vec<Option<String>> {
    posted
        .lock()
        .unwrap()
        .iter()
        .map(|o| {
            o.pointer("/metadata/annotations/kubernetes.io~1change-cause")
                .and_then(Value::as_str)
                .map(String::from)
        })
        .collect()
}

#[tokio::test]
async fn expose_records_the_command_on_the_service() {
    let (url, posted) = start().await;
    let client = ApiClient::new(&url, false, None).unwrap();
    for recorder in [
        Recorder::change_cause("kubectl expose"),
        Recorder::default(),
    ] {
        let options = ExposeOptions {
            recorder,
            args: vec!["deployment".into(), "web".into()],
            namespace: "ns".into(),
            port: "80".into(),
            ..Default::default()
        };
        expose::execute(&client, &options, &mut std::io::sink())
            .await
            .unwrap();
    }
    assert_eq!(
        change_cause(&posted),
        [Some("kubectl expose".to_string()), None]
    );
}
