//! `kubectl cluster-info` (`kubectl/pkg/cmd/clusterinfo/clusterinfo.go`,
//! `Run`) against an in-process API server.

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::cluster_info::execute;
use serde_json::json;
use std::sync::{Arc, Mutex};

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// Serves `services` as every list; returns the URL and the requests seen.
async fn start(services: serde_json::Value) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let body = json!({"apiVersion": "v1", "kind": "ServiceList", "metadata": {},
        "items": services})
    .to_string();
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let (seen, body) = (seen2.clone(), body.clone());
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    seen.lock()
                        .unwrap()
                        .push(req.uri().path_and_query().unwrap().to_string());
                    let body = body.clone();
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(body)))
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
    (url, seen)
}

async fn run(url: &str, namespace: Option<&str>) -> String {
    let client = ApiClient::new(url, false, None).unwrap();
    let mut out = Vec::new();
    execute(&client, namespace, &mut out).await.unwrap();
    String::from_utf8(out).unwrap()
}

const TRAILER: &str =
    "\nTo further debug and diagnose cluster problems, use 'kubectl cluster-info dump'.\n";

#[tokio::test]
async fn lists_cluster_services_of_kube_system() {
    let services = json!([
        // The label names the service; the first port names the proxy target.
        {"metadata": {"name": "kube-dns", "namespace": "kube-system",
            "labels": {"kubernetes.io/name": "CoreDNS"}},
         "spec": {"ports": [{"name": "dns", "port": 53}, {"name": "metrics", "port": 9153}]}},
        // Port 443 and a port named https are guessed to be https.
        {"metadata": {"name": "dash", "namespace": "kube-system"},
         "spec": {"ports": [{"port": 443}]}},
        {"metadata": {"name": "tls", "namespace": "kube-system"},
         "spec": {"ports": [{"name": "https", "port": 8443}]}},
        // No port name, no scheme: the service name alone.
        {"metadata": {"name": "plain", "namespace": "kube-system"},
         "spec": {"ports": [{"port": 80}]}},
        // A load balancer: one URL per port, the hostname without an IP.
        {"metadata": {"name": "lb", "namespace": "kube-system"},
         "spec": {"ports": [{"port": 80}, {"port": 81}]},
         "status": {"loadBalancer": {"ingress": [{"hostname": "lb.example"}]}}},
    ]);
    let (url, seen) = start(services).await;

    let out = run(&url, None).await;

    let proxy = format!("{url}/api/v1/namespaces/kube-system/services");
    assert_eq!(
        out,
        format!(
            "Kubernetes control plane is running at {url}\n\
             CoreDNS is running at {proxy}/kube-dns:dns/proxy\n\
             dash is running at {proxy}/https:dash:/proxy\n\
             tls is running at {proxy}/https:tls:https/proxy\n\
             plain is running at {proxy}/plain/proxy\n\
             lb is running at http://lb.example:80 http://lb.example:81 \n\
             {TRAILER}"
        )
    );
    assert_eq!(
        *seen.lock().unwrap(),
        ["/api/v1/namespaces/kube-system/services?labelSelector=kubernetes.io%2Fcluster-service%3Dtrue"]
    );
}

#[tokio::test]
async fn namespace_flag_selects_the_namespace() {
    let (url, seen) = start(json!([])).await;

    let out = run(&url, Some("addons")).await;

    assert_eq!(
        out,
        format!("Kubernetes control plane is running at {url}\n{TRAILER}")
    );
    assert!(seen.lock().unwrap()[0].starts_with("/api/v1/namespaces/addons/services?"));
}
