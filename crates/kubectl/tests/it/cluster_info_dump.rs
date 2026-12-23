//! `kubectl cluster-info dump` (`kubectl/pkg/cmd/clusterinfo/clusterinfo_dump.go`)
//! against an in-process API server.

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::cluster_info::{dump, DumpArgs};
use serde_json::json;
use std::sync::{Arc, Mutex};

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<String>>>,
}

impl Mock {
    async fn dump(&self, a: &DumpArgs) -> String {
        let client = ApiClient::new(&self.url, false, None).unwrap();
        let mut out = Vec::new();
        dump(&client, a, &mut out).await.unwrap();
        String::from_utf8(out).unwrap()
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

/// (status, body)
fn route(path: &str) -> (u16, String) {
    if path == "/api/v1/namespaces/ns/pods/web/log?container=init" {
        return (200, "starting\n".into());
    }
    if path.contains("/log?") {
        let status = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
            "code": 400, "reason": "BadRequest", "message": "container is waiting"});
        return (400, status.to_string());
    }
    let items = match path {
        "/api/v1/namespaces/ns/pods" => json!([{"metadata": {"name": "web",
            "managedFields": [{"manager": "x"}]},
            "spec": {"initContainers": [{"name": "init"}], "containers": [{"name": "app"}]}}]),
        "/api/v1/namespaces" => json!([{"metadata": {"name": "a"}}, {"metadata": {"name": "b"}}]),
        "/api/v1/nodes" => json!([{"metadata": {"name": "n1"}}]),
        _ => json!([]),
    };
    (200, json!({"metadata": {}, "items": items}).to_string())
}

async fn start() -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let seen = seen2.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let seen = seen.clone();
                    async move {
                        let pq = req.uri().path_and_query().unwrap().to_string();
                        seen.lock().unwrap().push(pq.clone());
                        let (code, body) = route(&pq);
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(code)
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
    Mock { url, seen }
}

fn args() -> DumpArgs {
    DumpArgs {
        namespace: "ns".into(),
        ..DumpArgs::default()
    }
}

#[tokio::test]
async fn dumps_nodes_then_kube_system_and_the_current_namespace() {
    let mock = start().await;
    let out = mock.dump(&args()).await;
    let mut expected = vec!["/api/v1/nodes".to_string()];
    for ns in ["kube-system", "ns"] {
        for r in [
            "api/v1/namespaces/NS/events",
            "api/v1/namespaces/NS/replicationcontrollers",
            "api/v1/namespaces/NS/services",
            "apis/apps/v1/namespaces/NS/daemonsets",
            "apis/apps/v1/namespaces/NS/deployments",
            "apis/apps/v1/namespaces/NS/replicasets",
            "api/v1/namespaces/NS/pods",
        ] {
            expected.push(format!("/{}", r.replace("NS", ns)));
        }
    }
    expected.push("/api/v1/namespaces/ns/pods/web/log?container=init".into());
    expected.push("/api/v1/namespaces/ns/pods/web/log?container=app".into());
    assert_eq!(mock.seen(), expected);
    assert!(out.starts_with("{\n    \"apiVersion\": \"v1\",\n"), "{out}");
    assert!(out.contains("\"kind\": \"NodeList\""), "{out}");
    assert!(!out.contains("managedFields"), "{out}");
    assert!(
        out.contains(
            "==== START logs for container init of pod ns/web ====\nstarting\n\
             ==== END logs for container init of pod ns/web ====\n\
             ==== START logs for container app of pod ns/web ====\nRequest log error: "
        ),
        "{out}"
    );
    assert!(out.contains("container is waiting"), "{out}");
    assert!(!out.contains("Cluster info dumped to"), "{out}");
}

#[tokio::test]
async fn output_directory_gets_one_file_per_list_and_pod() {
    let mock = start().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap().to_string();
    let a = DumpArgs {
        output: Some("yaml".into()),
        output_directory: root.clone(),
        namespaces: vec!["ns".into()],
        ..args()
    };
    let out = mock.dump(&a).await;
    assert_eq!(out, format!("Cluster info dumped to {root}\n"));
    let read = |f: &str| std::fs::read_to_string(dir.path().join(f)).unwrap();
    assert!(read("nodes.yaml").starts_with("apiVersion: v1\n"));
    // `YAMLPrinter` separates everything after its first object.
    assert!(read("ns/events.yaml").starts_with("---\napiVersion: v1\n"));
    for f in [
        "replication-controllers",
        "services",
        "daemonsets",
        "deployments",
        "replicasets",
        "pods",
    ] {
        assert!(dir.path().join(format!("ns/{f}.yaml")).exists(), "{f}");
    }
    assert!(read("ns/web/logs.txt").contains("starting\n"));
}

#[tokio::test]
async fn all_namespaces_overrides_namespaces() {
    let mock = start().await;
    let a = DumpArgs {
        all_namespaces: true,
        namespaces: vec!["ignored".into()],
        ..args()
    };
    mock.dump(&a).await;
    let seen = mock.seen();
    assert!(seen.contains(&"/api/v1/namespaces/a/pods".to_string()));
    assert!(seen.contains(&"/api/v1/namespaces/b/pods".to_string()));
    assert!(!seen.iter().any(|p| p.contains("ignored")), "{seen:?}");
}
