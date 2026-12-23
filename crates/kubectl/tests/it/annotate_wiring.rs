//! `kubectl annotate` PATCH wiring (`kubectl/pkg/cmd/annotate/annotate.go` RunAnnotate):
//! the merge patch body, `fieldManager` defaulting to `kubectl-annotate` only when
//! the flag is omitted, and an explicit empty `--field-manager=` omitting the
//! query parameter (`Helper.Patch`, cli-runtime/pkg/resource/helper.go:256).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::annotate;
use kubernetes_rs_kubectl::commands::pair_command::PairArgs;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

/// One named object, as `kubectl annotate <type> <name> <changes>`.
async fn execute_with(
    client: &ApiClient,
    resource: &str,
    name: &str,
    namespace: &str,
    changes: &[String],
    opts: &PairArgs,
) -> anyhow::Result<()> {
    let mut a = opts.clone();
    a.args = [resource.to_string(), name.to_string()]
        .into_iter()
        .chain(changes.iter().cloned())
        .collect();
    a.namespace = namespace.to_string();
    annotate::execute(client, &a, &mut Vec::new()).await
}

async fn execute(
    client: &ApiClient,
    resource: &str,
    name: &str,
    namespace: &str,
    changes: &[String],
    overwrite: bool,
) -> anyhow::Result<()> {
    let opts = PairArgs {
        overwrite,
        dry_run: "none".into(),
        field_manager: "kubectl-annotate".into(),
        ..Default::default()
    };
    execute_with(client, resource, name, namespace, changes, &opts).await
}

fn discovery(path: &str) -> Option<Value> {
    let groups = match path {
        "/api" => json!([{"metadata": {"name": ""}, "versions": [{"version": "v1",
            "freshness": "Current", "resources": [{"resource": "pods", "scope": "Namespaced",
                "responseKind": {"group": "", "version": "v1", "kind": "Pod"},
                "singularResource": "pod", "verbs": ["get", "list", "patch"]}]}]}]),
        "/apis" => json!([]),
        _ => return None,
    };
    Some(json!({"apiVersion": "apidiscovery.k8s.io/v2",
        "kind": "APIGroupDiscoveryList", "items": groups}))
}

/// Returns the base URL and the recorded (method, path?query, body) triples.
async fn start() -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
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
                        let method = req.method().to_string();
                        let pq = req.uri().path_and_query().unwrap().to_string();
                        let req_path = &req.uri().path().to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        seen.lock().unwrap().push((
                            method,
                            pq,
                            String::from_utf8_lossy(&body).into_owned(),
                        ));
                        let v: Value = discovery(req_path).unwrap_or_else(|| {
                            json!({"apiVersion": "v1", "kind": "Pod",
                            "metadata": {"name": "p", "namespace": "ns",
                                         "resourceVersion": "7", "annotations": {"a": "b"}}})
                        });
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(200)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(v.to_string())))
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

fn patches(seen: &Seen) -> Vec<(String, String, String)> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|(m, _, _)| m == "PATCH")
        .cloned()
        .collect()
}

fn gets(seen: &Seen) -> usize {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "GET" && p.starts_with("/api/v1/"))
        .count()
}

#[tokio::test]
async fn default_manager_url_and_body() {
    let (url, seen) = start().await;
    let client = ApiClient::new(&url, false, None).unwrap();
    execute(&client, "pod", "p", "ns", &["x=y".to_string()], false)
        .await
        .unwrap();
    let p = patches(&seen);
    assert_eq!(p.len(), 1);
    assert_eq!(
        p[0].1,
        "/api/v1/namespaces/ns/pods/p?fieldManager=kubectl-annotate"
    );
    let body: Value = serde_json::from_str(&p[0].2).unwrap();
    assert_eq!(body, json!({"metadata": {"annotations": {"x": "y"}}}));
}

#[tokio::test]
async fn explicit_empty_field_manager_omits_parameter() {
    let (url, seen) = start().await;
    let client = ApiClient::new(&url, false, None).unwrap();
    let opts = PairArgs {
        dry_run: "none".into(),
        field_manager: String::new(),
        ..Default::default()
    };
    execute_with(&client, "pod", "p", "ns", &["x=y".to_string()], &opts)
        .await
        .unwrap();
    assert_eq!(patches(&seen)[0].1, "/api/v1/namespaces/ns/pods/p");
}

#[tokio::test]
async fn server_dry_run_and_resource_version_in_patch() {
    let (url, seen) = start().await;
    let client = ApiClient::new(&url, false, None).unwrap();
    let opts = PairArgs {
        dry_run: "server".into(),
        resource_version: "7".into(),
        field_manager: "mgr".into(),
        ..Default::default()
    };
    execute_with(&client, "pod", "p", "ns", &["x=y".to_string()], &opts)
        .await
        .unwrap();
    let p = patches(&seen);
    assert_eq!(
        p[0].1,
        "/api/v1/namespaces/ns/pods/p?dryRun=All&fieldManager=mgr"
    );
    let body: Value = serde_json::from_str(&p[0].2).unwrap();
    assert_eq!(body["metadata"]["resourceVersion"], "7");
    assert_eq!(body["metadata"]["annotations"]["x"], "y");
}

#[tokio::test]
async fn client_dry_run_and_list_do_not_patch() {
    for (dry_run, list, args) in [
        ("client", false, vec!["x=y".to_string()]),
        ("true", false, vec!["x=y".to_string()]),
        ("unchanged", false, vec!["x=y".to_string()]),
        ("none", true, vec![]),
        ("none", true, vec!["x=y".to_string()]),
    ] {
        let (url, seen) = start().await;
        let client = ApiClient::new(&url, false, None).unwrap();
        let opts = PairArgs {
            dry_run: dry_run.into(),
            list,
            field_manager: "kubectl-annotate".into(),
            ..Default::default()
        };
        execute_with(&client, "pod", "p", "ns", &args, &opts)
            .await
            .unwrap();
        assert!(patches(&seen).is_empty(), "{dry_run} list={list}");
        assert_eq!(gets(&seen), 1);
    }
}

#[tokio::test]
async fn invalid_dry_run_is_rejected() {
    let (url, _seen) = start().await;
    let client = ApiClient::new(&url, false, None).unwrap();
    let opts = PairArgs {
        dry_run: "bogus".into(),
        ..Default::default()
    };
    assert!(
        execute_with(&client, "pod", "p", "ns", &["x=y".to_string()], &opts)
            .await
            .is_err()
    );
}
