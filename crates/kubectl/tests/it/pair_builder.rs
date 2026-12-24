//! `kubectl label` / `annotate` over the resource builder: `-l`, `--all`,
//! `-A`, `--field-selector`, `-f`, `--local`, `-o` and several resources
//! (`RunLabel` in label.go, `RunAnnotate` in annotate.go).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::pair_command::{get_resources_and_pairs, PairArgs};
use kubernetes_rs_kubectl::commands::{annotate, label};
use kubernetes_rs_kubectl::record::Recorder;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// (method, path?query, body)
type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

fn pod(name: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "ns", "labels": {"app": "x"}}})
}

fn route(path: &str) -> Value {
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": ""}, "versions": [{"version": "v1",
                "freshness": "Current", "resources": [{"resource": "pods", "scope": "Namespaced",
                    "responseKind": {"group": "", "version": "v1", "kind": "Pod"},
                    "singularResource": "pod", "verbs": ["get", "list", "patch"]},
                    {"resource": "services", "scope": "Namespaced",
                    "responseKind": {"group": "", "version": "v1", "kind": "Service"},
                    "singularResource": "service", "verbs": ["get", "list", "patch"]}]}]}]}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": []}),
        "/api/v1/pods" | "/api/v1/namespaces/ns/pods" => {
            json!({"apiVersion": "v1", "kind": "PodList", "items": [pod("a"), pod("b")]})
        }
        "/api/v1/namespaces/ns/pods/a" => pod("a"),
        "/api/v1/namespaces/ns/pods/b" => pod("b"),
        "/api/v1/namespaces/ns/services/a" => json!({"apiVersion": "v1", "kind": "Service",
            "metadata": {"name": "a", "namespace": "ns"}}),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

async fn start() -> (ApiClient, Seen) {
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
                        let path = req.uri().path().to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        seen.lock().unwrap().push((
                            method,
                            pq,
                            String::from_utf8_lossy(&body).into_owned(),
                        ));
                        let v = route(&path);
                        let code = v.get("code").and_then(Value::as_u64).unwrap_or(200);
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(code as u16)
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
    (ApiClient::new(&url, false, None).unwrap(), seen)
}

fn args(words: &[&str]) -> PairArgs {
    PairArgs {
        args: words.iter().map(|s| s.to_string()).collect(),
        namespace: "ns".into(),
        dry_run: "none".into(),
        field_manager: "kubectl-label".into(),
        ..Default::default()
    }
}

async fn run_label(client: &ApiClient, a: &PairArgs) -> anyhow::Result<String> {
    let mut out = Vec::new();
    label::execute(client, a, &mut out).await?;
    Ok(String::from_utf8(out).unwrap())
}

fn requests(seen: &Seen, method: &str) -> Vec<String> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|r| r.0 == method && r.1.starts_with("/api/v1/"))
        .map(|r| r.1.clone())
        .collect()
}

#[tokio::test]
async fn selectors_and_all_namespaces_list_then_patch_each() {
    let (client, seen) = start().await;
    let a = PairArgs {
        selector: Some("app=x".into()),
        field_selector: Some("spec.nodeName=n".into()),
        all_namespaces: true,
        ..args(&["pods", "tier=web"])
    };
    let out = run_label(&client, &a).await.unwrap();
    assert_eq!(out, "pod/a labeled\npod/b labeled\n");
    assert_eq!(
        requests(&seen, "GET"),
        ["/api/v1/pods?labelSelector=app=x&fieldSelector=spec.nodeName=n"]
    );
    assert_eq!(
        requests(&seen, "PATCH"),
        [
            "/api/v1/namespaces/ns/pods/a?fieldManager=kubectl-label",
            "/api/v1/namespaces/ns/pods/b?fieldManager=kubectl-label",
        ]
    );
}

#[tokio::test]
async fn several_names_and_a_missing_one() {
    let (client, seen) = start().await;
    let err = run_label(&client, &args(&["pods", "a", "gone", "b", "tier=web"]))
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "Error from server (NotFound): not found");
    assert_eq!(requests(&seen, "PATCH").len(), 2);
}

#[tokio::test]
async fn list_names_each_object() {
    let (client, seen) = start().await;
    let a = PairArgs {
        all: true,
        list: true,
        ..args(&["pods"])
    };
    assert_eq!(
        run_label(&client, &a).await.unwrap(),
        "Listing labels for Pod./a:\n app=x\nListing labels for Pod./b:\n app=x\n"
    );
    assert!(requests(&seen, "PATCH").is_empty());
}

#[tokio::test]
async fn local_files_need_no_server() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pod.json");
    std::fs::write(&file, pod("a").to_string()).unwrap();
    let (client, seen) = start().await;
    let a = PairArgs {
        local: true,
        filenames: vec![file.to_str().unwrap().into()],
        output: Some("jsonpath={.metadata.labels.tier}".into()),
        ..args(&["tier=web"])
    };
    assert_eq!(run_label(&client, &a).await.unwrap(), "web");
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_file_is_fetched_from_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pod.json");
    std::fs::write(&file, pod("a").to_string()).unwrap();
    let (client, seen) = start().await;
    let a = PairArgs {
        filenames: vec![file.to_str().unwrap().into()],
        resource_version: "3".into(),
        ..args(&["app-"])
    };
    // `--list` is off and the answer still has the label: the printed object
    // is the edited one.
    assert_eq!(run_label(&client, &a).await.unwrap(), "pod/a unlabeled\n");
    assert_eq!(requests(&seen, "GET"), ["/api/v1/namespaces/ns/pods/a"]);
}

#[tokio::test]
async fn record_annotates_the_change_cause() {
    let (client, seen) = start().await;
    let a = PairArgs {
        recorder: Recorder::change_cause("kubectl annotate pods a k=v"),
        ..args(&["pods", "a", "k=v"])
    };
    let mut out = Vec::new();
    annotate::execute(&client, &a, &mut out).await.unwrap();
    assert_eq!(out, b"pod/a annotated\n");
    let body = seen.lock().unwrap().last().unwrap().2.clone();
    assert!(body.contains("kubernetes.io/change-cause"), "{body}");
}

#[tokio::test]
async fn flag_checks() {
    let (client, _seen) = start().await;
    let base = || args(&["pods", "a", "k=v"]);
    for (a, want) in [
        (
            PairArgs { all: true, selector: Some("a=b".into()), ..base() },
            "cannot set --all and --selector at the same time",
        ),
        (
            PairArgs { all: true, field_selector: Some("a=b".into()), ..base() },
            "cannot set --all and --field-selector at the same time",
        ),
        (
            PairArgs { local: true, ..base() },
            "can only use local files by -f pod.yaml or --filename=pod.json when --local=true is set",
        ),
        (
            PairArgs { list: true, output: Some("yaml".into()), ..base() },
            "--list and --output may not be specified together",
        ),
        (
            PairArgs { all_namespaces: true, ..base() },
            "a resource cannot be retrieved by name across all namespaces",
        ),
        (
            PairArgs { resource_version: "1".into(), ..args(&["pods", "a", "b", "k=v"]) },
            "--resource-version may only be used with a single resource",
        ),
        (
            args(&["k=v"]),
            "one or more resources must be specified as <resource> <name> or <resource>/<name>",
        ),
    ] {
        assert_eq!(run_label(&client, &a).await.unwrap_err().to_string(), want);
    }
}

#[test]
fn resources_come_before_pairs() {
    let words: Vec<String> = ["pods", "a", "k=v", "b"].map(String::from).to_vec();
    assert_eq!(
        get_resources_and_pairs(&words, "label")
            .unwrap_err()
            .to_string(),
        "all resources must be specified before label changes: b"
    );
}

/// `normalizeMultipleResourcesArgs`: `pods,services a` is `pods/a services/a`.
#[tokio::test]
async fn several_types_with_a_name_are_each_resource() {
    let (client, seen) = start().await;
    let words = args(&["pods,services", "a", "k=v"]);
    assert_eq!(
        run_label(&client, &words).await.unwrap(),
        "pod/a labeled\nservice/a labeled\n"
    );
    let mut out = Vec::new();
    annotate::execute(&client, &words, &mut out).await.unwrap();
    assert_eq!(out, b"pod/a annotated\nservice/a annotated\n");
    assert_eq!(requests(&seen, "PATCH").len(), 4);

    let locked = PairArgs {
        resource_version: "1".into(),
        ..words
    };
    assert_eq!(
        run_label(&client, &locked).await.unwrap_err().to_string(),
        "--resource-version may only be used with a single resource"
    );
}

/// `ContinueOnError`: the services list fails (the mock serves none) and the
/// pods are still labeled.
#[tokio::test]
async fn a_failed_list_does_not_stop_the_other_types() {
    let (client, seen) = start().await;
    let a = PairArgs {
        all: true,
        ..args(&["services,pods", "k=v"])
    };
    let mut out = Vec::new();
    let err = label::execute(&client, &a, &mut out).await.unwrap_err();
    assert!(err.to_string().contains("not found"), "{err}");
    assert_eq!(out, b"pod/a labeled\npod/b labeled\n");
    assert_eq!(requests(&seen, "PATCH").len(), 2);
}

/// `ContinueOnError`: a file that does not parse does not stop the next one.
#[tokio::test]
async fn a_bad_file_does_not_stop_the_other_files() {
    let dir = tempfile::tempdir().unwrap();
    let bad = dir.path().join("bad.yaml");
    std::fs::write(&bad, "kind: [").unwrap();
    let good = dir.path().join("pod.json");
    std::fs::write(&good, pod("a").to_string()).unwrap();
    let (client, _) = start().await;
    let a = PairArgs {
        local: true,
        filenames: vec![bad.to_str().unwrap().into(), good.to_str().unwrap().into()],
        output: Some("jsonpath={.metadata.labels.tier}".into()),
        ..args(&["tier=web"])
    };
    let mut out = Vec::new();
    let err = label::execute(&client, &a, &mut out).await.unwrap_err();
    assert!(err.to_string().starts_with("error parsing"), "{err}");
    assert_eq!(out, b"web");
}
