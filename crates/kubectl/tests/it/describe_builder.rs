//! `kubectl describe` through the resource builder
//! (`pkg/cmd/describe/describe.go` `DescribeOptions.Run` and
//! `DescribeMatchingResources`): several names, `TYPE/NAME`, a bare type,
//! name prefixes, `-f`, and the `--show-events` / `--chunk-size` flags.

use serde_json::{json, Value};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

static FIRST_GHOST: AtomicBool = AtomicBool::new(true);

fn object(namespace: &str, name: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": name, "namespace": namespace, "uid": name}})
}

fn route(pq: &str) -> Value {
    let path = pq.split('?').next().unwrap();
    let list = |items: Vec<Value>| json!({"apiVersion": "v1", "kind": "ConfigMapList", "metadata": {}, "items": items});
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": ""}, "versions": [{"version": "v1", "freshness": "Current",
              "resources": [{"resource": "configmaps", "scope": "Namespaced",
                "responseKind": {"group": "", "version": "v1", "kind": "ConfigMap"},
                "singularResource": "configmap", "verbs": ["get", "list"]}]}]}]}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": "autoscaling"}, "versions": [{"version": "v2",
              "freshness": "Current", "resources": [{"resource": "horizontalpodautoscalers",
                "scope": "Namespaced", "responseKind": {"group": "autoscaling", "version": "v2",
                  "kind": "HorizontalPodAutoscaler"},
                "singularResource": "horizontalpodautoscaler", "verbs": ["get", "list"]}]}]}]}),
        // The HPA is there for the builder's get only.
        "/apis/autoscaling/v2/namespaces/ns/horizontalpodautoscalers/ghost"
            if FIRST_GHOST.swap(false, Ordering::SeqCst) =>
        {
            json!({"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
                "metadata": {"name": "ghost", "namespace": "ns"}, "spec": {}, "status": {}})
        }
        "/api/v1/namespaces/ns/configmaps" => list(vec![
            object("ns", "web-a"),
            object("ns", "web-b"),
            object("ns", "other"),
        ]),
        "/api/v1/namespaces/empty/configmaps" => list(vec![]),
        "/api/v1/namespaces/ns/configmaps/web-a" => object("ns", "web-a"),
        "/api/v1/namespaces/ns/configmaps/web-b" => object("ns", "web-b"),
        "/api/v1/namespaces/ns/configmaps/other" => object("ns", "other"),
        "/api/v1/namespaces/ns/events" => {
            json!({"apiVersion": "v1", "kind": "EventList", "metadata": {}, "items": []})
        }
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "configmaps \"web\" not found"}),
    }
}

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<String>>>,
}

impl Mock {
    fn paths(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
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
                        let pq = req
                            .uri()
                            .path_and_query()
                            .map(|p| p.to_string())
                            .unwrap_or_default();
                        let _ = req.into_body().collect().await;
                        seen.lock().unwrap().push(pq.clone());
                        let v = route(&pq);
                        let code = if v["kind"] == "Status" { 404 } else { 200 };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(code)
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
    Mock { url, seen }
}

async fn describe(namespace: &str, args: &[&str]) -> (bool, String, String, Vec<String>) {
    let m = start().await;
    let mut command = Command::new(env!("CARGO_BIN_EXE_kubectl"));
    command
        .env("KUBECONFIG", "/dev/null")
        .args(["--server", &m.url, "-n", namespace, "describe"])
        .args(args);
    let out = tokio::task::spawn_blocking(move || command.output().unwrap())
        .await
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        m.paths(),
    )
}

fn names(stdout: &str) -> Vec<&str> {
    stdout
        .lines()
        .filter_map(|l| l.strip_prefix("Name:"))
        .map(str::trim)
        .collect()
}

#[tokio::test]
async fn several_names_and_type_slash_name() {
    for args in [
        &["configmaps", "web-a", "other"][..],
        &["configmap/web-a", "configmap/other"][..],
    ] {
        let (ok, stdout, stderr, _) = describe("ns", args).await;
        assert!(ok, "{stderr}");
        assert_eq!(names(&stdout), ["web-a", "other"], "{stdout}");
    }
}

#[tokio::test]
async fn a_bare_type_describes_everything_in_chunks() {
    let (ok, stdout, stderr, seen) = describe("ns", &["configmaps", "--chunk-size=7"]).await;
    assert!(ok, "{stderr}");
    assert_eq!(names(&stdout), ["web-a", "web-b", "other"], "{stdout}");
    assert!(
        seen.iter()
            .any(|p| p.starts_with("/api/v1/namespaces/ns/configmaps?") && p.contains("limit=7")),
        "{seen:?}"
    );

    let (ok, stdout, stderr, _) = describe("empty", &["configmaps"]).await;
    assert!(ok, "{stderr}");
    assert!(stdout.is_empty(), "{stdout}");
    assert!(
        stderr.contains("No resources found in empty namespace."),
        "{stderr}"
    );
}

#[tokio::test]
async fn an_unknown_name_is_a_prefix() {
    let (ok, stdout, stderr, _) = describe("ns", &["configmaps", "web"]).await;
    assert!(ok, "{stderr}");
    assert_eq!(names(&stdout), ["web-a", "web-b"], "{stdout}");

    let (ok, _, stderr, _) = describe("ns", &["configmaps", "nope"]).await;
    assert!(!ok);
    assert!(stderr.contains("NotFound"), "{stderr}");
}

#[tokio::test]
async fn only_the_named_object_missing_makes_a_prefix() {
    // HorizontalPodAutoscaler's describer does its own gets.
    let (ok, stdout, stderr, seen) = describe("ns", &["horizontalpodautoscalers", "ghost"]).await;
    assert!(!ok, "{stdout}");
    assert!(stderr.contains("NotFound"), "{stderr}");
    let lists = seen
        .iter()
        .filter(|p| {
            p.split('?')
                .next()
                .unwrap()
                .ends_with("/horizontalpodautoscalers")
        })
        .count();
    assert_eq!(lists, 0, "{seen:?}");
}

#[tokio::test]
async fn filename_and_show_events() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(
        &file,
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: other\n  namespace: ns\n",
    )
    .unwrap();
    let file = file.to_str().unwrap();
    let (ok, stdout, stderr, seen) = describe("ns", &["-f", file]).await;
    assert!(ok, "{stderr}");
    assert_eq!(names(&stdout), ["other"], "{stdout}");
    assert!(seen.iter().any(|p| p.contains("/events")), "{seen:?}");

    let (ok, _, stderr, seen) = describe("ns", &["-f", file, "--show-events=false"]).await;
    assert!(ok, "{stderr}");
    assert!(!seen.iter().any(|p| p.contains("/events")), "{seen:?}");
}

#[tokio::test]
async fn nothing_to_describe_is_an_error() {
    let (ok, _, stderr, _) = describe("ns", &[]).await;
    assert!(!ok);
    assert!(
        stderr.contains("You must specify the type of resource to describe."),
        "{stderr}"
    );
}
