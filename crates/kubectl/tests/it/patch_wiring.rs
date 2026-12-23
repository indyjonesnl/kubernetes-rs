//! Wiring of `kubectl patch` (`kubectl/pkg/cmd/patch/patch.go`): the flags of
//! `NewCmdPatch`, `PatchOptions.Validate` and `RunPatch`, driven against an
//! in-process API server.

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::patch::{execute, PatchArgs};
use kubernetes_rs_kubectl::record::Recorder;
use serde_json::{json, Value};
use std::io::Write;
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// (method, path?query, content-type, body)
type Seen = Arc<Mutex<Vec<(String, String, String, String)>>>;

struct Mock {
    url: String,
    seen: Seen,
}

impl Mock {
    async fn run(&self, a: &PatchArgs) -> anyhow::Result<String> {
        let client = ApiClient::new(&self.url, false, None).unwrap();
        let mut out = Vec::new();
        execute(&client, a, &mut out).await?;
        Ok(String::from_utf8(out).unwrap())
    }

    fn patches(&self) -> Vec<(String, String, String, String)> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.0 == "PATCH")
            .cloned()
            .collect()
    }
}

fn deployment(name: &str, replicas: u32) -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "namespace": "ns",
                     "managedFields": [{"manager": "x"}]},
        "spec": {"replicas": replicas}})
}

fn route(method: &str, path: &str) -> Value {
    match (method, path) {
        (_, "/api") => {
            json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": ""}, "versions": [{"version": "v1", "freshness": "Current",
              "resources": []}]}]})
        }
        (_, "/apis") => {
            json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": "apps"}, "versions": [{"version": "v1", "freshness": "Current",
              "resources": [{"resource": "deployments", "scope": "Namespaced",
                "shortNames": ["deploy"],
                "responseKind": {"group": "apps", "version": "v1", "kind": "Deployment"},
                "singularResource": "deployment", "verbs": ["get", "list", "patch", "update"]}]}]}]})
        }
        ("GET", "/apis/apps/v1/namespaces/ns/deployments/web") => deployment("web", 1),
        ("GET", "/apis/apps/v1/namespaces/ns/deployments/api") => deployment("api", 1),
        // `web` changes, `api` already has the patched value.
        ("PATCH", "/apis/apps/v1/namespaces/ns/deployments/web") => deployment("web", 2),
        ("PATCH", "/apis/apps/v1/namespaces/ns/deployments/api") => deployment("api", 1),
        (_, "/apis/apps/v1/namespaces/ns/deployments/web/scale") => json!({
            "apiVersion": "autoscaling/v1", "kind": "Scale",
            "metadata": {"name": "web", "namespace": "ns"},
            "spec": {"replicas": if method == "GET" { 1 } else { 2 }}}),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
                    "reason": "NotFound", "message": "not found"}),
    }
}

async fn start() -> Mock {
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
                        let ct = req
                            .headers()
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        seen.lock().unwrap().push((
                            method.clone(),
                            pq,
                            ct,
                            String::from_utf8_lossy(&body).into_owned(),
                        ));
                        let v = route(&method, &path);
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

fn args(resources: &[&str], patch: &str) -> PatchArgs {
    PatchArgs {
        args: resources.iter().map(|s| s.to_string()).collect(),
        namespace: "ns".into(),
        patch: Some(patch.to_string()),
        ..PatchArgs::default()
    }
}

fn manifest(replicas: u32) -> tempfile::NamedTempFile {
    let mut f = tempfile::Builder::new().suffix(".yaml").tempfile().unwrap();
    writeln!(
        f,
        "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\n  namespace: ns\nspec:\n  replicas: {replicas}"
    )
    .unwrap();
    f
}

#[tokio::test]
async fn type_slash_name_patches_strategically_with_yaml() {
    let m = start().await;
    let out = m
        .run(&args(&["deploy/web"], "spec:\n  replicas: 2"))
        .await
        .unwrap();
    assert_eq!(out, "deployment.apps/web patched\n");
    let p = m.patches();
    assert_eq!(
        p[0].1,
        "/apis/apps/v1/namespaces/ns/deployments/web?fieldManager=kubectl-patch"
    );
    assert_eq!(p[0].2, "application/strategic-merge-patch+json");
    let body: Value = serde_json::from_str(&p[0].3).unwrap();
    assert_eq!(body, json!({"spec": {"replicas": 2}}));
}

#[tokio::test]
async fn several_names_report_change_and_no_change() {
    let m = start().await;
    let mut a = args(&["deployment", "web", "api"], r#"{"spec":{"replicas":2}}"#);
    a.patch_type = "MERGE".into();
    let out = m.run(&a).await.unwrap();
    assert_eq!(
        out,
        "deployment.apps/web patched\ndeployment.apps/api patched (no change)\n"
    );
    assert_eq!(m.patches()[0].2, "application/merge-patch+json");
}

#[tokio::test]
async fn failing_object_does_not_stop_the_others() {
    let m = start().await;
    let err = m
        .run(&args(&["deployment", "gone", "web"], "{}"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("not found"), "{err}");
    assert_eq!(m.patches().len(), 1);
}

#[tokio::test]
async fn server_dry_run_field_manager_and_subresource() {
    let m = start().await;
    let mut a = args(&["deployment/web"], r#"{"spec":{"replicas":2}}"#);
    a.dry_run = "server".into();
    a.field_manager = "me".into();
    a.subresource = "scale".into();
    let out = m.run(&a).await.unwrap();
    assert_eq!(out, "scale.autoscaling/web patched (server dry run)\n");
    assert_eq!(
        m.patches()[0].1,
        "/apis/apps/v1/namespaces/ns/deployments/web/scale?dryRun=All&fieldManager=me"
    );
}

#[tokio::test]
async fn client_dry_run_patches_locally() {
    let m = start().await;
    let mut a = args(&["deployment/web"], r#"{"spec":{"replicas":7}}"#);
    a.dry_run = "client".into();
    a.output = Some("json".into());
    let out = m.run(&a).await.unwrap();
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["spec"]["replicas"], 7);
    assert!(v["metadata"].get("managedFields").is_none(), "{out}");
    assert!(m.patches().is_empty());
}

#[tokio::test]
async fn filename_identifies_the_resource() {
    let m = start().await;
    let f = manifest(1);
    let mut a = args(&[], r#"{"spec":{"replicas":2}}"#);
    a.filenames = vec![f.path().display().to_string()];
    a.output = Some("name".into());
    let out = m.run(&a).await.unwrap();
    assert_eq!(out, "deployment.apps/web\n");
    assert_eq!(m.patches().len(), 1);
}

#[tokio::test]
async fn filename_namespace_must_match_an_explicit_namespace() {
    let m = start().await;
    let f = manifest(1);
    let mut a = args(&[], "{}");
    a.filenames = vec![f.path().display().to_string()];
    a.namespace = "other".into();
    a.enforce_namespace = true;
    let err = m.run(&a).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "the namespace from the provided object \"ns\" does not match the namespace \"other\". You must pass '--namespace=ns' to perform this operation."
    );
    assert!(m.patches().is_empty());
}

#[tokio::test]
async fn local_patches_the_file_without_the_server() {
    let m = start().await;
    let f = manifest(1);
    let mut a = args(
        &[],
        r#"[{"op":"replace","path":"/spec/replicas","value":9}]"#,
    );
    a.filenames = vec![f.path().display().to_string()];
    a.local = true;
    a.patch_type = "json".into();
    a.output = Some("yaml".into());
    let out = m.run(&a).await.unwrap();
    assert!(out.contains("replicas: 9"), "{out}");
    assert!(m.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn validation_messages() {
    let m = start().await;
    let mut both = args(&["deployment/web"], "{}");
    both.patch_file = Some("f".into());
    let mut none = args(&["deployment/web"], "{}");
    none.patch = None;
    let mut local_args = args(&["deployment/web"], "{}");
    local_args.local = true;
    let mut local_server = args(&[], "{}");
    local_server.local = true;
    local_server.dry_run = "server".into();
    let mut bad_type = args(&["deployment/web"], "{}");
    bad_type.patch_type = "apply".into();
    let mut no_objects = args(&[], "{}");
    no_objects.local = true;
    for (a, want) in [
        (both, "cannot specify --patch and --patch-file together"),
        (
            none,
            "must specify --patch or --patch-file containing the contents of the patch",
        ),
        (local_args, "cannot specify --local and server resources"),
        (
            local_server,
            "cannot specify --local and --dry-run=server - did you mean --dry-run=client?",
        ),
        (
            bad_type,
            "--type must be one of [json merge strategic], not \"apply\"",
        ),
        (no_objects, "no objects passed to patch"),
    ] {
        assert_eq!(m.run(&a).await.unwrap_err().to_string(), want);
    }
    assert!(m.patches().is_empty());
}

/// `RunPatch` records the command with a second merge patch (patch.go:268).
#[tokio::test]
async fn record_sends_a_second_merge_patch() {
    let mock = start().await;
    let a = PatchArgs {
        args: vec!["deploy/web".into()],
        namespace: "ns".into(),
        patch: Some(r#"{"spec":{"replicas":2}}"#.into()),
        recorder: Recorder::change_cause("kubectl patch deploy/web --record=true"),
        ..PatchArgs::default()
    };
    let out = mock.run(&a).await.unwrap();
    assert_eq!(out, "deployment.apps/web patched\n");
    let patches = mock.patches();
    assert_eq!(patches.len(), 2);
    assert_eq!(patches[1].2, "application/merge-patch+json");
    assert_eq!(patches[1].1, patches[0].1);
    assert_eq!(
        serde_json::from_str::<Value>(&patches[1].3).unwrap(),
        json!({"metadata": {"annotations":
            {"kubernetes.io/change-cause": "kubectl patch deploy/web --record=true"}}})
    );
}
