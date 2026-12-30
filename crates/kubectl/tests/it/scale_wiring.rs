//! Wiring of `kubectl scale` resource selection and output
//! (`kubectl/pkg/cmd/scale/scale.go` `RunScale`): `-f` manifests identify the
//! resources (`FilenameParam`), client dry-run scales nothing (scale.go:238-243),
//! `-o` is parsed up front (`PrintFlags.ToPrinter`) and `-f` cannot be mixed
//! with resource arguments (builder.go:1069). Driven against an in-process API
//! server.

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::scale::{execute, ScaleArgs};
use serde_json::{json, Value};
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http_body_util::{BodyExt, Full};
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
    fn client(&self) -> ApiClient {
        ApiClient::new(&self.url, false, None).unwrap()
    }
    fn writes(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|r| !r.starts_with("GET "))
            .cloned()
            .collect()
    }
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
                "responseKind": {"group": "apps", "version": "v1", "kind": "Deployment"},
                "singularResource": "deployment", "verbs": ["get", "list", "patch", "update"]}]}]}]})
        }
        (_, "/apis/apps/v1beta2") => {
            json!({"kind": "APIResourceList", "groupVersion": "apps/v1beta2",
            "resources": [{"name": "deployments", "kind": "Deployment", "namespaced": true},
                          {"name": "deployments/scale", "kind": "Scale", "namespaced": true}]})
        }
        (_, "/apis/apps/v1beta2/namespaces/ns/deployments/web/scale") => json!({
            "apiVersion": "autoscaling/v1", "kind": "Scale",
            "metadata": {"name": "web", "namespace": "ns", "resourceVersion": "5"},
            "spec": {"replicas": 3}, "status": {"replicas": 3}}),
        (_, "/apis/apps/v1/namespaces/ns/deployments/web/scale") => json!({
            "apiVersion": "autoscaling/v1", "kind": "Scale",
            "metadata": {"name": "web", "namespace": "ns", "resourceVersion": "5"},
            "spec": {"replicas": 3}, "status": {"replicas": 3}}),
        (_, "/apis/apps/v1/namespaces/ns/deployments/web") => json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "web", "namespace": "ns"}, "spec": {"replicas": 1}}),
        _ => {
            json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404, "reason": "NotFound"})
        }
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
                        let method = req.method().to_string();
                        let path = req.uri().path().to_string();
                        let _ = req.into_body().collect().await;
                        seen.lock().unwrap().push(format!("{method} {path}"));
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

fn manifest() -> tempfile::NamedTempFile {
    let mut f = tempfile::Builder::new().suffix(".yaml").tempfile().unwrap();
    writeln!(
        f,
        "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\n  namespace: ns\nspec:\n  replicas: 1"
    )
    .unwrap();
    f
}

fn args(filenames: Vec<String>) -> ScaleArgs {
    ScaleArgs {
        recorder: Default::default(),
        args: vec![],
        namespace: "default".into(),
        replicas: 5,
        current_replicas: -1,
        resource_version: String::new(),
        all: false,
        selector: None,
        timeout: Duration::ZERO,
        dry_run: None,
        filenames,
        recursive: false,
        kustomize: None,
        output: None,
    }
}

#[tokio::test]
async fn a_filename_identifies_the_resource_and_scales_it() {
    let m = start().await;
    let f = manifest();
    let a = args(vec![f.path().to_string_lossy().into_owned()]);
    execute(&m.client(), &a).await.unwrap();
    assert_eq!(
        m.writes(),
        vec!["PATCH /apis/apps/v1/namespaces/ns/deployments/web/scale"],
        "the file's namespace wins over the default and the scale subresource is patched"
    );
}

#[tokio::test]
async fn client_dry_run_with_a_filename_scales_nothing() {
    let m = start().await;
    let f = manifest();
    let mut a = args(vec![f.path().to_string_lossy().into_owned()]);
    a.dry_run = Some("client".into());
    a.output = Some("json".into());
    execute(&m.client(), &a).await.unwrap();
    assert!(m.writes().is_empty(), "{:?}", m.writes());
}

#[tokio::test]
async fn a_filename_cannot_be_combined_with_resource_arguments() {
    let m = start().await;
    let f = manifest();
    let mut a = args(vec![f.path().to_string_lossy().into_owned()]);
    a.args = vec!["deployment/web".into()];
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(
        err.contains("resource/name arguments cannot be provided when a path is specified"),
        "{err}"
    );
    assert!(m.writes().is_empty());
}

#[tokio::test]
async fn an_unknown_output_format_fails_before_any_request_writes() {
    let m = start().await;
    let mut a = args(vec![]);
    a.args = vec!["deployment/web".into()];
    a.output = Some("bogus".into());
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(err.contains("Unknown output format"), "{err}");
    assert!(m.writes().is_empty());
}

#[tokio::test]
async fn output_json_for_a_named_target_fetches_the_object_then_scales() {
    let m = start().await;
    let mut a = args(vec![]);
    a.args = vec!["deployment/web".into()];
    a.namespace = "ns".into();
    a.output = Some("json".into());
    execute(&m.client(), &a).await.unwrap();
    assert_eq!(
        m.writes(),
        vec!["PATCH /apis/apps/v1/namespaces/ns/deployments/web/scale"]
    );
    assert!(
        m.seen
            .lock()
            .unwrap()
            .contains(&"GET /apis/apps/v1/namespaces/ns/deployments/web".to_string()),
        "info.Object is retrieved (RetrieveLazy) so it can be printed"
    );
}

fn manifest_with(api_version: &str, labels: &str) -> tempfile::NamedTempFile {
    let mut f = tempfile::Builder::new().suffix(".yaml").tempfile().unwrap();
    writeln!(
        f,
        "apiVersion: {api_version}\nkind: Deployment\nmetadata:\n  name: web\n  namespace: ns\n  labels:\n    {labels}\nspec:\n  replicas: 1"
    )
    .unwrap();
    f
}

#[tokio::test]
async fn a_selector_filters_filename_targets() {
    // builder.go:1158-1164: LabelSelectorParam filters the path visitor.
    let m = start().await;
    let f = manifest_with("apps/v1", "env: dev");
    let mut a = args(vec![f.path().to_string_lossy().into_owned()]);
    a.selector = Some("env=prod".into());
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(err.contains("no objects passed to scale"), "{err}");
    assert!(m.writes().is_empty());

    a.selector = Some("env=dev".into());
    execute(&m.client(), &a).await.unwrap();
    assert_eq!(
        m.writes(),
        vec!["PATCH /apis/apps/v1/namespaces/ns/deployments/web/scale"]
    );
}

#[tokio::test]
async fn a_selector_cannot_be_combined_with_names() {
    // builder.go:908-913 (visitBySelector).
    let m = start().await;
    let mut a = args(vec![]);
    a.selector = Some("env=dev".into());
    a.args = vec!["deployment".into(), "web".into()];
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(
        err.contains("name cannot be provided when a selector is specified"),
        "{err}"
    );
    a.args = vec!["deployment/web".into()];
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(
        err.contains(
            "selectors and the all flag cannot be used when passing resource/name arguments"
        ),
        "{err}"
    );
    assert!(m.writes().is_empty());
}

#[tokio::test]
async fn the_manifest_api_version_must_be_served_and_is_used() {
    // RESTMapping(gk, version): an unserved version is "no matches for kind".
    let m = start().await;
    let f = manifest_with("apps/v1beta1", "env: dev");
    let a = args(vec![f.path().to_string_lossy().into_owned()]);
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(
        err.contains("no matches for kind \"Deployment\" in version \"apps/v1beta1\""),
        "{err}"
    );
    assert!(m.writes().is_empty());

    let f = manifest_with("apps/v1beta2", "env: dev");
    let a = args(vec![f.path().to_string_lossy().into_owned()]);
    execute(&m.client(), &a).await.unwrap();
    assert_eq!(
        m.writes(),
        vec!["PATCH /apis/apps/v1beta2/namespaces/ns/deployments/web/scale"]
    );
}

#[tokio::test]
async fn a_named_target_is_fetched_before_it_is_scaled() {
    // builder.go:1191 RetrieveLazy (requireObject): `Infos()` GETs the target
    // even for the default output.
    let m = start().await;
    let mut a = args(vec![]);
    a.args = vec!["deployment/web".into()];
    a.namespace = "ns".into();
    execute(&m.client(), &a).await.unwrap();
    let seen = m.seen.lock().unwrap().clone();
    let get = seen
        .iter()
        .position(|r| r == "GET /apis/apps/v1/namespaces/ns/deployments/web")
        .expect("target fetched");
    let patch = seen
        .iter()
        .position(|r| r.starts_with("PATCH "))
        .expect("scaled");
    assert!(get < patch, "{seen:?}");
}

#[tokio::test]
async fn a_missing_named_target_is_reported_and_nothing_is_scaled() {
    let m = start().await;
    let mut a = args(vec![]);
    a.args = vec!["deployment/ghost".into()];
    a.namespace = "ns".into();
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("not found") || err.contains("404"),
        "{err}"
    );
    assert!(m.writes().is_empty(), "{:?}", m.writes());
}

#[tokio::test]
async fn invalid_documents_do_not_stop_the_valid_ones_and_are_reported_after() {
    // `ContinueOnError` + `return infoErr` (scale.go RunScale).
    let m = start().await;
    let mut f = tempfile::Builder::new().suffix(".yaml").tempfile().unwrap();
    writeln!(
        f,
        "apiVersion: example.com/v1\nkind: Nope\nmetadata:\n  name: x\n---\napiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\n  namespace: ns\nspec:\n  replicas: 1"
    )
    .unwrap();
    let a = args(vec![f.path().to_string_lossy().into_owned()]);
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(err.contains("no matches for kind \"Nope\""), "{err}");
    assert_eq!(
        m.writes(),
        vec!["PATCH /apis/apps/v1/namespaces/ns/deployments/web/scale"],
        "the valid document was still scaled"
    );
}

#[tokio::test]
async fn output_wide_is_rejected_like_the_scale_print_flags() {
    // print_flags.go:161-171: no human-readable printer for scale.
    let m = start().await;
    let mut a = args(vec![]);
    a.args = vec!["deployment/web".into()];
    a.output = Some("wide".into());
    let err = execute(&m.client(), &a).await.unwrap_err().to_string();
    assert!(
        err.contains("unable to match a printer suitable for the output format \"wide\""),
        "{err}"
    );
    assert!(m.writes().is_empty());
}

/// `RunScale` records the command with a merge patch of the object
/// (scale.go:250).
#[tokio::test]
async fn record_patches_the_change_cause_after_scaling() {
    let m = start().await;
    let mut a = args(vec![]);
    a.args = vec!["deployment/web".into()];
    a.namespace = "ns".into();
    a.recorder = kubernetes_rs_kubectl::record::Recorder::change_cause("kubectl scale");
    execute(&m.client(), &a).await.unwrap();
    assert_eq!(
        m.writes(),
        vec![
            "PATCH /apis/apps/v1/namespaces/ns/deployments/web/scale",
            "PATCH /apis/apps/v1/namespaces/ns/deployments/web",
        ]
    );
}

/// `kubectl scale <args> --replicas=5` as a process, against the mock.
fn scale_cli(m: &Mock, args: &[&str]) -> std::process::Output {
    let home = tempfile::tempdir().unwrap();
    crate::kubectl()
        .args(["--server", &m.url, "scale", "--replicas=5"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("HOME", home.path())
        .output()
        .unwrap()
}

/// `cmdutil.AddFilenameOptionFlags` (scale.go `NewCmdScale`): `-k` names a
/// kustomization directory.
#[tokio::test(flavor = "multi_thread")]
async fn a_kustomization_directory_identifies_the_resource() {
    let m = start().await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("kustomization.yaml"),
        "resources:\n- deploy.yaml\n",
    )
    .unwrap();
    std::fs::copy(manifest().path(), dir.path().join("deploy.yaml")).unwrap();
    let out = scale_cli(&m, &["-k", dir.path().to_str().unwrap()]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        m.writes(),
        vec!["PATCH /apis/apps/v1/namespaces/ns/deployments/web/scale"]
    );
}

/// `-f` is a string slice (`AddJsonFilenameFlag`): commas separate files.
#[tokio::test(flavor = "multi_thread")]
async fn a_comma_separated_filename_list_names_every_file() {
    let m = start().await;
    let (a, b) = (manifest(), manifest());
    let list = format!("{},{}", a.path().display(), b.path().display());
    let out = scale_cli(&m, &["-f", &list]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(m.writes().len(), 2, "{:?}", m.writes());
}
