//! HTTP-level tests for `kubectl replace --dry-run|--force|--timeout`
//! (`crates/kubectl/src/commands/replace.rs`), driven against an in-process
//! API server. Cases follow upstream's
//! `staging/src/k8s.io/kubectl/pkg/cmd/replace/replace.go` (`Run`,
//! `forceReplace`) and `replace_test.go`.

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::delete::CascadeStrategy;
use kubernetes_rs_kubectl::commands::replace::{
    execute_str, validate_options, validate_raw, ReplaceOptions,
};
use kubernetes_rs_kubectl::resource_builder::Aggregate;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

/// (method, path-and-query, body)
type Seen = (String, String, String);
type Handler = Arc<dyn Fn(&str, &str, &str) -> (u16, Value) + Send + Sync>;

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Mock {
    fn client(&self) -> ApiClient {
        ApiClient::new(&self.url, false, None).unwrap()
    }
    /// Non-discovery requests, as "METHOD path".
    fn calls(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, p, _)| p != "/api" && p != "/apis" && !p.starts_with("/openapi"))
            .map(|(m, p, _)| format!("{m} {p}"))
            .collect()
    }
    fn bodies(&self, method: &str) -> Vec<Value> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == method)
            .map(|(_, _, b)| serde_json::from_str(b).unwrap())
            .collect()
    }
}

async fn start(handler: Handler) -> Mock {
    start_with(handler, true).await
}

/// With `validates`, the OpenAPI document lists `fieldValidation`; without it
/// `handler` answers the `/openapi` paths.
async fn start_with(handler: Handler, validates: bool) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let handler = handler.clone();
            let seen = seen2.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let handler = handler.clone();
                    let seen = seen.clone();
                    async move {
                        let method = req.method().to_string();
                        let pq = req
                            .uri()
                            .path_and_query()
                            .map(|p| p.to_string())
                            .unwrap_or_default();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let body = String::from_utf8_lossy(&body).to_string();
                        seen.lock()
                            .unwrap()
                            .push((method.clone(), pq.clone(), body.clone()));
                        let (code, v) = match pq.as_str() {
                            "/api" => (200, discovery()),
                            "/apis" => (
                                200,
                                json!({"apiVersion": "apidiscovery.k8s.io/v2",
                                  "kind": "APIGroupDiscoveryList", "items": []}),
                            ),
                            p => match crate::openapi_mock::openapi(p).filter(|_| validates) {
                                Some(doc) => (200, serde_json::from_str(&doc).unwrap()),
                                None => handler(&method, &pq, &body),
                            },
                        };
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

fn discovery() -> Value {
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
      "items": [{"metadata": {"name": ""}, "versions": [{"version": "v1", "freshness": "Current",
        "resources": [
          {"resource": "pods", "scope": "Namespaced",
           "responseKind": {"group": "", "version": "v1", "kind": "Pod"},
           "singularResource": "pod", "verbs": ["get", "list"]},
          {"resource": "configmaps", "scope": "Namespaced",
           "responseKind": {"group": "", "version": "v1", "kind": "ConfigMap"},
           "singularResource": "configmap", "verbs": ["get", "list"]},
          {"resource": "namespaces", "scope": "Cluster",
           "responseKind": {"group": "", "version": "v1", "kind": "Namespace"},
           "singularResource": "namespace", "verbs": ["get", "list"]}]}]}]})
}

fn status(code: u16, reason: &str, message: &str) -> Value {
    json!({"kind":"Status","apiVersion":"v1","status":"Failure","message":message,
           "reason":reason,"code":code})
}

fn ok_obj() -> Value {
    json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "default"}})
}

const POD: &str = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\n  namespace: default\n";
const POD_Q: &str = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: q\n";

fn opts() -> ReplaceOptions {
    ReplaceOptions {
        dry_run: "none".into(),
        namespace: "default".into(),
        ..Default::default()
    }
}

async fn run(m: &Mock, yaml: &str, o: &ReplaceOptions) -> (anyhow::Result<()>, Vec<String>) {
    let mut lines = Vec::new();
    let r = execute_str(&m.client(), yaml, "pod.yaml", o, &mut |l| lines.push(l)).await;
    (r, lines)
}

/// A server where the named paths exist until deleted. `gets_before_gone`
/// GETs after the DELETE still return the object (graceful termination).
fn stateful(existing: &[&str], gets_before_gone: usize) -> Handler {
    let state: Arc<Mutex<std::collections::HashMap<String, Option<usize>>>> = Arc::new(Mutex::new(
        existing.iter().map(|p| (p.to_string(), None)).collect(),
    ));
    Arc::new(move |method, pq, body| {
        let path = pq.split('?').next().unwrap().to_string();
        let mut st = state.lock().unwrap();
        match method {
            "DELETE" => match st.get_mut(&path) {
                Some(slot) => {
                    *slot = Some(0);
                    (200, ok_obj())
                }
                None => (404, status(404, "NotFound", "not found")),
            },
            "GET" => match st.get_mut(&path) {
                Some(None) => (200, ok_obj()),
                Some(Some(n)) if *n < gets_before_gone => {
                    *n += 1;
                    (200, ok_obj())
                }
                Some(Some(_)) => {
                    st.remove(&path);
                    (404, status(404, "NotFound", "not found"))
                }
                None => (404, status(404, "NotFound", "not found")),
            },
            "POST" => (201, serde_json::from_str(body).unwrap()),
            _ => (200, ok_obj()),
        }
    })
}

#[tokio::test]
async fn plain_replace_puts_each_object() {
    let m = start(echo()).await;
    let (r, out) = run(&m, &format!("{POD}---\n{POD_Q}"), &opts()).await;
    r.unwrap();
    assert_eq!(
        m.calls(),
        [
            "PUT /api/v1/namespaces/default/pods/p?fieldManager=kubectl-replace",
            "PUT /api/v1/namespaces/default/pods/q?fieldManager=kubectl-replace"
        ]
    );
    assert_eq!(out, ["pod/p replaced", "pod/q replaced"]);
}

#[tokio::test]
async fn client_dry_run_makes_no_mutating_request() {
    let m = start(Arc::new(|_, _, _| (500, json!({})))).await;
    let o = ReplaceOptions {
        dry_run: "client".into(),
        ..opts()
    };
    let (r, out) = run(&m, POD, &o).await;
    r.unwrap();
    assert!(m.calls().is_empty(), "{:?}", m.calls());
    assert_eq!(out, ["pod/p replaced (dry run)"]);
}

#[tokio::test]
async fn client_dry_run_surfaces_validation_errors_and_prints_only_valid() {
    let m = start(Arc::new(|_, _, _| (500, json!({})))).await;
    let o = ReplaceOptions {
        dry_run: "client".into(),
        ..opts()
    };
    // No kind, unknown kind, no name, then a valid object (ContinueOnError).
    let yaml = format!(
        "apiVersion: v1\nmetadata:\n  name: a\n---\napiVersion: v1\nkind: Nope\nmetadata:\n  name: b\n---\napiVersion: v1\nkind: Pod\nmetadata: {{}}\n---\n{POD}"
    );
    let (r, out) = run(&m, &yaml, &o).await;
    let err = r.unwrap_err().to_string();
    assert!(err.contains("Object 'Kind' is missing"), "{err}");
    assert!(err.contains("no matches for kind \"Nope\""), "{err}");
    assert!(err.contains("resource name may not be empty"), "{err}");
    assert_eq!(out, ["pod/p replaced (dry run)"]);
    assert!(m.calls().is_empty());
}

#[tokio::test]
async fn server_dry_run_puts_with_dry_run_all() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let o = ReplaceOptions {
        dry_run: "server".into(),
        ..opts()
    };
    let (r, out) = run(&m, POD, &o).await;
    r.unwrap();
    assert_eq!(
        m.calls(),
        ["PUT /api/v1/namespaces/default/pods/p?fieldManager=kubectl-replace&dryRun=All"]
    );
    assert_eq!(out, ["pod/p replaced (server dry run)"]);
}

#[tokio::test]
async fn server_dry_run_failure_is_reported_and_not_printed() {
    let m = start(Arc::new(|_, _, _| {
        (422, status(422, "Invalid", "Pod \"p\" is invalid"))
    }))
    .await;
    let o = ReplaceOptions {
        dry_run: "server".into(),
        ..opts()
    };
    let (r, out) = run(&m, POD, &o).await;
    let err = r.unwrap_err();
    assert_eq!(
        err.to_string(),
        "Error from server (Invalid): error when replacing \"pod.yaml\": Pod \"p\" is invalid"
    );
    assert!(kubernetes_rs_client::api_status::is_invalid(&err));
    assert!(out.is_empty());
}

#[tokio::test]
async fn namespace_mismatch_with_enforced_namespace_is_rejected() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let o = ReplaceOptions {
        namespace: "other".into(),
        enforce_namespace: true,
        ..opts()
    };
    let (r, _) = run(&m, POD, &o).await;
    let err = r.unwrap_err().to_string();
    assert!(
        err.contains("does not match the namespace \"other\""),
        "{err}"
    );
    assert!(m.calls().is_empty());
}

#[tokio::test]
async fn default_namespace_applies_when_object_has_none() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let o = ReplaceOptions {
        namespace: "team".into(),
        ..opts()
    };
    let (r, _) = run(&m, POD_Q, &o).await;
    r.unwrap();
    assert_eq!(
        m.calls(),
        ["PUT /api/v1/namespaces/team/pods/q?fieldManager=kubectl-replace"]
    );
}

#[tokio::test]
async fn force_existing_deletes_waits_then_creates() {
    let p = "/api/v1/namespaces/default/pods/p";
    let m = start(stateful(&[p], 2)).await;
    let o = ReplaceOptions {
        force: true,
        timeout: Duration::from_secs(20),
        ..opts()
    };
    let started = Instant::now();
    let (r, out) = run(&m, POD, &o).await;
    r.unwrap();
    let calls = m.calls();
    assert_eq!(calls[0], format!("DELETE {p}"));
    // `--grace-period` is -1 and `--cascade` background unless given.
    assert_eq!(
        m.bodies("DELETE")[0],
        json!({"kind": "DeleteOptions", "apiVersion": "v1", "propagationPolicy": "Background"})
    );
    assert!(calls[1..calls.len() - 1]
        .iter()
        .all(|c| c == &format!("GET {p}")));
    assert_eq!(
        calls.last().unwrap(),
        "POST /api/v1/namespaces/default/pods?fieldManager=kubectl-replace"
    );
    // Three GETs reach NotFound in the wait phase (2 alive, then gone) and
    // one more in the poll phase.
    assert!(calls.iter().filter(|c| c.starts_with("GET")).count() >= 3);
    assert_eq!(
        out,
        ["pod \"p\" deleted from default namespace", "pod/p replaced"]
    );
    assert!(started.elapsed() >= Duration::from_secs(2));
}

#[tokio::test]
async fn force_nonexistent_continues_to_create() {
    let m = start(stateful(&[], 0)).await;
    let o = ReplaceOptions {
        force: true,
        ..opts()
    };
    let (r, out) = run(&m, POD, &o).await;
    r.unwrap();
    assert_eq!(
        m.calls(),
        [
            "DELETE /api/v1/namespaces/default/pods/p",
            "GET /api/v1/namespaces/default/pods/p",
            "POST /api/v1/namespaces/default/pods?fieldManager=kubectl-replace"
        ]
    );
    // A NotFound delete is ignored and prints nothing (TestForceReplaceObjectNotFound).
    assert_eq!(out, ["pod/p replaced"]);
}

#[tokio::test]
async fn force_with_finalizer_waits_until_timeout_and_never_creates() {
    // The object never goes away (a finalizer holds it).
    let m = start(Arc::new(move |method, _, _| match method {
        "DELETE" | "GET" => (200, ok_obj()),
        _ => (500, json!({})),
    }))
    .await;
    let o = ReplaceOptions {
        force: true,
        wait: true,
        timeout: Duration::from_millis(1500),
        ..opts()
    };
    let started = Instant::now();
    let (r, out) = run(&m, POD, &o).await;
    let err = r.unwrap_err().to_string();
    assert!(
        err.contains("timed out waiting for the condition on pods/p"),
        "{err}"
    );
    // The deadline bounds the poll: no overshoot by a full extra period.
    assert!(
        started.elapsed() < Duration::from_millis(2400),
        "{:?}",
        started.elapsed()
    );
    assert!(m.calls().iter().all(|c| !c.starts_with("POST")));
    assert_eq!(out, ["pod \"p\" deleted from default namespace"]);
}

#[tokio::test]
async fn force_multiple_documents_deletes_all_before_creating() {
    let m = start(stateful(
        &[
            "/api/v1/namespaces/default/pods/p",
            "/api/v1/namespaces/default/pods/q",
        ],
        0,
    ))
    .await;
    let o = ReplaceOptions {
        force: true,
        timeout: Duration::from_secs(10),
        ..opts()
    };
    let (r, out) = run(&m, &format!("{POD}---\n{POD_Q}"), &o).await;
    r.unwrap();
    let calls = m.calls();
    let first_post = calls.iter().position(|c| c.starts_with("POST")).unwrap();
    let last_delete = calls.iter().rposition(|c| c.starts_with("DELETE")).unwrap();
    assert!(last_delete < first_post, "{calls:?}");
    assert_eq!(calls.iter().filter(|c| c.starts_with("POST")).count(), 2);
    assert_eq!(
        out,
        [
            "pod \"p\" deleted from default namespace",
            "pod \"q\" deleted from default namespace",
            "pod/p replaced",
            "pod/q replaced"
        ]
    );
}

#[tokio::test]
async fn force_flattens_kind_list() {
    let m = start(stateful(&[], 0)).await;
    let o = ReplaceOptions {
        force: true,
        ..opts()
    };
    let yaml = "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: Pod\n  metadata: {name: a, namespace: default}\n- apiVersion: v1\n  kind: ConfigMap\n  metadata: {name: b, namespace: default}\n";
    let (r, out) = run(&m, yaml, &o).await;
    r.unwrap();
    let posts: Vec<_> = m
        .calls()
        .into_iter()
        .filter(|c| c.starts_with("POST"))
        .collect();
    assert_eq!(
        posts,
        [
            "POST /api/v1/namespaces/default/pods?fieldManager=kubectl-replace",
            "POST /api/v1/namespaces/default/configmaps?fieldManager=kubectl-replace"
        ]
    );
    assert!(out.contains(&"pod/a replaced".to_string()), "{out:?}");
    assert!(out.contains(&"configmap/b replaced".to_string()), "{out:?}");
    assert_eq!(m.bodies("POST").len(), 2);
}

#[tokio::test]
async fn plain_replace_flattens_kind_list() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let yaml = "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: Pod\n  metadata: {name: a}\n- apiVersion: v1\n  kind: Pod\n  metadata: {name: b}\n";
    let (r, out) = run(&m, yaml, &opts()).await;
    r.unwrap();
    assert_eq!(
        m.calls(),
        [
            "PUT /api/v1/namespaces/default/pods/a?fieldManager=kubectl-replace",
            "PUT /api/v1/namespaces/default/pods/b?fieldManager=kubectl-replace"
        ]
    );
    assert_eq!(out.len(), 2);
}

#[tokio::test]
async fn force_create_failure_is_reported() {
    let m = start(Arc::new(|method, _, _| match method {
        "POST" => (
            409,
            status(409, "AlreadyExists", "pods \"p\" already exists"),
        ),
        _ => (404, status(404, "NotFound", "not found")),
    }))
    .await;
    let o = ReplaceOptions {
        force: true,
        ..opts()
    };
    let (r, out) = run(&m, POD, &o).await;
    let err = r.unwrap_err().to_string();
    assert!(err.contains("already exists"), "{err}");
    assert!(out.is_empty(), "{out:?}");
}

#[tokio::test]
async fn force_with_no_objects_errors() {
    let m = start(stateful(&[], 0)).await;
    let o = ReplaceOptions {
        force: true,
        ..opts()
    };
    let (r, _) = run(&m, "---\n", &o).await;
    assert_eq!(r.unwrap_err().to_string(), "no objects passed to replace");
}

/// `RESTMapping(gk, version)`: a kind that exists only in other versions
/// does not match, and nothing is sent (plain, force and dry-run paths).
#[tokio::test]
async fn unserved_version_is_a_no_match_and_sends_nothing() {
    let m = start(Arc::new(|_, _, _| (500, json!({})))).await;
    let yaml = "apiVersion: v99\nkind: Pod\nmetadata:\n  name: p\n";
    for o in [
        opts(),
        ReplaceOptions {
            dry_run: "server".into(),
            ..opts()
        },
        ReplaceOptions {
            force: true,
            ..opts()
        },
    ] {
        let (r, out) = run(&m, yaml, &o).await;
        let err = r.unwrap_err().to_string();
        assert!(
            err.contains("no matches for kind \"Pod\" in version \"v99\""),
            "{err}"
        );
        assert!(out.is_empty());
    }
    assert!(m.calls().is_empty(), "{:?}", m.calls());
}

const ANN: &str = "kubectl.kubernetes.io/last-applied-configuration";
const POD_ANN: &str = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\n  namespace: default\n  labels:\n    a: b\n  annotations:\n    kubectl.kubernetes.io/last-applied-configuration: stale\n";

fn annotation(v: &Value) -> Option<String> {
    v.pointer("/metadata/annotations")
        .and_then(|a| a.get(ANN))
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// `util.CreateOrUpdateAnnotation` (kubectl/pkg/util/apply.go:141-146).
#[tokio::test]
async fn replace_refreshes_existing_last_applied_without_save_config() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let (r, _) = run(&m, POD_ANN, &opts()).await;
    r.unwrap();
    let a = annotation(&m.bodies("PUT")[0]).unwrap();
    assert_ne!(a, "stale");
    assert!(a.contains("\"labels\""), "{a}");
    assert!(!a.contains(ANN), "{a}");
}

#[tokio::test]
async fn replace_leaves_last_applied_absent_without_save_config() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let (r, _) = run(&m, POD, &opts()).await;
    r.unwrap();
    assert_eq!(annotation(&m.bodies("PUT")[0]), None);
}

#[tokio::test]
async fn replace_save_config_creates_last_applied() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let o = ReplaceOptions {
        save_config: true,
        ..opts()
    };
    let (r, _) = run(&m, POD, &o).await;
    r.unwrap();
    assert!(annotation(&m.bodies("PUT")[0]).is_some());
}

#[tokio::test]
async fn force_replace_annotation_semantics() {
    for (yaml, save, want_some) in [
        (POD_ANN, false, true),
        (POD, false, false),
        (POD, true, true),
    ] {
        let m = start(stateful(&[], 0)).await;
        let o = ReplaceOptions {
            force: true,
            timeout: Duration::from_secs(20),
            save_config: save,
            ..opts()
        };
        let (r, _) = run(&m, yaml, &o).await;
        r.unwrap();
        let a = annotation(&m.bodies("POST")[0]);
        assert_eq!(a.is_some(), want_some, "{yaml} save={save}");
        assert_ne!(a.as_deref(), Some("stale"));
    }
}

#[tokio::test]
async fn field_manager_reserved_characters_are_url_encoded() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let o = ReplaceOptions {
        field_manager: "a&b=c+d e".into(),
        ..opts()
    };
    let (r, _) = run(&m, POD, &o).await;
    r.unwrap();
    assert_eq!(
        m.calls(),
        ["PUT /api/v1/namespaces/default/pods/p?fieldManager=a%26b%3Dc%2Bd+e"]
    );
}

/// `replace -f` goes through `FilenameParam` (replace.go:262-270): directories
/// and shell patterns name several files.
#[tokio::test]
async fn filename_may_be_a_directory_or_a_pattern() {
    let m = start(Arc::new(|_: &str, _: &str, _: &str| (200, ok_obj()))).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.yaml"), POD).unwrap();
    std::fs::write(dir.path().join("b.yaml"), POD_Q).unwrap();
    let root = dir.path().to_str().unwrap();
    for source in [root.to_string(), format!("{root}/*.yaml")] {
        m.seen.lock().unwrap().clear();
        kubernetes_rs_kubectl::commands::replace::execute_with(
            &m.client(),
            std::slice::from_ref(&source),
            &opts(),
        )
        .await
        .unwrap();
        assert_eq!(
            m.calls(),
            [
                "PUT /api/v1/namespaces/default/pods/p?fieldManager=kubectl-replace",
                "PUT /api/v1/namespaces/default/pods/q?fieldManager=kubectl-replace"
            ],
            "{source}"
        );
    }
}

#[tokio::test]
async fn force_without_wait_only_polls_until_the_timeout() {
    let m = start(Arc::new(move |method, _, _| match method {
        "DELETE" | "GET" => (200, ok_obj()),
        _ => (500, json!({})),
    }))
    .await;
    let o = ReplaceOptions {
        force: true,
        timeout: Duration::from_millis(300),
        ..opts()
    };
    let (r, _) = run(&m, POD, &o).await;
    assert_eq!(r.unwrap_err().to_string(), "context deadline exceeded");
}

#[tokio::test]
async fn grace_period_and_cascade_go_into_the_delete_options() {
    let p = "/api/v1/namespaces/default/pods/p";
    let m = start(stateful(&[p], 0)).await;
    let o = ReplaceOptions {
        force: true,
        grace_period: Some(0),
        cascade: CascadeStrategy::Orphan,
        ..opts()
    }
    .complete();
    // `Complete`: 0 becomes 1 and waits.
    assert!(o.wait);
    run(&m, POD, &o).await.0.unwrap();
    assert_eq!(
        m.bodies("DELETE")[0],
        json!({"kind": "DeleteOptions", "apiVersion": "v1",
               "propagationPolicy": "Orphan", "gracePeriodSeconds": 1})
    );
}

#[test]
fn grace_period_needs_force_and_raw_takes_one_local_file() {
    let o = ReplaceOptions {
        grace_period: Some(5),
        ..opts()
    };
    assert_eq!(
        validate_options(&o).unwrap_err(),
        "--grace-period must have --force specified"
    );
    // -1 is unset.
    let o = ReplaceOptions {
        grace_period: Some(-1),
        ..opts()
    }
    .complete();
    validate_options(&o).unwrap();
    assert_eq!(
        validate_raw("/api/v1/pods", "http://x/pod.yaml").unwrap_err(),
        "--raw cannot read from a url"
    );
    for bad in ["api", "/a%zz", "/a%2", "/a\tb"] {
        assert!(
            validate_raw(bad, "pod.yaml")
                .unwrap_err()
                .starts_with("--raw must be a valid URL path:"),
            "{bad:?}"
        );
    }
    // `url.ParseRequestURI` takes these.
    for good in ["/a b", "/a#b", "/a?q=%zz", "/a%41"] {
        validate_raw(good, "pod.yaml").unwrap();
    }
}

#[tokio::test]
async fn raw_puts_the_file_as_it_is() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pod.json");
    let text = r#"{"kind": "Pod", "apiVersion": "v1"}"#;
    std::fs::write(&file, text).unwrap();
    let o = ReplaceOptions {
        raw: Some("/api/v1/namespaces/default/pods/p?x=1".into()),
        ..opts()
    };
    kubernetes_rs_kubectl::commands::replace::execute_with(
        &m.client(),
        &[file.to_str().unwrap().to_string()],
        &o,
    )
    .await
    .unwrap();
    assert_eq!(m.calls(), ["PUT /api/v1/namespaces/default/pods/p?x=1"]);
}

#[test]
fn boolean_cascade_values_are_the_deprecated_strategies() {
    assert_eq!(
        CascadeStrategy::from_str_value("true").unwrap(),
        CascadeStrategy::Background
    );
    assert_eq!(
        CascadeStrategy::from_str_value("false").unwrap(),
        CascadeStrategy::Orphan
    );
}

/// `rawhttp` copies the answer as it is, UTF-8 or not.
#[tokio::test]
async fn raw_answer_bytes_are_kept() {
    const ANSWER: &[u8] = &[0, 0xff, 0xfe, b'k', 0x80];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let svc = service_fn(|_: Request<Incoming>| async {
            Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from_static(ANSWER))))
        });
        let _ = http1::Builder::new()
            .serve_connection(TokioIo::new(stream), svc)
            .await;
    });
    let client = ApiClient::new(&url, false, None).unwrap();
    assert_eq!(client.put_raw("/raw", Vec::new()).await.unwrap(), ANSWER);
}

/// The target `Request.RequestURI` (client-go/rest/request.go:394) sends: a
/// clean path and a re-encoded query. It reads the value with `url.Parse`, so a
/// `#` starts a fragment that is not sent, although `url.ParseRequestURI`,
/// which only validates, takes it as data. client-go against an HTTP server
/// sends `/a` for `/a#b` and `/a?q=` for `/a?q#f`.
#[tokio::test]
async fn raw_sends_the_request_uri_client_go_would() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pod.json");
    std::fs::write(&file, "{}").unwrap();
    for (raw, sent) in [
        ("/a#b", "/a"),
        ("/a?q#f", "/a?q="),
        ("/a%23b", "/a%23b"),
        ("/a b/../c", "/c"),
        ("/a/?y=2&x=a%20b", "/a/?x=a+b&y=2"),
    ] {
        let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
        let o = ReplaceOptions {
            raw: Some(raw.into()),
            ..opts()
        };
        kubernetes_rs_kubectl::commands::replace::execute_with(
            &m.client(),
            &[file.to_str().unwrap().to_string()],
            &o,
        )
        .await
        .unwrap();
        assert_eq!(m.calls(), [format!("PUT {sent}")], "{raw}");
    }
}

/// `IsDeleted` (cmd/wait/delete.go): an object recreated under another UID
/// counts as deleted.
#[tokio::test]
async fn force_wait_ends_when_the_object_was_recreated() {
    let gets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let m = start(Arc::new(move |method, _, _| match method {
        "DELETE" => (
            200,
            json!({"kind": "Status", "apiVersion": "v1", "details": {"uid": "old"}}),
        ),
        "GET" if gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 => (
            200,
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "uid": "new"}}),
        ),
        "GET" => (404, status(404, "NotFound", "not found")),
        _ => (201, ok_obj()),
    }))
    .await;
    let o = ReplaceOptions {
        force: true,
        wait: true,
        validate: "Strict".into(),
        ..opts()
    };
    let (r, out) = run(&m, POD, &o).await;
    r.unwrap();
    assert_eq!(
        out,
        ["pod \"p\" deleted from default namespace", "pod/p replaced"]
    );
    assert!(m
        .calls()
        .iter()
        .any(|c| c.starts_with("POST") && c.ends_with("&fieldValidation=Strict")));
}

/// A server without `fieldValidation` whose schema allows no extra Pod field.
fn unvalidating_server() -> Handler {
    Arc::new(|method, path, _| {
        let patch = json!({"patch": {
            "x-kubernetes-group-version-kind": {"group": "", "version": "v1", "kind": "Pod"},
            "parameters": [],
        }});
        let paths = json!({"/api/v1/namespaces/{namespace}/pods/{name}": patch});
        match path.split('?').next().unwrap() {
            "/openapi/v3" => (
                200,
                json!({"paths": {"api/v1": {"serverRelativeURL": "/openapi/v3/api/v1"}}}),
            ),
            "/openapi/v3/api/v1" => (200, json!({"paths": paths})),
            "/openapi/v2" => (
                200,
                json!({"paths": paths, "definitions": {"io.k8s.api.core.v1.Pod": {
                    "type": "object",
                    "properties": {
                        "apiVersion": {"type": "string"},
                        "kind": {"type": "string"},
                        "metadata": {"type": "object", "properties": {
                            "name": {"type": "string"},
                            "namespace": {"type": "string"},
                            "selfLink": {"type": "string"},
                        }},
                    },
                    "x-kubernetes-group-version-kind":
                        [{"group": "", "version": "v1", "kind": "Pod"}],
                }}}),
            ),
            _ if method == "GET" || method == "DELETE" => {
                (404, status(404, "NotFound", "not found"))
            }
            _ => (200, ok_obj()),
        }
    })
}

/// `paramVerifyingSchema`: without server support, `strict` validates on the
/// client. `forceReplace` uses the schema only after the delete.
#[tokio::test]
async fn strict_validates_on_the_client_when_the_server_cannot() {
    let bad = format!("{POD}bogus: 1\n");
    for force in [false, true] {
        let m = start_with(unvalidating_server(), false).await;
        let o = ReplaceOptions {
            force,
            validate: "Strict".into(),
            ..opts()
        };
        let (r, out) = run(&m, &bad, &o).await;
        let err = r.unwrap_err().to_string();
        assert!(err.contains("error validating \"pod.yaml\""), "{err}");
        assert!(err.contains("unknown field \"bogus\""), "{err}");
        assert!(out.is_empty(), "{out:?}");
        let calls = m.calls();
        assert!(
            calls
                .iter()
                .all(|c| !c.starts_with("PUT") && !c.starts_with("POST")),
            "{calls:?}"
        );
        assert_eq!(calls.iter().any(|c| c.starts_with("DELETE")), force);
    }
}

/// `primitiveItem.VisitPrimitive`
/// (kube-openapi/pkg/util/proto/validation/types.go:194-221): a number can be a
/// string, so client validation lets any scalar into a `string` field.
#[tokio::test]
async fn strict_accepts_any_scalar_for_a_string_field() {
    for scalar in ["123", "true"] {
        let m = start_with(unvalidating_server(), false).await;
        let o = ReplaceOptions {
            validate: "Strict".into(),
            ..opts()
        };
        let (r, out) = run(&m, &format!("{POD}  selfLink: {scalar}\n"), &o).await;
        r.unwrap();
        assert_eq!(out, ["pod/p replaced"]);
    }
}

/// `r.Err()` does not see what fails while visiting (`Builder.Do`,
/// `EagerVisitorList`): upstream replaces the good objects and then reports the
/// others. A document that does not parse ends its file (`StreamVisitor.Visit`).
#[tokio::test]
async fn bad_documents_do_not_hold_back_the_others() {
    let m = start(Arc::new(|_, _, _| (200, ok_obj()))).await;
    let yaml = format!(
        "apiVersion: v1\nkind: Nope\nmetadata:\n  name: b\n---\n{POD}---\nkind: [\n---\n{POD_Q}"
    );
    let (r, out) = run(&m, &yaml, &opts()).await;
    let err = r.unwrap_err().to_string();
    assert!(err.contains("resource mapping not found"), "{err}");
    assert!(err.contains("error parsing pod.yaml"), "{err}");
    assert_eq!(out, ["pod/p replaced"]);
}

/// `forceReplace` polls with `info.Get()` until NotFound (replace.go:358-366),
/// so another object under the same name keeps it waiting.
#[tokio::test]
async fn force_poll_waits_for_a_recreated_object_to_go() {
    let m = start(Arc::new(|method, _, _| match method {
        "DELETE" => (
            200,
            json!({"kind": "Status", "apiVersion": "v1", "details": {"uid": "old"}}),
        ),
        "GET" => (
            200,
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "uid": "new"}}),
        ),
        _ => (500, json!({})),
    }))
    .await;
    let o = ReplaceOptions {
        force: true,
        wait: true,
        timeout: Duration::from_millis(300),
        ..opts()
    };
    let (r, _) = run(&m, POD, &o).await;
    assert_eq!(r.unwrap_err().to_string(), "context deadline exceeded");
    assert!(m.calls().iter().all(|c| !c.starts_with("POST")));
}

/// Run the `kubectl` binary against `m`: (success, stdout, stderr).
async fn kubectl(m: &Mock, args: &[&str]) -> (bool, String, String) {
    let out = tokio::process::Command::from(crate::kubectl())
        .env("KUBECONFIG", "/dev/null")
        .arg("--server")
        .arg(&m.url)
        .args(args)
        .output()
        .await
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn echo() -> Handler {
    Arc::new(|method, _, body| match method {
        "PUT" => (200, serde_json::from_str(body).unwrap()),
        _ => (500, json!({})),
    })
}

fn manifests(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    dir
}

/// Several errors stay an aggregate of statuses: `MultipleErrors` prints one
/// line each (cmd/util/helpers.go `checkErr`).
#[tokio::test]
async fn several_server_errors_print_one_line_each() {
    let m = start(Arc::new(|_, _, _| {
        (409, status(409, "Conflict", "the object has been modified"))
    }))
    .await;
    let dir = manifests(&[("p.yaml", &format!("{POD}---\n{POD_Q}"))]);
    let file = dir.path().join("p.yaml");
    let file = file.to_str().unwrap();
    let (ok, stdout, stderr) = kubectl(&m, &["replace", "-f", file, "--validate=false"]).await;
    assert!(!ok, "{stdout}{stderr}");
    let line = format!(
        "Error from server (Conflict): error when replacing \"{file}\": the object has been modified\n"
    );
    assert_eq!(stderr, format!("{line}{line}"));

    let (r, _) = run(&m, &format!("{POD}---\n{POD_Q}"), &opts()).await;
    let err = r.unwrap_err();
    let Aggregate(errs) = err.downcast_ref::<Aggregate>().expect("an aggregate");
    assert_eq!(errs.len(), 2);
    assert!(errs
        .iter()
        .all(kubernetes_rs_client::api_status::is_conflict));
}

/// `-f` repeats and `-R` descends (`DeleteFlags.AddFlags`); `-o name` is the
/// `NamePrinter` (`TestReplaceMultipleObject`).
#[tokio::test]
async fn filename_repeats_recurses_and_prints_names() {
    let m = start(echo()).await;
    let dir = manifests(&[("a/sub/p.yaml", POD), ("q.yaml", POD_Q)]);
    let (ok, stdout, stderr) = kubectl(
        &m,
        &[
            "replace",
            "-R",
            "-f",
            dir.path().join("a").to_str().unwrap(),
            "-f",
            dir.path().join("q.yaml").to_str().unwrap(),
            "-o",
            "name",
        ],
    )
    .await;
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "pod/p\npod/q\n");
}

/// `-o yaml` prints the server's objects, `---` between them (`YAMLPrinter`).
#[tokio::test]
async fn output_yaml_prints_returned_objects() {
    let m = start(echo()).await;
    let dir = manifests(&[("p.yaml", &format!("{POD}---\n{POD_Q}"))]);
    let (ok, stdout, stderr) = kubectl(
        &m,
        &["replace", "-f", dir.path().to_str().unwrap(), "-o", "yaml"],
    )
    .await;
    assert!(ok, "{stderr}");
    let docs: Vec<Value> = serde_yaml::Deserializer::from_str(&stdout)
        .map(|d| serde::Deserialize::deserialize(d).unwrap())
        .collect();
    assert_eq!(docs.len(), 2, "{stdout}");
    assert_eq!(docs[1]["metadata"]["name"], "q");
}

#[tokio::test]
async fn kustomize_directory_is_replaced() {
    let m = start(echo()).await;
    let dir = manifests(&[
        (
            "kustomization.yaml",
            "resources:\n- p.yaml\nlabels:\n- pairs:\n    from: kustomize\n",
        ),
        ("p.yaml", POD),
    ]);
    let (ok, stdout, stderr) = kubectl(&m, &["replace", "-k", dir.path().to_str().unwrap()]).await;
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "pod/p replaced\n");
    assert_eq!(
        m.bodies("PUT")[0]["metadata"]["labels"]["from"],
        "kustomize"
    );
    assert_eq!(
        m.calls(),
        ["PUT /api/v1/namespaces/default/pods/p?fieldManager=kubectl-replace&fieldValidation=Strict"]
    );
}

/// `Helper.WithSubresource` (replace.go `Run`).
#[tokio::test]
async fn subresource_is_replaced() {
    let m = start(echo()).await;
    let dir = manifests(&[("p.yaml", POD)]);
    let file = dir.path().join("p.yaml");
    let (ok, _, stderr) = kubectl(
        &m,
        &[
            "replace",
            "-f",
            file.to_str().unwrap(),
            "--subresource",
            "status",
        ],
    )
    .await;
    assert!(ok, "{stderr}");
    assert_eq!(
        m.calls(),
        ["PUT /api/v1/namespaces/default/pods/p/status?fieldManager=kubectl-replace&fieldValidation=Strict"]
    );
}

/// `ReplaceOptions.Complete` and `Validate` (replace.go).
#[tokio::test]
async fn filename_and_raw_flag_checks() {
    let m = start(echo()).await;
    for (args, want) in [
        (&["replace"][..], "must specify one of -f and -k"),
        (
            &["replace", "--raw", "/a", "-f", "a", "-f", "b"][..],
            "--raw can only use a single local file or stdin",
        ),
        (
            &["replace", "--raw", "/a", "-f", "a", "-R"][..],
            "--raw and --recursive are mutually exclusive",
        ),
        (
            &["replace", "--raw", "/a", "-f", "a", "-o", "json"][..],
            "--raw and --output are mutually exclusive",
        ),
        (
            &["replace", "-f", "a", "-k", "b"][..],
            "only one of -f or -k can be specified",
        ),
    ] {
        let (ok, _, stderr) = kubectl(&m, args).await;
        assert!(!ok, "{args:?}");
        assert!(stderr.contains(want), "{args:?}: {stderr}");
    }
}
