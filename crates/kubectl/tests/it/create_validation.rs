//! `kubectl create -f` against a server without the `fieldValidation` query
//! parameter: the client-side schema validation of `Factory.Validator`
//! (`kubectl/pkg/validation/{schema,validation}.go`).

use std::sync::{Arc, Mutex};

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tokio::net::TcpListener;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Server {
    /// Lists `fieldValidation` on the ConfigMap PATCH operation.
    Validates,
    /// Does not.
    NoParameter,
    /// Does not, and has no `/openapi/v3`.
    V2Only,
}

pub(crate) type Seen = Arc<Mutex<Vec<String>>>;

fn operation(parameters: Value) -> Value {
    json!({"patch": {
        "x-kubernetes-group-version-kind": {"group": "", "version": "v1", "kind": "ConfigMap"},
        "parameters": parameters,
    }})
}

fn respond(server: Server, path: &str) -> (u16, Value) {
    let parameters = if server == Server::Validates {
        json!([{"name": "fieldValidation", "in": "query"}])
    } else {
        json!([])
    };
    match path {
        "/api" => (
            200,
            json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": [{"metadata": {"name": ""}, "versions": [{"version": "v1", "freshness": "Current", "resources": [{"resource": "configmaps", "scope": "Namespaced", "responseKind": {"group": "", "version": "v1", "kind": "ConfigMap"}, "singularResource": "configmap", "verbs": ["create"]}]}]}]}),
        ),
        "/apis" => (
            200,
            json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": []}),
        ),
        "/openapi/v3" if server != Server::V2Only => (
            200,
            json!({"paths": {"api/v1": {"serverRelativeURL": "/openapi/v3/api/v1"}}}),
        ),
        "/openapi/v3/api/v1" => (
            200,
            json!({"paths": {"/api/v1/namespaces/{namespace}/configmaps/{name}": operation(parameters)}}),
        ),
        "/openapi/v2" => (
            200,
            json!({
                "paths": {"/api/v1/namespaces/{namespace}/configmaps/{name}": operation(parameters)},
                "definitions": {
                    "io.k8s.api.core.v1.ConfigMap": {
                        "type": "object",
                        "required": ["metadata"],
                        "properties": {
                            "apiVersion": {"type": "string"},
                            "kind": {"type": "string"},
                            "metadata": {"$ref": "#/definitions/io.k8s.ObjectMeta"},
                            "data": {"type": "object", "additionalProperties": {"type": "string"}},
                            "immutable": {"type": "boolean"},
                        },
                        "x-kubernetes-group-version-kind": [{"group": "", "version": "v1", "kind": "ConfigMap"}],
                    },
                    "io.k8s.ObjectMeta": {"type": "object", "properties": {
                        "name": {"type": "string"},
                        "namespace": {"type": "string"},
                        "annotations": {"type": "object", "additionalProperties": {"type": "string"}},
                        "finalizers": {"type": "array", "items": {"type": "string"}},
                    }},
                },
            }),
        ),
        "/api/v1/namespaces/default/configmaps/a" => (
            200,
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a",
                "namespace": "default", "annotations": {
                    "kubectl.kubernetes.io/last-applied-configuration":
                        r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"a","namespace":"default"}}"#,
                }}, "data": {"k": "v"}}),
        ),
        _ => (404, json!({})),
    }
}

pub(crate) async fn start(server: Server) -> (String, Seen) {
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
                    let path = req.uri().path().to_string();
                    seen.lock()
                        .unwrap()
                        .push(format!("{} {path}", req.method()));
                    let (code, body) = if req.method() == hyper::Method::POST {
                        (
                            201,
                            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a", "namespace": "default"}}),
                        )
                    } else {
                        respond(server, &path)
                    };
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(code)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(body.to_string())))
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

struct Run {
    ok: bool,
    stderr: String,
    seen: Vec<String>,
}

impl Run {
    fn posted(&self) -> bool {
        self.seen.iter().any(|r| r.starts_with("POST "))
    }
}

async fn create(server: Server, manifest: &str, args: &[&str]) -> Run {
    let (url, seen) = start(server).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("m.yaml"), manifest).unwrap();
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .current_dir(dir.path())
        .args(["--server", &url, "--cache-dir", "cache"])
        .args(["create", "-f", "m.yaml"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .await
        .unwrap();
    let seen = seen.lock().unwrap().clone();
    Run {
        ok: out.status.success(),
        stderr: String::from_utf8(out.stderr).unwrap(),
        seen,
    }
}

const TYPO: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndatas:\n  k: v\n";
const STOP: &str =
    "if you choose to ignore these errors, turn validation off with --validate=false";

#[tokio::test]
async fn strict_rejects_an_unknown_field_before_creating() {
    let run = create(Server::NoParameter, TYPO, &[]).await;
    assert!(!run.ok && !run.posted(), "{:?}", run.seen);
    let want = format!("error validating \"m.yaml\": error validating data: ValidationError(ConfigMap): unknown field \"datas\" in io.k8s.api.core.v1.ConfigMap; {STOP}");
    assert!(run.stderr.contains(&want), "{}", run.stderr);
}

#[tokio::test]
async fn every_schema_error_is_reported() {
    let manifest = "apiVersion: v1\nkind: ConfigMap\ndata:\n  k: v\nimmutable: 3\nmetadata:\n";
    let run = create(Server::NoParameter, manifest, &[]).await;
    let want = format!("error validating data: [ValidationError(ConfigMap.immutable): invalid type for io.k8s.api.core.v1.ConfigMap.immutable: got \"number\", expected \"boolean\", ValidationError(ConfigMap): missing required field \"metadata\" in io.k8s.api.core.v1.ConfigMap]; {STOP}");
    assert!(run.stderr.contains(&want), "{}", run.stderr);
}

/// `validateList`: a `v1` `List` is always validated here, item by item.
#[tokio::test]
async fn list_items_are_validated() {
    let manifest = "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: ConfigMap\n  metadata:\n    name: a\n    finalizers: [null]\n";
    let run = create(Server::Validates, manifest, &[]).await;
    assert!(!run.posted(), "{:?}", run.seen);
    assert!(
        run.stderr.contains("ValidationError(ConfigMap.metadata.finalizers): unknown object type \"nil\" in ConfigMap.metadata.finalizers[0]"),
        "{}",
        run.stderr
    );
}

#[tokio::test]
async fn a_document_without_a_kind_is_refused() {
    let run = create(Server::Validates, "metadata:\n  name: a\n", &[]).await;
    assert!(
        run.stderr
            .contains("error validating data: [apiVersion not set, kind not set]; "),
        "{}",
        run.stderr
    );
}

#[tokio::test]
async fn warn_only_warns() {
    let run = create(Server::NoParameter, TYPO, &["--validate=warn"]).await;
    assert!(run.ok && run.posted(), "{}", run.stderr);
    assert!(
        run.stderr.contains("cannot perform warn validation if server-side field validation is unsupported, skipping validation"),
        "{}",
        run.stderr
    );
}

#[tokio::test]
async fn ignore_downloads_no_schema() {
    let run = create(Server::NoParameter, TYPO, &["--validate=false"]).await;
    assert!(run.ok && run.posted(), "{}", run.stderr);
    assert!(
        !run.seen.iter().any(|r| r.contains("/openapi/")),
        "{:?}",
        run.seen
    );
}

#[tokio::test]
async fn a_server_with_the_parameter_validates_itself() {
    let run = create(Server::Validates, TYPO, &[]).await;
    assert!(run.ok && run.posted(), "{}", run.stderr);
    assert!(
        !run.seen.iter().any(|r| r == "GET /openapi/v2"),
        "{:?}",
        run.seen
    );
}

#[tokio::test]
async fn openapi_v2_is_the_fallback_verifier() {
    let run = create(Server::V2Only, TYPO, &[]).await;
    assert!(!run.ok && !run.posted(), "{:?}", run.seen);
    assert!(
        run.stderr.contains("unknown field \"datas\""),
        "{}",
        run.stderr
    );
}

/// `StreamVisitor.Visit`: the documents before a bad one are still created.
#[tokio::test]
async fn documents_before_a_bad_one_are_created() {
    let good = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n";
    for (bad, message) in [
        (TYPO, "error validating \"m.yaml\""),
        ("kind: [\n", "error parsing m.yaml"),
    ] {
        let run = create(Server::NoParameter, &format!("{good}---\n{bad}"), &[]).await;
        assert!(!run.ok && run.posted(), "{:?}", run.seen);
        assert!(run.stderr.contains(message), "{}", run.stderr);
    }
}
