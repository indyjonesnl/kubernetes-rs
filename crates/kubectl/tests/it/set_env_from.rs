//! `kubectl set env` with `--from`, `--keys`, `--prefix`, `-e` and
//! `--overwrite` (`kubectl/pkg/cmd/set/set_env.go` `RunEnv`).

use kubernetes_rs_common::patch::{apply_patch, PatchType};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

type Patches = Arc<Mutex<Vec<Value>>>;

fn resource(name: &str, kind: &str, group: &str) -> Value {
    json!({"resource": name, "scope": "Namespaced",
        "responseKind": {"group": group, "version": "v1", "kind": kind},
        "singularResource": kind.to_lowercase(), "verbs": ["get", "list", "patch"]})
}

fn respond(path: &str) -> Option<Value> {
    let group = |name: &str, resources: Value| {
        json!({"metadata": {"name": name}, "versions": [{"version": "v1",
            "freshness": "Current", "resources": resources}]})
    };
    Some(match path {
        "/api" | "/apis" => {
            let items = if path == "/api" {
                vec![group(
                    "",
                    json!([
                        resource("configmaps", "ConfigMap", ""),
                        resource("secrets", "Secret", ""),
                        resource("services", "Service", "")
                    ]),
                )]
            } else {
                vec![group(
                    "apps",
                    json!([resource("deployments", "Deployment", "apps")]),
                )]
            };
            json!({"apiVersion": "apidiscovery.k8s.io/v2",
                "kind": "APIGroupDiscoveryList", "items": items})
        }
        "/apis/apps/v1/namespaces/default/deployments/web" => json!({"apiVersion": "apps/v1",
            "kind": "Deployment", "metadata": {"name": "web", "namespace": "default"},
            "spec": {"template": {"spec": {"containers": [
                {"name": "web", "image": "web", "env": [{"name": "MODE", "value": "a"}]}]}}}}),
        "/api/v1/namespaces/default/configmaps/cfg" => json!({"apiVersion": "v1",
            "kind": "ConfigMap", "metadata": {"name": "cfg", "namespace": "default"},
            "data": {"log.level": "debug", "other": "x"}}),
        "/api/v1/namespaces/default/secrets/creds" => json!({"apiVersion": "v1",
            "kind": "Secret", "metadata": {"name": "creds", "namespace": "default"},
            "data": {"token": "c2VjcmV0"}}),
        "/api/v1/namespaces/default/services/svc" => json!({"apiVersion": "v1",
            "kind": "Service", "metadata": {"name": "svc", "namespace": "default"}}),
        _ => return None,
    })
}

async fn start() -> (String, Patches) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let patches: Patches = Arc::default();
    let seen = patches.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let seen = seen.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let seen = seen.clone();
                    async move {
                        let patch = req.method() == "PATCH";
                        let path = req.uri().path().to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        if patch {
                            seen.lock()
                                .unwrap()
                                .push(serde_json::from_slice(&body).unwrap());
                        }
                        let (status, body) = match respond(&path) {
                            Some(v) => (200, v.to_string()),
                            None => (404, "{}".to_string()),
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(status)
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
    (url, patches)
}

async fn set_env(server: &str, args: &[&str]) -> (bool, String, String) {
    let cache = tempfile::tempdir().unwrap();
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server, "--cache-dir"])
        .arg(cache.path())
        .args(["set", "env", "deployment/web"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .await
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The env list after the only PATCH.
fn patched_env(patches: &Patches) -> Value {
    let patches = patches.lock().unwrap();
    assert_eq!(patches.len(), 1, "{patches:?}");
    let original = respond("/apis/apps/v1/namespaces/default/deployments/web").unwrap();
    let patched = apply_patch(&original, &patches[0], PatchType::StrategicMergePatch).unwrap();
    patched["spec"]["template"]["spec"]["containers"][0]["env"].clone()
}

#[tokio::test]
async fn from_a_config_map_imports_the_selected_keys_with_a_prefix() {
    let (url, patches) = start().await;
    let (ok, out, err) = set_env(
        &url,
        &["--from=configmap/cfg", "--keys=log.level", "--prefix=APP_"],
    )
    .await;
    assert!(ok, "{out}{err}");
    assert!(
        err.contains("Warning: key log.level transferred to LOG_LEVEL\n"),
        "{err}"
    );
    assert_eq!(
        patched_env(&patches),
        json!([{"name": "MODE", "value": "a"},
            {"name": "APP_LOG_LEVEL",
             "valueFrom": {"configMapKeyRef": {"name": "cfg", "key": "log.level"}}}])
    );
}

#[tokio::test]
async fn from_a_secret_references_its_keys() {
    let (url, patches) = start().await;
    let (ok, out, err) = set_env(&url, &["--from", "secret/creds"]).await;
    assert!(ok, "{out}{err}");
    assert_eq!(
        patched_env(&patches)[1],
        json!({"name": "TOKEN", "valueFrom": {"secretKeyRef": {"name": "creds", "key": "token"}}})
    );
}

#[tokio::test]
async fn env_flag_adds_variables_alongside_arguments() {
    let (url, patches) = start().await;
    let (ok, out, err) = set_env(&url, &["-e", "A=1", "B=2", "--env=C=3"]).await;
    assert!(ok, "{out}{err}");
    let env = patched_env(&patches);
    let names: Vec<&str> = env
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["MODE", "A", "C", "B"]);
}

#[tokio::test]
async fn overwrite_false_rejects_a_changed_value() {
    let (url, patches) = start().await;
    let (ok, out, err) = set_env(&url, &["MODE=b", "--overwrite=false"]).await;
    assert!(!ok, "{out}{err}");
    assert!(
        err.contains("'MODE' already has a value (a), and --overwrite is false"),
        "{err}"
    );
    assert!(patches.lock().unwrap().is_empty());
}

#[tokio::test]
async fn keys_need_from_and_from_needs_a_config_map_or_secret() {
    let (url, patches) = start().await;
    let (ok, _, err) = set_env(&url, &["--keys=a", "A=1"]).await;
    assert!(!ok);
    assert!(
        err.contains("when specifying --keys, a configmap or secret must be provided with --from"),
        "{err}"
    );
    let (ok, _, err) = set_env(&url, &["--from=service/svc"]).await;
    assert!(!ok);
    assert!(
        err.contains("unsupported resource specified in --from"),
        "{err}"
    );
    assert!(patches.lock().unwrap().is_empty());
}

#[tokio::test]
async fn containers_is_the_upstream_name_of_the_container_flag() {
    let (url, patches) = start().await;
    let (ok, out, err) = set_env(&url, &["--containers=web", "A=1"]).await;
    assert!(ok, "{out}{err}");
    assert_eq!(patched_env(&patches)[1], json!({"name": "A", "value": "1"}));
}
