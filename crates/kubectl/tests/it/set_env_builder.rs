//! `kubectl set env` over the resource builder, with `--local`, `--dry-run`,
//! `-o` and `--resolve` (`kubectl/pkg/cmd/set/set_env.go`,
//! `cmd/set/env/env_resolve.go`).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::set_env::{run, EnvOptions};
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

fn resource(plural: &str, kind: &str, group: &str) -> Value {
    json!({"resource": plural, "scope": "Namespaced",
        "responseKind": {"group": group, "version": "v1", "kind": kind},
        "singularResource": kind.to_lowercase(), "verbs": ["get", "list", "patch"]})
}

fn discovery(group: &str, resources: Value) -> Value {
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
        "items": [{"metadata": {"name": group}, "versions": [{"version": "v1",
            "freshness": "Current", "resources": resources}]}]})
}

fn deployment(name: &str) -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
    "metadata": {"name": name, "namespace": "ns", "labels": {"app": "x", "tier": "web"}},
    "spec": {"template": {"spec": {"containers": [{"name": "c", "image": "i",
        "resources": {"limits": {"memory": "64Mi"}},
        "env": [
            {"name": "PLAIN", "value": "p"},
            {"name": "CM", "valueFrom": {"configMapKeyRef": {"name": "cfg", "key": "k"}}},
            {"name": "SEC", "valueFrom": {"secretKeyRef": {"name": "creds", "key": "token"}}},
            {"name": "GONE", "valueFrom": {"configMapKeyRef": {"name": "cfg", "key": "no"}}},
            {"name": "WHO", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
            {"name": "TIER", "valueFrom":
                {"fieldRef": {"fieldPath": "metadata.labels['tier']"}}},
            {"name": "MEM", "valueFrom":
                {"resourceFieldRef": {"resource": "limits.memory", "divisor": "1Mi"}}}
        ]}]}}}})
}

fn route(path: &str) -> Value {
    match path {
        "/api" => discovery(
            "",
            json!([
                resource("services", "Service", ""),
                resource("pods", "Pod", ""),
                resource("configmaps", "ConfigMap", "")
            ]),
        ),
        "/apis" => discovery(
            "apps",
            json!([resource("deployments", "Deployment", "apps")]),
        ),
        "/apis/apps/v1/namespaces/ns/deployments" => {
            json!({"items": [deployment("a"), deployment("b")]})
        }
        "/apis/apps/v1/namespaces/ns/deployments/a" => deployment("a"),
        "/apis/apps/v1/namespaces/ns/deployments/b" => deployment("b"),
        "/api/v1/namespaces/ns/services/s" => json!({"apiVersion": "v1", "kind": "Service",
            "metadata": {"name": "s", "namespace": "ns"}, "spec": {}}),
        "/api/v1/namespaces/ns/configmaps/cfg" => json!({"data": {"k": "from-cm"}}),
        "/api/v1/namespaces/ns/configmaps" => json!({"items": [
            {"metadata": {"name": "one", "namespace": "ns"}, "data": {"a": "1"}},
            {"metadata": {"name": "two", "namespace": "ns"}, "data": {"b": "2"}}]}),
        "/api/v1/namespaces/ns/secrets/creds" => json!({"data": {"token": "c2VjcmV0"}}),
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
                        let patch = method == "PATCH";
                        seen.lock().unwrap().push((
                            method,
                            pq,
                            String::from_utf8_lossy(&body).into_owned(),
                        ));
                        let v = route(&path);
                        let code = v.get("code").and_then(Value::as_u64).unwrap_or(200);
                        let v = if patch { deployment("a") } else { v };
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

fn options(words: &[&str]) -> EnvOptions {
    EnvOptions {
        args: words.iter().map(|s| s.to_string()).collect(),
        namespace: "ns".into(),
        ..Default::default()
    }
}

async fn set_env(client: &ApiClient, o: &EnvOptions) -> anyhow::Result<String> {
    let mut out = Vec::new();
    run(client, o, &mut out).await?;
    Ok(String::from_utf8(out).unwrap())
}

fn patches(seen: &Seen) -> Vec<String> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|r| r.0 == "PATCH")
        .map(|r| r.1.clone())
        .collect()
}

#[tokio::test]
async fn several_names_and_a_selector_patch_each_object() {
    let (client, seen) = start().await;
    let out = set_env(&client, &options(&["deployment", "a", "b", "X=1"]))
        .await
        .unwrap();
    assert_eq!(
        out,
        "deployment.apps/a env updated\ndeployment.apps/a env updated\n"
    );
    assert_eq!(
        patches(&seen),
        [
            "/apis/apps/v1/namespaces/ns/deployments/a?fieldManager=kubectl-set",
            "/apis/apps/v1/namespaces/ns/deployments/b?fieldManager=kubectl-set",
        ]
    );

    let (client, seen) = start().await;
    let o = EnvOptions {
        selector: Some("app=x".into()),
        ..options(&["deployments", "X=1"])
    };
    set_env(&client, &o).await.unwrap();
    assert_eq!(patches(&seen).len(), 2);
}

#[tokio::test]
async fn dry_run_and_output() {
    let (client, seen) = start().await;
    let o = EnvOptions {
        dry_run: "client".into(),
        ..options(&["deployments/a", "X=1"])
    };
    let out = set_env(&client, &o).await.unwrap();
    assert_eq!(out, "deployment.apps/a env updated (dry run)\n");
    assert!(patches(&seen).is_empty());

    let o = EnvOptions {
        output: Some("jsonpath={.spec.template.spec.containers[0].env[-1:].name}".into()),
        ..o
    };
    assert_eq!(set_env(&client, &o).await.unwrap(), "X");

    let o = EnvOptions {
        dry_run: "server".into(),
        ..options(&["deployments/a", "X=1"])
    };
    set_env(&client, &o).await.unwrap();
    assert_eq!(
        patches(&seen),
        ["/apis/apps/v1/namespaces/ns/deployments/a?dryRun=All&fieldManager=kubectl-set"]
    );
}

#[tokio::test]
async fn local_changes_the_file_object_without_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("d.json");
    std::fs::write(&file, deployment("a").to_string()).unwrap();
    let (client, seen) = start().await;
    let o = EnvOptions {
        filenames: vec![file.to_str().unwrap().into()],
        local: true,
        output: Some("jsonpath={.spec.template.spec.containers[0].env[0].value}".into()),
        ..options(&["PLAIN=changed"])
    };
    assert_eq!(set_env(&client, &o).await.unwrap(), "changed");
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn list_resolve_prints_the_referenced_values() {
    let (client, _) = start().await;
    let o = EnvOptions {
        list: true,
        resolve: true,
        ..options(&["deployment/a"])
    };
    assert_eq!(
        set_env(&client, &o).await.unwrap(),
        "# Deployment a, container c\nPLAIN=p\nCM=from-cm\nSEC=secret\n\
         # GONE from configmap cfg, key no\nWHO=a\nTIER=web\nMEM=64\n"
    );
}

#[tokio::test]
async fn invalid_command_lines() {
    let (client, _) = start().await;
    let all_and_selector = EnvOptions {
        all: true,
        selector: Some("a=b".into()),
        ..options(&["deployments", "X=1"])
    };
    for (o, message) in [
        (
            all_and_selector,
            "cannot set --all and --selector at the same time",
        ),
        (
            options(&["X=1", "deployment/a"]),
            "all resources must be specified before environment changes: X=1 deployment/a",
        ),
        (
            options(&["X=1"]),
            "one or more resources must be specified as <resource> <name> or <resource>/<name>",
        ),
        (
            options(&["services/s", "X=1"]),
            "error: services/s the object is not a pod or does not have a pod template: *v1.Service",
        ),
    ] {
        let err = set_env(&client, &o).await.unwrap_err();
        assert_eq!(err.to_string(), message);
    }
}

#[tokio::test]
async fn the_server_gets_a_strategic_merge_patch_of_the_changed_variables() {
    let (client, seen) = start().await;
    set_env(&client, &options(&["deployment/a", "PLAIN=q", "WHO-"]))
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    let patch = seen.iter().find(|r| r.0 == "PATCH").unwrap();
    let body: Value = serde_json::from_str(&patch.2).unwrap();
    let container = &body["spec"]["template"]["spec"]["containers"][0];
    assert_eq!(container["name"], "c");
    assert_eq!(
        container["env"],
        json!([{"name": "PLAIN", "value": "q"}, {"name": "WHO", "$patch": "delete"}])
    );
}

#[tokio::test]
async fn from_a_selector_imports_every_matching_object() {
    let (client, _) = start().await;
    let o = EnvOptions {
        from: Some("configmaps".into()),
        selector: Some("app=x".into()),
        dry_run: "client".into(),
        output: Some("jsonpath={.spec.template.spec.containers[0].env[-2:].name}".into()),
        ..options(&["deployments"])
    };
    assert_eq!(set_env(&client, &o).await.unwrap(), "A BA B");
}
