//! `rollout history|undo|restart|pause|resume` over the resource builder, and
//! the Deployment history viewer and rollbacker
//! (`kubectl/pkg/polymorphichelpers/{history,rollback}.go`).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::rollout::run;
use kubernetes_rs_kubectl::types::{RolloutCommands, RolloutResourceArgs};
use serde_json::{json, Value};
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

fn template(image: &str, hash: Option<&str>) -> Value {
    let mut t = json!({"metadata": {"labels": {"app": "web"}},
        "spec": {"containers": [{"name": "web", "image": image}]}});
    if let Some(hash) = hash {
        t["metadata"]["labels"]["pod-template-hash"] = json!(hash);
    }
    t
}

fn deployment(name: &str, paused: bool) -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "namespace": "ns", "uid": "u1", "annotations": {
            "deployment.kubernetes.io/revision": "2", "stale": "yes"}},
        "spec": {"paused": paused, "selector": {"matchLabels": {"app": "web"}},
            "template": template("web:2", None)}})
}

fn replica_set(revision: &str, image: &str, owner: &str, cause: Option<&str>) -> Value {
    let mut rs = json!({"metadata": {"name": format!("web-{revision}"), "namespace": "ns",
            "ownerReferences": [{"controller": true, "uid": owner, "name": "web",
                "apiVersion": "apps/v1", "kind": "Deployment"}],
            "annotations": {"deployment.kubernetes.io/revision": revision}},
        "spec": {"template": template(image, Some(revision))}});
    if let Some(cause) = cause {
        rs["metadata"]["annotations"]["kubernetes.io/change-cause"] = json!(cause);
    }
    rs
}

fn resource(plural: &str, kind: &str) -> Value {
    json!({"resource": plural, "scope": "Namespaced",
        "responseKind": {"group": "apps", "version": "v1", "kind": kind},
        "singularResource": kind.to_lowercase(), "shortNames": if plural == "deployments" { vec!["deploy"] } else { vec![] },
        "verbs": ["get", "list", "patch"]})
}

fn route(path: &str, paused: bool) -> Value {
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": []}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": [{"metadata": {"name": "apps"},
                "versions": [{"version": "v1", "freshness": "Current", "resources": [
                    resource("deployments", "Deployment"),
                    resource("replicasets", "ReplicaSet")]}]}]}),
        "/apis/apps/v1/namespaces/ns/deployments" => {
            json!({"items": [deployment("web", paused), deployment("api", paused)]})
        }
        "/apis/apps/v1/namespaces/ns/deployments/web" => deployment("web", paused),
        "/apis/apps/v1/namespaces/ns/replicasets" => json!({"items": [
            replica_set("2", "web:2", "u1", None),
            replica_set("1", "web:1", "u1", Some("first")),
            // Same owner name, another controller.
            replica_set("7", "other:1", "u2", None),
        ]}),
        "/apis/apps/v1/namespaces/ns/replicasets/web-1" => replica_set("1", "web:1", "u1", None),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

async fn start(paused: bool) -> (ApiClient, Seen) {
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
                        let path = req.uri().path().to_string();
                        let pq = req.uri().path_and_query().unwrap().to_string();
                        let content_type = req
                            .headers()
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        seen.lock().unwrap().push((
                            method,
                            pq,
                            content_type,
                            String::from_utf8_lossy(&body).into_owned(),
                        ));
                        let v = route(&path, paused);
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

fn args(words: &[&str]) -> RolloutResourceArgs {
    RolloutResourceArgs {
        args: words.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

async fn rollout(client: &ApiClient, command: RolloutCommands) -> anyhow::Result<String> {
    let mut out = Vec::new();
    run(client, command, "ns", false, &mut out).await?;
    Ok(String::from_utf8(out).unwrap())
}

fn history(resources: RolloutResourceArgs, revision: i64) -> RolloutCommands {
    RolloutCommands::History {
        resources,
        revision,
    }
}

fn undo(to_revision: i64, dry_run: &str) -> RolloutCommands {
    RolloutCommands::Undo {
        resources: args(&["deployment/web"]),
        to_revision,
        dry_run: dry_run.into(),
    }
}

fn restart(words: &[&str]) -> RolloutCommands {
    RolloutCommands::Restart {
        resources: args(words),
        field_manager: "kubectl-rollout".into(),
    }
}

fn pause(words: &[&str]) -> RolloutCommands {
    RolloutCommands::Pause {
        resources: args(words),
        field_manager: "kubectl-rollout".into(),
    }
}

fn resume(words: &[&str]) -> RolloutCommands {
    RolloutCommands::Resume {
        resources: args(words),
        field_manager: "kubectl-rollout".into(),
    }
}

fn patches(seen: &Seen) -> Vec<(String, String, String, String)> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|r| r.0 == "PATCH")
        .cloned()
        .collect()
}

#[tokio::test]
async fn deployment_history_lists_the_controlled_replica_sets() {
    let (client, _) = start(false).await;
    let out = rollout(&client, history(args(&["deployment", "web"]), 0))
        .await
        .unwrap();
    assert_eq!(
        out,
        "deployment.apps/web \nREVISION  CHANGE-CAUSE\n1         first\n2         <none>\n\n"
    );
}

#[tokio::test]
async fn deployment_history_of_a_revision_describes_its_template() {
    let (client, _) = start(false).await;
    let out = rollout(&client, history(args(&["deployment/web"]), 1))
        .await
        .unwrap();
    assert!(
        out.starts_with("deployment.apps/web with revision #1\nPod Template:\n"),
        "{out}"
    );
    assert!(out.contains("Image:         web:1\n"), "{out}");
    assert!(out.contains("kubernetes.io/change-cause: first"), "{out}");
    let err = rollout(&client, history(args(&["deployment/web"]), 7))
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "unable to find the specified revision");
}

#[tokio::test]
async fn deployment_history_with_output_prints_the_replica_sets() {
    let (client, _) = start(false).await;
    let resources = RolloutResourceArgs {
        output: Some("name".into()),
        ..args(&["deployment/web"])
    };
    let out = rollout(&client, history(resources, 0)).await.unwrap();
    assert_eq!(out, "replicaset.apps/web-1\nreplicaset.apps/web-2\n");
}

#[tokio::test]
async fn deployment_undo_restores_the_template_and_annotations() {
    let (client, seen) = start(false).await;
    let out = rollout(&client, undo(0, "none")).await.unwrap();
    assert_eq!(out, "deployment.apps/web rolled back\n");
    let sent = patches(&seen);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].1, "/apis/apps/v1/namespaces/ns/deployments/web");
    assert_eq!(sent[0].2, "application/json-patch+json");
    let body: Value = serde_json::from_str(&sent[0].3).unwrap();
    assert_eq!(
        body,
        json!([
            {"op": "replace", "path": "/spec/template", "value": template("web:1", None)},
            {"op": "replace", "path": "/metadata/annotations", "value": {
                "deployment.kubernetes.io/revision": "2",
                "kubernetes.io/change-cause": "first"}},
        ])
    );
}

#[tokio::test]
async fn deployment_undo_skips_a_matching_template_and_refuses_when_paused() {
    let (client, seen) = start(false).await;
    let out = rollout(&client, undo(2, "none")).await.unwrap();
    assert_eq!(
        out,
        "deployment.apps/web skipped rollback (current template already matches revision 2)\n"
    );
    assert!(patches(&seen).is_empty());

    let (client, seen) = start(true).await;
    let err = rollout(&client, undo(1, "none")).await.unwrap_err();
    assert!(
        err.to_string()
            .starts_with("you cannot rollback a paused deployment"),
        "{err}"
    );
    assert!(patches(&seen).is_empty());
}

#[tokio::test]
async fn deployment_undo_dry_run() {
    let (client, seen) = start(false).await;
    let out = rollout(&client, undo(1, "client")).await.unwrap();
    assert!(
        out.starts_with("deployment.apps/web Pod Template:\n"),
        "{out}"
    );
    assert!(out.ends_with(" (dry run)\n"), "{out}");
    assert!(patches(&seen).is_empty());

    let out = rollout(&client, undo(1, "server")).await.unwrap();
    assert_eq!(out, "deployment.apps/web rolled back (server dry run)\n");
    assert_eq!(
        patches(&seen)[0].1,
        "/apis/apps/v1/namespaces/ns/deployments/web?dryRun=All"
    );
}

#[tokio::test]
async fn restart_of_a_type_restarts_every_object() {
    let (client, seen) = start(false).await;
    // The mock answers no PATCH of `api`; `web` is still restarted.
    let err = rollout(&client, restart(&["deploy"])).await.unwrap_err();
    assert!(err.to_string().starts_with("failed to patch:"), "{err}");
    let sent = patches(&seen);
    assert_eq!(sent.len(), 2);
    assert_eq!(
        sent[0].1,
        "/apis/apps/v1/namespaces/ns/deployments/web?fieldManager=kubectl-rollout"
    );
    assert_eq!(sent[0].2, "application/strategic-merge-patch+json");
    let body: Value = serde_json::from_str(&sent[0].3).unwrap();
    assert!(body["spec"]["template"]["metadata"]["annotations"]
        ["kubectl.kubernetes.io/restartedAt"]
        .is_string());
}

#[tokio::test]
async fn pause_and_resume_take_type_slash_name_and_check_the_state() {
    let (client, seen) = start(false).await;
    let out = rollout(&client, pause(&["deployment/web"])).await.unwrap();
    assert_eq!(out, "deployment.apps/web paused\n");
    let err = rollout(&client, resume(&["deployment/web"]))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "error: deployments.apps \"web\" is not paused"
    );
    assert_eq!(patches(&seen).len(), 1);

    let (client, seen) = start(true).await;
    let err = rollout(&client, pause(&["deployment", "web"]))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "error: deployments.apps \"web\" is already paused"
    );
    let err = rollout(&client, restart(&["deployment/web"]))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "error: deployments.apps \"web\" can't restart paused deployment (run rollout resume first)"
    );
    let out = rollout(&client, resume(&["deployment/web"])).await.unwrap();
    assert_eq!(out, "deployment.apps/web resumed\n");
    assert_eq!(patches(&seen)[0].3, r#"{"spec":{"paused":null}}"#);
}

#[tokio::test]
async fn a_resource_is_required() {
    let (client, _) = start(false).await;
    let err = rollout(&client, restart(&[])).await.unwrap_err();
    assert_eq!(err.to_string(), "required resource not specified");
}
