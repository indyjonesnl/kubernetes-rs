//! `rollout history` / `rollout undo` for DaemonSets and StatefulSets through
//! ControllerRevisions (`kubectl/pkg/polymorphichelpers/{history,rollback}.go`).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::rollout::{rollout_history, rollout_undo, type_and_name};
use kubernetes_rs_kubectl::commands::rollout_revisions::{view_history, RevisionedKind};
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

fn template(image: &str) -> Value {
    json!({"metadata": {"labels": {"app": "web"}},
        "spec": {"containers": [{"name": "web", "image": image}]}})
}

fn revision(name: &str, number: i64, image: &str, owner: &str) -> Value {
    let mut tmpl = template(image);
    tmpl["$patch"] = json!("replace");
    json!({"metadata": {"name": name, "namespace": "default",
            "ownerReferences": [{"controller": true, "uid": owner, "name": "web",
                "apiVersion": "apps/v1", "kind": "DaemonSet"}]},
        "revision": number, "data": {"spec": {"template": tmpl}}})
}

fn workload(kind: &str) -> Value {
    json!({"apiVersion": "apps/v1", "kind": kind,
        "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
        "spec": {"selector": {"matchLabels": {"app": "web"}}, "template": template("web:2")}})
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
                        let response = match path.as_str() {
                            "/apis/apps/v1/namespaces/default/daemonsets/web" => {
                                Some(workload("DaemonSet"))
                            }
                            "/apis/apps/v1/namespaces/default/statefulsets/web" => {
                                Some(workload("StatefulSet"))
                            }
                            "/apis/apps/v1/namespaces/default/controllerrevisions" => {
                                Some(json!({"items": [
                                    revision("web-b", 2, "web:2", "u1"),
                                    revision("web-a", 1, "web:1", "u1"),
                                    revision("other", 7, "other:1", "u2"),
                                ]}))
                            }
                            _ => None,
                        };
                        let (status, body) = match response {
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
    (ApiClient::new(&url, true, None).unwrap(), seen)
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
async fn history_of_daemon_set_and_stateful_set_lists_their_controller_revisions() {
    for kind in ["daemonset", "statefulset"] {
        let (client, seen) = start().await;
        rollout_history(&client, kind, "web", "default", None)
            .await
            .unwrap();
        assert!(seen
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.1
                == "/apis/apps/v1/namespaces/default/controllerrevisions?labelSelector=app=web"));
    }
}

#[tokio::test]
async fn history_of_a_missing_revision_fails() {
    let (client, _) = start().await;
    // revision 7 belongs to another controller
    let err = rollout_history(&client, "daemonset", "web", "default", Some(7))
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "unable to find the specified revision");
}

#[tokio::test]
async fn undo_sends_the_previous_revision_as_a_strategic_merge_patch() {
    for (kind, plural) in [("daemonset", "daemonsets"), ("statefulset", "statefulsets")] {
        let (client, seen) = start().await;
        rollout_undo(&client, kind, "web", "default", None)
            .await
            .unwrap();
        let sent = patches(&seen);
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0].1,
            format!("/apis/apps/v1/namespaces/default/{plural}/web")
        );
        assert_eq!(sent[0].2, "application/strategic-merge-patch+json");
        let body: Value = serde_json::from_str(&sent[0].3).unwrap();
        assert_eq!(body, revision("web-a", 1, "web:1", "u1")["data"]);
    }
}

#[tokio::test]
async fn undo_to_the_current_template_is_skipped() {
    let (client, seen) = start().await;
    rollout_undo(&client, "daemonset", "web", "default", Some(2))
        .await
        .unwrap();
    assert!(patches(&seen).is_empty());
}

#[tokio::test]
async fn undo_to_an_unknown_revision_fails() {
    let (client, _) = start().await;
    let err = rollout_undo(&client, "statefulset", "web", "default", Some(9))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "unable to find specified revision 9 in history"
    );
}

#[tokio::test]
async fn history_prints_the_revision_table_and_a_revision_template() {
    let (client, _) = start().await;
    let kind = RevisionedKind::parse("ds").unwrap();
    let table = view_history(&client, kind, "default", "web", 0)
        .await
        .unwrap();
    assert_eq!(
        table,
        "REVISION  CHANGE-CAUSE\n1         <none>\n2         <none>\n"
    );
    let one = view_history(&client, kind, "default", "web", 1)
        .await
        .unwrap();
    assert!(one.starts_with("Pod Template:\n  Labels:"), "{one}");
    assert!(one.contains("Image:         web:1\n"), "{one}");
}

#[test]
fn resource_arguments_take_both_forms() {
    assert_eq!(type_and_name("ds", Some("web")).unwrap(), ("ds", "web"));
    assert_eq!(type_and_name("ds/web", None).unwrap(), ("ds", "web"));
    assert!(type_and_name("ds/web", Some("x")).is_err());
    assert!(type_and_name("ds", None).is_err());
}
