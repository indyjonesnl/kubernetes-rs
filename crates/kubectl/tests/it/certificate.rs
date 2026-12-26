//! `kubectl certificate approve|deny` over the resource builder
//! (`modifyCertificateCondition`, pkg/cmd/certificates/certificates.go).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::certificate::{execute, CertificateArgs, Decision};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// (method, path, body)
type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

const CSRS: &str = "/apis/certificates.k8s.io/v1/certificatesigningrequests";

fn csr(name: &str, conditions: &[&str]) -> Value {
    let conditions: Vec<Value> = conditions
        .iter()
        .map(|t| json!({"type": t, "status": "True"}))
        .collect();
    json!({"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest",
        "metadata": {"name": name}, "status": {"conditions": conditions}})
}

fn route(path: &str) -> Value {
    match path.strip_prefix(CSRS).unwrap_or(path) {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": []}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": "certificates.k8s.io"}, "versions": [{"version": "v1",
                "freshness": "Current", "resources": [{"resource": "certificatesigningrequests",
                    "scope": "Cluster", "singularResource": "certificatesigningrequest",
                    "responseKind": {"group": "certificates.k8s.io", "version": "v1",
                        "kind": "CertificateSigningRequest"},
                    "verbs": ["get", "list", "update"]}]}]}]}),
        "/pending" | "/pending/approval" => csr("pending", &[]),
        "/approved" | "/approved/approval" => csr("approved", &["Approved"]),
        "/denied" => csr("denied", &["Denied"]),
        "/busy" | "/busy/approval" => csr("busy", &[]),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

/// The first update of "busy" conflicts.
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
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let conflict = {
                            let mut seen = seen.lock().unwrap();
                            let first =
                                !seen.iter().any(|r: &(String, String, String)| r.0 == "PUT");
                            let conflict =
                                method == "PUT" && path.ends_with("/busy/approval") && first;
                            seen.push((
                                method,
                                path.clone(),
                                String::from_utf8_lossy(&body).into_owned(),
                            ));
                            conflict
                        };
                        let v = if conflict {
                            json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                                "code": 409, "reason": "Conflict", "message": "modified"})
                        } else {
                            route(&path)
                        };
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

fn names(names: &[&str]) -> CertificateArgs {
    CertificateArgs {
        csr_names: names.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

async fn run(client: &ApiClient, d: Decision, a: &CertificateArgs) -> (String, Option<String>) {
    let mut out = Vec::new();
    let err = execute(client, d, a, &mut out).await.err();
    (String::from_utf8(out).unwrap(), err.map(|e| e.to_string()))
}

fn puts(seen: &Seen) -> Vec<(String, Value)> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|r| r.0 == "PUT")
        .map(|r| (r.1.clone(), serde_json::from_str(&r.2).unwrap()))
        .collect()
}

#[tokio::test]
async fn approve_adds_the_condition_through_the_approval_subresource() {
    let (client, seen) = start().await;
    let (out, err) = run(&client, Decision::Approve, &names(&["pending"])).await;
    assert_eq!(err, None);
    assert_eq!(
        out,
        "certificatesigningrequest.certificates.k8s.io/pending approved\n"
    );
    let puts = puts(&seen);
    assert_eq!(puts[0].0, format!("{CSRS}/pending/approval"));
    let condition = &puts[0].1["status"]["conditions"][0];
    assert_eq!(condition["type"], "Approved");
    assert_eq!(condition["status"], "True");
    assert_eq!(condition["reason"], "KubectlApprove");
    assert_eq!(condition["lastUpdateTime"].as_str().unwrap().len(), 20);
}

#[tokio::test]
async fn an_existing_condition_is_updated_only_with_force() {
    let (client, seen) = start().await;
    let mut a = names(&["approved"]);
    let (out, _) = run(&client, Decision::Approve, &a).await;
    assert_eq!(
        out,
        "certificatesigningrequest.certificates.k8s.io/approved approved\n"
    );
    assert_eq!(puts(&seen).len(), 0);
    a.force = true;
    run(&client, Decision::Approve, &a).await;
    let puts = puts(&seen);
    assert_eq!(puts.len(), 1);
    assert_eq!(
        puts[0].1["status"]["conditions"].as_array().unwrap().len(),
        1
    );
}

/// `--force` does not undo the opposite decision, and the other names are
/// still processed (`ContinueOnError`).
#[tokio::test]
async fn the_opposite_decision_is_an_error_even_with_force() {
    let (client, seen) = start().await;
    let mut a = names(&["denied", "certificatesigningrequests/pending"]);
    a.force = true;
    let (out, err) = run(&client, Decision::Approve, &a).await;
    assert_eq!(
        err.unwrap(),
        "certificate signing request \"denied\" is already Denied"
    );
    assert_eq!(
        out,
        "certificatesigningrequest.certificates.k8s.io/pending approved\n"
    );
    assert_eq!(puts(&seen).len(), 1);
}

#[tokio::test]
async fn a_conflict_is_retried_with_a_fresh_object() {
    let (client, seen) = start().await;
    let (out, err) = run(&client, Decision::Deny, &names(&["busy"])).await;
    assert_eq!(err, None);
    assert_eq!(
        out,
        "certificatesigningrequest.certificates.k8s.io/busy denied\n"
    );
    assert_eq!(puts(&seen).len(), 2);
}

#[tokio::test]
async fn files_select_the_objects_and_output_prints_them() {
    let (client, _) = start().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("csr.yaml");
    std::fs::write(
        &file,
        "apiVersion: certificates.k8s.io/v1\nkind: CertificateSigningRequest\nmetadata:\n  name: pending\n",
    )
    .unwrap();
    let a = CertificateArgs {
        filenames: vec![file.display().to_string()],
        output: Some("name".into()),
        ..Default::default()
    };
    let (out, err) = run(&client, Decision::Deny, &a).await;
    assert_eq!(err, None);
    assert_eq!(
        out,
        "certificatesigningrequest.certificates.k8s.io/pending\n"
    );
    // The object the builder read is printed, not the updated one.
    let a = CertificateArgs {
        output: Some("jsonpath={.status.conditions}".into()),
        ..a
    };
    let (out, _) = run(&client, Decision::Deny, &a).await;
    assert_eq!(out, "[]");
}

#[tokio::test]
async fn names_or_files_are_required() {
    let (client, _) = start().await;
    let (_, err) = run(&client, Decision::Approve, &names(&[])).await;
    assert_eq!(
        err.unwrap(),
        "one or more CSRs must be specified as <name> or -f <filename>"
    );
}
