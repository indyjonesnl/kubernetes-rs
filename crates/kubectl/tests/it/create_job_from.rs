//! `kubectl create job --from=cronjob/NAME` (create_job.go `Run`,
//! `createJobFromCronJob`, `Validate`; create_job_test.go
//! `TestCreateJobFromCronJob`).

use std::sync::{Arc, Mutex};

use clap::Parser;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::create::execute_subcommand;
use kubernetes_rs_kubectl::types::CreateCommands;
use serde_json::{json, Value};
use tokio::net::TcpListener;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: CreateCommands,
}

fn resource(name: &str, group: &str, kind: &str, short: &[&str]) -> Value {
    json!({"resource": name, "scope": "Namespaced", "shortNames": short,
        "responseKind": {"group": group, "version": "v1", "kind": kind},
        "singularResource": kind.to_lowercase(), "verbs": ["create", "get"]})
}

fn group(name: &str, resources: Value) -> Value {
    json!({"metadata": {"name": name},
        "versions": [{"version": "v1", "freshness": "Current", "resources": resources}]})
}

fn discovery(path: &str) -> Value {
    let items = if path == "/api" {
        json!([group("", json!([resource("pods", "", "Pod", &["po"])]))])
    } else {
        json!([group(
            "batch",
            json!([
                resource("cronjobs", "batch", "CronJob", &["cj"]),
                resource("jobs", "batch", "Job", &[])
            ])
        )])
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": items})
}

fn cronjob() -> Value {
    json!({"apiVersion": "batch/v1", "kind": "CronJob",
        "metadata": {"name": "my-cj", "namespace": "test", "uid": "uid-1"},
        "spec": {"schedule": "* * * * *", "jobTemplate": {
            "metadata": {"labels": {"app": "a"}, "annotations": {"note": "n"}},
            "spec": {"backoffLimit": 2, "template": {"spec": {
                "containers": [{"name": "c", "image": "busybox"}],
                "restartPolicy": "Never"}}}}}})
}

/// Runs `kubectl create <argv>` in namespace `test` and returns what was posted.
async fn create(argv: &[&str]) -> anyhow::Result<Vec<(String, Value)>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::default();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let seen = seen2.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let seen = seen.clone();
                    async move {
                        let path = req.uri().path().to_string();
                        let post = req.method() == hyper::Method::POST;
                        let body = req.into_body().collect().await?.to_bytes();
                        let mut status = StatusCode::OK;
                        let v = if post {
                            let v: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
                            seen.lock().unwrap().push((path, v.clone()));
                            v
                        } else if path == "/api" || path == "/apis" {
                            discovery(&path)
                        } else if path == "/apis/batch/v1/namespaces/test/cronjobs/my-cj" {
                            cronjob()
                        } else if path == "/api/v1/namespaces/test/pods/p" {
                            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p"}})
                        } else {
                            status = StatusCode::NOT_FOUND;
                            json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                                "reason": "NotFound", "code": 404,
                                "message": "cronjobs.batch \"gone\" not found"})
                        };
                        let mut response = Response::new(Full::new(Bytes::from(v.to_string())));
                        *response.status_mut() = status;
                        Ok::<_, hyper::Error>(response)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    let cli = Cli::try_parse_from(["create"].iter().chain(argv))?;
    let client = ApiClient::new(&url, false, None).unwrap();
    execute_subcommand(&client, &cli.command, "test", false).await?;
    let posts = seen.lock().unwrap().clone();
    Ok(posts)
}

#[tokio::test]
async fn a_job_from_a_cronjob_copies_its_job_template() {
    for from in ["--from=cronjob/my-cj", "--from=cj/my-cj"] {
        let posts = create(&["job", "manual", from]).await.unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].0, "/apis/batch/v1/namespaces/test/jobs");
        let job = &posts[0].1;
        assert_eq!(job["apiVersion"], "batch/v1");
        assert_eq!(job["kind"], "Job");
        assert_eq!(
            job["metadata"],
            json!({"name": "manual", "labels": {"app": "a"},
                "annotations": {"cronjob.kubernetes.io/instantiate": "manual", "note": "n"},
                "ownerReferences": [{"apiVersion": "batch/v1", "kind": "CronJob",
                    "name": "my-cj", "uid": "uid-1", "controller": true}]})
        );
        assert_eq!(job["spec"], cronjob()["spec"]["jobTemplate"]["spec"]);
    }
}

#[tokio::test]
async fn a_job_from_something_else_is_refused() {
    for (from, want) in [
        (
            "--from=cronjob/gone",
            "Error from server (NotFound): cronjobs.batch \"gone\" not found",
        ),
        ("--from=pod/p", "unknown object type *v1.Pod"),
        (
            "--from=cronjob",
            "resource(s) were provided, but no name was specified",
        ),
        (
            "--from=nope/x",
            "the server doesn't have a resource type \"nope\"",
        ),
    ] {
        let e = create(&["job", "j", from]).await.unwrap_err();
        assert_eq!(e.to_string(), want, "{from}");
    }
}

#[tokio::test]
async fn job_flags_are_validated_as_upstream() {
    for (argv, want) in [
        (
            &["job", "j"][..],
            "either --image or --from must be specified",
        ),
        (
            &["job", "j", "--image=i", "--from=cronjob/my-cj"],
            "either --image or --from must be specified",
        ),
        (
            &["job", "j", "--from=cronjob/my-cj", "--", "date"],
            "cannot specify --from and command",
        ),
    ] {
        let e = create(argv).await.unwrap_err();
        assert_eq!(e.to_string(), want, "{argv:?}");
    }
}
