//! What a refused `kubectl create <generator>` prints: each generator's `Run`
//! in `staging/src/k8s.io/kubectl/pkg/cmd/create` either wraps the server
//! error with `fmt.Errorf("failed to create ...: %v", err)`, which leaves only
//! `Status.Message`, or returns it as is.

use clap::Parser;
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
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

fn group(name: &str, resources: &[(&str, &str, bool)]) -> Value {
    let resources: Vec<Value> = resources
        .iter()
        .map(|(resource, kind, namespaced)| {
            json!({"resource": resource,
                "scope": if *namespaced { "Namespaced" } else { "Cluster" },
                "responseKind": {"group": name, "version": "v1", "kind": kind},
                "singularResource": kind.to_lowercase(), "verbs": ["create", "get"]})
        })
        .collect();
    json!({"metadata": {"name": name},
        "versions": [{"version": "v1", "freshness": "Current", "resources": resources}]})
}

fn discovery(path: &str) -> Value {
    let items = if path == "/api" {
        json!([group(
            "",
            &[
                ("configmaps", "ConfigMap", true),
                ("namespaces", "Namespace", false),
                ("resourcequotas", "ResourceQuota", true),
                ("secrets", "Secret", true),
                ("services", "Service", true),
            ]
        )])
    } else {
        json!([group(
            "policy",
            &[("poddisruptionbudgets", "PodDisruptionBudget", true)]
        )])
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": items})
}

/// The line `kubectl create <argv>` ends with when the server answers its POST
/// with a `code`/`reason` status.
async fn refused(argv: &[&str], code: u16, reason: &'static str) -> String {
    let body = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
        "message": "refused", "reason": reason, "code": code});
    failed(argv, code, body).await
}

/// The line `kubectl create <argv>` ends with when the server answers its POST
/// with `code` and `body`.
async fn failed(argv: &[&str], code: u16, body: Value) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let body = body.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let (status, body) = if req.method() == Method::POST {
                        (StatusCode::from_u16(code).unwrap(), body.clone())
                    } else {
                        (StatusCode::OK, discovery(req.uri().path()))
                    };
                    let kind = if req.method() != Method::POST {
                        "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"
                    } else {
                        "application/json"
                    };
                    let response = Response::builder()
                        .status(status)
                        .header("content-type", kind)
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap();
                    async move { Ok::<_, hyper::Error>(response) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    let cli = Cli::try_parse_from(["create"].iter().chain(argv)).unwrap();
    let client = ApiClient::new(&url, false, None).unwrap();
    let err = execute_subcommand(&client, &cli.command, "test", false)
        .await
        .unwrap_err();
    kubernetes_rs_kubectl::check_err::message(&err)
}

#[tokio::test]
async fn a_generator_names_what_it_failed_to_create() {
    for (argv, want) in [
        (&["configmap", "x"][..], "configmap: "),
        (&["quota", "x"], "quota: "),
        (
            &["pdb", "x", "--selector=a=b", "--min-available=1"],
            "poddisruptionbudgets: ",
        ),
        // create_secret*.go have no colon.
        (&["secret", "generic", "x"], "secret "),
        // `o.Type` is the service type.
        (
            &["service", "clusterip", "x", "--tcp=80"],
            "ClusterIP service: ",
        ),
        (
            &["service", "externalname", "x", "--external-name=a.example"],
            "ExternalName service: ",
        ),
    ] {
        assert_eq!(
            refused(argv, 409, "AlreadyExists").await,
            format!("error: failed to create {want}refused"),
            "{argv:?}"
        );
    }
}

/// `%v` of the `StatusError` is its message alone, whatever the reason.
#[tokio::test]
async fn a_wrapped_status_loses_its_reason_text() {
    assert_eq!(
        refused(&["configmap", "x"], 401, "Unauthorized").await,
        "error: failed to create configmap: refused"
    );
    assert_eq!(
        refused(&["token", "x"], 404, "NotFound").await,
        "error: failed to create token: refused"
    );
}

/// `len(response.Status.Token) == 0` (create_token.go, `TokenOptions.Run`): an
/// absent token and an empty one are the same failure.
#[tokio::test]
async fn a_response_without_a_token_is_an_error() {
    for status in [json!({}), json!({"token": ""})] {
        let body = json!({"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
            "status": status});
        assert_eq!(
            failed(&["token", "x"], 201, body).await,
            "error: failed to create token: no token in server response",
            "{status}"
        );
    }
}

/// create_namespace.go (like create_role.go and create_clusterrole.go)
/// returns the error unwrapped.
#[tokio::test]
async fn a_namespace_keeps_the_server_status() {
    assert_eq!(
        refused(&["namespace", "x"], 409, "AlreadyExists").await,
        "Error from server (AlreadyExists): refused"
    );
}
