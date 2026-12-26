//! `kubectl create role` / `clusterrole` (create_role.go,
//! create_clusterrole.go and their tests): resources go through the
//! RESTMapper, then `Validate`.

use std::sync::{Arc, Mutex};

use clap::Parser;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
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

fn group(name: &str, resources: &[(&str, &str, &str)]) -> Value {
    let resources: Vec<Value> = resources
        .iter()
        .map(|(resource, kind, short)| {
            json!({"resource": resource, "scope": "Namespaced",
                "shortNames": short.split_terminator(',').collect::<Vec<_>>(),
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
                ("pods", "Pod", "po"),
                ("services", "Service", "svc"),
                ("serviceaccounts", "ServiceAccount", "sa"),
            ]
        )])
    } else {
        json!([
            group(
                "apps",
                &[
                    ("replicasets", "ReplicaSet", "rs"),
                    ("deployments", "Deployment", "deploy")
                ]
            ),
            group("batch", &[("jobs", "Job", "")]),
            group(
                "rbac.authorization.k8s.io",
                &[("roles", "Role", ""), ("clusterroles", "ClusterRole", "")]
            ),
        ])
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": items})
}

/// Runs `kubectl create <argv>` and returns the object it posted, or the line
/// it failed with.
async fn create(argv: &[&str]) -> Result<Value, String> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let posted: Arc<Mutex<Option<Value>>> = Arc::default();
    let posted2 = posted.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let posted = posted2.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let posted = posted.clone();
                    async move {
                        let path = req.uri().path().to_string();
                        let post = req.method() == Method::POST;
                        let body = req.into_body().collect().await?.to_bytes();
                        let (kind, v) = if post {
                            let v: Value = serde_json::from_slice(&body).unwrap();
                            *posted.lock().unwrap() = Some(v.clone());
                            ("application/json", v)
                        } else {
                            (
                                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
                                discovery(&path),
                            )
                        };
                        Ok::<_, hyper::Error>(
                            Response::builder()
                                .header("content-type", kind)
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
    let cli = Cli::try_parse_from(["create"].iter().chain(argv)).unwrap();
    let client = ApiClient::new(&url, false, None).unwrap();
    execute_subcommand(&client, &cli.command, "test", false)
        .await
        .map_err(|e| kubernetes_rs_kubectl::check_err::message(&e))?;
    let body = posted.lock().unwrap().take().unwrap();
    Ok(body)
}

fn rule(group: &str, resources: &[&str], verbs: &[&str]) -> Value {
    json!({"apiGroups": [group], "resources": resources, "verbs": verbs})
}

#[tokio::test]
async fn resources_are_mapped_to_their_group_and_plural() {
    let role = create(&[
        "role",
        "r",
        "--verb=get,list,get",
        "--resource=po,deploy,deployment.apps,rs.apps/scale,pods/log,jobs.batch",
        "--resource=pods",
        "--resource-name=a",
        "--resource-name=a",
    ])
    .await
    .unwrap();
    let verbs = ["get", "list"];
    let mut want = vec![
        rule("", &["pods", "pods/log"], &verbs),
        rule("apps", &["deployments", "replicasets/scale"], &verbs),
        rule("batch", &["jobs"], &verbs),
    ];
    for r in &mut want {
        r["resourceNames"] = json!(["a"]);
    }
    assert_eq!(role["rules"], json!(want));
}

#[tokio::test]
async fn a_star_swallows_the_other_verbs_and_resources() {
    let role = create(&["clusterrole", "r", "--verb=get,*", "--resource=pods,*"])
        .await
        .unwrap();
    assert_eq!(role["rules"], json!([rule("", &["*"], &["*"])]));
    let role = create(&["role", "r", "--verb=get", "--resource=*.apps"])
        .await
        .unwrap();
    assert_eq!(role["rules"], json!([rule("apps", &["*"], &["get"])]));
}

#[tokio::test]
async fn special_verbs_apply_to_their_resources_only() {
    let role = create(&["clusterrole", "r", "--verb=bind", "--resource=clusterroles"])
        .await
        .unwrap();
    assert_eq!(
        role["rules"],
        json!([rule(
            "rbac.authorization.k8s.io",
            &["clusterroles"],
            &["bind"]
        )])
    );
    // `users` is no served resource; the special verb allows it.
    let role = create(&["role", "r", "--verb=impersonate", "--resource=users"])
        .await
        .unwrap();
    assert_eq!(
        role["rules"],
        json!([rule("", &["users"], &["impersonate"])])
    );
    assert_eq!(
        create(&["role", "r", "--verb=bind", "--resource=pods"]).await,
        Err("error: can not perform 'bind' on 'pods' in group ''".to_string())
    );
}

/// An unknown resource verb is only a warning for both commands:
/// `CreateRoleOptions.Validate` and `CreateClusterRoleOptions.Validate`
/// (`test-invalid-verb` of create_clusterrole_test.go wants no error).
#[tokio::test]
async fn a_non_standard_resource_verb_is_not_refused() {
    for command in ["role", "clusterrole"] {
        let role = create(&[command, "r", "--verb=invalid-verb", "--resource=pods"])
            .await
            .unwrap();
        assert_eq!(
            role["rules"],
            json!([rule("", &["pods"], &["invalid-verb"])]),
            "{command}"
        );
    }
}

#[tokio::test]
async fn validate_refuses_what_upstream_refuses() {
    for (argv, want) in [
        (&["role", "r"][..], "error: at least one verb must be specified"),
        (&["role", "r", "--verb=get"], "error: at least one resource must be specified"),
        (
            &["role", "r", "--verb=get", "--resource=.apps"],
            "error: resource must be specified if apiGroup/subresource specified",
        ),
        // `NoResourceMatchError` is printed without `error: `.
        (
            &["role", "r", "--verb=get", "--resource=nothings"],
            "the server doesn't have a resource type \"nothings\"",
        ),
        (
            &["role", "r", "--verb=get", "--resource=pods.apps"],
            "the server doesn't have a resource type \"pods\" in group \"apps\"",
        ),
        (
            &["clusterrole", "r", "--verb=get"],
            "error: one of resource or nonResourceURL must be specified",
        ),
        (
            &["clusterrole", "r", "--verb=list", "--non-resource-url=/a"],
            "error: invalid verb: 'list' for nonResourceURL",
        ),
        (
            &["clusterrole", "r", "--verb=get", "--non-resource-url=a"],
            "error: nonResourceURL should start with /",
        ),
        (
            &["clusterrole", "r", "--verb=get", "--non-resource-url=/*/a"],
            "error: nonResourceURL only supports wildcard matches when '*' is at the end",
        ),
        (
            &["clusterrole", "r", "--aggregation-rule=a=b", "--verb=get"],
            "error: aggregation rule must be specified without nonResourceURLs, verbs, resources or resourceNames",
        ),
        (
            &["clusterrole", "r", "--aggregation-rule=a"],
            "error: malformed pair, expect string=string",
        ),
    ] {
        assert_eq!(create(argv).await, Err(want.to_string()), "{argv:?}");
    }
}

#[tokio::test]
async fn non_resource_urls_and_aggregation_rules_are_comma_lists() {
    let role = create(&[
        "clusterrole",
        "r",
        "--verb=get",
        "--non-resource-url=/a,/b/*,/a",
    ])
    .await
    .unwrap();
    assert_eq!(
        role["rules"],
        json!([{"nonResourceURLs": ["/a", "/b/*"], "verbs": ["get"]}])
    );
    let role = create(&["clusterrole", "r", "--aggregation-rule=a=b,c=d"])
        .await
        .unwrap();
    assert_eq!(
        role["aggregationRule"],
        json!({"clusterRoleSelectors": [{"matchLabels": {"a": "b", "c": "d"}}]})
    );
    assert!(role.get("rules").is_none());
}
