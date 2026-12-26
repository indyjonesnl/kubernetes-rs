//! `kubectl expose` through the binary, against an in-process API server.
//! Cases follow `staging/src/k8s.io/kubectl/pkg/cmd/expose/expose_test.go`.

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

/// (method, path-and-query, body)
type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

struct Mock {
    url: String,
    seen: Seen,
}

impl Mock {
    fn posts(&self) -> Vec<(String, Value)> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "POST")
            .map(|(_, p, b)| (p.clone(), serde_json::from_str(b).unwrap()))
            .collect()
    }
}

fn resource(plural: &str, kind: &str, group: &str, short: &str) -> Value {
    json!({"resource": plural, "scope": "Namespaced", "shortNames": [short],
        "responseKind": {"group": group, "kind": kind,
            "version": if group == "extensions" { "v1beta1" } else { "v1" }},
        "singularResource": kind.to_lowercase(), "verbs": ["get", "list", "create"]})
}

fn discovery(path: &str) -> Value {
    let group = |name: &str, version: &str, resources: Vec<Value>| {
        json!({"metadata": {"name": name},
            "versions": [{"version": version, "freshness": "Current", "resources": resources}]})
    };
    let items = match path {
        "/api" => vec![group(
            "",
            "v1",
            vec![
                resource("pods", "Pod", "", "po"),
                resource("services", "Service", "", "svc"),
                resource("configmaps", "ConfigMap", "", "cm"),
            ],
        )],
        _ => vec![
            group(
                "apps",
                "v1",
                vec![resource("deployments", "Deployment", "apps", "deploy")],
            ),
            group(
                "extensions",
                "v1beta1",
                vec![
                    resource("deployments", "Deployment", "extensions", "deploy"),
                    resource("replicasets", "ReplicaSet", "extensions", "rs"),
                ],
            ),
        ],
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
        "items": items})
}

/// The objects a GET finds.
fn object(path: &str) -> Option<Value> {
    let name = path.rsplit('/').next().unwrap_or_default();
    let meta = json!({"name": name, "namespace": "default", "labels": {"app": "go"}});
    Some(match path {
        p if p.ends_with("/services/baz") => json!({"apiVersion": "v1", "kind": "Service",
            "metadata": meta, "spec": {"selector": {"app": "go"}}}),
        p if p.ends_with("/deployments/web") => json!({"apiVersion": "apps/v1",
            "kind": "Deployment", "metadata": meta, "spec": {
                "selector": {"matchLabels": {"app": "go"}},
                "template": {"spec": {"containers": [{"name": "c", "ports": [
                    {"containerPort": 80}, {"containerPort": 53, "protocol": "UDP"},
                    {"containerPort": 53}]}]}}}}),
        p if p.contains("/pods/a-") => json!({"apiVersion": "v1", "kind": "Pod",
            "metadata": meta, "spec": {"containers": [{"name": "c"}]}}),
        p if p.ends_with("/configmaps/cm") => {
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta})
        }
        _ => return None,
    })
}

async fn start() -> Mock {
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
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let body = String::from_utf8_lossy(&body).to_string();
                        seen.lock()
                            .unwrap()
                            .push((method.clone(), pq.clone(), body.clone()));
                        let (code, reply) = match (method.as_str(), pq.as_str()) {
                            (_, "/api" | "/apis") => (200, discovery(&pq).to_string()),
                            ("POST", _) => (201, body),
                            _ => match object(&pq) {
                                Some(o) => (200, o.to_string()),
                                None => (
                                    404,
                                    json!({"kind": "Status", "apiVersion": "v1",
                                    "status": "Failure", "reason": "NotFound", "code": 404,
                                    "message": "not found"})
                                    .to_string(),
                                ),
                            },
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(code)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(reply)))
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

/// Run `kubectl expose` against `m`: (success, stdout, stderr).
async fn expose(m: &Mock, args: &[&str]) -> (bool, String, String) {
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .env("KUBECONFIG", "/dev/null")
        .args(["--server", &m.url, "expose"])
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

/// `TYPE/NAME`, a named `--target-port` (`intstr.Parse`), `--field-manager`
/// and `--save-config`.
#[tokio::test]
async fn named_target_port_field_manager_and_save_config() {
    let m = start().await;
    let (ok, out, err) = expose(
        &m,
        &[
            "svc/baz",
            "--port=14",
            "--target-port=http",
            "--name=foo",
            "--field-manager=me",
            "--save-config",
        ],
    )
    .await;
    assert!(ok, "{err}");
    assert_eq!(out, "service/foo exposed\n");
    let (path, service) = m.posts().remove(0);
    assert_eq!(path, "/api/v1/namespaces/default/services?fieldManager=me");
    assert_eq!(service["spec"]["ports"][0]["targetPort"], "http");
    assert_eq!(service["metadata"]["labels"]["app"], "go");
    assert!(
        service["metadata"]["annotations"]["kubectl.kubernetes.io/last-applied-configuration"]
            .is_string()
    );
}

/// `expose-multiport-object` and `expose-multiprotocol-object`.
#[tokio::test]
async fn several_ports_are_named_and_keep_their_protocols() {
    let m = start().await;
    let (ok, _, err) = expose(&m, &["deploy", "web", "--dry-run=server"]).await;
    assert!(ok, "{err}");
    let (path, service) = m.posts().remove(0);
    assert_eq!(
        path,
        "/api/v1/namespaces/default/services?fieldManager=kubectl-expose&dryRun=All"
    );
    assert_eq!(
        service["spec"]["ports"],
        json!([
            {"name": "port-1", "port": 80, "protocol": "TCP", "targetPort": 80},
            {"name": "port-2-udp", "port": 53, "protocol": "UDP", "targetPort": 53},
            {"name": "port-2-tcp", "port": 53, "protocol": "TCP", "targetPort": 53},
        ])
    );
}

/// `expose-from-file` and a client dry run: nothing is read or created.
#[tokio::test]
async fn filename_and_client_dry_run_print_the_service() {
    let m = start().await;
    let dir = tempfile::tempdir().unwrap();
    let svc = |name: &str| {
        format!("apiVersion: v1\nkind: Service\nmetadata:\n  name: {name}\nspec:\n  selector: {{app: go}}\n  ports:\n  - port: 6379\n")
    };
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/a.yaml"), svc("redis-master")).unwrap();
    let (ok, out, err) = expose(
        &m,
        &[
            "-R",
            "-f",
            dir.path().to_str().unwrap(),
            "--dry-run=client",
            "-o",
            "json",
        ],
    )
    .await;
    assert!(ok, "{err}");
    let service: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(service["metadata"]["name"], "redis-master");
    assert_eq!(service["spec"]["ports"][0]["port"], 6379);
    assert!(m.posts().is_empty());
}

#[tokio::test]
async fn kustomization_is_exposed() {
    let m = start().await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("kustomization.yaml"),
        "resources:\n- p.yaml\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("p.yaml"),
        "apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\n  labels: {app: go}\n",
    )
    .unwrap();
    let (ok, out, err) = expose(&m, &["-k", dir.path().to_str().unwrap(), "--port=80"]).await;
    assert!(ok, "{err}");
    assert_eq!(out, "service/p exposed\n");
}

/// `truncate-name`: the default name is cut to 63 characters.
#[tokio::test]
async fn default_name_is_truncated() {
    let m = start().await;
    let long = format!("a-{}", "b".repeat(80));
    let (ok, out, err) = expose(&m, &["pod", &long, "--port=90", "-o", "name"]).await;
    assert!(ok, "{err}");
    assert_eq!(out, format!("service/{}\n", &long[..63]));
}

/// `expose-headless-service-no-port`.
#[tokio::test]
async fn headless_service_needs_no_port() {
    let m = start().await;
    let (ok, _, err) = expose(&m, &["svc", "baz", "--cluster-ip=None"]).await;
    assert!(ok, "{err}");
    let (_, service) = m.posts().remove(0);
    assert_eq!(service["spec"]["clusterIP"], "None");
    assert!(service["spec"].get("ports").is_none(), "{service}");
}

/// `CanBeExposed` and the errors of `RunExpose`; one failure does not stop the
/// other objects (`ContinueOnError`).
#[tokio::test]
async fn unexposable_objects_are_reported_and_the_rest_exposed() {
    let m = start().await;
    let (ok, _, err) = expose(&m, &["cm", "cm", "--port=1"]).await;
    assert!(!ok);
    assert!(err.contains("cannot expose a ConfigMap"), "{err}");
    let (ok, _, err) = expose(&m, &["svc", "baz"]).await;
    assert!(!ok);
    assert!(
        err.contains("couldn't find port via --port flag or introspection"),
        "{err}"
    );
    let (ok, out, err) = expose(&m, &["svc", "nope", "baz", "--port=1"]).await;
    assert!(!ok);
    assert_eq!(out, "service/baz exposed\n");
    assert!(err.contains("not found"), "{err}");
}

/// `canBeExposed` takes the `extensions` Deployment and ReplicaSet, whose
/// selector falls back to the pod template's labels
/// (`mapBasedSelectorForObject`).
#[tokio::test]
async fn extensions_workloads_fall_back_to_the_template_labels() {
    let m = start().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("w.yaml");
    for (kind, noun) in [("Deployment", "deployment"), ("ReplicaSet", "replica set")] {
        let workload = |spec: &str| {
            format!("apiVersion: extensions/v1beta1\nkind: {kind}\nmetadata:\n  name: w\nspec: {spec}\n")
        };
        let args = [
            "-f",
            file.to_str().unwrap(),
            "--port=80",
            "--dry-run=client",
            "-o",
            "json",
        ];
        let template = "{template: {metadata: {labels: {app: old}}}}";
        std::fs::write(&file, workload(template)).unwrap();
        let (ok, out, err) = expose(&m, &args).await;
        assert!(ok, "{err}");
        let service: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(service["spec"]["selector"], json!({"app": "old"}));

        std::fs::write(&file, workload("{}")).unwrap();
        let (ok, _, err) = expose(&m, &args).await;
        assert!(!ok);
        let want = format!("the {noun} has no labels or selectors and cannot be exposed");
        assert!(err.contains(&want), "{err}");
    }
}

/// `TestExposeOverride` (expose_test.go:683): `--overrides` patches the
/// generated Service by `--override-type`, and the result is decoded as a
/// Service, so a field it does not have is dropped.
#[tokio::test]
async fn overrides_patch_the_generated_service() {
    let added = json!({"port": 1111, "protocol": "TCP", "targetPort": 2222});
    let generated = json!({"port": 14, "protocol": "UDP", "targetPort": 14});
    let spec = r#"{"spec": {"ports": [{"protocol": "TCP", "port": 1111, "targetPort": 2222}]}, "selector": {"app": "go"}}"#;
    let add = |at: u8| {
        format!(
            r#"[{{"op": "add", "path": "/spec/ports/{at}", "value": {{"port": 1111, "protocol": "TCP", "targetPort": 2222}}}}]"#
        )
    };
    let (first, second) = (add(0), add(1));
    for (overrides, kind, ports) in [
        (spec, "merge", vec![&added]),
        (spec, "strategic", vec![&added, &generated]),
        (first.as_str(), "json", vec![&added, &generated]),
        (second.as_str(), "json", vec![&generated, &added]),
    ] {
        let m = start().await;
        let (ok, _, err) = expose(
            &m,
            &[
                "svc/baz",
                "--port=14",
                "--protocol=UDP",
                "--name=foo",
                "--labels=svc=test",
                &format!("--overrides={overrides}"),
                &format!("--override-type={kind}"),
            ],
        )
        .await;
        assert!(ok, "{kind}: {err}");
        let (_, service) = m.posts().remove(0);
        assert_eq!(service["spec"]["ports"], json!(ports), "{kind}");
        assert_eq!(service["spec"]["selector"], json!({"app": "go"}));
        assert_eq!(service["metadata"]["labels"], json!({"svc": "test"}));
        assert_eq!(service["metadata"]["name"], "foo");
        assert!(service["selector"].is_null(), "{service}");
    }
}

/// `merge` is the default, an unknown type and an unregistered kind, and nothing is created.
#[tokio::test]
async fn overrides_default_to_merge_and_are_checked() {
    let m = start().await;
    let (ok, out, err) = expose(
        &m,
        &[
            "svc/baz",
            "--port=14",
            "--dry-run=client",
            "-o=json",
            r#"--overrides={"metadata": {"labels": {"added": "yes"}}}"#,
        ],
    )
    .await;
    assert!(ok, "{err}");
    let service: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(service["metadata"]["labels"]["added"], "yes");
    assert_eq!(service["metadata"]["labels"]["app"], "go");

    for (args, message) in [
        (
            [r#"--overrides={}"#, "--override-type=bogus"],
            "invalid override type: bogus",
        ),
        (
            [r#"--overrides={"kind": "Nope"}"#, "--override-type=merge"],
            "no kind \"Nope\" is registered for version \"v1\"",
        ),
        (
            [
                r#"--overrides={"kind": "ConfigMap", "data": {"a": 1}}"#,
                "--override-type=merge",
            ],
            "cannot unmarshal number 1 into Go struct field ConfigMap.data of type string",
        ),
        (
            [
                r#"--overrides={"spec": {"ports": "80"}}"#,
                "--override-type=merge",
            ],
            "cannot unmarshal string into Go struct field ServiceSpec.ports of type slice",
        ),
        (
            [
                r#"--overrides={"spec": {"ports": [{"port": 4294967296}]}}"#,
                "--override-type=merge",
            ],
            "cannot unmarshal number 4294967296 into Go struct field ServicePort.port of type int32",
        ),
    ] {
        let (ok, _, err) = expose(&m, &[&["svc/baz", "--port=14"][..], &args].concat()).await;
        assert!(!ok, "{args:?}");
        assert!(err.contains(message), "{err}");
    }
    assert!(m.posts().is_empty());
}

/// `RunExpose` creates whatever registered kind the overrides made, at that
/// kind's resource.
#[tokio::test]
async fn overrides_may_change_the_kind() {
    let m = start().await;
    let (ok, out, err) = expose(
        &m,
        &[
            "svc/baz",
            "--port=14",
            r#"--overrides={"kind": "ConfigMap"}"#,
        ],
    )
    .await;
    assert!(ok, "{err}");
    assert_eq!(out, "configmap/baz exposed\n");
    let (path, config_map) = m.posts().remove(0);
    assert_eq!(
        path,
        "/api/v1/namespaces/default/configmaps?fieldManager=kubectl-expose"
    );
    // Decoded as a ConfigMap, which has no `spec`.
    assert!(config_map["spec"].is_null(), "{config_map}");
    assert_eq!(config_map["metadata"]["name"], "baz");
}
