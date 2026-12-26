//! `kubectl rollout status` over the resource builder's targets
//! (`RolloutStatusOptions.Run`,
//! staging/src/k8s.io/kubectl/pkg/cmd/rollout/rollout_status.go).

use crate::apply_prune::{serve, Sent};
use serde_json::{json, Value};
use std::process::Output;
use std::sync::{Arc, Mutex};

const DONE: &str = "deployment \"web\" successfully rolled out\n";
const MANIFEST: &str = "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\n";

fn deployment() -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default", "generation": 1,
            "resourceVersion": "5"},
        "spec": {"replicas": 1},
        "status": {"observedGeneration": 1, "replicas": 1, "updatedReplicas": 1,
            "availableReplicas": 1}})
}

fn server() -> (String, Arc<Mutex<Vec<Sent>>>) {
    serve(|_, sent| {
        if sent.target.contains("sendInitialEvents") {
            return ("422 Unprocessable Entity", json!({}));
        }
        let path = sent.target.split('?').next().unwrap();
        match path.rsplit('/').next().unwrap() {
            "deployments" => (
                "200 OK",
                json!({"apiVersion": "apps/v1", "kind": "DeploymentList",
                    "metadata": {"resourceVersion": "5"}, "items": [deployment()]}),
            ),
            "web" if path.contains("/pods/") => (
                "200 OK",
                json!({"apiVersion": "v1", "kind": "Pod",
                    "metadata": {"name": "web", "namespace": "default"}}),
            ),
            _ => ("200 OK", deployment()),
        }
    })
}

fn status(args: &[&str]) -> Output {
    let (url, _) = server();
    let cache = tempfile::tempdir().unwrap();
    crate::kubectl()
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .args(["rollout", "status", "--timeout=10s"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    assert!(out.status.success(), "{out:?}");
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    assert!(!out.status.success(), "{out:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn a_group_qualified_type_is_resolved() {
    assert_eq!(stdout(&status(&["deployment.apps/web"])), DONE);
}

#[test]
fn directories_are_read_recursively_with_r() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/web.yaml"), MANIFEST).unwrap();
    let out = status(&["-R", "-f", dir.path().to_str().unwrap()]);
    assert_eq!(stdout(&out), DONE);
}

#[test]
fn a_kustomization_is_built() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("web.yaml"), MANIFEST).unwrap();
    std::fs::write(
        dir.path().join("kustomization.yaml"),
        "resources:\n- web.yaml\n",
    )
    .unwrap();
    let out = status(&["-k", dir.path().to_str().unwrap()]);
    assert_eq!(stdout(&out), DONE);
}

/// `StatusViewerFor`.
#[test]
fn a_kind_without_a_status_viewer_is_named() {
    let err = stderr(&status(&["pod/web"]));
    assert!(
        err.contains("no status viewer has been implemented for Pod"),
        "{err}"
    );
}

/// The builder visits with `ContinueOnError`.
#[test]
fn a_failing_resource_does_not_stop_the_others() {
    let out = status(&["pod/web", "deployment/web"]);
    assert!(!out.status.success(), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), DONE, "{out:?}");
}
