//! `kubectl apply edit-last-applied`
//! (cmd/apply/apply_edit_last_applied.go, `ApplyEditMode` of
//! cmd/util/editor/editoptions.go).

use crate::record_edit::{deployment, spawn_server};
use serde_json::{json, Value};
use std::process::Output;

const LAST_APPLIED: &str = "kubectl.kubernetes.io/last-applied-configuration";
const SCALE_UP: &str = "sed -i /replicas/s/1/2/";

struct Run {
    out: Output,
    bodies: Vec<Value>,
    lines: Vec<String>,
}

impl Run {
    fn stdout(&self) -> String {
        String::from_utf8_lossy(&self.out.stdout).into_owned()
    }

    fn stderr(&self) -> String {
        String::from_utf8_lossy(&self.out.stderr).into_owned()
    }
}

fn run(object: Value, editor: &str, args: &[&str]) -> Run {
    let (url, bodies, lines) = spawn_server(object);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("web.yaml"),
        "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\n",
    )
    .unwrap();
    let out = crate::kubectl()
        .current_dir(dir.path())
        .args(["--server", &url, "--cache-dir", "cache"])
        .args(["apply", "edit-last-applied"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("KUBE_EDITOR", editor)
        .output()
        .unwrap();
    let bodies = bodies.lock().unwrap().clone();
    let lines = lines.lock().unwrap().clone();
    Run { out, bodies, lines }
}

/// `annotationPatch`: a JSON merge patch of the annotation, which holds the
/// edited object as `UnstructuredJSONScheme` encodes it.
#[test]
fn takes_a_resource_name_and_patches_the_annotation() {
    let run = run(deployment(), SCALE_UP, &["deployment/web"]);
    assert!(run.out.status.success(), "{}", run.stderr());
    assert_eq!(run.stdout(), "deployment.apps/web edited\n");
    assert_eq!(
        run.bodies,
        [json!({"metadata": {"annotations": {LAST_APPLIED: concat!(
            r#"{"apiVersion":"apps/v1","kind":"Deployment","#,
            r#""metadata":{"name":"web","namespace":"default"},"#,
            r#""spec":{"replicas":2}}"#,
            "\n"
        )}}})]
    );
    let patch = run.lines.iter().find(|l| l.starts_with("PATCH ")).unwrap();
    assert!(
        patch.starts_with("PATCH /apis/apps/v1/namespaces/default/deployments/web?"),
        "{patch}"
    );
    assert!(
        patch.contains("fieldManager=kubectl-client-side-apply"),
        "{patch}"
    );
}

#[test]
fn takes_a_file_and_prints_in_the_output_format() {
    let run = run(deployment(), SCALE_UP, &["-f", "web.yaml", "-o", "json"]);
    assert!(run.out.status.success(), "{}", run.stderr());
    assert_eq!(run.bodies.len(), 1);
    let printed: Value = serde_json::from_str(&run.stdout()).unwrap();
    assert_eq!(printed["spec"]["replicas"], 2);
}

#[test]
fn an_object_without_the_annotation_is_an_error() {
    let mut object = deployment();
    object["metadata"]["annotations"] = json!({});
    let run = run(object, SCALE_UP, &["deployment", "web"]);
    assert!(!run.out.status.success());
    assert!(run.bodies.is_empty());
    assert!(
        run.stderr().contains(
            "no last-applied-configuration annotation found on resources, to create the \
             annotation, use command `kubectl apply set-last-applied --create-annotation`"
        ),
        "{}",
        run.stderr()
    );
}

/// `resource.RequireNamespace` on the edited objects.
#[test]
fn the_namespace_cannot_be_changed() {
    let editor = "sed -i s/namespace:.default/namespace:\\ other/";
    let run = run(deployment(), editor, &["deployment", "web"]);
    assert!(!run.out.status.success());
    assert!(run.bodies.is_empty());
    assert!(
        run.stderr()
            .contains("the namespace from the provided object \"other\" does not match"),
        "{}",
        run.stderr()
    );
}
