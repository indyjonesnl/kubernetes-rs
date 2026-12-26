//! The `namespace` field of a kustomization (vendor/sigs.k8s.io/kustomize/api/:
//! filters/namespace/namespace.go, internal/builtins/NamespaceTransformer.go)
//! and the references that carry a namespace (filters/nameref/nameref.go,
//! `setMapping`).

use kubernetes_rs_kubectl::commands::kustomize::build;
use serde_json::{json, Value};

/// Builds a root kustomization of `files`, the first of them being it.
fn run(files: &[(&str, &str)]) -> anyhow::Result<Vec<Value>> {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    Ok(build(dir.path())?
        .iter()
        .map(|d| serde_json::to_value(d).unwrap())
        .collect())
}

fn find<'a>(docs: &'a [Value], kind: &str) -> &'a Value {
    docs.iter().find(|d| d["kind"] == kind).unwrap()
}

#[test]
fn namespace_is_set_on_namespaced_objects_only() {
    let docs = run(&[
        ("kustomization.yaml", "namespace: prod\nresources:\n- all.yaml\n"),
        (
            "all.yaml",
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n---\n\
             apiVersion: v1\nkind: Secret\nmetadata:\n  name: b\n  namespace: old\n---\n\
             apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata:\n  name: c\n---\n\
             apiVersion: v1\nkind: Namespace\nmetadata:\n  name: old\n---\n\
             apiVersion: example.com/v1\nkind: Namespace\nmetadata:\n  name: other\n",
        ),
    ])
    .unwrap();
    assert_eq!(find(&docs, "ConfigMap")["metadata"]["namespace"], "prod");
    assert_eq!(find(&docs, "Secret")["metadata"]["namespace"], "prod");
    assert_eq!(find(&docs, "ClusterRole")["metadata"], json!({"name": "c"}));
    let namespaces: Vec<_> = docs.iter().filter(|d| d["kind"] == "Namespace").collect();
    let core = namespaces.iter().find(|d| d["apiVersion"] == "v1").unwrap();
    assert_eq!(core["metadata"], json!({"name": "prod"}));
    // A custom kind called Namespace is namespaced and keeps its name.
    let custom = namespaces.iter().find(|d| d["apiVersion"] != "v1").unwrap();
    assert_eq!(
        custom["metadata"],
        json!({"name": "other", "namespace": "prod"})
    );
}

#[test]
fn namespace_of_the_outer_kustomization_wins() {
    let docs = run(&[
        (
            "kustomization.yaml",
            "namespace: outer\nresources:\n- base\n",
        ),
        (
            "base/kustomization.yaml",
            "namespace: inner\nresources:\n- a.yaml\n",
        ),
        (
            "base/a.yaml",
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n",
        ),
    ])
    .unwrap();
    assert_eq!(docs[0]["metadata"]["namespace"], "outer");
}

#[test]
fn namespace_updates_the_default_subjects_and_service_fields() {
    let docs = run(&[
        ("kustomization.yaml", "namespace: prod\nresources:\n- all.yaml\n"),
        (
            "all.yaml",
            "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRoleBinding\nmetadata:\n  name: b\n\
             subjects:\n- kind: ServiceAccount\n  name: default\n- kind: ServiceAccount\n  name: other\n  namespace: kept\n---\n\
             apiVersion: apiregistration.k8s.io/v1\nkind: APIService\nmetadata:\n  name: v1.example.com\n---\n\
             apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: as.example.com\n",
        ),
    ])
    .unwrap();
    assert_eq!(
        find(&docs, "ClusterRoleBinding")["subjects"],
        json!([
            {"kind": "ServiceAccount", "name": "default", "namespace": "prod"},
            {"kind": "ServiceAccount", "name": "other", "namespace": "kept"},
        ])
    );
    assert_eq!(
        find(&docs, "APIService")["spec"]["service"]["namespace"],
        "prod"
    );
    // The CustomResourceDefinition field spec does not create the field.
    assert!(find(&docs, "CustomResourceDefinition")
        .get("spec")
        .is_none());
}

#[test]
fn references_follow_a_moved_service_account_and_service() {
    let docs = run(&[
        ("kustomization.yaml", "namespace: prod\nresources:\n- all.yaml\n"),
        (
            "all.yaml",
            "apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: app\n  namespace: apps\n---\n\
             apiVersion: v1\nkind: Service\nmetadata:\n  name: hook\n---\n\
             apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRoleBinding\nmetadata:\n  name: b\n\
             subjects:\n- kind: ServiceAccount\n  name: app\n  namespace: apps\n- kind: ServiceAccount\n  name: app\n  namespace: elsewhere\n---\n\
             apiVersion: admissionregistration.k8s.io/v1\nkind: ValidatingWebhookConfiguration\nmetadata:\n  name: w\n\
             webhooks:\n- name: a.example.com\n  clientConfig:\n    service:\n      name: hook\n      namespace: default\n- name: b.example.com\n  clientConfig:\n    service:\n      name: missing\n      namespace: default\n",
        ),
    ])
    .unwrap();
    assert_eq!(
        find(&docs, "ClusterRoleBinding")["subjects"],
        json!([
            {"kind": "ServiceAccount", "name": "app", "namespace": "prod"},
            {"kind": "ServiceAccount", "name": "app", "namespace": "elsewhere"},
        ])
    );
    let webhooks = &find(&docs, "ValidatingWebhookConfiguration")["webhooks"];
    assert_eq!(webhooks[0]["clientConfig"]["service"]["namespace"], "prod");
    assert_eq!(
        webhooks[1]["clientConfig"]["service"]["namespace"],
        "default"
    );
}

/// Only an object some transformer touched has previous ids, which
/// `previousNameMatches` requires (filters/nameref/nameref.go).
#[test]
fn a_subject_of_an_untransformed_service_account_is_left_alone() {
    let docs = run(&[
        ("kustomization.yaml", "resources:\n- all.yaml\n"),
        (
            "all.yaml",
            "apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: app\n  namespace: apps\n---\n\
             apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRoleBinding\nmetadata:\n  name: b\n\
             subjects:\n- kind: ServiceAccount\n  name: app\n",
        ),
    ])
    .unwrap();
    assert_eq!(
        find(&docs, "ClusterRoleBinding")["subjects"],
        json!([{"kind": "ServiceAccount", "name": "app"}])
    );
}

#[test]
fn namespace_that_merges_two_objects_is_an_id_conflict() {
    let error = run(&[
        (
            "kustomization.yaml",
            "namespace: prod\nresources:\n- all.yaml\n",
        ),
        (
            "all.yaml",
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  namespace: one\n---\n\
             apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  namespace: two\n",
        ),
    ])
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("namespace transformation produces ID conflict"),
        "{error:#}"
    );
}
