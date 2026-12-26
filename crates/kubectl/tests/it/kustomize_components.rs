//! The `components` field of a kustomization
//! (vendor/sigs.k8s.io/kustomize/api/internal/target/kusttarget.go,
//! `accumulateComponents` and `accumulateDirectory`).

use kubernetes_rs_kubectl::commands::kustomize::build;
use serde_json::{json, Value};

const COMPONENT: &str = "apiVersion: kustomize.config.k8s.io/v1alpha1\nkind: Component\n";

/// Builds the kustomization in `overlay` of a tree of `files`.
fn run(files: &[(&str, &str)]) -> anyhow::Result<Vec<Value>> {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    Ok(build(&dir.path().join("overlay"))?
        .iter()
        .map(|d| serde_json::to_value(d).unwrap())
        .collect())
}

fn config_map(name: &str) -> String {
    format!("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {name}\n")
}

#[test]
fn a_component_adds_to_and_transforms_what_was_accumulated() {
    let base = config_map("base");
    let own = config_map("own");
    let component = format!(
        "{COMPONENT}resources:\n- own.yaml\nnamePrefix: c-\nconfigMapGenerator:\n\
         - name: generated\n  behavior: merge\n  literals: [b=2]\n"
    );
    let docs = run(&[
        (
            "overlay/kustomization.yaml",
            "resources:\n- ../base\ncomponents:\n- ../component\nnameSuffix: -o\n",
        ),
        (
            "base/kustomization.yaml",
            "resources:\n- base.yaml\nconfigMapGenerator:\n- name: generated\n  literals: [a=1]\n",
        ),
        ("base/base.yaml", &base),
        ("component/kustomization.yaml", &component),
        ("component/own.yaml", &own),
    ])
    .unwrap();
    let names: Vec<&str> = docs
        .iter()
        .map(|d| d["metadata"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(names.len(), 3, "{names:?}");
    assert!(names.contains(&"c-base-o") && names.contains(&"c-own-o"));
    let generated = docs.iter().find(|d| d.get("data").is_some()).unwrap();
    assert_eq!(generated["data"], json!({"a": "1", "b": "2"}));
}

#[test]
fn components_run_in_order_and_may_nest() {
    let base = config_map("base");
    let first = format!("{COMPONENT}components:\n- ../inner\nnamePrefix: first-\n");
    let inner = format!("{COMPONENT}namePrefix: inner-\n");
    let second = format!("{COMPONENT}namePrefix: second-\n");
    let docs = run(&[
        (
            "overlay/kustomization.yaml",
            "resources:\n- base.yaml\ncomponents:\n- ../first\n- ../second\n",
        ),
        ("overlay/base.yaml", &base),
        ("first/kustomization.yaml", &first),
        ("inner/kustomization.yaml", &inner),
        ("second/kustomization.yaml", &second),
    ])
    .unwrap();
    assert_eq!(docs[0]["metadata"]["name"], "second-first-inner-base");
}

#[test]
fn only_a_component_is_a_component() {
    let error = |files: &[(&str, &str)]| format!("{:#}", run(files).unwrap_err());
    let e = error(&[
        ("overlay/kustomization.yaml", "components:\n- ../other\n"),
        ("other/kustomization.yaml", "namePrefix: a-\n"),
    ]);
    assert!(
        e.contains("accumulating components: accumulateDirectory: "),
        "{e}"
    );
    assert!(e.contains("expected kind 'Component' for path '"), "{e}");
    assert!(e.contains("' but got 'Kustomization'"), "{e}");
    let e = error(&[
        ("overlay/kustomization.yaml", "resources:\n- ../other\n"),
        (
            "other/kustomization.yaml",
            &format!("{COMPONENT}namePrefix: a-\n"),
        ),
    ]);
    assert!(e.contains("expected kind != 'Component' for path '"), "{e}");
    let e = error(&[("overlay/kustomization.yaml", "components:\n- ../missing\n")]);
    assert!(e.contains("accumulating components: loader.New "), "{e}");
}
