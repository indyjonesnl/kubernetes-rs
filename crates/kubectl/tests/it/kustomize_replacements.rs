//! The `replacements` field of a kustomization (vendor/sigs.k8s.io/kustomize/:
//! api/internal/builtins/ReplacementTransformer.go,
//! api/filters/replacement/replacement.go, kyaml/yaml/match.go).

use kubernetes_rs_kubectl::commands::kustomize::build;
use serde_json::{json, Value};

const OBJECTS: &str = "apiVersion: v1
kind: ConfigMap
metadata:
  name: settings
data:
  host: db.example
  port: '8080'
  count: '3'
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
spec:
  replicas: 1
  template:
    spec:
      containers:
      - name: app
        image: app:1
        env:
        - name: URL
          value: http://localhost:80/path
      - name: side
        image: side:1
";

/// Builds `kustomization` over the objects and `files`.
fn run(kustomization: &str, files: &[(&str, &str)]) -> anyhow::Result<Vec<Value>> {
    let dir = tempfile::tempdir().unwrap();
    let root = format!("resources:\n- all.yaml\n{kustomization}");
    let base = [("kustomization.yaml", root.as_str()), ("all.yaml", OBJECTS)];
    for (name, text) in base.iter().chain(files) {
        std::fs::write(dir.path().join(name), text).unwrap();
    }
    Ok(build(dir.path())?
        .iter()
        .map(|d| serde_json::to_value(d).unwrap())
        .collect())
}

fn deployment(docs: &[Value]) -> &Value {
    docs.iter().find(|d| d["kind"] == "Deployment").unwrap()
}

#[test]
fn values_are_copied_into_the_targets() {
    let replacements = "- source:
    kind: ConfigMap
    name: settings
    fieldPath: data.host
  targets:
  - select:
      kind: Deployment
    fieldPaths:
    - spec.template.spec.containers.[name=app].env.[name=URL].value
    options:
      delimiter: /
      index: 2
- source:
    kind: ConfigMap
    fieldPath: data.count
  targets:
  - select:
      name: web
    fieldPaths:
    - spec.replicas
    - spec.template.metadata.annotations.[example.com/count]
    options:
      create: true
- sourceValue: always
  targets:
  - select:
      kind: Deployment
    fieldPaths:
    - spec.template.spec.containers.*.imagePullPolicy
    options:
      create: true
";
    let docs = run(
        "replacements:\n- path: replacements.yaml\n",
        &[("replacements.yaml", replacements)],
    )
    .unwrap();
    let spec = &deployment(&docs)["spec"];
    // The target keeps its type.
    assert_eq!(spec["replicas"], json!(3));
    assert_eq!(
        spec["template"]["metadata"]["annotations"],
        json!({"example.com/count": 3})
    );
    let containers = &spec["template"]["spec"]["containers"];
    assert_eq!(containers[0]["env"][0]["value"], "http://db.example/path");
    assert_eq!(containers[0]["imagePullPolicy"], "always");
    assert_eq!(containers[1]["imagePullPolicy"], "always");
}

#[test]
fn replacements_run_last_and_see_earlier_names() {
    let docs = run(
        "namePrefix: p-\nimages:\n- name: app\n  newTag: '2'\nreplacements:\n\
         - source:\n    kind: Deployment\n    name: web\n    fieldPath: spec.template.spec.containers.0.image\n    options:\n      delimiter: ':'\n      index: 1\n\
         \x20 targets:\n  - select:\n      kind: ConfigMap\n    reject:\n    - name: other\n    fieldPaths:\n    - data.port\n",
        &[],
    )
    .unwrap();
    let settings = docs.iter().find(|d| d["kind"] == "ConfigMap").unwrap();
    assert_eq!(settings["data"]["port"], "2");
}

/// As `kubectl kustomize` 1.35: a made element takes the type of the text,
/// and a field keeps its own.
#[test]
fn types_follow_the_target() {
    let docs = run(
        "replacements:\n- source:\n    kind: ConfigMap\n    fieldPath: data.port\n  targets:\n  - select:\n      kind: Deployment\n    fieldPaths: ['spec.template.spec.containers.[name=app].args.[=x]']\n    options:\n      create: true\n",
        &[],
    )
    .unwrap();
    let containers = &deployment(&docs)["spec"]["template"]["spec"]["containers"];
    assert_eq!(containers[0]["args"], json!([8080]));
    let e = run(
        "replacements:\n- source:\n    kind: ConfigMap\n    fieldPath: data.host\n  targets:\n  - select:\n      kind: Deployment\n    fieldPaths: [spec.replicas]\n",
        &[],
    )
    .unwrap_err();
    assert!(
        format!("{e:#}").contains("cannot decode !!str `db.example` as a !!int"),
        "{e:#}"
    );
}

/// As `kubectl kustomize` 1.35: the match field of a made element is typed by
/// its text (`PathMatcher.doSeq`, kyaml/yaml/match.go).
#[test]
fn made_match_fields_are_typed_by_their_text() {
    let replace = |key: &str, path: &str| {
        let docs = run(
            &format!(
                "replacements:\n- source:\n    kind: ConfigMap\n    fieldPath: data.{key}\n  targets:\n  - select:\n      kind: Deployment\n    fieldPaths: ['spec.template.spec.containers.[name=app].{path}']\n    options:\n      create: true\n"
            ),
            &[],
        )
        .unwrap();
        deployment(&docs)["spec"]["template"]["spec"]["containers"][0].clone()
    };
    assert_eq!(
        replace("host", "ports.[containerPort=80].name")["ports"],
        json!([{"containerPort": 80, "name": "db.example"}])
    );
    assert_eq!(
        replace("host", "env.[name=true].value")["env"][1],
        json!({"name": true, "value": "db.example"})
    );
    assert_eq!(
        replace("port", "ports.[containerPort=80].containerPort")["ports"],
        json!([{"containerPort": 8080}])
    );
    assert_eq!(
        replace("host", "ports.[containerPort=80].containerPort")["ports"],
        json!([{"containerPort": "db.example"}])
    );
}

/// As `kubectl kustomize` 1.35: a tag changes the type of a scalar, not its
/// text, and a target keeps its tag (`setFieldValue`).
#[test]
fn tags_stay_on_the_target() {
    let objects = "apiVersion: v1
kind: ConfigMap
metadata:
  name: tags
data:
  word: !foo bar
  number: !foo 8080
  map: !foo {a: b}
---
apiVersion: example.com/v1
kind: Thing
metadata:
  name: t
spec:
  text: !foo old
  map: !foo {k: v}
  named:
  - name: !foo aa
    value: old
";
    let replace = |source: &str, target: &str| {
        run(
            &format!(
                "- tags.yaml\nreplacements:\n- source:\n    kind: ConfigMap\n    name: tags\n    fieldPath: data.{source}\n  targets:\n  - select:\n      kind: Thing\n    fieldPaths: ['spec.{target}']\n    options:\n      create: true\n"
            ),
            &[("tags.yaml", objects)],
        )
        .map(|docs| docs.iter().find(|d| d["kind"] == "Thing").unwrap()["spec"].clone())
        .unwrap()
    };
    assert_eq!(replace("word", "new")["new"], "bar");
    assert_eq!(replace("number", "new")["new"], json!(8080));
    // The target keeps its tag, which the output leaves out.
    assert_eq!(replace("number", "text")["text"], json!({"!foo": "8080"}));
    assert_eq!(replace("word", "text")["text"], json!({"!foo": "bar"}));
    // A collection is copied with its tag, which the output leaves out.
    assert_eq!(replace("map", "map")["map"], json!({"!foo": {"a": "b"}}));
    assert_eq!(
        replace("word", "named.[name=aa].value")["named"][0]["value"],
        "bar"
    );
}

/// The text is decoded by the tag of the target, and a made field has none.
#[test]
fn a_target_decodes_the_text_by_its_tag() {
    let objects = "apiVersion: v1
kind: ConfigMap
metadata:
  name: values
data:
  word: hello
  int: '3'
  float: '1.5'
---
apiVersion: example.com/v1
kind: Thing
metadata:
  name: t
spec:
  int: 7
  float: 2.5
  none: null
";
    let replace = |steps: &[(&str, &str)]| {
        let mut replacements = "- values.yaml\nreplacements:\n".to_string();
        for (source, target) in steps {
            replacements += &format!(
                "- source:\n    kind: ConfigMap\n    name: values\n    fieldPath: data.{source}\n  targets:\n  - select:\n      kind: Thing\n    fieldPaths: [spec.{target}]\n    options:\n      create: true\n"
            );
        }
        run(&replacements, &[("values.yaml", objects)])
            .map(|docs| docs.iter().find(|d| d["kind"] == "Thing").unwrap()["spec"].clone())
            .map_err(|e| format!("{e:#}"))
    };
    assert_eq!(replace(&[("int", "float")]).unwrap()["float"], json!(3));
    assert_eq!(
        replace(&[("int", "new"), ("word", "new")]).unwrap()["new"],
        "hello"
    );
    for (source, target, error) in [
        ("float", "int", "cannot decode !!float `1.5` as a !!int"),
        ("word", "float", "cannot decode !!str `hello` as a !!float"),
        ("word", "none", "cannot decode !!str `hello` as a !!null"),
    ] {
        let e = replace(&[(source, target)]).unwrap_err();
        assert!(e.contains(error), "{e}");
    }
}

#[test]
fn replacement_errors_are_upstreams() {
    let error = |r: &str| format!("{:#}", run(r, &[]).unwrap_err());
    let e = error("replacements:\n- targets: []\n");
    assert!(
        e.contains("replacements must specify a source and at least one target"),
        "{e}"
    );
    let e = error("replacements:\n- source:\n    kind: Nothing\n  targets: []\n");
    assert!(
        e.contains("nothing selected by Nothing.[noVer].[noGrp]/[noName].[noNs]"),
        "{e}"
    );
    let e = error("replacements:\n- source:\n    version: v1\n  targets: []\n");
    assert!(e.contains("multiple matches for selector "), "{e}");
    let e = error(
        "replacements:\n- source:\n    kind: ConfigMap\n    fieldPath: data.no\n  targets: []\n",
    );
    assert!(
        e.contains("fieldPath `data.no` is missing for replacement source "),
        "{e}"
    );
    let e = error("replacements:\n- sourceValue: a\n  targets:\n  - select:\n      kind: ConfigMap\n    fieldPaths: [data.no]\n");
    assert!(
        e.contains("unable to find field \"data.no\" in replacement target"),
        "{e}"
    );
    let e = error("replacements:\n- path: x\n  targets: []\n  source:\n    kind: ConfigMap\n- path: y\n  source:\n    kind: ConfigMap\n");
    assert!(
        e.contains("cannot specify both path and inline replacement"),
        "{e}"
    );
}
