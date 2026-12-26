//! The `patches`, `patchesStrategicMerge` and `patchesJson6902` fields of a
//! kustomization (vendor/sigs.k8s.io/kustomize/:
//! api/internal/builtins/Patch*Transformer.go, kyaml/yaml/merge2 and
//! kyaml/yaml/walk).

use kubernetes_rs_kubectl::commands::kustomize::build;
use serde_json::{json, Value};

const DEPLOYMENT: &str = "apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
  labels:
    app: web
  annotations:
    note: keep
spec:
  replicas: 1
  template:
    spec:
      containers:
      - name: nginx
        image: nginx:1
        args: [a, b]
        env:
        - name: A
          value: '1'
        - name: B
          value: '2'
        ports:
        - containerPort: 80
          protocol: TCP
      - name: sidecar
        image: side:1
";

/// Builds `kustomization` over `deployment.yaml` and `files`.
fn run(kustomization: &str, files: &[(&str, &str)]) -> anyhow::Result<Vec<Value>> {
    let dir = tempfile::tempdir().unwrap();
    let root = format!("resources:\n- deployment.yaml\n{kustomization}");
    let base = [
        ("kustomization.yaml", root.as_str()),
        ("deployment.yaml", DEPLOYMENT),
    ];
    for (name, text) in base.iter().chain(files) {
        std::fs::write(dir.path().join(name), text).unwrap();
    }
    Ok(build(dir.path())?
        .iter()
        .map(|d| serde_json::to_value(d).unwrap())
        .collect())
}

fn containers(doc: &Value) -> &Vec<Value> {
    doc["spec"]["template"]["spec"]["containers"]
        .as_array()
        .unwrap()
}

fn error(kustomization: &str, files: &[(&str, &str)]) -> String {
    format!("{:#}", run(kustomization, files).unwrap_err())
}

#[test]
fn strategic_merge_patch_merges_lists_by_their_merge_keys() {
    let patch = "apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
  annotations:
    note: null
spec:
  replicas: 3
  template:
    spec:
      containers:
      - name: new
        image: new:1
      - name: nginx
        args: [c]
        env:
        - name: B
          value: '3'
        - name: A
          $patch: delete
        ports:
        - containerPort: 80
          protocol: TCP
          name: http
";
    // `patchesStrategicMerge` copies the patch's metadata first, which
    // writes its null annotation as a string (`CopyMergeMetaDataFieldsFrom`).
    let labels = json!({"app": "web"});
    for (field, metadata) in [
        (
            "patches:\n- path: patch.yaml\n",
            json!({"name": "web", "labels": labels}),
        ),
        (
            "patchesStrategicMerge:\n- patch.yaml\n",
            json!({"name": "web", "labels": labels, "annotations": {"note": "null"}}),
        ),
    ] {
        let docs = run(field, &[("patch.yaml", patch)]).unwrap();
        let web = &docs[0];
        assert_eq!(web["spec"]["replicas"], 3);
        assert_eq!(web["metadata"], metadata);
        assert_eq!(
            containers(web),
            &vec![
                json!({"name": "new", "image": "new:1"}),
                json!({
                    "name": "nginx",
                    "image": "nginx:1",
                    "args": ["c"],
                    "env": [{"name": "B", "value": "3"}],
                    "ports": [{"containerPort": 80, "protocol": "TCP", "name": "http"}],
                }),
                json!({"name": "sidecar", "image": "side:1"}),
            ]
        );
    }
}

#[test]
fn a_custom_resource_has_no_merge_keys() {
    let docs = run(
        "- thing.yaml\npatches:\n- patch: |-\n    apiVersion: example.com/v1\n    kind: Thing\n    metadata:\n      name: t\n    spec:\n      items:\n      - name: b\n",
        &[(
            "thing.yaml",
            "apiVersion: example.com/v1\nkind: Thing\nmetadata:\n  name: t\nspec:\n  items:\n  - name: a\n  keep: true\n",
        )],
    )
    .unwrap();
    let thing = docs.iter().find(|d| d["kind"] == "Thing").unwrap();
    assert_eq!(
        thing["spec"],
        json!({"items": [{"name": "b"}], "keep": true})
    );
}

#[test]
fn patch_directives_replace_and_delete() {
    let docs = run(
        "patches:\n- patch: |-\n    apiVersion: apps/v1\n    kind: Deployment\n    metadata:\n      name: web\n      labels:\n        $patch: replace\n        tier: front\n    spec:\n      template:\n        spec:\n          containers:\n          - $patch: replace\n          - name: only\n",
        &[],
    )
    .unwrap();
    assert_eq!(docs[0]["metadata"]["labels"], json!({"tier": "front"}));
    assert_eq!(containers(&docs[0]), &vec![json!({"name": "only"})]);

    let docs = run(
        "patches:\n- patch: |-\n    $patch: delete\n    apiVersion: apps/v1\n    kind: Deployment\n    metadata:\n      name: web\n",
        &[],
    )
    .unwrap();
    assert_eq!(docs, Vec::<Value>::new());
}

#[test]
fn a_target_selects_the_objects_and_keeps_their_names() {
    let docs = run(
        "namePrefix: p-\npatches:\n- target:\n    kind: Deploy.*\n    labelSelector: app=web\n  patch: |-\n    apiVersion: v1\n    kind: Deployment\n    metadata:\n      name: ignored\n    spec:\n      paused: true\n- target:\n    name: other\n  patch: |-\n    - op: remove\n      path: /spec\n",
        &[],
    )
    .unwrap();
    assert_eq!(docs[0]["apiVersion"], "apps/v1");
    assert_eq!(docs[0]["metadata"]["name"], "p-web");
    assert_eq!(docs[0]["spec"]["paused"], true);
}

#[test]
fn json_patches_apply_to_the_target() {
    let patch = "- op: replace\n  path: /spec/replicas\n  value: 5\n";
    for field in [
        "patches:\n- path: patch.yaml\n  target:\n    group: apps\n    version: v1\n    kind: Deployment\n    name: web\n",
        "patchesJson6902:\n- path: patch.yaml\n  target:\n    group: apps\n    version: v1\n    kind: Deployment\n    name: web\n",
    ] {
        let docs = run(field, &[("patch.yaml", patch)]).unwrap();
        assert_eq!(docs[0]["spec"]["replicas"], 5);
    }
}

/// The quirks of `appendListNode`, as `kubectl kustomize` 1.35 shows them.
#[test]
fn ports_have_two_keys_and_an_element_cannot_be_replaced_in_place() {
    let docs = run(
        "patches:\n- patch: |-\n    apiVersion: apps/v1\n    kind: Deployment\n    metadata:\n      name: web\n    spec:\n      template:\n        spec:\n          containers:\n          - name: nginx\n            ports:\n            - containerPort: 80\n              name: http\n            - containerPort: 81\n          - name: sidecar\n            $patch: replace\n            image: other\n",
        &[],
    )
    .unwrap();
    let containers = containers(&docs[0]);
    assert_eq!(
        containers[0]["ports"],
        json!([{"containerPort": 81}, {"containerPort": 80, "protocol": "TCP"}])
    );
    assert_eq!(containers[1]["image"], "side:1");
}

/// The `key` list of `nginx` after `patches`, each the body of that container,
/// are applied to a target that has `target` there.
fn merged_list(key: &str, target: &str, patches: &[&str]) -> Value {
    let head = "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\n\
                spec:\n  template:\n    spec:\n      containers:\n      - name: nginx\n";
    let deployment = format!("{head}        {key}: {target}\n");
    let mut kustomization = "patches:\n".to_string();
    let mut files = vec![("deployment.yaml".to_string(), deployment)];
    for (i, patch) in patches.iter().enumerate() {
        kustomization += &format!("- path: p{i}.yaml\n");
        files.push((
            format!("p{i}.yaml"),
            format!("{head}        {key}: {patch}\n"),
        ));
    }
    let files: Vec<(&str, &str)> = files
        .iter()
        .map(|(name, text)| (name.as_str(), text.as_str()))
        .collect();
    let docs = run(&kustomization, &files).unwrap();
    containers(&docs[0])[0][key].clone()
}

/// `setAssociativeSequenceElements` and `appendListNode`, with the results of
/// `kubectl kustomize` 1.35.
#[test]
fn associative_lists_order_and_match_as_upstream_does() {
    let ports = "[{containerPort: 80, protocol: TCP}, {containerPort: 81, protocol: TCP}]";
    let reversed = "[{containerPort: 81, protocol: TCP}, {containerPort: 80, protocol: TCP}]";
    // With two keys the target's elements keep their own order, with one
    // they take the patch's.
    assert_eq!(
        merged_list("ports", ports, &[reversed]),
        json!([{"containerPort": 80, "protocol": "TCP"}, {"containerPort": 81, "protocol": "TCP"}])
    );
    assert_eq!(
        merged_list(
            "env",
            "[{name: A, value: a}, {name: B, value: b}]",
            &["[{name: B}, {name: A}]"]
        ),
        json!([{"name": "B", "value": "b"}, {"name": "A", "value": "a"}])
    );
    // A delete without `protocol` passes over the element that has none.
    assert_eq!(
        merged_list(
            "ports",
            "[{containerPort: 80}, {containerPort: 81, protocol: TCP}]",
            &["[{containerPort: 80, $patch: delete}]"]
        ),
        json!([{"containerPort": 80}, {"containerPort": 81, "protocol": "TCP"}])
    );
    // Elements of the patch that match one another are one.
    assert_eq!(
        merged_list(
            "ports",
            "[{containerPort: 82}]",
            &["[{containerPort: 80, protocol: TCP, name: a}, {containerPort: 80, name: b}]"]
        ),
        json!([{"containerPort": 80, "protocol": "TCP", "name": "a"}, {"containerPort": 82}])
    );
}

/// `Merger.VisitList` returns the patch's list before it reads the directive
/// when the target has none.
#[test]
fn a_list_directive_stays_where_the_target_has_no_list() {
    for directive in ["delete", "replace", "merge"] {
        let patch = format!("[{{name: A}}, {{$patch: {directive}}}]");
        assert_eq!(
            merged_list("env", "null", &[&patch]),
            json!([{"$patch": directive}])
        );
    }
}

#[test]
fn a_json_patch_leaves_annotations_strings() {
    let docs = run(
        "patches:\n- target:\n    name: web\n  patch: '[{\"op\": \"add\", \"path\": \"/metadata/annotations/n\", \"value\": 1}]'\n",
        &[],
    )
    .unwrap();
    assert_eq!(docs[0]["metadata"]["annotations"]["n"], "1");
}

#[test]
fn replicas_run_after_patches() {
    let docs = run(
        "replicas:\n- name: web\n  count: 7\npatches:\n- target:\n    name: web\n  patch: '[{\"op\": \"replace\", \"path\": \"/spec/replicas\", \"value\": 5}]'\n",
        &[],
    )
    .unwrap();
    assert_eq!(docs[0]["spec"]["replicas"], 7);
}

/// `loadFromPaths` reads an entry as a patch and, that failing, as a file.
#[test]
fn a_strategic_merge_entry_is_a_patch_or_a_file_of_them() {
    let file =
        "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\nspec:\n  replicas: 3\n";
    for entry in ["patch.yaml", "|-\n  apiVersion: apps/v1\n  kind: Deployment\n  metadata:\n    name: web\n  spec:\n    replicas: 3"] {
        // A null entry holds no patch.
        let field = format!("patchesStrategicMerge:\n- null\n- {entry}\n");
        let docs = run(&field, &[("patch.yaml", file)]).unwrap();
        assert_eq!(docs[0]["spec"]["replicas"], 3);
    }
    let unmatched = file.replace("name: web", "name: nope");
    let message = error(
        "patchesStrategicMerge:\n- patch.yaml\n",
        &[("patch.yaml", &unmatched)],
    );
    assert!(message.starts_with("no matches for Id Deployment.v1.apps/nope.[noNs]"));
}

/// A `patches` entry with no object in it is a JSON patch to
/// `PatchTransformerPlugin.Transform`.
#[test]
fn a_patch_without_objects_changes_nothing() {
    for text in ["", "# nothing\n"] {
        let files = [("patch.yaml", text)];
        let docs = run(
            "patches:\n- path: patch.yaml\n  target:\n    name: web\n",
            &files,
        )
        .unwrap();
        assert_eq!(docs[0]["spec"]["replicas"], 1);
        assert!(error("patches:\n- path: patch.yaml\n", &files)
            .contains("must specify a target for JSON patch"));
    }
}

#[test]
fn patch_errors_are_upstreams() {
    let unmatched = "patches:\n- patch: |-\n    apiVersion: apps/v1\n    kind: Deployment\n    metadata:\n      name: nope\n";
    assert!(error(unmatched, &[]).contains(
        "no resource matches strategic merge patch \"Deployment.v1.apps/nope.[noNs]\": \
         no matches for Id Deployment.v1.apps/nope.[noNs]; failed to find unique target \
         for patch Deployment.v1.apps/nope.[noNs]"
    ));
    assert!(error("patches:\n- {}\n", &[]).contains("must specify one of patch and path"));
    assert!(error("patches:\n- path: a\n  patch: b\n", &[])
        .contains("patch and path can't be set at the same time"));
    assert!(error("patches:\n- patch: hello\n", &[])
        .contains("unable to parse SM or JSON patch from [patch: \"hello\"]"));
    assert!(error(
        "patches:\n- patch: '[{\"op\": \"remove\", \"path\": \"/spec\"}]'\n",
        &[]
    )
    .contains("must specify a target for JSON patch"));
    assert!(error(
        "patchesJson6902:\n- patch: '[]'\n  target:\n    kind: Deployment\n",
        &[]
    )
    .contains("must specify the target name"));
    assert!(error("patches:\n- pat: x\n", &[]).contains("unknown field"));
}
