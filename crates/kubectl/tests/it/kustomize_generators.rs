//! `configMapGenerator`, `secretGenerator` and `generatorOptions` of the native
//! kustomize build. The expected names are what `kubectl kustomize` of
//! kubernetes 1.35 prints (kustomize api/hasher/hasher.go).

use kubernetes_rs_kubectl::commands::kustomize::build_yaml;

fn run(files: &[(&str, &str)]) -> anyhow::Result<String> {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    build_yaml(dir.path())
}

fn error(files: &[(&str, &str)]) -> String {
    format!("{:#}", run(files).unwrap_err())
}

/// The output of `kubectl kustomize` v1.35.6 for the same files.
#[test]
fn generators_read_envs_files_and_literals_and_append_the_content_hash() {
    let out = run(&[
        (
            "kustomization.yaml",
            "
namePrefix: blah-
configMapGenerator:
- name: bob
  literals:
  - fruit=apple
  - vegetable=broccoli
  envs:
  - foo.env
  env: bar.env
  files:
  - passphrase=phrase.dat
  - forces.txt
- name: json
  literals:
  - 'v2=[{\"path\": \"var/druid/segment-cache\"}]'
  - >-
    druid_segmentCache_locations=[{\"path\": \"var/druid/segment-cache\", \"maxSize\": 32000000000, \"freeSpacePercent\": 1.0}]
secretGenerator:
- name: bob
  literals:
  - fruit=apple
  - vegetable=broccoli
  envs:
  - foo.env
  files:
  - passphrase=phrase.dat
  - forces.txt
  env: bar.env
",
        ),
        ("foo.env", "\nMOUNTAIN=everest\nOCEAN=pacific\n"),
        ("bar.env", "\nBIRD=falcon\n"),
        ("phrase.dat", "\nLife is short.\nBut the years are long.\nNot while the evil days come not.\n"),
        ("forces.txt", "\ngravitational\nelectromagnetic\nstrong nuclear\nweak nuclear\n"),
    ])
    .unwrap();
    assert_eq!(
        out,
        "apiVersion: v1
data:
  BIRD: falcon
  MOUNTAIN: everest
  OCEAN: pacific
  forces.txt: |2

    gravitational
    electromagnetic
    strong nuclear
    weak nuclear
  fruit: apple
  passphrase: |2

    Life is short.
    But the years are long.
    Not while the evil days come not.
  vegetable: broccoli
kind: ConfigMap
metadata:
  name: blah-bob-g9df72cd5b
---
apiVersion: v1
data:
  druid_segmentCache_locations: '[{\"path\": \"var/druid/segment-cache\", \"maxSize\": 32000000000,
    \"freeSpacePercent\": 1.0}]'
  v2: '[{\"path\": \"var/druid/segment-cache\"}]'
kind: ConfigMap
metadata:
  name: blah-json-m8529t979f
---
apiVersion: v1
data:
  BIRD: ZmFsY29u
  MOUNTAIN: ZXZlcmVzdA==
  OCEAN: cGFjaWZpYw==
  forces.txt: |
    CmdyYXZpdGF0aW9uYWwKZWxlY3Ryb21hZ25ldGljCnN0cm9uZyBudWNsZWFyCndlYWsgbn
    VjbGVhcgo=
  fruit: YXBwbGU=
  passphrase: |
    CkxpZmUgaXMgc2hvcnQuCkJ1dCB0aGUgeWVhcnMgYXJlIGxvbmcuCk5vdCB3aGlsZSB0aG
    UgZXZpbCBkYXlzIGNvbWUgbm90Lgo=
  vegetable: YnJvY2NvbGk=
kind: Secret
metadata:
  name: blah-bob-58g62h555c
type: Opaque
"
    );
}

/// `MergeGlobalOptionsIntoLocal` (api/types/generatoroptions.go).
#[test]
fn generator_options_merge_and_references_follow_the_hashed_name() {
    let out = run(&[
        (
            "kustomization.yaml",
            "
generatorOptions:
  labels:
    all: 'yes'
    both: global
  annotations:
    note: global
resources:
- pod.yaml
configMapGenerator:
- name: cfg
  literals: [a=1]
  options:
    labels:
      both: local
    immutable: true
secretGenerator:
- name: plain
  type: kubernetes.io/tls
  literals: [\"k='v'\"]
  options:
    disableNameSuffixHash: true
",
        ),
        (
            "pod.yaml",
            "
apiVersion: v1
kind: Pod
metadata:
  name: p
spec:
  containers:
  - name: c
    image: nginx
    envFrom:
    - configMapRef:
        name: cfg
    - secretRef:
        name: plain
",
        ),
    ])
    .unwrap();
    let docs: Vec<serde_yaml::Value> = serde_yaml::Deserializer::from_str(&out)
        .map(|d| serde::Deserialize::deserialize(d).unwrap())
        .collect();
    let by_kind = |kind: &str| docs.iter().find(|d| d["kind"] == kind).unwrap();
    let cm = by_kind("ConfigMap");
    let name = cm["metadata"]["name"].as_str().unwrap();
    assert!(name.starts_with("cfg-") && name.len() == 14, "{name}");
    assert_eq!(cm["immutable"], true);
    assert_eq!(cm["metadata"]["labels"]["all"], "yes");
    assert_eq!(cm["metadata"]["labels"]["both"], "local");
    assert_eq!(cm["metadata"]["annotations"]["note"], "global");
    let secret = by_kind("Secret");
    assert_eq!(secret["metadata"]["name"], "plain");
    assert_eq!(secret["type"], "kubernetes.io/tls");
    assert_eq!(secret["data"]["k"], "dg==");
    assert_eq!(secret["metadata"]["labels"]["both"], "global");
    let env_from = &by_kind("Pod")["spec"]["containers"][0]["envFrom"];
    assert_eq!(env_from[0]["configMapRef"]["name"], name);
    assert_eq!(env_from[1]["secretRef"]["name"], "plain");
}

/// `resWrangler.appendReplaceOrMerge` (api/resmap/reswrangler.go). The
/// expected output is that of `kubectl kustomize` v1.35.6.
#[test]
fn an_overlay_merges_and_replaces_generated_objects() {
    let base = r#"namePrefix: b-
configMapGenerator:
- name: merged
  literals: [keep=1, change=1]
  options:
    labels: {from: base}
- name: replaced
  literals: [gone=1]
"#;
    let overlay = r#"resources: [../base]
configMapGenerator:
- name: merged
  behavior: merge
  literals: [change=2, add=2]
- name: replaced
  behavior: replace
  literals: [new=1]
  options:
    immutable: true
secretGenerator:
- name: s
  namespace: other
  literals: [k=v]
- name: empty
- name: bin
  files: [bin.dat]
generatorOptions:
  annotations: {note: g}
"#;
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in [("base", base), ("overlay", overlay)] {
        std::fs::create_dir(dir.path().join(name)).unwrap();
        std::fs::write(dir.path().join(name).join("kustomization.yaml"), text).unwrap();
    }
    std::fs::write(dir.path().join("overlay/bin.dat"), b"\xff\x00abc").unwrap();
    assert_eq!(
        build_yaml(&dir.path().join("overlay")).unwrap(),
        r#"apiVersion: v1
data:
  add: "2"
  change: "2"
  keep: "1"
kind: ConfigMap
metadata:
  annotations:
    note: g
  labels:
    from: base
  name: b-merged-4fhhcfdd8d
---
apiVersion: v1
data:
  new: "1"
immutable: true
kind: ConfigMap
metadata:
  annotations:
    note: g
  name: b-replaced-btdm98b972
---
apiVersion: v1
data:
  k: dg==
kind: Secret
metadata:
  annotations:
    note: g
  name: s-ftgtgc4t9f
  namespace: other
type: Opaque
---
apiVersion: v1
data:
  bin.dat: /wBhYmM=
kind: Secret
metadata:
  annotations:
    note: g
  name: bin-7fg4m2ghm9
type: Opaque
---
apiVersion: v1
data: {}
kind: Secret
metadata:
  annotations:
    note: g
  name: empty-46f8b28mk5
type: Opaque
"#
    );
}

/// `LoadMapIntoConfigMapData` (kyaml/yaml/datamap.go).
/// An object from `resources` has no hash annotation, and
/// `CopyMergeMetaDataFieldsFrom` (api/resource/resource.go) keeps it that way.
/// The output of `kubectl kustomize` v1.35.6 for the same files.
#[test]
fn merging_or_replacing_a_plain_resource_appends_no_hash() {
    for (behavior, data) in [
        ("merge", "  a: b\n  additional: value\n"),
        ("replace", "  additional: value\n"),
    ] {
        let kustomization = format!(
            "resources:\n- cm.yaml\nconfigMapGenerator:\n- name: application-config
  behavior: {behavior}\n  literals: [additional=value]\n"
        );
        let out = run(&[
            ("kustomization.yaml", &kustomization),
            (
                "cm.yaml",
                "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: application-config\ndata:\n  a: b\n",
            ),
        ])
        .unwrap();
        assert_eq!(
            out,
            format!(
                "apiVersion: v1\ndata:\n{data}kind: ConfigMap\nmetadata:\n  name: application-config\n"
            )
        );
    }
}

/// `RestrictionRootOnly` (api/internal/loader/loadrestrictions.go), as
/// `kubectl kustomize` v1.35.6 reports it.
#[test]
fn a_directory_is_not_a_file_source() {
    for (generator, source) in [
        ("configMapGenerator", "config"),
        ("configMapGenerator", "config/"),
        ("secretGenerator", "k=config"),
    ] {
        let kustomization = format!("{generator}:\n- name: x\n  files: ['{source}']\n");
        let message = error(&[
            ("kustomization.yaml", &kustomization),
            ("config/a.txt", "hi"),
        ]);
        assert!(
            message.contains("/config' must resolve to a file"),
            "{message}"
        );
    }
}

/// `FieldValidator` (api/internal/validate/fieldvalidator.go) accepts every
/// key. The output of `kubectl kustomize` v1.35.6 for the same files.
#[test]
fn keys_are_not_validated() {
    let out = run(&[
        (
            "kustomization.yaml",
            "configMapGenerator:\n- name: x\n  literals: ['a b/c!=v']\n  envs: [e.env]\n",
        ),
        ("e.env", "INVALID-KEY=value\n1 bad key =v\n"),
    ])
    .unwrap();
    assert_eq!(
        out,
        "apiVersion: v1
data:
  '1 bad key ': v
  INVALID-KEY: value
  a b/c!: v
kind: ConfigMap
metadata:
  name: x-h8bb65dk89
"
    );
}

/// `filepath.Join` in `FileLoader.Load` (api/internal/loader/fileloader.go).
#[test]
fn source_paths_are_cleaned_before_they_are_read() {
    for source in ["a.txt/", "missing/../a.txt"] {
        let kustomization = format!(
            "configMapGenerator:\n- name: x\n  files: ['{source}']\n  options: {{disableNameSuffixHash: true}}\n"
        );
        let out = run(&[("kustomization.yaml", &kustomization), ("a.txt", "hi")]).unwrap();
        assert!(out.contains("a.txt: hi"), "{out}");
    }
}

/// The wrapping of `kv.loader.Load` (api/kv/kv.go).
#[test]
fn a_bad_source_names_the_list_it_is_in() {
    for (field, prefix) in [
        ("literals: [a, b]", "literal sources [a b]: "),
        ("files: [a, b]", "file sources: [a b]: "),
        ("envs: [a, b]", "env source files: [a b]: "),
    ] {
        let kustomization = format!("configMapGenerator:\n- name: x\n  {field}\n");
        let message = error(&[("kustomization.yaml", &kustomization)]);
        assert!(message.contains(prefix), "{message}");
    }
}

#[test]
fn what_is_not_utf8_is_binary_data() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("kustomization.yaml"),
        r#"configMapGenerator:
- name: bin
  files: [bin.dat]
  literals: [a=1]
- name: nothing
generatorOptions: {}
"#,
    )
    .unwrap();
    std::fs::write(dir.path().join("bin.dat"), b"\xff\x00abc").unwrap();
    assert_eq!(
        build_yaml(dir.path()).unwrap(),
        r#"apiVersion: v1
binaryData:
  bin.dat: /wBhYmM=
data:
  a: "1"
kind: ConfigMap
metadata:
  name: bin-t4c97k5tmk
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: nothing-6ct58987ht
"#
    );
}

#[test]
fn bad_generators_are_refused() {
    let kustomization = |text: &str| error(&[("kustomization.yaml", text)]);
    for (text, want) in [
        (
            "configMapGenerator:\n- name: a\n  literals: [k=1, k=2]\n",
            "configmap a illegally repeats the key `k`",
        ),
        (
            "configMapGenerator:\n- literals: [k=1]\n",
            "a configmap must have a name",
        ),
        (
            "configMapGenerator:\n- name: a\n  literals: [novalue]\n",
            "invalid literal source novalue, expected key=value",
        ),
        (
            "secretGenerator:\n- name: a\n  files: [a=b=c]\n",
            "source \"a=b=c\" key name or file path contains '='",
        ),
        (
            "configMapGenerator:\n- name: a\n  behavior: merge\n  literals: [k=1]\n",
            "does not exist; cannot merge or replace",
        ),
        (
            "configMapGenerator:\n- name: a\n- name: a\n",
            "exists; behavior must be merge or replace",
        ),
        (
            "configMapGenerator:\n- name: a\n  type: Opaque\n",
            "unknown field `type`",
        ),
    ] {
        let got = kustomization(text);
        assert!(got.contains(want), "{text}: {got}");
    }
}

/// `FileLoader.Load` applies the load restrictor to generator sources.
#[test]
fn a_source_outside_the_root_is_refused() {
    let got = error(&[
        ("../secret.txt", "x"),
        (
            "kustomization.yaml",
            "configMapGenerator:\n- name: a\n  files: [../secret.txt]\n",
        ),
    ]);
    assert!(got.contains("is not in or below"), "{got}");
}
