//! `kubectl kustomize -o/--output`, `--load-restrictor` and `--reorder`
//! (vendor/sigs.k8s.io/kustomize/kustomize/v5/commands/build/: build.go,
//! writer.go, flagloadrestrictor.go, reorderoutput.go).

use std::path::Path;
use std::process::{Command, Output};

fn kustomize(dir: &Path, args: &[&str]) -> Output {
    let cache = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .arg("--cache-dir")
        .arg(cache.path())
        .arg("kustomize")
        .arg(dir)
        .args(args)
        // Without an external `kustomize`, the native build runs.
        .env("PATH", "")
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    assert!(out.status.success(), "{}", stderr(out));
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn object(kind: &str, name: &str, namespace: Option<&str>) -> String {
    let api_version = if kind == "Deployment" {
        "apps/v1"
    } else {
        "v1"
    };
    let namespace = namespace.map_or(String::new(), |n| format!("\n  namespace: {n}"));
    format!("apiVersion: {api_version}\nkind: {kind}\nmetadata:\n  name: {name}{namespace}\n")
}

/// A kustomization of `objects`, in that order.
fn kustomization(objects: &[String]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("all.yaml"), objects.join("---\n")).unwrap();
    std::fs::write(
        dir.path().join("kustomization.yaml"),
        "resources:\n- all.yaml\n",
    )
    .unwrap();
    dir
}

fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn output_file_takes_the_build() {
    let src = kustomization(&[object("ConfigMap", "c", None)]);
    let out = tempfile::tempdir().unwrap();
    let file = out.path().join("out.yaml");
    let run = kustomize(src.path(), &["-o", file.to_str().unwrap()]);
    assert_eq!(stdout(&run), "");
    assert_eq!(
        std::fs::read_to_string(file).unwrap(),
        object("ConfigMap", "c", None)
    );
}

#[test]
fn output_directory_takes_one_file_per_object() {
    let src = kustomization(&[
        object("ConfigMap", "C", None),
        object("Deployment", "d", None),
        object("Namespace", "ns", None),
    ]);
    let out = tempfile::tempdir().unwrap();
    let run = kustomize(src.path(), &["--output", out.path().to_str().unwrap()]);
    assert_eq!(stdout(&run), "");
    assert_eq!(
        files(out.path()),
        [
            "apps_v1_deployment_d.yaml",
            "v1_configmap_c.yaml",
            "v1_namespace_ns.yaml"
        ]
    );
    assert_eq!(
        std::fs::read_to_string(out.path().join("v1_configmap_c.yaml")).unwrap(),
        object("ConfigMap", "C", None)
    );
}

/// With several namespaces the namespaced files carry theirs; an object
/// without one is in `default`.
#[test]
fn output_directory_prefixes_several_namespaces() {
    let src = kustomization(&[
        object("ConfigMap", "a", Some("X")),
        object("ConfigMap", "b", None),
        object("Namespace", "ns", None),
    ]);
    let out = tempfile::tempdir().unwrap();
    stdout(&kustomize(
        src.path(),
        &["-o", out.path().to_str().unwrap()],
    ));
    assert_eq!(
        files(out.path()),
        [
            "default_v1_configmap_b.yaml",
            "v1_namespace_ns.yaml",
            "x_v1_configmap_a.yaml"
        ]
    );
}

#[test]
fn load_restrictor_none_reads_outside_the_root() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("cm.yaml"), object("ConfigMap", "c", None)).unwrap();
    let root = dir.path().join("root");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(
        root.join("kustomization.yaml"),
        "resources:\n- ../cm.yaml\n",
    )
    .unwrap();

    for args in [&[][..], &["--load-restrictor", "LoadRestrictionsRootOnly"]] {
        let run = kustomize(&root, args);
        assert!(!run.status.success());
        assert!(
            stderr(&run).contains("is not in or below"),
            "{}",
            stderr(&run)
        );
    }
    let run = kustomize(&root, &["--load-restrictor", "LoadRestrictionsNone"]);
    assert_eq!(stdout(&run), object("ConfigMap", "c", None));

    let run = kustomize(&root, &["--load-restrictor", "none"]);
    assert!(!run.status.success());
    assert!(
        stderr(&run).contains(
            "illegal flag value --load-restrictor none; legal values: \
             [LoadRestrictionsRootOnly LoadRestrictionsNone]"
        ),
        "{}",
        stderr(&run)
    );
}

#[test]
fn reorder_none_keeps_the_order_of_the_input() {
    let (service, namespace) = (
        object("Service", "s", None),
        object("Namespace", "ns", None),
    );
    let src = kustomization(&[service.clone(), namespace.clone()]);
    let legacy = format!("{namespace}---\n{service}");
    assert_eq!(stdout(&kustomize(src.path(), &[])), legacy);
    assert_eq!(
        stdout(&kustomize(src.path(), &["--reorder", "legacy"])),
        legacy
    );
    let run = kustomize(src.path(), &["--reorder=none"]);
    assert_eq!(stdout(&run), format!("{service}---\n{namespace}"));
    assert!(stderr(&run).contains("Flag --reorder has been deprecated"));

    let run = kustomize(src.path(), &["--reorder", "x"]);
    assert!(!run.status.success());
    assert!(
        stderr(&run).contains("illegal flag value --reorder x; legal values: [legacy none]"),
        "{}",
        stderr(&run)
    );
}

/// `applySortOrder` (api/krusty/kustomizer.go): `sortOptions` wins.
#[test]
fn sort_options_win_over_reorder() {
    let (service, namespace) = (
        object("Service", "s", None),
        object("Namespace", "ns", None),
    );
    let src = kustomization(&[service.clone(), namespace.clone()]);
    std::fs::write(
        src.path().join("kustomization.yaml"),
        "resources:\n- all.yaml\nsortOptions:\n  order: legacy\n",
    )
    .unwrap();
    let run = kustomize(src.path(), &["--reorder", "none"]);
    assert_eq!(stdout(&run), format!("{namespace}---\n{service}"));
    assert!(
        stderr(&run).contains("Using the kustomization file over the CLI flag."),
        "{}",
        stderr(&run)
    );
}
