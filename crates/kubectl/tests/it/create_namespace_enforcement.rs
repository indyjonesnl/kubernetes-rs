//! A `create` generator puts `metadata.namespace` on the object only when
//! `--namespace` was given: `if o.EnforceNamespace` in every
//! staging/src/k8s.io/kubectl/pkg/cmd/create/create_*.go (e.g.
//! create_configmap.go:234-237).

use serde_json::Value;

/// The namespaced generators, each with its required flags.
const GENERATORS: &[&[&str]] = &[
    &["configmap", "c", "--from-literal=a=b"],
    &["cronjob", "c", "--image=busybox", "--schedule=* * * * *"],
    &["deployment", "d", "--image=nginx"],
    &["ingress", "i", "--rule=a.example.com/=svc:80"],
    &["job", "j", "--image=busybox"],
    &[
        "poddisruptionbudget",
        "p",
        "--selector=a=b",
        "--min-available=1",
    ],
    &["quota", "q", "--hard=pods=1"],
    // `*` needs no discovery, which a client dry run has no server for.
    &["role", "r", "--verb=get", "--resource=*"],
    &["rolebinding", "rb", "--role=r", "--user=u"],
    &["secret", "generic", "s", "--from-literal=a=b"],
    &[
        "secret",
        "docker-registry",
        "s",
        "--docker-username=u",
        "--docker-password=p",
    ],
    &["service", "clusterip", "s", "--tcp=80:80"],
    &[
        "service",
        "externalname",
        "s",
        "--external-name=a.example.com",
    ],
    &["service", "loadbalancer", "s", "--tcp=80:80"],
    &["service", "nodeport", "s", "--tcp=80:80"],
    &["serviceaccount", "sa"],
];

/// `metadata.namespace` of what `kubectl <before> create <args> <after>`
/// prints with a client dry run.
fn namespace_of(before: &[&str], args: &[&str], after: &[&str]) -> Option<String> {
    let home = tempfile::tempdir().unwrap();
    let out = crate::kubectl()
        .env("HOME", home.path())
        .env("KUBECONFIG", home.path().join("none"))
        .args(before)
        .arg("create")
        .args(args)
        .args(after)
        .args(["--dry-run=client", "-o", "json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let object: Value = serde_json::from_slice(&out.stdout).unwrap();
    object["metadata"]
        .get("namespace")
        .map(|n| n.as_str().unwrap().to_string())
}

#[test]
fn create_dry_run_leaves_the_namespace_out_without_the_flag() {
    let set: Vec<_> = GENERATORS
        .iter()
        .filter(|args| namespace_of(&[], args, &[]).is_some())
        .collect();
    assert!(set.is_empty(), "namespace set by {set:?}");
}

#[test]
fn create_dry_run_keeps_a_given_namespace() {
    for args in GENERATORS {
        assert_eq!(
            namespace_of(&[], args, &["-n", "other"]).as_deref(),
            Some("other"),
            "{args:?}"
        );
        assert_eq!(
            namespace_of(&["-n", "other"], args, &[]).as_deref(),
            Some("other"),
            "{args:?}"
        );
        // Between `create` and the generator.
        assert_eq!(
            namespace_of(&[], &[&["-n", "other"], *args].concat(), &[]).as_deref(),
            Some("other"),
            "{args:?}"
        );
    }
}

#[test]
fn create_dry_run_of_a_cluster_scoped_object_has_no_namespace() {
    assert_eq!(
        namespace_of(&["-n", "other"], &["namespace", "x"], &[]),
        None
    );
}
