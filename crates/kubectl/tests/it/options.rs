//! `kubectl options`: `flagsUsages` of the inherited flags
//! (`kubectl/pkg/util/templates/{templates,help_flags_printer}.go`).

/// stdout of `kubectl options` with `HOME` set and no cache override.
fn options() -> String {
    let out = crate::kubectl()
        .arg("options")
        .env("HOME", "/home/u")
        .env_remove("KUBECACHEDIR")
        .env_remove("KUBECTL_KUBERC")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn prints_every_global_flag_with_its_default() {
    let out = options();
    assert!(
        out.starts_with(
            "The following options can be passed to any command:\n\n    --as='':\n\t\
             Username to impersonate for the operation. User could be a regular user or a \
             service account in a namespace.\n\n    --as-group=[]:\n"
        ),
        "{out}"
    );
    for flag in [
        "    --cache-dir='/home/u/.kube/cache':\n\tDefault cache directory\n\n",
        "    --insecure-skip-tls-verify=false:\n",
        "    --kuberc='':\n",
        "    --match-server-version=false:\n\tRequire server version to match client version\n\n",
        "    -n, --namespace='':\n\tIf present, the namespace scope for this CLI request\n\n",
        "    --request-timeout='0':\n",
        "    -s, --server='':\n",
        "    -v, --v=0:\n\tnumber for the log level verbosity\n\n",
        "    --warnings-as-errors=false:\n",
    ] {
        assert!(out.contains(flag), "{flag:?} in {out}");
    }
    // Sorted by name, and the last flag ends in a blank line like the rest.
    let names: Vec<&str> = out
        .lines()
        .filter_map(|line| line.split_once("--")?.1.split_once('='))
        .filter(|(name, _)| !name.contains(' '))
        .map(|(name, _)| name)
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted, "{out}");
    assert!(out.ends_with("\n\n"), "{out}");
    // A flag of the printers, not of the root command.
    assert!(!out.contains("allow-missing-template-keys"), "{out}");
}
