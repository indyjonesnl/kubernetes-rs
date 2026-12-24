//! `TestMergeKubeletConfigurations` (cmd/kubelet/app/server_test.go), the
//! file-merging cases. Flag precedence is tested with the command line.

use std::path::Path;

use kubernetes_rs_kubelet_runtime::config::KubeletConfiguration;

const HEADER: &str = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n";

fn write(path: &Path, body: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, format!("{HEADER}{body}")).unwrap();
}

fn merged(base: Option<&str>, drop_ins: &[(&str, &str)]) -> KubeletConfiguration {
    let dir = tempfile::tempdir().unwrap();
    let base = base.map(|body| {
        let path = dir.path().join("kubelet.conf");
        write(&path, body);
        path
    });
    let conf_d = dir.path().join("kubelet.conf.d");
    std::fs::create_dir(&conf_d).unwrap();
    for (name, body) in drop_ins {
        write(&conf_d.join(name), body);
    }
    KubeletConfiguration::parse_with_drop_ins(base.as_deref(), &conf_d).unwrap()
}

#[test]
fn later_drop_ins_override_earlier_ones_and_the_config_file() {
    let config = merged(
        Some("port: 9090\nmaxPods: 7\n"),
        &[("20-b.conf", "port: 8080\n"), ("10-a.conf", "port: 9999\n")],
    );
    assert_eq!(config.port, Some(8080));
    assert_eq!(config.max_pods, Some(7));
}

#[test]
fn maps_merge_by_key_and_lists_are_replaced() {
    let config = merged(
        Some("kubeReserved:\n  memory: 100Mi\nclusterDNS: [192.168.1.3, 192.168.1.4]\n"),
        &[
            ("10-a.conf", "kubeReserved:\n  memory: 150Mi\n  cpu: 200m\n"),
            (
                "20-b.conf",
                "kubeReserved:\n  memory: 100Mi\nclusterDNS: [192.168.1.1]\n",
            ),
        ],
    );
    let reserved = config.kube_reserved.unwrap();
    assert_eq!(reserved["cpu"], "200m");
    assert_eq!(reserved["memory"], "100Mi");
    assert_eq!(config.cluster_dns.unwrap(), ["192.168.1.1"]);
}

#[test]
fn a_null_removes_the_key() {
    // RFC 7386, as `jsonpatch.MergePatch`.
    let config = merged(Some("maxPods: 7\n"), &[("10-a.conf", "maxPods: null\n")]);
    assert_eq!(config.max_pods, None);
}

#[test]
fn only_conf_files_are_read_and_subdirectories_are_walked_in_lexical_order() {
    // `filepath.WalkDir`.
    let config = merged(
        None,
        &[
            ("10-a.conf", "maxPods: 1\n"),
            ("20-sub/10-b.conf", "maxPods: 2\n"),
            ("30-c.yaml", "maxPods: 3\n"),
        ],
    );
    assert_eq!(config.max_pods, Some(2));
}

#[test]
fn without_a_config_file_the_flag_defaults_are_the_base() {
    // The internal configuration upstream merges onto is the flag-built one
    // (`applyLegacyDefaults`, options.go:211-221).
    let config = merged(
        None,
        &[(
            "10-a.conf",
            "authentication:\n  webhook:\n    enabled: true\n",
        )],
    );
    let authn = config.authentication.unwrap();
    assert_eq!(authn.anonymous.enabled, Some(true));
    assert_eq!(authn.webhook.enabled, Some(true));
    assert_eq!(
        config.authorization.unwrap().mode.as_deref(),
        Some("AlwaysAllow")
    );
}

#[test]
fn a_drop_in_must_name_the_v1beta1_kubelet_configuration() {
    for (contents, want) in [
        (
            "apiVersion: kubelet.config.k8s.io/v1beta2\nkind: KubeletConfiguration\n",
            "unknown apiVersion/kind: kubelet.config.k8s.io/v1beta2, Kind=KubeletConfiguration",
        ),
        (
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration2\n",
            "unknown apiVersion/kind: kubelet.config.k8s.io/v1beta1, Kind=KubeletConfiguration2",
        ),
        ("port: 123\n", "'Kind' is missing"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("10-a.conf"), contents).unwrap();
        let err = KubeletConfiguration::parse_with_drop_ins(None, dir.path()).unwrap_err();
        assert!(format!("{err:#}").contains(want), "{err:#}");
    }
}

#[test]
fn a_missing_drop_in_directory_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("nope");
    let err = KubeletConfiguration::parse_with_drop_ins(None, &missing).unwrap_err();
    assert!(format!("{err:#}").contains("nope"), "{err:#}");
}
