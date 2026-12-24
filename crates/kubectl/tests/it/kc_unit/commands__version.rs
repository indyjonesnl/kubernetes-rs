//! Port of `kubectl/pkg/cmd/version/skew_warning_test.go`.

use kubernetes_rs_common::compatibility::VersionInfo;
use kubernetes_rs_kubectl::commands::version::skew_warning;

fn info(git_version: &str) -> VersionInfo {
    VersionInfo {
        git_version: git_version.to_string(),
        ..Default::default()
    }
}

#[test]
fn print_version_skew_warning() {
    for (client, server, warns) in [
        ("v1.19.1", "v1.19.1", false),
        ("v1.19.1", "v1.19.7-alpha", false),
        ("v1.19.1", "v1.19.7-beta", false),
        ("v1.18.5", "v1.19.1", false),
        ("v1.19.1", "v1.18.5", false),
        ("v1.17.7", "v1.19.1", true),
        ("v1.19.1", "v1.17.7", true),
        ("v1.19.1", "v2.19.1", true),
    ] {
        let got = skew_warning(&info(client), &info(server)).unwrap();
        assert_eq!(got.is_some(), warns, "{client} {server}");
    }
    assert!(skew_warning(&info("v1.19.1"), &info("nonsense")).is_err());
}

/// `ParseSemantic`, not `Parse`: a two-component version is refused.
#[test]
fn version_skew_needs_semantic_versions() {
    let ours = info("v1.35.0");
    for (server, ok) in [
        ("v1.35.0", true),
        ("v1.35.0-alpha.1", true),
        ("v1.35", false),
        ("v1.35.0-invalid_suffix", false),
    ] {
        assert_eq!(skew_warning(&ours, &info(server)).is_ok(), ok, "{server}");
    }
}
