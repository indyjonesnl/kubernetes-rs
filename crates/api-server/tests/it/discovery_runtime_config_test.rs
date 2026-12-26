//! No discovery document lists a group version that `--runtime-config`
//! disables (#6794).
//!
//! Upstream installs a version only while `ResourceEnabled` holds for one of
//! its resources (each `NewRESTStorage`) and skips a version with an empty
//! storage map (`installAPIResources`,
//! `apiserver/pkg/server/genericapiserver.go:786`); alpha and beta versions are
//! off by default (`pkg/controlplane/instance.go`). `/apis` and
//! `/apis/<group>` come from the APIServices of the served versions
//! (`kube-aggregator/pkg/apiserver/handler_apis.go`), so the preferred version
//! is a served one.

use axum::http::StatusCode;
use kubernetes_rs_api_server::upstream_flags::apply_runtime_config;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::Value;

/// The versions that a feature gate and `--runtime-config` both have to allow.
const OFF_BY_DEFAULT: [(&str, &str); 5] = [
    ("storagemigration.k8s.io", "v1beta1"),
    ("certificates.k8s.io", "v1beta1"),
    ("certificates.k8s.io", "v1alpha1"),
    ("admissionregistration.k8s.io", "v1beta1"),
    ("resource.k8s.io", "v1alpha3"),
];

fn gates() -> [impl Drop; 4] {
    [
        Feature::StorageVersionMigrator,
        Feature::ClusterTrustBundle,
        Feature::MutatingAdmissionPolicy,
        Feature::DRADeviceTaintRules,
    ]
    .map(|feature| with_feature(feature, true))
}

/// The versions of `group` in `/apis`, `/apis/<group>` and aggregated
/// discovery, which must agree, with the preferred version of the first two.
async fn discovered(api: &TestApiServer, group: &str) -> (Vec<String>, Option<String>) {
    let versions = |g: &Value| -> Vec<String> {
        g["versions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v["version"].as_str().map(String::from))
            .collect()
    };
    let (_, list) = api.get("/apis").await;
    let listed = list["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .find(|g| g["name"] == group)
        .cloned()
        .unwrap_or(Value::Null);

    let (status, single) = api.get(&format!("/apis/{group}")).await;
    let single = if status == StatusCode::OK {
        single
    } else {
        Value::Null
    };

    let accept = "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList";
    let (_, _, _, aggregated) = api
        .send_with_headers("GET", "/apis", &[("accept", accept)], None)
        .await;
    let aggregated = aggregated["items"]
        .as_array()
        .expect("items")
        .iter()
        .find(|g| g["metadata"]["name"] == group)
        .cloned()
        .unwrap_or(Value::Null);

    assert_eq!(versions(&listed), versions(&single), "/apis/{group}");
    assert_eq!(
        versions(&listed),
        versions(&aggregated),
        "aggregated {group}"
    );
    let preferred = |g: &Value| g["preferredVersion"]["version"].as_str().map(String::from);
    assert_eq!(preferred(&listed), preferred(&single), "preferred {group}");
    (versions(&listed), preferred(&listed))
}

async fn check(flags: &[&str], group: &str, expected: &[&str]) {
    let flags: Vec<String> = flags.iter().map(|f| f.to_string()).collect();
    apply_runtime_config(&flags).unwrap();
    let api = TestApiServer::new();
    let (versions, preferred) = discovered(&api, group).await;
    assert_eq!(versions, expected, "{group} with {flags:?}");
    assert_eq!(
        preferred.as_deref(),
        expected.first().copied(),
        "{group} with {flags:?}"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn disabled_versions_are_not_listed() {
    let _gates = gates();
    apply_runtime_config(&[]).unwrap();
    let api = TestApiServer::new();
    for (group, version) in OFF_BY_DEFAULT {
        let (versions, _) = discovered(&api, group).await;
        assert!(
            !versions.iter().any(|v| v == version),
            "{group}/{version} in {versions:?}"
        );
    }
    kubernetes_rs_discovery::set_runtime_config(None);
}

#[tokio::test]
#[serial_test::serial]
async fn enabled_versions_are_listed() {
    let _gates = gates();
    let flags: Vec<String> = OFF_BY_DEFAULT
        .iter()
        .map(|(g, v)| format!("{g}/{v}=true"))
        .collect();
    apply_runtime_config(&flags).unwrap();
    let api = TestApiServer::new();
    for (group, version) in OFF_BY_DEFAULT {
        let (versions, _) = discovered(&api, group).await;
        assert!(
            versions.iter().any(|v| v == version),
            "{group}/{version} not in {versions:?}"
        );
    }
    kubernetes_rs_discovery::set_runtime_config(None);
}

#[tokio::test]
#[serial_test::serial]
async fn stable_versions_follow_runtime_config() {
    check(&[], "autoscaling", &["v2", "v1"]).await;
    check(&["autoscaling/v1=false"], "autoscaling", &["v2"]).await;
    // The disabled preferred version: `convertToDiscoveryAPIGroup` takes the
    // first APIService, so `v1` is preferred, not `PrioritizedVersions[0]`.
    check(&["autoscaling/v2=false"], "autoscaling", &["v1"]).await;
    check(&["apps/v1=false"], "apps", &[]).await;
    kubernetes_rs_discovery::set_runtime_config(None);
}
