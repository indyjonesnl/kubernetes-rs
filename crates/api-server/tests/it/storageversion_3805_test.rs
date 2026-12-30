//! `internal.apiserver.k8s.io/v1alpha1` StorageVersion (#3805).
//!
//! Upstream: `pkg/registry/apiserverinternal/storageversion/strategy.go`
//! (`PrepareForCreate` clears status; `PrepareForUpdate` keeps status;
//! `GetResetFields` main resets `status`, `/status` resets `metadata` +
//! `spec`; `statusStrategy.PrepareForUpdate` keeps spec),
//! `pkg/apis/apiserverinternal/validation/validation.go`, and
//! `pkg/registry/apiserverinternal/rest/storage.go` (alpha group-version, off
//! by default).

use axum::http::StatusCode;
use kubernetes_rs_api_server::upstream_flags::apply_runtime_config;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const SV: &str = "/apis/internal.apiserver.k8s.io/v1alpha1/storageversions";
const APPLY: &str = "application/apply-patch+yaml";

fn sv(name: &str) -> Value {
    json!({"apiVersion": "internal.apiserver.k8s.io/v1alpha1", "kind": "StorageVersion",
           "metadata": {"name": name}, "spec": {}})
}

fn with_status(mut b: Value) -> Value {
    b["status"] = json!({
        "storageVersions": [{"apiServerID": "a", "encodingVersion": "v1",
                             "decodableVersions": ["v1", "v2"]}],
        "commonEncodingVersion": "v1",
        "conditions": [{"type": "AllEncodingVersionsEqual", "status": "True",
                        "reason": "CommonEncodingVersionSet", "message": "m",
                        "lastTransitionTime": "2026-01-01T00:00:00Z"}]});
    b
}

fn owned(out: &Value, manager: &str) -> Value {
    out["metadata"]["managedFields"]
        .as_array()
        .and_then(|a| a.iter().find(|e| e["manager"] == manager))
        .map(|e| e["fieldsV1"].clone())
        .unwrap_or(Value::Null)
}

async fn apply(api: &TestApiServer, uri: &str, manager: &str, b: &Value) -> (StatusCode, Value) {
    api.send(
        "PATCH",
        &format!("{uri}?fieldManager={manager}"),
        Some(APPLY),
        Some(b),
    )
    .await
}

/// Installs `--runtime-config` for one test; the setting is process-wide.
struct RuntimeConfig;

impl RuntimeConfig {
    fn new(flags: &[&str]) -> Self {
        let flags: Vec<String> = flags.iter().map(|f| f.to_string()).collect();
        apply_runtime_config(&flags).unwrap();
        Self
    }

    fn enabled() -> Self {
        Self::new(&["internal.apiserver.k8s.io/v1alpha1=true"])
    }
}

impl Drop for RuntimeConfig {
    fn drop(&mut self) {
        kubernetes_rs_discovery::set_runtime_config(None);
    }
}

/// Alpha group-version, off by default: the storage is not installed -> 404,
/// whatever the `StorageVersionAPI` gate says.
#[tokio::test]
#[serial_test::serial]
async fn not_served_by_default() {
    let _g = with_feature(Feature::StorageVersionAPI, true);
    let _c = RuntimeConfig::new(&[]);
    let api = TestApiServer::new();
    let (code, _) = api.post(SV, &sv("core.pods")).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, _) = api.get(SV).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
}

/// PrepareForCreate: a client-supplied status is dropped.
#[tokio::test]
#[serial_test::serial]
async fn create_clears_status() {
    let _c = RuntimeConfig::enabled();
    let api = TestApiServer::new();
    let (code, out) = api.post(SV, &with_status(sv("core.pods"))).await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    assert!(out["status"].get("storageVersions").is_none(), "{out}");
    assert!(out["status"].get("conditions").is_none(), "{out}");
}

/// ValidateStorageVersionName through the create endpoint.
#[tokio::test]
#[serial_test::serial]
async fn create_validates_name() {
    let _c = RuntimeConfig::enabled();
    let api = TestApiServer::new();
    let (code, out) = api.post(SV, &sv("pods")).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    assert_eq!(
        out["details"]["causes"][0]["field"], "metadata.name",
        "{out}"
    );
}

/// PrepareForUpdate: a main update keeps the stored status.
#[tokio::test]
#[serial_test::serial]
async fn update_keeps_status() {
    let _c = RuntimeConfig::enabled();
    let api = TestApiServer::new();
    let (code, out) = api.post(SV, &sv("core.pods")).await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    let uri = format!("{SV}/core.pods");
    let mut put = with_status(out.clone());
    put["metadata"]["labels"] = json!({"x": "y"});
    let (code, out2) = api.put(&uri, &put).await;
    assert_eq!(code, StatusCode::OK, "{out2}");
    assert!(out2["status"].get("storageVersions").is_none(), "{out2}");
    assert_eq!(out2["metadata"]["labels"]["x"], "y", "{out2}");
}

/// statusStrategy: spec and metadata kept; status validated
/// (ValidateStorageVersionStatusUpdate).
#[tokio::test]
#[serial_test::serial]
async fn status_update_keeps_meta_and_validates() {
    let _c = RuntimeConfig::enabled();
    let api = TestApiServer::new();
    let (code, out) = api.post(SV, &sv("core.pods")).await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    let uri = format!("{SV}/core.pods/status");

    let mut put = with_status(out.clone());
    put["metadata"]["labels"] = json!({"x": "y"});
    let (code, out2) = api.put(&uri, &put).await;
    assert_eq!(code, StatusCode::OK, "{out2}");
    assert!(out2["metadata"].get("labels").is_none(), "{out2}");
    assert_eq!(out2["status"]["commonEncodingVersion"], "v1", "{out2}");

    // commonEncodingVersion must agree with the reported versions.
    let mut bad = out2.clone();
    bad["status"]["commonEncodingVersion"] = json!("v2");
    let (code, out3) = api.put(&uri, &bad).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out3}");
    assert_eq!(
        out3["details"]["causes"][0]["field"], "status.commonEncodingVersion",
        "{out3}"
    );
}

/// GetResetFields: the main endpoint does not let an applier own `status`.
#[tokio::test]
#[serial_test::serial]
async fn main_apply_does_not_own_status() {
    let _c = RuntimeConfig::enabled();
    let api = TestApiServer::new();
    let (code, out) = apply(
        &api,
        &format!("{SV}/core.jobs"),
        "user",
        &with_status(sv("core.jobs")),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    let o = owned(&out, "user");
    assert!(o.get("f:status").is_none(), "{out}");
}

/// GetResetFields: `/status` does not let an applier own `metadata` or `spec`.
#[tokio::test]
#[serial_test::serial]
async fn status_apply_does_not_own_spec_or_metadata() {
    let _c = RuntimeConfig::enabled();
    let api = TestApiServer::new();
    let (code, out) = api.post(SV, &sv("core.nodes")).await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    let (code, out) = apply(
        &api,
        &format!("{SV}/core.nodes/status"),
        "ctrl",
        &with_status(sv("core.nodes")),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    let o = owned(&out, "ctrl");
    assert!(o.get("f:status").is_some(), "{out}");
    assert!(o.get("f:spec").is_none(), "{out}");
    assert!(o.get("f:metadata").is_none(), "{out}");
}

const GROUP: &str = "/apis/internal.apiserver.k8s.io";

fn named<'a>(list: &'a Value, name: &str) -> Option<&'a Value> {
    list.as_array()?.iter().find(|e| e["name"] == name)
}

/// `GET /apis` as the aggregated discovery document.
async fn aggregated(api: &TestApiServer) -> Value {
    let accept = "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList";
    let (code, _, _, out) = api
        .send_with_headers("GET", "/apis", &[("accept", accept)], None)
        .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    out
}

fn aggregated_group(list: &Value) -> Option<&Value> {
    list["items"]
        .as_array()?
        .iter()
        .find(|g| g["metadata"]["name"] == "internal.apiserver.k8s.io")
}

/// A group whose storage map is empty is not installed
/// (pkg/controlplane/apiserver/apis.go `InstallAPIs`), so it is in no
/// discovery document.
#[tokio::test]
#[serial_test::serial]
async fn not_discoverable_by_default() {
    let _c = RuntimeConfig::new(&[]);
    let api = TestApiServer::new();
    let (_, groups) = api.get("/apis").await;
    assert!(named(&groups["groups"], "internal.apiserver.k8s.io").is_none());
    let (code, _) = api.get(GROUP).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, _) = api.get(&format!("{GROUP}/v1alpha1")).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert!(aggregated_group(&aggregated(&api).await).is_none());
}

#[tokio::test]
#[serial_test::serial]
async fn discoverable_while_enabled() {
    let _c = RuntimeConfig::enabled();
    let api = TestApiServer::new();
    let version = json!({"groupVersion": "internal.apiserver.k8s.io/v1alpha1",
                         "version": "v1alpha1"});

    let (_, groups) = api.get("/apis").await;
    let group = named(&groups["groups"], "internal.apiserver.k8s.io").expect("group in /apis");
    assert_eq!(group["preferredVersion"], version);
    let (code, group) = api.get(GROUP).await;
    assert_eq!(code, StatusCode::OK, "{group}");
    assert_eq!(group["versions"], json!([version]));

    let (code, list) = api.get(&format!("{GROUP}/v1alpha1")).await;
    assert_eq!(code, StatusCode::OK, "{list}");
    let main = named(&list["resources"], "storageversions").expect("storageversions");
    assert_eq!(main["kind"], "StorageVersion");
    assert_eq!(main["singularName"], "storageversion");
    assert_eq!(main["namespaced"], false);
    assert_eq!(
        main["verbs"],
        json!([
            "create",
            "delete",
            "deletecollection",
            "get",
            "list",
            "patch",
            "update",
            "watch"
        ])
    );
    let status = named(&list["resources"], "storageversions/status").expect("status");
    assert_eq!(status["verbs"], json!(["get", "patch", "update"]));

    let aggregated = aggregated(&api).await;
    let group = aggregated_group(&aggregated).expect("group in aggregated discovery");
    assert_eq!(group["versions"][0]["version"], "v1alpha1", "{group}");
    let resource = &group["versions"][0]["resources"][0];
    assert_eq!(resource["resource"], "storageversions", "{group}");
    assert_eq!(resource["scope"], "Cluster", "{group}");
}

/// With `DefaultAPIResourceConfigSource` installed, as at server start, the
/// alpha version is served exactly when `--runtime-config` enables it.
/// No discovery document may advertise a version whose paths are 404.
#[tokio::test]
#[serial_test::serial]
async fn discovery_follows_runtime_config() {
    let _g = with_feature(Feature::StorageVersionAPI, false);
    let api = TestApiServer::new();
    for (flags, served) in [
        (vec![], false),
        (vec!["internal.apiserver.k8s.io/v1alpha1=true"], true),
        (
            vec!["internal.apiserver.k8s.io/v1alpha1/storageversions=true"],
            true,
        ),
        (vec!["api/alpha=true"], true),
        (vec!["internal.apiserver.k8s.io/v1alpha1=false"], false),
        // Its only resource disabled: upstream's storage map is empty, so the
        // version is not installed.
        (
            vec![
                "internal.apiserver.k8s.io/v1alpha1=true",
                "internal.apiserver.k8s.io/v1alpha1/storageversions=false",
            ],
            false,
        ),
    ] {
        let flags: Vec<String> = flags.into_iter().map(String::from).collect();
        apply_runtime_config(&flags).unwrap();
        let expected = if served {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        };

        let (_, groups) = api.get("/apis").await;
        let listed = named(&groups["groups"], "internal.apiserver.k8s.io").is_some();
        assert_eq!(listed, served, "/apis with {flags:?}");
        for path in [
            GROUP.to_string(),
            // The per-version resource list, which `router::runtime_config_gate`
            // answers before its handler.
            format!("{GROUP}/v1alpha1"),
            format!("{GROUP}/v1alpha1/"),
            SV.to_string(),
        ] {
            let (code, out) = api.get(&path).await;
            assert_eq!(code, expected, "{path} with {flags:?}: {out}");
        }
        let aggregated = aggregated(&api).await;
        assert_eq!(
            aggregated_group(&aggregated).is_some(),
            served,
            "aggregated discovery with {flags:?}"
        );
    }
    // The runtime config is process-wide.
    kubernetes_rs_discovery::set_runtime_config(None);
}

/// Upstream builds OpenAPI from the installed web services, so
/// `internal.apiserver.k8s.io/v1alpha1` is in both documents exactly while it
/// is served (`api/openapi-spec/v3/apis__internal.apiserver.k8s.io__v1alpha1_openapi.json`).
#[tokio::test]
#[serial_test::serial]
async fn openapi_publishes_the_version_while_it_is_served() {
    const GV: &str = "apis/internal.apiserver.k8s.io/v1alpha1";
    const GROUP_DOC: &str = "apis/internal.apiserver.k8s.io";
    const PATH: &str = "/apis/internal.apiserver.k8s.io/v1alpha1/storageversions";
    const DEFINITION: &str = "io.k8s.api.apiserverinternal.v1alpha1.StorageVersion";
    for (gate, flags, served) in [
        (false, vec![], false),
        (true, vec![], false),
        (false, vec!["internal.apiserver.k8s.io/v1alpha1=true"], true),
        (true, vec!["internal.apiserver.k8s.io/v1alpha1=true"], true),
        (
            true,
            vec![
                "internal.apiserver.k8s.io/v1alpha1=true",
                "internal.apiserver.k8s.io/v1alpha1/storageversions=false",
            ],
            false,
        ),
    ] {
        let _g = with_feature(Feature::StorageVersionAPI, gate);
        let api = TestApiServer::new();
        let flags: Vec<String> = flags.into_iter().map(String::from).collect();
        apply_runtime_config(&flags).unwrap();
        let case = format!("gate {gate}, {flags:?}");

        let (_, root) = api.get("/openapi/v3").await;
        for key in [GV, GROUP_DOC] {
            assert_eq!(root["paths"].get(key).is_some(), served, "{key}: {case}");
        }
        let (code, doc) = api.get(&format!("/openapi/v3/{GV}")).await;
        assert_eq!(code == StatusCode::OK, served, "{case}: {code}");
        if served {
            assert!(doc["paths"].get(PATH).is_some(), "{case}");
            let schema = &doc["components"]["schemas"][DEFINITION];
            assert_eq!(
                schema["x-kubernetes-group-version-kind"][0]["kind"],
                "StorageVersion"
            );
        }

        let (code, v2) = api.get("/openapi/v2").await;
        assert_eq!(code, StatusCode::OK);
        assert_eq!(v2["paths"].get(PATH).is_some(), served, "v2 paths: {case}");
        assert_eq!(
            v2["definitions"].get(DEFINITION).is_some(),
            served,
            "v2 definitions: {case}"
        );
    }
    // The runtime config is process-wide.
    kubernetes_rs_discovery::set_runtime_config(None);
}
