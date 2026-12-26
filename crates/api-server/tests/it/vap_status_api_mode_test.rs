//! #6825: the VAP status controller type checks custom resources over the
//! API-backed storage, through discovery and `/openapi/v3/<gv>` as upstream's
//! `ClientDiscoveryResolver` does.

use std::sync::Arc;

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_controller_manager::controllers::vap_status::VapStatusController;
use kubernetes_rs_storage::api_storage::ApiStorage;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::json;

#[tokio::test]
async fn custom_resource_is_type_checked_over_api_storage() {
    let api = TestApiServer::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test api-server");
    let address = listener.local_addr().expect("address");
    let server = tokio::spawn({
        let router = api.router.clone();
        async move {
            let _ = axum::serve(listener, router).await;
        }
    });

    let (s, b) = api
        .post(
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
            &json!({
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": "crontabs.stable.example.com"},
                "spec": {
                    "group": "stable.example.com",
                    "scope": "Namespaced",
                    "names": {"plural": "crontabs", "singular": "crontab", "kind": "CronTab"},
                    "versions": [{
                        "name": "v1", "served": true, "storage": true,
                        "schema": {"openAPIV3Schema": {"type": "object", "properties": {
                            "spec": {"type": "object", "properties": {
                                "replicas": {"type": "integer"},
                            }},
                        }}},
                    }],
                },
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 201, "{b}");

    let (s, b) = api
        .post(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies",
            &json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "ValidatingAdmissionPolicy",
                "metadata": {"name": "crontab.example.com"},
                "spec": {
                    "matchConstraints": {"resourceRules": [{
                        "operations": ["CREATE"],
                        "apiGroups": ["stable.example.com"],
                        "apiVersions": ["v1"],
                        "resources": ["crontabs"],
                    }]},
                    "validations": [{"expression": "object.spec.replicas > '1'"}],
                },
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 201, "{b}");

    let client =
        Arc::new(ApiClient::new(&format!("http://{address}"), true, None).expect("build client"));
    VapStatusController::new(Arc::new(ApiStorage::new(client)))
        .sync("validatingadmissionpolicies/crontab.example.com")
        .await
        .expect("sync");

    let (s, b) = api
        .get(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/crontab.example.com",
        )
        .await;
    server.abort();
    assert_eq!(s.as_u16(), 200, "{b}");
    let warning = b["status"]["typeChecking"]["expressionWarnings"][0]["warning"]
        .as_str()
        .unwrap_or_default();
    assert!(
        warning.starts_with("stable.example.com/v1, Kind=CronTab: "),
        "{b}"
    );
}
