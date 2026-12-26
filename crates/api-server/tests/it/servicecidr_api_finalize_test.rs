//! #6840: over the API-backed storage the ServiceCIDR controller must write the
//! finalizer removal, or the apiserver keeps the terminating object for ever
//! (`removeServiceCIDRFinalizerIfNeeded`,
//! pkg/controller/servicecidrs/servicecidrs_controller.go).

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_controller_manager::controllers::servicecidr::ServiceCIDRController;
use kubernetes_rs_storage::api_storage::ApiStorage;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::json;

const PATH: &str = "/apis/networking.k8s.io/v1/servicecidrs";

#[tokio::test]
async fn terminating_servicecidr_is_removed_over_api_storage() {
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
            PATH,
            &json!({
                "apiVersion": "networking.k8s.io/v1",
                "kind": "ServiceCIDR",
                "metadata": {"name": "extra"},
                "spec": {"cidrs": ["192.168.100.0/24"]},
            }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{b}");

    let client =
        Arc::new(ApiClient::new(&format!("http://{address}"), true, None).expect("build client"));
    let controller = ServiceCIDRController::new(Arc::new(ApiStorage::new(client)))
        .with_deletion_grace_period(Duration::ZERO);
    // Adds the protection finalizer.
    controller.reconcile_all().await.expect("reconcile");

    let (s, b) = api.delete(&format!("{PATH}/extra")).await;
    assert!(s.is_success(), "{b}");
    let (s, b) = api.get(&format!("{PATH}/extra")).await;
    assert_eq!(s, StatusCode::OK, "the finalizer holds it: {b}");

    controller.reconcile_all().await.expect("reconcile");

    let (s, b) = api.get(&format!("{PATH}/extra")).await;
    server.abort();
    assert_eq!(s, StatusCode::NOT_FOUND, "{b}");
}
