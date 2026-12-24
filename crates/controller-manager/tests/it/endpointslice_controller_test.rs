use kubernetes_rs_common::resources::EndpointSlice;
use kubernetes_rs_controller_manager::controllers::endpointslice::EndpointSliceController;
use kubernetes_rs_storage::{build_key, Storage};

#[tokio::test]
async fn test_externally_created_endpointslice_not_deleted() {
    // Conformance tests create EndpointSlices directly (not via Endpoints).
    // The orphan cleanup should NOT delete these.
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(storage.clone());

    // Create an EndpointSlice directly (simulating what conformance tests do)
    let mut external_slice = EndpointSlice::new("my-svc-external-abc12", "IPv4");
    external_slice.metadata.namespace = Some("test-ns".to_string());
    let labels = external_slice
        .metadata
        .labels
        .get_or_insert_with(Default::default);
    labels.insert(
        "kubernetes.io/service-name".to_string(),
        "my-svc".to_string(),
    );
    // Note: no "endpointslice.kubernetes.io/managed-by" label set to our controller
    external_slice
        .endpoints
        .push(kubernetes_rs_common::resources::endpointslice::Endpoint {
            addresses: vec!["10.244.1.50".to_string()],
            conditions: Some(
                kubernetes_rs_common::resources::endpointslice::EndpointConditions {
                    ready: Some(true),
                    serving: Some(true),
                    terminating: Some(false),
                },
            ),
            hostname: None,
            target_ref: None,
            node_name: None,
            zone: None,
            hints: None,
            deprecated_topology: None,
        });
    external_slice.ports.push(
        kubernetes_rs_common::resources::endpointslice::EndpointPort {
            name: Some("http".to_string()),
            port: Some(80),
            protocol: "TCP".to_string(),
            app_protocol: None,
        },
    );

    storage
        .create(
            &build_key("endpointslices", Some("test-ns"), "my-svc-external-abc12"),
            &external_slice,
        )
        .await
        .unwrap();

    // Run reconcile_all (which includes orphan cleanup)
    // There are no Endpoints for "my-svc", but the slice should NOT be deleted
    // because it's not managed by our controller
    controller.reconcile_all().await.unwrap();

    // Verify the externally-created EndpointSlice still exists
    let result: Result<EndpointSlice, _> = storage
        .get(&build_key(
            "endpointslices",
            Some("test-ns"),
            "my-svc-external-abc12",
        ))
        .await;
    assert!(
        result.is_ok(),
        "Externally-created EndpointSlice should NOT be deleted by orphan cleanup"
    );
}

/// The Node the fixtures' pods run on: a pod whose Node does not exist is not
/// an endpoint (reconciler.go:212-224).
async fn storage_with_node() -> std::sync::Arc<kubernetes_rs_storage::MemoryStorage> {
    use kubernetes_rs_storage::Storage as _;
    let storage = std::sync::Arc::new(kubernetes_rs_storage::MemoryStorage::new());
    let node: kubernetes_rs_common::resources::Node = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "node-1"}
    }))
    .unwrap();
    storage
        .create(
            &kubernetes_rs_storage::build_key("nodes", None, "node-1"),
            &node,
        )
        .await
        .unwrap();
    storage
}
