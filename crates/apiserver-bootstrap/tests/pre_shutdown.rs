//! `stop-kubernetes-service-controller` (pkg/controlplane/instance.go:364-367):
//! a stopping apiserver takes its address out of the `kubernetes` Endpoints and
//! EndpointSlice (pkg/controlplane/reconcilers/lease.go:329-339).

use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_apiserver_bootstrap::{
    reconcile_kubernetes_endpoint, remove_kubernetes_endpoint, spawn_endpoint_reconciler,
    wait_at_most, AdvertiseAddress, ENDPOINTSLICE_KEY, ENDPOINTS_KEY,
};
use kubernetes_rs_apiserver_core::post_start_hooks;
use kubernetes_rs_apiserver_core::pre_shutdown_hooks::PreShutdownHooks;
use kubernetes_rs_common::resources::{EndpointSlice, Endpoints};
use kubernetes_rs_storage::{Storage, StorageBackend};

#[tokio::test]
async fn removing_the_endpoint_keeps_empty_objects() {
    let storage = StorageBackend::new_memory();
    reconcile_kubernetes_endpoint(&storage, "10.1.2.3", 6443)
        .await
        .unwrap();

    remove_kubernetes_endpoint(&storage, "10.9.9.9")
        .await
        .unwrap();
    let endpoints: Endpoints = storage.get(ENDPOINTS_KEY).await.unwrap();
    assert_eq!(endpoints.subsets.len(), 1, "another address stays");

    remove_kubernetes_endpoint(&storage, "10.1.2.3")
        .await
        .unwrap();
    let endpoints: Endpoints = storage.get(ENDPOINTS_KEY).await.unwrap();
    assert!(endpoints.subsets.is_empty());
    let slice: EndpointSlice = storage.get(ENDPOINTSLICE_KEY).await.unwrap();
    assert!(slice.endpoints.is_empty());
    assert!(slice.ports.is_empty());
}

#[tokio::test]
async fn removing_from_an_empty_store_creates_nothing() {
    let storage = StorageBackend::new_memory();
    remove_kubernetes_endpoint(&storage, "10.1.2.3")
        .await
        .unwrap();
    assert!(storage.get::<Endpoints>(ENDPOINTS_KEY).await.is_err());
}

#[tokio::test]
async fn the_pre_shutdown_hook_removes_this_apiserver() {
    let storage = Arc::new(StorageBackend::new_memory());
    let advertise = AdvertiseAddress {
        advertise: Some("10.1.2.3".parse().unwrap()),
        ..Default::default()
    };
    reconcile_kubernetes_endpoint(storage.as_ref(), "10.1.2.3", 6443)
        .await
        .unwrap();
    let hooks = PreShutdownHooks::default();
    spawn_endpoint_reconciler(
        &hooks,
        storage.clone(),
        6443,
        "10.96.0.1".parse().unwrap(),
        advertise,
    )
    .await
    .unwrap();
    for _ in 0..100 {
        if post_start_hooks::global().check("bootstrap-controller") == Some(Ok(())) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    hooks.run().await.unwrap();

    let endpoints: Endpoints = storage.get(ENDPOINTS_KEY).await.unwrap();
    assert!(endpoints.subsets.is_empty());
}

/// `Controller.Stop` bounds only the wait for `RemoveEndpoints`
/// (pkg/controlplane/controller/kubernetesservice/controller.go).
#[tokio::test]
async fn work_outlives_the_wait_for_it() {
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (done, finished) = tokio::sync::oneshot::channel::<()>();
    let waited = wait_at_most(Duration::from_millis(20), async move {
        released.await.unwrap();
        done.send(()).unwrap();
    })
    .await;
    assert!(waited.is_none());

    release.send(()).expect("the work was dropped");
    finished.await.unwrap();
}
