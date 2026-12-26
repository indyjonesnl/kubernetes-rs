//! The events of the Endpoints controller (`syncService`,
//! pkg/controller/endpoint/endpoints_controller.go) and the EndpointSlice
//! controller (`syncService`,
//! pkg/controller/endpointslice/endpointslice_controller.go).

use kubernetes_rs_common::resources::{Event, Service};
use kubernetes_rs_controller_endpoints::endpoints::EndpointsController;
use kubernetes_rs_controller_endpoints::endpointslice::EndpointSliceController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

/// The operation on keys under the prefix that fails.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Fail {
    Create(&'static str),
    Update(&'static str),
    List(&'static str),
    Delete(&'static str),
}

pub(crate) struct FailingStorage {
    pub(crate) inner: MemoryStorage,
    pub(crate) fail: std::sync::Mutex<Option<Fail>>,
    /// No watch delivers an event.
    pub(crate) silent_watch: bool,
}

impl FailingStorage {
    fn check(&self, attempt: impl Fn(Fail) -> bool) -> kubernetes_rs_common::Result<()> {
        match *self.fail.lock().unwrap() {
            Some(fail) if attempt(fail) => Err(kubernetes_rs_common::Error::Internal(
                "API server down".to_string(),
            )),
            _ => Ok(()),
        }
    }
}

#[async_trait::async_trait]
impl Storage for FailingStorage {
    async fn create<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        self.check(|f| matches!(f, Fail::Create(p) if key.starts_with(p)))?;
        self.inner.create(key, value).await
    }

    async fn get<T>(&self, key: &str) -> kubernetes_rs_common::Result<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync,
    {
        self.inner.get(key).await
    }

    async fn update<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        self.check(|f| matches!(f, Fail::Update(p) if key.starts_with(p)))?;
        self.inner.update(key, value).await
    }

    async fn create_with_ttl<T>(
        &self,
        key: &str,
        value: &T,
        ttl: u64,
    ) -> kubernetes_rs_common::Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        self.inner.create_with_ttl(key, value, ttl).await
    }

    async fn update_raw(
        &self,
        key: &str,
        value: &serde_json::Value,
    ) -> kubernetes_rs_common::Result<()> {
        self.inner.update_raw(key, value).await
    }

    async fn delete(&self, key: &str) -> kubernetes_rs_common::Result<()> {
        self.check(|f| matches!(f, Fail::Delete(p) if key.starts_with(p)))?;
        self.inner.delete(key).await
    }

    async fn delete_gracefully(&self, key: &str) -> kubernetes_rs_common::Result<()> {
        self.inner.delete_gracefully(key).await
    }

    async fn list<T>(&self, prefix: &str) -> kubernetes_rs_common::Result<Vec<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        self.check(|f| matches!(f, Fail::List(p) if prefix.starts_with(p)))?;
        self.inner.list(prefix).await
    }

    async fn watch(
        &self,
        prefix: &str,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream> {
        if self.silent_watch {
            return Ok(Box::pin(futures::stream::pending()));
        }
        self.inner.watch(prefix).await
    }

    async fn watch_from_revision(
        &self,
        prefix: &str,
        revision: i64,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream> {
        self.inner.watch_from_revision(prefix, revision).await
    }

    async fn current_revision(&self) -> kubernetes_rs_common::Result<i64> {
        self.inner.current_revision().await
    }

    async fn is_revision_compacted(&self, revision: i64) -> kubernetes_rs_common::Result<bool> {
        self.inner.is_revision_compacted(revision).await
    }
}

pub(crate) fn storage(fail: Option<Fail>) -> Arc<FailingStorage> {
    Arc::new(FailingStorage {
        inner: MemoryStorage::new(),
        fail: std::sync::Mutex::new(fail),
        silent_watch: false,
    })
}

fn service() -> Service {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
        "spec": {"selector": {"app": "web"}, "clusterIP": "10.0.0.1",
                 "ipFamilies": ["IPv4"], "ports": [{"port": 80}]}
    }))
    .unwrap()
}

/// The only recorded event as `(involved kind, component, reason, message)`.
async fn only_event(storage: &FailingStorage) -> (String, String, String, String) {
    let mut events: Vec<Event> = storage
        .inner
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    let e = events.remove(0);
    assert_eq!(format!("{:?}", e.event_type), "Warning");
    assert_eq!(e.involved_object.name.as_deref(), Some("web"));
    (
        e.involved_object.kind.unwrap_or_default(),
        e.source.component,
        e.reason,
        e.message,
    )
}

fn assert_event(
    actual: (String, String, String, String),
    kind: &str,
    component: &str,
    reason: &str,
    message_prefix: &str,
) {
    assert_eq!(
        (actual.0.as_str(), actual.1.as_str(), actual.2.as_str()),
        (kind, component, reason)
    );
    assert!(actual.3.starts_with(message_prefix), "{}", actual.3);
    assert!(actual.3.contains("API server down"), "{}", actual.3);
}

#[tokio::test]
async fn a_failed_endpoints_create_records_a_warning() {
    let storage = storage(Some(Fail::Create("/registry/endpoints/")));
    let result = EndpointsController::new(storage.clone())
        .reconcile_service(&service())
        .await;
    assert!(result.is_err());
    assert_event(
        only_event(&storage).await,
        "Endpoints",
        "endpoint-controller",
        "FailedToCreateEndpoint",
        "Failed to create endpoint for service default/web: ",
    );
}

#[tokio::test]
async fn a_failed_endpoints_update_records_a_warning() {
    let storage = storage(Some(Fail::Update("/registry/endpoints/")));
    // A stored Endpoints without the managed-by label needs an update.
    storage
        .inner
        .create(
            &build_key("endpoints", Some("default"), "web"),
            &json!({"apiVersion": "v1", "kind": "Endpoints",
                    "metadata": {"name": "web", "namespace": "default"}}),
        )
        .await
        .unwrap();
    let result = EndpointsController::new(storage.clone())
        .reconcile_service(&service())
        .await;
    assert!(result.is_err());
    assert_event(
        only_event(&storage).await,
        "Endpoints",
        "endpoint-controller",
        "FailedToUpdateEndpoint",
        "Failed to update endpoint default/web: ",
    );
}

async fn slice_sync_fails(fail: Fail, reason: &str, message_prefix: &str) {
    let storage = storage(Some(fail));
    let result = EndpointSliceController::new(storage.clone())
        .reconcile_service(&service())
        .await;
    assert!(result.is_err());
    assert_event(
        only_event(&storage).await,
        "Service",
        "endpoint-slice-controller",
        reason,
        message_prefix,
    );
}

#[tokio::test]
async fn a_failed_pod_list_records_a_warning() {
    slice_sync_fails(
        Fail::List("/registry/pods/"),
        "FailedToListPods",
        "Error listing Pods for Service default/web: ",
    )
    .await;
}

#[tokio::test]
async fn a_failed_endpointslice_list_records_a_warning() {
    slice_sync_fails(
        Fail::List("/registry/endpointslices/"),
        "FailedToListEndpointSlices",
        "Error listing Endpoint Slices for Service default/web: ",
    )
    .await;
}

#[tokio::test]
async fn a_failed_endpointslice_create_records_a_warning() {
    slice_sync_fails(
        Fail::Create("/registry/endpointslices/"),
        "FailedToUpdateEndpointSlices",
        "Error updating Endpoint Slices for Service default/web: \
         failed to create EndpointSlice for Service default/web: ",
    )
    .await;
}

/// `finalize` (staging/src/k8s.io/endpointslice/reconciler.go:477-481): a
/// failed delete fails the sync.
#[tokio::test]
async fn a_failed_endpointslice_delete_records_a_warning() {
    let storage = storage(Some(Fail::Delete("/registry/endpointslices/")));
    // No Service of this address type wants this slice.
    storage
        .inner
        .create(
            &build_key("endpointslices", Some("default"), "web-old"),
            &json!({"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
                    "metadata": {"name": "web-old", "namespace": "default",
                        "labels": {
                            "kubernetes.io/service-name": "web",
                            "endpointslice.kubernetes.io/managed-by":
                                "endpointslice-controller.k8s.io"}},
                    "addressType": "IPv6", "endpoints": []}),
        )
        .await
        .unwrap();
    let result = EndpointSliceController::new(storage.clone())
        .reconcile_service(&service())
        .await;
    assert!(result.is_err());
    assert_event(
        only_event(&storage).await,
        "Service",
        "endpoint-slice-controller",
        "FailedToUpdateEndpointSlices",
        "Error updating Endpoint Slices for Service default/web: \
         failed to delete web-old EndpointSlice for Service default/web: ",
    );
}
