//! `recordPodEvent` and `recordClaimEvent`
//! (pkg/controller/statefulset/stateful_pod_control.go).

use kubernetes_rs_common::resources::{Event, PersistentVolumeClaim, Pod, StatefulSet};
use kubernetes_rs_controller_apps::statefulset::StatefulSetController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

pub(crate) struct CreateFailingStorage {
    pub(crate) inner: MemoryStorage,
    /// Creates under this key prefix fail.
    pub(crate) failing: Option<&'static str>,
    /// The failure is `AlreadyExists`: a create that lost a race.
    pub(crate) exists: bool,
    /// Graceful deletes under this key prefix fail.
    pub(crate) failing_delete: Option<&'static str>,
    /// The failure is `Forbidden` with this message.
    pub(crate) forbidden: Option<&'static str>,
    /// No watch delivers an event; opening the StatefulSet watch stores this
    /// set, a write landing just as the watch is established.
    pub(crate) silent_watch: Option<StatefulSet>,
}

#[async_trait::async_trait]
impl kubernetes_rs_storage::Storage for CreateFailingStorage {
    async fn create<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        if self.failing.is_some_and(|prefix| key.starts_with(prefix)) {
            if let Some(message) = self.forbidden {
                return Err(kubernetes_rs_common::Error::Forbidden(message.to_string()));
            }
            let message = "API server down".to_string();
            return Err(if self.exists {
                kubernetes_rs_common::Error::AlreadyExists(message)
            } else {
                kubernetes_rs_common::Error::Internal(message)
            });
        }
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
        self.inner.delete(key).await
    }

    async fn delete_gracefully(&self, key: &str) -> kubernetes_rs_common::Result<()> {
        if self
            .failing_delete
            .is_some_and(|prefix| key.starts_with(prefix))
        {
            return Err(kubernetes_rs_common::Error::Internal(
                "API server down".to_string(),
            ));
        }
        self.inner.delete_gracefully(key).await
    }

    async fn list<T>(&self, prefix: &str) -> kubernetes_rs_common::Result<Vec<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        self.inner.list(prefix).await
    }

    async fn watch(
        &self,
        prefix: &str,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream> {
        if let Some(set) = &self.silent_watch {
            if prefix.starts_with("/registry/statefulsets/") {
                let key = build_key("statefulsets", Some("default"), &set.metadata.name);
                let _ = self.inner.create(&key, set).await;
            }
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

fn set(replicas: i32) -> StatefulSet {
    serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
        "spec": {"replicas": replicas, "serviceName": "web",
                 "selector": {"matchLabels": {"app": "web"}},
                 "template": {"metadata": {"labels": {"app": "web"}},
                              "spec": {"containers": [{"name": "c", "image": "i"}]}},
                 "volumeClaimTemplates": [{"metadata": {"name": "data"},
                     "spec": {"accessModes": ["ReadWriteOnce"],
                              "resources": {"requests": {"storage": "1Gi"}}}}]}
    }))
    .unwrap()
}

/// The set's events as `(type, reason, message)`, sorted by message.
async fn events(storage: &CreateFailingStorage) -> Vec<(String, String, String)> {
    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    let mut events: Vec<_> = events
        .into_iter()
        .map(|e| {
            assert_eq!(e.involved_object.name.as_deref(), Some("web"));
            assert_eq!(e.source.component, "statefulset-controller");
            (format!("{:?}", e.event_type), e.reason, e.message)
        })
        .collect();
    events.sort_by(|a, b| a.2.cmp(&b.2));
    events
}

async fn reconcile(failing: Option<&'static str>) -> Arc<CreateFailingStorage> {
    let storage = Arc::new(CreateFailingStorage {
        inner: MemoryStorage::new(),
        failing,
        exists: false,
        failing_delete: None,
        forbidden: None,
        silent_watch: None,
    });
    let key = build_key("statefulsets", Some("default"), "web");
    let mut stored: StatefulSet = storage.create(&key, &set(1)).await.unwrap();
    let result = StatefulSetController::new(storage.clone())
        .reconcile(&mut stored)
        .await;
    assert_eq!(result.is_err(), failing.is_some());
    storage
}

fn event(kind: &str, reason: &str, message: &str) -> (String, String, String) {
    (kind.to_string(), reason.to_string(), message.to_string())
}

#[tokio::test]
async fn creating_and_deleting_a_pod_records_events() {
    let storage = reconcile(None).await;
    assert_eq!(
        events(&storage).await,
        [
            event(
                "Normal",
                "SuccessfulCreate",
                "Create Claim data-web-0 Pod web-0 in StatefulSet web success"
            ),
            event(
                "Normal",
                "SuccessfulCreate",
                "Create Pod web-0 in StatefulSet web successful"
            ),
        ]
    );

    let key = build_key("statefulsets", Some("default"), "web");
    let mut scaled: StatefulSet = storage.get(&key).await.unwrap();
    scaled.spec.replicas = Some(0);
    let mut scaled = storage.update(&key, &scaled).await.unwrap();
    StatefulSetController::new(storage.clone())
        .reconcile(&mut scaled)
        .await
        .unwrap();
    assert!(events(&storage).await.contains(&event(
        "Normal",
        "SuccessfulDelete",
        "Delete Pod web-0 in StatefulSet web successful"
    )));
}

/// `TestStatefulPodControlCreatePodFailed`.
#[tokio::test]
async fn a_failed_pod_create_records_a_warning() {
    let storage = reconcile(Some("/registry/pods/")).await;
    let events = events(&storage).await;
    assert_eq!(events.len(), 2, "{events:?}");
    let (kind, reason, message) = &events[1];
    assert_eq!(
        (kind.as_str(), reason.as_str()),
        ("Warning", "FailedCreate")
    );
    assert!(
        message.starts_with("Create Pod web-0 in StatefulSet web failed error: ")
            && message.contains("API server down"),
        "{message}"
    );
}

/// `TestStatefulPodControlCreatePodPvcCreateFailure`: the claim and the pod
/// each get a warning.
#[tokio::test]
async fn a_failed_claim_create_records_two_warnings() {
    let storage = reconcile(Some("/registry/persistentvolumeclaims/")).await;
    let events = events(&storage).await;
    assert_eq!(events.len(), 2, "{events:?}");
    for (kind, reason, message) in &events {
        assert_eq!(
            (kind.as_str(), reason.as_str()),
            ("Warning", "FailedCreate")
        );
        assert!(message.contains("API server down"), "{message}");
    }
    assert!(events[0]
        .2
        .starts_with("Create Claim data-web-0 for Pod web-0 in StatefulSet web failed error: "));
    assert!(events[1].2.starts_with(
        "Create Pod web-0 in StatefulSet web failed error: failed to create PVC data-web-0: "
    ));
}

/// `createPersistentVolumeClaims`: a claim being deleted blocks the pod and
/// gets no claim event.
#[tokio::test]
async fn a_claim_being_deleted_blocks_the_pod() {
    let storage = Arc::new(CreateFailingStorage {
        inner: MemoryStorage::new(),
        failing: None,
        exists: false,
        failing_delete: None,
        forbidden: None,
        silent_watch: None,
    });
    let claim: PersistentVolumeClaim = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": "data-web-0", "namespace": "default",
                     "deletionTimestamp": "2020-01-01T00:00:00Z"},
        "spec": {"accessModes": ["ReadWriteOnce"],
                 "resources": {"requests": {"storage": "1Gi"}}}
    }))
    .unwrap();
    storage
        .create(
            &build_key("persistentvolumeclaims", Some("default"), "data-web-0"),
            &claim,
        )
        .await
        .unwrap();
    let key = build_key("statefulsets", Some("default"), "web");
    let mut stored: StatefulSet = storage.create(&key, &set(1)).await.unwrap();

    let result = StatefulSetController::new(storage.clone())
        .reconcile(&mut stored)
        .await;

    assert!(result.is_err());
    let pod = build_key("pods", Some("default"), "web-0");
    assert!(storage.get::<Pod>(&pod).await.is_err(), "no pod");
    assert_eq!(
        events(&storage).await,
        [event(
            "Warning",
            "FailedCreate",
            "Create Pod web-0 in StatefulSet web failed error: pvc data-web-0 is being deleted"
        )]
    );
}

/// `CreateStatefulPod` returns `AlreadyExists` to its caller without an event.
#[tokio::test]
async fn a_pod_that_already_exists_fails_the_sync_without_an_event() {
    let storage = Arc::new(CreateFailingStorage {
        inner: MemoryStorage::new(),
        failing: Some("/registry/pods/"),
        exists: true,
        failing_delete: None,
        forbidden: None,
        silent_watch: None,
    });
    let key = build_key("statefulsets", Some("default"), "web");
    let mut stored: StatefulSet = storage.create(&key, &set(1)).await.unwrap();

    let result = StatefulSetController::new(storage.clone())
        .reconcile(&mut stored)
        .await;

    assert!(result.is_err());
    let events = events(&storage).await;
    assert_eq!(events.len(), 1, "only the claim: {events:?}");
}

/// `processReplica`: a terminating pod is waited for, not created again.
#[tokio::test]
async fn a_terminating_pod_is_not_created_again() {
    let storage = reconcile(None).await;
    let pod_key = build_key("pods", Some("default"), "web-0");
    let mut pod: Pod = storage.get(&pod_key).await.unwrap();
    pod.metadata.deletion_timestamp = Some(chrono::Utc::now());
    storage.update(&pod_key, &pod).await.unwrap();
    let before = events(&storage).await;

    let key = build_key("statefulsets", Some("default"), "web");
    let mut stored: StatefulSet = storage.get(&key).await.unwrap();
    StatefulSetController::new(storage.clone())
        .reconcile(&mut stored)
        .await
        .unwrap();

    assert_eq!(events(&storage).await, before);
}
