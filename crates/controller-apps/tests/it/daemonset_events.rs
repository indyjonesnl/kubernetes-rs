//! The DaemonSet controller's events (pkg/controller/daemon/daemon_controller.go
//! and the `RealPodControl` it records through, controller_utils.go).

use crate::statefulset_events::CreateFailingStorage;
use kubernetes_rs_client::urlbackoff::{Backoff, FakeClock};
use kubernetes_rs_common::resources::{DaemonSet, Event, Node, Pod};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_controller_apps::daemonset::DaemonSetController;
use kubernetes_rs_controller_apps::daemonset_util::get_target_node_name;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

fn daemonset(selector: serde_json::Value) -> DaemonSet {
    serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "DaemonSet",
        "metadata": {"name": "agent", "namespace": "default", "uid": "u1"},
        "spec": {"selector": selector,
                 "template": {"metadata": {"labels": {"app": "agent"}},
                              "spec": {"containers": [{"name": "c", "image": "i"}]}}}
    }))
    .unwrap()
}

/// The set's events as `(type, reason, message)`, sorted by reason.
async fn events(storage: &CreateFailingStorage) -> Vec<(String, String, String)> {
    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    let mut events: Vec<_> = events
        .into_iter()
        .map(|e| {
            assert_eq!(e.involved_object.kind.as_deref(), Some("DaemonSet"));
            assert_eq!(e.involved_object.name.as_deref(), Some("agent"));
            assert_eq!(e.source.component, "daemonset-controller");
            (format!("{:?}", e.event_type), e.reason, e.message)
        })
        .collect();
    events.sort_by(|a, b| a.1.cmp(&b.1));
    events
}

async fn setup(
    failing: Option<&'static str>,
    failing_delete: Option<&'static str>,
) -> Arc<CreateFailingStorage> {
    let storage = Arc::new(CreateFailingStorage {
        inner: MemoryStorage::new(),
        failing,
        exists: false,
        failing_delete,
        forbidden: None,
        silent_watch: None,
    });
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"}
    }))
    .unwrap();
    storage
        .inner
        .create(&build_key("nodes", None, "n1"), &node)
        .await
        .unwrap();
    storage
}

async fn sync(storage: &Arc<CreateFailingStorage>, set: DaemonSet) -> bool {
    let key = build_key("daemonsets", Some("default"), "agent");
    let mut stored: DaemonSet = match storage.get(&key).await {
        Ok(stored) => stored,
        Err(_) => storage.create(&key, &set).await.unwrap(),
    };
    DaemonSetController::new(storage.clone())
        .reconcile(&mut stored)
        .await
        .is_ok()
}

fn matching() -> serde_json::Value {
    json!({"matchLabels": {"app": "agent"}})
}

async fn only_pod(storage: &CreateFailingStorage) -> Pod {
    let mut pods: Vec<Pod> = storage
        .list(&build_prefix("pods", Some("default")))
        .await
        .unwrap();
    assert_eq!(pods.len(), 1);
    pods.remove(0)
}

async fn finish_pod(storage: &CreateFailingStorage, phase: Phase) -> String {
    let mut pod = only_pod(storage).await;
    pod.status.get_or_insert_default().phase = Some(phase);
    let name = pod.metadata.name.clone();
    storage
        .update(&build_key("pods", Some("default"), &name), &pod)
        .await
        .unwrap();
    name
}

fn event(kind: &str, reason: &str, message: &str) -> (String, String, String) {
    (kind.to_string(), reason.to_string(), message.to_string())
}

#[tokio::test]
async fn a_failed_daemon_pod_is_reported_and_its_deletion_recorded() {
    let storage = setup(None, None).await;
    assert!(sync(&storage, daemonset(matching())).await);
    let name = only_pod(&storage).await.metadata.name;
    assert_eq!(
        events(&storage).await,
        [event(
            "Normal",
            "SuccessfulCreate",
            &format!("Created pod: {name}")
        )]
    );

    finish_pod(&storage, Phase::Failed).await;
    sync(&storage, daemonset(matching())).await;
    let events = events(&storage).await;
    assert!(events.contains(&event(
        "Warning",
        "FailedDaemonPod",
        &format!("Found failed daemon pod default/{name} on node n1, will try to kill it")
    )));
    assert!(events.contains(&event(
        "Normal",
        "SuccessfulDelete",
        &format!("Deleted pod: {name}")
    )));
}

#[tokio::test]
async fn a_succeeded_daemon_pod_is_reported() {
    let storage = setup(None, None).await;
    assert!(sync(&storage, daemonset(matching())).await);
    let name = finish_pod(&storage, Phase::Succeeded).await;
    sync(&storage, daemonset(matching())).await;
    assert!(events(&storage).await.contains(&event(
        "Normal",
        "SucceededDaemonPod",
        &format!("Found succeeded daemon pod default/{name} on node n1, will try to delete it")
    )));
}

#[tokio::test]
async fn a_failed_pod_create_records_a_warning() {
    let storage = setup(Some("/registry/pods/"), None).await;
    assert!(!sync(&storage, daemonset(matching())).await);
    let events = events(&storage).await;
    assert_eq!(events.len(), 1, "{events:?}");
    let (kind, reason, message) = &events[0];
    assert_eq!(
        (kind.as_str(), reason.as_str()),
        ("Warning", "FailedCreate")
    );
    assert!(message.starts_with("Error creating: "), "{message}");
    assert!(message.contains("API server down"), "{message}");
}

/// A `NamespaceTerminatingCause` rejection is neither an event
/// (controller_utils.go:594) nor a sync error (daemon_controller.go:1033-1038).
#[tokio::test]
async fn a_create_rejected_by_a_terminating_namespace_records_no_event() {
    let storage = setup(Some("/registry/pods/"), None).await;
    let storage = Arc::new(CreateFailingStorage {
        inner: Arc::into_inner(storage).unwrap().inner,
        failing: Some("/registry/pods/"),
        exists: false,
        failing_delete: None,
        forbidden: Some(
            "unable to create new content in namespace default because it is being terminated",
        ),
        silent_watch: None,
    });
    assert!(sync(&storage, daemonset(matching())).await);
    assert_eq!(events(&storage).await, []);
}

#[tokio::test]
async fn a_failed_pod_delete_records_a_warning() {
    let storage = setup(None, Some("/registry/pods/")).await;
    assert!(sync(&storage, daemonset(matching())).await);
    finish_pod(&storage, Phase::Failed).await;
    assert!(!sync(&storage, daemonset(matching())).await);
    let events = events(&storage).await;
    assert!(
        events
            .iter()
            .any(|(kind, reason, message)| kind == "Warning"
                && reason == "FailedDelete"
                && message.starts_with("Error deleting: ")),
        "{events:?}"
    );
}

#[tokio::test]
async fn a_daemonset_selecting_all_pods_is_reported_and_not_synced() {
    let storage = setup(None, None).await;
    assert!(sync(&storage, daemonset(json!({}))).await);
    assert_eq!(
        events(&storage).await,
        [event(
            "Warning",
            "SelectingAll",
            "This daemon set is selecting all pods. A non-empty selector is required."
        )]
    );
}

/// The kubelet's part of a graceful delete: remove the terminating pods.
async fn reap_terminating_pods(storage: &CreateFailingStorage) -> usize {
    let pods: Vec<Pod> = storage
        .list(&build_prefix("pods", Some("default")))
        .await
        .unwrap();
    let mut reaped = 0;
    for pod in pods {
        if pod.metadata.deletion_timestamp.is_some() {
            let key = build_key("pods", Some("default"), &pod.metadata.name);
            storage.delete(&key).await.unwrap();
            reaped += 1;
        }
    }
    reaped
}

/// `TestDaemonKillFailedPodsBackoff` (daemon_controller_test.go:1760-1830):
/// a failed pod is deleted once, the next failure on the same node waits out
/// the backoff, and the node gets no replacement while the failed pod is there.
#[tokio::test]
async fn killing_failed_daemon_pods_backs_off() {
    let storage = setup(None, None).await;
    let clock = FakeClock::default();
    let mut controller = DaemonSetController::new(storage.clone());
    controller.failed_pods_backoff = Backoff::with_clock(
        Arc::new(clock.clone()),
        Duration::from_millis(50),
        Duration::from_millis(500),
        0.0,
    );
    let key = build_key("daemonsets", Some("default"), "agent");
    storage.create(&key, &daemonset(matching())).await.unwrap();
    let sync = async || {
        let mut stored: DaemonSet = storage.get(&key).await.unwrap();
        controller.reconcile(&mut stored).await.unwrap();
    };
    let pods = async || -> Vec<Pod> {
        storage
            .list(&build_prefix("pods", Some("default")))
            .await
            .unwrap()
    };
    // The key `failedPodsBackoffKey` builds, once a status has been written.
    let backoff_key = async || {
        let set: DaemonSet = storage.get(&key).await.unwrap();
        let generation = set.status.and_then(|s| s.observed_generation);
        format!("u1/{}/n1", generation.unwrap_or(0))
    };

    sync().await;
    finish_pod(&storage, Phase::Failed).await;
    let failed_key = backoff_key().await;

    // The first failure is deleted at once, without a replacement in the
    // same sync (`shouldContinueRunning && exists`).
    sync().await;
    assert_eq!(reap_terminating_pods(&storage).await, 1);
    assert!(pods().await.is_empty());
    let initial = controller.failed_pods_backoff.get(&failed_key);
    assert_eq!(initial, Duration::from_millis(50));

    sync().await;
    finish_pod(&storage, Phase::Failed).await;

    // Limited by the backoff: the pod stays and the delay does not grow.
    sync().await;
    clock.step(initial - Duration::from_nanos(1));
    sync().await;
    assert_eq!(pods().await.len(), 1);
    assert_eq!(controller.failed_pods_backoff.get(&failed_key), initial);
    let failed_events = events(&storage)
        .await
        .into_iter()
        .filter(|(_, reason, _)| reason == "FailedDaemonPod")
        .count();
    assert_eq!(failed_events, 1);

    clock.step(Duration::from_nanos(1));
    sync().await;
    assert_eq!(reap_terminating_pods(&storage).await, 1);
    assert!(pods().await.is_empty());
    assert_eq!(controller.failed_pods_backoff.get(&failed_key), initial * 2);
}

/// `podsShouldBeOnNode` (daemon_controller.go:844-860): without surge a node
/// keeps only its oldest running pod, and `rollingUpdate` waits until that
/// deletion is observed (:919-927).
#[tokio::test]
async fn an_eligible_node_keeps_only_its_oldest_pod_without_surge() {
    let storage = setup(None, None).await;
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n2"}
    }))
    .unwrap();
    storage
        .inner
        .create(&build_key("nodes", None, "n2"), &node)
        .await
        .unwrap();
    let mut set = daemonset(matching());
    set.spec.update_strategy = serde_json::from_value(json!({
        "type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 2}
    }))
    .unwrap();
    assert!(sync(&storage, set).await);

    let pods: Vec<Pod> = storage
        .list(&build_prefix("pods", Some("default")))
        .await
        .unwrap();
    assert_eq!(pods.len(), 2);
    let outdate = |pod: &mut Pod| {
        let labels = pod.metadata.labels.get_or_insert_default();
        labels.insert("controller-revision-hash".to_string(), "old".to_string());
        labels.remove("pod-template-generation");
    };
    let mut available_old = String::new();
    let mut newer = String::new();
    for mut pod in pods {
        let name = pod.metadata.name.clone();
        if get_target_node_name(&pod).as_deref() == Ok("n2") {
            outdate(&mut pod);
            pod.status.get_or_insert_default().conditions =
                serde_json::from_value(json!([{"type": "Ready", "status": "True"}])).unwrap();
            storage
                .update(&build_key("pods", Some("default"), &name), &pod)
                .await
                .unwrap();
            available_old = name;
        } else {
            // n1 keeps its unready new pod and gets an older one too.
            newer = name;
            outdate(&mut pod);
            pod.metadata.creation_timestamp =
                serde_json::from_value(json!("2000-01-01T00:00:00Z")).unwrap();
            pod.metadata.name = "agent-old".to_string();
            pod.metadata.uid = "old-uid".to_string();
            pod.metadata.resource_version = None;
            storage
                .create(&build_key("pods", Some("default"), "agent-old"), &pod)
                .await
                .unwrap();
        }
    }

    let key = build_key("daemonsets", Some("default"), "agent");
    let mut set: DaemonSet = storage.get(&key).await.unwrap();
    DaemonSetController::new(storage.clone())
        .reconcile(&mut set)
        .await
        .unwrap();

    let terminating = async |name: &str| {
        let pod: Pod = storage
            .get(&build_key("pods", Some("default"), name))
            .await
            .unwrap();
        pod.metadata.deletion_timestamp.is_some()
    };
    assert!(terminating(&newer).await);
    assert!(!terminating("agent-old").await);
    assert!(!terminating(&available_old).await);
}

/// A rolling update of a two-node set with `minReadySeconds`: n1 runs an
/// up-to-date pod, n2 an outdated one, each `Ready` since the given time or not
/// at all. Returns whether the outdated pod was deleted.
async fn rollout_deletes_old_pod(new_ready: Option<&str>, old_ready: Option<&str>) -> bool {
    let storage = setup(None, None).await;
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n2"}
    }))
    .unwrap();
    storage
        .inner
        .create(&build_key("nodes", None, "n2"), &node)
        .await
        .unwrap();
    let mut set = daemonset(matching());
    set.spec.min_ready_seconds = Some(3600);
    assert!(sync(&storage, set).await);

    let pods: Vec<Pod> = storage
        .list(&build_prefix("pods", Some("default")))
        .await
        .unwrap();
    let mut old = String::new();
    for mut pod in pods {
        let name = pod.metadata.name.clone();
        let ready = if get_target_node_name(&pod).as_deref() == Ok("n2") {
            let labels = pod.metadata.labels.get_or_insert_default();
            labels.insert("controller-revision-hash".to_string(), "old".to_string());
            labels.remove("pod-template-generation");
            old = name.clone();
            old_ready
        } else {
            new_ready
        };
        if let Some(since) = ready {
            pod.status.get_or_insert_default().conditions = serde_json::from_value(json!([
                {"type": "Ready", "status": "True", "lastTransitionTime": since}
            ]))
            .unwrap();
        }
        storage
            .update(&build_key("pods", Some("default"), &name), &pod)
            .await
            .unwrap();
    }

    let key = build_key("daemonsets", Some("default"), "agent");
    let mut set: DaemonSet = storage.get(&key).await.unwrap();
    DaemonSetController::new(storage.clone())
        .reconcile(&mut set)
        .await
        .unwrap();
    let pod: Pod = storage
        .get(&build_key("pods", Some("default"), &old))
        .await
        .unwrap();
    pod.metadata.deletion_timestamp.is_some()
}

/// `IsPodAvailable` (update.go:88, :95): `Ready` for less than
/// `minReadySeconds` is not available, for new and old pods alike.
#[tokio::test]
async fn a_rolling_update_honours_min_ready_seconds() {
    let long_ago = "2000-01-01T00:00:00Z";
    let just_now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    // The new pod takes the budget until it has been ready long enough.
    assert!(!rollout_deletes_old_pod(Some(&just_now), Some(long_ago)).await);
    assert!(rollout_deletes_old_pod(Some(long_ago), Some(long_ago)).await);
    // An old pod not yet available is replaced whatever the budget.
    assert!(rollout_deletes_old_pod(None, Some(&just_now)).await);
    assert!(!rollout_deletes_old_pod(None, Some(long_ago)).await);
}
