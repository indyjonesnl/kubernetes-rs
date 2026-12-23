//! Tests for the kubelet-side allocation wiring (`allocation::wiring`): the
//! `HandlePodAdditions` / `HandlePodUpdates` / `HandlePodRemoves` hooks, the
//! `recordResizeOperations` change detector (kubelet.go:2850-2930) and the
//! pod cache's change record that feeds them.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::json;

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet::allocation::resize_status::{
    POD_RESIZE_IN_PROGRESS, POD_RESIZE_PENDING,
};
use kubernetes_rs_kubelet::allocation::wiring::{
    build_resize_lifecycle, record_resize_operations, ResizeLifecycle, ResizeWiring,
};
use kubernetes_rs_kubelet::podcertificate::wiring::PodCache;
use kubernetes_rs_kubelet::podcertificate::NoOpManager;

fn pod(uid: &str, rv: &str, cpu: &str, phase: &str) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": uid, "name": uid, "namespace": "ns", "resourceVersion": rv, "generation": 1},
        "spec": {"nodeName": "n1", "containers": [
            {"name": "c1", "image": "i", "resources": {"requests": {"cpu": cpu, "memory": "1Gi"}}}]},
        "status": {"phase": phase}
    }))
    .unwrap()
}

struct Fixture {
    lifecycle: ResizeLifecycle,
    cache: Arc<PodCache>,
    _dir: tempfile::TempDir,
}

fn fixture(synced: bool) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let cache = PodCache::new();
    let lifecycle = build_resize_lifecycle(ResizeWiring {
        event_recorder: None,
        root_dir: dir.path().to_path_buf(),
        node_allocatable: HashMap::from([
            ("cpu".to_string(), "8".to_string()),
            ("memory".to_string(), "32Gi".to_string()),
        ]),
        pod_cache: cache.clone(),
        storage: Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new()),
        pod_workers: Default::default(),
        pods_synced: Arc::new(std::sync::atomic::AtomicBool::new(synced)),
    })
    .unwrap();
    Fixture {
        lifecycle,
        cache,
        _dir: dir,
    }
}

fn container_cpu(p: &Pod) -> String {
    p.spec.as_ref().unwrap().containers[0]
        .resources
        .as_ref()
        .unwrap()
        .requests
        .as_ref()
        .unwrap()["cpu"]
        .clone()
}

// --- record_resize_operations --------------------------------------------------

#[test]
fn record_resize_operations_detects_container_cpu_change() {
    assert!(record_resize_operations(
        &pod("a", "1", "1", "Running"),
        &pod("a", "2", "2", "Running")
    ));
}

#[test]
fn record_resize_operations_ignores_unchanged_and_equal_quantities() {
    assert!(!record_resize_operations(
        &pod("a", "1", "1", "Running"),
        &pod("a", "2", "1000m", "Running")
    ));
}

#[test]
fn record_resize_operations_ignores_plain_init_container() {
    let build = |cpu: &str| -> Pod {
        serde_json::from_value(json!({
            "metadata": {"uid": "a", "name": "a"},
            "spec": {"containers": [{"name": "c", "image": "i"}],
                     "initContainers": [{"name": "i1", "image": "i",
                         "resources": {"requests": {"cpu": cpu}}}]}
        }))
        .unwrap()
    };
    assert!(!record_resize_operations(&build("1"), &build("2")));
}

#[test]
fn record_resize_operations_detects_pod_level_resources_change() {
    let build = |cpu: &str| -> Pod {
        serde_json::from_value(json!({
            "metadata": {"uid": "a", "name": "a"},
            "spec": {"containers": [{"name": "c", "image": "i"}],
                     "resources": {"requests": {"cpu": cpu}}}
        }))
        .unwrap()
    };
    assert!(record_resize_operations(&build("1"), &build("2")));
}

// --- PodCache change record ------------------------------------------------------

#[test]
fn pod_cache_records_add_update_remove() {
    let cache = PodCache::new();
    let m = NoOpManager;
    cache.handle_pod_update(pod("a", "1", "1", "Running"), &m);
    let d = cache.take_delta();
    assert_eq!(d.added.len(), 1);
    assert!(d.updated.is_empty() && d.removed.is_empty());

    // Same resourceVersion: no change.
    cache.handle_pod_update(pod("a", "1", "1", "Running"), &m);
    assert!(cache.take_delta().updated.is_empty());

    cache.handle_pod_update(pod("a", "2", "2", "Running"), &m);
    let d = cache.take_delta();
    assert_eq!(d.updated.len(), 1);
    assert_eq!(container_cpu(&d.updated[0].0), "1");
    assert_eq!(container_cpu(&d.updated[0].1), "2");

    cache.handle_pod_remove("a", &m);
    assert_eq!(cache.take_delta().removed.len(), 1);
    assert!(cache.take_delta().removed.is_empty(), "drained");
}

#[test]
fn pod_cache_delta_drops_pod_added_and_removed_in_one_window() {
    let cache = PodCache::new();
    let m = NoOpManager;
    cache.handle_pod_update(pod("a", "1", "1", "Running"), &m);
    cache.handle_pod_update(pod("a", "2", "2", "Running"), &m);
    cache.handle_pod_remove("a", &m);
    let d = cache.take_delta();
    assert!(d.added.is_empty() && d.updated.is_empty());
    assert_eq!(d.removed.len(), 1);
}

#[test]
fn pod_cache_reconcile_feeds_the_same_record() {
    let cache = PodCache::new();
    let m = NoOpManager;
    cache.reconcile(&[pod("a", "1", "1", "Running")], &m);
    assert_eq!(cache.take_delta().added.len(), 1);
    cache.reconcile(&[], &m);
    assert_eq!(cache.take_delta().removed.len(), 1);
}

// --- ResizeLifecycle ----------------------------------------------------------------

/// A restarted kubelet finds a running pod with no checkpoint: admitted as-is,
/// nothing to resize.
#[tokio::test]
async fn added_running_pod_without_checkpoint_is_allocated_as_is() {
    let f = fixture(true);
    let p = pod("a", "1", "1", "Running");
    f.cache.handle_pod_update(p, &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert!(f.lifecycle.manager.has_allocation("a"));
    assert!(!f.lifecycle.manager.has_pending_resizes());
}

/// `HandlePodAdditions`: a pod whose checkpointed allocation differs from its
/// spec is queued and the retry accepts the resize.
#[tokio::test]
async fn added_pod_with_stale_allocation_is_resized_on_startup() {
    let f = fixture(true);
    f.lifecycle
        .manager
        .set_allocated_resources(&pod("a", "1", "1", "Running"))
        .unwrap();
    f.cache
        .handle_pod_update(pod("a", "2", "2", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;

    let allocated = f
        .lifecycle
        .manager
        .update_pod_from_allocation(&pod("a", "2", "2", "Running"));
    assert!(!allocated.1, "allocation now equals the spec");
    assert!(!f.lifecycle.manager.has_pending_resizes());
    let conds = f.lifecycle.conditions.get_pod_resize_conditions("a");
    assert!(conds
        .iter()
        .any(|c| c.condition_type == POD_RESIZE_IN_PROGRESS));
}

/// Before the first full pod list the retry is skipped; the pod stays queued.
#[tokio::test]
async fn retry_waits_for_sources_ready() {
    let f = fixture(false);
    f.lifecycle
        .manager
        .set_allocated_resources(&pod("a", "1", "1", "Running"))
        .unwrap();
    f.cache
        .handle_pod_update(pod("a", "2", "2", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert!(f.lifecycle.manager.has_pending_resizes());
}

/// `HandlePodAdditions` skips `UpdatePodFromAllocation` for a pod already in a
/// terminal phase (kubelet.go:2742): a stale checkpoint is not queued.
#[tokio::test]
async fn added_terminal_pod_with_stale_allocation_is_not_queued() {
    for phase in ["Succeeded", "Failed"] {
        let f = fixture(false);
        f.lifecycle
            .manager
            .set_allocated_resources(&pod("a", "1", "1", "Running"))
            .unwrap();
        f.cache
            .handle_pod_update(pod("a", "2", "2", phase), &NoOpManager);
        f.lifecycle.handle_delta(&f.cache.take_delta()).await;
        assert!(
            !f.lifecycle.manager.has_pending_resizes(),
            "{phase} pod must not be queued for a resize"
        );
    }
}

/// `HandlePodUpdates`: a spec update that asks for more than the node has is
/// deferred/infeasible and reported through the pending condition.
#[tokio::test]
async fn updated_pod_over_node_capacity_gets_pending_condition() {
    let f = fixture(true);
    let old = pod("a", "1", "1", "Running");
    f.cache.handle_pod_update(old.clone(), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;

    f.cache
        .handle_pod_update(pod("a", "2", "64", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;

    let conds = f.lifecycle.conditions.get_pod_resize_conditions("a");
    assert!(conds.iter().any(|c| c.condition_type == POD_RESIZE_PENDING));
    // Allocation is unchanged.
    assert!(
        f.lifecycle
            .manager
            .update_pod_from_allocation(&pod("a", "2", "64", "Running"))
            .1
    );
}

/// A reverted pending resize clears the pending condition.
#[tokio::test]
async fn reverted_pending_resize_clears_pending_condition() {
    let f = fixture(true);
    f.cache
        .handle_pod_update(pod("a", "1", "1", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    f.cache
        .handle_pod_update(pod("a", "2", "64", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert!(!f
        .lifecycle
        .conditions
        .get_pod_resize_conditions("a")
        .is_empty());

    f.cache
        .handle_pod_update(pod("a", "3", "1", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert!(f
        .lifecycle
        .conditions
        .get_pod_resize_conditions("a")
        .iter()
        .all(|c| c.condition_type != POD_RESIZE_PENDING));
}

/// `HandlePodRemoves`: the allocation goes with the pod.
#[tokio::test]
async fn removed_pod_drops_its_allocation() {
    let f = fixture(true);
    f.cache
        .handle_pod_update(pod("a", "1", "1", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert!(f.lifecycle.manager.has_allocation("a"));
    f.cache.handle_pod_remove("a", &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert!(!f.lifecycle.manager.has_allocation("a"));
}

/// Terminal pods publish no resize conditions and clear the cached ones
/// (`determinePodResizeStatus`).
#[tokio::test]
async fn terminal_pod_clears_resize_conditions_for_status() {
    let f = fixture(true);
    f.cache
        .handle_pod_update(pod("a", "1", "1", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    f.cache
        .handle_pod_update(pod("a", "2", "64", "Running"), &NoOpManager);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert_eq!(
        f.lifecycle.resize_conditions_for_status("a", false).len(),
        1
    );
    assert!(f
        .lifecycle
        .resize_conditions_for_status("a", true)
        .is_empty());
    assert!(f
        .lifecycle
        .conditions
        .get_pod_resize_conditions("a")
        .is_empty());
}

// --- resize metrics (metrics.go:1131-1200) ----------------------------------------

/// `recordContainerResizeOperations` (kubelet.go:2883-2925): one count per
/// changed requirement, labelled with what happened to it.
#[test]
fn record_resize_operations_counts_each_requested_change() {
    use kubernetes_rs_kubelet::allocation::resize_metrics::CONTAINER_REQUESTED_RESIZES;
    let build = |requests: serde_json::Value, limits: serde_json::Value| -> Pod {
        serde_json::from_value(json!({
            "metadata": {"uid": "a", "name": "a"},
            "spec": {"containers": [{"name": "c", "image": "i",
                "resources": {"requests": requests, "limits": limits}}]}
        }))
        .unwrap()
    };
    record_resize_operations(
        &build(json!({"cpu": "1", "memory": "1Gi"}), json!({"cpu": "2"})),
        &build(json!({"cpu": "2"}), json!({"cpu": "1", "memory": "1Gi"})),
    );
    let count = |resource: &str, requirement: &str, operation: &str| {
        CONTAINER_REQUESTED_RESIZES
            .with_label_values(&[resource, requirement, operation])
            .get()
    };
    assert_eq!(count("cpu", "requests", "increase"), 1);
    assert_eq!(count("cpu", "limits", "decrease"), 1);
    assert_eq!(count("memory", "requests", "remove"), 1);
    assert_eq!(count("memory", "limits", "add"), 1);
}

/// An infeasible resize is counted and shows in the pending gauge until the
/// pod leaves; an accepted one shows as in progress (status_manager.go:
/// 1349-1373, allocation_manager.go:724).
#[tokio::test]
async fn resize_decisions_are_reported_as_metrics() {
    use kubernetes_rs_kubelet::allocation::resize_metrics::{
        POD_INFEASIBLE_RESIZES, POD_IN_PROGRESS_RESIZES, POD_PENDING_RESIZES,
    };
    let f = fixture(true);
    let m = NoOpManager;
    f.cache.handle_pod_update(pod("a", "1", "1", "Running"), &m);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    f.cache
        .handle_pod_update(pod("a", "2", "64", "Running"), &m);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;

    let pending = || POD_PENDING_RESIZES.with_label_values(&["infeasible"]).get();
    assert_eq!(
        POD_INFEASIBLE_RESIZES
            .with_label_values(&["insufficient_node_allocatable"])
            .get(),
        1
    );
    assert_eq!(pending(), 1);
    assert_eq!(POD_IN_PROGRESS_RESIZES.get(), 0);

    f.cache.handle_pod_update(pod("a", "3", "2", "Running"), &m);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert_eq!(pending(), 0);
    assert_eq!(POD_IN_PROGRESS_RESIZES.get(), 1);

    f.cache.handle_pod_remove("a", &m);
    f.lifecycle.handle_delta(&f.cache.take_delta()).await;
    assert_eq!(POD_IN_PROGRESS_RESIZES.get(), 0);
    assert!(
        !f.lifecycle.conditions.delete_pod_resize_conditions("a"),
        "the removed pod is still tracked"
    );
}
