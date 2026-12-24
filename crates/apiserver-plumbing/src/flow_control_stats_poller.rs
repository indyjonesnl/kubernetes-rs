//! The storage object-count observer: metrics, and the producer of API
//! Priority and Fairness' object-count tracker.
//!
//! Port of `registry/generic/registry/store.go` `Store.startObservingCount`
//! (release-1.35, :1663-1685): every `CountMetricPollPeriod`
//! (`--etcd-count-metric-poll-period`, default 1m, `server/options/etcd.go:87`,
//! jitter 1.2 = `resourceCountPollPeriodJitter`, store.go:263) it calls
//! `Storage.Stats` for the resource, records `UpdateStoreStats` and, on
//! success, `objectCountTracker.Set(resourceName, stats)`.

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kubernetes_rs_storage::metrics::{delete_store_stats, update_store_stats};
use kubernetes_rs_storage::Storage;

use crate::flow_control_object_count::ObjectCountTracker;
use crate::flow_control_work_estimator::Stats;

/// `schema.GroupResource.String()`, the tracker's key.
fn group_resource(group: &str, resource: &str) -> String {
    if group.is_empty() {
        resource.to_string()
    } else {
        format!("{resource}.{group}")
    }
}

/// The `(group, resource)` of every built-in store: upstream starts one
/// observer per installed `genericregistry.Store`. These are the served
/// resources with a storage behind them (`--runtime-config` applies), whose
/// storage type is the plural name.
fn builtin_resources() -> BTreeSet<(String, String)> {
    crate::storage_readiness_hook::storage_resources()
        .map(|k| (k.group, k.resource))
        .collect()
}

/// One poll of every observed resource (the body of the `JitterUntil`
/// closure, store.go:1669-1679). Returns the custom resources observed, or
/// `None` when the CRDs could not be listed.
pub async fn poll_once<S: Storage>(
    storage: &S,
    tracker: Option<&ObjectCountTracker>,
) -> Option<HashSet<(String, String)>> {
    for (group, resource) in &builtin_resources() {
        let prefix = kubernetes_rs_storage::build_prefix(resource, None);
        observe(storage, tracker, group, resource, &prefix).await;
    }
    let custom = registered_custom_resources(storage).await?;
    for (group, plural) in &custom {
        observe_custom(storage, tracker, group, plural).await;
    }
    Some(custom)
}

async fn observe_custom<S: Storage>(
    storage: &S,
    tracker: Option<&ObjectCountTracker>,
    group: &str,
    plural: &str,
) {
    // The storage type of `handlers/custom_resource.rs`.
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let prefix = kubernetes_rs_storage::build_prefix(&resource_type, None);
    observe(storage, tracker, group, plural, &prefix).await;
}

/// The `Stats` call, `UpdateStoreStats` and `Set`, store.go:1670-1678.
async fn observe<S: Storage>(
    storage: &S,
    tracker: Option<&ObjectCountTracker>,
    group: &str,
    resource: &str,
    prefix: &str,
) {
    let stats = storage.stats(prefix).await;
    let recorded = stats.as_ref().copied().unwrap_or_default();
    update_store_stats(
        group,
        resource,
        kubernetes_rs_storage::metrics::Stats {
            object_count: recorded.object_count,
            estimated_average_object_size_bytes: recorded.estimated_average_object_size_bytes,
        },
        stats.is_err(),
    );
    match stats {
        Ok(st) => {
            if let Some(tracker) = tracker {
                tracker.set(
                    &group_resource(group, resource),
                    Stats {
                        object_count: st.object_count,
                        estimated_average_object_size_bytes: st.estimated_average_object_size_bytes,
                    },
                );
            }
        }
        Err(e) => {
            tracing::debug!(resource, error = %e, "Failed to update storage count metric");
        }
    }
}

/// `(spec.group, spec.names.plural)` of every registered CRD. Upstream gives
/// each CRD version its own `genericregistry.Store`
/// (`apiextensions-apiserver/pkg/apiserver/customresource_handler.go:855`
/// `customresource.NewStorage`), and every Store starts its own observer
/// (`store.go:1638` `startObservingCount`), so custom
/// resources are counted exactly like built-ins. This server has no store
/// registry; the registered CRDs are read each poll, which also stops
/// observing a CRD once it is deleted (upstream's `destroy`).
async fn registered_custom_resources<S: Storage>(storage: &S) -> Option<HashSet<(String, String)>> {
    let prefix = kubernetes_rs_storage::build_prefix("customresourcedefinitions", None);
    let crds: Vec<serde_json::Value> = match storage.list(&prefix).await {
        Ok(v) => v,
        Err(e) => {
            tracing::debug!(error = %e, "Failed to list CRDs for the object count poller");
            return None;
        }
    };
    let custom = crds
        .iter()
        .filter_map(|crd| {
            let group = crd.pointer("/spec/group")?.as_str()?;
            let plural = crd.pointer("/spec/names/plural")?.as_str()?;
            Some((group.to_string(), plural.to_string()))
        })
        .collect();
    Some(custom)
}

/// `CountMetricPollPeriod` default (server/options/etcd.go:87).
pub const COUNT_METRIC_POLL_PERIOD: Duration = Duration::from_secs(60);

/// `resourceCountPollPeriodJitter` (store.go:263).
const RESOURCE_COUNT_POLL_PERIOD_JITTER: f64 = 1.2;

/// `wait.JitterUntil(f, period, 1.2, sliding=true, stopCh)` (store.go:1669):
/// runs `f` immediately, then after `period + rand*1.2*period`, until stopped.
/// A zero `period` disables the observer (`CountMetricPollPeriod > 0`,
/// store.go:1637).
pub async fn run<S: Storage>(
    storage: Arc<S>,
    tracker: Option<Arc<ObjectCountTracker>>,
    period: Duration,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    if period.is_zero() {
        return;
    }
    let stopped = async move {
        loop {
            if *stop.borrow() || stop.changed().await.is_err() {
                return;
            }
        }
    };
    let observed = Mutex::new(HashSet::<(String, String)>::new());
    kubernetes_rs_common::wait::jitter_until(
        || async {
            let Some(custom) = poll_once(storage.as_ref(), tracker.as_deref()).await else {
                // A store's observer does not depend on listing CRDs upstream:
                // keep polling the ones already known.
                let known = observed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                for (group, plural) in &known {
                    observe_custom(storage.as_ref(), tracker.as_deref(), group, plural).await;
                }
                return;
            };
            let mut observed = observed.lock().unwrap_or_else(PoisonError::into_inner);
            // `DeleteStoreStats` on the store's `destroy` (:1682).
            for (group, plural) in observed.difference(&custom) {
                delete_store_stats(group, plural);
            }
            *observed = custom;
        },
        period,
        RESOURCE_COUNT_POLL_PERIOD_JITTER,
        true,
        stopped,
    )
    .await
}
