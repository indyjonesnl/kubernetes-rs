//! Kubelet-side wiring of the pod certificate manager.
//!
//! Ports the parts of `pkg/kubelet/kubelet.go` that surround
//! `podcertificate.IssuingManager`:
//!
//! * construction (`kubelet.go:955-972`): an `IssuingManager` when the
//!   `PodCertificateRequest` gate is on, else a `NoOpManager`;
//! * the `HandlePodAdditions` / `HandlePodRemoves` hooks
//!   (`kubelet.go:2729`, `:2948`) that feed `TrackPod` / `ForgetPod`;
//! * the pod manager the issuing manager reads (`podManager`);
//! * the metrics collector (`metrics/collectors/podcertificate_metrics.go`).

use super::{IssuingManager, Manager, NoOpManager, PodManager, RealClock};
use crate::events::SharedEventRecorder;
use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_storage::Storage;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::Instant;
use tracing::info;

/// `v1.MirrorPodAnnotationKey`.
const MIRROR_POD_ANNOTATION: &str = "kubernetes.io/config.mirror";

/// `kubelet.podManager` (`pkg/kubelet/pod/pod_manager.go` `basicManager`): a
/// `podByUID` map of pod *pointers* (`Arc<Pod>` here), as far as the pod
/// certificate manager and the volume populator read it. kubernetes-rs has no
/// event-driven config source for the whole pod set, so the sync loop's list
/// ([`PodCache::reconcile`]) and the pod watch ([`PodCache::update_pod`]) turn
/// into the `HandlePodAdditions` / `HandlePodUpdates` / `HandlePodRemoves` calls
/// upstream receives as config-source updates.
#[derive(Default)]
pub struct PodCache {
    pods: RwLock<PodMaps>,
    /// Changes since the last [`PodCache::take_delta`], from every feed
    /// (the sync loop's list and the pod watch).
    changes: std::sync::Mutex<PodDelta>,
}

/// The indexes of `basicManager` (`pod_manager.go`), under one lock.
#[derive(Default)]
struct PodMaps {
    /// `podByUID`.
    by_uid: HashMap<String, Arc<Pod>>,
    /// `podByFullName`, holding the UID: the pod last stored under a name.
    uid_by_full_name: HashMap<String, String>,
    /// When a pod was added (`ConfigFirstSeenAnnotationKey`), until its first
    /// sync takes it.
    first_seen: HashMap<String, Instant>,
}

impl PodMaps {
    /// The last step of `updatePodsInternal` for a non-mirror pod.
    fn insert(&mut self, pod: Arc<Pod>) {
        let uid = pod.metadata.uid.clone();
        self.uid_by_full_name.insert(
            full_name(
                pod.metadata.namespace.as_deref().unwrap_or("default"),
                &pod.metadata.name,
            ),
            uid.clone(),
        );
        if !self.by_uid.contains_key(&uid) {
            self.first_seen.insert(uid.clone(), Instant::now());
        }
        let added = ephemeral_count(&pod);
        let old = self.by_uid.insert(uid, pod);
        update_metrics(old.as_deref().map_or(0, ephemeral_count), added);
    }

    /// `RemovePod`. Upstream deletes the name entry whatever it points to,
    /// which is safe because its config source sends REMOVE before ADD
    /// (config/config.go:174-178). The watch and the list here give no such
    /// order, so a replacement's entry is kept.
    fn remove(&mut self, uid: &str) {
        let Some(pod) = self.by_uid.remove(uid) else {
            return;
        };
        update_metrics(ephemeral_count(&pod), 0);
        self.first_seen.remove(uid);
        let name = full_name(
            pod.metadata.namespace.as_deref().unwrap_or("default"),
            &pod.metadata.name,
        );
        if self.uid_by_full_name.get(&name).is_some_and(|u| u == uid) {
            self.uid_by_full_name.remove(&name);
        }
    }
}

fn ephemeral_count(pod: &Pod) -> i64 {
    pod.spec
        .as_ref()
        .and_then(|s| s.ephemeral_containers.as_ref())
        .map_or(0, |c| c.len() as i64)
}

/// `updateMetrics` (`pod_manager.go:157-169`).
fn update_metrics(old: i64, new: i64) {
    if old != new {
        crate::server_metrics::MANAGED_EPHEMERAL_CONTAINERS.add(new - old);
    }
}

/// `BuildPodFullName` (`pkg/kubelet/container/helpers.go`).
fn full_name(namespace: &str, name: &str) -> String {
    format!("{name}_{namespace}")
}

/// The config-source events (`HandlePodAdditions` / `HandlePodUpdates` /
/// `HandlePodRemoves`) upstream's kubelet receives, recovered from what the
/// cache saw change.
#[derive(Default)]
pub struct PodDelta {
    /// Pods the cache had not seen.
    pub added: Vec<Arc<Pod>>,
    /// `(old, new)` for pods whose held version changed.
    pub updated: Vec<(Arc<Pod>, Arc<Pod>)>,
    /// Pods that left the node.
    pub removed: Vec<Arc<Pod>>,
}

impl PodCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// `basicManager.UpdatePod` (`pod_manager.go`): store the pod under its UID
    /// and full name.
    /// Returns whether the UID was already known, and the pointer now held.
    ///
    /// An update carrying the resourceVersion already held is dropped: the
    /// stored pointer stays, so the unchanged pod is neither re-allocated nor
    /// re-cloned on every sync pass (upstream stores the pointer the config
    /// source delivered, and only receives one when the object changed).
    fn upsert(&self, pod: Pod) -> (bool, Arc<Pod>) {
        let mut pods = self.pods.write().unwrap();
        match pods.by_uid.get(&pod.metadata.uid) {
            Some(held) if held_is_current(held, &pod) => (true, Arc::clone(held)),
            held => {
                let was_known = held.is_some();
                let new = Arc::new(pod);
                pods.insert(Arc::clone(&new));
                (was_known, new)
            }
        }
    }

    /// When the pod was first seen, for its first sync alone
    /// (`updateType == SyncPodCreate`, `kubelet.go:1975`).
    pub fn take_first_seen(&self, uid: &str) -> Option<Instant> {
        self.pods.write().unwrap().first_seen.remove(uid)
    }

    /// `basicManager.GetPodByName` (`pod_manager.go:254-264`), limited to
    /// `node_name`: the pod last stored under `namespace/name`, not an older
    /// UID still awaiting its removal. Nothing is cloned.
    pub fn find_node_pod_by_name(
        &self,
        namespace: &str,
        name: &str,
        node_name: &str,
    ) -> Option<Arc<Pod>> {
        let pods = self.pods.read().unwrap();
        let uid = pods.uid_by_full_name.get(&full_name(namespace, name))?;
        pods.by_uid
            .get(uid)
            .filter(|p| p.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(node_name))
            .cloned()
    }

    /// `HandlePodAdditions` / `HandlePodUpdates` for one pod
    /// (`kubelet.go:2724-2729`): `UpdatePod`, then `TrackPod` when the pod is
    /// new to the manager -- tracking after the add is what lets
    /// `queueAllProjectionsForPod` find the pod by UID.
    ///
    /// A mirror pod is not held: `updatePodsInternal` puts it in
    /// `mirrorPodByUID`, not among the pods (`pod_manager.go:174-196`).
    pub fn handle_pod_update(&self, pod: Pod, manager: &dyn Manager) {
        let mirror = pod
            .metadata
            .annotations
            .as_ref()
            .is_some_and(|a| a.contains_key(MIRROR_POD_ANNOTATION));
        if pod.metadata.uid.is_empty() || mirror {
            return;
        }
        let old = self
            .pods
            .read()
            .unwrap()
            .by_uid
            .get(&pod.metadata.uid)
            .cloned();
        let (was_known, held) = self.upsert(pod);
        if !was_known {
            manager.track_pod(&held);
        }
        let mut changes = self.changes.lock().unwrap();
        match old {
            None => changes.added.push(held),
            Some(old) if !Arc::ptr_eq(&old, &held) => changes.updated.push((old, held)),
            Some(_) => {}
        }
    }

    /// Everything that changed since the last call, in the order a kubelet
    /// handles it. A pod added and removed in the same window is dropped from
    /// the additions and updates, so a consumer never sees it after its
    /// removal.
    pub fn take_delta(&self) -> PodDelta {
        let mut delta = std::mem::take(&mut *self.changes.lock().unwrap());
        let gone: HashSet<String> = delta
            .removed
            .iter()
            .map(|p| p.metadata.uid.clone())
            .collect();
        delta.added.retain(|p| !gone.contains(&p.metadata.uid));
        delta
            .updated
            .retain(|(_, p)| !gone.contains(&p.metadata.uid));
        delta
    }

    /// Every cached pod, cloned out of the cache.
    pub fn get_pods_snapshot(&self) -> Vec<Pod> {
        self.pods
            .read()
            .unwrap()
            .by_uid
            .values()
            .map(|p| (**p).clone())
            .collect()
    }

    /// `HandlePodRemoves` for one pod (`kubelet.go:2948-2949`): `ForgetPod`
    /// then `podManager.RemovePod`.
    pub fn handle_pod_remove(&self, uid: &str, manager: &dyn Manager) {
        let held = self.pods.read().unwrap().by_uid.get(uid).cloned();
        if let Some(pod) = held {
            manager.forget_pod(&pod);
            self.pods.write().unwrap().remove(uid);
            self.changes.lock().unwrap().removed.push(pod);
        }
    }

    /// Diff `pods` against the cache.
    ///
    /// * Added: `podManager.AddPod(pod)` then `podCertificateManager.TrackPod`
    ///   (`HandlePodAdditions`, `kubelet.go:2724-2729`) -- tracking after the
    ///   add is what lets `queueAllProjectionsForPod` find the pod by UID.
    /// * Removed: `ForgetPod` then `podManager.RemovePod`
    ///   (`HandlePodRemoves`, `kubelet.go:2948-2949`).
    /// * Already present: the cached pod is refreshed (`UpdatePod`), without
    ///   a second `TrackPod`.
    pub fn reconcile(&self, pods: &[Pod], manager: &dyn Manager) {
        let current: HashSet<&str> = pods.iter().map(|p| p.metadata.uid.as_str()).collect();
        let removed: Vec<Arc<Pod>> = self
            .pods
            .read()
            .unwrap()
            .by_uid
            .values()
            .filter(|p| !current.contains(p.metadata.uid.as_str()))
            .cloned()
            .collect();
        for pod in &removed {
            manager.forget_pod(pod);
            self.pods.write().unwrap().remove(&pod.metadata.uid);
        }
        self.changes.lock().unwrap().removed.extend(removed);
        for pod in pods {
            if pod.metadata.uid.is_empty() {
                continue;
            }
            // Fast path: an unchanged pod is not cloned at all.
            let unchanged = self
                .pods
                .read()
                .unwrap()
                .by_uid
                .get(&pod.metadata.uid)
                .is_some_and(|held| held_is_current(held, pod));
            if unchanged {
                continue;
            }
            self.handle_pod_update(pod.clone(), manager);
        }
    }
}

/// `held` is the same version as `new`, or a newer one. The sync loop's list
/// and the pod watch both feed the cache, so a list taken just before a watch
/// event must not roll the pod back. resourceVersions are opaque, but the
/// storage backends here issue integers, which is all this orders.
fn held_is_current(held: &Pod, new: &Pod) -> bool {
    match (
        &held.metadata.resource_version,
        &new.metadata.resource_version,
    ) {
        (Some(h), Some(n)) => {
            h == n || matches!((h.parse::<u64>(), n.parse::<u64>()), (Ok(h), Ok(n)) if n < h)
        }
        _ => false,
    }
}

impl PodManager for PodCache {
    fn get_pod_by_uid(&self, uid: &str) -> Option<Arc<Pod>> {
        self.pods.read().unwrap().by_uid.get(uid).cloned()
    }
    fn get_pods(&self) -> Vec<Arc<Pod>> {
        self.pods.read().unwrap().by_uid.values().cloned().collect()
    }
}

const POD_CERTIFICATE_STATES: &str = "kubelet_podcertificate_states";
const POD_CERTIFICATE_STATES_HELP: &str = "Gauge vector reporting the number of pod certificate projected volume sources, faceted by signer_name and state.";

/// `podCertificateCollector` (`podcertificate_metrics.go:30-62`):
/// `kubelet_podcertificate_states{signer_name,state}`.
pub struct PodCertificateCollector {
    manager: Arc<dyn Manager>,
    desc: Desc,
}

impl PodCertificateCollector {
    /// `PodCertificateCollectorFor`.
    pub fn new(manager: Arc<dyn Manager>) -> Self {
        let desc = Desc::new(
            POD_CERTIFICATE_STATES.to_string(),
            POD_CERTIFICATE_STATES_HELP.to_string(),
            vec!["signer_name".to_string(), "state".to_string()],
            Default::default(),
        )
        .expect("static metric description is valid");
        Self { manager, desc }
    }
}

impl Collector for PodCertificateCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    /// `CollectWithStability`: one gauge per (signer, state) in the report.
    fn collect(&self) -> Vec<MetricFamily> {
        let report = self.manager.metric_report();
        if report.pod_certificate_states.is_empty() {
            return Vec::new();
        }
        let mut family = MetricFamily::default();
        family.set_name(POD_CERTIFICATE_STATES.to_string());
        family.set_help(POD_CERTIFICATE_STATES_HELP.to_string());
        family.set_field_type(MetricType::GAUGE);
        let metrics = report
            .pod_certificate_states
            .iter()
            .map(|(k, count)| {
                let mut metric = Metric::default();
                metric.set_label(
                    [("signer_name", &k.signer_name), ("state", &k.state)]
                        .into_iter()
                        .map(|(n, v)| {
                            let mut lp = LabelPair::default();
                            lp.set_name(n.to_string());
                            lp.set_value(v.clone());
                            lp
                        })
                        .collect::<Vec<_>>(),
                );
                let mut gauge = Gauge::default();
                gauge.set_value(*count as f64);
                metric.set_gauge(gauge);
                metric
            })
            .collect();
        family.set_metric(metrics);
        vec![family]
    }
}

/// `kubelet.go:955-972`: an `IssuingManager` when a client exists and the
/// `PodCertificateRequest` gate is on (the caller then spawns `run`), else a
/// `NoOpManager`. kubernetes-rs' kubelet always has a storage client, so only
/// the gate decides.
#[allow(clippy::type_complexity)]
pub fn new_pod_certificate_manager<S: Storage + ?Sized + 'static>(
    storage: Arc<S>,
    pods: Arc<dyn PodManager>,
    recorder: Arc<SharedEventRecorder<S>>,
    node_name: &str,
) -> (Arc<dyn Manager>, Option<Arc<IssuingManager<S>>>) {
    if feature_gates::enabled(Feature::PodCertificateRequest) {
        let issuing = IssuingManager::new_with_shared_recorder(
            storage.clone(),
            pods,
            Some(recorder),
            node_name,
            Arc::new(RealClock),
        );
        (issuing.clone() as Arc<dyn Manager>, Some(issuing))
    } else {
        info!(
            "Not starting PodCertificateRequest manager because the PodCertificateRequest feature gate is disabled"
        );
        (Arc::new(NoOpManager), None)
    }
}
