//! The scheduler's data plane: every read/write the scheduling loop performs,
//! behind one [`DataPlane`] enum so the SAME scheduling logic
//! (`scheduler.rs` + `advanced.rs`) runs against either storage directly
//! (all-in-one binary) or the api-server over HTTP (in-cluster static pod).
//!
//! ## Why a seam, not two schedulers
//!
//! `scheduler.rs` had 22 `self.storage.<op>` sites. Duplicating the
//! ~2000-line scheduling algorithm for an API client would be a maintenance
//! hazard, so instead every site dispatches through this thin layer. The
//! classification of the original 22 sites → the method that now serves them is
//! the review artifact in `tests/api_mode_test.rs` ("no raw storage call
//! survives in API mode").
//!
//! ## Storage mode (default; all-in-one)
//!
//! [`DataPlane::Storage`] wraps `Arc<S: Storage>` and is byte-for-byte the old
//! behavior: full-object `update` writes (binding sets `spec.nodeName` in the
//! same write that sets the `PodScheduled` condition), `watch` over
//! `/registry/pods`, etc. The all-in-one binary depends on this.
//!
//! ## API mode (in-cluster static pod)
//!
//! [`DataPlane::Api`] bundles an [`ApiClient`], two [`Reflector`]s (pods +
//! nodes informers) and a [`ClientEventRecorder`]:
//! - reads come from the reflector stores (no per-cycle list round-trip);
//! - the pod "watch" the scheduler subscribes to is the pods reflector's
//!   `subscribe()` broadcast channel;
//! - `bind` POSTs to the binding subresource
//!   (`/api/v1/namespaces/{ns}/pods/{name}/binding`) — `spec.nodeName` is
//!   immutable via a plain PUT, so binding MUST go through the subresource;
//! - other pod mutations (priority backstop, `nominatedNodeName`, the
//!   `Unschedulable` condition, preemption eviction) PUT the whole pod with a
//!   re-GET-on-409 retry, mirroring the storage path's conflict handling;
//! - events POST through the `tools/events` [`EventBroadcaster`].

use std::sync::Arc;

use kubernetes_rs_client::api_status::{is_already_exists, is_conflict, is_not_found};
use kubernetes_rs_client::events::ApiEventSink;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_client::reflector::Reflector;
use kubernetes_rs_common::events_broadcaster::{make_event, EventBroadcaster};
use kubernetes_rs_common::resources::{
    CSIDriver, CSINode, CSIStorageCapacity, EventType, Node, ObjectReference, PersistentVolume,
    PersistentVolumeClaim, Pod, PodDisruptionBudget, PriorityClass, StorageClass, VolumeAttachment,
};
use kubernetes_rs_common::signal::ShutdownContext;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_storage::{build_key, Storage};
use serde_json::json;

use crate::node_volume_limits::NodeVolumeLimitsSnapshot;
use crate::volume_binding::VolumeSnapshot;

/// Build the `Binding` body the api-server's `create_binding` handler accepts.
/// The handler only requires `target.name`; the rest mirrors what `kubectl`
/// and client-go send so the wire object is a valid `v1.Binding`.
pub fn binding_body(pod_name: &str, node_name: &str) -> serde_json::Value {
    json!({
        "apiVersion": "v1",
        "kind": "Binding",
        "metadata": { "name": pod_name },
        "target": {
            "apiVersion": "v1",
            "kind": "Node",
            "name": node_name,
        },
    })
}

/// Read-side key function for the pods reflector store: `pods/{ns}/{name}`,
/// matching the work-queue key shape the scheduler already uses.
/// The `DisruptionTarget` condition the scheduler stamps on a preemption
/// victim. Ported from `PreemptPod` (pkg/scheduler/framework/preemption/
/// preemption.go:186-192): status True, reason `PreemptionByScheduler`,
/// message `"<schedulerName>: preempting to accommodate a higher priority pod"`.
pub fn preemption_disruption_condition(
    scheduler_name: &str,
) -> kubernetes_rs_common::resources::PodCondition {
    kubernetes_rs_common::resources::PodCondition {
        condition_type: "DisruptionTarget".to_string(),
        status: "True".to_string(),
        last_probe_time: None,
        last_transition_time: Some(chrono::Utc::now()),
        reason: Some("PreemptionByScheduler".to_string()),
        message: Some(format!(
            "{scheduler_name}: preempting to accommodate a higher priority pod"
        )),
        observed_generation: None,
    }
}

/// Strategic-merge `pods/status` patch carrying only the condition delta
/// (conditions merge by `type`), as `util.PatchPodStatus` sends
/// (pkg/scheduler/util/utils.go:105-134).
pub fn disruption_target_status_patch(
    condition: &kubernetes_rs_common::resources::PodCondition,
) -> serde_json::Value {
    json!({ "status": { "conditions": [condition] } })
}

fn pod_store_key(p: &Pod) -> String {
    format!(
        "{}/{}",
        p.metadata.namespace.as_deref().unwrap_or("default"),
        p.metadata.name
    )
}

fn node_store_key(n: &Node) -> String {
    n.metadata.name.clone()
}

fn pvc_store_key(p: &PersistentVolumeClaim) -> String {
    format!(
        "{}/{}",
        p.metadata.namespace.as_deref().unwrap_or("default"),
        p.metadata.name
    )
}

/// Key for the namespaced CSIStorageCapacity informer (`MetaNamespaceKeyFunc`).
fn capacity_store_key(c: &CSIStorageCapacity) -> String {
    format!(
        "{}/{}",
        c.metadata.namespace.as_deref().unwrap_or("default"),
        c.metadata.name
    )
}

/// Key for the cluster-scoped kinds the NodeVolumeLimits listers read.
fn cluster_store_key<T: HasMeta>(o: &T) -> String {
    o.meta_name().to_string()
}

/// Name accessor over the cluster-scoped kinds behind [`cluster_store_key`].
trait HasMeta {
    fn meta_name(&self) -> &str;
}

macro_rules! has_meta {
    ($($t:ty),*) => {$(
        impl HasMeta for $t {
            fn meta_name(&self) -> &str {
                &self.metadata.name
            }
        }
    )*};
}
has_meta!(
    PersistentVolume,
    StorageClass,
    CSIDriver,
    CSINode,
    VolumeAttachment
);

/// [`ListWatch`](kubernetes_rs_client::reflector::ListWatch) over a
/// [`Storage`] prefix: the storage-mode counterpart of `ApiListWatch`, so the
/// scheduler's volume informers are the same `Reflector` in both modes.
///
/// Follows the ordering of `resource_events::run_storage_feed`: "watch first,
/// then list: events between the two are replayed from the stream" (applying
/// an event twice is idempotent in the store). The watch opened by `list` is
/// handed to the next `watch` call; a watch that ends (storage watches never
/// end gracefully) fails the next `watch` so the reflector re-lists, which is
/// client-go's `ListAndWatch` restart.
pub struct StorageListWatch<S: Storage + Send + Sync + 'static> {
    storage: Arc<S>,
    prefix: String,
    pending: std::sync::Mutex<Option<kubernetes_rs_storage::WatchStream>>,
    /// The informer's field selector, applied to the object's JSON (e.g. the
    /// pod informer's `status.phase!=Succeeded,status.phase!=Failed`).
    filter: Option<fn(&serde_json::Value) -> bool>,
    /// `namespace/name` of the objects the filter let through: a filtered
    /// watch reports an object that stops matching as DELETED and never
    /// reports one that never matched.
    members: std::sync::Mutex<std::collections::HashSet<String>>,
}

impl<S: Storage + Send + Sync + 'static> StorageListWatch<S> {
    pub fn new(storage: Arc<S>, prefix: String) -> Self {
        Self {
            storage,
            prefix,
            pending: std::sync::Mutex::new(None),
            filter: None,
            members: std::sync::Mutex::new(Default::default()),
        }
    }

    /// Serve only the objects `filter` accepts, as a field-selector list+watch.
    pub fn with_filter(mut self, filter: fn(&serde_json::Value) -> bool) -> Self {
        self.filter = Some(filter);
        self
    }
}

/// `newPodInformer`'s field selector (scheduler.go:651-656):
/// `status.phase!=Succeeded,status.phase!=Failed`.
pub(crate) fn non_terminal_pod_json(pod: &serde_json::Value) -> bool {
    !matches!(
        pod.pointer("/status/phase").and_then(|p| p.as_str()),
        Some("Succeeded") | Some("Failed")
    )
}

fn member_key(v: &serde_json::Value) -> String {
    let s = |p: &str| v.pointer(p).and_then(|x| x.as_str()).unwrap_or("");
    format!("{}/{}", s("/metadata/namespace"), s("/metadata/name"))
}

#[async_trait::async_trait]
impl<S, T> kubernetes_rs_client::reflector::ListWatch<T> for StorageListWatch<S>
where
    S: Storage + Send + Sync + 'static,
    T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
{
    async fn list(&self) -> anyhow::Result<(Vec<T>, String)> {
        let watch = self
            .storage
            .watch(&self.prefix)
            .await
            .map_err(|e| anyhow::anyhow!("watch {} failed: {e}", self.prefix))?;
        let mut items = self
            .storage
            .list::<T>(&self.prefix)
            .await
            .map_err(|e| anyhow::anyhow!("list {} failed: {e}", self.prefix))?;
        if let Some(filter) = self.filter {
            let mut members = self.members.lock().unwrap_or_else(|e| e.into_inner());
            members.clear();
            items.retain(|item| match serde_json::to_value(item) {
                Ok(v) if filter(&v) => {
                    members.insert(member_key(&v));
                    true
                }
                _ => false,
            });
        }
        *self.pending.lock().unwrap_or_else(|e| e.into_inner()) = Some(watch);
        Ok((items, "0".to_string()))
    }

    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<futures::stream::BoxStream<'a, kubernetes_rs_client::reflector::WatchItem<T>>>
    {
        use futures::StreamExt;
        use kubernetes_rs_client::watch::WatchEvent as Ev;
        use kubernetes_rs_storage::WatchEvent as StoreEv;
        let stream = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| anyhow::anyhow!("watch {} closed; re-listing", self.prefix))?;
        Ok(stream
            .filter_map(move |item| async move {
                let r = (|| -> anyhow::Result<Option<(Ev<T>, Option<String>)>> {
                    let ev = item.map_err(|e| anyhow::anyhow!("{e}"))?;
                    let (raw, deleted, added): (String, bool, bool) = match ev {
                        StoreEv::Added(_, v) => (v, false, true),
                        StoreEv::Modified(_, v) => (v, false, false),
                        // The previous value, which is what the store removes.
                        StoreEv::Deleted(_, v) => (v, true, false),
                    };
                    let value: serde_json::Value = serde_json::from_str(&raw)?;
                    let rv = value
                        .pointer("/metadata/resourceVersion")
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    // Field-selector watch semantics (cacher: an object leaving
                    // the selector is DELETED, one entering it is ADDED, one
                    // that never matched is not reported).
                    let kind = match self.filter {
                        None if deleted => Ev::Deleted as fn(T) -> Ev<T>,
                        None if added => Ev::Added,
                        None => Ev::Modified,
                        Some(filter) => {
                            let key = member_key(&value);
                            let mut members =
                                self.members.lock().unwrap_or_else(|e| e.into_inner());
                            let was = members.contains(&key);
                            let matches = !deleted && filter(&value);
                            match (was, matches) {
                                (false, true) => {
                                    members.insert(key);
                                    Ev::Added
                                }
                                (true, true) => Ev::Modified,
                                (true, false) => {
                                    members.remove(&key);
                                    Ev::Deleted
                                }
                                (false, false) => return Ok(None),
                            }
                        }
                    };
                    let obj: T = serde_json::from_value(value)?;
                    Ok(Some((kind(obj), rv)))
                })();
                r.transpose()
            })
            .boxed())
    }
}

/// Informers behind the NodeVolumeLimits and VolumeBinding plugins' listers.
///
/// NodeVolumeLimits (csi.go:
/// `pvLister`, `pvcLister`, `scLister`, `vaLister`, `csiDriverLister`, and the
/// `csiNodeLister` the shared informer factory provides). Upstream builds all of
/// them from one `informerFactory` (scheduler.go `NewInformerFactory` / `New`)
/// so `Filter` never touches the API server.
///
/// VolumeBinding (binder.go `NewVolumeBinder`: `pvcInformer`,
/// `storageClassInformer`, `csiNodeInformer`, `CapacityCheck.CSIDriverInformer`,
/// `CapacityCheck.CSIStorageCapacityInformer`) reads the same shared informers,
/// plus the CSIStorageCapacity one (`csiStorageCapacityLister.List`,
/// binder.go:1002), instead of listing per cycle.
type ClusterReflector<T> = Arc<Reflector<T, fn(&T) -> String>>;
pub struct VolumeReflectors {
    pub(crate) pvcs: ClusterReflector<PersistentVolumeClaim>,
    pub(crate) pvs: ClusterReflector<PersistentVolume>,
    pub(crate) classes: ClusterReflector<StorageClass>,
    pub(crate) csi_drivers: ClusterReflector<CSIDriver>,
    pub(crate) csi_nodes: ClusterReflector<CSINode>,
    pub(crate) volume_attachments: ClusterReflector<VolumeAttachment>,
    /// `informerFactory.Storage().V1().CSIStorageCapacities()` (volumebinding.go
    /// `New`). Namespaced, read across all namespaces.
    pub(crate) csi_capacities: ClusterReflector<CSIStorageCapacity>,
}

impl VolumeReflectors {
    /// Storage mode (all-in-one): the same six informers over the in-process
    /// store, via [`StorageListWatch`]. client-go builds one shared informer
    /// factory for every backend the scheduler runs against; storage mode has
    /// no api-server, so the list+watch source is the store itself.
    pub fn for_storage<S: Storage + Send + Sync + 'static>(storage: &Arc<S>) -> Self {
        use kubernetes_rs_storage::build_prefix;
        fn cluster<S, T>(storage: &Arc<S>, resource: &str) -> ClusterReflector<T>
        where
            S: Storage + Send + Sync + 'static,
            T: HasMeta
                + Clone
                + Send
                + Sync
                + serde::Serialize
                + serde::de::DeserializeOwned
                + 'static,
        {
            let lw = Arc::new(StorageListWatch::new(
                Arc::clone(storage),
                build_prefix(resource, None),
            ));
            Arc::new(Reflector::new(
                lw,
                cluster_store_key::<T> as fn(&T) -> String,
            ))
        }
        Self {
            pvcs: Arc::new(Reflector::new(
                Arc::new(StorageListWatch::new(
                    Arc::clone(storage),
                    build_prefix("persistentvolumeclaims", None),
                )),
                pvc_store_key as fn(&PersistentVolumeClaim) -> String,
            )),
            pvs: cluster(storage, "persistentvolumes"),
            classes: cluster(storage, "storageclasses"),
            csi_drivers: cluster(storage, "csidrivers"),
            csi_nodes: cluster(storage, "csinodes"),
            volume_attachments: cluster(storage, "volumeattachments"),
            csi_capacities: Arc::new(Reflector::new(
                Arc::new(StorageListWatch::new(
                    Arc::clone(storage),
                    build_prefix("csistoragecapacities", None),
                )),
                capacity_store_key as fn(&CSIStorageCapacity) -> String,
            )),
        }
    }

    /// The listers' current contents (what `Filter` reads from the informer
    /// caches, csi.go `pvLister.Get` etc.).
    pub fn snapshot(&self) -> NodeVolumeLimitsSnapshot {
        NodeVolumeLimitsSnapshot {
            pvcs: self.pvcs.store().items(),
            pvs: self.pvs.store().items(),
            classes: self.classes.store().items(),
            csi_drivers: self.csi_drivers.store().items(),
            csi_nodes: self.csi_nodes.store().items(),
            volume_attachments: self.volume_attachments.store().items(),
        }
    }

    /// The VolumeBinding plugin's listers for a pod of namespace `ns`
    /// (binder.go: `pvcCache`/`classLister`/`csiNodeLister`/`csiDriverLister`/
    /// `csiStorageCapacityLister`): PVCs are the namespace's, the rest global.
    pub fn volume_snapshot(&self, ns: &str) -> VolumeSnapshot {
        VolumeSnapshot {
            pvcs: self
                .pvcs
                .store()
                .items()
                .into_iter()
                .filter(|c| c.metadata.namespace.as_deref().unwrap_or("default") == ns)
                .collect(),
            pvs: self.pvs.store().items(),
            classes: self.classes.store().items(),
            csi_drivers: self.csi_drivers.store().items(),
            csi_capacities: self.csi_capacities.store().items(),
            csi_nodes: self.csi_nodes.store().items(),
        }
    }

    fn new(client: &Arc<ApiClient>) -> Self {
        use kubernetes_rs_client::reflector::ApiListWatch;
        fn cluster<T>(client: &Arc<ApiClient>, path: &str) -> ClusterReflector<T>
        where
            T: HasMeta + Clone + Send + Sync + serde::de::DeserializeOwned + 'static,
        {
            let lw = Arc::new(ApiListWatch::new(Arc::clone(client), path));
            Arc::new(Reflector::new(
                lw,
                cluster_store_key::<T> as fn(&T) -> String,
            ))
        }
        Self {
            pvcs: Arc::new(Reflector::new(
                Arc::new(ApiListWatch::new(
                    Arc::clone(client),
                    "/api/v1/persistentvolumeclaims",
                )),
                pvc_store_key as fn(&PersistentVolumeClaim) -> String,
            )),
            pvs: cluster(client, "/api/v1/persistentvolumes"),
            classes: cluster(client, "/apis/storage.k8s.io/v1/storageclasses"),
            csi_drivers: cluster(client, "/apis/storage.k8s.io/v1/csidrivers"),
            csi_nodes: cluster(client, "/apis/storage.k8s.io/v1/csinodes"),
            volume_attachments: cluster(client, "/apis/storage.k8s.io/v1/volumeattachments"),
            csi_capacities: Arc::new(Reflector::new(
                Arc::new(ApiListWatch::new(
                    Arc::clone(client),
                    "/apis/storage.k8s.io/v1/csistoragecapacities",
                )),
                capacity_store_key as fn(&CSIStorageCapacity) -> String,
            )),
        }
    }

    /// Start every reflector's list+watch loop
    /// (`informerFactory.Start(ctx.Done())`): they end when `stop` is cancelled.
    pub fn spawn(&self, stop: &ShutdownContext) {
        macro_rules! go {
            ($($f:ident),*) => {$({
                let r = Arc::clone(&self.$f);
                spawn_until_stopped(stop, async move { r.run().await });
            })*};
        }
        go!(
            pvcs,
            pvs,
            classes,
            csi_drivers,
            csi_nodes,
            volume_attachments,
            csi_capacities
        );
    }

    pub async fn wait_for_cache_sync(&self) {
        tokio::join!(
            self.pvcs.wait_for_cache_sync(),
            self.pvs.wait_for_cache_sync(),
            self.classes.wait_for_cache_sync(),
            self.csi_drivers.wait_for_cache_sync(),
            self.csi_nodes.wait_for_cache_sync(),
            self.volume_attachments.wait_for_cache_sync(),
            self.csi_capacities.wait_for_cache_sync(),
        );
    }
}

/// An informer goroutine under `informerFactory.Start(ctx.Done())`
/// (cmd/kube-scheduler/app/server.go:271-277): the task ends when `stop` is
/// cancelled.
pub(crate) fn spawn_until_stopped(
    stop: &ShutdownContext,
    task: impl std::future::Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let stop = stop.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = stop.cancelled() => {}
            _ = task => {}
        }
    })
}

/// A reflector keyed by a plain function pointer (no captured state), shared
/// behind an `Arc` so the run loops and the read paths reference the same store.
type PodReflector = Arc<Reflector<Pod, fn(&Pod) -> String>>;
type NodeReflector = Arc<Reflector<Node, fn(&Node) -> String>>;

/// Storage-mode pod/node listers over one [`StorageListWatch`] each (#3794):
/// the storage-mode counterpart of the api-server pods/nodes reflectors, so a
/// scheduling cycle never re-lists the cluster. client-go builds both listers
/// from the one shared informer factory (`cmd/kube-scheduler/app/server.go:271-285`),
/// and the scheduler reads from the factories' caches (`nodeLister.List`,
/// `podLister.Pods(ns).List`); storage mode has no api-server, so the list+watch
/// source is the in-process store itself.
pub struct StorageListers {
    pub(crate) pods: PodReflector,
    pub(crate) nodes: NodeReflector,
}

impl StorageListers {
    /// Build the pods and nodes reflectors over the store. The same
    /// list+watch pattern as the volume informers (`StorageListWatch`); the
    /// scheduler's run loop starts them and `wait_for_cache_sync` before it
    /// enters its first cycle.
    pub fn for_storage<S: Storage + Send + Sync + 'static>(storage: &Arc<S>) -> Self {
        use kubernetes_rs_storage::build_prefix;
        Self {
            pods: Arc::new(Reflector::new(
                Arc::new(
                    StorageListWatch::new(Arc::clone(storage), build_prefix("pods", None))
                        .with_filter(non_terminal_pod_json),
                ),
                pod_store_key as fn(&Pod) -> String,
            )),
            nodes: Arc::new(Reflector::new(
                Arc::new(StorageListWatch::new(
                    Arc::clone(storage),
                    build_prefix("nodes", None),
                )),
                node_store_key as fn(&Node) -> String,
            )),
        }
    }

    /// Start every reflector's list+watch loop, until `stop` is cancelled.
    pub fn spawn(&self, stop: &ShutdownContext) {
        let pods = Arc::clone(&self.pods);
        let nodes = Arc::clone(&self.nodes);
        spawn_until_stopped(stop, async move { pods.run().await });
        spawn_until_stopped(stop, async move { nodes.run().await });
    }

    pub async fn wait_for_cache_sync(&self) {
        tokio::join!(
            self.pods.wait_for_cache_sync(),
            self.nodes.wait_for_cache_sync(),
        );
    }

    /// The pods store's current contents (what the cycle reads from).
    pub fn pods(&self) -> Vec<Pod> {
        self.pods.store().items()
    }

    /// The nodes store's current contents (what the cycle reads from).
    pub fn nodes(&self) -> Vec<Node> {
        self.nodes.store().items()
    }
}

impl ApiBackend {
    /// `cc.InformerFactory.WaitForCacheSync` (cmd/kube-scheduler/app/server.go:278):
    /// block until every informer the scheduler reads has completed its
    /// initial list, so no scheduling cycle sees a half-populated lister.
    pub(crate) async fn wait_for_cache_sync(&self) {
        tokio::join!(
            self.pods.wait_for_cache_sync(),
            self.nodes.wait_for_cache_sync(),
            self.volumes.wait_for_cache_sync(),
        );
    }
}

/// The api-server-backed data plane: client + informers. Events of every
/// profile go through one broadcaster (`NewRecorderFactory`, profile.go:85-90).
pub struct ApiBackend {
    pub(crate) client: Arc<ApiClient>,
    /// The client event recorders post through. Upstream builds a second
    /// clientset for events (`createClients`, options.go:397-412), so events
    /// have their own rate limiter and cannot starve the scheduling client.
    pub(crate) event_client: Arc<ApiClient>,
    pub(crate) events: Arc<EventBroadcaster<ApiEventSink>>,
    pub(crate) pods: PodReflector,
    pub(crate) nodes: NodeReflector,
    /// Listers for the NodeVolumeLimits plugin (#3794).
    pub(crate) volumes: VolumeReflectors,
}

impl ApiBackend {
    /// Wire an API backend from a connected [`ApiClient`]. Builds the pods and
    /// nodes reflectors over `/api/v1/pods` and `/api/v1/nodes`.
    pub fn new(client: Arc<ApiClient>) -> Self {
        use kubernetes_rs_client::reflector::ApiListWatch;
        // scheduler.go:651-656 `newPodInformer`: the informer's field selector.
        let pods_lw = Arc::new(ApiListWatch::new(
            Arc::clone(&client),
            "/api/v1/pods?fieldSelector=status.phase%21%3DSucceeded%2Cstatus.phase%21%3DFailed",
        ));
        let nodes_lw = Arc::new(ApiListWatch::new(Arc::clone(&client), "/api/v1/nodes"));
        // scheduler.go:660-668: the scheduler reads no managedFields, so the
        // pod informer does not keep them.
        let pods: PodReflector = Arc::new(
            Reflector::new(pods_lw, pod_store_key as fn(&Pod) -> String).with_transform(
                |mut pod: Pod| {
                    pod.metadata.managed_fields = None;
                    Ok(pod)
                },
            ),
        );
        let nodes: NodeReflector = Arc::new(Reflector::new(
            nodes_lw,
            node_store_key as fn(&Node) -> String,
        ));
        let volumes = VolumeReflectors::new(&client);
        Self {
            events: EventBroadcaster::new(ApiEventSink::new(Arc::clone(&client))),
            event_client: Arc::clone(&client),
            client,
            pods,
            nodes,
            volumes,
        }
    }

    /// Post events through `event_client` instead of the scheduling client
    /// (upstream's separate event clientset, with its own rate limiter).
    pub fn with_event_client(mut self, event_client: Arc<ApiClient>) -> Self {
        self.events = EventBroadcaster::new(ApiEventSink::new(Arc::clone(&event_client)));
        self.event_client = event_client;
        self
    }

    /// The client event recorders post through (see [`Self::with_event_client`]).
    pub fn event_client(&self) -> &Arc<ApiClient> {
        &self.event_client
    }

    /// The broadcaster events are recorded through.
    pub fn events(&self) -> &Arc<EventBroadcaster<ApiEventSink>> {
        &self.events
    }

    fn pod_path(ns: &str, name: &str) -> String {
        format!("/api/v1/namespaces/{}/pods/{}", ns, name)
    }
}

/// One of the two backends the scheduler can run against. Cheap to share via
/// the `Arc<S>` / `Arc<…>` interiors.
pub enum DataPlane<S: Storage + Send + Sync + 'static> {
    Storage(Arc<S>),
    Api(ApiBackend),
}

impl<S: Storage + Send + Sync + 'static> DataPlane<S> {
    /// List every pod in the cluster. Storage (with informers running, #3794):
    /// the pods reflector store snapshot. Storage (no informers, e.g. a cycle
    /// driven directly): `list(/registry/pods)`. API: snapshot of the pods
    /// reflector store.
    pub async fn list_pods(&self, listers: Option<&StorageListers>) -> Result<Vec<Pod>> {
        match self {
            DataPlane::Storage(s) => match listers {
                Some(l) => Ok(l.pods()),
                None => {
                    s.list(&kubernetes_rs_storage::build_prefix("pods", None))
                        .await
                }
            },
            DataPlane::Api(a) => Ok(a.pods.store().items()),
        }
    }

    /// List every node. Storage (with informers running, #3794): the nodes
    /// reflector store snapshot. Storage (no informers, e.g. a cycle driven
    /// directly): `list(/registry/nodes)`. API: nodes reflector store snapshot.
    pub async fn list_nodes(&self, listers: Option<&StorageListers>) -> Result<Vec<Node>> {
        match self {
            DataPlane::Storage(s) => match listers {
                Some(l) => Ok(l.nodes()),
                None => {
                    s.list(&kubernetes_rs_storage::build_prefix("nodes", None))
                        .await
                }
            },
            DataPlane::Api(a) => Ok(a.nodes.store().items()),
        }
    }

    /// List every Namespace (`nsLister.List`, `nsLister.Get` in
    /// `interpodaffinity/plugin.go`). Storage: `list(/registry/namespaces)`.
    /// API: GET the collection.
    pub async fn list_namespaces(&self) -> Result<Vec<kubernetes_rs_common::resources::Namespace>> {
        match self {
            DataPlane::Storage(s) => {
                s.list(&kubernetes_rs_storage::build_prefix("namespaces", None))
                    .await
            }
            DataPlane::Api(a) => a
                .client
                .get_list("/api/v1/namespaces")
                .await
                .map_err(get_err_to_common),
        }
    }

    /// `lister.<Kind>s(ns).List(labels.Everything())` for a namespaced kind
    /// (`plural` is the storage resource type, `api_prefix` the api-server
    /// group-version path, e.g. `/api/v1`).
    pub async fn list_namespaced<T>(
        &self,
        plural: &str,
        api_prefix: &str,
        ns: &str,
    ) -> Result<Vec<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => {
                s.list(&kubernetes_rs_storage::build_prefix(plural, Some(ns)))
                    .await
            }
            DataPlane::Api(a) => a
                .client
                .get_list(&format!("{api_prefix}/namespaces/{ns}/{plural}"))
                .await
                .map_err(get_err_to_common),
        }
    }

    /// `lister.<Kind>s(ns).Get(name)` for a namespaced kind; `Ok(None)` is the
    /// lister's NotFound.
    pub async fn get_namespaced<T>(
        &self,
        plural: &str,
        api_prefix: &str,
        ns: &str,
        name: &str,
    ) -> Result<Option<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        let r = match self {
            DataPlane::Storage(s) => s.get(&build_key(plural, Some(ns), name)).await,
            DataPlane::Api(a) => a
                .client
                .get(&format!("{api_prefix}/namespaces/{ns}/{plural}/{name}"))
                .await
                .map_err(get_err_to_common),
        };
        match r {
            Ok(v) => Ok(Some(v)),
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// List every PriorityClass. Storage: `list(/registry/priorityclasses)`.
    /// API: always empty. Upstream kube-scheduler has no PriorityClass informer
    /// and stock `system:kube-scheduler` (plugin/pkg/auth/authorizer/rbac/
    /// bootstrappolicy/policy.go, `kubeSchedulerRules`) has no `priorityclasses`
    /// rule: the Priority admission plugin (plugin/pkg/admission/priority/
    /// admission.go `admitPod`) resolves `spec.priority`/`spec.preemptionPolicy`
    /// at create time and the scheduler reads only those pod fields
    /// (`corev1helpers.PodPriority`, `PodEligibleToPreemptOthers`).
    pub async fn list_priority_classes(&self) -> Result<Vec<PriorityClass>> {
        match self {
            DataPlane::Storage(s) => {
                s.list(&kubernetes_rs_storage::build_prefix(
                    "priorityclasses",
                    None,
                ))
                .await
            }
            DataPlane::Api(_) => Ok(Vec::new()),
        }
    }

    /// List every PodDisruptionBudget, cluster-wide.
    ///
    /// Storage: `list(/registry/poddisruptionbudgets)`. API: GET the
    /// all-namespaces collection — like PriorityClasses these change rarely, so
    /// there is no informer for them.
    ///
    /// Preemption needs these. Without them `try_preempt` evicted
    /// budget-protected pods as freely as unprotected ones (#1797).
    pub async fn list_pod_disruption_budgets(&self) -> Result<Vec<PodDisruptionBudget>> {
        match self {
            DataPlane::Storage(s) => {
                s.list(&kubernetes_rs_storage::build_prefix(
                    "poddisruptionbudgets",
                    None,
                ))
                .await
            }
            DataPlane::Api(a) => a
                .client
                .get_list("/apis/policy/v1/poddisruptionbudgets")
                .await
                .map_err(get_err_to_common),
        }
    }

    /// Snapshot of the volume objects the VolumeBinding plugin reads for `ns`
    /// (upstream: the PVC/PV/StorageClass/CSIDriver/CSIStorageCapacity
    /// listers). Only called for pods that reference a PVC.
    ///
    /// API mode reads the informer stores (#3794). Storage mode lists the
    /// store; the scheduler reads its [`VolumeReflectors`] instead through
    /// [`Self::volume_snapshot`] once they are running, so this is the
    /// fallback for a data plane without them.
    pub async fn list_volume_snapshot(&self, ns: &str) -> Result<VolumeSnapshot> {
        match self {
            DataPlane::Storage(s) => {
                use kubernetes_rs_storage::build_prefix;
                Ok(VolumeSnapshot {
                    pvcs: s
                        .list(&build_prefix("persistentvolumeclaims", Some(ns)))
                        .await?,
                    pvs: s.list(&build_prefix("persistentvolumes", None)).await?,
                    classes: s.list(&build_prefix("storageclasses", None)).await?,
                    csi_drivers: s.list(&build_prefix("csidrivers", None)).await?,
                    csi_capacities: s.list(&build_prefix("csistoragecapacities", None)).await?,
                    csi_nodes: s.list(&build_prefix("csinodes", None)).await?,
                })
            }
            DataPlane::Api(a) => Ok(a.volumes.volume_snapshot(ns)),
        }
    }

    /// The VolumeBinding listers for `ns`, from the running informers when
    /// there are any (`volumes`, storage mode; API mode owns its own) and
    /// otherwise as [`Self::list_volume_snapshot`].
    pub(crate) async fn volume_snapshot(
        &self,
        volumes: Option<&VolumeReflectors>,
        ns: &str,
    ) -> Result<VolumeSnapshot> {
        match volumes {
            Some(v) => Ok(v.volume_snapshot(ns)),
            None => self.list_volume_snapshot(ns).await,
        }
    }

    /// Cluster-wide listers the NodeVolumeLimits plugin reads (`csi.go`
    /// `pvLister`, `pvcLister`, `scLister`, `vaLister`, `csiDriverLister` and
    /// the shared CSINode lister). Only called for pods that pass its PreFilter.
    /// API mode reads the informer stores (no per-cycle LIST, #3794); storage
    /// mode is an in-process list.
    pub async fn list_node_volume_limits_snapshot(&self) -> Result<NodeVolumeLimitsSnapshot> {
        match self {
            DataPlane::Storage(s) => {
                use kubernetes_rs_storage::build_prefix;
                Ok(NodeVolumeLimitsSnapshot {
                    pvcs: s
                        .list(&build_prefix("persistentvolumeclaims", None))
                        .await?,
                    pvs: s.list(&build_prefix("persistentvolumes", None)).await?,
                    classes: s.list(&build_prefix("storageclasses", None)).await?,
                    csi_drivers: s.list(&build_prefix("csidrivers", None)).await?,
                    csi_nodes: s.list(&build_prefix("csinodes", None)).await?,
                    volume_attachments: s.list(&build_prefix("volumeattachments", None)).await?,
                })
            }
            DataPlane::Api(a) => Ok(a.volumes.snapshot()),
        }
    }

    /// `podLister.Pods(ns).Get(name)` (schedule_one.go:1071-1072): the
    /// informer-cache read `handleSchedulingFailure` does before requeuing.
    /// `Ok(None)` is the lister's NotFound; API mode answers from the pods
    /// reflector store (never fails), storage mode from the backend, whose
    /// transient errors surface as `Err` — distinct from "gone".
    pub async fn cached_pod(&self, ns: &str, name: &str) -> Result<Option<Pod>> {
        match self {
            DataPlane::Storage(s) => match s.get(&build_key("pods", Some(ns), name)).await {
                Ok(p) => Ok(Some(p)),
                Err(Error::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            },
            DataPlane::Api(a) => Ok(a.pods.store().get(&format!("{ns}/{name}"))),
        }
    }

    /// Get one pod by namespace/name. Returns [`Error::NotFound`] when absent.
    pub async fn get_pod(&self, ns: &str, name: &str) -> Result<Pod> {
        match self {
            DataPlane::Storage(s) => s.get(&build_key("pods", Some(ns), name)).await,
            DataPlane::Api(a) => a
                .client
                .get(&ApiBackend::pod_path(ns, name))
                .await
                .map_err(get_err_to_common),
        }
    }

    /// `kubeClient.CoreV1().PersistentVolumes().Update` (binder.go:553).
    pub async fn update_pv(&self, pv: &PersistentVolume) -> Result<PersistentVolume> {
        match self {
            DataPlane::Storage(s) => {
                s.update(&build_key("persistentvolumes", None, &pv.metadata.name), pv)
                    .await
            }
            DataPlane::Api(a) => a
                .client
                .put(
                    &format!("/api/v1/persistentvolumes/{}", pv.metadata.name),
                    pv,
                )
                .await
                .map_err(api_err_to_common),
        }
    }

    /// `kubeClient.CoreV1().PersistentVolumeClaims(ns).Update` (binder.go:578).
    pub async fn update_pvc(&self, pvc: &PersistentVolumeClaim) -> Result<PersistentVolumeClaim> {
        let ns = pvc.metadata.namespace.as_deref().unwrap_or("default");
        match self {
            DataPlane::Storage(s) => {
                s.update(
                    &build_key("persistentvolumeclaims", Some(ns), &pvc.metadata.name),
                    pvc,
                )
                .await
            }
            DataPlane::Api(a) => a
                .client
                .put(
                    &format!(
                        "/api/v1/namespaces/{ns}/persistentvolumeclaims/{}",
                        pvc.metadata.name
                    ),
                    pvc,
                )
                .await
                .map_err(api_err_to_common),
        }
    }

    /// `csiNodeLister.Get`; `None` when absent (upstream tolerates it).
    pub async fn get_csi_node(&self, name: &str) -> Option<CSINode> {
        match self {
            DataPlane::Storage(s) => s.get(&build_key("csinodes", None, name)).await.ok(),
            DataPlane::Api(a) => a
                .client
                .get(&format!("/apis/storage.k8s.io/v1/csinodes/{name}"))
                .await
                .ok(),
        }
    }

    /// Get one ResourceClaim by namespace/name (DRA device availability check).
    pub async fn get_resource_claim<T>(&self, ns: &str, name: &str) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => s.get(&build_key("resourceclaims", Some(ns), name)).await,
            DataPlane::Api(a) => a
                .client
                .get(&format!(
                    "/apis/resource.k8s.io/v1/namespaces/{}/resourceclaims/{}",
                    ns, name
                ))
                .await
                .map_err(get_err_to_common),
        }
    }

    /// `Update` of a ResourceClaim (the normal update that carries
    /// finalizer changes, dynamicresources.go `bindClaim`).
    pub async fn update_resource_claim<T>(&self, ns: &str, name: &str, claim: &T) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => {
                s.update(&build_key("resourceclaims", Some(ns), name), claim)
                    .await
            }
            DataPlane::Api(a) => a
                .client
                .put(
                    &format!(
                        "/apis/resource.k8s.io/v1/namespaces/{}/resourceclaims/{}",
                        ns, name
                    ),
                    claim,
                )
                .await
                .map_err(api_err_to_common),
        }
    }

    /// `UpdateStatus` of a ResourceClaim: the stored claim with its status.
    pub async fn update_resource_claim_status<T>(
        &self,
        ns: &str,
        name: &str,
        claim: &T,
    ) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => {
                s.update(&build_key("resourceclaims", Some(ns), name), claim)
                    .await
            }
            DataPlane::Api(a) => a
                .client
                .put(
                    &format!(
                        "/apis/resource.k8s.io/v1/namespaces/{}/resourceclaims/{}/status",
                        ns, name
                    ),
                    claim,
                )
                .await
                .map_err(api_err_to_common),
        }
    }

    /// Get one DeviceClass (cluster-scoped) by name
    /// (`draManager.DeviceClasses().Get`).
    pub async fn get_device_class<T>(&self, name: &str) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => s.get(&build_key("deviceclasses", None, name)).await,
            DataPlane::Api(a) => a
                .client
                .get(&format!("/apis/resource.k8s.io/v1/deviceclasses/{name}"))
                .await
                .map_err(get_err_to_common),
        }
    }

    /// List every ResourceClaim in all namespaces (the claim informer cache
    /// `claimTracker.ListAllAllocatedDevices` is built from).
    pub async fn list_resource_claims<T>(&self) -> Result<Vec<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => {
                s.list(&kubernetes_rs_storage::build_prefix("resourceclaims", None))
                    .await
            }
            DataPlane::Api(a) => a
                .client
                .get_list("/apis/resource.k8s.io/v1/resourceclaims")
                .await
                .map_err(get_err_to_common),
        }
    }

    /// List every ResourceSlice (DRA device topology).
    pub async fn list_resource_slices<T>(&self) -> Result<Vec<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => {
                s.list(&kubernetes_rs_storage::build_prefix("resourceslices", None))
                    .await
            }
            DataPlane::Api(a) => a
                .client
                .get_list("/apis/resource.k8s.io/v1/resourceslices")
                .await
                .map_err(get_err_to_common),
        }
    }

    /// List every DeviceTaintRule (`resource.k8s.io/v1alpha3`, alpha).
    pub async fn list_device_taint_rules<T>(&self) -> Result<Vec<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        match self {
            DataPlane::Storage(s) => {
                s.list(&kubernetes_rs_storage::build_prefix(
                    "devicetaintrules",
                    None,
                ))
                .await
            }
            DataPlane::Api(a) => a
                .client
                .get_list("/apis/resource.k8s.io/v1alpha3/devicetaintrules")
                .await
                .map_err(get_err_to_common),
        }
    }

    /// Persist a pod **status** change (e.g. `nominatedNodeName`).
    ///
    /// Storage mode writes the whole pod. API mode MUST route through the
    /// `/status` subresource: a whole-pod PUT that changes status (or any
    /// immutable spec/meta field) is rejected by the api-server. This is
    /// critical for `nominatedNodeName` — without it the preemptor's node
    /// reservation never sticks and preemption live-locks (preempt → victims
    /// recreated → preempt again, forever).
    pub async fn update_pod_status(&self, ns: &str, name: &str, pod: &Pod) -> Result<()> {
        match self {
            DataPlane::Storage(s) => {
                s.update(&build_key("pods", Some(ns), name), pod).await?;
                Ok(())
            }
            DataPlane::Api(a) => {
                let _: Pod = a
                    .client
                    .put(
                        &format!("/api/v1/namespaces/{}/pods/{}/status", ns, name),
                        pod,
                    )
                    .await
                    .map_err(api_err_to_common)?;
                Ok(())
            }
        }
    }

    /// Evict a preemption victim.
    ///
    /// `mutated_pod` is the victim with the DisruptionTarget condition (and, in
    /// storage mode, `deletionTimestamp` + Preempted status) already applied.
    ///
    /// Storage mode writes the whole pod in one shot — the kubelet observes the
    /// `deletionTimestamp` and terminates it. API mode cannot: the api-server
    /// owns `deletionTimestamp` and rejects a PUT that sets it (pod spec/meta is
    /// immutable on update). So API mode stamps the DisruptionTarget condition
    /// via the `/status` subresource (best-effort, for the conformance specs
    /// that observe it) and then issues a real `DELETE` with the grace period —
    /// the only way to actually terminate the victim and free its resources.
    pub async fn evict_pod_for_preemption(
        &self,
        ns: &str,
        name: &str,
        mutated_pod: &Pod,
        grace_period_seconds: i64,
    ) -> Result<()> {
        match self {
            DataPlane::Storage(s) => {
                s.update(&build_key("pods", Some(ns), name), mutated_pod)
                    .await?;
                Ok(())
            }
            DataPlane::Api(a) => {
                // Upstream PreemptPod: PatchPodStatus(DisruptionTarget) then
                // DeletePod (preemption.go:196-209). The patch is a status
                // delta, NOT a PUT of the informer's stale object, which
                // conflicted on resourceVersion and was swallowed (#3055).
                // A non-NotFound patch error aborts, as upstream returns err.
                let cond = mutated_pod
                    .status
                    .as_ref()
                    .and_then(|s| s.conditions.as_ref())
                    .and_then(|cs| cs.iter().find(|c| c.condition_type == "DisruptionTarget"))
                    .cloned()
                    .unwrap_or_else(|| preemption_disruption_condition("default-scheduler"));
                let patched: std::result::Result<serde_json::Value, _> = a
                    .client
                    .patch(
                        &format!("/api/v1/namespaces/{}/pods/{}/status", ns, name),
                        &disruption_target_status_patch(&cond),
                        "application/strategic-merge-patch+json",
                    )
                    .await;
                if let Err(e) = patched {
                    let msg = e.to_string();
                    if is_not_found(&e) {
                        return Ok(());
                    }
                    return Err(Error::Internal(format!(
                        "evict DisruptionTarget patch failed: {msg}"
                    )));
                }
                let body = json!({ "gracePeriodSeconds": grace_period_seconds });
                a.client
                    .delete_with_options(&ApiBackend::pod_path(ns, name), &[], Some(&body))
                    .await
                    .map_err(|e| Error::Internal(format!("evict DELETE failed: {e}")))?;
                Ok(())
            }
        }
    }

    /// Bind a pod to a node.
    ///
    /// Storage mode preserves the old single-write behavior: the caller passes
    /// the fully-mutated pod (spec.nodeName + PodScheduled condition set) and we
    /// `update` it in one shot.
    ///
    /// API mode POSTs the binding subresource (the only legal way to set the
    /// immutable `spec.nodeName`), then PUTs `/status` to stamp the
    /// `PodScheduled=True` condition that conformance specs observe — the
    /// binding handler itself does not touch status.
    pub async fn bind(&self, ns: &str, pod_with_node: &Pod, node_name: &str) -> Result<()> {
        match self {
            DataPlane::Storage(s) => {
                let key = build_key("pods", Some(ns), &pod_with_node.metadata.name);
                // One re-GET-on-conflict retry, mirroring the original
                // bind_pod_to_node behavior: on a resourceVersion conflict,
                // re-read the pod and re-apply spec.nodeName + the PodScheduled
                // condition (already present on `pod_with_node`).
                match s.update(&key, pod_with_node).await {
                    Ok(_) => Ok(()),
                    Err(Error::Conflict(_)) => {
                        let mut fresh: Pod = s.get(&key).await?;
                        if let Some(spec) = fresh.spec.as_mut() {
                            spec.node_name = Some(node_name.to_string());
                        }
                        if kubernetes_rs_common::feature_gates::gate_enabled(
                            "ClearingNominatedNodeNameAfterBinding",
                        )
                        .unwrap_or(false)
                        {
                            if let Some(fresh_status) = fresh.status.as_mut() {
                                fresh_status.nominated_node_name = None;
                            }
                        }
                        if let (Some(fresh_status), Some(src_status)) =
                            (fresh.status.as_mut(), pod_with_node.status.as_ref())
                        {
                            if let Some(sched) = src_status.conditions.as_ref().and_then(|cs| {
                                cs.iter().find(|c| c.condition_type == "PodScheduled")
                            }) {
                                let conditions =
                                    fresh_status.conditions.get_or_insert_with(Vec::new);
                                conditions.retain(|c| c.condition_type != "PodScheduled");
                                conditions.push(sched.clone());
                            }
                        }
                        s.update(&key, &fresh).await?;
                        Ok(())
                    }
                    Err(e) => Err(e),
                }
            }
            DataPlane::Api(a) => {
                let name = &pod_with_node.metadata.name;
                let body = binding_body(name, node_name);
                let _: serde_json::Value = a
                    .client
                    .post(
                        &format!("/api/v1/namespaces/{}/pods/{}/binding", ns, name),
                        &body,
                    )
                    .await
                    .map_err(api_err_to_common)?;
                // Stamp the PodScheduled condition via the status subresource so
                // [sig-scheduling] specs that wait on it succeed. Best-effort:
                // the bind already succeeded, so a status hiccup must not fail
                // the schedule.
                let _: std::result::Result<Pod, _> = a
                    .client
                    .put(
                        &format!("/api/v1/namespaces/{}/pods/{}/status", ns, name),
                        pod_with_node,
                    )
                    .await;
                Ok(())
            }
        }
    }

    /// Emit a pod-scoped event. Storage mode routes through the
    /// [`EventRecorder`](kubernetes_rs_storage::EventRecorder); the scheduler owns that recorder, so `Storage` here is a no-op
    /// placeholder — the scheduler calls its own recorder directly in storage
    /// mode and only routes through here in API mode.
    #[allow(clippy::too_many_arguments)]
    pub async fn emit_event_api(
        &self,
        component: &str,
        ns: &str,
        reason: &str,
        message: &str,
        event_type: EventType,
        involved: (&str, &str, &str, &str),
        action: Option<&str>,
        reporting_instance: &str,
        related: Option<(&str, &str, &str, &str)>,
    ) {
        if let DataPlane::Api(a) = self {
            let reference = |(kind, ns, name, uid): (&str, &str, &str, &str)| ObjectReference {
                kind: Some(kind.to_string()),
                namespace: Some(ns.to_string()),
                name: Some(name.to_string()),
                uid: Some(uid.to_string()),
                api_version: Some("v1".to_string()),
                resource_version: None,
                field_path: None,
            };
            let mut regarding = reference(involved);
            regarding.namespace = Some(ns.to_string());
            // Not awaited: the write and its retries run in the background.
            drop(a.events.record(make_event(
                regarding,
                related.map(reference),
                event_type,
                reason,
                action,
                message,
                Some(component),
                Some(reporting_instance),
            )));
        }
    }
}

/// Map a client [`GetError`] (which models 404 separately) onto the common
/// [`Error`] the scheduler propagates, preserving NotFound so `get_pod` callers
/// that match on it behave identically to storage mode.
fn get_err_to_common(e: GetError) -> Error {
    match e {
        GetError::NotFound(_) => Error::NotFound("resource not found".to_string()),
        GetError::Other(err) => Error::Internal(err.to_string()),
    }
}

/// Map a generic client `anyhow::Error` onto the common [`Error`]. A 409 from
/// the api-server surfaces as a typed `ApiStatusError`; we translate it (via
/// apimachinery `IsConflict`/`IsAlreadyExists`/`IsNotFound`, errors.go:529-557)
/// to [`Error::Conflict`] so the scheduler's bind/update retry
/// loops trip on it exactly as they do against storage.
pub fn api_err_to_common(e: anyhow::Error) -> Error {
    let msg = format!("{e:#}");
    if is_conflict(&e) || is_already_exists(&e) {
        Error::Conflict(msg)
    } else if is_not_found(&e) {
        Error::NotFound(msg)
    } else {
        Error::Internal(msg)
    }
}
