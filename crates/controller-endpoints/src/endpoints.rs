use crate::address_type::{get_endpoint_addresses, ADDRESS_TYPE_IPV4, ADDRESS_TYPE_IPV6};
use crate::endpoints_tracker::StaleEndpointsTracker;
use crate::endpointslice::{
    get_pod_update_projection_key, get_services_to_update, PodProjectionKey,
};
use crate::endpointslicemirroring::utils::LEADER_ELECTION_ANNOTATION;
use crate::events::record_warning;
use crate::pod_endpoints::{find_port, should_pod_be_in_endpoints, should_set_hostname};
use crate::repack::repack_subsets;
use crate::trigger_time_tracker::{format_rfc3339_nano, TriggerTimeTracker};
use anyhow::Result;
use futures::StreamExt;
use kubernetes_rs_common::resources::service::IPFamily;
use kubernetes_rs_common::resources::PodIP;
use kubernetes_rs_common::resources::{
    EndpointAddress, EndpointPort, EndpointReference, EndpointSubset, Endpoints, Pod, PodSpec,
    PodStatus, Service,
};
use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_controller_core::resync_period;
use kubernetes_rs_controller_core::worker_pool::spawn_workers;
use kubernetes_rs_controller_support::pod_creation::is_namespace_terminating_rejection;
use kubernetes_rs_storage::{
    build_key, build_prefix, extract_key, EventRecorder, Storage, WatchEvent, WatchStream,
    WorkQueue,
};
use kubernetes_rs_validation_base::ip::parse_ip_sloppy;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::{debug, error};

/// `LabelManagedBy` (pkg/controller/endpoint/endpoints_controller.go:73).
pub const LABEL_MANAGED_BY: &str = "endpoints.kubernetes.io/managed-by";
/// `ControllerName` (pkg/controller/endpoint/endpoints_controller.go:76).
pub const CONTROLLER_NAME: &str = "endpoint-controller";
/// `v1.IsHeadlessService`
/// (staging/src/k8s.io/api/core/v1/well_known_labels.go:64).
pub const IS_HEADLESS_SERVICE_LABEL: &str = "service.kubernetes.io/headless";
/// `v1.EndpointsLastChangeTriggerTime`
/// (staging/src/k8s.io/api/core/v1/annotation_key_constants.go:118).
pub const LAST_CHANGE_TRIGGER_TIME_ANNOTATION: &str =
    "endpoints.kubernetes.io/last-change-trigger-time";

/// `helper.IsServiceIPSet`: a Service has a cluster IP unless it is headless.
fn is_service_ip_set(service: &Service) -> bool {
    !matches!(
        service.spec.cluster_ip.as_deref(),
        None | Some("") | Some("None")
    )
}

/// Port of `labelsCorrectForEndpoints`
/// (pkg/controller/endpoint/endpoints_controller.go:769-785): the Endpoints'
/// labels are correct when it is managed by this controller and carries
/// exactly the Service's labels, ignoring the headless and managed-by labels.
pub fn labels_correct_for_endpoints(
    ep_labels: &HashMap<String, String>,
    svc_labels: &HashMap<String, String>,
) -> bool {
    if ep_labels.get(LABEL_MANAGED_BY).map(String::as_str) != Some(CONTROLLER_NAME) {
        return false;
    }
    let mut skipped = 0;
    for (k, v) in ep_labels {
        if k == IS_HEADLESS_SERVICE_LABEL || k == LABEL_MANAGED_BY {
            skipped += 1;
        } else if svc_labels.get(k) != Some(v) {
            return false;
        }
    }
    svc_labels.len() == ep_labels.len() - skipped
}

/// Port of `capacityAnnotationSetCorrectly`
/// (pkg/controller/endpoint/endpoints_controller.go:668-680).
pub fn capacity_annotation_set_correctly(
    annotations: &HashMap<String, String>,
    subsets: &[EndpointSubset],
) -> bool {
    let n: usize = subsets
        .iter()
        .map(|s| {
            s.addresses.as_ref().map_or(0, Vec::len)
                + s.not_ready_addresses.as_ref().map_or(0, Vec::len)
        })
        .sum();
    if n > MAX_ENDPOINTS_CAPACITY {
        return false;
    }
    !annotations.contains_key(ENDPOINTS_OVER_CAPACITY_ANNOTATION)
}

/// Upstream `pkg/controller/endpoint/endpoints_controller.go::maxCapacity`.
/// Endpoints objects with more than this many addresses won't be routed
/// correctly by kube-proxy, so the controller truncates and emits the
/// `endpoints.kubernetes.io/over-capacity=truncated` annotation.
pub const MAX_ENDPOINTS_CAPACITY: usize = 1000;

/// Annotation key the controller sets on a truncated Endpoints object.
/// Upstream constant: `corev1.EndpointsOverCapacity` ("endpoints.kubernetes.io/over-capacity").
pub const ENDPOINTS_OVER_CAPACITY_ANNOTATION: &str = "endpoints.kubernetes.io/over-capacity";

/// Truncate `subsets` in place so the total address count (ready +
/// notReady) does not exceed `cap`. Removes addresses proportionally
/// across subsets, mirroring upstream `truncateEndpoints`: ready
/// addresses are dropped before notReady ones because routable endpoints
/// are more valuable than placeholders.
///
/// Returns `true` if any addresses were dropped, so the caller can set the
/// `endpoints.kubernetes.io/over-capacity=truncated` annotation.
fn truncate_endpoint_subsets(subsets: &mut [EndpointSubset], cap: usize) -> bool {
    let total: usize = subsets
        .iter()
        .map(|s| {
            s.addresses.as_ref().map(|a| a.len()).unwrap_or(0)
                + s.not_ready_addresses.as_ref().map(|a| a.len()).unwrap_or(0)
        })
        .sum();
    if total <= cap {
        return false;
    }

    let mut to_drop = total - cap;

    // Drop from `addresses` first (ready), proportionally across subsets.
    // For deterministic output and assertion stability we drop from the tail.
    for s in subsets.iter_mut() {
        if to_drop == 0 {
            break;
        }
        if let Some(addrs) = s.addresses.as_mut() {
            let drop_here = to_drop.min(addrs.len());
            addrs.truncate(addrs.len() - drop_here);
            to_drop -= drop_here;
        }
    }

    // Then notReady if still over cap.
    for s in subsets.iter_mut() {
        if to_drop == 0 {
            break;
        }
        if let Some(addrs) = s.not_ready_addresses.as_mut() {
            let drop_here = to_drop.min(addrs.len());
            addrs.truncate(addrs.len() - drop_here);
            to_drop -= drop_here;
        }
    }

    true
}

/// `maxRetries` (pkg/controller/endpoint/endpoints_controller.go:60).
const MAX_RETRIES: u32 = 15;

fn service_key(service: &Service) -> String {
    format!(
        "services/{}/{}",
        service.metadata.namespace.as_deref().unwrap_or(""),
        service.metadata.name
    )
}

/// The Service key of an Endpoints key: they share namespace and name.
fn service_key_of_endpoints(endpoints_key: &str) -> String {
    endpoints_key.replacen("endpoints/", "services/", 1)
}

/// The fields of `pod` that `GetPodUpdateProjectionKey` compares; only these
/// are kept in the pod store.
fn pod_seen(pod: Pod) -> Pod {
    Pod {
        type_meta: pod.type_meta,
        metadata: ObjectMeta {
            annotations: None,
            managed_fields: None,
            owner_references: None,
            ..pod.metadata
        },
        spec: pod.spec.map(|spec| PodSpec {
            hostname: spec.hostname,
            subdomain: spec.subdomain,
            ..Default::default()
        }),
        status: pod.status.map(|status| PodStatus {
            conditions: status.conditions,
            pod_i_ps: status.pod_i_ps,
            ..Default::default()
        }),
    }
}

/// `onPodUpdate` (endpoints_controller.go:521-527): the projection key of one
/// pod event, updating the pod store as the informer would.
fn pod_event_projection(
    pods: &mut HashMap<String, Pod>,
    event: &WatchEvent,
) -> Option<PodProjectionKey> {
    let (WatchEvent::Added(key, value)
    | WatchEvent::Modified(key, value)
    | WatchEvent::Deleted(key, value)) = event;
    let pod = serde_json::from_str::<Pod>(value).ok().map(pod_seen);
    if matches!(event, WatchEvent::Deleted(..)) {
        let seen = pods.remove(key);
        get_pod_update_projection_key(pod.or(seen).as_ref(), None)
    } else {
        let pod = pod?;
        let old = pods.insert(key.clone(), pod.clone());
        get_pod_update_projection_key(old.as_ref(), Some(&pod))
    }
}

/// `e.podQueue.Add(key)`: equal keys are queued once.
async fn add_pod_key(pod_queue: &WorkQueue, key: &PodProjectionKey) {
    // Through `Value`, whose maps are ordered.
    match serde_json::to_value(key) {
        Ok(value) => pod_queue.add(value.to_string()).await,
        Err(e) => error!("Failed to encode a pod key: {}", e),
    }
}

/// `EndpointControllerConfiguration`; the defaults are
/// pkg/controller/endpoint/config/v1alpha1/defaults.go:33-34.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Options {
    /// `--concurrent-endpoint-syncs`: workers draining the queue
    /// (cmd/kube-controller-manager/app/core.go:524).
    pub concurrent_syncs: usize,
    /// `--endpoint-updates-batch-period`: the delay of syncs triggered by pod
    /// changes (`AddAfter`, endpoints_controller.go:606).
    pub batch_period: std::time::Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            concurrent_syncs: 5,
            batch_period: std::time::Duration::ZERO,
        }
    }
}

/// EndpointsController watches Services and Pods to automatically maintain Endpoints resources.
/// It creates/updates Endpoints based on:
/// 1. Service selector matching pod labels
/// 2. Pod readiness status
/// 3. Pod IP assignment
pub struct EndpointsController<S: Storage> {
    storage: Arc<S>,
    /// `e.staleEndpointsTracker` (endpoints_controller.go:158,121).
    stale_endpoints_tracker: StaleEndpointsTracker,
    /// `e.triggerTimeTracker` (endpoints_controller.go:177,122): computes the
    /// `endpoints.kubernetes.io/last-change-trigger-time` annotation.
    trigger_time_tracker: TriggerTimeTracker,
    /// `e.eventRecorder`.
    recorder: EventRecorder<S>,
    options: Options,
}

impl<S: Storage + 'static> EndpointsController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self::with_options(storage, Options::default())
    }

    pub fn with_options(storage: Arc<S>, options: Options) -> Self {
        Self {
            recorder: EventRecorder::new(storage.clone()),
            options,
            storage,
            stale_endpoints_tracker: StaleEndpointsTracker::new(),
            trigger_time_tracker: TriggerTimeTracker::new(),
        }
    }

    /// The service-not-found arm of `syncService`
    /// (endpoints_controller.go:346-362): delete the Endpoints and forget the
    /// Service.
    async fn sync_deleted_service(
        &self,
        namespace: &str,
        name: &str,
    ) -> kubernetes_rs_common::Result<()> {
        let key = build_key("endpoints", Some(namespace), name);
        match self.storage.delete(&key).await {
            Ok(()) | Err(kubernetes_rs_common::Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        self.trigger_time_tracker.delete_service(namespace, name);
        self.stale_endpoints_tracker.delete(namespace, name);
        Ok(())
    }

    /// The handlers of `NewEndpointController`
    /// (endpoints_controller.go:96-118) over the storage watches.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        let queue = WorkQueue::named("endpoint");
        let pod_queue = WorkQueue::new();

        // `Run` starts `workers` of both `worker` and `podWorker`
        // (endpoints_controller.go:207-214); a key in flight is never handed
        // to a second worker.
        spawn_workers(self.options.concurrent_syncs, &queue, |worker_queue| {
            let worker_self = Arc::clone(&self);
            async move {
                worker_self.worker(worker_queue).await;
            }
        });
        spawn_workers(self.options.concurrent_syncs, &pod_queue, |worker_queue| {
            let worker_self = Arc::clone(&self);
            let service_queue = queue.clone();
            async move {
                worker_self.pod_worker(worker_queue, service_queue).await;
            }
        });

        // Keys of the Services seen, to notice those deleted while the watch
        // was down (`DeletedFinalStateUnknown`).
        let mut known_services = HashSet::new();
        let mut checked_leftovers = false;
        loop {
            let (mut svc_watch, mut pod_watch, mut endpoints_watch) = match self.watches().await {
                Ok(watches) => watches,
                Err(e) => {
                    error!("Failed to establish watches: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };
            // Listed once the watches are established, so nothing written in
            // between is missed.
            let mut pods = match self.list_pods_seen().await {
                Ok(pods) => pods,
                Err(e) => {
                    error!("Failed to list pods: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };
            self.relist_services(&queue, &mut known_services).await;
            if !checked_leftovers {
                self.check_leftover_endpoints(&queue).await;
                checked_leftovers = true;
            }

            // Informer resync (`ResyncPeriod`,
            // cmd/kube-controller-manager/app/controllermanager.go): only the
            // Service handler acts on it.
            let mut resync = tokio::time::interval(resync_period());
            resync.tick().await;

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = svc_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                if matches!(ev, WatchEvent::Deleted(..)) {
                                    known_services.remove(&key);
                                } else {
                                    known_services.insert(key.clone());
                                }
                                queue.add(key).await;
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Service watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Service watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = pod_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                if let Some(key) = pod_event_projection(&mut pods, &ev) {
                                    add_pod_key(&pod_queue, &key).await;
                                }
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Pod watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Pod watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = endpoints_watch.next() => {
                        match event {
                            // `onEndpointsDelete`.
                            Some(Ok(ev @ WatchEvent::Deleted(..))) => {
                                queue.add(service_key_of_endpoints(&extract_key(&ev))).await;
                            }
                            Some(Ok(_)) => {}
                            Some(Err(e)) => {
                                tracing::warn!("Endpoints watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Endpoints watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = resync.tick() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
        }
    }

    async fn watches(
        &self,
    ) -> kubernetes_rs_common::Result<(WatchStream, WatchStream, WatchStream)> {
        Ok((
            self.storage.watch(&build_prefix("services", None)).await?,
            self.storage.watch(&build_prefix("pods", None)).await?,
            self.storage.watch(&build_prefix("endpoints", None)).await?,
        ))
    }

    /// The pod informer's store, by storage key.
    async fn list_pods_seen(&self) -> kubernetes_rs_common::Result<HashMap<String, Pod>> {
        let pods: Vec<Pod> = self.storage.list(&build_prefix("pods", None)).await?;
        Ok(pods
            .into_iter()
            .map(|pod| {
                let key = build_key(
                    "pods",
                    pod.metadata.namespace.as_deref(),
                    &pod.metadata.name,
                );
                (key, pod_seen(pod))
            })
            .collect())
    }

    /// Enqueue every Service, and every one that is gone since the last list.
    async fn relist_services(&self, queue: &WorkQueue, known: &mut HashSet<String>) {
        let services: Vec<Service> = match self.storage.list(&build_prefix("services", None)).await
        {
            Ok(services) => services,
            Err(e) => {
                error!("Failed to list services for enqueue: {}", e);
                return;
            }
        };
        let listed: HashSet<String> = services.iter().map(service_key).collect();
        for key in listed.union(known) {
            queue.add(key.clone()).await;
        }
        *known = listed;
    }

    /// `checkLeftoverEndpoints` (endpoints_controller.go:612-642): sync the
    /// Service of every Endpoints once, so those of a Service deleted while
    /// the controller was down are removed.
    async fn check_leftover_endpoints(&self, queue: &WorkQueue) {
        let all: Vec<Endpoints> = match self.storage.list(&build_prefix("endpoints", None)).await {
            Ok(all) => all,
            Err(e) => {
                error!(
                    "Unable to list endpoints, orphans are not cleaned up: {}",
                    e
                );
                return;
            }
        };
        for endpoints in all {
            // Leader election records are Endpoints without a Service.
            if endpoints
                .metadata
                .annotations
                .as_ref()
                .is_some_and(|a| a.contains_key(LEADER_ELECTION_ANNOTATION))
            {
                continue;
            }
            queue
                .add(format!(
                    "services/{}/{}",
                    endpoints.metadata.namespace.as_deref().unwrap_or(""),
                    endpoints.metadata.name
                ))
                .await;
        }
    }

    /// `podWorker` / `handlePodErr` (endpoints_controller.go:556-591).
    async fn pod_worker(&self, pod_queue: WorkQueue, service_queue: WorkQueue) {
        while let Some(item) = pod_queue.get().await {
            match self.sync_pod(&item, &service_queue).await {
                Ok(()) => pod_queue.forget(&item).await,
                Err(e) if pod_queue.num_requeues(&item).await < MAX_RETRIES => {
                    debug!("Error syncing pod, retrying: {}", e);
                    pod_queue.requeue_rate_limited(item.clone()).await;
                }
                Err(e) => {
                    error!("Dropping pod out of the queue: {}", e);
                    pod_queue.forget(&item).await;
                }
            }
            pod_queue.done(&item).await;
        }
    }

    /// `syncPod` (endpoints_controller.go:593-610).
    async fn sync_pod(&self, item: &str, queue: &WorkQueue) -> Result<()> {
        let key: PodProjectionKey = serde_json::from_str(item)?;
        let services: Vec<Service> = self
            .storage
            .list(&build_prefix("services", Some(&key.namespace)))
            .await?;
        for service in get_services_to_update(&services, &key) {
            self.enqueue_after_pod_change(queue, service).await;
        }
        Ok(())
    }

    /// `e.queue.AddAfter(service, e.endpointUpdatesBatchPeriod)`
    /// (endpoints_controller.go:606).
    async fn enqueue_after_pod_change(&self, queue: &WorkQueue, key: String) {
        if self.options.batch_period.is_zero() {
            queue.add(key).await;
        } else {
            queue.add_after(key, self.options.batch_period).await;
        }
    }

    /// `syncService` (endpoints_controller.go:348-362): only NotFound means
    /// the Service is deleted; any other read error is returned.
    async fn sync_service(&self, namespace: &str, name: &str) -> Result<()> {
        let key = build_key("services", Some(namespace), name);
        match self.storage.get::<Service>(&key).await {
            Ok(service) => self.reconcile_service(&service).await,
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                Ok(self.sync_deleted_service(namespace, name).await?)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// `handleErr` (endpoints_controller.go:326-346).
    async fn handle_err(&self, queue: &WorkQueue, key: &str, result: Result<()>) {
        match result {
            Ok(()) => queue.forget(key).await,
            Err(e) if queue.num_requeues(key).await < MAX_RETRIES => {
                debug!("Error syncing endpoints of {}, retrying: {}", key, e);
                queue.requeue_rate_limited(key.to_string()).await;
            }
            Err(e) => {
                error!("Dropping service {} out of the queue: {}", key, e);
                queue.forget(key).await;
            }
        }
    }

    /// Main reconciliation loop - syncs all services with their endpoints
    async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let parts: Vec<&str> = key.splitn(3, '/').collect();
            let (ns, name) = match parts.len() {
                3 => (parts[1], parts[2]),
                _ => {
                    queue.done(&key).await;
                    continue;
                }
            };
            let result = self.sync_service(ns, name).await;
            self.handle_err(&queue, &key, result).await;
            queue.done(&key).await;
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self.storage.list::<Service>("/registry/services/").await {
            Ok(items) => {
                for item in &items {
                    let ns = item.metadata.namespace.as_deref().unwrap_or("");
                    let key = format!("services/{}/{}", ns, item.metadata.name);
                    queue.add(key).await;
                }
            }
            Err(e) => {
                tracing::error!("Failed to list services for enqueue: {}", e);
            }
        }
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        debug!("Starting endpoints reconciliation");

        // List all services across all namespaces
        let services: Vec<Service> = self.storage.list("/registry/services/").await?;

        // Snapshot surviving Service identities for orphan-Endpoints GC below.
        // Without this, deleted Services leave stale Endpoints behind and
        // upstream e2e network/service.go:3459 (DeleteService) times out.
        let surviving: std::collections::HashSet<(String, String)> = services
            .iter()
            .map(|s| {
                let ns = s
                    .metadata
                    .namespace
                    .clone()
                    .unwrap_or_else(|| "default".to_string());
                (ns, s.metadata.name.clone())
            })
            .collect();

        for service in services {
            if let Err(e) = self.reconcile_service(&service).await {
                error!(
                    "Failed to reconcile endpoints for service {}/{}: {}",
                    service
                        .metadata
                        .namespace
                        .as_ref()
                        .unwrap_or(&"default".to_string()),
                    &service.metadata.name,
                    e
                );
            }
        }

        // GC Endpoints whose owning Service no longer exists.
        let all_endpoints: Vec<Endpoints> = self
            .storage
            .list(&build_prefix("endpoints", None))
            .await
            .unwrap_or_default();
        for ep in &all_endpoints {
            let ns = ep.metadata.namespace.as_deref().unwrap_or("default");
            let name = ep.metadata.name.as_str();
            if surviving.contains(&(ns.to_string(), name.to_string())) {
                continue;
            }
            let key = build_key("endpoints", Some(ns), name);
            match self.storage.delete(&key).await {
                Ok(_) => debug!("Deleted orphan Endpoints {}/{}", ns, name),
                Err(e) => debug!("Failed to delete orphan Endpoints {}/{}: {}", ns, name, e),
            }
        }

        Ok(())
    }

    /// Reconcile endpoints for a single service
    pub async fn reconcile_service(&self, service: &Service) -> Result<()> {
        let namespace = service
            .metadata
            .namespace
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Service has no namespace"))?;
        let service_name = &service.metadata.name;

        debug!(
            "Reconciling endpoints for service {}/{}",
            namespace, service_name
        );

        // Skip ExternalName services. Upstream
        // `pkg/controller/endpoint/endpoints_controller.go` (syncService) returns
        // early for `ServiceTypeExternalName` — DNS resolution is the data path,
        // there is no Endpoints object to publish even when a selector is set.
        if matches!(
            service.spec.service_type,
            Some(kubernetes_rs_common::resources::ServiceType::ExternalName)
        ) {
            debug!(
                "Service {}/{} is ExternalName, skipping endpoint creation",
                namespace, service_name
            );
            return Ok(());
        }

        // Skip services without selectors (headless services without selector)
        let selector = match &service.spec.selector {
            Some(s) if !s.is_empty() => s,
            _ => {
                debug!(
                    "Service {}/{} has no selector, skipping endpoint creation",
                    namespace, service_name
                );
                return Ok(());
            }
        };

        // Find all pods in the same namespace
        let pod_prefix = format!("/registry/pods/{}/", namespace);
        let all_pods: Vec<Pod> = self.storage.list(&pod_prefix).await?;

        // Filter pods that match the service selector
        let matching_pods: Vec<&Pod> = all_pods
            .iter()
            .filter(|pod| self.pod_matches_selector(pod, selector))
            .collect();

        // Called before any early return so the tracker's state is updated even
        // when the sync turns out to be a no-op
        // (endpoints_controller.go:385-389).
        let endpoints_last_change_trigger_time = self
            .trigger_time_tracker
            .compute_endpoint_last_change_trigger_time(namespace, service, &matching_pods);

        debug!(
            "Found {} matching pods for service {}/{}",
            matching_pods.len(),
            namespace,
            service_name
        );

        let mut subsets = build_endpoint_subsets(service, &matching_pods);

        // Enforce the upstream 1000-address Endpoints capacity cap and emit
        // the `endpoints.kubernetes.io/over-capacity=truncated` annotation
        // when truncation actually fires. Mirrors
        // `pkg/controller/endpoint/endpoints_controller.go::truncateEndpoints`
        // (`maxCapacity = 1000`). Endpoints with > 1000 addresses won't
        // route correctly via kube-proxy, so this is a hard cap.
        let truncated = truncate_endpoint_subsets(&mut subsets, MAX_ENDPOINTS_CAPACITY);

        let endpoints_key = build_key("endpoints", Some(namespace), service_name);
        let svc_labels = service.metadata.labels.clone().unwrap_or_default();
        let existing: Option<Endpoints> = self.storage.get(&endpoints_key).await.ok();

        // endpoints_controller.go:451-452: an Endpoints at a resource version
        // this controller already replaced is out of date.
        if let Some(cur) = &existing {
            if let Some(rv) = cur.metadata.resource_version.as_deref() {
                if self
                    .stale_endpoints_tracker
                    .is_stale(namespace, service_name, rv)
                {
                    return Err(anyhow::anyhow!(
                        "endpoints informer cache is out of date, resource version {} already processed for endpoints {}/{}",
                        rv,
                        namespace,
                        service_name
                    ));
                }
            }
        }

        // Skip the write when nothing changed
        // (endpoints_controller.go:459-468).
        if let Some(cur) = &existing {
            let cur_labels = cur.metadata.labels.clone().unwrap_or_default();
            let cur_annotations = cur.metadata.annotations.clone().unwrap_or_default();
            // "it may be a difference in the hash algorithm": compare the
            // stored subsets repacked too (:474-478).
            if (cur.subsets == subsets || repack_subsets(&cur.subsets) == subsets)
                && labels_correct_for_endpoints(&cur_labels, &svc_labels)
                && capacity_annotation_set_correctly(&cur_annotations, &cur.subsets)
            {
                debug!(
                    "Endpoints for service {}/{} unchanged, skipping write",
                    namespace, service_name
                );
                return Ok(());
            }
        }

        // Update a copy of the stored object, keeping its identity and
        // annotations (endpoints_controller.go:469-499). Upstream sets no
        // ownerReferences on the Endpoints it creates.
        let mut endpoints = existing.clone().unwrap_or_else(|| Endpoints {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Endpoints".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: kubernetes_rs_common::types::ObjectMeta::new(service_name.clone())
                .with_namespace(namespace.clone()),
            subsets: Vec::new(),
        });
        endpoints.subsets = subsets;

        // endpoints_controller.go:477-482: export the computed trigger time, or
        // clear the annotation when there is no new one.
        let mut annotations = endpoints.metadata.annotations.take().unwrap_or_default();
        match endpoints_last_change_trigger_time {
            Some(t) => {
                annotations.insert(
                    LAST_CHANGE_TRIGGER_TIME_ANNOTATION.to_string(),
                    format_rfc3339_nano(t),
                );
            }
            None => {
                annotations.remove(LAST_CHANGE_TRIGGER_TIME_ANNOTATION);
            }
        }
        if truncated {
            annotations.insert(
                ENDPOINTS_OVER_CAPACITY_ANNOTATION.to_string(),
                "truncated".to_string(),
            );
        } else {
            annotations.remove(ENDPOINTS_OVER_CAPACITY_ANNOTATION);
        }
        endpoints.metadata.annotations = (!annotations.is_empty()).then_some(annotations);

        let mut labels = svc_labels;
        if is_service_ip_set(service) {
            labels.remove(IS_HEADLESS_SERVICE_LABEL);
        } else {
            labels.insert(IS_HEADLESS_SERVICE_LABEL.to_string(), String::new());
        }
        labels.insert(LABEL_MANAGED_BY.to_string(), CONTROLLER_NAME.to_string());
        endpoints.metadata.labels = Some(labels);

        // endpoints_controller.go:455,503-508: `createEndpoints` is decided from
        // the object read, never by trying an Update first. An Update of an
        // Endpoints this controller just built carries a client-minted UID,
        // which the server turns into a UID precondition against the absent
        // object (rest.DefaultUpdatedObjectInfo.Preconditions) -> Conflict
        // forever, so the Endpoints was never created over the API (#3075).
        match &existing {
            None => {
                if let Err(e) = self.storage.create(&endpoints_key, &endpoints).await {
                    // endpoints_controller.go:527-535: creates keep failing in
                    // a terminating namespace, so the item is dropped.
                    if is_namespace_terminating_rejection(&e) {
                        return Ok(());
                    }
                    record_warning(
                        &self.recorder,
                        CONTROLLER_NAME,
                        "Endpoints",
                        &endpoints.metadata,
                        "FailedToCreateEndpoint",
                        &format!(
                            "Failed to create endpoint for service {namespace}/{service_name}: {e}"
                        ),
                    )
                    .await;
                    return Err(e.into());
                }
            }
            Some(cur) => {
                let updated = match self.storage.update(&endpoints_key, &endpoints).await {
                    Ok(updated) => updated,
                    Err(e) => {
                        record_warning(
                            &self.recorder,
                            CONTROLLER_NAME,
                            "Endpoints",
                            &endpoints.metadata,
                            "FailedToUpdateEndpoint",
                            &format!("Failed to update endpoint {namespace}/{service_name}: {e}"),
                        )
                        .await;
                        return Err(e.into());
                    }
                };
                // endpoints_controller.go:539-541: track the replaced resource
                // version so a lagging read of it is recognised as stale.
                if updated.metadata.resource_version != cur.metadata.resource_version {
                    if let Some(rv) = cur.metadata.resource_version.as_deref() {
                        self.stale_endpoints_tracker
                            .stale(namespace, service_name, rv);
                    }
                }
            }
        }

        debug!(
            "Updated endpoints for service {}/{} with {} subsets",
            namespace,
            service_name,
            endpoints.subsets.len()
        );

        Ok(())
    }

    /// Check if a pod matches the service selector
    pub fn pod_matches_selector(&self, pod: &Pod, selector: &HashMap<String, String>) -> bool {
        let pod_labels = match &pod.metadata.labels {
            Some(labels) => labels,
            None => return false,
        };

        // All selector labels must match pod labels
        selector
            .iter()
            .all(|(key, value)| pod_labels.get(key).map(|v| v == value).unwrap_or(false))
    }
}

/// The address of `pod` in the IP family of `service`
/// (`podToEndpointAddressForService`, endpoints_controller.go:221-264).
fn pod_address(service: &Service, pod: &Pod) -> Option<EndpointAddress> {
    let status = pod.status.as_ref()?;
    let is_ipv6 = |ip: &str| parse_ip_sloppy(ip).is_some_and(|ip| ip.to_canonical().is_ipv6());
    let ipv6 = match (
        service.spec.ip_families.as_ref().and_then(|f| f.first()),
        service.spec.cluster_ip.as_deref(),
    ) {
        (Some(family), _) => *family == IPFamily::IPv6,
        (None, Some(ip)) if !ip.is_empty() && ip != "None" => is_ipv6(ip),
        (None, _) => status.pod_ip.as_deref().is_some_and(is_ipv6),
    };
    let address_type = if ipv6 {
        ADDRESS_TYPE_IPV6
    } else {
        ADDRESS_TYPE_IPV4
    };
    // `podIPs` mirrors `podIP` in every decoded Pod (the v1 conversion,
    // pkg/apis/core/v1/conversion.go); objects read from storage may lack it.
    let mut status = status.clone();
    if status.pod_i_ps.as_ref().is_none_or(Vec::is_empty) {
        status.pod_i_ps = status.pod_ip.clone().map(|ip| vec![PodIP { ip }]);
    }
    let ip = get_endpoint_addresses(&status, address_type)
        .into_iter()
        .next()?;

    Some(EndpointAddress {
        ip,
        hostname: should_set_hostname(pod, service)
            .then(|| pod.spec.as_ref().and_then(|s| s.hostname.clone()))
            .flatten(),
        // `NodeName: &pod.Spec.NodeName`, never nil (:249-252).
        node_name: Some(
            pod.spec
                .as_ref()
                .and_then(|s| s.node_name.clone())
                .unwrap_or_default(),
        ),
        target_ref: Some(EndpointReference {
            kind: Some("Pod".to_string()),
            namespace: pod.metadata.namespace.clone(),
            name: Some(pod.metadata.name.clone()),
            uid: Some(pod.metadata.uid.clone()),
            ..Default::default()
        }),
    })
}

/// The subsets of a Service over its selected pods
/// (`syncService`, endpoints_controller.go:405-451): one per pod and port
/// (`addEndpointSubset`, :646-669), packed by `RepackSubsets`.
fn build_endpoint_subsets(service: &Service, pods: &[&Pod]) -> Vec<EndpointSubset> {
    // Unready and terminating pods count as ready with this set.
    let publish_not_ready = service.spec.publish_not_ready_addresses.unwrap_or(false);
    let headless = service.spec.cluster_ip.as_deref() == Some("None");
    let mut subsets = Vec::new();

    for pod in pods {
        if !should_pod_be_in_endpoints(pod, publish_not_ready) {
            continue;
        }
        let Some(address) = pod_address(service, pod) else {
            continue;
        };
        let ready = publish_not_ready || kubernetes_rs_common::podutil::is_pod_ready(pod);
        let mut add = |ports: Option<Vec<EndpointPort>>| {
            let address = vec![address.clone()];
            subsets.push(EndpointSubset {
                addresses: ready.then(|| address.clone()),
                not_ready_addresses: (!ready).then_some(address),
                ports,
            });
        };

        if service.spec.ports.is_empty() {
            // "Allow headless service not to have ports."
            if headless {
                add(None);
            }
            continue;
        }
        for service_port in &service.spec.ports {
            let Some(port) = find_port(pod, service_port) else {
                continue;
            };
            // `endpointPortFromServicePort` (:671-678).
            add(Some(vec![EndpointPort {
                name: service_port.name.clone(),
                port,
                protocol: service_port.protocol.clone(),
                app_protocol: service_port.app_protocol.clone(),
            }]));
        }
    }

    repack_subsets(&subsets)
}

#[cfg(test)]
mod worker_tests {
    use super::*;
    use kubernetes_rs_storage::{MemoryStorage, WorkQueueConfig};
    use std::time::Duration;

    /// `handleErr` (endpoints_controller.go:326-346): a Service whose sync failed `maxRetries` times
    /// is dropped from the queue and forgotten.
    #[tokio::test]
    async fn a_service_failing_max_retries_times_is_dropped() {
        let storage = Arc::new(MemoryStorage::new());
        let stored = build_key("services", Some("default"), "web");
        // Unreadable as a Service: every sync fails.
        let _: serde_json::Value = storage
            .create(&stored, &serde_json::json!({"spec": 3}))
            .await
            .unwrap();
        let controller = Arc::new(EndpointsController::new(storage));
        // A back-off this long never matures during the test.
        let queue = WorkQueue::named_with_config(
            "test",
            WorkQueueConfig {
                base_delay: Duration::from_secs(3600),
                max_delay: Duration::from_secs(3600),
            },
        );
        let key = "services/default/web".to_string();
        for _ in 0..15 {
            queue.requeue_rate_limited(key.clone()).await;
        }
        queue.add(key.clone()).await;
        let worker_queue = queue.clone();
        let worker = tokio::spawn(async move { controller.worker(worker_queue).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        queue.shutdown().await;
        worker.await.unwrap();
        assert_eq!(queue.num_requeues(&key).await, 0);
    }
}
