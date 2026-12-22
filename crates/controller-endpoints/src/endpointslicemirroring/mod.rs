//! The EndpointSlice mirroring controller
//! (`endpointslice-mirroring-controller`): mirrors the custom Endpoints of
//! selector-less Services to EndpointSlices.
//!
//! Port of pkg/controller/endpointslicemirroring. The shared informers are
//! stood in for by one watch per resource plus the little state each update or
//! delete handler compares against. `EndpointSliceTracker.StaleSlices` is not
//! consulted: slices are read from storage, not from a lagging cache.

pub mod events;
pub mod metrics;
pub mod reconciler;
pub mod utils;

use crate::endpointslice_tracker::EndpointSliceTracker;
use anyhow::Result;
use futures::StreamExt;
use kubernetes_rs_common::resources::{EndpointSlice, Endpoints, Service};
use kubernetes_rs_controller_core::resync_period;
use kubernetes_rs_storage::{
    build_key, build_prefix, Storage, WatchEvent, WorkQueue, WorkQueueConfig,
};
use reconciler::Reconciler;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracing::{error, info};
pub use utils::CONTROLLER_NAME;
use utils::{endpoints_controller_key, managed_by_controller, service_name_label, should_mirror};

/// `maxRetries`: how often a failing Endpoints is retried before it is dropped.
const MAX_RETRIES: u32 = 15;
/// `defaultSyncBackOff`.
const DEFAULT_SYNC_BACK_OFF: Duration = Duration::from_secs(1);
/// `maxSyncBackOff`.
const MAX_SYNC_BACK_OFF: Duration = Duration::from_secs(100);

/// `EndpointSliceMirroringControllerConfiguration`; the defaults are
/// pkg/controller/endpointslicemirroring/config/v1alpha1/defaults.go.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Options {
    /// `--mirroring-concurrent-service-endpoint-syncs`.
    pub concurrent_syncs: usize,
    /// `--mirroring-max-endpoints-per-subset`.
    pub max_endpoints_per_subset: usize,
    /// `--mirroring-endpointslice-updates-batch-period`: the delay of syncs
    /// triggered by EndpointSlice changes.
    pub batch_period: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            concurrent_syncs: 5,
            max_endpoints_per_subset: 1000,
            batch_period: Duration::ZERO,
        }
    }
}

/// What the informers' indexers remember between events.
#[derive(Default)]
struct Indexer {
    /// Endpoints key -> `shouldMirror`.
    endpoints: HashMap<String, bool>,
    /// Service key -> "has a nil selector".
    services: HashMap<String, bool>,
    /// Slice key -> the slice without its endpoints.
    slices: HashMap<String, EndpointSlice>,
}

#[derive(Clone, Copy)]
enum Resource {
    Endpoints,
    Services,
    EndpointSlices,
}

impl Resource {
    const ALL: [Resource; 3] = [
        Resource::Endpoints,
        Resource::Services,
        Resource::EndpointSlices,
    ];

    fn prefix(self) -> String {
        build_prefix(
            match self {
                Resource::Endpoints => "endpoints",
                Resource::Services => "services",
                Resource::EndpointSlices => "endpointslices",
            },
            None,
        )
    }
}

/// `namespace/name` of a storage key.
fn object_key(storage_key: &str) -> Option<String> {
    let mut parts = storage_key.rsplit('/');
    let (name, namespace) = (parts.next()?, parts.next()?);
    Some(format!("{namespace}/{name}"))
}

/// `Controller`.
pub struct EndpointSliceMirroringController<S: Storage> {
    storage: Arc<S>,
    options: Options,
    tracker: Arc<EndpointSliceTracker>,
    reconciler: Reconciler<S>,
    queue: WorkQueue,
    indexer: tokio::sync::Mutex<Indexer>,
}

impl<S: Storage + 'static> EndpointSliceMirroringController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self::with_options(storage, Options::default())
    }

    /// `NewController`.
    pub fn with_options(storage: Arc<S>, options: Options) -> Self {
        let tracker = Arc::new(EndpointSliceTracker::new());
        Self {
            reconciler: Reconciler::new(
                Arc::clone(&storage),
                Arc::clone(&tracker),
                options.max_endpoints_per_subset,
            ),
            storage,
            options,
            tracker,
            queue: WorkQueue::named_with_config(
                "endpoint_slice_mirroring",
                WorkQueueConfig {
                    base_delay: DEFAULT_SYNC_BACK_OFF,
                    max_delay: MAX_SYNC_BACK_OFF,
                    min_reprocess_interval: Duration::ZERO,
                },
            ),
            indexer: Default::default(),
        }
    }

    /// `Run`. Dropping the future stops the workers.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        info!("Starting EndpointSliceMirroring controller");
        let mut workers = JoinSet::new();
        for _ in 0..self.options.concurrent_syncs.max(1) {
            let controller = Arc::clone(&self);
            workers.spawn(async move { controller.worker().await });
        }

        let resync = resync_period();
        loop {
            if let Err(e) = self.watch_until_broken(resync).await {
                error!("EndpointSliceMirroring watch failed: {e}, retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }

    /// One round of the informers: watch, list, then deliver events until a
    /// watch breaks.
    async fn watch_until_broken(&self, resync: Duration) -> Result<()> {
        let mut watches = Vec::new();
        for resource in Resource::ALL {
            let watch = self.storage.watch(&resource.prefix()).await?;
            watches.push(watch.map(move |event| (resource, event)).boxed());
        }
        self.relist().await?;
        let mut events = futures::stream::select_all(watches);
        let mut resync = tokio::time::interval(resync);
        resync.tick().await;
        loop {
            tokio::select! {
                next = events.next() => match next {
                    Some((resource, event)) => self.handle(resource, event?).await,
                    None => return Ok(()),
                },
                _ = resync.tick() => self.relist().await?,
            }
        }
    }

    /// A LIST of the three resources, delivered as the events a shared informer
    /// makes of it: adds, updates of what is known, and deletes of what is gone.
    async fn relist(&self) -> Result<()> {
        let endpoints: Vec<Endpoints> = self.storage.list(&Resource::Endpoints.prefix()).await?;
        let services: Vec<Service> = self.storage.list(&Resource::Services.prefix()).await?;
        let slices: Vec<EndpointSlice> = self
            .storage
            .list(&Resource::EndpointSlices.prefix())
            .await?;

        let key = |namespace: &Option<String>, name: &str| {
            format!("{}/{}", namespace.as_deref().unwrap_or_default(), name)
        };
        let endpoints: HashMap<_, _> = endpoints
            .into_iter()
            .map(|o| (key(&o.metadata.namespace, &o.metadata.name), o))
            .collect();
        let services: HashMap<_, _> = services
            .into_iter()
            .map(|o| (key(&o.metadata.namespace, &o.metadata.name), o))
            .collect();
        let slices: HashMap<_, _> = slices
            .into_iter()
            .map(|o| (key(&o.metadata.namespace, &o.metadata.name), o))
            .collect();

        let mut indexer = self.indexer.lock().await;
        let gone: Vec<String> = indexer
            .endpoints
            .keys()
            .filter(|k| !endpoints.contains_key(*k))
            .cloned()
            .collect();
        for key in gone {
            self.on_endpoints_delete(&mut indexer, key, None).await;
        }
        let gone: Vec<String> = indexer
            .services
            .keys()
            .filter(|k| !services.contains_key(*k))
            .cloned()
            .collect();
        for key in gone {
            self.on_service_delete(&mut indexer, key, None).await;
        }
        let gone: Vec<String> = indexer
            .slices
            .keys()
            .filter(|k| !slices.contains_key(*k))
            .cloned()
            .collect();
        for key in gone {
            self.on_endpoint_slice_delete(&mut indexer, key, None).await;
        }
        for (key, object) in services {
            self.on_service_upsert(&mut indexer, key, &object).await;
        }
        for (key, object) in slices {
            self.on_endpoint_slice_upsert(&mut indexer, key, object)
                .await;
        }
        for (key, object) in endpoints {
            self.on_endpoints_upsert(&mut indexer, key, &object).await;
        }
        Ok(())
    }

    async fn handle(&self, resource: Resource, event: WatchEvent) {
        let (storage_key, value, deleted) = match event {
            WatchEvent::Added(k, v) | WatchEvent::Modified(k, v) => (k, v, false),
            WatchEvent::Deleted(k, v) => (k, v, true),
        };
        let Some(key) = object_key(&storage_key) else {
            return;
        };
        let mut indexer = self.indexer.lock().await;
        match resource {
            Resource::Endpoints => {
                let object = serde_json::from_str::<Endpoints>(&value).ok();
                match (deleted, object) {
                    (true, object) => {
                        self.on_endpoints_delete(&mut indexer, key, object.as_ref())
                            .await
                    }
                    (false, Some(object)) => {
                        self.on_endpoints_upsert(&mut indexer, key, &object).await
                    }
                    (false, None) => error!("Cannot decode Endpoints {key}"),
                }
            }
            Resource::Services => {
                let object = serde_json::from_str::<Service>(&value).ok();
                match (deleted, object) {
                    (true, object) => {
                        self.on_service_delete(&mut indexer, key, object.as_ref())
                            .await
                    }
                    (false, Some(object)) => {
                        self.on_service_upsert(&mut indexer, key, &object).await
                    }
                    (false, None) => error!("Cannot decode Service {key}"),
                }
            }
            Resource::EndpointSlices => {
                let object = serde_json::from_str::<EndpointSlice>(&value).ok();
                match (deleted, object) {
                    (true, object) => {
                        self.on_endpoint_slice_delete(&mut indexer, key, object)
                            .await
                    }
                    (false, Some(object)) => {
                        self.on_endpoint_slice_upsert(&mut indexer, key, object)
                            .await
                    }
                    (false, None) => error!("Cannot decode EndpointSlice {key}"),
                }
            }
        }
    }

    /// `onEndpointsAdd` / `onEndpointsUpdate`.
    async fn on_endpoints_upsert(&self, indexer: &mut Indexer, key: String, object: &Endpoints) {
        let mirrored = should_mirror(object);
        let previous = indexer.endpoints.insert(key.clone(), mirrored);
        if mirrored || previous == Some(true) {
            self.queue.add(key).await;
        }
    }

    /// `onEndpointsDelete`.
    async fn on_endpoints_delete(
        &self,
        indexer: &mut Indexer,
        key: String,
        object: Option<&Endpoints>,
    ) {
        let previous = indexer.endpoints.remove(&key);
        if object.map(should_mirror).or(previous).unwrap_or(false) {
            self.queue.add(key).await;
        }
    }

    /// `onServiceAdd` / `onServiceUpdate`: a new selector-less Service, or a
    /// selector that appeared or went away.
    async fn on_service_upsert(&self, indexer: &mut Indexer, key: String, object: &Service) {
        let selectorless = object.spec.selector.is_none();
        let changed = match indexer.services.insert(key.clone(), selectorless) {
            None => selectorless,
            Some(previous) => previous != selectorless,
        };
        if changed {
            self.queue.add(key).await;
        }
    }

    /// `onServiceDelete`.
    async fn on_service_delete(
        &self,
        indexer: &mut Indexer,
        key: String,
        object: Option<&Service>,
    ) {
        let previous = indexer.services.remove(&key);
        let selectorless = object.map(|s| s.spec.selector.is_none()).or(previous);
        if selectorless.unwrap_or(false) {
            self.queue.add(key).await;
        }
    }

    /// `onEndpointSliceAdd` / `onEndpointSliceUpdate`.
    async fn on_endpoint_slice_upsert(
        &self,
        indexer: &mut Indexer,
        key: String,
        mut slice: EndpointSlice,
    ) {
        slice.endpoints = Vec::new();
        let ours = managed_by_controller(&slice);
        let previous = indexer.slices.insert(key, slice.clone());
        let changed = ours && self.tracker.should_sync(&slice);
        let Some(previous) = previous else {
            if changed {
                self.queue_endpoints_for_slice(&slice).await;
            }
            return;
        };
        // Generation does not change with labels, and a user may change the
        // service name label.
        if service_name_label(&slice) != service_name_label(&previous) {
            self.queue_endpoints_for_slice(&slice).await;
            self.queue_endpoints_for_slice(&previous).await;
            return;
        }
        if ours != managed_by_controller(&previous) || changed {
            self.queue_endpoints_for_slice(&slice).await;
        }
    }

    /// `onEndpointSliceDelete`: an unexpected deletion needs another sync.
    async fn on_endpoint_slice_delete(
        &self,
        indexer: &mut Indexer,
        key: String,
        object: Option<EndpointSlice>,
    ) {
        let previous = indexer.slices.remove(&key);
        let Some(slice) = object.or(previous) else {
            return;
        };
        if managed_by_controller(&slice)
            && self.tracker.has(&slice)
            && !self.tracker.handle_deletion(&slice)
        {
            self.queue_endpoints_for_slice(&slice).await;
        }
    }

    /// `queueEndpointsForEndpointSlice`.
    async fn queue_endpoints_for_slice(&self, slice: &EndpointSlice) {
        let Some(key) = endpoints_controller_key(slice) else {
            error!(
                "Couldn't get key for EndpointSlice {}: missing service name label",
                slice.metadata.name
            );
            return;
        };
        if self.options.batch_period.is_zero() {
            self.queue.add(key).await;
        } else {
            self.queue.add_after(key, self.options.batch_period).await;
        }
    }

    /// `worker` / `processNextWorkItem` / `handleErr`.
    async fn worker(&self) {
        while let Some(key) = self.queue.get().await {
            match self.sync_endpoints(&key).await {
                Ok(()) => self.queue.forget(&key).await,
                Err(e) if self.queue.num_requeues(&key).await < MAX_RETRIES => {
                    info!("Error mirroring EndpointSlices for Endpoints {key}, retrying: {e}");
                    self.queue.requeue_rate_limited(key.clone()).await;
                }
                Err(e) => {
                    error!("Retry budget exceeded, dropping Endpoints {key} out of the queue: {e}");
                    self.queue.forget(&key).await;
                }
            }
            self.queue.done(&key).await;
        }
    }

    /// `syncEndpoints` for a `namespace/name` key.
    pub async fn sync_endpoints(&self, key: &str) -> Result<()> {
        let started = Instant::now();
        let result = self.sync(key).await;
        metrics::ENDPOINTS_SYNC_DURATION
            .with_label_values::<&str>(&[])
            .observe(started.elapsed().as_secs_f64());
        result
    }

    async fn sync(&self, key: &str) -> Result<()> {
        let Some((namespace, name)) = key.split_once('/') else {
            anyhow::bail!("unexpected key format: {key:?}");
        };
        let endpoints_key = build_key("endpoints", Some(namespace), name);
        let endpoints: Endpoints = match self.storage.get(&endpoints_key).await {
            Ok(endpoints) => endpoints,
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                return self.delete_mirrored_slices(namespace, name).await;
            }
            Err(e) => return Err(e.into()),
        };
        if !should_mirror(&endpoints) {
            return self.delete_mirrored_slices(namespace, name).await;
        }
        let service_key = build_key("services", Some(namespace), name);
        let service: Service = match self.storage.get(&service_key).await {
            Ok(service) => service,
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                return self.delete_mirrored_slices(namespace, name).await;
            }
            Err(e) => return Err(e.into()),
        };
        // Any selector, an empty one too.
        if service.spec.selector.is_some() {
            return self.delete_mirrored_slices(namespace, name).await;
        }
        let slices = self.mirrored_slices(namespace, name).await?;
        self.reconciler.reconcile(&endpoints, slices).await
    }

    /// `deleteMirroredSlices`.
    async fn delete_mirrored_slices(&self, namespace: &str, name: &str) -> Result<()> {
        let slices = self.mirrored_slices(namespace, name).await?;
        self.tracker.delete_service(namespace, name);
        self.reconciler
            .delete_endpoints(namespace, name, slices)
            .await
    }

    /// `endpointSlicesMirroredForService`.
    pub async fn mirrored_slices(&self, namespace: &str, name: &str) -> Result<Vec<EndpointSlice>> {
        let mut slices: Vec<EndpointSlice> = self
            .storage
            .list(&build_prefix("endpointslices", Some(namespace)))
            .await?;
        slices.retain(|s| managed_by_controller(s) && service_name_label(s) == Some(name));
        Ok(slices)
    }
}
