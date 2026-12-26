//! The kubelet's `serviceLister` and `serviceHasSynced`
//! (`pkg/kubelet/kubelet.go:534-549`, release-1.35): a cache of every Service
//! with a cluster IP field, which `makeEnvironmentVariables` reads. Reading the
//! cache never fails; until the first list it is empty.
//!
//! Upstream backs it with an informer. As for
//! [`CsiDriverLister`](crate::volume_plugins::csi_driver_lister), the same
//! shape here is a store kept current by a storage watch with an initial list.

use kubernetes_rs_common::resources::Service;
use kubernetes_rs_storage::{build_prefix, Storage, WatchEvent};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

#[derive(Default)]
struct Inner {
    /// Keyed by namespace and name.
    services: RwLock<HashMap<(String, String), Service>>,
    synced: AtomicBool,
}

/// Cheap-to-clone handle on the shared Service store.
#[derive(Clone, Default)]
pub struct ServiceLister {
    inner: Arc<Inner>,
}

fn key(service: &Service) -> (String, String) {
    (
        service.metadata.namespace.clone().unwrap_or_default(),
        service.metadata.name.clone(),
    )
}

/// The informer's `spec.clusterIP!=None` field selector.
fn selected(service: &Service) -> bool {
    service.spec.cluster_ip.as_deref() != Some("None")
}

impl ServiceLister {
    pub fn has_synced(&self) -> bool {
        self.inner.synced.load(Ordering::SeqCst)
    }

    /// The cached Services of one namespace.
    pub fn list(&self, namespace: &str) -> Vec<Service> {
        let services = self
            .inner
            .services
            .read()
            .unwrap_or_else(|e| e.into_inner());
        services
            .iter()
            .filter(|((ns, _), _)| ns == namespace)
            .map(|(_, service)| service.clone())
            .collect()
    }

    /// Keep the store current: watch, then list (an event in between is
    /// replayed), and mark synced after the first list. Never returns.
    pub async fn run<S: Storage>(&self, storage: Arc<S>) {
        use futures::StreamExt;
        let prefix = build_prefix("services", None);
        loop {
            let watched = async {
                let mut stream = storage.watch(&prefix).await?;
                let list = storage.list::<Service>(&prefix).await?;
                *self
                    .inner
                    .services
                    .write()
                    .unwrap_or_else(|e| e.into_inner()) = list
                    .into_iter()
                    .filter(selected)
                    .map(|service| (key(&service), service))
                    .collect();
                self.inner.synced.store(true, Ordering::SeqCst);
                while let Some(event) = stream.next().await {
                    self.apply(event?);
                }
                Ok::<(), kubernetes_rs_common::Error>(())
            };
            if let Err(e) = watched.await {
                tracing::debug!("Service lister: {e}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn apply(&self, event: WatchEvent) {
        let (deleted, object) = match event {
            WatchEvent::Added(_, object) | WatchEvent::Modified(_, object) => (false, object),
            WatchEvent::Deleted(_, object) => (true, object),
        };
        let Ok(service) = serde_json::from_str::<Service>(&object) else {
            return;
        };
        let mut services = self
            .inner
            .services
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if deleted || !selected(&service) {
            services.remove(&key(&service));
        } else {
            services.insert(key(&service), service);
        }
    }
}
