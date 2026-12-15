//! The custom-metrics provider's RESTMapper over the served discovery. Moved
//! out of `handlers/custom_metrics.rs` because `ApiServerState` and the
//! owner-references admission plugin hold it.

use async_trait::async_trait;
use kubernetes_rs_discovery::deferred_restmapper::{
    DeferredRestMapper, DiscoveryClient, MemCacheClient, RESET_PERIOD,
};
use kubernetes_rs_discovery::restmapper::{served_group_resources, ApiGroupResources, MapperError};
use kubernetes_rs_storage::{build_prefix, Storage, StorageBackend};
use std::sync::Arc;

/// The provider's RESTMapper: `restmapper.NewDiscoveryRESTMapper` over the
/// served discovery (`pkg/dynamicmapper/mapper.go:65-78`
/// `RegenerateMappings`), here the built-in groups plus the groups of the
/// established CustomResourceDefinitions.
///
/// One mapper per process, kept in [`ApiServerState`], with the
/// invalidate-and-retry-on-miss and the periodic `Reset` of the
/// `DeferredDiscoveryRESTMapper` (see `kubernetes_rs_discovery::
/// deferred_restmapper`); upstream regenerates it on an interval likewise
/// (`pkg/dynamicmapper/mapper.go:56-78`).
pub type ServedRestMapper = DeferredRestMapper<MemCacheClient<StorageDiscovery>>;

/// The discovery the apiserver serves: the built-in groups plus the groups
/// of the CustomResourceDefinitions in storage.
pub struct StorageDiscovery {
    storage: Arc<StorageBackend>,
}

#[async_trait]
impl DiscoveryClient for StorageDiscovery {
    async fn group_resources(&self) -> std::result::Result<Vec<ApiGroupResources>, MapperError> {
        let crds: Vec<serde_json::Value> = self
            .storage
            .as_ref()
            .list(&build_prefix("customresourcedefinitions", None))
            .await
            .map_err(|e| MapperError::Other(e.to_string()))?;
        Ok(served_group_resources(&crds))
    }
}

/// `NewDeferredDiscoveryRESTMapper(NewMemCacheClient(discovery))`.
pub fn new_served_rest_mapper(storage: Arc<StorageBackend>) -> Arc<ServedRestMapper> {
    Arc::new(DeferredRestMapper::new(Arc::new(MemCacheClient::new(
        Arc::new(StorageDiscovery { storage }),
    ))))
}

/// `go wait.Until(restMapper.Reset, 30*time.Second, ctx.Done())`
/// (controllermanager.go:516-519). The loop ends when the mapper is dropped,
/// the analogue of `ctx.Done()`.
pub fn spawn_periodic_reset(mapper: &Arc<ServedRestMapper>) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let weak = Arc::downgrade(mapper);
    handle.spawn(async move {
        let mut tick = tokio::time::interval(RESET_PERIOD);
        tick.tick().await;
        loop {
            tick.tick().await;
            match weak.upgrade() {
                Some(m) => m.reset().await,
                None => return,
            }
        }
    });
}
