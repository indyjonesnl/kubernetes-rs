//! The kubelet's `nodeLister` (`pkg/kubelet/kubelet.go:467-480`,
//! release-1.35): a cache of the kubelet's own Node, which
//! `kubeletVolumeHost.GetAttachedVolumesFromNodeStatus`
//! (`pkg/kubelet/volume_host.go:280-293`) reads.
//!
//! Upstream backs it with an informer selecting `metadata.name=<node>`. As for
//! [`CsiDriverLister`](crate::volume_plugins::csi_driver_lister), the same
//! shape here is a store kept current by an initial read and a storage watch.

use kubernetes_rs_common::resources::Node;
use kubernetes_rs_storage::{build_key, Storage, WatchEvent};
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// Cheap-to-clone handle on the cached Node.
#[derive(Clone, Default)]
pub(crate) struct NodeLister {
    node: Arc<RwLock<Option<Node>>>,
}

impl NodeLister {
    /// `nodeLister.Get`: `None` while the Node is not cached.
    pub(crate) fn get(&self) -> Option<Node> {
        self.node.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn set(&self, node: Option<Node>) {
        *self.node.write().unwrap_or_else(|e| e.into_inner()) = node;
    }

    /// Keep the cache current: read the Node, then watch it from the version
    /// read, as a reflector lists then watches. Never returns.
    pub(crate) async fn run<S: Storage>(&self, storage: Arc<S>, node_name: String) {
        use futures::StreamExt;
        let key = build_key("nodes", None, &node_name);
        loop {
            let watched = async {
                let node = match storage.get::<Node>(&key).await {
                    Ok(node) => node,
                    Err(kubernetes_rs_common::Error::NotFound(_)) => {
                        self.set(None);
                        return Ok(());
                    }
                    Err(e) => return Err(e),
                };
                let revision = node
                    .metadata
                    .resource_version
                    .as_deref()
                    .and_then(|rv| rv.parse().ok())
                    .unwrap_or_default();
                self.set(Some(node));
                let mut stream = storage.watch_object_from_revision(&key, revision).await?;
                while let Some(event) = stream.next().await {
                    self.apply(event?);
                }
                Ok::<(), kubernetes_rs_common::Error>(())
            };
            if let Err(e) = watched.await {
                tracing::debug!("Node lister: {e}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn apply(&self, event: WatchEvent) {
        let (deleted, object) = match event {
            WatchEvent::Added(_, object) | WatchEvent::Modified(_, object) => (false, object),
            WatchEvent::Deleted(_, object) => (true, object),
        };
        if deleted {
            self.set(None);
        } else if let Ok(node) = serde_json::from_str::<Node>(&object) {
            self.set(Some(node));
        }
    }
}
