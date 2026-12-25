//! `NodeTopologyConfig` (pkg/proxy/config/config.go `handleNodeEvent`): call
//! `OnTopologyChange` when the topology label of this node changes.
//!
//! The proxier's sync reads the labels itself and writes everything when the
//! zone differs from the last sync's (`needFullSync`,
//! pkg/proxy/iptables/proxier.go:625-633), so all that is left to do here is
//! to ask for that sync.

use std::sync::{Arc, Mutex};

use futures::stream::BoxStream;
use futures::StreamExt;
use kubernetes_rs_client::reflector::{ListWatch, WatchItem};
use kubernetes_rs_client::watch::WatchEvent as Event;
use kubernetes_rs_common::resources::Node;
use kubernetes_rs_storage::{Storage, WatchEvent, WatchStream};

use crate::informers::{Change, Handler};

/// `v1.LabelTopologyZone`.
const LABEL_TOPOLOGY_ZONE: &str = "topology.kubernetes.io/zone";

/// The api-server list path of this Node: the field selector of the
/// `NodeManager`'s informer (pkg/proxy/node.go:75-78).
pub(crate) fn node_list_path(node_name: &str) -> String {
    format!("/api/v1/nodes?fieldSelector=metadata.name%3D{node_name}")
}

/// The same informer over a direct storage backend. It has no selector and its
/// watches are recursive, so no watch names one object: the Node is read by
/// key, the collection watched and other Nodes' events dropped. The watch is
/// open before the read returns, so an update between the two is replayed.
pub(crate) struct NodeListWatch<S> {
    storage: Arc<S>,
    node_name: String,
    pending: Mutex<Option<WatchStream>>,
}

impl<S: Storage> NodeListWatch<S> {
    pub(crate) fn new(storage: Arc<S>, node_name: &str) -> Self {
        Self {
            storage,
            node_name: node_name.to_string(),
            pending: Mutex::new(None),
        }
    }

    fn key(&self) -> String {
        format!("/registry/nodes/{}", self.node_name)
    }
}

/// `None` for another Node's event.
fn node_event(
    node_name: &str,
    event: kubernetes_rs_common::Result<WatchEvent>,
) -> Option<anyhow::Result<(Event<Node>, Option<String>)>> {
    let decode = || {
        let (raw, wrap): (String, fn(Node) -> Event<Node>) = match event? {
            WatchEvent::Added(_, v) => (v, Event::Added),
            WatchEvent::Modified(_, v) => (v, Event::Modified),
            WatchEvent::Deleted(_, v) => (v, Event::Deleted),
        };
        let node: Node = serde_json::from_str(&raw)?;
        anyhow::Ok((node, wrap))
    };
    match decode() {
        Ok((node, _)) if node.metadata.name != node_name => None,
        Ok((node, wrap)) => {
            let rv = node.metadata.resource_version.clone();
            Some(Ok((wrap(node), rv)))
        }
        Err(e) => Some(Err(e)),
    }
}

#[async_trait::async_trait]
impl<S: Storage + Send + Sync + 'static> ListWatch<Node> for NodeListWatch<S> {
    async fn list(&self) -> anyhow::Result<(Vec<Node>, String)> {
        let watch = self.storage.watch("/registry/nodes/").await?;
        let items = match self.storage.get::<Node>(&self.key()).await {
            Ok(node) => vec![node],
            Err(kubernetes_rs_common::Error::NotFound(_)) => Vec::new(),
            Err(e) => return Err(e.into()),
        };
        *self.pending.lock().unwrap_or_else(|e| e.into_inner()) = Some(watch);
        Ok((items, "0".to_string()))
    }

    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Node>>> {
        let stream = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| anyhow::anyhow!("watch {} closed; re-listing", self.key()))?;
        Ok(stream
            .filter_map(move |event| async move { node_event(&self.node_name, event) })
            .boxed())
    }
}

pub(crate) struct NodeTopologyHandler<R: Fn() + Send + Sync> {
    /// `topologyLabels`: the zone label, empty at first (config.go:478), so a
    /// Node without one asks for nothing.
    zone: Mutex<Option<String>>,
    /// `Proxier.Sync`.
    request_sync: R,
}

impl<R: Fn() + Send + Sync> NodeTopologyHandler<R> {
    pub(crate) fn new(request_sync: R) -> Self {
        Self {
            zone: Mutex::new(None),
            request_sync,
        }
    }
}

impl<R: Fn() + Send + Sync> Handler<Node> for NodeTopologyHandler<R> {
    /// Adds and updates only: upstream registers no delete handler.
    async fn on_change(&self, (_, new): Change<Node>) {
        let Some(node) = new else {
            return;
        };
        let zone = node
            .metadata
            .labels
            .and_then(|mut l| l.remove(LABEL_TOPOLOGY_ZONE));
        {
            let mut last = self.zone.lock().unwrap_or_else(|e| e.into_inner());
            if *last == zone {
                return;
            }
            *last = zone;
        }
        (self.request_sync)();
    }

    async fn on_synced(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_storage::memory::MemoryStorage;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::time::Duration;

    fn node(name: &str, labels: serde_json::Value) -> Node {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": name, "labels": labels}
        }))
        .unwrap()
    }

    /// config_test.go `TestNewNodeTopologyConfig`: neither a Node without the
    /// zone label nor other labels notify; the zone label does.
    #[tokio::test]
    async fn only_a_change_of_the_zone_asks_for_a_sync() {
        let syncs = AtomicUsize::new(0);
        let handler = NodeTopologyHandler::new(|| {
            syncs.fetch_add(1, SeqCst);
        });
        let send = |n: Node| handler.on_change((None, Some(n)));
        let zone = "topology.kubernetes.io/zone";

        send(node("n1", serde_json::json!({}))).await;
        send(node(
            "n1",
            serde_json::json!({"topology.kubernetes.io/region": "r", "a": "b"}),
        ))
        .await;
        assert_eq!(syncs.load(SeqCst), 0);
        send(node("n1", serde_json::json!({ zone: "z1" }))).await;
        assert_eq!(syncs.load(SeqCst), 1);
        send(node("n1", serde_json::json!({ zone: "z1", "a": "c" }))).await;
        assert_eq!(syncs.load(SeqCst), 1);
        send(node("n1", serde_json::json!({}))).await;
        assert_eq!(syncs.load(SeqCst), 2, "the label was removed");
        handler
            .on_change((Some(node("n1", serde_json::json!({ zone: "z1" }))), None))
            .await;
        assert_eq!(syncs.load(SeqCst), 2, "deletes are not handled");
    }

    /// The informer holds this Node only, not the others of the cluster, `n10`
    /// included.
    #[tokio::test]
    async fn the_node_informer_sees_this_node_only() {
        let storage = Arc::new(MemoryStorage::new());
        for name in ["n1", "n10", "n2"] {
            storage
                .create(
                    &format!("/registry/nodes/{name}"),
                    &node(name, serde_json::json!({})),
                )
                .await
                .unwrap();
        }
        let lw = NodeListWatch::new(Arc::clone(&storage), "n1");
        let names = |nodes: Vec<Node>| -> Vec<String> {
            nodes.into_iter().map(|n| n.metadata.name).collect()
        };
        assert_eq!(names(lw.list().await.unwrap().0), ["n1"]);
        let mut events = lw.watch(None).await.unwrap();
        for name in ["n10", "n2", "n1"] {
            storage
                .update(
                    &format!("/registry/nodes/{name}"),
                    &node(name, serde_json::json!({"a": "b"})),
                )
                .await
                .unwrap();
        }
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .expect("an event")
            .expect("open")
            .unwrap();
        assert!(matches!(event, Event::Modified(n) if n.metadata.name == "n1"));

        let absent = NodeListWatch::new(storage, "n3");
        assert!(absent.list().await.unwrap().0.is_empty());
    }

    /// Through `StorageBackend`, which `kube-proxy` and the all-in-one use: a
    /// watch there is recursive, so it cannot name one object.
    #[tokio::test]
    async fn the_node_informer_sees_updates_through_a_storage_backend() {
        use kubernetes_rs_storage::StorageBackend;
        let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
        let n1 = "/registry/nodes/n1";
        storage
            .create(n1, &node("n1", serde_json::json!({})))
            .await
            .unwrap();
        let lw = NodeListWatch::new(Arc::clone(&storage), "n1");
        lw.list().await.unwrap();
        let mut events = lw.watch(None).await.unwrap();
        storage
            .update(n1, &node("n1", serde_json::json!({"a": "b"})))
            .await
            .unwrap();
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .expect("an event")
            .expect("open")
            .unwrap();
        assert!(matches!(event, Event::Modified(n) if n.metadata.name == "n1"));
    }
}
