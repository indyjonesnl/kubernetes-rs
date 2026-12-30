//! `nodeTree`: the order the scheduler visits nodes in.
//!
//! Ported from upstream `pkg/scheduler/backend/cache/node_tree.go` (with
//! `GetZoneKey`, component-helpers/node/topology/helpers.go). The cache's
//! snapshot node list comes from `nodeTree.list()`
//! (`updateNodeInfoSnapshotList`, cache.go:290-330): round-robin over zones,
//! zones and nodes in the order they were added, so a partial search
//! (`numFeasibleNodesToFind`) samples every zone.
//!
//! The tree follows the node informer's events ([`NodeTree::follow`]), as
//! `addNodeToCache`, `updateNodeInCache` and `deleteNodeFromCache`
//! (eventhandlers.go) do. A cycle driven without informers has no events, so
//! there [`NodeTree::snapshot`] applies the difference from the previous
//! cycle, adding nodes first seen together in name order.

use std::collections::HashMap;
use std::task::{Context, Poll};

use kubernetes_rs_client::reflector::StoreEvent;
use kubernetes_rs_common::resources::Node;
use tokio::sync::mpsc::UnboundedReceiver;

const LABEL_FAILURE_DOMAIN_BETA_ZONE: &str = "failure-domain.beta.kubernetes.io/zone";
const LABEL_FAILURE_DOMAIN_BETA_REGION: &str = "failure-domain.beta.kubernetes.io/region";
const LABEL_TOPOLOGY_ZONE: &str = "topology.kubernetes.io/zone";
const LABEL_TOPOLOGY_REGION: &str = "topology.kubernetes.io/region";

/// `GetZoneKey`: empty for a node with neither region nor zone.
fn zone_key(node: &Node) -> String {
    let Some(labels) = node.metadata.labels.as_ref() else {
        return String::new();
    };
    let label = |beta: &str, ga: &str| {
        labels
            .get(beta)
            .or_else(|| labels.get(ga))
            .map_or("", String::as_str)
    };
    let zone = label(LABEL_FAILURE_DOMAIN_BETA_ZONE, LABEL_TOPOLOGY_ZONE);
    let region = label(LABEL_FAILURE_DOMAIN_BETA_REGION, LABEL_TOPOLOGY_REGION);
    if region.is_empty() && zone.is_empty() {
        return String::new();
    }
    format!("{region}:\x00:{zone}")
}

/// Node names by zone. Not thread-safe, as upstream.
#[derive(Debug, Default)]
pub struct NodeTree {
    tree: HashMap<String, Vec<String>>,
    zones: Vec<String>,
    /// Node name to the zone it is filed under.
    zone_of: HashMap<String, String>,
    /// `Snapshot.nodeInfoList`: [`list`](Self::list) as of the last cycle
    /// that saw a node come or go.
    order: Vec<String>,
    /// The node informer's notifications not applied yet.
    events: Option<UnboundedReceiver<StoreEvent<Node>>>,
}

impl NodeTree {
    /// `addNode`: a node already in its zone is left alone.
    fn add(&mut self, name: &str, zone: String) {
        match self.tree.get_mut(&zone) {
            Some(names) => {
                if names.iter().any(|n| n == name) {
                    return;
                }
                names.push(name.to_string());
            }
            None => {
                self.zones.push(zone.clone());
                self.tree.insert(zone.clone(), vec![name.to_string()]);
            }
        }
        self.zone_of.insert(name.to_string(), zone);
    }

    /// `removeNode` and `removeZone`: an emptied zone is dropped, so it goes
    /// to the back of the order if it returns.
    fn remove(&mut self, name: &str) {
        let Some(zone) = self.zone_of.remove(name) else {
            return;
        };
        if let Some(names) = self.tree.get_mut(&zone) {
            names.retain(|n| n != name);
            if names.is_empty() {
                self.tree.remove(&zone);
                self.zones.retain(|z| *z != zone);
            }
        }
    }

    /// `list`: one node from each zone in turn until all are taken.
    fn list(&self) -> Vec<&str> {
        let mut names = Vec::with_capacity(self.zone_of.len());
        let longest = self.tree.values().map(Vec::len).max().unwrap_or(0);
        for i in 0..longest {
            for zone in &self.zones {
                if let Some(name) = self.tree.get(zone).and_then(|z| z.get(i)) {
                    names.push(name.as_str());
                }
            }
        }
        names
    }

    /// `addNode` / `updateNode`: only a changed zone moves a known node.
    fn upsert(&mut self, node: &Node) {
        let name = &node.metadata.name;
        let zone = zone_key(node);
        if self.zone_of.get(name) != Some(&zone) {
            self.remove(name);
            self.add(name, zone);
        }
    }

    /// The node handlers of `addAllEventHandlers`.
    fn apply(&mut self, event: StoreEvent<Node>) {
        match event {
            StoreEvent::Added(node) | StoreEvent::Modified { new: node, .. } => self.upsert(&node),
            StoreEvent::Deleted(node)
            | StoreEvent::DeletedFinalStateUnknown {
                obj: Some(node), ..
            } => self.remove(&node.metadata.name),
            StoreEvent::DeletedFinalStateUnknown { obj: None, .. } => {}
        }
    }

    /// Feed the tree from the node informer from now on. `events` must be a
    /// registration that loses nothing, initial list included.
    pub fn follow(&mut self, events: UnboundedReceiver<StoreEvent<Node>>) {
        self.events = Some(events);
    }

    /// Apply events as they arrive, so none pile up between cycles. Ready
    /// once the informer is gone.
    pub fn poll_events(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            let Some(events) = self.events.as_mut() else {
                return Poll::Ready(());
            };
            match events.poll_recv(cx) {
                Poll::Ready(Some(event)) => self.apply(event),
                Poll::Ready(None) => return Poll::Ready(()),
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    /// The tree changes of a cycle without informers.
    fn apply_lister(&mut self, nodes: &HashMap<String, Node>) {
        let gone: Vec<String> = self
            .zone_of
            .keys()
            .filter(|name| !nodes.contains_key(*name))
            .cloned()
            .collect();
        for name in gone {
            self.remove(&name);
        }
        let mut names: Vec<&String> = nodes.keys().collect();
        names.sort();
        for name in names {
            self.upsert(&nodes[name]);
        }
    }

    /// The lister's `nodes` in snapshot order. As `UpdateSnapshot` (cache.go),
    /// the order is re-read from the tree only when a node was added or
    /// removed: a zone change, or a delete and re-create under the same name
    /// between two cycles, shows at the next such change.
    pub fn snapshot(&mut self, nodes: Vec<Node>) -> Vec<Node> {
        let mut by_name: HashMap<String, Node> = nodes
            .into_iter()
            .map(|n| (n.metadata.name.clone(), n))
            .collect();
        match self.events.take() {
            Some(mut events) => {
                while let Ok(event) = events.try_recv() {
                    self.apply(event);
                }
                self.events = Some(events);
            }
            None => self.apply_lister(&by_name),
        }
        if self.order.len() != self.zone_of.len()
            || self.order.iter().any(|n| !self.zone_of.contains_key(n))
        {
            self.order = self.list().into_iter().map(str::to_string).collect();
        }
        self.order
            .iter()
            .filter_map(|name| by_name.remove(name))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn node(name: &str, labels: &[(&str, &str)]) -> Node {
        let labels: serde_json::Map<String, serde_json::Value> = labels
            .iter()
            .map(|(k, v)| (k.to_string(), (*v).into()))
            .collect();
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": name, "labels": labels},
        }))
        .unwrap()
    }

    /// `allNodes` of node_tree_test.go.
    fn all_nodes() -> Vec<Node> {
        const R: &str = LABEL_TOPOLOGY_REGION;
        const Z: &str = LABEL_TOPOLOGY_ZONE;
        const BR: &str = LABEL_FAILURE_DOMAIN_BETA_REGION;
        const BZ: &str = LABEL_FAILURE_DOMAIN_BETA_ZONE;
        let region_zone: [&[(&str, &str)]; 11] = [
            &[],
            &[(R, "region-1")],
            &[(Z, "zone-2")],
            &[(R, "region-1"), (Z, "zone-2")],
            &[(R, "region-1"), (Z, "zone-2")],
            &[(R, "region-1"), (Z, "zone-3")],
            &[(R, "region-2"), (Z, "zone-2")],
            &[(R, "region-2"), (Z, "zone-2")],
            &[(R, "region-2"), (Z, "zone-2")],
            &[
                (R, "region-2"),
                (Z, "zone-2"),
                (BR, "region-2"),
                (BZ, "zone-2"),
            ],
            &[(BR, "region-2"), (BZ, "zone-3")],
        ];
        region_zone
            .iter()
            .enumerate()
            .map(|(i, labels)| node(&format!("node-{i}"), labels))
            .collect()
    }

    fn add(tree: &mut NodeTree, node: &Node) {
        tree.add(&node.metadata.name, zone_key(node));
    }

    /// `TestNodeTree_List`.
    #[test]
    fn list_round_robins_over_zones() {
        let mut tree = NodeTree::default();
        assert!(tree.list().is_empty());
        for n in &all_nodes()[..9] {
            add(&mut tree, n);
        }
        assert_eq!(
            tree.list(),
            [
                "node-0", "node-1", "node-2", "node-3", "node-5", "node-6", "node-4", "node-7",
                "node-8"
            ]
        );
    }

    /// `TestNodeTree_AddNode` "same node specified twice" and "nodes also
    /// using deprecated zone/region label".
    #[test]
    fn add_ignores_duplicates_and_reads_beta_labels() {
        let nodes = all_nodes();
        let mut tree = NodeTree::default();
        for n in [&nodes[0], &nodes[0], &nodes[9], &nodes[10]] {
            add(&mut tree, n);
        }
        assert_eq!(tree.list(), ["node-0", "node-9", "node-10"]);
        assert_eq!(tree.zones, ["", "region-2:\0:zone-2", "region-2:\0:zone-3"]);
    }

    /// `TestNodeTreeMultiOperations` "add more nodes to an exhausted zone" and
    /// "remove zone and add new".
    #[test]
    fn add_and_remove_keep_insertion_order() {
        let nodes = all_nodes();
        let mut tree = NodeTree::default();
        for i in [4, 5, 6, 7, 8, 3] {
            add(&mut tree, &nodes[i]);
        }
        assert_eq!(
            tree.list(),
            ["node-4", "node-5", "node-6", "node-3", "node-7", "node-8"]
        );

        let mut tree = NodeTree::default();
        add(&mut tree, &nodes[3]);
        add(&mut tree, &nodes[4]);
        tree.remove("node-3");
        add(&mut tree, &nodes[6]);
        add(&mut tree, &nodes[7]);
        tree.remove("node-4");
        assert_eq!(tree.list(), ["node-6", "node-7"]);
    }

    fn names(nodes: &[Node]) -> Vec<&str> {
        nodes.iter().map(|n| n.metadata.name.as_str()).collect()
    }

    /// `TestNodeTree_UpdateNode` and `TestNodeTree_RemoveNode`, applied from
    /// successive lister reads in whatever order the lister returns them.
    #[test]
    fn snapshot_applies_lister_changes() {
        let mut nodes = all_nodes()[..7].to_vec();
        nodes.reverse();
        let mut tree = NodeTree::default();
        assert_eq!(
            names(&tree.snapshot(nodes.clone())),
            ["node-0", "node-1", "node-2", "node-3", "node-5", "node-6", "node-4"]
        );
        // node-0 moves to node-3's zone, behind its nodes; node-1 is deleted.
        nodes.retain(|n| n.metadata.name != "node-1");
        for n in &mut nodes {
            if n.metadata.name == "node-0" {
                n.metadata.labels = all_nodes()[3].metadata.labels.clone();
            }
        }
        assert_eq!(
            names(&tree.snapshot(nodes)),
            ["node-2", "node-3", "node-5", "node-6", "node-4", "node-0"]
        );
    }

    /// `removeNode` then `addNode` puts a re-created node at the end of its
    /// zone, even when both fall between two cycles; `UpdateSnapshot` shows it
    /// once a node is added or removed.
    #[test]
    fn events_keep_what_successive_lister_reads_miss() {
        let zone = [(LABEL_TOPOLOGY_ZONE, "a")];
        let [n0, n1, n2] = ["n-0", "n-1", "n-2"].map(|name| node(name, &zone));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut tree = NodeTree::default();
        tree.follow(rx);
        for n in [&n0, &n1] {
            tx.send(StoreEvent::Added(n.clone())).unwrap();
        }
        let listed = vec![n0.clone(), n1.clone()];
        assert_eq!(names(&tree.snapshot(listed.clone())), ["n-0", "n-1"]);

        tx.send(StoreEvent::Deleted(n0.clone())).unwrap();
        tx.send(StoreEvent::Added(n0.clone())).unwrap();
        assert_eq!(names(&tree.snapshot(listed)), ["n-0", "n-1"]);

        tx.send(StoreEvent::Added(n2.clone())).unwrap();
        assert_eq!(
            names(&tree.snapshot(vec![n0, n1, n2])),
            ["n-1", "n-0", "n-2"]
        );
    }

    #[tokio::test]
    async fn the_scheduler_reads_nodes_in_zone_order() {
        use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
        let storage = Arc::new(MemoryStorage::new());
        for (name, zone) in [("a-0", "a"), ("a-1", "a"), ("b-0", "b"), ("b-1", "b")] {
            storage
                .create(
                    &build_key("nodes", None, name),
                    &node(name, &[(LABEL_TOPOLOGY_ZONE, zone)]),
                )
                .await
                .unwrap();
        }
        let scheduler =
            crate::scheduler::Scheduler::new_with_name(storage, 1, "default-scheduler".into());
        let nodes = scheduler.snapshot_nodes().await.unwrap();
        assert_eq!(names(&nodes), ["a-0", "b-0", "a-1", "b-1"]);
    }
}
