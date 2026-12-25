//! The PodCIDR-change watch of `NodeManager`.
//!
//! Port of `NodeManager.OnNodeChange` (pkg/proxy/node.go:175-198): when the
//! manager was built with `watchPodCIDRs` (kube-proxy runs with
//! `DetectLocalMode: NodeCIDR`), any Node update whose `spec.podCIDRs` differs
//! from the value captured at startup makes the process exit with status 1
//! ("PodCIDRs changed for the node"), so the supervisor restarts it with the
//! new CIDRs. The NodeIPs-change and node-delete branches are `// FIXME: exit`
//! no-ops upstream and are not ported. The startup wait for the CIDRs is
//! `wait_for_node_pod_cidrs` in `lib.rs`.

use futures::StreamExt;
use kubernetes_rs_common::resources::Node;
use kubernetes_rs_storage::{Storage, WatchEvent};
use std::sync::Arc;
use std::time::Duration;

/// `!reflect.DeepEqual(n.podCIDRs, node.Spec.PodCIDRs)` (a nil and an empty
/// slice are both "no CIDRs" here; the startup wait guarantees the initial
/// value is non-empty).
pub(crate) fn pod_cidrs_changed(initial: &[String], node: &Node) -> bool {
    let new = node
        .spec
        .as_ref()
        .and_then(|s| s.pod_cidrs.as_deref())
        .unwrap_or(&[]);
    initial != new
}

/// Outcome of one watch connection.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Cycle {
    /// PodCIDRs changed: the caller exits.
    Exit,
    /// The watch failed or ended: the caller reconnects.
    Reconnect,
}

/// One watch connection over an already-read baseline `node`: compare it, then
/// consume events until the stream fails or ends.
pub(crate) async fn watch_cycle(
    stream: kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream>,
    node: &Node,
    node_name: &str,
    initial: &[String],
) -> Cycle {
    if pod_cidrs_changed(initial, node) {
        log_changed(node_name, initial, node);
        return Cycle::Exit;
    }
    match stream {
        Ok(mut stream) => {
            while let Some(event) = stream.next().await {
                match event {
                    Ok(WatchEvent::Added(_, value) | WatchEvent::Modified(_, value)) => {
                        if let Ok(node) = serde_json::from_str::<Node>(&value) {
                            if node.metadata.name == node_name && pod_cidrs_changed(initial, &node)
                            {
                                log_changed(node_name, initial, &node);
                                return Cycle::Exit;
                            }
                        }
                    }
                    // OnNodeDelete: logs only ("FIXME: exit").
                    Ok(WatchEvent::Deleted(_, _)) => {
                        tracing::info!(node = %node_name, "Node is being deleted")
                    }
                    Err(e) => {
                        tracing::warn!("pod CIDR node watch failed: {e}");
                        return Cycle::Reconnect;
                    }
                }
            }
        }
        Err(e) => tracing::warn!("pod CIDR node watch failed: {e}"),
    }
    Cycle::Reconnect
}

/// One list-then-watch round, the way a client-go reflector does it
/// (`tools/cache/reflector.go` `ListAndWatch`: LIST, then WATCH with
/// `ResourceVersion: LastSyncResourceVersion`, where that version is the LIST
/// response's `ListMeta.ResourceVersion` (`reflector.go:677`), not the
/// resourceVersion of any one object: a Node unchanged for long carries an old
/// RV that the server has compacted, so watching from it would 410 forever).
/// The collection revision is read BEFORE the Node (`Storage::current_revision`,
/// the LIST `ListMeta` revision; same revision-before-data ordering as the
/// paginated list in `storage/src/lib.rs`), then the watch opens from it, so an
/// update between the read and the watch connecting is replayed by the server
/// rather than lost (`ApiStorage::watch` would connect lazily and miss it).
/// A failed read yields `Reconnect` so the caller retries until a baseline
/// exists (as `newNodeManager` waits for the node); a `Gone` watch error also
/// reconnects, which re-reads a fresh collection revision.
/// `between` runs after the reads and before the watch (test seam).
pub(crate) async fn list_and_watch<S, F, Fut>(
    storage: &S,
    node_name: &str,
    initial: &[String],
    between: F,
) -> Cycle
where
    S: Storage + Send + Sync,
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let key = format!("/registry/nodes/{node_name}");
    let rv = match storage.current_revision().await {
        Ok(rv) => rv,
        Err(e) => {
            tracing::warn!("pod CIDR collection revision read failed: {e}");
            return Cycle::Reconnect;
        }
    };
    let node = match storage.get::<Node>(&key).await {
        Ok(n) => n,
        Err(e) => {
            tracing::warn!("pod CIDR node read failed: {e}");
            return Cycle::Reconnect;
        }
    };
    between().await;
    // The `NodeManager`'s informer holds this Node only (pkg/proxy/node.go:75-78).
    let stream = storage.watch_object_from_revision(&key, rv).await;
    watch_cycle(stream, &node, node_name, initial).await
}

/// Watch the node and call `exit(1)` when its PodCIDRs change.
pub fn watch_pod_cidrs<S: Storage + Send + Sync + 'static>(
    storage: Arc<S>,
    node_name: String,
    initial: Vec<String>,
    exit: Arc<dyn Fn(i32) + Send + Sync>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if list_and_watch(storage.as_ref(), &node_name, &initial, || async {}).await
                == Cycle::Exit
            {
                exit(1);
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
}

fn log_changed(node_name: &str, old: &[String], node: &Node) {
    tracing::info!(
        node = %node_name,
        new_pod_cidrs = ?node.spec.as_ref().and_then(|s| s.pod_cidrs.clone()),
        old_pod_cidrs = ?old,
        "PodCIDRs changed for the node"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::resources::NodeSpec;
    use kubernetes_rs_storage::MemoryStorage;
    use std::sync::atomic::{AtomicI32, Ordering};

    fn node(cidrs: &[&str]) -> Node {
        let mut n = Node::new("n1");
        n.spec = Some(NodeSpec {
            pod_cidrs: Some(cidrs.iter().map(|s| s.to_string()).collect()),
            ..Default::default()
        });
        n
    }

    #[test]
    fn detects_change_only_when_cidrs_differ() {
        let init = vec!["10.0.0.0/24".to_string()];
        assert!(!pod_cidrs_changed(&init, &node(&["10.0.0.0/24"])));
        assert!(pod_cidrs_changed(&init, &node(&["10.0.1.0/24"])));
        assert!(pod_cidrs_changed(&init, &node(&[])));
        assert!(pod_cidrs_changed(
            &init,
            &node(&["10.0.0.0/24", "fd00::/64"])
        ));
    }

    fn modified(n: &Node) -> kubernetes_rs_common::Result<WatchEvent> {
        Ok(WatchEvent::Modified(
            "/registry/nodes/n1".into(),
            serde_json::to_string(n).unwrap(),
        ))
    }

    // A dropped watch reconnects (Reconnect); a baseline that already differs
    // exits even when the watch could not be established.
    #[tokio::test]
    async fn watch_end_and_error_reconnect_and_baseline_catches_change() {
        let init = vec!["10.0.0.0/24".to_string()];
        let ended = futures::stream::empty().boxed();
        assert_eq!(
            watch_cycle(Ok(ended), &node(&["10.0.0.0/24"]), "n1", &init).await,
            Cycle::Reconnect
        );
        let errored = futures::stream::iter(vec![Err(kubernetes_rs_common::Error::Storage(
            "boom".into(),
        ))])
        .boxed();
        assert_eq!(
            watch_cycle(Ok(errored), &node(&["10.0.0.0/24"]), "n1", &init).await,
            Cycle::Reconnect
        );
        let failed = Err(kubernetes_rs_common::Error::Storage("no watch".into()));
        assert_eq!(
            watch_cycle(failed, &node(&["10.0.1.0/24"]), "n1", &init).await,
            Cycle::Exit
        );
    }

    // Regression: the Node changes after the baseline read but before the watch
    // is established (ApiStorage connects its HTTP watch lazily). Watching from
    // the baseline's resourceVersion replays the update, so the cycle exits.
    #[tokio::test]
    async fn update_between_read_and_watch_connect_is_not_missed() {
        let storage = MemoryStorage::new();
        let key = "/registry/nodes/n1";
        storage.create(key, &node(&["10.0.0.0/24"])).await.unwrap();
        let init = vec!["10.0.0.0/24".to_string()];
        let s2 = storage.clone();
        let cycle = list_and_watch(&storage, "n1", &init, || async move {
            s2.update(key, &node(&["10.0.9.0/24"])).await.unwrap();
        })
        .await;
        assert_eq!(cycle, Cycle::Exit);
    }

    // Regression (#4984 P2): the Node's own resourceVersion is far older than
    // the collection revision and has aged out of the watch history, so a watch
    // from it would be `Gone`. The cycle must watch from the collection
    // revision instead and still catch a later change.
    #[tokio::test]
    async fn watches_from_collection_revision_not_the_nodes_old_rv() {
        let storage = MemoryStorage::with_history_capacity(5);
        let key = "/registry/nodes/n1";
        let created = storage.create(key, &node(&["10.0.0.0/24"])).await.unwrap();
        for i in 0..20 {
            let mut other = Node::new(format!("other{i}"));
            other.spec = None;
            storage
                .create(&format!("/registry/nodes/other{i}"), &other)
                .await
                .unwrap();
        }
        let node_rv: i64 = created.metadata.resource_version.unwrap().parse().unwrap();
        assert!(
            matches!(
                storage.watch_from_revision(key, node_rv).await,
                Err(kubernetes_rs_common::Error::Gone(_))
            ),
            "precondition: a watch from the Node's own RV is Gone"
        );
        let init = vec!["10.0.0.0/24".to_string()];
        let s2 = storage.clone();
        let cycle = list_and_watch(&storage, "n1", &init, || async move {
            s2.update(key, &node(&["10.0.9.0/24"])).await.unwrap();
        })
        .await;
        assert_eq!(cycle, Cycle::Exit);
    }

    // #6589: `StorageBackend` watches are recursive, so a watch of the Node's
    // key covered only keys under it and no change ever arrived. A Node whose
    // name starts with ours is not ours.
    #[tokio::test]
    async fn update_through_a_storage_backend_exits() {
        use kubernetes_rs_storage::StorageBackend;
        let storage = StorageBackend::Memory(Arc::new(MemoryStorage::new()));
        let key = "/registry/nodes/n1";
        storage.create(key, &node(&["10.0.0.0/24"])).await.unwrap();
        let init = vec!["10.0.0.0/24".to_string()];
        let s2 = &storage;
        let cycle = tokio::time::timeout(
            Duration::from_secs(5),
            list_and_watch(&storage, "n1", &init, || async move {
                let mut other = node(&["10.0.8.0/24"]);
                other.metadata.name = "n10".into();
                s2.create("/registry/nodes/n10", &other).await.unwrap();
                s2.update(key, &node(&["10.0.9.0/24"])).await.unwrap();
            }),
        )
        .await
        .expect("the update reaches the watch");
        assert_eq!(cycle, Cycle::Exit);
    }

    // A failed baseline read never starts a watch without a baseline.
    #[tokio::test]
    async fn missing_node_retries_instead_of_watching_blind() {
        let storage = MemoryStorage::new();
        let init = vec!["10.0.0.0/24".to_string()];
        assert_eq!(
            list_and_watch(&storage, "n1", &init, || async {}).await,
            Cycle::Reconnect
        );
    }

    #[tokio::test]
    async fn event_for_changed_cidrs_exits_and_other_nodes_are_ignored() {
        let init = vec!["10.0.0.0/24".to_string()];
        let mut other = node(&["10.0.9.0/24"]);
        other.metadata.name = "n2".into();
        let s = futures::stream::iter(vec![modified(&other), modified(&node(&["10.0.9.0/24"]))])
            .boxed();
        assert_eq!(
            watch_cycle(Ok(s), &node(&["10.0.0.0/24"]), "n1", &init).await,
            Cycle::Exit
        );
    }

    #[tokio::test]
    async fn exits_with_1_when_node_cidrs_change() {
        let storage = Arc::new(MemoryStorage::new());
        let key = "/registry/nodes/n1";
        storage.create(key, &node(&["10.0.0.0/24"])).await.unwrap();
        let code = Arc::new(AtomicI32::new(0));
        let c2 = Arc::clone(&code);
        let h = watch_pod_cidrs(
            Arc::clone(&storage),
            "n1".into(),
            vec!["10.0.0.0/24".into()],
            Arc::new(move |c| c2.store(c, Ordering::SeqCst)),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            code.load(Ordering::SeqCst),
            0,
            "unchanged node must not exit"
        );
        storage.update(key, &node(&["10.0.9.0/24"])).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("watcher should stop after exit")
            .unwrap();
        assert_eq!(code.load(Ordering::SeqCst), 1);
    }
}
