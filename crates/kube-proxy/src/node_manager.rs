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

/// Watch the node and call `exit(1)` when its PodCIDRs change.
pub(crate) fn watch_pod_cidrs<S: Storage + Send + Sync + 'static>(
    storage: Arc<S>,
    node_name: String,
    initial: Vec<String>,
    exit: Arc<dyn Fn(i32) + Send + Sync>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let key = format!("/registry/nodes/{node_name}");
        loop {
            // Watch first, then read the snapshot, so an update in between is queued.
            let stream = storage.watch(&key).await;
            if let Ok(node) = storage.get::<Node>(&key).await {
                if pod_cidrs_changed(&initial, &node) {
                    log_changed(&node_name, &initial, &node);
                    exit(1);
                    return;
                }
            }
            match stream {
                Ok(mut stream) => {
                    while let Some(event) = stream.next().await {
                        match event {
                            Ok(WatchEvent::Added(_, value) | WatchEvent::Modified(_, value)) => {
                                if let Ok(node) = serde_json::from_str::<Node>(&value) {
                                    if node.metadata.name == node_name
                                        && pod_cidrs_changed(&initial, &node)
                                    {
                                        log_changed(&node_name, &initial, &node);
                                        exit(1);
                                        return;
                                    }
                                }
                            }
                            // OnNodeDelete: logs only ("FIXME: exit").
                            Ok(WatchEvent::Deleted(_, _)) => {
                                tracing::info!(node = %node_name, "Node is being deleted")
                            }
                            Err(e) => {
                                tracing::warn!("pod CIDR node watch failed: {e}");
                                break;
                            }
                        }
                    }
                }
                Err(e) => tracing::warn!("pod CIDR node watch failed: {e}"),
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
            pod_cidr: None,
            pod_cidrs: Some(cidrs.iter().map(|s| s.to_string()).collect()),
            provider_id: None,
            unschedulable: None,
            taints: None,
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
