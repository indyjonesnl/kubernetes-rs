//! CacheDebugger: compare the informer view with the scheduler cache and dump
//! both to the log on SIGUSR2.
//!
//! Ported from upstream `pkg/scheduler/backend/cache/debugger/`:
//! `comparer.go` (`Compare` :40-70, `CompareNodes` :73-86, `ComparePods`
//! :89-107, `compareStrings` :109-135), `dumper.go` (`DumpAll` :40-44,
//! `dumpNodes` :47-56, `dumpSchedulingQueue` :59-67, `printNodeInfo` :70-87,
//! `printPod`), `debugger.go` (`ListenForSignal` :55-76) and `signal.go`
//! (SIGUSR2). Tests mirror `comparer_test.go`.
//!
//! Deviation: this cache holds only the pod half of `cacheImpl` (no node
//! map), so the node comparison is against the nodes the cache holds pods on.
//! `Deleted`, `Requested` and `Allocatable` of the node dump are derived from
//! the node lister and the cached pods (`Requested` is the sum of the pods'
//! requests, printed with `{:?}` where Go prints `%+v`).

use crate::cache::SchedulerCache;
use kubernetes_rs_common::resources::{Node, Pod};
use std::collections::BTreeMap;

/// `compareStrings` (comparer.go:109-135): the sorted merge of two string
/// lists; returns `(missed, redundant)` — in `actual` but not `cached`, and in
/// `cached` but not `actual`.
pub fn compare_strings(
    mut actual: Vec<String>,
    mut cached: Vec<String>,
) -> (Vec<String>, Vec<String>) {
    actual.sort();
    cached.sort();
    let (mut missed, mut redundant) = (Vec::new(), Vec::new());
    let (mut i, mut j) = (0, 0);
    while i < actual.len() || j < cached.len() {
        let ord = if i == actual.len() {
            std::cmp::Ordering::Greater
        } else if j == cached.len() {
            std::cmp::Ordering::Less
        } else {
            actual[i].cmp(&cached[j])
        };
        match ord {
            std::cmp::Ordering::Equal => {
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => {
                missed.push(actual[i].clone());
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                redundant.push(cached[j].clone());
                j += 1;
            }
        }
    }
    (missed, redundant)
}

/// `CacheComparer.CompareNodes` (comparer.go:73-86).
pub fn compare_nodes(nodes: &[Node], cached_nodes: &[String]) -> (Vec<String>, Vec<String>) {
    compare_strings(
        nodes.iter().map(|n| n.metadata.name.clone()).collect(),
        cached_nodes.to_vec(),
    )
}

/// `CacheComparer.ComparePods` (comparer.go:89-107): actual pod UIDs against
/// the UIDs of the cached pods plus the pods waiting in the queue.
pub fn compare_pods(
    pods: &[Pod],
    waiting_pods: &[Pod],
    cached: &BTreeMap<String, Vec<Pod>>,
) -> (Vec<String>, Vec<String>) {
    let actual = pods.iter().map(|p| p.metadata.uid.clone()).collect();
    let mut cached_uids: Vec<String> = cached
        .values()
        .flatten()
        .map(|p| p.metadata.uid.clone())
        .collect();
    cached_uids.extend(waiting_pods.iter().map(|p| p.metadata.uid.clone()));
    compare_strings(actual, cached_uids)
}

/// `cache.Dump()` (cache.go): the cache's pods by node (assumed or confirmed).
pub fn dump_cache(cache: &SchedulerCache) -> BTreeMap<String, Vec<Pod>> {
    let mut out: BTreeMap<String, Vec<Pod>> = BTreeMap::new();
    for pod in cache.all_pods() {
        let node = pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.clone())
            .unwrap_or_default();
        out.entry(node).or_default().push(pod);
    }
    out
}

/// `CacheComparer.Compare` (comparer.go:40-70): log the mismatches. Listing
/// failures are returned before anything is compared (`return err`, :47-55).
pub fn compare(
    nodes: &Result<Vec<Node>, String>,
    pods: &Result<Vec<Pod>, String>,
    cache: &SchedulerCache,
    pending: &[Pod],
) -> Result<(), String> {
    let nodes = nodes.as_ref().map_err(|e| format!("list nodes: {e}"))?;
    let pods = pods.as_ref().map_err(|e| format!("list pods: {e}"))?;
    compare_lists(nodes, pods, cache, pending);
    Ok(())
}

fn compare_lists(nodes: &[Node], pods: &[Pod], cache: &SchedulerCache, pending: &[Pod]) {
    tracing::debug!("Cache comparer started");
    let dump = dump_cache(cache);
    let cached_nodes: Vec<String> = dump.keys().filter(|n| !n.is_empty()).cloned().collect();
    // The node half is only meaningful for nodes carrying pods here (see the
    // module deviation note): report only cached nodes missing from the lister.
    let (_, redundant_nodes) = compare_nodes(nodes, &cached_nodes);
    if !redundant_nodes.is_empty() {
        tracing::info!(?redundant_nodes, "Cache mismatch");
    }
    let (missed, redundant) = compare_pods(pods, pending, &dump);
    if !missed.is_empty() || !redundant.is_empty() {
        tracing::info!(missed_pods = ?missed, redundant_pods = ?redundant, "Cache mismatch");
    }
    tracing::debug!("Cache comparer finished");
}

/// `printPod` (dumper.go).
pub fn print_pod(p: &Pod) -> String {
    format!(
        "name: {}, namespace: {}, uid: {}, phase: {}, nominated node: {}\n",
        p.metadata.name,
        p.metadata.namespace.as_deref().unwrap_or(""),
        p.metadata.uid,
        p.status
            .as_ref()
            .and_then(|s| s.phase.as_ref())
            .map(|ph| format!("{ph:?}"))
            .unwrap_or_default(),
        p.status
            .as_ref()
            .and_then(|s| s.nominated_node_name.as_deref())
            .unwrap_or("")
    )
}

/// `printNodeInfo` (dumper.go:70-87): `nominated` is
/// `podQueue.NominatedPodsForNode(name)`; `node` is the node object, `None`
/// when the cache still holds pods for a node that is gone (`Deleted`).
pub fn print_node_info(name: &str, node: Option<&Node>, pods: &[Pod], nominated: &[Pod]) -> String {
    use kubernetes_rs_common::quota::{add, pod_requests, ResourceList};
    let requested = pods
        .iter()
        .fold(ResourceList::new(), |acc, p| add(&acc, &pod_requests(p)));
    let allocatable = node
        .and_then(|n| n.status.as_ref())
        .and_then(|s| s.allocatable.as_ref())
        .map(|a| a.iter().collect::<BTreeMap<_, _>>());
    let mut s = format!(
        "Node name: {name}\nDeleted: {}\nRequested Resources: {requested:?}\nAllocatable Resources:{allocatable:?}\nScheduled Pods(number: {}):\n",
        node.is_none(),
        pods.len()
    );
    for p in pods {
        s.push_str(&print_pod(p));
    }
    if !nominated.is_empty() {
        s.push_str(&format!("Nominated Pods(number: {}):\n", nominated.len()));
        for p in nominated {
            s.push_str(&print_pod(p));
        }
    }
    s
}

/// `DumpAll` (dumper.go:40-67): nodes then the scheduling queue, to the log.
pub fn dump_all(
    cache: &SchedulerCache,
    nodes: &[Node],
    nominated_for_node: impl Fn(&str) -> Vec<Pod>,
    pending: &[Pod],
    summary: &str,
) {
    let dumped: Vec<String> = dump_cache(cache)
        .iter()
        .map(|(name, pods)| {
            let node = nodes.iter().find(|n| &n.metadata.name == name);
            print_node_info(name, node, pods, &nominated_for_node(name))
        })
        .collect();
    tracing::info!(nodes = %dumped.join("\n\n"), "Dump of cached NodeInfo");
    let pod_data: String = pending.iter().map(print_pod).collect();
    tracing::info!(summary, pods = %pod_data, "Dump of scheduling queue");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    // comparer_test.go TestCompareNodes / TestComparePods shapes.
    #[test]
    fn compare_strings_reports_missed_and_redundant() {
        let cases = [
            (s(&["a", "b", "c"]), s(&["a", "b", "c"]), s(&[]), s(&[])),
            (s(&["a", "b", "c"]), s(&["a", "b"]), s(&["c"]), s(&[])),
            (s(&["a", "b"]), s(&["a", "b", "c"]), s(&[]), s(&["c"])),
            (s(&["a", "d"]), s(&["b", "d"]), s(&["a"]), s(&["b"])),
            (s(&[]), s(&["x"]), s(&[]), s(&["x"])),
        ];
        for (actual, cached, m, r) in cases {
            assert_eq!(compare_strings(actual, cached), (m, r));
        }
    }

    fn pod(name: &str, node: &str, cpu: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": name, "namespace": "ns", "uid": format!("u-{name}")},
            "spec": {"nodeName": node, "containers": [{"name": "c",
                "resources": {"requests": {"cpu": cpu}}}]}
        }))
        .unwrap()
    }

    // dumper.go:70-87: Deleted, Requested and Allocatable are part of the dump.
    #[test]
    fn node_dump_has_deleted_requested_and_allocatable() {
        let node: Node = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "n1"},
            "status": {"allocatable": {"cpu": "4"}}
        }))
        .unwrap();
        let pods = [pod("a", "n1", "100m"), pod("b", "n1", "200m")];
        let live = print_node_info("n1", Some(&node), &pods, &[]);
        assert!(live.starts_with("Node name: n1\nDeleted: false\nRequested Resources: "));
        assert!(
            live.contains("Allocatable Resources:Some({\"cpu\": \"4\"})"),
            "{live}"
        );
        assert!(live.contains("Scheduled Pods(number: 2):"));
        assert!(live.contains("mantissa: 300, scale: -3"), "{live}");
        let gone = print_node_info("n1", None, &pods, &[pods[0].clone()]);
        assert!(gone.contains("Deleted: true"));
        assert!(gone.contains("Nominated Pods(number: 1):"));
    }

    // comparer.go:47-55: a lister error aborts the comparison.
    #[test]
    fn a_list_error_is_returned_not_turned_into_redundant_pods() {
        let cache = SchedulerCache::default();
        cache.add_pod(&pod("cached", "n1", "1")).unwrap();
        let err = compare(&Ok(vec![]), &Err("boom".into()), &cache, &[]).unwrap_err();
        assert_eq!(err, "list pods: boom");
        let err = compare(&Err("down".into()), &Ok(vec![]), &cache, &[]).unwrap_err();
        assert_eq!(err, "list nodes: down");
        assert!(compare(&Ok(vec![]), &Ok(vec![]), &cache, &[]).is_ok());
    }
}
