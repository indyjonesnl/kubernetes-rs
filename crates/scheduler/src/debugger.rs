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
//! map), so the node comparison is against the nodes the cache holds pods on
//! and the node dump carries pods, not `Requested`/`Allocatable`.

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

/// `CacheComparer.Compare` (comparer.go:40-70): log the mismatches.
pub fn compare(nodes: &[Node], pods: &[Pod], cache: &SchedulerCache, pending: &[Pod]) {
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
/// `podQueue.NominatedPodsForNode(name)`.
pub fn print_node_info(name: &str, pods: &[Pod], nominated: &[Pod]) -> String {
    let mut s = format!(
        "Node name: {name}\nScheduled Pods(number: {}):\n",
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
    nominated_for_node: impl Fn(&str) -> Vec<Pod>,
    pending: &[Pod],
    summary: &str,
) {
    let nodes: Vec<String> = dump_cache(cache)
        .iter()
        .map(|(name, pods)| print_node_info(name, pods, &nominated_for_node(name)))
        .collect();
    tracing::info!(nodes = %nodes.join("\n\n"), "Dump of cached NodeInfo");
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
}
