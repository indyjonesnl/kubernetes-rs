//! Tests for `src/debugger.rs` (`pkg/scheduler/backend/cache/debugger`:
//! comparer_test.go `TestCompareNodes`/`TestComparePods` shapes, the dumper and
//! the compare signal).
use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_scheduler::cache::SchedulerCache;
use kubernetes_rs_scheduler::debugger::*;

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

/// The listener is woken by the compare signal and keeps listening for the
/// next one (`ListenForSignal` loops on the channel, debugger.go:52-66).
#[cfg(unix)]
#[tokio::test]
async fn compare_signal_wakes_the_listener_each_time() {
    let mut sig = CompareSignal::new().unwrap();
    for _ in 0..2 {
        let status = std::process::Command::new("kill")
            .args(["-USR2", &std::process::id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), sig.recv()).await;
        assert_eq!(got.unwrap(), Some(()));
    }
}

// A failed node listing says nothing about whether a node exists: the dump must
// not claim every cached node was deleted (upstream reads `Node() == nil` off
// the cache itself, dumper.go:70-87).
#[test]
fn a_failed_node_listing_does_not_report_nodes_as_deleted() {
    let cache = SchedulerCache::default();
    cache.add_pod(&pod("a", "n1", "100m")).unwrap();
    let none = |_: &str| Vec::new();
    let unknown = dump_nodes(&cache, None, none).join("\n");
    assert!(!unknown.contains("Deleted: true"), "{unknown}");
    assert!(unknown.contains("Deleted: unknown"), "{unknown}");
    // A successful listing without the node still means deleted.
    let gone = dump_nodes(&cache, Some(&[]), none).join("\n");
    assert!(gone.contains("Deleted: true"), "{gone}");
    let node: Node =
        serde_json::from_value(serde_json::json!({"metadata": {"name": "n1"}})).unwrap();
    let live = dump_nodes(&cache, Some(&[node]), none).join("\n");
    assert!(live.contains("Deleted: false"), "{live}");
}
