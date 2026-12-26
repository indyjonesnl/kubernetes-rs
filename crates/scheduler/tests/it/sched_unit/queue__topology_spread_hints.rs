//! Unit tests moved from `src/queue/topology_spread_hints.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::resources::{Node, Pod};
    pub use kubernetes_rs_common::types::{
        label_selector_as_selector, LabelSelector, LabelSelectorRequirement, Selector,
    };
    pub use kubernetes_rs_scheduler::queue::events::*;
    pub use std::collections::HashMap;
    pub use tracing::debug;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_scheduler::pod_topology_spread_score::Args;
    use kubernetes_rs_scheduler::queue::topology_spread_hints;
    use serde_json::{json, Value};

    /// The plugin upstream's tables set up: `ListDefaulting` with no default
    /// constraints (`plugin_test.go:160`, `:368`).
    fn list_defaulting() -> Args {
        Args {
            default_constraints: Vec::new(),
            system_defaulted: false,
        }
    }

    fn is_schedulable_after_pod_change(
        p: &Pod,
        old: Option<&EventObject>,
        new: Option<&EventObject>,
    ) -> Result<QueueingHint, String> {
        topology_spread_hints::is_schedulable_after_pod_change(
            &list_defaulting(),
            &Default::default(),
            p,
            old,
            new,
        )
    }

    fn is_schedulable_after_node_change(
        p: &Pod,
        old: Option<&EventObject>,
        new: Option<&EventObject>,
    ) -> Result<QueueingHint, String> {
        topology_spread_hints::is_schedulable_after_node_change(
            &list_defaulting(),
            &Default::default(),
            p,
            old,
            new,
        )
    }

    fn obj<T: Send + Sync + 'static>(t: T) -> Box<EventObject> {
        Box::new(t)
    }

    fn pod(v: Value) -> Pod {
        serde_json::from_value(v).unwrap()
    }

    fn node(v: Value) -> Node {
        serde_json::from_value(v).unwrap()
    }

    fn constraint(key: &str, sel: &str, honor: Option<&str>) -> Value {
        let mut c = json!({
            "maxSkew": 1, "topologyKey": key, "whenUnsatisfiable": "DoNotSchedule",
            "labelSelector": {"matchExpressions": [{"key": sel, "operator": "Exists"}]}
        });
        if let Some(h) = honor {
            c["nodeTaintsPolicy"] = json!(h);
        }
        c
    }

    fn target(labels: Value, cs: Vec<Value>) -> Pod {
        pod(json!({
            "metadata": {"name": "p", "namespace": "default", "uid": "p", "labels": labels},
            "spec": {"topologySpreadConstraints": cs}
        }))
    }

    fn other(uid: &str, node: Option<&str>, ns: &str, labels: Value, tol: Option<&str>) -> Pod {
        let mut spec = json!({});
        if let Some(n) = node {
            spec["nodeName"] = json!(n);
        }
        if let Some(t) = tol {
            spec["tolerations"] = json!([{"key": t}]);
        }
        pod(json!({
            "metadata": {"name": uid, "namespace": ns, "uid": uid, "labels": labels},
            "spec": spec
        }))
    }

    fn run_pod(p: &Pod, old: Option<Pod>, new: Option<Pod>) -> Result<QueueingHint, String> {
        let o = old.map(obj);
        let n = new.map(obj);
        is_schedulable_after_pod_change(p, o.as_deref(), n.as_deref())
    }

    /// `Test_isSchedulableAfterPodChange` (`plugin_test.go:173-381`).
    #[test]
    fn is_schedulable_after_pod_change_table() {
        use QueueingHint::{Queue, QueueSkip};
        let foo = || constraint("zone", "foo", None);
        let bar = || constraint("node", "bar", None);
        let two = || target(json!({"foo": ""}), vec![foo(), bar()]);
        let one = || target(json!({"foo": ""}), vec![foo()]);
        let d = "default";
        let fake = Some("fake-node");
        type Case = (&'static str, Pod, Option<Pod>, Option<Pod>, QueueingHint);
        let cases: Vec<Case> = vec![
            (
                "add pod with labels match",
                one(),
                None,
                Some(other("p2", fake, d, json!({"foo": ""}), None)),
                Queue,
            ),
            (
                "add un-scheduled pod",
                one(),
                None,
                Some(other("p2", None, d, json!({"foo": ""}), None)),
                QueueSkip,
            ),
            (
                "update un-scheduled pod",
                one(),
                Some(other("p2", None, d, json!({"bar": ""}), None)),
                Some(other("p2", None, d, json!({"foo": ""}), None)),
                QueueSkip,
            ),
            (
                "delete un-scheduled pod",
                one(),
                Some(other("p2", None, d, json!({"foo": ""}), None)),
                None,
                QueueSkip,
            ),
            (
                "add pod with different namespace",
                one(),
                None,
                Some(other(
                    "p2",
                    fake,
                    "fake-namespace",
                    json!({"foo": ""}),
                    None,
                )),
                QueueSkip,
            ),
            (
                "add pod with labels don't match",
                one(),
                None,
                Some(other("p2", fake, d, json!({"bar": ""}), None)),
                QueueSkip,
            ),
            (
                "delete pod with labels that match",
                one(),
                Some(other("p2", fake, d, json!({"foo": ""}), None)),
                None,
                Queue,
            ),
            (
                "delete pod with labels that don't match",
                one(),
                Some(other("p2", fake, d, json!({"bar": ""}), None)),
                None,
                QueueSkip,
            ),
            (
                "update pod's non-related label",
                one(),
                Some(other(
                    "p2",
                    fake,
                    d,
                    json!({"foo": "", "bar": "bar1"}),
                    None,
                )),
                Some(other(
                    "p2",
                    fake,
                    d,
                    json!({"foo": "", "bar": "bar2"}),
                    None,
                )),
                QueueSkip,
            ),
            (
                "add pod's label that matches",
                one(),
                Some(other("p2", fake, d, json!({}), None)),
                Some(other("p2", fake, d, json!({"foo": ""}), None)),
                Queue,
            ),
            (
                "delete pod label that matches",
                one(),
                Some(other("p2", fake, d, json!({"foo": ""}), None)),
                Some(other("p2", fake, d, json!({}), None)),
                Queue,
            ),
            (
                "change pod's label that matches (value change only)",
                one(),
                Some(other("p2", fake, d, json!({"foo": "foo1"}), None)),
                Some(other("p2", fake, d, json!({"foo": "foo2"}), None)),
                QueueSkip,
            ),
            (
                "change pod's label that doesn't match",
                one(),
                Some(other(
                    "p2",
                    fake,
                    d,
                    json!({"foo": "", "bar": "bar1"}),
                    None,
                )),
                Some(other(
                    "p2",
                    fake,
                    d,
                    json!({"foo": "", "bar": "bar2"}),
                    None,
                )),
                QueueSkip,
            ),
            (
                "multi: add label matching second constraint",
                two(),
                Some(other("p2", fake, d, json!({"foo": ""}), None)),
                Some(other(
                    "p2",
                    fake,
                    d,
                    json!({"foo": "", "bar": "bar2"}),
                    None,
                )),
                Queue,
            ),
            (
                "multi: change unrelated label",
                two(),
                Some(other("p2", fake, d, json!({"foo": ""}), None)),
                Some(other("p2", fake, d, json!({"foo": "", "baz": ""}), None)),
                QueueSkip,
            ),
            (
                "multi: change matching label",
                two(),
                Some(other("p2", fake, d, json!({"foo": "", "bar": ""}), None)),
                Some(other(
                    "p2",
                    fake,
                    d,
                    json!({"foo": "", "bar": "bar2"}),
                    None,
                )),
                QueueSkip,
            ),
            (
                "target with NodeTaintsPolicy:Honor got a new toleration",
                target(
                    json!({"foo": ""}),
                    vec![constraint("zone", "foo", Some("Honor")), bar()],
                ),
                Some(other("p", None, d, json!({"foo": ""}), None)),
                Some(other(
                    "p",
                    None,
                    d,
                    json!({"foo": ""}),
                    Some("node.kubernetes.io/unschedulable"),
                )),
                Queue,
            ),
            (
                "target without NodeTaintsPolicy:Honor got a new toleration",
                target(
                    json!({"foo": ""}),
                    vec![constraint("zone", "foo", Some("Ignore")), bar()],
                ),
                Some(other("p", None, d, json!({"foo": ""}), None)),
                Some(other(
                    "p",
                    None,
                    d,
                    json!({"foo": ""}),
                    Some("node.kubernetes.io/unschedulable"),
                )),
                QueueSkip,
            ),
            (
                "target got a new label matching a constraint",
                target(
                    json!({"foo": ""}),
                    vec![constraint("zone", "foo", Some("Ignore")), bar()],
                ),
                Some(other("p", None, d, json!({}), None)),
                Some(other("p", None, d, json!({"foo": ""}), None)),
                Queue,
            ),
            (
                "target got a new unrelated label",
                target(
                    json!({"foo": ""}),
                    vec![constraint("zone", "foo", Some("Ignore")), bar()],
                ),
                Some(other("p", None, d, json!({}), None)),
                Some(other("p", None, d, json!({"unrelated": ""}), None)),
                QueueSkip,
            ),
        ];
        for (name, p, old, new, want) in cases {
            assert_eq!(run_pod(&p, old, new).unwrap(), want, "{name}");
        }
    }

    #[test]
    fn pod_hint_rejects_wrong_object_type() {
        let p = target(json!({}), vec![]);
        let bad = obj("not-a-pod".to_string());
        assert!(is_schedulable_after_pod_change(&p, Some(&*bad), None).is_err());
        assert!(is_schedulable_after_pod_change(&p, None, Some(&*bad)).is_err());
    }

    /// An invalid selector surfaces as an error (`getConstraints`), which the
    /// queue treats as Queue.
    #[test]
    fn invalid_selector_is_an_error() {
        let bad = json!({
            "maxSkew": 1, "topologyKey": "zone", "whenUnsatisfiable": "DoNotSchedule",
            "labelSelector": {"matchExpressions": [{"key": "a", "operator": "Bogus"}]}
        });
        let p = target(json!({}), vec![bad]);
        let n = obj(node(json!({"metadata": {"name": "n"}})));
        assert!(is_schedulable_after_node_change(&p, None, Some(&*n)).is_err());
    }

    /// `ScheduleAnyway` constraints are not hard, so a pod with only those
    /// never makes a hint Queue.
    #[test]
    fn soft_constraints_are_ignored() {
        let mut c = constraint("zone", "foo", None);
        c["whenUnsatisfiable"] = json!("ScheduleAnyway");
        let p = target(json!({"foo": ""}), vec![c]);
        let added = other("p2", Some("n"), "default", json!({"foo": ""}), None);
        assert_eq!(
            run_pod(&p, None, Some(added)).unwrap(),
            QueueingHint::QueueSkip
        );
    }

    /// `matchLabelKeys` are merged into the selector (`common.go:101-111`).
    #[test]
    fn match_label_keys_narrow_the_selector() {
        let c = json!({
            "maxSkew": 1, "topologyKey": "zone", "whenUnsatisfiable": "DoNotSchedule",
            "labelSelector": {"matchLabels": {"app": "x"}},
            "matchLabelKeys": ["rev"]
        });
        let p = target(json!({"app": "x", "rev": "1"}), vec![c]);
        let d = "default";
        let same = other("a", Some("n"), d, json!({"app": "x", "rev": "1"}), None);
        let diff = other("b", Some("n"), d, json!({"app": "x", "rev": "2"}), None);
        assert_eq!(run_pod(&p, None, Some(same)).unwrap(), QueueingHint::Queue);
        assert_eq!(
            run_pod(&p, None, Some(diff)).unwrap(),
            QueueingHint::QueueSkip
        );
    }

    fn run_node(p: &Pod, old: Option<Node>, new: Option<Node>) -> QueueingHint {
        let o = old.map(obj);
        let n = new.map(obj);
        is_schedulable_after_node_change(p, o.as_deref(), n.as_deref()).unwrap()
    }

    fn n(labels: Value, taints: Value) -> Node {
        node(json!({"metadata": {"name": "node-a", "labels": labels}, "spec": {"taints": taints}}))
    }

    /// `Test_isSchedulableAfterNodeChange` (`plugin_test.go:34-171`).
    #[test]
    fn is_schedulable_after_node_change_table() {
        use QueueingHint::{Queue, QueueSkip};
        let zone = || target(json!({}), vec![constraint("zone", "foo", None)]);
        let zone_node = || {
            target(
                json!({}),
                vec![
                    constraint("zone", "foo", None),
                    constraint("node", "foo", None),
                ],
            )
        };
        let nt = json!([]);
        let taint = |k: &str| json!([{"key": k, "value": "bbb", "effect": "NoSchedule"}]);
        type Case = (&'static str, Pod, Option<Node>, Option<Node>, QueueingHint);
        let cases: Vec<Case> = vec![
            (
                "node updates label which matches topologyKey",
                zone(),
                Some(n(json!({"zone": "zone1"}), nt.clone())),
                Some(n(json!({"zone": "zone2"}), nt.clone())),
                Queue,
            ),
            (
                "non-matching node updates non-related label",
                zone(),
                Some(n(json!({"foo": "bar1"}), nt.clone())),
                Some(n(json!({"foo": "bar2"}), nt.clone())),
                QueueSkip,
            ),
            (
                "matching node adds non-related label",
                zone_node(),
                Some(n(
                    json!({"zone": "zone1", "node": "node1", "foo": "bar"}),
                    nt.clone(),
                )),
                Some(n(json!({"zone": "zone1", "node": "node1"}), nt.clone())),
                QueueSkip,
            ),
            (
                "create node with non-related labels",
                zone(),
                None,
                Some(n(json!({"foo": "bar"}), nt.clone())),
                QueueSkip,
            ),
            (
                "create node with related labels",
                zone(),
                None,
                Some(n(json!({"zone": "zone1"}), nt.clone())),
                Queue,
            ),
            (
                "delete node with non-related labels",
                zone(),
                Some(n(json!({"foo": "bar"}), nt.clone())),
                None,
                QueueSkip,
            ),
            (
                "delete node with related labels",
                zone(),
                Some(n(json!({"zone": "zone1"}), nt.clone())),
                None,
                Queue,
            ),
            (
                "add node matching only one constraint",
                zone_node(),
                None,
                Some(n(json!({"zone": "zone1"}), nt.clone())),
                QueueSkip,
            ),
            (
                "add node matching all constraints",
                zone_node(),
                None,
                Some(n(json!({"zone": "zone1", "node": "node1"}), nt.clone())),
                Queue,
            ),
            (
                "update node matching only one constraint",
                zone_node(),
                Some(n(json!({"zone": "zone1"}), nt.clone())),
                Some(n(json!({"zone": "zone1"}), nt.clone())),
                QueueSkip,
            ),
            (
                "update node matching all constraints",
                zone_node(),
                Some(n(json!({"zone": "zone1", "node": "node1"}), nt.clone())),
                Some(n(json!({"zone": "zone1", "node": "node2"}), nt.clone())),
                Queue,
            ),
            (
                "different taints, matches all constraints",
                zone_node(),
                Some(n(json!({"zone": "zone1", "node": "node1"}), taint("aaa"))),
                Some(n(json!({"zone": "zone1", "node": "node1"}), taint("ccc"))),
                Queue,
            ),
            (
                "different taints, matches only one constraint",
                zone_node(),
                Some(n(json!({"node": "node1"}), taint("aaa"))),
                Some(n(json!({"node": "node1"}), taint("ccc"))),
                QueueSkip,
            ),
        ];
        for (name, p, old, new, want) in cases {
            assert_eq!(run_node(&p, old, new), want, "{name}");
        }
    }
}

/// The queueing hints see the `List` default constraints (`getConstraints` ->
/// `buildDefaultConstraints`, `plugin.go:254-275`, `common.go:57-71`), so the
/// event that satisfies them requeues the pod long before the periodic flush.
#[tokio::test]
async fn pod_rejected_by_a_default_constraint_is_requeued_by_a_pod_add() {
    use kubernetes_rs_common::resources::{Node, Pod, Service};
    use kubernetes_rs_scheduler::profile::{Map, Profile};
    use kubernetes_rs_scheduler::scheduler::Scheduler;
    use kubernetes_rs_storage::memory::MemoryStorage;
    use kubernetes_rs_storage::{build_key, Storage};
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;

    let storage = Arc::new(MemoryStorage::new());
    for (name, zone) in [("n-a", "a"), ("n-b", "b")] {
        let node: Node = serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": name, "uid": name, "labels": {"zone": zone}},
            "status": {"allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"}}
        }))
        .unwrap();
        storage
            .create(&build_key("nodes", None, name), &node)
            .await
            .unwrap();
    }
    let service: Service = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "s", "namespace": "default", "uid": "s"},
        "spec": {"selector": {"app": "x"}, "ports": [{"port": 80}]}
    }))
    .unwrap();
    storage
        .create(&build_key("services", Some("default"), "s"), &service)
        .await
        .unwrap();

    let pod = |name: &str, node: Option<&str>| -> Pod {
        let mut spec = json!({"containers": [{"name": "c", "image": "busybox"}]});
        match node {
            Some(n) => spec["nodeName"] = json!(n),
            None => spec["nodeSelector"] = json!({"zone": "a"}),
        }
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "default", "uid": name,
                         "labels": {"app": "x"}},
            "spec": spec,
            "status": {"phase": "Pending"}
        }))
        .unwrap()
    };
    let key = |name: &str| build_key("pods", Some("default"), name);
    storage
        .create(&key("existing"), &pod("existing", Some("n-a")))
        .await
        .unwrap();

    // `defaultingType: List` with one hard constraint. Zone b counts for the
    // skew although the pod's nodeSelector excludes it.
    let mut profile = Profile::named("default-scheduler");
    profile.pod_topology_spread.system_defaulted = false;
    profile.pod_topology_spread.default_constraints = vec![serde_json::from_value(json!({
        "maxSkew": 1, "topologyKey": "zone", "whenUnsatisfiable": "DoNotSchedule",
        "nodeAffinityPolicy": "Ignore"
    }))
    .unwrap()];
    let scheduler = Arc::new(Scheduler::new_with_profiles(
        Arc::clone(&storage),
        3600,
        Map::new_map(vec![profile]).unwrap(),
    ));
    // Created first, so the informers' initial list queues it.
    storage
        .create(&key("incoming"), &pod("incoming", None))
        .await
        .unwrap();
    scheduler.start_informers().await;
    let running = tokio::spawn(Arc::clone(&scheduler).run());

    let wait_for = |done: fn(&Pod) -> bool| {
        let storage = Arc::clone(&storage);
        let key = key("incoming");
        async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let p: Pod = storage.get(&key).await.unwrap();
                    if done(&p) {
                        return p;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
        }
    };
    wait_for(|p| {
        p.status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .is_some_and(|c| {
                c.iter()
                    .any(|c| c.condition_type == "PodScheduled" && c.status == "False")
            })
    })
    .await
    .expect("incoming is rejected by the default constraint");

    storage
        .create(&key("other"), &pod("other", Some("n-b")))
        .await
        .unwrap();
    let scheduled = wait_for(|p| p.spec.as_ref().is_some_and(|s| s.node_name.is_some())).await;
    running.abort();
    let scheduled = scheduled.expect("the assigned pod add requeues incoming");
    assert_eq!(scheduled.spec.unwrap().node_name.as_deref(), Some("n-a"));
}

/// `DefaultSelector` (`helper/spread.go:39-84`) reads all four listers
/// `setListers` (`plugin.go:128-133`) creates: each one's feed must deliver
/// adds and deletes to the hints.
#[tokio::test]
async fn default_selector_listers_follow_services_and_controllers() {
    use kubernetes_rs_common::resources::Pod;
    use kubernetes_rs_common::signal::ShutdownContext;
    use kubernetes_rs_scheduler::data_plane::DataPlane;
    use kubernetes_rs_scheduler::default_selector_listers::DefaultSelectorListers;
    use kubernetes_rs_scheduler::pod_topology_spread_score::Args;
    use kubernetes_rs_scheduler::queue::events::QueueingHint;
    use kubernetes_rs_scheduler::queue::topology_spread_hints::is_schedulable_after_pod_change;
    use kubernetes_rs_scheduler::queue::{priority_sort_less, PriorityQueue, PriorityQueueOptions};
    use kubernetes_rs_scheduler::resource_events::{
        start_default_selector_feeds, wait_for_handlers_sync,
    };
    use kubernetes_rs_storage::memory::MemoryStorage;
    use kubernetes_rs_storage::{build_key, Storage};
    use serde_json::{json, Value};
    use std::sync::Arc;
    use std::time::Duration;

    let storage = Arc::new(MemoryStorage::new());
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    let listers = DefaultSelectorListers::default();
    let syncs = start_default_selector_feeds(
        &DataPlane::Storage(Arc::clone(&storage)),
        &queue,
        &listers,
        Duration::from_millis(10),
        &ShutdownContext::default(),
    );
    assert_eq!(syncs.len(), 4);
    wait_for_handlers_sync(&syncs).await;

    let args = Args {
        default_constraints: vec![serde_json::from_value(json!({
            "maxSkew": 1, "topologyKey": "zone", "whenUnsatisfiable": "DoNotSchedule"
        }))
        .unwrap()],
        system_defaulted: false,
    };
    let added: Pod = serde_json::from_value(json!({
        "metadata": {"name": "o", "namespace": "default", "uid": "o",
                     "labels": {"app": "x"}},
        "spec": {"nodeName": "n"}
    }))
    .unwrap();

    let selector = json!({"matchLabels": {"app": "x"}});
    let cases: [(&str, &str, &str, Value); 4] = [
        (
            "services",
            "v1",
            "Service",
            json!({"selector": {"app": "x"}}),
        ),
        (
            "replicationcontrollers",
            "v1",
            "ReplicationController",
            json!({"selector": {"app": "x"}}),
        ),
        (
            "replicasets",
            "apps/v1",
            "ReplicaSet",
            json!({"selector": selector, "template": {}}),
        ),
        (
            "statefulsets",
            "apps/v1",
            "StatefulSet",
            json!({"selector": selector, "serviceName": "s", "template": {}}),
        ),
    ];
    for (plural, api_version, kind, spec) in cases {
        let target: Pod = serde_json::from_value(json!({
            "metadata": {"name": "p", "namespace": "default", "uid": "p",
                         "labels": {"app": "x"},
                         "ownerReferences": [{"apiVersion": api_version, "kind": kind,
                                              "name": "c", "uid": "c", "controller": true}]},
            "spec": {}
        }))
        .unwrap();
        let hint = || {
            is_schedulable_after_pod_change(&args, &listers, &target, None, Some(&added)).unwrap()
        };
        let wait = |want: QueueingHint| async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                while hint() != want {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{kind}: hint never became {want:?}"))
        };
        assert_eq!(hint(), QueueingHint::QueueSkip, "{kind} before create");

        let key = build_key(plural, Some("default"), "c");
        let object = json!({
            "apiVersion": api_version, "kind": kind,
            "metadata": {"name": "c", "namespace": "default", "uid": "c"},
            "spec": spec
        });
        storage.create(&key, &object).await.unwrap();
        wait(QueueingHint::Queue).await;
        storage.delete(&key).await.unwrap();
        wait(QueueingHint::QueueSkip).await;
    }
}
