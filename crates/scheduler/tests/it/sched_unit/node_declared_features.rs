//! `TestPreFilter`, `TestFilter` and `TestEnqueueExtensions*`
//! (`plugins/nodedeclaredfeatures/nodedeclaredfeatures_test.go`).

use std::sync::Arc;

use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_scheduler::framework_runtime::names::NODE_DECLARED_FEATURES;
use kubernetes_rs_scheduler::fwk::{Code, CycleState, NoHandle, NodeInfo};
use kubernetes_rs_scheduler::in_tree::{
    new_filter_plugin, new_pre_filter_plugin, new_sign_plugin, FilterPluginArgs,
};
use kubernetes_rs_scheduler::queue::events::*;
use kubernetes_rs_scheduler::queue::hints::node_declared_features::*;
use serde_json::json;

const FEATURE: &str = "RestartAllContainersOnContainerExits";

fn pod(uid: &str, restarts_all: bool) -> Pod {
    let mut container = json!({"name": "c", "image": "i"});
    if restarts_all {
        container["restartPolicy"] = json!("Never");
        container["restartPolicyRules"] = json!([{
            "action": "RestartAllContainers",
            "exitCodes": {"operator": "In", "values": [1]}
        }]);
    }
    serde_json::from_value(json!({
        "metadata": {"name": "p", "uid": uid},
        "spec": {"containers": [container]}
    }))
    .unwrap()
}

fn node(features: &[&str]) -> Node {
    serde_json::from_value(json!({
        "metadata": {"name": "n"},
        "status": {"declaredFeatures": features}
    }))
    .unwrap()
}

fn object(node: &Node) -> Arc<EventObject> {
    Arc::new(node.clone())
}

fn gate_on() {
    feature_gates::set(Feature::NodeDeclaredFeatures, true);
}

#[test]
fn signs_the_required_features() {
    gate_on();
    let sign = new_sign_plugin(NODE_DECLARED_FEATURES).expect("a signer");
    let (fragments, status) = sign.sign_pod(&pod("a", true));
    assert!(status.is_success());
    assert_eq!(fragments[0].key, "v1.Pod.Spec.RequiredFeatures()");
    assert_eq!(fragments[0].value, json!([FEATURE]));
}

#[tokio::test]
async fn filters_nodes_that_lack_a_required_feature() {
    gate_on();
    let args = FilterPluginArgs::default();
    let pre = new_pre_filter_plugin(NODE_DECLARED_FEATURES, &args).expect("PreFilter");
    let filter = new_filter_plugin(NODE_DECLARED_FEATURES, &args).expect("Filter");
    let mut state = CycleState::new();

    let (_, status) = pre
        .pre_filter(&mut state, &pod("a", false), &[], &[], &NoHandle)
        .await;
    assert_eq!(status.code(), Code::Skip);

    let target = pod("a", true);
    let (_, status) = pre
        .pre_filter(&mut state, &target, &[], &[], &NoHandle)
        .await;
    assert!(status.is_success());

    let has = node(&["SomethingElse", FEATURE]);
    let lacks = node(&[]);
    assert!(filter
        .filter(&state, &target, &NodeInfo::new(&has, &[]))
        .await
        .is_success());
    let status = filter
        .filter(&state, &target, &NodeInfo::new(&lacks, &[]))
        .await;
    assert_eq!(status.code(), Code::UnschedulableAndUnresolvable);
    assert_eq!(
        status.reasons(),
        vec![format!(
            "node declared features check failed - unsatisfied requirements: {FEATURE}"
        )]
    );
}

#[test]
fn node_update_events_and_hints() {
    gate_on();
    let (old, new) = (node(&[]), node(&[FEATURE]));
    assert!(node_scheduling_properties_change(&new, &old)
        .iter()
        .any(|e| e.action_type == ActionType::UPDATE_NODE_DECLARED_FEATURE));

    let target = pod("a", true);
    let hint = |old: Option<&Node>, new: &Node| {
        is_schedulable_after_node_change(&target, old.map(object).as_deref(), Some(&*object(new)))
            .unwrap()
    };
    assert_eq!(hint(None, &new), QueueingHint::Queue);
    assert_eq!(hint(Some(&old), &new), QueueingHint::Queue);
    assert_eq!(hint(Some(&new), &new), QueueingHint::QueueSkip);
}

#[test]
fn pod_update_hint() {
    let hint = |target: &Pod, old: Pod, new: Pod| {
        let old: Arc<EventObject> = Arc::new(old);
        let new: Arc<EventObject> = Arc::new(new);
        is_schedulable_after_pod_update(target, Some(&*old), Some(&*new)).unwrap()
    };
    let target = pod("a", true);
    assert_eq!(
        hint(&target, pod("a", false), pod("a", true)),
        QueueingHint::Queue
    );
    assert_eq!(
        hint(&target, pod("a", true), pod("a", true)),
        QueueingHint::QueueSkip
    );
    assert_eq!(
        hint(&target, pod("b", false), pod("b", true)),
        QueueingHint::QueueSkip
    );
}

#[test]
fn a_disabled_plugin_signs_nothing() {
    feature_gates::set(Feature::NodeDeclaredFeatures, false);
    let sign = new_sign_plugin(NODE_DECLARED_FEATURES).expect("a signer");
    let (fragments, status) = sign.sign_pod(&pod("a", true));
    assert!(status.is_success());
    assert!(fragments.is_empty());
}
