//! Cases from `pkg/controller/daemon/util/daemonset_util_test.go`
//! (`TestReplaceDaemonSetPodNodeNameNodeAffinity`, `TestGetTargetNodeName`)
//! and the toleration helper (`AddOrUpdateTolerationInPodSpec`).

use kubernetes_rs_common::resources::pod::{
    Affinity, NodeAffinity, NodeSelector, NodeSelectorRequirement, NodeSelectorTerm, Pod, PodSpec,
    Toleration,
};
use kubernetes_rs_controller_manager::controllers::daemonset_util::*;

fn name_req(values: &[&str]) -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: "metadata.name".into(),
        operator: "In".into(),
        values: Some(values.iter().map(|s| s.to_string()).collect()),
    }
}

fn term_fields(reqs: Vec<NodeSelectorRequirement>) -> NodeSelectorTerm {
    NodeSelectorTerm {
        match_expressions: None,
        match_fields: Some(reqs),
    }
}

fn affinity_with(terms: Vec<NodeSelectorTerm>) -> Affinity {
    Affinity {
        node_affinity: Some(NodeAffinity {
            required_during_scheduling_ignored_during_execution: Some(NodeSelector {
                node_selector_terms: terms,
            }),
            preferred_during_scheduling_ignored_during_execution: None,
        }),
        pod_affinity: None,
        pod_anti_affinity: None,
    }
}

fn required(a: &Affinity) -> &Vec<NodeSelectorTerm> {
    &a.node_affinity
        .as_ref()
        .unwrap()
        .required_during_scheduling_ignored_during_execution
        .as_ref()
        .unwrap()
        .node_selector_terms
}

#[test]
fn replace_affinity_creates_when_nil() {
    let got = replace_daemon_set_pod_node_name_node_affinity(None, "n1");
    assert_eq!(required(&got), &vec![term_fields(vec![name_req(&["n1"])])]);
}

#[test]
fn replace_affinity_without_node_affinity_or_required() {
    let a = Affinity {
        node_affinity: None,
        pod_affinity: None,
        pod_anti_affinity: None,
    };
    let got = replace_daemon_set_pod_node_name_node_affinity(Some(a), "n1");
    assert_eq!(required(&got).len(), 1);
    let a = Affinity {
        node_affinity: Some(NodeAffinity {
            required_during_scheduling_ignored_during_execution: None,
            preferred_during_scheduling_ignored_during_execution: Some(vec![]),
        }),
        pod_affinity: None,
        pod_anti_affinity: None,
    };
    let got = replace_daemon_set_pod_node_name_node_affinity(Some(a), "n1");
    assert_eq!(required(&got).len(), 1);
    // The preferred terms are kept.
    assert!(got
        .node_affinity
        .unwrap()
        .preferred_during_scheduling_ignored_during_execution
        .is_some());
}

#[test]
fn replace_affinity_replaces_existing_terms() {
    let existing = affinity_with(vec![
        term_fields(vec![name_req(&["old"])]),
        NodeSelectorTerm {
            match_expressions: Some(vec![NodeSelectorRequirement {
                key: "zone".into(),
                operator: "In".into(),
                values: Some(vec!["a".into()]),
            }]),
            match_fields: None,
        },
    ]);
    let got = replace_daemon_set_pod_node_name_node_affinity(Some(existing), "n2");
    assert_eq!(required(&got), &vec![term_fields(vec![name_req(&["n2"])])]);
}

fn pod(node_name: Option<&str>, affinity: Option<Affinity>) -> Pod {
    let spec = PodSpec {
        node_name: node_name.map(String::from),
        affinity,
        ..Default::default()
    };
    let mut p = Pod::new("p", spec);
    p.metadata.namespace = Some("ns".into());
    p
}

#[test]
fn target_node_name_cases() {
    // Bound pod.
    assert_eq!(get_target_node_name(&pod(Some("n1"), None)).unwrap(), "n1");
    // Unscheduled pod with the name match field.
    let a = affinity_with(vec![term_fields(vec![name_req(&["n3"])])]);
    assert_eq!(get_target_node_name(&pod(None, Some(a))).unwrap(), "n3");
    // No affinity.
    assert_eq!(
        get_target_node_name(&pod(None, None)).unwrap_err(),
        "no spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution for pod ns/p"
    );
    // No terms.
    assert_eq!(
        get_target_node_name(&pod(None, Some(affinity_with(vec![])))).unwrap_err(),
        "no nodeSelectorTerms in requiredDuringSchedulingIgnoredDuringExecution of pod ns/p"
    );
    // Not unique.
    let a = affinity_with(vec![term_fields(vec![name_req(&["a", "b"])])]);
    assert_eq!(
        get_target_node_name(&pod(None, Some(a))).unwrap_err(),
        "the matchFields value of 'metadata.name' is not unique for pod ns/p"
    );
    // Other field only.
    let other = NodeSelectorRequirement {
        key: "other".into(),
        operator: "In".into(),
        values: Some(vec!["x".into()]),
    };
    let a = affinity_with(vec![term_fields(vec![other])]);
    assert_eq!(
        get_target_node_name(&pod(None, Some(a))).unwrap_err(),
        "no node name found for pod ns/p"
    );
}

#[test]
fn daemon_tolerations_are_added_idempotently() {
    let mut spec = PodSpec::default();
    add_or_update_daemon_pod_tolerations(&mut spec);
    assert_eq!(spec.tolerations.as_ref().unwrap().len(), 6);
    add_or_update_daemon_pod_tolerations(&mut spec);
    assert_eq!(spec.tolerations.as_ref().unwrap().len(), 6);

    let mut host = PodSpec {
        host_network: Some(true),
        ..Default::default()
    };
    add_or_update_daemon_pod_tolerations(&mut host);
    let keys: Vec<_> = host
        .tolerations
        .unwrap()
        .into_iter()
        .filter_map(|t| t.key)
        .collect();
    assert_eq!(keys.len(), 7);
    assert!(keys.contains(&TAINT_NODE_NETWORK_UNAVAILABLE.to_string()));
}

#[test]
fn matching_toleration_is_replaced_not_duplicated() {
    let mut spec = PodSpec {
        tolerations: Some(vec![Toleration {
            key: Some(TAINT_NODE_NOT_READY.into()),
            operator: Some("Exists".into()),
            value: None,
            effect: Some("NoExecute".into()),
            toleration_seconds: Some(300),
        }]),
        ..Default::default()
    };
    add_or_update_daemon_pod_tolerations(&mut spec);
    let tols = spec.tolerations.unwrap();
    let nr: Vec<_> = tols
        .iter()
        .filter(|t| t.key.as_deref() == Some(TAINT_NODE_NOT_READY))
        .collect();
    assert_eq!(nr.len(), 1);
    // The daemon toleration is infinite, so the 300s one was replaced.
    assert_eq!(nr[0].toleration_seconds, None);
}

fn tol(key: &str, effect: &str) -> Toleration {
    Toleration {
        key: Some(key.into()),
        operator: Some("Exists".into()),
        value: None,
        effect: Some(effect.into()),
        toleration_seconds: None,
    }
}

// helpers.go AddOrUpdateTolerationInPodSpec: an identical toleration returns
// false before spec.Tolerations is assigned, so tolerations that follow it
// are preserved.
#[test]
fn identical_toleration_leaves_following_tolerations_untouched() {
    let original = vec![
        tol("custom-a", "NoSchedule"),
        tol(TAINT_NODE_NOT_READY, "NoExecute"),
        tol("custom-b", "NoSchedule"),
        tol("custom-c", "NoExecute"),
    ];
    let mut spec = PodSpec {
        tolerations: Some(original.clone()),
        ..Default::default()
    };
    assert!(!add_or_update_toleration_in_pod_spec(
        &mut spec,
        &tol(TAINT_NODE_NOT_READY, "NoExecute")
    ));
    assert_eq!(spec.tolerations, Some(original.clone()));

    // The full daemon helper keeps the custom ones as well.
    add_or_update_daemon_pod_tolerations(&mut spec);
    let tols = spec.tolerations.unwrap();
    for t in &original {
        assert!(tols.contains(t), "lost {t:?}");
    }
    assert_eq!(tols.len(), 4 + 5);
}

// With no tolerations at all an identical-match return must not create an
// empty list, and adding creates one.
#[test]
fn add_toleration_to_nil_list_appends() {
    let mut spec = PodSpec::default();
    assert!(add_or_update_toleration_in_pod_spec(
        &mut spec,
        &tol("k", "NoSchedule")
    ));
    assert_eq!(spec.tolerations, Some(vec![tol("k", "NoSchedule")]));
}

// Toleration.MatchToleration / Semantic.DeepEqual compare Go strings, where an
// unset field and "" are the same value.
#[test]
fn unset_and_empty_string_fields_are_equivalent() {
    let base =
        |key: Option<&str>, op: Option<&str>, val: Option<&str>, eff: Option<&str>| Toleration {
            key: key.map(Into::into),
            operator: op.map(Into::into),
            value: val.map(Into::into),
            effect: eff.map(Into::into),
            toleration_seconds: None,
        };
    // One field at a time: None in the pod, Some("") in the incoming one, and
    // the reverse. Identical in Go terms, so nothing changes and no duplicate
    // is appended.
    for field in 0..4 {
        for existing_unset in [true, false] {
            let mut ex = [Some("k"), Some("Exists"), Some("v"), Some("NoSchedule")];
            let mut inc = ex;
            if existing_unset {
                ex[field] = None;
                inc[field] = Some("");
            } else {
                ex[field] = Some("");
                inc[field] = None;
            }
            // Only the fields set to None/"" matter; make the others equal.
            let existing = base(ex[0], ex[1], ex[2], ex[3]);
            let incoming = base(inc[0], inc[1], inc[2], inc[3]);
            let mut spec = PodSpec {
                tolerations: Some(vec![existing.clone(), tol("after", "NoSchedule")]),
                ..Default::default()
            };
            assert!(
                !add_or_update_toleration_in_pod_spec(&mut spec, &incoming),
                "field {field} unset={existing_unset}"
            );
            assert_eq!(spec.tolerations.as_ref().unwrap().len(), 2);
            assert_eq!(spec.tolerations.as_ref().unwrap()[0], existing);
        }
    }
    // A match whose tolerationSeconds differs is an update (replaced in place,
    // not appended), also across None / "".
    let mut spec = PodSpec {
        tolerations: Some(vec![Toleration {
            key: Some("k".into()),
            operator: None,
            value: None,
            effect: Some("NoSchedule".into()),
            toleration_seconds: Some(5),
        }]),
        ..Default::default()
    };
    let incoming = Toleration {
        key: Some("k".into()),
        operator: Some("".into()),
        value: Some("".into()),
        effect: Some("NoSchedule".into()),
        toleration_seconds: None,
    };
    assert!(add_or_update_toleration_in_pod_spec(&mut spec, &incoming));
    assert_eq!(spec.tolerations, Some(vec![incoming]));
}
