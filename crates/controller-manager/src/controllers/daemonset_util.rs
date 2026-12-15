//! DaemonSet pod helpers.
//!
//! Port of `pkg/controller/daemon/util/daemonset_util.go`:
//! `AddOrUpdateDaemonPodTolerations` (:63-115),
//! `ReplaceDaemonSetPodNodeNameNodeAffinity` (:191-236) and
//! `GetTargetNodeName` (:240-275), with `v1helper.AddOrUpdateTolerationInPodSpec`
//! (`k8s.io/component-helpers/scheduling/corev1`) and `Toleration.MatchToleration`.

use kubernetes_rs_common::resources::pod::{
    Affinity, NodeAffinity, NodeSelector, NodeSelectorRequirement, NodeSelectorTerm, Pod, PodSpec,
    Toleration,
};

pub const TAINT_NODE_NOT_READY: &str = "node.kubernetes.io/not-ready";
pub const TAINT_NODE_UNREACHABLE: &str = "node.kubernetes.io/unreachable";
pub const TAINT_NODE_DISK_PRESSURE: &str = "node.kubernetes.io/disk-pressure";
pub const TAINT_NODE_MEMORY_PRESSURE: &str = "node.kubernetes.io/memory-pressure";
pub const TAINT_NODE_PID_PRESSURE: &str = "node.kubernetes.io/pid-pressure";
pub const TAINT_NODE_UNSCHEDULABLE: &str = "node.kubernetes.io/unschedulable";
pub const TAINT_NODE_NETWORK_UNAVAILABLE: &str = "node.kubernetes.io/network-unavailable";

/// `metav1.ObjectNameField`.
const OBJECT_NAME_FIELD: &str = "metadata.name";

/// `Toleration.MatchToleration`: key, operator, value and effect (not
/// `tolerationSeconds`).
fn match_toleration(a: &Toleration, b: &Toleration) -> bool {
    // Go compares plain strings: unset and "" are the same zero value.
    let s = |v: &Option<String>| v.clone().unwrap_or_default();
    s(&a.key) == s(&b.key)
        && s(&a.effect) == s(&b.effect)
        && s(&a.operator) == s(&b.operator)
        && s(&a.value) == s(&b.value)
}

/// `helper.Semantic.DeepEqual(toleration, podTolerations[i])`: the four string
/// fields compare by Go zero value; `tolerationSeconds` is a pointer, so nil
/// and a set value differ.
fn same_toleration(a: &Toleration, b: &Toleration) -> bool {
    match_toleration(a, b) && a.toleration_seconds == b.toleration_seconds
}

/// `AddOrUpdateTolerationInPodSpec`: returns whether the spec changed.
pub fn add_or_update_toleration_in_pod_spec(spec: &mut PodSpec, toleration: &Toleration) -> bool {
    // An identical toleration returns before `spec.Tolerations` is assigned, so
    // the original list is left untouched (helpers.go:266-290).
    let current = spec.tolerations.as_deref().unwrap_or_default();
    let mut out = Vec::with_capacity(current.len() + 1);
    let mut updated = false;
    for t in current {
        if match_toleration(toleration, t) {
            if same_toleration(toleration, t) {
                return false;
            }
            out.push(toleration.clone());
            updated = true;
            continue;
        }
        out.push(t.clone());
    }
    if !updated {
        out.push(toleration.clone());
    }
    spec.tolerations = Some(out);
    true
}

fn exists_toleration(key: &str, effect: &str) -> Toleration {
    Toleration {
        key: Some(key.into()),
        operator: Some("Exists".into()),
        value: None,
        effect: Some(effect.into()),
        toleration_seconds: None,
    }
}

/// `AddOrUpdateDaemonPodTolerations`.
pub fn add_or_update_daemon_pod_tolerations(spec: &mut PodSpec) {
    for (key, effect) in [
        (TAINT_NODE_NOT_READY, "NoExecute"),
        (TAINT_NODE_UNREACHABLE, "NoExecute"),
        (TAINT_NODE_DISK_PRESSURE, "NoSchedule"),
        (TAINT_NODE_MEMORY_PRESSURE, "NoSchedule"),
        (TAINT_NODE_PID_PRESSURE, "NoSchedule"),
        (TAINT_NODE_UNSCHEDULABLE, "NoSchedule"),
    ] {
        add_or_update_toleration_in_pod_spec(spec, &exists_toleration(key, effect));
    }
    if spec.host_network == Some(true) {
        add_or_update_toleration_in_pod_spec(
            spec,
            &exists_toleration(TAINT_NODE_NETWORK_UNAVAILABLE, "NoSchedule"),
        );
    }
}

/// `ReplaceDaemonSetPodNodeNameNodeAffinity`: pin the pod to `nodename` with a
/// `metadata.name In [nodename]` match field, replacing the existing required
/// terms (a DaemonSet pod's required node selector is always rewritten).
pub fn replace_daemon_set_pod_node_name_node_affinity(
    affinity: Option<Affinity>,
    nodename: &str,
) -> Affinity {
    let node_selector = || NodeSelector {
        node_selector_terms: vec![NodeSelectorTerm {
            match_expressions: None,
            match_fields: Some(vec![NodeSelectorRequirement {
                key: OBJECT_NAME_FIELD.into(),
                operator: "In".into(),
                values: Some(vec![nodename.into()]),
            }]),
        }],
    };
    let mut affinity = affinity.unwrap_or(Affinity {
        node_affinity: None,
        pod_affinity: None,
        pod_anti_affinity: None,
    });
    let node_affinity = affinity.node_affinity.get_or_insert(NodeAffinity {
        required_during_scheduling_ignored_during_execution: None,
        preferred_during_scheduling_ignored_during_execution: None,
    });
    node_affinity.required_during_scheduling_ignored_during_execution = Some(node_selector());
    affinity
}

/// `GetTargetNodeName`: the node a DaemonSet pod is bound to, or for an
/// unscheduled pod the one named by its node-name match field. Error strings
/// match upstream.
pub fn get_target_node_name(pod: &Pod) -> Result<String, String> {
    let spec = pod.spec.clone().unwrap_or_default();
    if let Some(n) = spec.node_name.as_deref().filter(|n| !n.is_empty()) {
        return Ok(n.to_string());
    }
    let ns = pod.metadata.namespace.as_deref().unwrap_or("");
    let name = &pod.metadata.name;
    let Some(selector) = spec
        .affinity
        .as_ref()
        .and_then(|a| a.node_affinity.as_ref())
        .and_then(|n| {
            n.required_during_scheduling_ignored_during_execution
                .as_ref()
        })
    else {
        return Err(format!(
            "no spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution for pod {ns}/{name}"
        ));
    };
    if selector.node_selector_terms.is_empty() {
        return Err(format!(
            "no nodeSelectorTerms in requiredDuringSchedulingIgnoredDuringExecution of pod {ns}/{name}"
        ));
    }
    for term in &selector.node_selector_terms {
        for exp in term.match_fields.iter().flatten() {
            if exp.key == OBJECT_NAME_FIELD && exp.operator == "In" {
                return match exp.values.as_deref() {
                    Some([only]) => Ok(only.clone()),
                    _ => Err(format!(
                        "the matchFields value of '{OBJECT_NAME_FIELD}' is not unique for pod {ns}/{name}"
                    )),
                };
            }
        }
    }
    Err(format!("no node name found for pod {ns}/{name}"))
}
