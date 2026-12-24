//! The node a daemon pod is meant for: the scheduler has not bound it yet, so
//! it is named by the pod's required node affinity (daemon_controller.go:1007).

use kubernetes_rs_common::resources::Pod;

pub fn target_node(pod: &Pod) -> Option<&str> {
    pod.spec
        .as_ref()?
        .affinity
        .as_ref()?
        .node_affinity
        .as_ref()?
        .required_during_scheduling_ignored_during_execution
        .as_ref()?
        .node_selector_terms
        .first()?
        .match_fields
        .as_ref()?
        .first()?
        .values
        .as_ref()?
        .first()
        .map(String::as_str)
}
