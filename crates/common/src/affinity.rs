//! Affinity scheduling predicates shared between the scheduler and the
//! controller-manager.
//!
//! These are pure functions over `(node, pod, all_pods, all_nodes)` with no
//! scheduler-internal state. They were relocated from
//! `crates/scheduler/src/advanced.rs` so that both the scheduler and the
//! DaemonSet controller can depend on `kubernetes-rs-common` instead of the
//! controller-manager depending on the scheduler crate (which created a
//! cross-crate dependency edge — the scheduler already dev-depends on the
//! controller-manager).

use crate::label_selector::{LabelOperator, LabelRequirement};
use crate::resources::{Node, NodeSelector, NodeSelectorTerm, Pod};
use std::collections::HashMap;
use tracing::debug;

/// Check node affinity requirements.
///
/// Returns `(passes_hard_requirements, preferred_score)`.
pub fn check_node_affinity(node: &Node, pod: &Pod) -> (bool, i32) {
    let affinity = match &pod.spec.as_ref().unwrap().affinity {
        Some(a) => a,
        None => return (true, 0), // No affinity requirements
    };

    let node_affinity = match &affinity.node_affinity {
        Some(na) => na,
        None => return (true, 0),
    };

    // Check required node affinity (hard requirement)
    if let Some(ref required) = node_affinity.required_during_scheduling_ignored_during_execution {
        if !matches_node_selector(node, required) {
            return (false, 0);
        }
    }

    // Calculate score from preferred node affinity (soft requirement)
    let mut score = 0;
    if let Some(ref preferred) = node_affinity.preferred_during_scheduling_ignored_during_execution
    {
        for pref in preferred {
            if matches_node_selector_term(node, &pref.preference) {
                score += pref.weight;
            }
        }
    }

    (true, score)
}

/// Check pod anti-affinity requirements.
///
/// Returns `(passes_hard_requirements, score_penalty)`.
pub fn check_pod_anti_affinity(
    node: &Node,
    pod: &Pod,
    all_pods: &[Pod],
    all_nodes: &[Node],
) -> (bool, i32) {
    let affinity = match &pod.spec.as_ref().unwrap().affinity {
        Some(a) => a,
        None => return (true, 0), // No anti-affinity requirements
    };

    let pod_anti_affinity = match &affinity.pod_anti_affinity {
        Some(paa) => paa,
        None => return (true, 0),
    };

    // Check required pod anti-affinity (hard requirement)
    if let Some(ref required) =
        pod_anti_affinity.required_during_scheduling_ignored_during_execution
    {
        for term in required {
            // For anti-affinity, a conflict exists only when a matching pod runs
            // in the SAME topology domain as the candidate node. A matching pod
            // in a different domain must not block scheduling.
            if matches_pod_affinity_term(node, pod, term, all_pods, all_nodes, false) {
                debug!(
                    "Pod {} violates hard pod anti-affinity requirement on node {}",
                    pod.metadata.name, node.metadata.name
                );
                return (false, 0);
            }
        }
    }

    // Calculate score penalty from preferred pod anti-affinity (soft requirement)
    let mut penalty = 0;
    if let Some(ref preferred) =
        pod_anti_affinity.preferred_during_scheduling_ignored_during_execution
    {
        for weighted_term in preferred {
            if matches_pod_affinity_term(
                node,
                pod,
                &weighted_term.pod_affinity_term,
                all_pods,
                all_nodes,
                false,
            ) {
                penalty += weighted_term.weight;
            }
        }
    }

    (true, penalty)
}

/// `NodeSelector.Match` / `LazyErrorNodeSelector.Match`
/// (`component-helpers/scheduling/corev1/nodeaffinity/nodeaffinity.go:96-131`):
/// terms are ORed, an empty term matches no objects, and a term that fails to
/// parse never matches (the schedulers ignore the parse error).
pub fn matches_node_selector(node: &Node, selector: &NodeSelector) -> bool {
    selector
        .node_selector_terms
        .iter()
        .any(|term| matches_node_selector_term(node, term))
}

/// `isEmptyNodeSelectorTerm` (nodeaffinity.go:135-137).
fn is_empty_node_selector_term(term: &NodeSelectorTerm) -> bool {
    term.match_expressions.as_ref().is_none_or(|v| v.is_empty())
        && term.match_fields.as_ref().is_none_or(|v| v.is_empty())
}

/// `nodeSelectorTerm.match` (nodeaffinity.go:190-201) behind the
/// empty-term skip of `NewLazyErrorNodeSelector` (:79-82) and
/// `NewPreferredSchedulingTerms` (:158-160): an empty term, or one whose
/// requirements do not parse, matches nothing.
pub fn matches_node_selector_term(node: &Node, term: &NodeSelectorTerm) -> bool {
    if is_empty_node_selector_term(term) {
        return false;
    }
    if let Some(exprs) = term.match_expressions.as_ref().filter(|v| !v.is_empty()) {
        // `nodeSelectorRequirementsAsSelector` (:214-257).
        let empty = HashMap::new();
        let labels = node.metadata.labels.as_ref().unwrap_or(&empty);
        for expr in exprs {
            let op = match expr.operator.as_str() {
                "In" => LabelOperator::In,
                "NotIn" => LabelOperator::NotIn,
                "Exists" => LabelOperator::Exists,
                "DoesNotExist" => LabelOperator::DoesNotExist,
                "Gt" => LabelOperator::GreaterThan,
                "Lt" => LabelOperator::LessThan,
                _ => return false,
            };
            let Ok(req) =
                LabelRequirement::new(&expr.key, op, expr.values.clone().unwrap_or_default())
            else {
                return false;
            };
            if !req.matches(labels) {
                return false;
            }
        }
    }
    if let Some(fields) = term.match_fields.as_ref().filter(|v| !v.is_empty()) {
        // `nodeSelectorRequirementsAsFieldSelector` (:260-297): only
        // `In`/`NotIn` with exactly one value parse. They are evaluated only
        // when the node has fields (`extractNodeFields`: a name; :139-145).
        let mut all_match = true;
        for expr in fields {
            let values = expr.values.as_deref().unwrap_or(&[]);
            if values.len() != 1 {
                return false;
            }
            let field = get_node_field(node, &expr.key).unwrap_or("");
            match expr.operator.as_str() {
                "In" => all_match &= field == values[0],
                "NotIn" => all_match &= field != values[0],
                _ => return false,
            }
        }
        if !node.metadata.name.is_empty() && !all_match {
            return false;
        }
    }
    true
}

/// `nodeaffinity.NewPreferredSchedulingTerms(terms)`
/// (`component-helpers/scheduling/corev1/nodeaffinity/nodeaffinity.go:149-173`)
/// with no path options, as the scheduler's `getPodPreferredNodeAffinity`
/// calls it (`plugins/nodeaffinity/node_affinity.go`): the parse error of the
/// terms, `None` when every term parses. A term with weight 0 or an empty
/// term is skipped before parsing; the others are parsed by
/// `newNodeSelectorTerm` (:176-198), `matchExpressions` first and then
/// `matchFields`. The message is `errors.Flatten(NewAggregate(errs)).Error()`:
/// one error as itself, several deduplicated as `[a, b]`.
pub fn preferred_scheduling_terms_error(
    terms: &[crate::resources::pod::PreferredSchedulingTerm],
) -> Option<String> {
    use kubernetes_rs_validation_base::field::{Error as FieldError, Path};
    let root = Path::default();
    let mut errs: Vec<FieldError> = Vec::new();
    for (i, term) in terms.iter().enumerate() {
        let path = root.index(i);
        if term.weight == 0 || is_empty_node_selector_term(&term.preference) {
            continue;
        }
        node_selector_term_errors(&term.preference, &path, &mut errs);
    }
    if errs.is_empty() {
        None
    } else {
        Some(crate::error::Error::aggregate_message(&errs))
    }
}

/// `newNodeSelectorTerm` parse errors (nodeaffinity.go:170-188):
/// `matchExpressions` first, then `matchFields`, appended to `errs`.
fn node_selector_term_errors(
    term: &NodeSelectorTerm,
    path: &kubernetes_rs_validation_base::field::Path,
    errs: &mut Vec<kubernetes_rs_validation_base::field::Error>,
) {
    use kubernetes_rs_validation_base::field::{BadValue, Error as FieldError};
    if let Some(exprs) = term.match_expressions.as_ref().filter(|v| !v.is_empty()) {
        // `nodeSelectorRequirementsAsSelector` (:214-257).
        let p = path.child("matchExpressions");
        for (j, expr) in exprs.iter().enumerate() {
            let p = p.index(j);
            let op = match expr.operator.as_str() {
                "In" => LabelOperator::In,
                "NotIn" => LabelOperator::NotIn,
                "Exists" => LabelOperator::Exists,
                "DoesNotExist" => LabelOperator::DoesNotExist,
                "Gt" => LabelOperator::GreaterThan,
                "Lt" => LabelOperator::LessThan,
                other => {
                    errs.push(FieldError::not_supported(
                        &p.child("operator"),
                        other,
                        &["In", "NotIn", "Exists", "DoesNotExist", "Gt", "Lt"],
                    ));
                    continue;
                }
            };
            let nil = expr.values.is_none();
            let mut es = LabelRequirement::validate_at(
                &p,
                &expr.key,
                op,
                expr.values.as_deref().unwrap_or_default(),
            );
            if nil {
                // A Go nil slice marshals to `null`, an empty one to `[]`.
                let values_path = p.child("values").to_string();
                for e in &mut es {
                    if e.field == values_path && e.bad_value == BadValue::from(Vec::new()) {
                        e.bad_value = BadValue::Json(serde_json::Value::Null);
                    }
                }
            }
            errs.extend(es);
        }
    }
    if let Some(fields) = term.match_fields.as_ref().filter(|v| !v.is_empty()) {
        // `nodeSelectorRequirementsAsFieldSelector` (:260-297).
        let p = path.child("matchFields");
        for (j, expr) in fields.iter().enumerate() {
            let p = p.index(j);
            match expr.operator.as_str() {
                "In" | "NotIn" => {
                    if expr.values.as_ref().map_or(0, Vec::len) != 1 {
                        let bad = match &expr.values {
                            Some(v) => BadValue::from(v.clone()),
                            None => BadValue::Json(serde_json::Value::Null),
                        };
                        errs.push(FieldError::invalid(
                            &p.child("values"),
                            bad,
                            "must have one element",
                        ));
                    }
                }
                other => errs.push(FieldError::not_supported(
                    &p.child("operator"),
                    other,
                    &["In", "NotIn"],
                )),
            }
        }
    }
}

/// `nodeaffinity.NewNodeSelector(ns)` parse error
/// (`nodeaffinity.go:40-52`, no path options): `None` when every non-empty
/// term parses. Callers of `NodeMatches` (`pools_stable.go:30-44`) turn it
/// into an error instead of a non-match.
pub fn node_selector_error(selector: &NodeSelector) -> Option<String> {
    use kubernetes_rs_validation_base::field::{Error as FieldError, Path};
    let path = Path::default().child("nodeSelectorTerms");
    let mut errs: Vec<FieldError> = Vec::new();
    for (i, term) in selector.node_selector_terms.iter().enumerate() {
        if is_empty_node_selector_term(term) {
            continue;
        }
        node_selector_term_errors(term, &path.index(i), &mut errs);
    }
    if errs.is_empty() {
        None
    } else {
        Some(crate::error::Error::aggregate_message(&errs))
    }
}

/// Get a field value from a node (`extractNodeFields`: only `metadata.name`).
fn get_node_field<'a>(node: &'a Node, field: &str) -> Option<&'a str> {
    match field {
        "metadata.name" => Some(&node.metadata.name),
        _ => None,
    }
}

/// Match a label selector against a set of labels.
///
/// One matcher, not a second copy: this is
/// [`crate::types::label_selector_as_selector`] + `Selector::matches`. The
/// caller has already decided what an *absent* selector means, so a present-but
/// -empty one reaches here and matches everything, per
/// `LabelSelectorAsSelector` (`helpers.go:36-42`).
pub fn match_selector(
    selector: &crate::types::LabelSelector,
    labels: &Option<std::collections::HashMap<String, String>>,
) -> bool {
    crate::types::label_selector_as_selector(Some(selector))
        .map(|selector| selector.matches(labels.as_ref()))
        .unwrap_or(false)
}

/// Check if a pod affinity term is satisfied by the candidate `node`.
///
/// A term is satisfied when there is at least one already-scheduled pod that
/// (a) matches the term's label selector and namespace constraint, and
/// (b) runs on a node that shares the **same** `topologyKey` label value as the
/// candidate node. This mirrors upstream Kubernetes
/// (`pkg/scheduler/framework/plugins/interpodaffinity/filtering.go`), where a
/// matching pod only contributes a count to the `topologyPair{key, value}` of
/// the node it runs on, and the candidate node satisfies the term iff the count
/// for *its own* topology pair is positive.
///
/// For affinity this means: schedule only where a matching pod already exists in
/// the same topology domain. For anti-affinity the same predicate is used to
/// detect a *conflict*: a matching pod in the candidate node's topology domain
/// means the candidate node violates the anti-affinity term.
///
/// Namespace semantics (k8s spec): the term's `namespaces` field lists the
/// namespaces the `labelSelector` applies to. When `namespaces` is empty/None
/// (and, in upstream, no `namespaceSelector` is set — this type does not model a
/// `namespaceSelector`), the term defaults to the **namespace of the pod that
/// carries the affinity** (the `candidate_pod` here), NOT all namespaces.
///
/// A matching pod whose node cannot be resolved in `all_nodes`, or whose node
/// lacks the `topologyKey` label, contributes nothing (it cannot define a
/// topology pair) — exactly as in upstream's `update`/`append` helpers.
pub fn matches_pod_affinity_term(
    node: &Node,
    candidate_pod: &Pod,
    term: &crate::resources::PodAffinityTerm,
    all_pods: &[Pod],
    all_nodes: &[Node],
    _is_affinity: bool,
) -> bool {
    // Get the topology key value from the candidate node. If the candidate node
    // does not carry the topology label, it cannot belong to any topology domain
    // for this term, so the term is not satisfied.
    let candidate_topology_value = match node.metadata.labels.as_ref() {
        Some(labels) => match labels.get(&term.topology_key) {
            Some(v) => v.as_str(),
            None => return false,
        },
        None => return false,
    };

    // The namespace of the pod that carries the affinity term. Used as the
    // default match namespace when the term lists no explicit namespaces.
    let candidate_namespace = candidate_pod
        .metadata
        .namespace
        .as_deref()
        .unwrap_or("default");

    all_pods.iter().any(|p| {
        // Skip pods that aren't scheduled yet.
        let node_name = match p.spec.as_ref().and_then(|s| s.node_name.as_ref()) {
            Some(name) => name,
            None => return false,
        };

        // Check if pod matches the label selector. An **absent** selector is
        // not an empty one: upstream turns the term's selector into a
        // `labels.Selector` with `LabelSelectorAsSelector`, which answers
        // `labels.Nothing()` for nil and `labels.Everything()` for `{}`
        // (`apimachinery/pkg/apis/meta/v1/helpers.go:37-43`). So a term with no
        // `labelSelector` matches no pods at all.
        let Some(selector) = term.label_selector.as_ref() else {
            return false;
        };
        if !match_selector(selector, &p.metadata.labels) {
            return false;
        }

        // Check namespace constraint. Per the k8s spec, an empty/None
        // `namespaces` list (with no namespaceSelector, which this type does not
        // model) means the term applies to the candidate pod's own namespace —
        // NOT all namespaces.
        let pod_ns = p.metadata.namespace.as_deref().unwrap_or("default");
        match &term.namespaces {
            Some(namespaces) if !namespaces.is_empty() => {
                if !namespaces.contains(&pod_ns.to_string()) {
                    return false;
                }
            }
            _ => {
                // No explicit namespaces: restrict to the candidate pod's own namespace.
                if pod_ns != candidate_namespace {
                    return false;
                }
            }
        }

        // Resolve the node the matching pod runs on, then read its topology
        // value. The matching pod only counts when its node shares the same
        // topology value as the candidate node.
        let pod_node = match all_nodes.iter().find(|n| &n.metadata.name == node_name) {
            Some(n) => n,
            None => return false,
        };
        let pod_topology_value = pod_node
            .metadata
            .labels
            .as_ref()
            .and_then(|labels| labels.get(&term.topology_key));
        pod_topology_value.map(|v| v.as_str()) == Some(candidate_topology_value)
    })
}
