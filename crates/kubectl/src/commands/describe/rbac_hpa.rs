//! `kubectl describe` for Role, ClusterRole, RoleBinding, ClusterRoleBinding,
//! HorizontalPodAutoscaler (autoscaling/v2 and v1) and PodDisruptionBudget.
//!
//! Ported from `staging/src/k8s.io/kubectl/pkg/describe/describe.go`:
//! `RoleDescriber.Describe` (:3300), `ClusterRoleDescriber.Describe` (:3339),
//! `CombineResourceGroup` (:3366), `RoleBindingDescriber.Describe` (:3395),
//! `ClusterRoleBindingDescriber.Describe` (:3427),
//! `describeHorizontalPodAutoscalerV2` (:3825) with `printDirectionBehavior`
//! (:3952), `describeHorizontalPodAutoscalerV1` (:3972),
//! `describePodDisruptionBudgetV1` (:4679), and the rule helpers
//! `BreakdownRule`, `CompactRules`, `SortableRuleSlice` of
//! `staging/src/k8s.io/kubectl/pkg/util/rbac/rbac.go`. Each takes the
//! already-fetched object; `events` is `None` when events were not requested.
//! Registration in `execute` is the wiring task (kubectl-P1-16).
//!
//! Deviation, documented: `CreationTimestamp` prints RFC1123Z in UTC; Go
//! prints the local zone.

use super::events::{
    describe_events_at, print_annotations_multiline, print_labels_multiline, PrefixWriter, LEVEL_0,
    LEVEL_1,
};
use super::workloads::format_label_selector;
use chrono::{DateTime, Utc};
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::Event;
use serde_json::Value;
use std::collections::BTreeMap;

const LEVEL_2: usize = 2;
const LEVEL_3: usize = 3;

fn str_at<'a>(obj: &'a Value, ptr: &str) -> &'a str {
    obj.pointer(ptr).and_then(Value::as_str).unwrap_or("")
}

fn arr<'a>(obj: &'a Value, ptr: &str) -> &'a [Value] {
    obj.pointer(ptr)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn int_at(obj: &Value, ptr: &str) -> i64 {
    obj.pointer(ptr).and_then(Value::as_i64).unwrap_or(0)
}

fn string_map(obj: &Value, ptr: &str) -> BTreeMap<String, String> {
    obj.pointer(ptr)
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                .collect()
        })
        .unwrap_or_default()
}

fn name_header(w: &mut PrefixWriter, obj: &Value) {
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(obj, "/metadata/name")),
    );
    print_labels_multiline(w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(w, "Annotations", &string_map(obj, "/metadata/annotations"));
}

fn events_block(w: &mut PrefixWriter, events: Option<&[Event]>, now: DateTime<Utc>) {
    if let Some(events) = events {
        describe_events_at(events, w, now);
    }
}

/// `Quantity.String()` of a JSON quantity; a nil `*Quantity` prints `<nil>`.
fn qs(v: Option<&Value>) -> String {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return "<nil>".to_string();
    };
    let raw = v
        .as_str()
        .map(str::to_string)
        .or_else(|| v.as_i64().map(|n| n.to_string()))
        .unwrap_or_default();
    Quantity::parse(&raw)
        .map(|q| q.canonical_string())
        .unwrap_or(raw)
}

fn present<'a>(obj: &'a Value, ptr: &str) -> Option<&'a Value> {
    obj.pointer(ptr).filter(|v| !v.is_null())
}

// ---------------------------------------------------------------------------
// RBAC
// ---------------------------------------------------------------------------

/// `rbacv1.PolicyRule`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PolicyRule {
    pub verbs: Vec<String>,
    pub api_groups: Vec<String>,
    pub resources: Vec<String>,
    pub resource_names: Vec<String>,
    pub non_resource_urls: Vec<String>,
}

/// Go `fmt` `%v` of a `[]string`: `[a b c]`, `[]` when empty or nil.
fn go_slice(v: &[String]) -> String {
    format!("[{}]", v.join(" "))
}

impl PolicyRule {
    /// Generated `PolicyRule.String()` (api/rbac/v1/generated.pb.go:980),
    /// the key of `SortableRuleSlice`.
    pub(crate) fn sort_key(&self) -> String {
        format!(
            "&PolicyRule{{Verbs:{},APIGroups:{},Resources:{},ResourceNames:{},NonResourceURLs:{},}}",
            go_slice(&self.verbs),
            go_slice(&self.api_groups),
            go_slice(&self.resources),
            go_slice(&self.resource_names),
            go_slice(&self.non_resource_urls),
        )
    }
}

fn strings_at(obj: &Value, key: &str) -> Vec<String> {
    obj.get(key)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// `rules` of a Role / ClusterRole as `PolicyRule`s.
pub fn policy_rules(obj: &Value) -> Vec<PolicyRule> {
    arr(obj, "/rules")
        .iter()
        .map(|r| PolicyRule {
            verbs: strings_at(r, "verbs"),
            api_groups: strings_at(r, "apiGroups"),
            resources: strings_at(r, "resources"),
            resource_names: strings_at(r, "resourceNames"),
            non_resource_urls: strings_at(r, "nonResourceURLs"),
        })
        .collect()
}

/// `rbac.BreakdownRule` (util/rbac/rbac.go:97-121): an equivalent list of
/// rules with at most one verb, resource and resource name each.
pub fn breakdown_rule(rule: &PolicyRule) -> Vec<PolicyRule> {
    let mut sub = Vec::new();
    for group in &rule.api_groups {
        for resource in &rule.resources {
            for verb in &rule.verbs {
                if rule.resource_names.is_empty() {
                    sub.push(PolicyRule {
                        api_groups: vec![group.clone()],
                        resources: vec![resource.clone()],
                        verbs: vec![verb.clone()],
                        ..Default::default()
                    });
                } else {
                    for name in &rule.resource_names {
                        sub.push(PolicyRule {
                            api_groups: vec![group.clone()],
                            resources: vec![resource.clone()],
                            verbs: vec![verb.clone()],
                            resource_names: vec![name.clone()],
                            ..Default::default()
                        });
                    }
                }
            }
        }
    }
    // Non-resource URLs only combine with verbs.
    for url in &rule.non_resource_urls {
        for verb in &rule.verbs {
            sub.push(PolicyRule {
                non_resource_urls: vec![url.clone()],
                verbs: vec![verb.clone()],
                ..Default::default()
            });
        }
    }
    sub
}

/// `isSimpleResourceRule` (util/rbac/rbac.go:68-91): its identity key when
/// the rule has one group, one resource, at most one name and nothing else.
type SimpleKey = (String, String, Option<String>);

fn simple_key(r: &PolicyRule) -> Option<SimpleKey> {
    if r.resource_names.len() > 1 || !r.non_resource_urls.is_empty() {
        return None;
    }
    if r.api_groups.len() != 1 || r.resources.len() != 1 {
        return None;
    }
    Some((
        r.api_groups[0].clone(),
        r.resources[0].clone(),
        r.resource_names.first().cloned(),
    ))
}

/// `rbac.CompactRules` (util/rbac/rbac.go:36-65): merge simple rules that
/// differ only by verb. Go ranges a map for the merged rules, so their order
/// is random; callers sort afterwards, as `RoleDescriber` does.
pub fn compact_rules(rules: &[PolicyRule]) -> Vec<PolicyRule> {
    let mut compacted: Vec<PolicyRule> = Vec::new();
    let mut simple: Vec<(SimpleKey, PolicyRule)> = Vec::new();
    for rule in rules {
        match simple_key(rule) {
            Some(key) => match simple.iter_mut().find(|(k, _)| *k == key) {
                Some((_, existing)) => {
                    for verb in &rule.verbs {
                        if !existing.verbs.contains(verb) {
                            existing.verbs.push(verb.clone());
                        }
                    }
                }
                None => simple.push((key, rule.clone())),
            },
            None => compacted.push(rule.clone()),
        }
    }
    compacted.extend(simple.into_iter().map(|(_, r)| r));
    compacted
}

/// `CombineResourceGroup` (describe.go:3366-3382).
pub fn combine_resource_group(resource: &[String], group: &[String]) -> String {
    let Some(first) = resource.first() else {
        return String::new();
    };
    let (head, tail) = match first.split_once('/') {
        Some((h, t)) => (h, Some(t)),
        None => (first.as_str(), None),
    };
    let mut combine = head.to_string();
    if let Some(g) = group.first().filter(|g| !g.is_empty()) {
        combine = format!("{combine}.{g}");
    }
    if let Some(t) = tail {
        combine = format!("{combine}/{t}");
    }
    combine
}

fn describe_role_like(obj: &Value) -> String {
    let breakdown: Vec<PolicyRule> = policy_rules(obj).iter().flat_map(breakdown_rule).collect();
    let mut compact = compact_rules(&breakdown);
    compact.sort_by_cached_key(PolicyRule::sort_key); // sort.Stable by String()
    let mut w = PrefixWriter::new();
    name_header(&mut w, obj);
    w.write(LEVEL_0, "PolicyRule:\n");
    w.write(
        LEVEL_1,
        "Resources\tNon-Resource URLs\tResource Names\tVerbs\n",
    );
    w.write(
        LEVEL_1,
        "---------\t-----------------\t--------------\t-----\n",
    );
    for r in &compact {
        w.write(
            LEVEL_1,
            &format!(
                "{}\t{}\t{}\t{}\n",
                combine_resource_group(&r.resources, &r.api_groups),
                go_slice(&r.non_resource_urls),
                go_slice(&r.resource_names),
                go_slice(&r.verbs)
            ),
        );
    }
    w.finish()
}

/// `RoleDescriber.Describe` (describe.go:3300-3336).
pub fn describe_role(obj: &Value) -> String {
    describe_role_like(obj)
}

/// `ClusterRoleDescriber.Describe` (describe.go:3339-3363).
pub fn describe_cluster_role(obj: &Value) -> String {
    describe_role_like(obj)
}

fn describe_binding_like(obj: &Value) -> String {
    let mut w = PrefixWriter::new();
    name_header(&mut w, obj);
    w.write(LEVEL_0, "Role:\n");
    w.write(
        LEVEL_1,
        &format!("Kind:\t{}\n", str_at(obj, "/roleRef/kind")),
    );
    w.write(
        LEVEL_1,
        &format!("Name:\t{}\n", str_at(obj, "/roleRef/name")),
    );
    w.write(LEVEL_0, "Subjects:\n");
    w.write(LEVEL_1, "Kind\tName\tNamespace\n");
    w.write(LEVEL_1, "----\t----\t---------\n");
    for s in arr(obj, "/subjects") {
        w.write(
            LEVEL_1,
            &format!(
                "{}\t{}\t{}\n",
                str_at(s, "/kind"),
                str_at(s, "/name"),
                str_at(s, "/namespace")
            ),
        );
    }
    w.finish()
}

/// `RoleBindingDescriber.Describe` (describe.go:3395-3424).
pub fn describe_role_binding(obj: &Value) -> String {
    describe_binding_like(obj)
}

/// `ClusterRoleBindingDescriber.Describe` (describe.go:3427-3456).
pub fn describe_cluster_role_binding(obj: &Value) -> String {
    describe_binding_like(obj)
}

// ---------------------------------------------------------------------------
// HorizontalPodAutoscaler
// ---------------------------------------------------------------------------

/// `time.RFC1123Z` of a `metav1.Time`, rendered in UTC.
fn rfc1123z(rfc3339: &str) -> String {
    DateTime::parse_from_rfc3339(rfc3339)
        .map(|t| {
            t.with_timezone(&Utc)
                .format("%a, %d %b %Y %H:%M:%S +0000")
                .to_string()
        })
        .unwrap_or_else(|_| "Mon, 01 Jan 0001 00:00:00 +0000".to_string())
}

fn hpa_head(w: &mut PrefixWriter, obj: &Value) {
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(obj, "/metadata/name")),
    );
    w.write(
        LEVEL_0,
        &format!("Namespace:\t{}\n", str_at(obj, "/metadata/namespace")),
    );
    print_labels_multiline(w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(w, "Annotations", &string_map(obj, "/metadata/annotations"));
    w.write(
        LEVEL_0,
        &format!(
            "CreationTimestamp:\t{}\n",
            rfc1123z(str_at(obj, "/metadata/creationTimestamp"))
        ),
    );
    w.write(
        LEVEL_0,
        &format!(
            "Reference:\t{}/{}\n",
            str_at(obj, "/spec/scaleTargetRef/kind"),
            str_at(obj, "/spec/scaleTargetRef/name")
        ),
    );
}

fn min_replicas(obj: &Value) -> String {
    present(obj, "/spec/minReplicas")
        .and_then(Value::as_i64)
        .map_or("<unset>".to_string(), |n| n.to_string())
}

/// One metric of `describeHorizontalPodAutoscalerV2` (describe.go:3846-3936).
fn describe_hpa_metric(w: &mut PrefixWriter, hpa: &Value, i: usize, metric: &Value) {
    let current = |kind: &str| -> Option<&Value> {
        arr(hpa, "/status/currentMetrics")
            .get(i)
            .and_then(|m| m.get(kind))
            .filter(|v| !v.is_null())
    };
    let unknown = || "<unknown>".to_string();
    match str_at(metric, "/type") {
        "External" => {
            let name = str_at(metric, "/external/metric/name");
            if present(metric, "/external/target/averageValue").is_some() {
                let cur = current("external")
                    .and_then(|c| present(c, "/current/averageValue"))
                    .map_or_else(unknown, |v| qs(Some(v)));
                let target = qs(metric.pointer("/external/target/averageValue"));
                w.write(
                    LEVEL_1,
                    &format!("{name:?} (target average value):\t{cur} / {target}\n"),
                );
            } else {
                let cur =
                    current("external").map_or_else(unknown, |c| qs(c.pointer("/current/value")));
                let target = qs(metric.pointer("/external/target/value"));
                w.write(
                    LEVEL_1,
                    &format!("{name:?} (target value):\t{cur} / {target}\n"),
                );
            }
        }
        "Pods" => {
            let cur =
                current("pods").map_or_else(unknown, |c| qs(c.pointer("/current/averageValue")));
            w.write(
                LEVEL_1,
                &format!(
                    "{:?} on pods:\t{cur} / {}\n",
                    str_at(metric, "/pods/metric/name"),
                    qs(metric.pointer("/pods/target/averageValue"))
                ),
            );
        }
        "Object" => {
            w.write(
                LEVEL_1,
                &format!(
                    "\"{}\" on {}/{} ",
                    str_at(metric, "/object/metric/name"),
                    str_at(metric, "/object/describedObject/kind"),
                    str_at(metric, "/object/describedObject/name")
                ),
            );
            if str_at(metric, "/object/target/type") == "AverageValue" {
                let cur = current("object")
                    .map_or_else(unknown, |c| qs(c.pointer("/current/averageValue")));
                let target = qs(metric.pointer("/object/target/averageValue"));
                w.write(
                    LEVEL_0,
                    &format!("(target average value):\t{cur} / {target}\n"),
                );
            } else {
                let cur =
                    current("object").map_or_else(unknown, |c| qs(c.pointer("/current/value")));
                let target = qs(metric.pointer("/object/target/value"));
                w.write(LEVEL_0, &format!("(target value):\t{cur} / {target}\n"));
            }
        }
        kind @ ("Resource" | "ContainerResource") => {
            let (key, status_key) = if kind == "Resource" {
                ("resource", "resource")
            } else {
                ("containerResource", "containerResource")
            };
            let at = |p: &str| format!("/{key}{p}");
            if kind == "Resource" {
                w.write(
                    LEVEL_1,
                    &format!("resource {} on pods", str_at(metric, &at("/name"))),
                );
            } else {
                w.write(
                    LEVEL_1,
                    &format!(
                        "resource {} of container \"{}\" on pods",
                        str_at(metric, &at("/name")),
                        str_at(metric, &at("/container"))
                    ),
                );
            }
            if present(metric, &at("/target/averageValue")).is_some() {
                let cur = current(status_key)
                    .map_or_else(unknown, |c| qs(c.pointer("/current/averageValue")));
                let target = qs(metric.pointer(&at("/target/averageValue")));
                w.write(LEVEL_0, &format!(":\t{cur} / {target}\n"));
            } else {
                let cur = current(status_key)
                    .and_then(|c| {
                        present(c, "/current/averageUtilization")
                            .and_then(Value::as_i64)
                            .map(|u| format!("{u}% ({})", qs(c.pointer("/current/averageValue"))))
                    })
                    .unwrap_or_else(unknown);
                let target = present(metric, &at("/target/averageUtilization"))
                    .and_then(Value::as_i64)
                    .map_or("<auto>".to_string(), |u| format!("{u}%"));
                w.write(
                    LEVEL_1,
                    &format!("(as a percentage of request):\t{cur} / {target}\n"),
                );
            }
        }
        other => w.write(LEVEL_1, &format!("<unknown metric type {other:?}>\n")),
    }
}

/// `printDirectionBehavior` (describe.go:3952-3970).
fn print_direction_behavior(w: &mut PrefixWriter, direction: &str, rules: Option<&Value>) {
    let Some(rules) = rules else { return };
    w.write(LEVEL_1, &format!("{direction}:\n"));
    if let Some(s) = present(rules, "/stabilizationWindowSeconds").and_then(Value::as_i64) {
        w.write(LEVEL_2, &format!("Stabilization Window: {s} seconds\n"));
    }
    let policies = arr(rules, "/policies");
    if !policies.is_empty() {
        let select = present(rules, "/selectPolicy")
            .and_then(Value::as_str)
            .unwrap_or("Max");
        w.write(LEVEL_2, &format!("Select Policy: {select}\n"));
        w.write(LEVEL_2, "Policies:\n");
        for p in policies {
            w.write(
                LEVEL_3,
                &format!(
                    "- Type: {}\tValue: {}\tPeriod: {} seconds\n",
                    str_at(p, "/type"),
                    int_at(p, "/value"),
                    int_at(p, "/periodSeconds")
                ),
            );
        }
    }
}

/// `describeHorizontalPodAutoscalerV2` (describe.go:3825-3950).
pub fn describe_horizontal_pod_autoscaler(
    hpa: &Value,
    events: Option<&[Event]>,
    now: DateTime<Utc>,
) -> String {
    let mut w = PrefixWriter::new();
    hpa_head(&mut w, hpa);
    w.write(LEVEL_0, "Metrics:\t( current / target )\n");
    for (i, metric) in arr(hpa, "/spec/metrics").iter().enumerate() {
        describe_hpa_metric(&mut w, hpa, i, metric);
    }
    w.write(LEVEL_0, &format!("Min replicas:\t{}\n", min_replicas(hpa)));
    w.write(
        LEVEL_0,
        &format!("Max replicas:\t{}\n", int_at(hpa, "/spec/maxReplicas")),
    );
    if let Some(b) = present(hpa, "/spec/behavior") {
        w.write(LEVEL_0, "Behavior:\n");
        print_direction_behavior(&mut w, "Scale Up", present(b, "/scaleUp"));
        print_direction_behavior(&mut w, "Scale Down", present(b, "/scaleDown"));
    }
    w.write(
        LEVEL_0,
        &format!("{} pods:\t", str_at(hpa, "/spec/scaleTargetRef/kind")),
    );
    w.write(
        LEVEL_0,
        &format!(
            "{} current / {} desired\n",
            int_at(hpa, "/status/currentReplicas"),
            int_at(hpa, "/status/desiredReplicas")
        ),
    );
    let conditions = arr(hpa, "/status/conditions");
    if !conditions.is_empty() {
        w.write(LEVEL_0, "Conditions:\n");
        w.write(LEVEL_1, "Type\tStatus\tReason\tMessage\n");
        w.write(LEVEL_1, "----\t------\t------\t-------\n");
        for c in conditions {
            w.write(
                LEVEL_1,
                &format!(
                    "{}\t{}\t{}\t{}\n",
                    str_at(c, "/type"),
                    str_at(c, "/status"),
                    str_at(c, "/reason"),
                    str_at(c, "/message")
                ),
            );
        }
    }
    events_block(&mut w, events, now);
    w.finish()
}

/// `describeHorizontalPodAutoscalerV1` (describe.go:3972-4008).
pub fn describe_horizontal_pod_autoscaler_v1(
    hpa: &Value,
    events: Option<&[Event]>,
    now: DateTime<Utc>,
) -> String {
    let mut w = PrefixWriter::new();
    hpa_head(&mut w, hpa);
    if let Some(t) = present(hpa, "/spec/targetCPUUtilizationPercentage").and_then(Value::as_i64) {
        w.write(LEVEL_0, &format!("Target CPU utilization:\t{t}%\n"));
        let cur = present(hpa, "/status/currentCPUUtilizationPercentage")
            .and_then(Value::as_i64)
            .map_or("<unknown>".to_string(), |c| c.to_string());
        w.write(LEVEL_0, &format!("Current CPU utilization:\t{cur}%\n"));
    }
    w.write(LEVEL_0, &format!("Min replicas:\t{}\n", min_replicas(hpa)));
    w.write(
        LEVEL_0,
        &format!("Max replicas:\t{}\n", int_at(hpa, "/spec/maxReplicas")),
    );
    w.write(
        LEVEL_0,
        &format!("{} pods:\t", str_at(hpa, "/spec/scaleTargetRef/kind")),
    );
    w.write(
        LEVEL_0,
        &format!(
            "{} current / {} desired\n",
            int_at(hpa, "/status/currentReplicas"),
            int_at(hpa, "/status/desiredReplicas")
        ),
    );
    events_block(&mut w, events, now);
    w.finish()
}

// ---------------------------------------------------------------------------
// PodDisruptionBudget
// ---------------------------------------------------------------------------

/// `describePodDisruptionBudgetV1` (describe.go:4679-4711).
pub fn describe_pod_disruption_budget(
    pdb: &Value,
    events: Option<&[Event]>,
    now: DateTime<Utc>,
) -> String {
    let int_or_string = |ptr: &str| match pdb.pointer(ptr) {
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };
    let mut w = PrefixWriter::new();
    w.write(
        LEVEL_0,
        &format!("Name:\t{}\n", str_at(pdb, "/metadata/name")),
    );
    w.write(
        LEVEL_0,
        &format!("Namespace:\t{}\n", str_at(pdb, "/metadata/namespace")),
    );
    if let Some(m) = int_or_string("/spec/minAvailable") {
        w.write(LEVEL_0, &format!("Min available:\t{m}\n"));
    } else if let Some(m) = int_or_string("/spec/maxUnavailable") {
        w.write(LEVEL_0, &format!("Max unavailable:\t{m}\n"));
    }
    match present(pdb, "/spec/selector") {
        Some(sel) => w.write(
            LEVEL_0,
            &format!("Selector:\t{}\n", format_label_selector(sel)),
        ),
        None => w.write(LEVEL_0, "Selector:\t<unset>\n"),
    }
    w.write(LEVEL_0, "Status:\n");
    w.write(
        LEVEL_2,
        &format!(
            "Allowed disruptions:\t{}\n",
            int_at(pdb, "/status/disruptionsAllowed")
        ),
    );
    w.write(
        LEVEL_2,
        &format!("Current:\t{}\n", int_at(pdb, "/status/currentHealthy")),
    );
    w.write(
        LEVEL_2,
        &format!("Desired:\t{}\n", int_at(pdb, "/status/desiredHealthy")),
    );
    w.write(
        LEVEL_2,
        &format!("Total:\t{}\n", int_at(pdb, "/status/expectedPods")),
    );
    events_block(&mut w, events, now);
    w.finish()
}
