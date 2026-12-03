//! `matchPolicy: Equivalent`: match a request through the other served
//! versions of the same resource.
//!
//! Port of `ShouldCallHook` in
//! `staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/generic/webhook.go`
//! (release-1.35): with `MatchPolicy == Equivalent` (the v1 default) and no
//! exact match, the rules are tried (outer loop) against every
//! `EquivalentResourcesFor(resource, subresource)` (inner loop) and the
//! webhook is invoked with the equivalent resource and the `KindFor` that
//! resource, the object being converted to that kind
//! (`VersionedAttributes.ConvertToGVK`). The request keeps `requestKind` /
//! `requestResource` as the original (`request/admissionreview.go`
//! `CreateAdmissionObjects`).
//!
//! Upstream gets the equivalents from the `RESTMapper` + scheme, which cover
//! built-ins and CRDs. kubernetes-rs has no scheme-wide mapper, so the api
//! server installs an [`EquivalenceProvider`]; the one shipped covers the
//! served versions of CustomResourceDefinitions. Built-in resources, and the
//! mutating path, are not covered yet (no provider answer = Exact).

use kubernetes_rs_common::admission::Operation;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};
use kubernetes_rs_common::resources::admission_webhook::MatchPolicy;
use kubernetes_rs_common::resources::RuleWithOperations;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use crate::rules_matcher::{self, RuleAttributes};

pub type EquivFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// `EquivalentResourcesFor` + `KindFor` + `ConvertToGVK`.
pub trait EquivalenceProvider: Send + Sync {
    /// Other served versions of the same group/resource (never `resource`
    /// itself), each with its kind. `resource` carries no subresource.
    /// Upstream's mapper is in memory and cannot fail; ours reads
    /// CustomResourceDefinitions from storage, and a storage error is not
    /// "no equivalents" (the caller turns it into an internal error).
    fn equivalents<'a>(
        &'a self,
        resource: &'a GroupVersionResource,
    ) -> EquivFuture<'a, Result<Vec<(GroupVersionResource, GroupVersionKind)>, String>>;

    /// Convert `object` to `to`'s version.
    fn convert<'a>(
        &'a self,
        object: Value,
        to: &'a GroupVersionKind,
    ) -> EquivFuture<'a, Result<Value, String>>;
}

static PROVIDER: OnceLock<Arc<dyn EquivalenceProvider>> = OnceLock::new();

/// Install the process-wide provider (first call wins).
pub fn set_equivalence_provider(p: Arc<dyn EquivalenceProvider>) {
    let _ = PROVIDER.set(p);
}

pub fn equivalence_provider() -> Option<&'static Arc<dyn EquivalenceProvider>> {
    PROVIDER.get()
}

/// `RuleAttributes` for a request GVR whose resource may carry a subresource.
pub fn rule_attributes(
    gvr: &GroupVersionResource,
    namespace: Option<&str>,
    operation: &Operation,
) -> RuleAttributes {
    let (resource, subresource) = gvr.resource.split_once('/').unwrap_or((&gvr.resource, ""));
    RuleAttributes {
        group: gvr.group.clone(),
        version: gvr.version.clone(),
        resource: resource.to_string(),
        subresource: subresource.to_string(),
        namespace: namespace.unwrap_or("").to_string(),
        operation: operation.clone(),
    }
}

/// The equivalent a webhook matched through, when no rule matched exactly.
pub struct EquivalentMatch {
    pub gvk: GroupVersionKind,
    /// With the subresource, as the request's GVR carries it.
    pub gvr: GroupVersionResource,
}

/// Whether `matchPolicy` allows equivalent matching. It defaults to
/// Equivalent in admissionregistration/v1.
pub fn policy_is_equivalent(match_policy: Option<&MatchPolicy>) -> bool {
    !matches!(match_policy, Some(MatchPolicy::Exact))
}

/// The request's GVR without its subresource, the key `equivalents` takes.
pub fn base_resource(gvr: &GroupVersionResource) -> GroupVersionResource {
    GroupVersionResource {
        group: gvr.group.clone(),
        version: gvr.version.clone(),
        resource: gvr
            .resource
            .split_once('/')
            .map_or(gvr.resource.as_str(), |(r, _)| r)
            .to_string(),
    }
}

/// The `matchPolicy: Equivalent` half of `ShouldCallHook`: only called after
/// the exact match failed, with the provider's `equivalents` for the request
/// (looked up once per request by the caller). `None` when the policy is
/// `Exact` or no equivalent matches a rule.
pub fn match_equivalent(
    equivalents: &[(GroupVersionResource, GroupVersionKind)],
    rules: &[RuleWithOperations],
    match_policy: Option<&MatchPolicy>,
    operation: &Operation,
    gvr: &GroupVersionResource,
    namespace: Option<&str>,
) -> Option<EquivalentMatch> {
    if !policy_is_equivalent(match_policy) {
        return None;
    }
    let subresource = gvr.resource.split_once('/').map_or("", |(_, s)| s);
    // OuterLoop: for each rule, each equivalent resource.
    for rule in rules {
        for (egvr, egvk) in equivalents {
            let attr = RuleAttributes {
                group: egvr.group.clone(),
                version: egvr.version.clone(),
                resource: egvr.resource.clone(),
                subresource: subresource.to_string(),
                namespace: namespace.unwrap_or("").to_string(),
                operation: operation.clone(),
            };
            if rules_matcher::matches(rule, &attr) {
                let full = if subresource.is_empty() {
                    egvr.resource.clone()
                } else {
                    format!("{}/{}", egvr.resource, subresource)
                };
                return Some(EquivalentMatch {
                    gvk: egvk.clone(),
                    gvr: GroupVersionResource {
                        group: egvr.group.clone(),
                        version: egvr.version.clone(),
                        resource: full,
                    },
                });
            }
        }
    }
    None
}

/// `matchesResourceRules` (policy/matching/matching.go): the rules of a
/// `NamedRuleWithOperations` list (as JSON), each honouring `resourceNames`,
/// first against the request's own resource and, when `matchPolicy` is
/// `Equivalent`, against its equivalents. `matchPolicy` nil is Exact here, as
/// upstream (defaulting to Equivalent is the API's job).
pub async fn matches_named_rules(
    rules: &[Value],
    match_policy: Option<&str>,
    operation: &Operation,
    gvr: &GroupVersionResource,
    namespace: Option<&str>,
    name: &str,
) -> bool {
    let parsed: Vec<(RuleWithOperations, Vec<String>)> = rules
        .iter()
        .filter_map(|r| {
            let rule: RuleWithOperations = serde_json::from_value(r.clone()).ok()?;
            let names = r
                .get("resourceNames")
                .and_then(|n| n.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|s| s.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            Some((rule, names))
        })
        .collect();
    // An empty name list always matches.
    let name_ok = |names: &[String]| names.is_empty() || names.iter().any(|n| n == name);
    let attr = rule_attributes(gvr, namespace, operation);
    for (rule, names) in &parsed {
        if rules_matcher::matches(rule, &attr) && name_ok(names) {
            return true;
        }
    }
    if match_policy != Some("Equivalent") {
        return false;
    }
    let Some(provider) = equivalence_provider() else {
        return false;
    };
    let resource = gvr
        .resource
        .split_once('/')
        .map_or(gvr.resource.as_str(), |(r, _)| r);
    let base = GroupVersionResource {
        group: gvr.group.clone(),
        version: gvr.version.clone(),
        resource: resource.to_string(),
    };
    let equivalents = provider.equivalents(&base).await;
    for (rule, names) in &parsed {
        for (egvr, _) in &equivalents {
            let mut eattr = attr.clone();
            eattr.group = egvr.group.clone();
            eattr.version = egvr.version.clone();
            eattr.resource = egvr.resource.clone();
            if rules_matcher::matches(rule, &eattr) && name_ok(names) {
                return true;
            }
        }
    }
    false
}

/// `Matcher.Matches` resource half (matching.go:73-110) for one criteria
/// object (`matchConstraints` / `matchResources`): excluded by
/// `excludeResourceRules`, else matched by `resourceRules` (none = everything).
pub async fn criteria_resources_match(
    criteria: Option<&Value>,
    operation: &Operation,
    gvr: &GroupVersionResource,
    namespace: Option<&str>,
    name: &str,
) -> bool {
    let Some(c) = criteria else { return true };
    let policy = c.get("matchPolicy").and_then(|v| v.as_str());
    let list = |k: &str| -> Vec<Value> {
        c.get(k)
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default()
    };
    let exclude = list("excludeResourceRules");
    if !exclude.is_empty()
        && matches_named_rules(&exclude, policy, operation, gvr, namespace, name).await
    {
        return false;
    }
    let include = list("resourceRules");
    include.is_empty()
        || matches_named_rules(&include, policy, operation, gvr, namespace, name).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::resources::{OperationType, Rule};

    struct Fake;
    impl EquivalenceProvider for Fake {
        fn equivalents<'a>(
            &'a self,
            r: &'a GroupVersionResource,
        ) -> EquivFuture<'a, Result<Vec<(GroupVersionResource, GroupVersionKind)>, String>>
        {
            let out = ["v1", "v2"]
                .iter()
                .filter(|v| **v != r.version)
                .map(|v| {
                    (
                        GroupVersionResource {
                            group: r.group.clone(),
                            version: v.to_string(),
                            resource: r.resource.clone(),
                        },
                        GroupVersionKind {
                            group: r.group.clone(),
                            version: v.to_string(),
                            kind: "Widget".into(),
                        },
                    )
                })
                .collect();
            Box::pin(async move { Ok(out) })
        }
        fn convert<'a>(
            &'a self,
            o: Value,
            _: &'a GroupVersionKind,
        ) -> EquivFuture<'a, Result<Value, String>> {
            Box::pin(async move { Ok(o) })
        }
    }

    fn rule(version: &str, resource: &str) -> RuleWithOperations {
        RuleWithOperations {
            operations: vec![OperationType::All],
            rule: Rule {
                api_groups: vec!["example.com".into()],
                api_versions: vec![version.into()],
                resources: vec![resource.into()],
                scope: None,
            },
        }
    }

    fn gvr(v: &str, r: &str) -> GroupVersionResource {
        GroupVersionResource {
            group: "example.com".into(),
            version: v.into(),
            resource: r.into(),
        }
    }

    async fn m(
        rules: &[RuleWithOperations],
        policy: Option<&MatchPolicy>,
        op: &Operation,
        g: &GroupVersionResource,
        ns: Option<&str>,
    ) -> Option<EquivalentMatch> {
        let eqs = Fake.equivalents(&base_resource(g)).await.unwrap();
        match_equivalent(&eqs, rules, policy, op, g, ns)
    }

    #[tokio::test]
    async fn equivalent_version_matches_and_reports_kind() {
        let m = m(
            &[rule("v2", "widgets")],
            Some(&MatchPolicy::Equivalent),
            &Operation::Create,
            &gvr("v1", "widgets"),
            Some("ns"),
        )
        .await
        .expect("equivalent match");
        assert_eq!(m.gvr, gvr("v2", "widgets"));
        assert_eq!(
            (m.gvk.version.as_str(), m.gvk.kind.as_str()),
            ("v2", "Widget")
        );
    }

    #[tokio::test]
    async fn default_policy_is_equivalent() {
        assert!(m(
            &[rule("v2", "widgets")],
            None,
            &Operation::Create,
            &gvr("v1", "widgets"),
            None
        )
        .await
        .is_some());
    }

    #[tokio::test]
    async fn exact_policy_never_matches_equivalents() {
        assert!(m(
            &[rule("v2", "widgets")],
            Some(&MatchPolicy::Exact),
            &Operation::Create,
            &gvr("v1", "widgets"),
            None
        )
        .await
        .is_none());
    }

    #[tokio::test]
    async fn subresource_is_kept_on_the_equivalent() {
        let r = m(
            &[rule("v2", "widgets/status")],
            None,
            &Operation::Update,
            &gvr("v1", "widgets/status"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(r.gvr.resource, "widgets/status");
        // A rule for the bare resource must not match the subresource.
        assert!(m(
            &[rule("v2", "widgets")],
            None,
            &Operation::Update,
            &gvr("v1", "widgets/status"),
            None
        )
        .await
        .is_none());
    }

    #[test]
    fn base_resource_drops_the_subresource() {
        assert_eq!(
            base_resource(&gvr("v1", "widgets/status")),
            gvr("v1", "widgets")
        );
    }

    fn crit(v: serde_json::Value) -> Option<serde_json::Value> {
        Some(v)
    }

    #[tokio::test]
    async fn criteria_exclude_and_include() {
        let g = gvr("v1", "widgets");
        let inc = serde_json::json!({"resourceRules":[{"operations":["*"],"apiGroups":["example.com"],"apiVersions":["v1"],"resources":["widgets"]}]});
        assert!(
            criteria_resources_match(
                crit(inc.clone()).as_ref(),
                &Operation::Create,
                &g,
                Some("n"),
                "a"
            )
            .await
        );
        // wrong version in rule: no match (apiVersions is honoured).
        let wrong = serde_json::json!({"resourceRules":[{"operations":["*"],"apiGroups":["example.com"],"apiVersions":["v9"],"resources":["widgets"]}]});
        assert!(
            !criteria_resources_match(Some(&wrong), &Operation::Create, &g, Some("n"), "a").await
        );
        // exclude wins.
        let mut both = inc.clone();
        both["excludeResourceRules"] = serde_json::json!([{"operations":["CREATE"],"apiGroups":["*"],"apiVersions":["*"],"resources":["widgets"]}]);
        assert!(
            !criteria_resources_match(Some(&both), &Operation::Create, &g, Some("n"), "a").await
        );
        assert!(
            criteria_resources_match(Some(&both), &Operation::Update, &g, Some("n"), "a").await
        );
        // no rules at all: everything.
        assert!(
            criteria_resources_match(
                Some(&serde_json::json!({})),
                &Operation::Delete,
                &g,
                None,
                "a"
            )
            .await
        );
    }

    #[tokio::test]
    async fn resource_names_and_scope() {
        let g = gvr("v1", "widgets");
        let c = serde_json::json!({"resourceRules":[{"operations":["*"],"apiGroups":["*"],"apiVersions":["*"],"resources":["*"],"resourceNames":["only"],"scope":"Namespaced"}]});
        assert!(
            criteria_resources_match(Some(&c), &Operation::Create, &g, Some("n"), "only").await
        );
        assert!(
            !criteria_resources_match(Some(&c), &Operation::Create, &g, Some("n"), "other").await
        );
        // Namespaced scope does not match a cluster-scoped request.
        assert!(!criteria_resources_match(Some(&c), &Operation::Create, &g, None, "only").await);
    }
}
