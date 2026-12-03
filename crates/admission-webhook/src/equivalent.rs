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
    fn equivalents<'a>(
        &'a self,
        resource: &'a GroupVersionResource,
    ) -> EquivFuture<'a, Vec<(GroupVersionResource, GroupVersionKind)>>;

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

/// The `matchPolicy: Equivalent` half of `ShouldCallHook`: only called after
/// the exact match failed. `None` when the policy is `Exact` or no equivalent
/// matches a rule.
pub async fn match_equivalent(
    provider: &dyn EquivalenceProvider,
    rules: &[RuleWithOperations],
    match_policy: Option<&MatchPolicy>,
    operation: &Operation,
    gvr: &GroupVersionResource,
    namespace: Option<&str>,
) -> Option<EquivalentMatch> {
    // `matchPolicy` defaults to Equivalent in admissionregistration/v1.
    if matches!(match_policy, Some(MatchPolicy::Exact)) {
        return None;
    }
    let (resource, subresource) = gvr.resource.split_once('/').unwrap_or((&gvr.resource, ""));
    let base = GroupVersionResource {
        group: gvr.group.clone(),
        version: gvr.version.clone(),
        resource: resource.to_string(),
    };
    let equivalents = provider.equivalents(&base).await;
    // OuterLoop: for each rule, each equivalent resource.
    for rule in rules {
        for (egvr, egvk) in &equivalents {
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

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::resources::{OperationType, Rule};

    struct Fake;
    impl EquivalenceProvider for Fake {
        fn equivalents<'a>(
            &'a self,
            r: &'a GroupVersionResource,
        ) -> EquivFuture<'a, Vec<(GroupVersionResource, GroupVersionKind)>> {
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
            Box::pin(async move { out })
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

    #[tokio::test]
    async fn equivalent_version_matches_and_reports_kind() {
        let m = match_equivalent(
            &Fake,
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
        assert!(match_equivalent(
            &Fake,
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
        assert!(match_equivalent(
            &Fake,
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
        let m = match_equivalent(
            &Fake,
            &[rule("v2", "widgets/status")],
            None,
            &Operation::Update,
            &gvr("v1", "widgets/status"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(m.gvr.resource, "widgets/status");
        // A rule for the bare resource must not match the subresource.
        assert!(match_equivalent(
            &Fake,
            &[rule("v2", "widgets")],
            None,
            &Operation::Update,
            &gvr("v1", "widgets/status"),
            None
        )
        .await
        .is_none());
    }
}
