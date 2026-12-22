//! Group and version order of the `/apis` documents.
//!
//! The legacy `APIGroupList` is built by the kube-aggregator `apisHandler`
//! from APIServices sorted by `SortedByGroupAndVersion`
//! (`apis/apiregistration/v1/helper/helpers.go`), and the aggregated document
//! by `calculateAPIGroupsLocked`
//! (`apiserver/pkg/endpoints/discovery/aggregated/handler.go`). Both order by
//! `groupPriorityMinimum`, highest first; the legacy list breaks a tie on the
//! APIService name (`<version>.<group>`), the aggregated one on the group name.

use std::cmp::Reverse;
use std::collections::HashMap;

use crate::kube_version::compare_kube_aware_version_strings;

/// `APIRegistrationGroupPriority` (kube-aggregator `handler_discovery.go:54`).
/// `apisHandler` puts the group first in the legacy list as well.
pub const API_REGISTRATION_GROUP: &str = "apiregistration.k8s.io";
pub const API_REGISTRATION_GROUP_PRIORITY: i32 = 20001;

/// What `crdregistration_controller.go` and
/// `customresource_discovery_controller.go:278` give every CRD group version.
pub const CRD_PRIORITY: Priority = (1000, 100);

/// `(groupPriorityMinimum, versionPriority)`.
pub type Priority = (i32, i32);

/// `DefaultGenericAPIServicePriorities` (aggregator.go:317-352), as
/// `(group, version, group priority, version priority)`.
pub const DEFAULT_GENERIC_API_SERVICE_PRIORITIES: &[(&str, &str, i32, i32)] = &[
    ("", "v1", 18000, 1),
    ("events.k8s.io", "v1", 17750, 15),
    ("events.k8s.io", "v1beta1", 17750, 5),
    ("authentication.k8s.io", "v1", 17700, 15),
    ("authentication.k8s.io", "v1beta1", 17700, 9),
    ("authentication.k8s.io", "v1alpha1", 17700, 1),
    ("authorization.k8s.io", "v1", 17600, 15),
    ("certificates.k8s.io", "v1", 17300, 15),
    ("certificates.k8s.io", "v1beta1", 17300, 9),
    ("certificates.k8s.io", "v1alpha1", 17300, 1),
    ("rbac.authorization.k8s.io", "v1", 17000, 15),
    ("apiextensions.k8s.io", "v1", 16700, 15),
    ("admissionregistration.k8s.io", "v1", 16700, 15),
    ("admissionregistration.k8s.io", "v1beta1", 16700, 12),
    ("admissionregistration.k8s.io", "v1alpha1", 16700, 9),
    ("coordination.k8s.io", "v1", 16500, 15),
    ("coordination.k8s.io", "v1beta1", 16500, 13),
    ("coordination.k8s.io", "v1alpha2", 16500, 12),
    ("discovery.k8s.io", "v1", 16200, 15),
    ("discovery.k8s.io", "v1beta1", 16200, 12),
    ("flowcontrol.apiserver.k8s.io", "v1", 16100, 21),
    ("flowcontrol.apiserver.k8s.io", "v1beta3", 16100, 18),
    ("flowcontrol.apiserver.k8s.io", "v1beta2", 16100, 15),
    ("flowcontrol.apiserver.k8s.io", "v1beta1", 16100, 12),
    ("flowcontrol.apiserver.k8s.io", "v1alpha1", 16100, 9),
    ("internal.apiserver.k8s.io", "v1alpha1", 16000, 9),
    ("resource.k8s.io", "v1alpha3", 15900, 9),
    ("storagemigration.k8s.io", "v1beta1", 15800, 9),
];

/// The kube-apiserver's own `apiVersionPriorities` overlay
/// (`cmd/kube-apiserver/app/aggregator.go:31-60`, `merge(DefaultGeneric...,
/// {...})`): the groups served by the kube-apiserver rather than the generic
/// control plane. Entries here win over [`DEFAULT_GENERIC_API_SERVICE_PRIORITIES`].
pub const KUBE_APISERVER_API_VERSION_PRIORITIES: &[(&str, &str, i32, i32)] = &[
    ("", "v1", 18000, 1),
    ("apps", "v1", 17800, 15),
    ("autoscaling", "v1", 17500, 15),
    ("autoscaling", "v2", 17500, 30),
    ("autoscaling", "v2beta1", 17500, 9),
    ("autoscaling", "v2beta2", 17500, 1),
    ("batch", "v1", 17400, 15),
    ("batch", "v1beta1", 17400, 9),
    ("batch", "v2alpha1", 17400, 9),
    ("networking.k8s.io", "v1", 17200, 15),
    ("networking.k8s.io", "v1beta1", 17200, 9),
    ("policy", "v1", 17100, 15),
    ("policy", "v1beta1", 17100, 9),
    ("storage.k8s.io", "v1", 16800, 15),
    ("storage.k8s.io", "v1beta1", 16800, 9),
    ("storage.k8s.io", "v1alpha1", 16800, 1),
    ("scheduling.k8s.io", "v1", 16600, 15),
    ("scheduling.k8s.io", "v1alpha1", 16600, 1),
    ("node.k8s.io", "v1", 16300, 15),
    ("node.k8s.io", "v1alpha1", 16300, 1),
    ("node.k8s.io", "v1beta1", 16300, 9),
    ("resource.k8s.io", "v1", 16200, 21),
    ("resource.k8s.io", "v1beta2", 16200, 15),
    ("resource.k8s.io", "v1beta1", 16200, 9),
    ("resource.k8s.io", "v1alpha3", 16200, 1),
];

/// The kube-apiserver's priority of a built-in group version.
pub fn built_in(group: &str, version: &str) -> Option<Priority> {
    KUBE_APISERVER_API_VERSION_PRIORITIES
        .iter()
        .chain(DEFAULT_GENERIC_API_SERVICE_PRIORITIES)
        .find(|(g, v, _, _)| *g == group && *v == version)
        .map(|&(_, _, group_priority, version_priority)| (group_priority, version_priority))
}

/// An APIService, as far as discovery order is concerned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServicePriority {
    pub priority: Priority,
    /// `spec.service` is set: the group version is proxied.
    pub remote: bool,
}

/// The stored APIServices by `(group, version)`.
pub type ServicePriorities = HashMap<(String, String), ServicePriority>;

fn stored<'a>(
    services: &'a ServicePriorities,
    group: &str,
    version: &str,
) -> Option<&'a ServicePriority> {
    services.get(&(group.to_string(), version.to_string()))
}

/// Where the legacy `APIGroupList` puts `group`: `SortedByGroupAndVersion`
/// places a group where its first APIService sorts (`ByGroupPriorityMinimum`).
/// A version with no stored APIService has the priority it would be
/// autoregistered with.
pub fn legacy_group_key<'a>(
    services: &ServicePriorities,
    group: &str,
    versions: impl IntoIterator<Item = &'a str>,
    custom: bool,
) -> (Reverse<i32>, String) {
    if group == API_REGISTRATION_GROUP {
        return (Reverse(API_REGISTRATION_GROUP_PRIORITY), String::new());
    }
    versions
        .into_iter()
        .map(|version| {
            let (group_priority, _) = stored(services, group, version)
                .map(|s| s.priority)
                .or_else(|| built_in(group, version))
                .or_else(|| custom.then_some(CRD_PRIORITY))
                .unwrap_or_default();
            (Reverse(group_priority), format!("{version}.{group}"))
        })
        .min()
        .unwrap_or_else(|| (Reverse(0), group.to_string()))
}

/// The priority the aggregated discovery manager holds for a group version.
/// Where more than one source serves it, the lowest wins (`aggregated/handler.go`:
/// `AggregatorSource` < `BuiltinSource` < `CRDSource`): a proxied APIService's
/// own (`handler_discovery.go:434`; local APIServices are not tracked there),
/// then the built-in one (`aggregator.go`, "Imbue all builtin
/// group-priorities"), then the CRD one.
pub fn aggregated_priority(
    services: &ServicePriorities,
    group: &str,
    version: &str,
    custom: bool,
) -> Priority {
    stored(services, group, version)
        .filter(|s| s.remote)
        .map(|s| s.priority)
        .or_else(|| {
            (group == API_REGISTRATION_GROUP).then_some((API_REGISTRATION_GROUP_PRIORITY, 0))
        })
        .or_else(|| built_in(group, version))
        .or_else(|| custom.then_some(CRD_PRIORITY))
        .unwrap_or_default()
}

/// `ByVersionPriority`: higher priority first, then the kube-aware version.
pub fn sort_versions<T>(items: &mut [T], key: impl Fn(&T) -> (i32, &str)) {
    items.sort_by(|a, b| {
        let ((a_priority, a_version), (b_priority, b_version)) = (key(a), key(b));
        b_priority
            .cmp(&a_priority)
            .then_with(|| compare_kube_aware_version_strings(b_version, a_version).cmp(&0))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(group: &str, version: &str, priority: Priority, remote: bool) -> ServicePriorities {
        HashMap::from([(
            (group.to_string(), version.to_string()),
            ServicePriority { priority, remote },
        )])
    }

    /// `ByGroupPriorityMinimum` compares APIService names on a tie, so the
    /// version counts before the group.
    #[test]
    fn legacy_ties_break_on_the_api_service_name() {
        let none = ServicePriorities::new();
        let a = legacy_group_key(&none, "a.example.com", ["v2"], true);
        let z = legacy_group_key(&none, "z.example.com", ["v1"], true);
        assert!(z < a);
    }

    #[test]
    fn aggregated_ignores_a_local_api_service() {
        let local = service("apps", "v1", (1, 1), false);
        assert_eq!(
            aggregated_priority(&local, "apps", "v1", false),
            (17800, 15)
        );
        let remote = service("m.example.com", "v1", (100, 200), true);
        assert_eq!(
            aggregated_priority(&remote, "m.example.com", "v1", false),
            (100, 200)
        );
    }

    #[test]
    fn aggregated_prefers_a_proxied_api_service_over_built_in_and_crd() {
        let remote = service("apps", "v1", (100, 200), true);
        assert_eq!(
            aggregated_priority(&remote, "apps", "v1", false),
            (100, 200)
        );
        assert_eq!(aggregated_priority(&remote, "apps", "v1", true), (100, 200));
    }

    #[test]
    fn versions_sort_by_priority_then_kube_aware_version() {
        let mut v = vec![(10, "v1beta1"), (10, "v1"), (20, "v1alpha1")];
        sort_versions(&mut v, |&(p, n)| (p, n));
        assert_eq!(v, [(20, "v1alpha1"), (10, "v1"), (10, "v1beta1")]);
    }
}
