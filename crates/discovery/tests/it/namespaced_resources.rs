//! `namespaced_deletable_resources`: what a namespace deletion removes. Upstream
//! `discoverResourcesFn` + `discovery.FilteredBy(SupportsAllVerbs{delete})`
//! (`pkg/controller/namespace/deletion/namespaced_resources_deleter.go:512-519`).

use kubernetes_rs_discovery::restmapper::{namespaced_deletable_resources, DiscoveredResource};
use serde_json::json;

fn crd(
    group: &str,
    plural: &str,
    scope: &str,
    established: bool,
    served: bool,
) -> serde_json::Value {
    json!({
        "metadata": {"name": format!("{plural}.{group}")},
        "spec": {
            "group": group,
            "scope": scope,
            "names": {"plural": plural, "singular": plural, "kind": "Widget", "listKind": "WidgetList"},
            "versions": [{"name": "v1", "served": served, "storage": true}],
        },
        "status": {"acceptedNames":{"plural": plural, "singular": plural, "kind": "Widget", "listKind": "WidgetList"},"conditions": [{
            "type": "Established",
            "status": if established { "True" } else { "False" },
        }]},
    })
}

fn find<'a>(
    all: &'a [DiscoveredResource],
    group: &str,
    resource: &str,
) -> Option<&'a DiscoveredResource> {
    all.iter()
        .find(|r| r.group == group && r.resource == resource)
}

#[test]
fn built_in_namespaced_resources_are_listed_with_their_group() {
    let all = namespaced_deletable_resources(&[]);
    for (group, resource) in [
        ("", "pods"),
        ("", "configmaps"),
        ("", "secrets"),
        ("apps", "deployments"),
        ("batch", "jobs"),
        ("networking.k8s.io", "networkpolicies"),
        ("rbac.authorization.k8s.io", "rolebindings"),
        ("coordination.k8s.io", "leases"),
        ("discovery.k8s.io", "endpointslices"),
    ] {
        assert!(
            find(&all, group, resource).is_some(),
            "{group}/{resource} missing"
        );
    }
}

/// Cluster-scoped resources are not namespace content.
#[test]
fn cluster_scoped_resources_are_not_listed() {
    let all = namespaced_deletable_resources(&[]);
    for (group, resource) in [
        ("", "nodes"),
        ("", "namespaces"),
        ("", "persistentvolumes"),
        ("rbac.authorization.k8s.io", "clusterroles"),
        ("storage.k8s.io", "storageclasses"),
    ] {
        assert!(
            find(&all, group, resource).is_none(),
            "{group}/{resource} listed"
        );
    }
}

/// `FilteredBy(SupportsAllVerbs{delete})`: a resource that cannot be deleted
/// (a virtual one such as a binding or a review) is skipped.
#[test]
fn resources_without_the_delete_verb_are_not_listed() {
    let all = namespaced_deletable_resources(&[]);
    for (group, resource) in [
        ("", "bindings"),
        ("authorization.k8s.io", "localsubjectaccessreviews"),
    ] {
        assert!(
            find(&all, group, resource).is_none(),
            "{group}/{resource} listed"
        );
    }
}

#[test]
fn subresources_are_not_listed() {
    let all = namespaced_deletable_resources(&[]);
    assert!(all.iter().all(|r| !r.resource.contains('/')), "{all:?}");
}

/// A resource served at several versions or reachable twice is listed once.
#[test]
fn each_group_resource_is_listed_once() {
    let all = namespaced_deletable_resources(&[]);
    let mut seen = std::collections::BTreeSet::new();
    for r in &all {
        assert!(seen.insert((&r.group, &r.resource)), "{r:?} listed twice");
    }
}

/// Custom resources defined by an established, namespaced CRD are listed.
#[test]
fn custom_resources_of_an_established_namespaced_crd_are_listed() {
    let all =
        namespaced_deletable_resources(&[crd("example.com", "widgets", "Namespaced", true, true)]);
    let w = find(&all, "example.com", "widgets").expect("widgets listed");
    assert_eq!(w.version, "v1");
    // Built-ins are still there.
    assert!(find(&all, "", "pods").is_some());
}

#[test]
fn cluster_scoped_unestablished_and_unserved_crds_are_not_listed() {
    for (scope, established, served) in [
        ("Cluster", true, true),
        ("Namespaced", false, true),
        ("Namespaced", true, false),
    ] {
        let all = namespaced_deletable_resources(&[crd(
            "example.com",
            "widgets",
            scope,
            established,
            served,
        )]);
        assert!(
            find(&all, "example.com", "widgets").is_none(),
            "scope={scope} established={established} served={served}"
        );
    }
}

/// The origin, not the group, says how a resource is stored.
#[test]
fn a_crd_in_a_built_in_group_is_listed_as_custom() {
    let all = namespaced_deletable_resources(&[crd(
        "networking.k8s.io",
        "widgets",
        "Namespaced",
        true,
        true,
    )]);
    let custom = |resource| find(&all, "networking.k8s.io", resource).map(|r| r.custom);
    assert_eq!(custom("widgets"), Some(true));
    assert_eq!(custom("networkpolicies"), Some(false));
}
