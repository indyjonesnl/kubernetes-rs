//! A CRD is discovered under `status.acceptedNames`, not `spec.names`
//! (apiextensions-apiserver
//! `pkg/apiserver/customresource_discovery_controller.go` `sync`).

use kubernetes_rs_discovery::restmapper::{
    served_group_resources, served_resources_for_group_version,
};
use serde_json::{json, Value};

/// A CRD whose requested names were not all accepted.
fn crd(conditions: &[&str]) -> Value {
    let conditions: Vec<Value> = conditions
        .iter()
        .map(|t| json!({"type": t, "status": "True"}))
        .collect();
    json!({
        "metadata": {"name": "widgets.example.com"},
        "spec": {
            "group": "example.com",
            "scope": "Namespaced",
            "names": {"plural": "requested", "singular": "requested", "kind": "Requested"},
            "versions": [{"name": "v1", "served": true, "storage": true}],
        },
        "status": {
            "acceptedNames": {"plural": "widgets", "singular": "widget", "kind": "Widget"},
            "conditions": conditions,
        },
    })
}

#[test]
fn rest_mapper_input_uses_the_accepted_names() {
    let groups = served_group_resources(&[crd(&["Established"])]);
    let g = groups.iter().find(|g| g.name == "example.com").unwrap();
    let r = &g.versioned_resources["v1"][0];
    assert_eq!(
        (r.name.as_str(), r.singular_name.as_str(), r.kind.as_str()),
        ("widgets", "widget", "Widget")
    );
}

#[test]
fn group_version_resources_use_the_accepted_plural() {
    let resources =
        served_resources_for_group_version("example.com", "v1", &[crd(&["Established"])]).unwrap();
    let names: Vec<&str> = resources.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["widgets"]);
}

/// `sync`: "if we're terminating we don't allow some verbs".
#[test]
fn a_terminating_crd_publishes_no_write_verbs() {
    let crds = [crd(&["Established", "Terminating"])];
    let resources = served_resources_for_group_version("example.com", "v1", &crds).unwrap();
    assert_eq!(
        resources[0].verbs,
        ["delete", "deletecollection", "get", "list", "watch"]
    );
}
