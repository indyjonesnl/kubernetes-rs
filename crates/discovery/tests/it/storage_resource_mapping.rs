//! Every stored built-in resource this server serves is in the storage layer's
//! built-in table. `--etcd-servers-overrides` routes by that table, so a
//! missing entry would silently use the default servers
//! (`DefaultStorageFactory`, apiserver/pkg/server/storage/storage_factory.go).

use kubernetes_rs_common::feature_gates::{with_feature, ALL_FEATURES};
use kubernetes_rs_discovery::restmapper::{
    served_group_resources, served_resources_for_group_version,
};
use kubernetes_rs_storage::resource_info::static_resource_info;

#[test]
fn every_served_built_in_resource_has_a_storage_mapping() {
    let _gates: Vec<_> = ALL_FEATURES
        .iter()
        .map(|f| with_feature(*f, true))
        .collect();
    let mut wrong = Vec::new();
    let mut checked = 0;
    for group in served_group_resources(&[]) {
        let group = group.name.as_str();
        for version in ["v1", "v2", "v1beta1", "v1alpha1", "v1alpha3"] {
            let resources = served_resources_for_group_version(group, version, &[]);
            for r in resources.unwrap_or_default() {
                // Bindings and the review APIs are create-only: never stored.
                if !r.verbs.iter().any(|v| v == "get") {
                    continue;
                }
                checked += 1;
                // `events.k8s.io` events are stored as the core group's
                // (`AddCohabitatingResources`).
                let stored = match (group, r.name.as_str()) {
                    ("events.k8s.io", "events") => "",
                    _ => group,
                };
                let mapped = static_resource_info(&r.name).map(|(root, namespaced)| {
                    let group = root
                        .strip_prefix("/apis/")
                        .and_then(|gv| gv.split('/').next())
                        .unwrap_or("");
                    (group, namespaced)
                });
                if mapped != Some((stored, r.namespaced)) {
                    wrong.push(format!("{group}/{version} {}: {mapped:?}", r.name));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // Guards the enumeration itself.
    assert!(checked > 60, "only {checked} served resources");
}
