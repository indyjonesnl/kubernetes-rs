//! Ported from
//! `staging/src/k8s.io/client-go/util/csaupgrade/upgrade_test.go`. The cases of
//! `TestUpgradeCSA` are in `fixtures/csaupgrade_cases.json`.

use kubernetes_rs_client::csaupgrade::{
    find_fields_owners, managed_fields, upgrade_managed_fields, upgrade_managed_fields_patch,
};
use kubernetes_rs_common::fieldmanager::fieldset::{field_path, Set};
use serde_json::{json, Value};
use std::collections::BTreeSet;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
    name: String,
    csa_managers: BTreeSet<String>,
    ssa_manager: String,
    subresource: String,
    original: String,
    expected: String,
}

fn yaml(text: &str) -> Value {
    serde_yaml::from_str(text).unwrap()
}

#[test]
fn upgrade_csa() {
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("../fixtures/csaupgrade_cases.json")).unwrap();
    assert_eq!(cases.len(), 9);
    for case in cases {
        let original = yaml(&case.original);
        let expected = yaml(&case.expected);

        let mut upgraded = original.clone();
        upgrade_managed_fields(
            &mut upgraded,
            &case.csa_managers,
            &case.ssa_manager,
            &case.subresource,
        )
        .unwrap();
        assert_eq!(upgraded, expected, "{}", case.name);

        let patch = upgrade_managed_fields_patch(
            &original,
            &case.csa_managers,
            &case.ssa_manager,
            &case.subresource,
        )
        .unwrap();
        let mut patched = original.clone();
        for op in patch.iter().flat_map(|p| p.as_array().unwrap()) {
            assert_eq!(op["op"], "replace", "{}", case.name);
            // The server stores an absent resourceVersion as it was.
            if op["value"] != json!("") {
                let path = op["path"].as_str().unwrap();
                *patched.pointer_mut(path).unwrap() = op["value"].clone();
            }
        }
        assert_eq!(patched, expected, "{}", case.name);
    }
}

#[test]
fn find_owners() {
    let object = json!({"metadata": {"managedFields": [
        {"manager": "kubectl-client-side-apply", "operation": "Update", "apiVersion": "v1",
         "fieldsType": "FieldsV1", "fieldsV1": {
            "f:data": {".": {}, "f:key": {}},
            "f:metadata": {"f:annotations": {".": {}, "f:a": {}}}}},
        {"manager": "kubectl", "operation": "Apply", "apiVersion": "v1",
         "fieldsType": "FieldsV1", "fieldsV1": {
            "f:metadata": {"f:annotations": {"f:a": {}}}}},
    ]}});
    let entries = managed_fields(&object).unwrap();
    let owners = |operation: &str, paths: &[&[&str]]| -> Vec<String> {
        let mut fields = Set::new();
        for path in paths {
            fields.insert(&field_path(path));
        }
        find_fields_owners(&entries, operation, &fields)
            .iter()
            .map(|e| e.manager.clone().unwrap())
            .collect()
    };
    let csa = ["kubectl-client-side-apply"];
    assert_eq!(owners("Update", &[&["data"]]), csa);
    assert_eq!(owners("Update", &[&["metadata", "annotations", "a"]]), csa);
    assert_eq!(
        owners("Apply", &[&["metadata", "annotations", "a"]]),
        ["kubectl"]
    );
    assert_eq!(owners("Apply", &[&["data"]]), [""; 0]);
    assert_eq!(
        owners(
            "Update",
            &[&["data", "key"], &["metadata", "annotations", "a"]]
        ),
        csa
    );
    assert_eq!(
        owners("Update", &[&["data", "key"], &["data", "missing"]]),
        [""; 0]
    );
}
