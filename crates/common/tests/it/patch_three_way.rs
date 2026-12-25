//! The case tables of apimachinery `strategicpatch/patch_test.go`
//! (`TestStrategicMergePatch`) and `jsonmergepatch/patch_test.go`
//! (`TestCreateThreeWayJSONMergePatch`), run as upstream runs them.

use kubernetes_rs_common::patch::three_way::*;
use kubernetes_rs_common::patch::*;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cases {
    test_cases: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
    description: String,
    original: Option<Value>,
    two_way: Option<Value>,
    two_way_result: Option<Value>,
    modified: Option<Value>,
    current: Option<Value>,
    three_way: Option<Value>,
    result: Option<Value>,
    expected_error: Option<String>,
}

fn bytes(doc: &Option<Value>) -> Vec<u8> {
    doc.as_ref()
        .map(|d| serde_json::to_vec(d).unwrap())
        .unwrap_or_default()
}

fn or_empty(doc: &Option<Value>) -> Value {
    doc.clone().unwrap_or_else(|| json!({}))
}

/// `MergeItem` of patch_test.go, as a schema.
/// `mergeItemPtr` is a `*MergeItem`, which `LookupPatchMetadataForSlice`
/// (meta.go) resolves to the element type, as for a slice.
fn merge_item() -> PatchSchema {
    PatchSchema::for_test(
        &json!({"gvk": {}, "defs": {
            "MergeItem": {
                "name": ["P:string", "", ""],
                "value": ["P:string", "", ""],
                "other": ["P:string", "", ""],
                "mergingList": ["L:S:MergeItem", "merge", "name"],
                "nonMergingList": ["L:S:MergeItem", "", ""],
                "mergingIntList": ["L:P:int", "merge", ""],
                "nonMergingIntList": ["L:P:int", "", ""],
                "mergeItemPtr": ["L:S:MergeItem", "merge", "name"],
                "simpleMap": ["M:P:string", "", ""],
                "replacingItem": ["S:RawExtension", "replace", ""],
                "retainKeysMap": ["S:RetainKeysMergeItem", "retainKeys", ""],
                "retainKeysMergingList": ["L:S:MergeItem", "merge,retainKeys", "name"],
            },
            "RetainKeysMergeItem": {
                "name": ["P:string", "", ""],
                "value": ["P:string", "", ""],
                "other": ["P:string", "", ""],
                "simpleMap": ["M:P:string", "", ""],
                "mergingIntList": ["L:P:int", "merge", ""],
                "mergingList": ["L:S:MergeItem", "merge", "name"],
                "nonMergingList": ["L:S:MergeItem", "", ""],
            },
            "RawExtension": {},
        }})
        .to_string(),
        "MergeItem",
    )
}

/// `sortMergeListsByName` for `MergeItem`: the order of a merging list is not
/// significant in the comparisons.
fn sorted(doc: &Value) -> Value {
    let Value::Object(map) = doc else {
        return doc.clone();
    };
    let text = |v: &Value| match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    Value::Object(
        map.iter()
            .map(|(k, v)| {
                let v = match v {
                    Value::Array(list) if k == "mergingList" || k == "retainKeysMergingList" => {
                        let mut list: Vec<Value> = list.iter().map(sorted).collect();
                        list.sort_by_cached_key(|v| text(&v["name"]));
                        Value::Array(list)
                    }
                    Value::Array(list)
                        if k == "mergingIntList"
                            || k == "$retainKeys"
                            || k.starts_with("$deleteFromPrimitiveList/") =>
                    {
                        let mut list = list.clone();
                        list.sort_by_cached_key(text);
                        list.dedup();
                        Value::Array(list)
                    }
                    Value::Object(_) => sorted(v),
                    other => other.clone(),
                };
                (k.clone(), v)
            })
            .collect(),
    )
}

fn apply(original: &Value, patch: &Value, schema: &PatchSchema) -> Result<Value, PatchError> {
    apply_patch_with_schema(
        original,
        patch,
        PatchType::StrategicMergePatch,
        Some(schema),
    )
}

/// `testTwoWayPatch`.
fn two_way(case: &Case, schema: &PatchSchema) -> Result<(), String> {
    if case.original.is_none() && case.two_way.is_none() {
        return Ok(());
    }
    let patch =
        create_two_way_merge_patch(&bytes(&case.original), &bytes(&case.modified), schema, &[])
            .map_err(|e| format!("create: {e}"))?;
    let want = or_empty(&case.two_way);
    if sorted(&patch) != sorted(&want) {
        return Err(format!("patch {patch} != {want}"));
    }
    let applied = apply(&or_empty(&case.original), &patch, schema);
    let expected = if case.two_way_result.is_some() {
        &case.two_way_result
    } else {
        &case.modified
    };
    match (&case.expected_error, applied) {
        (Some(_), Err(_)) => Ok(()),
        (None, Ok(got)) if sorted(&got) == sorted(&or_empty(expected)) => Ok(()),
        (_, got) => Err(format!("applied: {got:?}")),
    }
}

/// `testThreeWayPatch`.
fn three_way(case: &Case, schema: &PatchSchema) -> Result<(), String> {
    let create = |overwrite| {
        create_three_way_merge_patch(
            &bytes(&case.original),
            &bytes(&case.modified),
            &bytes(&case.current),
            schema,
            overwrite,
            &[],
        )
    };
    let conflict = case.description.contains("conflict");
    let patch = match create(false) {
        Ok(_) if conflict || case.result.is_none() => {
            return Err("expected a conflict".into());
        }
        Ok(patch) => patch,
        Err(CreatePatchError::Conflict { .. }) if conflict => {
            if case.result.is_none() {
                return Ok(());
            }
            create(true).map_err(|e| format!("overwrite: {e}"))?
        }
        Err(e) => return Err(format!("create: {e}")),
    };
    let want = or_empty(&case.three_way);
    if sorted(&patch) != sorted(&want) {
        return Err(format!("patch {patch} != {want}"));
    }
    let applied = apply(&or_empty(&case.current), &patch, schema);
    match (&case.expected_error, applied) {
        (Some(_), Err(_)) => Ok(()),
        (None, Ok(got)) if sorted(&got) == sorted(&or_empty(&case.result)) => Ok(()),
        (_, got) => Err(format!("applied: {got:?}")),
    }
}

#[test]
fn strategic_merge_patch_cases() {
    let cases: Cases =
        serde_yaml::from_str(include_str!("../testdata/strategicpatch_cases.yaml")).unwrap();
    let schema = merge_item();
    let mut failures = Vec::new();
    for case in &cases.test_cases {
        for (name, run) in [
            ("two-way", two_way as fn(&Case, &PatchSchema) -> _),
            ("three-way", three_way),
        ] {
            if let Err(e) = run(case, &schema) {
                failures.push(format!("{} ({name}): {e}", case.description));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// `testThreeWayPatch` of jsonmergepatch: the patch and its application.
#[test]
fn json_merge_patch_cases() {
    let cases: Cases =
        serde_yaml::from_str(include_str!("../testdata/jsonmergepatch_cases.yaml")).unwrap();
    let mut failures = Vec::new();
    for case in &cases.test_cases {
        let patch = create_three_way_json_merge_patch(
            &bytes(&case.original),
            &bytes(&case.modified),
            &bytes(&case.current),
            &[],
        );
        let patch = match patch {
            Ok(patch) => patch,
            Err(e) => {
                failures.push(format!("{}: {e}", case.description));
                continue;
            }
        };
        let result = apply_merge_patch(&or_empty(&case.current), &patch).unwrap();
        if patch != or_empty(&case.three_way) || result != or_empty(&case.result) {
            failures.push(format!(
                "{}: patch {patch} result {result}",
                case.description
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn preconditions_reject_a_changed_key() {
    let fns = [
        require_key_unchanged("kind"),
        require_metadata_key_unchanged("name"),
    ];
    let create = |modified: Value| {
        create_three_way_merge_patch(
            b"",
            &serde_json::to_vec(&modified).unwrap(),
            br#"{"name":"a"}"#,
            &merge_item(),
            true,
            &fns,
        )
    };
    assert!(create(json!({"name": "a", "value": "b"})).is_ok());
    assert!(matches!(
        create(json!({"name": "a", "kind": "x"})),
        Err(CreatePatchError::PreconditionFailed(_))
    ));
    // Not `PreconditionFailed`: `meetPreconditions` returns a plain error
    // (`jsonmergepatch/patch.go:152-160`, `:79-82`).
    assert!(matches!(
        create_three_way_json_merge_patch(b"", br#"{"metadata":{"name":"b"}}"#, b"", &fns),
        Err(CreatePatchError::Other(msg)) if msg.starts_with("precondition failed for: map[")
    ));
}

#[test]
fn preconditions_apply_to_a_two_way_patch() {
    let fns = [require_key_unchanged("kind")];
    let create = |modified: &[u8]| {
        create_two_way_merge_patch(br#"{"name":"a"}"#, modified, &merge_item(), &fns)
    };
    assert!(create(br#"{"name":"a","value":"b"}"#).is_ok());
    assert!(matches!(
        create(br#"{"name":"a","kind":"x"}"#),
        Err(CreatePatchError::PreconditionFailed(msg))
            if msg.starts_with("map[")
    ));
}

#[test]
fn a_document_that_is_not_an_object_is_rejected() {
    assert!(matches!(
        create_two_way_merge_patch(b"<THIS IS NOT JSON>", b"{}", &merge_item(), &[]),
        Err(CreatePatchError::BadJsonDocument)
    ));
}
