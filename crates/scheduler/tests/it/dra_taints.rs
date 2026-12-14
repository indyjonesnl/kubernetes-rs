//! Tests for `kubernetes_rs_scheduler::dra_taints` (the lib has `test = false`).

use kubernetes_rs_common::resources::dra::{
    Device, DeviceTaint, DeviceTaintEffect, DeviceToleration,
};
use kubernetes_rs_scheduler::dra_taints::{all_taints_tolerated, taint_tolerated, tolerates_taint};
use serde_json::json;

fn tol(v: serde_json::Value) -> DeviceToleration {
    serde_json::from_value(v).unwrap()
}

fn device(taints: serde_json::Value) -> Device {
    serde_json::from_value(json!({"name": "d", "taints": taints})).unwrap()
}

#[test]
fn untainted_device_is_always_allowed() {
    assert!(all_taints_tolerated(&device(json!([])), &[]));
}

#[test]
fn every_taint_needs_a_toleration() {
    let d = device(json!([
        {"key": "a", "value": "1", "effect": "NoSchedule"},
        {"key": "b", "effect": "NoExecute"}
    ]));
    let only_a = [tol(json!({"key": "a", "operator": "Equal", "value": "1"}))];
    assert!(!all_taints_tolerated(&d, &only_a));
    let both = [
        tol(json!({"key": "a", "operator": "Equal", "value": "1"})),
        tol(json!({"key": "b", "operator": "Exists"})),
    ];
    assert!(all_taints_tolerated(&d, &both));
    // No tolerations at all: a tainted device is rejected.
    assert!(!all_taints_tolerated(&d, &[]));
}

#[test]
fn matching_rules() {
    let taint: DeviceTaint =
        serde_json::from_value(json!({"key": "k", "value": "v", "effect": "NoSchedule"})).unwrap();
    // Empty operator means Equal.
    assert!(tolerates_taint(
        &tol(json!({"key": "k", "value": "v"})),
        &taint
    ));
    assert!(!tolerates_taint(
        &tol(json!({"key": "k", "value": "x"})),
        &taint
    ));
    // Empty key + Exists matches everything.
    assert!(tolerates_taint(&tol(json!({"operator": "Exists"})), &taint));
    // Effect must match when set.
    assert!(!tolerates_taint(
        &tol(json!({"operator": "Exists", "effect": "NoExecute"})),
        &taint
    ));
    assert!(tolerates_taint(
        &tol(json!({"operator": "Exists", "effect": "NoSchedule"})),
        &taint
    ));
    // Different key never matches.
    assert!(!tolerates_taint(
        &tol(json!({"key": "z", "operator": "Exists"})),
        &taint
    ));
}

/// The Go fields are plain strings: an explicit "" effect is the wildcard
/// (`toleration.Effect != ""`, devicetoleration.go:44) and an explicit ""
/// operator is `Equal` (`case "", ...`, :52).
#[test]
fn explicit_empty_strings_behave_like_absent_ones() {
    let taint: DeviceTaint =
        serde_json::from_value(json!({"key": "k", "effect": "NoSchedule"})).unwrap();
    let wild = tol(json!({"key": "k", "operator": "Exists", "effect": ""}));
    assert_eq!(wild.effect, Some(DeviceTaintEffect::Unknown(String::new())));
    assert!(tolerates_taint(&wild, &taint));
    let equal = tol(json!({"key": "k", "operator": "", "effect": ""}));
    assert!(tolerates_taint(&equal, &taint));
    // A real effect still has to match.
    let other = tol(json!({"key": "k", "operator": "Exists", "effect": "NoExecute"}));
    assert!(!tolerates_taint(&other, &taint));
}

/// devicetoleration.go:52-61: an operator that is not ""/Equal/Exists
/// tolerates nothing.
#[test]
fn unknown_operator_tolerates_nothing() {
    let taint: DeviceTaint =
        serde_json::from_value(json!({"key": "k", "effect": "NoSchedule"})).unwrap();
    let t = tol(json!({"key": "k", "operator": "Bogus"}));
    assert!(!tolerates_taint(&t, &taint));
    assert!(!taint_tolerated(&taint, &[t]));
}
