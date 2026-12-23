//! Cases from `pkg/controller/deployment/util/deployment_util_test.go`:
//! `TestResolveFenceposts`, `TestGetReplicaSetFraction`, `TestSetCondition`,
//! `TestRemoveCondition`, `TestGetCondition`.

#![allow(clippy::type_complexity)]
use kubernetes_rs_common::resources::deployment::{DeploymentCondition, DeploymentStatus};
use kubernetes_rs_common::resources::policy::IntOrString;
use kubernetes_rs_common::resources::{Deployment, ReplicaSet};
use kubernetes_rs_controller_apps::deployment_util::*;

fn s(v: &str) -> IntOrString {
    IntOrString::String(v.to_string())
}

#[test]
fn resolve_fenceposts_table() {
    // (maxSurge, maxUnavailable, desired, surge, unavailable, error)
    let cases: Vec<(Option<&str>, Option<&str>, i32, i32, i32, bool)> = vec![
        (Some("0%"), Some("0%"), 0, 0, 1, false),
        (Some("39%"), Some("39%"), 10, 4, 3, false),
        (Some("oops"), Some("39%"), 10, 0, 0, true),
        (Some("55%"), Some("urg"), 10, 0, 0, true),
        (None, Some("39%"), 10, 0, 3, false),
        (Some("39%"), None, 10, 4, 0, false),
        (None, None, 10, 0, 1, false),
    ];
    for (i, (surge, unavail, desired, es, eu, err)) in cases.into_iter().enumerate() {
        let (surge, unavail) = (surge.map(s), unavail.map(s));
        let got = resolve_fenceposts(surge.as_ref(), unavail.as_ref(), desired);
        match got {
            Ok(v) => {
                assert!(!err, "#{i}: expected error");
                assert_eq!(v, (es, eu), "#{i}");
            }
            Err(_) => assert!(err, "#{i}: unexpected error"),
        }
    }
}

#[test]
fn integer_fenceposts_are_not_scaled() {
    let r = resolve_fenceposts(Some(&IntOrString::Int(2)), Some(&IntOrString::Int(1)), 100);
    assert_eq!(r.unwrap(), (2, 1));
}

#[test]
fn replica_set_fraction_table() {
    // (name, d_replicas, d_status_replicas, d_max_surge, rs_replicas, max annotation, want)
    let cases: &[(&str, i32, i32, i32, i32, Option<i32>, i32)] = &[
        (
            "empty deployment always scales to 0",
            0,
            0,
            0,
            10,
            None,
            -10,
        ),
        ("annotation missing", 10, 0, 0, 5, None, 0),
        ("annotation 0", 10, 0, 0, 5, Some(0), 0),
        ("1/5 up, annotation missing", 120, 100, 0, 50, None, 10),
        ("1/5 up, annotation 0", 120, 100, 0, 50, Some(0), 10),
        ("1/5 up", 120, 0, 0, 50, Some(100), 10),
        ("1/5 up with maxSurge", 120, 0, 10, 50, Some(110), 9),
        ("1/6 down", 10, 0, 0, 6, Some(12), -1),
        ("1/6 down with maxSurge", 100, 0, 10, 50, Some(130), -8),
    ];
    for (name, dr, ds, surge, rs, ann, want) in cases {
        assert_eq!(
            get_replica_set_fraction(*rs, *ann, *dr, *surge, *ds),
            *want,
            "{name}"
        );
    }
}

#[test]
fn proportion_is_bounded_by_the_replicas_still_to_add() {
    // GetReplicaSetProportion: zero-sized sets never scale; nothing left to add.
    assert_eq!(get_replica_set_proportion(0, || 5, 10, 0), 0);
    assert_eq!(get_replica_set_proportion(5, || 5, 0, 0), 0);
    assert_eq!(get_replica_set_proportion(5, || 5, 10, 10), 0);
    // Up: min(fraction, allowed).
    assert_eq!(get_replica_set_proportion(5, || 8, 10, 7), 3);
    assert_eq!(get_replica_set_proportion(5, || 2, 10, 7), 2);
    // Down: max(fraction, allowed).
    assert_eq!(get_replica_set_proportion(5, || -8, -10, -7), -3);
    assert_eq!(get_replica_set_proportion(5, || -2, -10, -7), -2);
}

fn cond(t: &str, status: &str, reason: &str) -> DeploymentCondition {
    new_deployment_condition(t, status, reason, "")
}

#[test]
fn set_condition_cases() {
    // first time
    let mut st = DeploymentStatus::default();
    set_deployment_condition(&mut st, cond("Available", "True", "r"));
    assert_eq!(st.conditions.as_ref().unwrap().len(), 1);
    // simple set appends the new condition last
    let mut st = DeploymentStatus::default();
    set_deployment_condition(&mut st, cond("Progressing", "True", "p"));
    set_deployment_condition(&mut st, cond("Available", "True", "a"));
    let types: Vec<_> = st
        .conditions
        .as_ref()
        .unwrap()
        .iter()
        .map(|c| c.condition_type.as_str())
        .collect();
    assert_eq!(types, ["Progressing", "Available"]);
    // overwrite moves the condition to the end
    set_deployment_condition(&mut st, cond("Progressing", "True", "p2"));
    let c = st.conditions.as_ref().unwrap();
    assert_eq!(c.last().unwrap().reason.as_deref(), Some("p2"));
    assert_eq!(c.len(), 2);
}

#[test]
fn set_condition_keeps_transition_time_when_status_unchanged_and_ignores_duplicates() {
    let mut st = DeploymentStatus::default();
    let mut first = cond("Progressing", "True", "p");
    first.last_transition_time = Some(chrono::DateTime::from_timestamp(1000, 0).unwrap());
    set_deployment_condition(&mut st, first.clone());
    // Same status+reason: untouched.
    set_deployment_condition(&mut st, cond("Progressing", "True", "p"));
    assert_eq!(
        st.conditions.as_ref().unwrap()[0].last_transition_time,
        first.last_transition_time
    );
    // Same status, new reason: replaced but lastTransitionTime preserved.
    set_deployment_condition(&mut st, cond("Progressing", "True", "q"));
    let c = &st.conditions.as_ref().unwrap()[0];
    assert_eq!(c.reason.as_deref(), Some("q"));
    assert_eq!(c.last_transition_time, first.last_transition_time);
    // Status flips: transition time moves.
    set_deployment_condition(&mut st, cond("Progressing", "False", "q"));
    assert_ne!(
        st.conditions.as_ref().unwrap()[0].last_transition_time,
        first.last_transition_time
    );
}

#[test]
fn remove_and_get_condition() {
    let mut st = DeploymentStatus::default();
    remove_deployment_condition(&mut st, "Progressing");
    assert!(st.conditions.is_none());
    set_deployment_condition(&mut st, cond("Progressing", "True", "p"));
    assert!(get_deployment_condition(&st, "Progressing").is_some());
    assert!(get_deployment_condition(&st, "Available").is_none());
    remove_deployment_condition(&mut st, "ReplicaFailure");
    assert_eq!(st.conditions.as_ref().unwrap().len(), 1);
    remove_deployment_condition(&mut st, "Progressing");
    assert!(st.conditions.is_none());
}

// intstr.go getIntOrPercentValueSafely: a string must end in exactly one '%',
// and the remainder must satisfy strconv.Atoi (sign allowed, no whitespace).
#[test]
fn percentage_strings_follow_get_int_or_percent_value_safely() {
    let get = |v: &str| get_scaled_value_from_int_or_percent(Some(&s(v)), 10, false);
    assert_eq!(get("50%"), Ok(5));
    assert_eq!(get("+50%"), Ok(5));
    assert_eq!(get("-50%"), Ok(-5));
    for bad in [
        "50",
        "50%%",
        "%50",
        "5%0%",
        "%",
        "",
        " 50%",
        "50 %",
        "50% ",
        "5.5%",
        "0x10%",
        "1e2%",
        "oops",
        "99999999999999999999%",
    ] {
        assert!(get(bad).is_err(), "{bad:?} must be rejected");
    }
    assert_eq!(
        get("50").unwrap_err(),
        "invalid value for IntOrString: invalid type: string is not a percentage"
    );
    // ResolveFenceposts propagates both errors.
    assert!(resolve_fenceposts(Some(&s("50")), None, 10).is_err());
    assert!(resolve_fenceposts(None, Some(&s("50%%")), 10).is_err());
}

// Go int / int32 arithmetic wraps and out-of-range float conversions are
// MinInt on amd64; Rust debug builds must not panic or saturate instead.
#[test]
fn go_integer_wraparound_semantics() {
    // getReplicaSetFraction: deploymentMaxReplicas := Replicas + MaxSurge wraps
    // to MinInt32; scaleBase * deploymentMaxReplicas wraps to 0; 0/1 - 2 = -2.
    assert_eq!(get_replica_set_fraction(2, Some(1), i32::MAX, 1, 0), -2);
    // -*(rs.Spec.Replicas) of MinInt32 wraps to itself.
    assert_eq!(get_replica_set_fraction(i32::MIN, None, 0, 0, 0), i32::MIN);
    assert_eq!(
        get_replica_set_fraction(i32::MAX, Some(1), 2, 0, 0),
        // MaxInt32*2 wraps to -2; -2/1 = -2; minus MaxInt32 wraps.
        (-2i32).wrapping_sub(i32::MAX)
    );
    // allowed := toAdd - added wraps (MaxInt32 - (-1)).
    assert_eq!(get_replica_set_proportion(1, || 5, i32::MAX, -1), i32::MIN);

    // GetScaledValueFromIntOrPercent: 64-bit int(math.Ceil(..)) then int32().
    let get = |v: &str, total, up| get_scaled_value_from_int_or_percent(Some(&s(v)), total, up);
    // 3e11 mod 2^32 as int32.
    assert_eq!(get("300000000000%", 100, true), Ok(-647710720));
    // float64(MaxInt64) is 2^63: out of int64 range -> MinInt64 -> int32 0.
    assert_eq!(get("9223372036854775807%", 100, true), Ok(0));
    // strconv.Atoi range: one past MaxInt64 is an error.
    assert!(get("9223372036854775808%", 100, true).is_err());
    // float64(MinInt64)*100/100 == -2^63 is representable: MinInt64 -> int32 0.
    assert_eq!(get("-9223372036854775808%", 100, false), Ok(0));
}

fn annotated(annotations: serde_json::Value) -> (Deployment, ReplicaSet) {
    let deployment = serde_json::from_value(serde_json::json!({
        "metadata": {"name": "d", "annotations": {
            "deployment.kubernetes.io/revision": "7",
            "kubectl.kubernetes.io/last-applied-configuration": "{}",
            "deployment.kubernetes.io/desired-replicas": "9",
            "kubernetes.io/change-cause": "new"}},
        "spec": {"replicas": 4, "selector": {}, "template": {"spec": {"containers": []}},
                 "strategy": {"type": "RollingUpdate",
                              "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 1}}}
    }))
    .unwrap();
    let rs = serde_json::from_value(serde_json::json!({
        "metadata": {"name": "r", "annotations": annotations},
        "spec": {"replicas": 0, "selector": {}, "template": {"spec": {"containers": []}}}
    }))
    .unwrap();
    (deployment, rs)
}

fn annotation<'a>(rs: &'a ReplicaSet, key: &str) -> Option<&'a str> {
    rs.metadata
        .annotations
        .as_ref()?
        .get(key)
        .map(String::as_str)
}

/// `SetNewReplicaSetAnnotations`: the Deployment's annotations except the skip
/// list, then the revision and, on creation only, the replica counts.
#[test]
fn new_replica_set_annotations_are_copied_from_the_deployment() {
    let (d, mut rs) = annotated(serde_json::json!({"kubernetes.io/change-cause": "old"}));
    assert!(set_new_replica_set_annotations(&d, &mut rs, 2, true));
    assert_eq!(annotation(&rs, "kubernetes.io/change-cause"), Some("new"));
    assert_eq!(
        annotation(&rs, "deployment.kubernetes.io/revision"),
        Some("2")
    );
    for skipped in [
        "kubectl.kubernetes.io/last-applied-configuration",
        "deployment.kubernetes.io/desired-replicas",
        "deployment.kubernetes.io/revision-history",
    ] {
        assert_eq!(annotation(&rs, skipped), None, "{skipped}");
    }
    // Nothing left to change.
    assert!(!set_new_replica_set_annotations(&d, &mut rs, 2, true));

    let (d, mut rs) = annotated(serde_json::json!({}));
    assert!(set_new_replica_set_annotations(&d, &mut rs, 1, false));
    assert_eq!(
        annotation(&rs, "deployment.kubernetes.io/desired-replicas"),
        Some("4")
    );
    assert_eq!(
        annotation(&rs, "deployment.kubernetes.io/max-replicas"),
        Some("5")
    );
}

/// A rollback to an old ReplicaSet records the revisions it had, within
/// `maxRevHistoryLengthInChars`.
#[test]
fn a_raised_revision_is_appended_to_the_history() {
    let history = "deployment.kubernetes.io/revision-history";
    let (d, mut rs) = annotated(serde_json::json!({"deployment.kubernetes.io/revision": "1"}));
    set_new_replica_set_annotations(&d, &mut rs, 3, true);
    assert_eq!(annotation(&rs, history), Some("1"));
    set_new_replica_set_annotations(&d, &mut rs, 5, true);
    assert_eq!(annotation(&rs, history), Some("1,3"));
    // A lower revision changes neither.
    set_new_replica_set_annotations(&d, &mut rs, 4, true);
    assert_eq!(
        annotation(&rs, "deployment.kubernetes.io/revision"),
        Some("5")
    );
    assert_eq!(annotation(&rs, history), Some("1,3"));

    // 2000 characters at most: the oldest entries go.
    let long = vec!["9"; 1000].join(",");
    let (d, mut rs) = annotated(serde_json::json!({
        "deployment.kubernetes.io/revision": "10",
        "deployment.kubernetes.io/revision-history": long}));
    set_new_replica_set_annotations(&d, &mut rs, 11, true);
    let got = annotation(&rs, history).unwrap();
    assert!(got.len() <= 2000 && got.ends_with(",9,10"), "{got}");
}
