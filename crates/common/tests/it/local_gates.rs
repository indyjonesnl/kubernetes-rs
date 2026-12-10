//! `LocalGates` is `featureGate.DeepCopy()` + `SetFromMap`
//! (feature_gate.go): per-config gate overrides must not leak into the
//! process-wide gates.

use kubernetes_rs_common::feature_gates::{self, Feature, LocalGates};

fn m(k: &str, v: bool) -> Vec<(String, bool)> {
    vec![(k.to_string(), v)]
}

#[test]
#[serial_test::serial]
fn override_applies_to_copy_only() {
    feature_gates::reset_to_defaults();
    assert!(feature_gates::enabled(Feature::KubeletCrashLoopBackOffMax));
    let mut g = LocalGates::deep_copy();
    g.set_from_map(&m("KubeletCrashLoopBackOffMax", false))
        .unwrap();
    assert!(!g.enabled(Feature::KubeletCrashLoopBackOffMax));
    assert!(feature_gates::enabled(Feature::KubeletCrashLoopBackOffMax));
    assert_eq!(feature_gates::gate_enabled("NodeLogQuery"), Some(false));
    let mut h = LocalGates::deep_copy();
    h.set_from_map(&m("NodeLogQuery", true)).unwrap();
    assert!(h.enabled_by_name("NodeLogQuery"));
    assert_eq!(feature_gates::gate_enabled("NodeLogQuery"), Some(false));
}

#[test]
#[serial_test::serial]
fn copy_sees_process_overrides() {
    feature_gates::reset_to_defaults();
    let _guard = feature_gates::with_feature(Feature::KubeletCrashLoopBackOffMax, false);
    let g = LocalGates::deep_copy();
    assert!(!g.enabled(Feature::KubeletCrashLoopBackOffMax));
    let mut g = g;
    g.set_from_map(&m("KubeletCrashLoopBackOffMax", true))
        .unwrap();
    assert!(g.enabled(Feature::KubeletCrashLoopBackOffMax));
}

#[test]
#[serial_test::serial]
fn unknown_and_locked_gates_are_rejected() {
    feature_gates::reset_to_defaults();
    let mut g = LocalGates::deep_copy();
    assert_eq!(
        g.set_from_map(&m("NoSuchGate", true)).unwrap_err(),
        "unrecognized feature gate: NoSuchGate"
    );
    let mut g = LocalGates::deep_copy();
    assert_eq!(
        g.set_from_map(&m("AnyVolumeDataSource", false))
            .unwrap_err(),
        "cannot set feature gate AnyVolumeDataSource to false, feature is locked to true"
    );
}

/// `CoordinatedLeaderElection` (apiserver kube_features.go:379-382): Beta since
/// 1.33 but default off; typed gate agrees with the named upstream table entry.
#[test]
#[serial_test::serial]
fn coordinated_leader_election_gate_is_beta_off() {
    feature_gates::reset_to_defaults();
    assert!(!feature_gates::enabled(Feature::CoordinatedLeaderElection));
    assert_eq!(
        feature_gates::gate_enabled("CoordinatedLeaderElection"),
        Some(false)
    );
    assert_eq!(
        feature_gates::feature_by_name("CoordinatedLeaderElection"),
        Some(Feature::CoordinatedLeaderElection)
    );
    let _guard = feature_gates::with_feature(Feature::CoordinatedLeaderElection, true);
    assert!(feature_gates::enabled(Feature::CoordinatedLeaderElection));
}
