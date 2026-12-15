//! DynamicResources PreFilter: DeviceTaintRule patching of ResourceSlices
//! (`DRADeviceTaintRules` gate), mirroring the tracker's
//! `ListPatchedResourceSlices` (`tracker.go` applyPatches + scheduler.go tracker setup).
//!
//! The patching logic itself is unit-tested in `src/device_taint_rules.rs`;
//! this file exercises the wiring: the gate is consulted, the rules are
//! fetched through the handle, and failures propagate as PreFilter errors.
use async_trait::async_trait;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_common::resources::devicetaintrule::DeviceTaintRule;
use kubernetes_rs_common::resources::{Pod, ResourceClaim, ResourceSlice};
use kubernetes_rs_scheduler::fwk::{CycleState, Handle, NoHandle, PreFilterPlugin};
use kubernetes_rs_scheduler::in_tree::{dynamic_resources_state_slices, DynamicResources};
use serde_json::json;

#[derive(Default)]
struct Dra {
    claims: Vec<ResourceClaim>,
    slices: Vec<ResourceSlice>,
    rules: Vec<DeviceTaintRule>,
    rules_error: Option<String>,
    /// When true, the mock panics if this method is called at all.
    rules_called: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Handle for Dra {
    async fn resource_claim(&self, _ns: &str, name: &str) -> Result<ResourceClaim, String> {
        self.claims
            .iter()
            .find(|c| c.metadata.name == name)
            .cloned()
            .ok_or_else(|| format!("resourceclaim {name:?} not found"))
    }
    async fn resource_slices(&self) -> Result<Vec<ResourceSlice>, String> {
        Ok(self.slices.clone())
    }
    async fn device_taint_rules(&self) -> Result<Vec<DeviceTaintRule>, String> {
        self.rules_called
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(e) = &self.rules_error {
            return Err(e.clone());
        }
        Ok(self.rules.clone())
    }
}

fn pod(claim: &str) -> Pod {
    let claims = json!([{"name": "r", "resourceClaimName": claim}]);
    serde_json::from_value(json!({
        "metadata": {"name": "p", "namespace": "default"},
        "spec": {"containers": [{"name": "c"}], "resourceClaims": claims}
    }))
    .unwrap()
}

fn claim(name: &str) -> ResourceClaim {
    serde_json::from_value(json!({
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"devices": {}},
        "status": {"allocation": {
            "devices": {"results": [{"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}]},
            "nodeSelector": {"nodeSelectorTerms": [{"matchExpressions": [
                {"key": "zone", "operator": "In", "values": ["a"]}]}]}
        }}
    }))
    .unwrap()
}

fn slice(node: &str) -> ResourceSlice {
    serde_json::from_value(json!({
        "metadata": {"name": format!("s-{node}")},
        "spec": {"driver": "d", "pool": {"name": "pool", "generation": 1, "resourceSliceCount": 1},
                 "nodeName": node, "devices": [{"name": "dev0"}]}
    }))
    .unwrap()
}

fn rule() -> DeviceTaintRule {
    serde_json::from_value(json!({
        "metadata": {"name": "rule"},
        "spec": {
            "taint": {"key": "example.com/tainted", "effect": "NoExecute"}
        }
    }))
    .unwrap()
}

fn allocated_handles() -> (Dra, std::sync::Arc<std::sync::atomic::AtomicBool>) {
    let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let h = Dra {
        claims: vec![claim("c")],
        slices: vec![slice("n")],
        rules: vec![rule()],
        rules_error: None,
        rules_called: called.clone(),
    };
    (h, called)
}

/// Gate off: the plugin must not consult the rules at all, even if the
/// handle would fail.
#[tokio::test]
#[serial_test::serial]
async fn gate_off_skips_rule_fetch() {
    let _g = with_feature(Feature::DRADeviceTaintRules, false);
    let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let h = Dra {
        claims: vec![claim("c")],
        slices: vec![slice("n")],
        rules_error: Some("boom if fetched".to_string()),
        rules_called: called.clone(),
        ..Default::default()
    };
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut CycleState::new(), &pod("c"), &[], &[], &h)
        .await;
    assert!(s.is_success(), "{s:?}");
    assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
}

/// Gate on: rules are fetched through the handle; the patched slices are
/// what the filter's device check sees (the filter has no taint logic yet,
/// so this is a smoke assertion that the path succeeds).
#[tokio::test]
#[serial_test::serial]
async fn gate_on_fetches_rules_and_succeeds() {
    let _g = with_feature(Feature::DRADeviceTaintRules, true);
    let (h, called) = allocated_handles();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut CycleState::new(), &pod("c"), &[], &[], &h)
        .await;
    assert!(s.is_success(), "{s:?}");
    assert!(called.load(std::sync::atomic::Ordering::SeqCst));
}

/// Gate on: a rules-fetch failure propagates out of PreFilter.
#[tokio::test]
#[serial_test::serial]
async fn gate_on_propagates_rule_fetch_error() {
    let _g = with_feature(Feature::DRADeviceTaintRules, true);
    let h = Dra {
        claims: vec![claim("c")],
        slices: vec![slice("n")],
        rules_error: Some("rules backend down".to_string()),
        ..Default::default()
    };
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut CycleState::new(), &pod("c"), &[], &[], &h)
        .await;
    assert!(!s.is_success());
}

/// Claims that need no slices (allocated without device results, nothing to
/// allocate) must not fetch rules; an unallocated claim does need the slices
/// for the allocator (dynamicresources.go PreFilter, `numClaimsToAllocate`).
#[tokio::test]
#[serial_test::serial]
async fn no_allocated_claim_skips_rule_fetch() {
    let _g = with_feature(Feature::DRADeviceTaintRules, true);
    let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let h = Dra {
        claims: vec![serde_json::from_value(json!({
            "metadata": {"name": "c", "namespace": "default"},
            "spec": {"devices": {}},
            "status": {"allocation": {"devices": {"results": []}}}
        }))
        .unwrap()],
        rules_error: Some("boom if fetched".to_string()),
        rules_called: called.clone(),
        ..Default::default()
    };
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut CycleState::new(), &pod("c"), &[], &[], &h)
        .await;
    assert!(s.is_success(), "{s:?}");
    assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
}

/// Even with no pods and no claims, the gate is a no-op.
#[tokio::test]
async fn no_claims_is_skip() {
    let (r, s) = DynamicResources::default()
        .pre_filter(
            &mut CycleState::new(),
            &serde_json::from_value::<Pod>(json!({
                "metadata": {"name": "p", "namespace": "default"},
                "spec": {"containers": [{"name": "c"}]}
            }))
            .unwrap(),
            &[],
            &[],
            &NoHandle,
        )
        .await;
    assert!(r.is_none() && s.is_skip());
}

/// The `Dra` default handle is only used through `pre_filter`; keep the
/// unused-variable and trait-method checkers quiet by referencing it.
#[allow(dead_code)]
fn _handle_defaults(h: &NoHandle) -> &NoHandle {
    h
}

fn taints_of(s: &ResourceSlice, dev: usize) -> Vec<(String, String)> {
    let v = serde_json::to_value(s).unwrap();
    v["spec"]["devices"][dev]["taints"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|t| {
            (
                t["key"].as_str().unwrap().to_string(),
                t["effect"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

fn rule_named(name: &str, key: &str, device: Option<&str>) -> DeviceTaintRule {
    let mut spec = json!({"taint": {"key": key, "effect": "NoSchedule"}});
    if let Some(d) = device {
        spec["deviceSelector"] = json!({"device": d});
    }
    serde_json::from_value(json!({"metadata": {"name": name}, "spec": spec})).unwrap()
}

/// Gate on: the state PreFilter stores holds the patched slices: matching
/// device tainted, non-matching untouched, existing taints preserved, rules
/// applied in list order (tracker.go applyPatches appends).
#[tokio::test]
#[serial_test::serial]
async fn gate_on_state_holds_patched_slices() {
    let _g = with_feature(Feature::DRADeviceTaintRules, true);
    let mut sl = slice("n");
    let mut v = serde_json::to_value(&sl).unwrap();
    v["spec"]["devices"] = json!([
        {"name": "dev0", "taints": [{"key": "pre", "effect": "NoSchedule"}]},
        {"name": "dev1"}
    ]);
    sl = serde_json::from_value(v).unwrap();
    let h = Dra {
        claims: vec![claim("c")],
        slices: vec![sl],
        rules: vec![
            rule_named("r1", "first", Some("dev0")),
            rule_named("r2", "second", Some("dev0")),
        ],
        ..Default::default()
    };
    let mut st = CycleState::new();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut st, &pod("c"), &[], &[], &h)
        .await;
    assert!(s.is_success(), "{s:?}");
    let got = dynamic_resources_state_slices(&st).expect("state written");
    assert_eq!(
        taints_of(&got[0], 0),
        vec![
            ("pre".into(), "NoSchedule".into()),
            ("first".into(), "NoSchedule".into()),
            ("second".into(), "NoSchedule".into())
        ]
    );
    assert!(taints_of(&got[0], 1).is_empty());
}

/// Gate off: the stored slices are the originals.
#[tokio::test]
#[serial_test::serial]
async fn gate_off_state_holds_original_slices() {
    let _g = with_feature(Feature::DRADeviceTaintRules, false);
    let (h, _) = allocated_handles();
    let mut st = CycleState::new();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut st, &pod("c"), &[], &[], &h)
        .await;
    assert!(s.is_success(), "{s:?}");
    let got = dynamic_resources_state_slices(&st).expect("state written");
    assert!(taints_of(&got[0], 0).is_empty());
}
