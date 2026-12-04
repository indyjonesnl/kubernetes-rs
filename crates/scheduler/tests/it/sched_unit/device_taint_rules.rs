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
use kubernetes_rs_scheduler::in_tree::DynamicResources;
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

/// Claims that need no slices (allocated without devices) must not fetch
/// rules.
#[tokio::test]
#[serial_test::serial]
async fn no_allocated_claim_skips_rule_fetch() {
    let _g = with_feature(Feature::DRADeviceTaintRules, true);
    let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let h = Dra {
        claims: vec![serde_json::from_value(json!({
            "metadata": {"name": "c", "namespace": "default"},
            "spec": {"devices": {}},
            "status": {"allocation": {"devices": {}}}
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
#[serial_test::serial]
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

/// The patched slices feed the allocator: a device tainted by a rule is not
/// allocated unless the request tolerates the taint
/// (`allocator_stable.go:1047-1049`).
struct Alloc {
    rules: Vec<DeviceTaintRule>,
}

#[async_trait]
impl Handle for Alloc {
    async fn resource_claim(&self, _ns: &str, _name: &str) -> Result<ResourceClaim, String> {
        Ok(serde_json::from_value(json!({
            "metadata": {"name": "c", "namespace": "default", "uid": "uc"},
            "spec": {"devices": {"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]}}
        }))
        .unwrap())
    }
    async fn resource_slices(&self) -> Result<Vec<ResourceSlice>, String> {
        Ok(vec![slice("n")])
    }
    async fn resource_claims(&self) -> Result<Vec<ResourceClaim>, String> {
        Ok(Vec::new())
    }
    async fn device_class(
        &self,
        _name: &str,
    ) -> Result<Option<kubernetes_rs_common::resources::dra::DeviceClass>, String> {
        Ok(Some(
            serde_json::from_value(json!({"metadata": {"name": "gpu"}, "spec": {}})).unwrap(),
        ))
    }
    async fn device_taint_rules(&self) -> Result<Vec<DeviceTaintRule>, String> {
        Ok(self.rules.clone())
    }
}

async fn allocate_on_n(rules: Vec<DeviceTaintRule>) -> kubernetes_rs_scheduler::fwk::Code {
    use kubernetes_rs_scheduler::fwk::{FilterPlugin, NodeInfo};
    let h = Alloc { rules };
    let p = pod("c");
    let mut state = CycleState::new();
    let dr = DynamicResources::default();
    let (_, s) = dr.pre_filter(&mut state, &p, &[], &[], &h).await;
    assert!(s.is_success(), "{s:?}");
    let node: kubernetes_rs_common::resources::Node =
        serde_json::from_value(json!({"metadata": {"name": "n"}})).unwrap();
    let pods: Vec<Pod> = vec![];
    dr.filter(&state, &p, &NodeInfo::new(&node, &pods))
        .await
        .code()
}

#[tokio::test]
#[serial_test::serial]
async fn a_rule_taint_keeps_the_allocator_off_the_device() {
    use kubernetes_rs_scheduler::fwk::Code;
    let _g = with_feature(Feature::DRADeviceTaintRules, true);
    let _t = with_feature(Feature::DRADeviceTaints, true);
    assert_eq!(allocate_on_n(vec![]).await, Code::Success);
    assert_eq!(allocate_on_n(vec![rule()]).await, Code::Unschedulable);
}

#[tokio::test]
#[serial_test::serial]
async fn without_the_gate_rules_do_not_reach_the_allocator() {
    use kubernetes_rs_scheduler::fwk::Code;
    let _g = with_feature(Feature::DRADeviceTaintRules, false);
    let _t = with_feature(Feature::DRADeviceTaints, true);
    assert_eq!(allocate_on_n(vec![rule()]).await, Code::Success);
}
