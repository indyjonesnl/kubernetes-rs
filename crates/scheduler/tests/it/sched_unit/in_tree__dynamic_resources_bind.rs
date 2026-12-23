//! DynamicResources Reserve/PreBind/PreBindPreFlight/Unreserve through the
//! plugin object (`dynamicresources.go:919-1066`, `:1068-1144`, `bindClaim`
//! `:1146-1244`), for already allocated claims.
use async_trait::async_trait;
use kubernetes_rs_common::resources::{Pod, ResourceClaim};
use kubernetes_rs_scheduler::fwk::{
    ClaimWriteError, Code, CycleState, Handle, NoHandle, PreBindPlugin, PreFilterPlugin,
    ReservePlugin,
};
use kubernetes_rs_scheduler::in_tree::DynamicResources;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::Mutex;

/// A claim store whose writes can be scripted to fail.
struct Claims {
    claim: Mutex<ResourceClaim>,
    /// Results of the next writes; a write without one succeeds.
    script: Mutex<VecDeque<ClaimWriteError>>,
    writes: Mutex<usize>,
    assumed: Mutex<Vec<ResourceClaim>>,
}

impl Claims {
    fn new(claim: ResourceClaim) -> Self {
        Self {
            claim: Mutex::new(claim),
            script: Default::default(),
            writes: Mutex::new(0),
            assumed: Default::default(),
        }
    }
    fn failing(self, errs: Vec<ClaimWriteError>) -> Self {
        *self.script.lock().unwrap() = errs.into();
        self
    }
    fn writes(&self) -> usize {
        *self.writes.lock().unwrap()
    }
    fn reserved_for(&self) -> Vec<String> {
        self.claim
            .lock()
            .unwrap()
            .status
            .as_ref()
            .map(|s| s.reserved_for.iter().map(|r| r.uid.clone()).collect())
            .unwrap_or_default()
    }
}

#[async_trait]
impl Handle for Claims {
    fn assume_claim_after_api_call(&self, claim: &ResourceClaim) {
        self.assumed.lock().unwrap().push(claim.clone());
    }
    async fn resource_claim(&self, _ns: &str, _name: &str) -> Result<ResourceClaim, String> {
        Ok(self.claim.lock().unwrap().clone())
    }
    async fn resource_slices(
        &self,
    ) -> Result<Vec<kubernetes_rs_common::resources::ResourceSlice>, String> {
        Ok(Vec::new())
    }
    async fn resource_claims(&self) -> Result<Vec<ResourceClaim>, String> {
        Ok(vec![self.claim.lock().unwrap().clone()])
    }
    async fn update_resource_claim_status(
        &self,
        claim: &ResourceClaim,
    ) -> Result<ResourceClaim, ClaimWriteError> {
        *self.writes.lock().unwrap() += 1;
        if let Some(e) = self.script.lock().unwrap().pop_front() {
            return Err(e);
        }
        *self.claim.lock().unwrap() = claim.clone();
        Ok(claim.clone())
    }
}

fn pod(uid: &str) -> Pod {
    serde_json::from_value(json!({
        "metadata": {"name": uid, "namespace": "default", "uid": uid},
        "spec": {"containers": [{"name": "c"}],
                 "resourceClaims": [{"name": "r", "resourceClaimName": "c"}]}
    }))
    .unwrap()
}

fn allocated(reserved: &[&str]) -> ResourceClaim {
    let reserved: Vec<Value> = reserved
        .iter()
        .map(|u| json!({"resource": "pods", "name": u, "uid": u}))
        .collect();
    serde_json::from_value(json!({
        "metadata": {"name": "c", "namespace": "default"},
        "spec": {"devices": {}},
        "status": {"allocation": {"devices": {}}, "reservedFor": reserved}
    }))
    .unwrap()
}

/// PreFilter has resolved the pod's claims.
async fn state(h: &Claims, p: &Pod) -> CycleState {
    let mut state = CycleState::new();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut state, p, &[], &[], h)
        .await;
    assert!(s.is_success(), "{s:?}");
    state
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_records_the_pod_in_reserved_for() {
    let h = Claims::new(allocated(&["other"]));
    let p = pod("p1");
    let st = state(&h, &p).await;
    assert!(DynamicResources::default()
        .reserve(&st, &p, "n1", &h)
        .await
        .is_success());
    assert!(DynamicResources::default()
        .pre_bind_pre_flight(&st, &p, "n1")
        .is_success());
    let s = DynamicResources::default()
        .pre_bind(&st, &p, "n1", &h)
        .await;
    assert!(s.is_success(), "{s:?}");
    assert_eq!(h.reserved_for(), ["other", "p1"]);
    assert_eq!(h.writes(), 1);
    // The claim the apiserver returned is assumed
    // (dynamicresources.go:1157-1173).
    assert_eq!(h.assumed.lock().unwrap().len(), 1);
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_skips_a_claim_already_reserved_for_the_pod() {
    let h = Claims::new(allocated(&["p1"]));
    let p = pod("p1");
    let st = state(&h, &p).await;
    assert!(DynamicResources::default()
        .pre_bind(&st, &p, "n1", &h)
        .await
        .is_success());
    assert_eq!(h.writes(), 0);
    assert_eq!(h.reserved_for(), ["p1"]);
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_retries_a_conflict_with_the_latest_claim() {
    let h = Claims::new(allocated(&[])).failing(vec![ClaimWriteError::Conflict("rv".to_string())]);
    let p = pod("p1");
    let st = state(&h, &p).await;
    // Someone else reserved the claim while the first write was in flight;
    // the retry builds on the latest claim.
    *h.claim.lock().unwrap() = allocated(&["racer"]);
    assert!(DynamicResources::default()
        .pre_bind(&st, &p, "n1", &h)
        .await
        .is_success());
    assert_eq!(h.writes(), 2);
    assert_eq!(h.reserved_for(), ["racer", "p1"]);
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_errors_are_wrapped_and_a_deleted_claim_is_refused() {
    let h = Claims::new(allocated(&[])).failing(vec![ClaimWriteError::Other("boom".to_string())]);
    let p = pod("p1");
    let st = state(&h, &p).await;
    let s = DynamicResources::default()
        .pre_bind(&st, &p, "n1", &h)
        .await;
    assert_eq!(s.code(), Code::Error);
    assert_eq!(s.message(), "add reservation to claim default/c: boom");

    let h = Claims::new(allocated(&[])).failing(vec![ClaimWriteError::Conflict("rv".to_string())]);
    let st = state(&h, &p).await;
    h.claim.lock().unwrap().metadata.deletion_timestamp = Some(chrono::Utc::now());
    let s = DynamicResources::default()
        .pre_bind(&st, &p, "n1", &h)
        .await;
    assert_eq!(s.message(), "claim default/c got deleted in the meantime");
}

#[tokio::test]
#[serial_test::serial]
async fn pre_flight_skips_without_claims() {
    let p = pod("p1");
    // No PreFilter state: the pod has no claims, PreFilter skipped.
    assert!(DynamicResources::default()
        .pre_bind_pre_flight(&CycleState::new(), &p, "n1")
        .is_skip());
    // PreBind and Unreserve are no-ops without state.
    assert!(DynamicResources::default()
        .pre_bind(&CycleState::new(), &p, "n1", &NoHandle)
        .await
        .is_success());
    DynamicResources::default()
        .unreserve(&CycleState::new(), &p, "n1", &NoHandle)
        .await;
}

#[tokio::test]
#[serial_test::serial]
async fn unreserve_removes_only_this_pod_after_a_failed_binding_cycle() {
    let h = Claims::new(allocated(&["other"]));
    let p = pod("p1");
    let st = state(&h, &p).await;
    assert!(DynamicResources::default()
        .pre_bind(&st, &p, "n1", &h)
        .await
        .is_success());
    assert_eq!(h.reserved_for(), ["other", "p1"]);
    DynamicResources::default()
        .unreserve(&st, &p, "n1", &h)
        .await;
    assert_eq!(h.reserved_for(), ["other"]);
    // Idempotent (the entry is already gone): the result does not change.
    DynamicResources::default()
        .unreserve(&st, &p, "n1", &h)
        .await;
    assert_eq!(h.reserved_for(), ["other"]);
}

#[tokio::test]
#[serial_test::serial]
async fn unreserve_leaves_a_claim_that_never_listed_the_pod() {
    let h = Claims::new(allocated(&["other"]));
    let p = pod("p1");
    let st = state(&h, &p).await;
    DynamicResources::default()
        .unreserve(&st, &p, "n1", &h)
        .await;
    assert_eq!(h.writes(), 0);
    assert_eq!(h.reserved_for(), ["other"]);
}

#[tokio::test]
#[serial_test::serial]
async fn unreserve_retries_a_conflict() {
    let h = Claims::new(allocated(&["p1", "other"]));
    let p = pod("p1");
    let st = state(&h, &p).await;
    *h.script.lock().unwrap() = vec![ClaimWriteError::Conflict("rv".to_string())].into();
    DynamicResources::default()
        .unreserve(&st, &p, "n1", &h)
        .await;
    assert_eq!(h.reserved_for(), ["other"]);
    assert_eq!(h.writes(), 2);
}

// ---- device binding conditions (DRADeviceBindingConditions) ----

use kubernetes_rs_common::feature_gates::{with_feature, Feature};

/// An allocated claim whose device lists binding conditions; `device_status`
/// is `status.devices[0].conditions` (`[(type, status)]`) when given.
fn with_binding(reserved: &[&str], device_status: Option<&[(&str, &str)]>) -> ResourceClaim {
    let mut c = serde_json::to_value(allocated(reserved)).unwrap();
    c["status"]["allocation"]["devices"]["results"] = json!([{
        "request": "r", "driver": "d", "pool": "p", "device": "dev",
        "bindingConditions": ["ready"], "bindingFailureConditions": ["failed"]
    }]);
    if let Some(conds) = device_status {
        let conds: Vec<Value> = conds
            .iter()
            .map(|(t, s)| json!({"type": t, "status": s, "reason": "R", "message": "M"}))
            .collect();
        c["status"]["devices"] =
            json!([{"driver": "d", "pool": "p", "device": "dev", "conditions": conds}]);
    }
    serde_json::from_value(c).unwrap()
}

fn gates() -> (impl Sized, impl Sized) {
    (
        with_feature(Feature::DRADeviceBindingConditions, true),
        with_feature(Feature::DRAResourceClaimDeviceStatus, true),
    )
}

fn quick(timeout_ms: u64) -> DynamicResources {
    DynamicResources {
        binding_timeout: Some(std::time::Duration::from_millis(timeout_ms)),
        binding_poll: std::time::Duration::from_millis(5),
        ..Default::default()
    }
}

/// bindClaim stamps `AllocationTimestamp` (dynamicresources.go:1245-1247).
#[tokio::test]
#[serial_test::serial]
async fn pre_bind_stamps_the_allocation_timestamp() {
    let _g = gates();
    let h = Claims::new(with_binding(&[], Some(&[("ready", "True")])));
    let p = pod("p1");
    let st = state(&h, &p).await;
    let s = quick(1000).pre_bind(&st, &p, "n1", &h).await;
    assert!(s.is_success(), "{s:?}");
    let c = h.claim.lock().unwrap().clone();
    assert!(c
        .status
        .unwrap()
        .allocation
        .unwrap()
        .allocation_timestamp
        .is_some());
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_without_the_gates_leaves_the_timestamp_and_does_not_wait() {
    let _a = with_feature(Feature::DRADeviceBindingConditions, false);
    let h = Claims::new(with_binding(&[], None));
    let p = pod("p1");
    let st = state(&h, &p).await;
    assert!(quick(10).pre_bind(&st, &p, "n1", &h).await.is_success());
    let c = h.claim.lock().unwrap().clone();
    assert!(c
        .status
        .unwrap()
        .allocation
        .unwrap()
        .allocation_timestamp
        .is_none());
}

/// `isPodReadyForBinding` polls until the driver sets the condition.
#[tokio::test]
#[serial_test::serial]
async fn pre_bind_waits_until_the_binding_condition_is_true() {
    let _g = gates();
    let h = std::sync::Arc::new(Claims::new(with_binding(&[], None)));
    let p = pod("p1");
    let st = state(&h, &p).await;
    let h2 = h.clone();
    let driver = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        let mut c = h2.claim.lock().unwrap();
        let ready = with_binding(&[], Some(&[("ready", "True")]));
        c.status.as_mut().unwrap().devices = ready.status.unwrap().devices;
    });
    let s = quick(5000).pre_bind(&st, &p, "n1", &*h).await;
    driver.await.unwrap();
    assert!(s.is_success(), "{s:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_fails_on_a_binding_failure_condition() {
    let _g = gates();
    let h = Claims::new(with_binding(&[], Some(&[("failed", "True")])));
    let p = pod("p1");
    let st = state(&h, &p).await;
    let s = quick(5000).pre_bind(&st, &p, "n1", &h).await;
    assert_eq!(s.code(), Code::Error);
    assert_eq!(
        s.message(),
        "claim c binding failed: reason=R, message=\"M\""
    );
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_times_out_waiting_for_the_device() {
    let _g = gates();
    let h = Claims::new(with_binding(&[], None));
    let p = pod("p1");
    let st = state(&h, &p).await;
    // The poll interval is longer than the timeout, as upstream's 5s is, so
    // the overall timeout is what ends the wait. With a short interval the
    // claim's own timeout (isClaimTimeout, :1318-1337) can be seen first, a
    // race that exists upstream too.
    let pl = DynamicResources {
        binding_poll: std::time::Duration::from_secs(10),
        ..quick(40)
    };
    let s = pl.pre_bind(&st, &p, "n1", &h).await;
    assert_eq!(s.code(), Code::Error);
    assert_eq!(s.message(), "device binding timeout");
}
