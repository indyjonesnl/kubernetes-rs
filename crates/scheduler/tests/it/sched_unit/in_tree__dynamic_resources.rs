//! DynamicResources PreFilter/Filter through the plugin object
//! (`dynamicresources.go:402-`, `:631-`).
use async_trait::async_trait;
use kubernetes_rs_common::resources::dra::DeviceClass;
use kubernetes_rs_common::resources::{Node, Pod, ResourceClaim, ResourceSlice};
use kubernetes_rs_scheduler::fwk::{
    Code, CycleState, FilterPlugin, Handle, NoHandle, NodeInfo, PreFilterPlugin,
};
use kubernetes_rs_scheduler::in_tree::DynamicResources;
use kubernetes_rs_scheduler::profile::Profile;
use serde_json::{json, Value};

#[derive(Default)]
struct Dra {
    claims: Vec<ResourceClaim>,
    slices: Vec<ResourceSlice>,
    classes: Vec<DeviceClass>,
    pending: std::sync::Mutex<std::collections::HashMap<String, ResourceClaim>>,
    /// Every claim written through the handle, in order.
    written: std::sync::Mutex<Vec<ResourceClaim>>,
    /// The uid of a claim whose PreBind completes while the claims are being
    /// listed: the list is from before the write, and the in-flight entry is
    /// gone by the time the list returns.
    bound_during_list: Option<String>,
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
    fn claim_has_pending_allocation(&self, uid: &str) -> bool {
        self.pending.lock().unwrap().contains_key(uid)
    }
    fn signal_claim_pending_allocation(&self, uid: &str, claim: &ResourceClaim) {
        self.pending
            .lock()
            .unwrap()
            .insert(uid.into(), claim.clone());
    }
    fn remove_claim_pending_allocation(&self, uid: &str) -> bool {
        self.pending.lock().unwrap().remove(uid).is_some()
    }
    fn claims_pending_allocation(&self) -> Vec<ResourceClaim> {
        self.pending.lock().unwrap().values().cloned().collect()
    }
    async fn update_resource_claim(
        &self,
        claim: &ResourceClaim,
    ) -> Result<ResourceClaim, kubernetes_rs_scheduler::fwk::ClaimWriteError> {
        self.written.lock().unwrap().push(claim.clone());
        Ok(claim.clone())
    }
    async fn update_resource_claim_status(
        &self,
        claim: &ResourceClaim,
    ) -> Result<ResourceClaim, kubernetes_rs_scheduler::fwk::ClaimWriteError> {
        self.written.lock().unwrap().push(claim.clone());
        Ok(claim.clone())
    }
    async fn resource_claims(&self) -> Result<Vec<ResourceClaim>, String> {
        if let Some(uid) = &self.bound_during_list {
            self.remove_claim_pending_allocation(uid);
        }
        Ok(self.claims.clone())
    }
    async fn device_class(&self, name: &str) -> Result<Option<DeviceClass>, String> {
        Ok(self
            .classes
            .iter()
            .find(|c| c.metadata.name == name)
            .cloned())
    }
}

fn gpu_class() -> DeviceClass {
    serde_json::from_value(json!({
        "metadata": {"name": "gpu"},
        "spec": {"selectors": [{"cel": {"expression": "device.driver == 'd'"}}]}
    }))
    .unwrap()
}

fn requesting_claim(name: &str) -> ResourceClaim {
    serde_json::from_value(json!({
        "metadata": {"name": name, "namespace": "default", "uid": format!("u-{name}")},
        "spec": {"devices": {"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]}}
    }))
    .unwrap()
}

fn pod(claim: Option<&str>) -> Pod {
    let claims = claim
        .map(|c| json!([{"name": "r", "resourceClaimName": c}]))
        .unwrap_or(Value::Null);
    serde_json::from_value(json!({
        "metadata": {"name": "p", "namespace": "default"},
        "spec": {"containers": [{"name": "c"}], "resourceClaims": claims}
    }))
    .unwrap()
}

fn claim(name: &str, status: Value) -> ResourceClaim {
    serde_json::from_value(json!({
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"devices": {}},
        "status": status
    }))
    .unwrap()
}

fn node(name: &str, zone: &str) -> Node {
    serde_json::from_value(json!({"metadata": {"name": name, "labels": {"zone": zone}}})).unwrap()
}

fn slice(node: &str) -> ResourceSlice {
    serde_json::from_value(json!({
        "metadata": {"name": format!("s-{node}")},
        "spec": {"driver": "d", "pool": {"name": "pool", "generation": 1, "resourceSliceCount": 1},
                 "nodeName": node, "devices": [{"name": "dev0"}]}
    }))
    .unwrap()
}

async fn filter(handle: &Dra, p: &Pod, n: &Node) -> (Code, Vec<String>) {
    let mut state = CycleState::new();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut state, p, &[], &[], handle)
        .await;
    assert!(s.is_success(), "{s:?}");
    let pods: Vec<Pod> = vec![];
    let s = DynamicResources::default()
        .filter(&state, p, &NodeInfo::new(n, &pods))
        .await;
    (s.code(), s.reasons())
}

#[tokio::test]
#[serial_test::serial]
async fn pod_without_claims_is_skipped() {
    let (r, s) = DynamicResources::default()
        .pre_filter(&mut CycleState::new(), &pod(None), &[], &[], &NoHandle)
        .await;
    assert!(r.is_none() && s.is_skip());
}

#[tokio::test]
#[serial_test::serial]
async fn missing_claim_is_unresolvable() {
    let (_, s) = DynamicResources::default()
        .pre_filter(
            &mut CycleState::new(),
            &pod(Some("c")),
            &[],
            &[],
            &Dra::default(),
        )
        .await;
    assert_eq!(s.code(), Code::UnschedulableAndUnresolvable);
}

#[tokio::test]
#[serial_test::serial]
async fn unallocated_claim_is_allocated_by_the_allocator_on_a_node_with_the_device() {
    let h = Dra {
        claims: vec![requesting_claim("c")],
        slices: vec![slice("n")],
        classes: vec![gpu_class()],
        ..Default::default()
    };
    let (code, _) = filter(&h, &pod(Some("c")), &node("n", "a")).await;
    assert_eq!(code, Code::Success);
    // The slice is local to node "n": another node cannot satisfy the claim.
    let (code, reasons) = filter(&h, &pod(Some("c")), &node("other", "a")).await;
    assert_eq!(code, Code::Unschedulable);
    assert_eq!(reasons, vec!["cannot allocate all claims"]);
}

#[tokio::test]
#[serial_test::serial]
async fn a_device_already_allocated_to_another_claim_is_not_reused() {
    let taken = claim(
        "taken",
        json!({"allocation": {"devices": {"results": [
            {"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}
        ]}}}),
    );
    let h = Dra {
        claims: vec![requesting_claim("c"), taken],
        slices: vec![slice("n")],
        classes: vec![gpu_class()],
        ..Default::default()
    };
    let (code, reasons) = filter(&h, &pod(Some("c")), &node("n", "a")).await;
    assert_eq!(code, Code::Unschedulable);
    assert_eq!(reasons, vec!["cannot allocate all claims"]);
}

/// `ListAllAllocatedDevices` (`dra_manager.go:241-262`): a claim that leaves
/// the in-flight map while the allocated devices are gathered must not be
/// lost, or its device is handed out twice.
#[tokio::test]
#[serial_test::serial]
async fn a_device_whose_claim_is_bound_while_claims_are_listed_is_not_reused() {
    let in_flight = claim(
        "taken",
        json!({"allocation": {"devices": {"results": [
            {"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}
        ]}}}),
    );
    let h = Dra {
        claims: vec![requesting_claim("c")],
        slices: vec![slice("n")],
        classes: vec![gpu_class()],
        bound_during_list: Some("u-taken".to_string()),
        ..Default::default()
    };
    h.signal_claim_pending_allocation("u-taken", &in_flight);
    let (code, reasons) = filter(&h, &pod(Some("c")), &node("n", "a")).await;
    assert_eq!(code, Code::Unschedulable);
    assert_eq!(reasons, vec!["cannot allocate all claims"]);
}

#[tokio::test]
#[serial_test::serial]
async fn missing_device_class_is_unschedulable_in_prefilter() {
    let h = Dra {
        claims: vec![requesting_claim("c")],
        ..Default::default()
    };
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut CycleState::new(), &pod(Some("c")), &[], &[], &h)
        .await;
    assert_eq!(s.code(), Code::Unschedulable);
    assert_eq!(
        s.reasons(),
        vec!["request r: device class gpu does not exist"]
    );
}

#[tokio::test]
#[serial_test::serial]
async fn allocated_claim_needs_the_node_selector_only() {
    let status = json!({"allocation": {
        "devices": {"results": [{"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}]},
        "nodeSelector": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": "zone", "operator": "In", "values": ["a"]}]}]}
    }});
    let h = Dra {
        claims: vec![claim("c", status)],
        slices: vec![slice("n1")],
        ..Default::default()
    };
    let p = pod(Some("c"));
    assert_eq!(filter(&h, &p, &node("n1", "a")).await.0, Code::Success);
    // Wrong zone.
    assert_eq!(
        filter(&h, &p, &node("n1", "b")).await.0,
        Code::UnschedulableAndUnresolvable
    );
    // The only slice names n1: upstream does not look at slices for an
    // allocated claim, the allocation's node selector decides.
    assert_eq!(filter(&h, &p, &node("n2", "a")).await.0, Code::Success);
}

/// An allocation without a node selector is usable on every node
/// (dynamicresources.go Filter, `availableOnNodes == nil`), even while no
/// ResourceSlice lists its device: a network-attached device, or a driver that
/// has withdrawn its slices.
#[tokio::test]
#[serial_test::serial]
async fn allocated_claim_without_node_selector_passes_without_slices() {
    let status = json!({"allocation": {
        "devices": {"results": [{"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}]}
    }});
    let h = Dra {
        claims: vec![claim("c", status)],
        ..Default::default()
    };
    assert_eq!(
        filter(&h, &pod(Some("c")), &node("n", "a")).await.0,
        Code::Success
    );
}

#[tokio::test]
#[serial_test::serial]
async fn reserve_signals_the_allocation_in_flight_and_unreserve_clears_it() {
    use kubernetes_rs_scheduler::fwk::ReservePlugin;
    let h = Dra {
        claims: vec![requesting_claim("c")],
        slices: vec![slice("n")],
        classes: vec![gpu_class()],
        ..Default::default()
    };
    let p = pod(Some("c"));
    let mut state = CycleState::new();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut state, &p, &[], &[], &h)
        .await;
    assert!(s.is_success());
    let pods: Vec<Pod> = vec![];
    let n = node("n", "a");
    assert!(DynamicResources::default()
        .filter(&state, &p, &NodeInfo::new(&n, &pods))
        .await
        .is_success());
    // Reserve on a node Filter did not pass: no allocation recorded.
    let s = DynamicResources::default()
        .reserve(&state, &p, "other", &h)
        .await;
    assert_eq!(s.code(), Code::Error);
    assert!(DynamicResources::default()
        .reserve(&state, &p, "n", &h)
        .await
        .is_success());
    assert!(h.claim_has_pending_allocation("u-c"));
    // The devices are now in flight: another pod's PreFilter must wait.
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut CycleState::new(), &p, &[], &[], &h)
        .await;
    assert_eq!(s.code(), Code::Unschedulable);
    assert_eq!(
        s.reasons(),
        vec!["resource claim default/c is in the process of being allocated"]
    );
    DynamicResources::default()
        .unreserve(&state, &p, "n", &h)
        .await;
    assert!(!h.claim_has_pending_allocation("u-c"));
}

#[tokio::test]
#[serial_test::serial]
async fn pre_bind_writes_the_allocation_finalizer_and_reservation() {
    use kubernetes_rs_scheduler::fwk::{PreBindPlugin, ReservePlugin};
    let h = Dra {
        claims: vec![requesting_claim("c")],
        slices: vec![slice("n")],
        classes: vec![gpu_class()],
        ..Default::default()
    };
    let mut p = pod(Some("c"));
    p.metadata.uid = "pod-uid".into();
    let mut state = CycleState::new();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut state, &p, &[], &[], &h)
        .await;
    assert!(s.is_success());
    let pods: Vec<Pod> = vec![];
    let n = node("n", "a");
    assert!(DynamicResources::default()
        .filter(&state, &p, &NodeInfo::new(&n, &pods))
        .await
        .is_success());
    assert!(DynamicResources::default()
        .reserve(&state, &p, "n", &h)
        .await
        .is_success());
    assert!(h.claim_has_pending_allocation("u-c"));
    let s = DynamicResources::default()
        .pre_bind(&state, &p, "n", &h)
        .await;
    assert!(s.is_success(), "{s:?}");
    // Finalizer first (normal update), then allocation + reservedFor (status).
    let written = h.written.lock().unwrap();
    assert_eq!(written.len(), 2);
    assert_eq!(
        written[0].metadata.finalizers.as_deref(),
        Some(&["resource.kubernetes.io/delete-protection".to_string()][..])
    );
    let st = written[1].status.as_ref().unwrap();
    let alloc = st.allocation.as_ref().unwrap();
    assert_eq!(alloc.devices.results[0].device, "dev0");
    assert_eq!(st.reserved_for[0].uid, "pod-uid");
    // No longer in flight.
    assert!(!h.claim_has_pending_allocation("u-c"));
}

#[test]
fn profile_args_set_the_filter_timeout() {
    use kubernetes_rs_scheduler::scheduler_config::DynamicResourcesArgs;
    let a = DynamicResourcesArgs {
        filter_timeout: Some(3_000_000_000),
        ..Default::default()
    };
    let p = DynamicResources::new(Some(&a));
    assert_eq!(p.filter_timeout, Some(std::time::Duration::from_secs(3)));
    // Zero disables the timeout (dynamicresources.go:693 `filterTimeout > 0`).
    let z = DynamicResourcesArgs {
        filter_timeout: Some(0),
        ..Default::default()
    };
    assert_eq!(DynamicResources::new(Some(&z)).filter_timeout, None);
    // No pluginConfig: scheme default (10s, gate on by default).
    assert_eq!(
        DynamicResources::default().filter_timeout,
        Some(std::time::Duration::from_secs(10))
    );
}

/// Filter remembers a claim whose node selector rules the node out
/// (dynamicresources.go:660-663, :748-760); PostFilter then deallocates it
/// (:777-830) when nobody else uses it.
#[tokio::test]
#[serial_test::serial]
async fn post_filter_deallocates_an_unavailable_unused_claim() {
    use kubernetes_rs_scheduler::fwk::PostFilterPlugin;
    let status = json!({"allocation": {
        "devices": {"results": [{"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}]},
        "nodeSelector": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": "zone", "operator": "In", "values": ["a"]}]}]}
    }, "devices": [{"driver": "d", "pool": "pool", "device": "dev0"}]});
    let h = Dra {
        claims: vec![claim("c", status)],
        slices: vec![slice("n1")],
        ..Default::default()
    };
    let p = pod(Some("c"));
    let mut state = CycleState::new();
    let dr = DynamicResources::default();
    let (_, s) = dr.pre_filter(&mut state, &p, &[], &[], &h).await;
    assert!(s.is_success());
    let n = node("n1", "b");
    let pods: Vec<Pod> = vec![];
    let s = dr.filter(&state, &p, &NodeInfo::new(&n, &pods)).await;
    assert_eq!(s.code(), Code::UnschedulableAndUnresolvable);

    let (_, s) = dr.post_filter(&state, &p, &Default::default(), &h).await;
    assert_eq!(s.code(), Code::Unschedulable);
    assert_eq!(s.reasons(), ["deallocation of ResourceClaim completed"]);
    let written = h.written.lock().unwrap();
    let st = written[0].status.as_ref().unwrap();
    assert!(st.allocation.is_none() && st.devices.is_empty() && st.reserved_for.is_empty());
}

/// An allocated claim whose node selector does not match the node must be
/// remembered by Filter (not lost to an early return) so that PostFilter can
/// deallocate it (dynamicresources.go:743-760, :777-830).
#[tokio::test]
#[serial_test::serial]
async fn post_filter_deallocates_a_claim_unavailable_on_the_node() {
    use kubernetes_rs_scheduler::fwk::PostFilterPlugin;
    let status = json!({"allocation": {
        "devices": {"results": [{"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}]},
        "nodeSelector": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": "zone", "operator": "In", "values": ["b"]}]}]}
    }, "devices": [{"driver": "d", "pool": "pool", "device": "dev0"}]});
    let h = Dra {
        claims: vec![claim("c", status)],
        ..Default::default()
    };
    let p = pod(Some("c"));
    let mut state = CycleState::new();
    let dr = DynamicResources::default();
    let (_, s) = dr.pre_filter(&mut state, &p, &[], &[], &h).await;
    assert!(s.is_success());
    let n = node("n2", "a");
    let pods: Vec<Pod> = vec![];
    let s = dr.filter(&state, &p, &NodeInfo::new(&n, &pods)).await;
    assert_eq!(s.code(), Code::UnschedulableAndUnresolvable);
    assert_eq!(s.reasons(), ["resourceclaim not available on the node"]);

    let (_, s) = dr.post_filter(&state, &p, &Default::default(), &h).await;
    assert_eq!(s.code(), Code::Unschedulable);
    assert_eq!(s.reasons(), ["deallocation of ResourceClaim completed"]);
    let written = h.written.lock().unwrap();
    let st = written[0].status.as_ref().unwrap();
    assert!(st.allocation.is_none() && st.devices.is_empty() && st.reserved_for.is_empty());
}

#[tokio::test]
#[serial_test::serial]
async fn post_filter_leaves_a_claim_reserved_for_another_pod() {
    use kubernetes_rs_scheduler::fwk::PostFilterPlugin;
    let status = json!({"allocation": {
        "devices": {"results": [{"request": "r", "driver": "d", "pool": "pool", "device": "dev0"}]},
        "nodeSelector": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": "zone", "operator": "In", "values": ["a"]}]}]}
    }, "reservedFor": [{"resource": "pods", "name": "other", "uid": "other"}]});
    let h = Dra {
        claims: vec![claim("c", status)],
        slices: vec![slice("n1")],
        ..Default::default()
    };
    let p = pod(Some("c"));
    let mut state = CycleState::new();
    let dr = DynamicResources::default();
    dr.pre_filter(&mut state, &p, &[], &[], &h).await;
    let n = node("n1", "b");
    let pods: Vec<Pod> = vec![];
    dr.filter(&state, &p, &NodeInfo::new(&n, &pods)).await;
    let (_, s) = dr.post_filter(&state, &p, &Default::default(), &h).await;
    assert_eq!(s.reasons(), ["still not schedulable"]);
    assert!(h.written.lock().unwrap().is_empty());
}

/// A claim with a prioritized list: two "gpu" devices if a node has them,
/// else one.
fn prioritized_claim(name: &str) -> ResourceClaim {
    serde_json::from_value(json!({
        "metadata": {"name": name, "namespace": "default", "uid": format!("u-{name}")},
        "spec": {"devices": {"requests": [{"name": "r", "firstAvailable": [
            {"name": "two", "deviceClassName": "gpu", "count": 2},
            {"name": "one", "deviceClassName": "gpu", "count": 1}
        ]}]}}
    }))
    .unwrap()
}

/// The DynamicResources scores of the default profile's framework over
/// `nodes`, after PreFilter and Filter.
async fn dra_scores_for(h: &Dra, p: &Pod, nodes: &[Node]) -> Vec<i64> {
    let fw = Profile::named("default-scheduler").framework;
    let mut state = CycleState::new();
    let (_, s) = DynamicResources::default()
        .pre_filter(&mut state, p, &[], &[], h)
        .await;
    assert!(s.is_success(), "{s:?}");
    let pods: Vec<Pod> = vec![];
    for n in nodes {
        let s = DynamicResources::default()
            .filter(&state, p, &NodeInfo::new(n, &pods))
            .await;
        assert!(s.is_success(), "{s:?}");
    }
    let refs: Vec<&Node> = nodes.iter().collect();
    let s = fw
        .run_pre_score_plugins(
            &mut state,
            p,
            &refs,
            &[],
            nodes,
            &super::listers::EmptyListers,
        )
        .await;
    assert!(s.is_success(), "{s:?}");
    fw.run_score_plugins(&state, p, &refs, &[], nodes)
        .unwrap()
        .into_iter()
        .find(|s| s.name == "DynamicResources")
        .map(|s| s.scores)
        .expect("DynamicResources scores")
}

fn slice_with(node: &str, devices: &[&str]) -> ResourceSlice {
    let mut s = serde_json::to_value(slice(node)).unwrap();
    s["spec"]["devices"] = devices.iter().map(|d| json!({"name": d})).collect();
    serde_json::from_value(s).unwrap()
}

/// `Score` / `computeScore` and `NormalizeScore`
/// (dynamicresources.go:832-918): the node which satisfies the earlier
/// subrequest scores higher (8 and 7, normalised to 100 and 87).
#[tokio::test]
#[serial_test::serial]
async fn score_prefers_the_earlier_subrequest_of_a_prioritized_list() {
    let h = Dra {
        claims: vec![prioritized_claim("c")],
        slices: vec![slice_with("big", &["dev0", "dev1"]), slice("small")],
        classes: vec![gpu_class()],
        ..Default::default()
    };
    let scores = dra_scores_for(&h, &pod(Some("c")), &[node("big", "a"), node("small", "a")]).await;
    assert_eq!(scores, [100, 87]);
}

/// A claim allocated in an earlier cycle counts with the allocation in its
/// status, next to the claims allocated per node in this one: 7 + 8 and 7 + 7.
#[tokio::test]
#[serial_test::serial]
async fn score_counts_the_subrequest_of_an_allocated_claim() {
    let mut allocated = serde_json::to_value(prioritized_claim("done")).unwrap();
    allocated["status"] = json!({"allocation": {"devices": {"results": [
        {"request": "r/one", "driver": "d", "pool": "pool", "device": "dev9"}
    ]}}});
    let h = Dra {
        claims: vec![
            serde_json::from_value(allocated).unwrap(),
            prioritized_claim("c"),
        ],
        // Both nodes also list dev9, which "done" holds.
        slices: vec![
            slice_with("big", &["dev0", "dev1", "dev9"]),
            slice_with("small", &["dev0", "dev9"]),
        ],
        classes: vec![gpu_class()],
        ..Default::default()
    };
    let p: Pod = serde_json::from_value(json!({
        "metadata": {"name": "p", "namespace": "default"},
        "spec": {"containers": [{"name": "c"}], "resourceClaims": [
            {"name": "a", "resourceClaimName": "done"},
            {"name": "b", "resourceClaimName": "c"}
        ]}
    }))
    .unwrap();
    let scores = dra_scores_for(&h, &p, &[node("big", "a"), node("small", "a")]).await;
    assert_eq!(scores, [100, 93]);
}
