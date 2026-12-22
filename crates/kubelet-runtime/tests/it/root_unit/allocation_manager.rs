//! Ports of `TestUpdatePodFromAllocation` (pkg/kubelet/allocation/allocation_manager_test.go:60)
//! plus the state-backed accessors of allocation_manager.go.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet_runtime::allocation::manager::*;
use kubernetes_rs_kubelet_runtime::allocation::state::{PodResourceInfo, ResourceRequirements};
use serde_json::{json, Value};

fn res(req_cpu: &str, req_mem: &str, lim_cpu: &str, lim_mem: &str) -> Value {
    json!({"requests": {"cpu": req_cpu, "memory": req_mem}, "limits": {"cpu": lim_cpu, "memory": lim_mem}})
}

fn base_pod() -> Value {
    json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": "12345", "name": "test", "namespace": "default"},
        "spec": {
            "containers": [
                {"name": "c1", "resources": res("100m", "200", "300m", "400")},
                {"name": "c2", "resources": res("500m", "600", "700m", "800")}
            ],
            "initContainers": [
                {"name": "c1-restartable-init", "restartPolicy": "Always",
                 "resources": res("200m", "300", "400m", "500")},
                {"name": "c1-init", "resources": res("500m", "600", "700m", "800")}
            ]
        }
    })
}

fn pod(v: &Value) -> Pod {
    serde_json::from_value(v.clone()).unwrap()
}

fn rr(v: &Value) -> ResourceRequirements {
    let m = |k: &str| -> Vec<(String, String)> {
        v[k].as_object()
            .map(|o| {
                o.iter()
                    .map(|(a, b)| (a.clone(), b.as_str().unwrap().to_string()))
                    .collect()
            })
            .unwrap_or_default()
    };
    let req = m("requests");
    let lim = m("limits");
    ResourceRequirements::new(
        req.iter().map(|(a, b)| (a.as_str(), b.as_str())),
        lim.iter().map(|(a, b)| (a.as_str(), b.as_str())),
    )
}

fn alloc_of(p: &Value, pod_level: Option<&Value>) -> PodResourceInfo {
    let mut a = PodResourceInfo::default();
    for c in p["spec"]["containers"].as_array().unwrap() {
        a.container_resources
            .insert(c["name"].as_str().unwrap().into(), rr(&c["resources"]));
    }
    for c in p["spec"]["initContainers"].as_array().unwrap() {
        a.container_resources
            .insert(c["name"].as_str().unwrap().into(), rr(&c["resources"]));
    }
    a.pod_level_resources = pod_level.map(rr);
    a
}

fn gates(pod_level: bool) -> Gates {
    Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: pod_level,
    }
}

#[test]
#[allow(clippy::type_complexity)]
fn allocation_state_update_pod_from_allocation() {
    let base = base_pod();
    let pl = res("1200m", "1700", "2", "2500");
    let mut with_plr = base.clone();
    with_plr["spec"]["resources"] = pl.clone();
    let mut no_container_res = base.clone();
    no_container_res["spec"]["containers"][0]["resources"] = json!({});
    no_container_res["spec"]["initContainers"][0]["resources"] = json!({});
    let mut resized = base.clone();
    resized["spec"]["containers"][0]["resources"]["requests"]["cpu"] = json!("200m");
    resized["spec"]["initContainers"][0]["resources"]["requests"]["cpu"] = json!("300m");
    let pl_resized = res("1500m", "1700", "2200m", "2500");
    let mut resized_plr = resized.clone();
    resized_plr["spec"]["resources"] = pl_resized.clone();

    // (name, pod, allocated, expect_update, expect_pod, pod-level gate)
    let cases: Vec<(&str, &Value, PodResourceInfo, bool, Option<&Value>, bool)> = vec![
        (
            "steady state",
            &base,
            alloc_of(&base, None),
            false,
            None,
            false,
        ),
        (
            "no allocations",
            &base,
            PodResourceInfo::default(),
            false,
            None,
            false,
        ),
        (
            "missing container allocation",
            &base,
            PodResourceInfo {
                container_resources: [(
                    "c2".to_string(),
                    rr(&base["spec"]["containers"][1]["resources"]),
                )]
                .into(),
                ..Default::default()
            },
            false,
            None,
            false,
        ),
        (
            "resized container",
            &base,
            alloc_of(&resized, None),
            true,
            Some(&resized),
            false,
        ),
        (
            "resized pod-level allocation",
            &base,
            alloc_of(&resized, Some(&pl_resized)),
            true,
            Some(&resized_plr),
            true,
        ),
        (
            "resized pod-level resources and allocation",
            &with_plr,
            alloc_of(&resized, Some(&pl_resized)),
            true,
            Some(&resized_plr),
            true,
        ),
        (
            "resized pod-level resources and no container resources",
            &no_container_res,
            alloc_of(&resized, Some(&pl_resized)),
            true,
            Some(&resized_plr),
            true,
        ),
        (
            "resized pod-level resources with feature gate disabled",
            &with_plr,
            alloc_of(&base, None),
            false,
            Some(&with_plr),
            false,
        ),
    ];
    for (name, p, alloc, expect_update, expect_pod, plr) in cases {
        let orig = pod(p);
        let (got, updated) = update_pod_from_allocation(&orig, &alloc, &gates(plr));
        assert_eq!(updated, expect_update, "{name}");
        if expect_update {
            // Compare via JSON with quantities canonicalised through the state form.
            let want = pod(expect_pod.unwrap());
            let canon = |p: &Pod| -> (Vec<ResourceRequirements>, Option<ResourceRequirements>) {
                let s = p.spec.as_ref().unwrap();
                let v: Vec<_> = s
                    .containers
                    .iter()
                    .chain(s.init_containers.iter().flatten())
                    .map(|c| {
                        c.resources
                            .as_ref()
                            .map(to_state_resources)
                            .unwrap_or_default()
                    })
                    .collect();
                (v, s.resources.as_ref().map(to_state_resources))
            };
            assert_eq!(canon(&got), canon(&want), "{name}");
            assert_ne!(canon(&got), canon(&orig), "{name}");
        } else {
            assert_eq!(
                serde_json::to_value(&got).unwrap(),
                serde_json::to_value(&orig).unwrap(),
                "{name}"
            );
        }
    }
}

#[test]
fn allocation_state_manager_set_get_remove() {
    let dir = tempfile::tempdir().unwrap();
    let m = Manager::new(dir.path(), gates(false));
    let p = pod(&base_pod());
    assert!(m.get_container_resource_allocation("12345", "c1").is_none());
    m.set_allocated_resources(&p).unwrap();
    let c1 = m.get_container_resource_allocation("12345", "c1").unwrap();
    assert_eq!(c1.requests.unwrap()["cpu"], "100m");
    // Restartable init containers are recorded, ordinary ones are not.
    assert!(m
        .get_container_resource_allocation("12345", "c1-restartable-init")
        .is_some());
    assert!(m
        .get_container_resource_allocation("12345", "c1-init")
        .is_none());
    assert_eq!(m.get_pod_level_resource_allocation("12345"), Some(None));
    // Allocation equals the spec: nothing to update (updatePodFromAllocation's `updated`).
    let (_, updated) = m.update_pod_from_allocation(&p);
    assert!(!updated);
    // The checkpoint survives a restart.
    let m2 = Manager::new(dir.path(), gates(false));
    assert!(m2
        .get_container_resource_allocation("12345", "c2")
        .is_some());
    m2.remove_pod("12345");
    assert!(m2
        .get_container_resource_allocation("12345", "c2")
        .is_none());
    m2.set_allocated_resources(&p).unwrap();
    m2.remove_orphaned_pods(&Default::default());
    assert!(m2
        .get_container_resource_allocation("12345", "c1")
        .is_none());
}

#[test]
fn allocation_state_manager_noop_without_inplace_scaling() {
    let dir = tempfile::tempdir().unwrap();
    let m = Manager::new(
        dir.path(),
        Gates {
            in_place_pod_vertical_scaling: false,
            in_place_pod_level_resources_vertical_scaling: false,
        },
    );
    let p = pod(&base_pod());
    m.set_allocated_resources(&p).unwrap();
    assert!(m.get_container_resource_allocation("12345", "c1").is_none());
    assert!(!dir.path().join(ALLOCATED_PODS_STATE_FILE).exists());
    // NewInMemoryManager keeps state but never writes a file.
    let mem = Manager::new_in_memory(gates(false));
    mem.set_allocated_resources(&p).unwrap();
    assert!(mem
        .get_container_resource_allocation("12345", "c1")
        .is_some());
}

// ---- AddPod, canAdmitPod, canResizePod --------------------------------------
// Ports of `TestAllocationManagerAddPod` (allocation_manager_test.go:1793) and
// the canResizePod messages asserted by `TestRetryPendingResizes*`.

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::ResourceList;
use kubernetes_rs_kubelet_runtime::lifecycle_predicate::{PodAdmitAttributes, PodAdmitResult};
use std::sync::{Arc, Mutex};

const POD1: &str = "1111";
const POD2: &str = "2222";

fn mkpod(uid: &str, name: &str, ns: &str, cpu: &str, mem: &str) -> Pod {
    pod(&json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": uid, "name": name, "namespace": ns},
        "spec": {"containers": [
            {"name": "c1", "image": "i1", "resources": {"requests": {"cpu": cpu, "memory": mem}}}]}
    }))
}

/// `testPodAdmitHandler`.
struct FnHandler(Box<dyn Fn(&PodAdmitAttributes<'_>) -> PodAdmitResult + Send + Sync>);
impl PodAdmitHandler for FnHandler {
    fn admit(&self, attrs: &PodAdmitAttributes<'_>) -> PodAdmitResult {
        (self.0)(attrs)
    }
}

/// Rejects a pod whose first container requests more than one CPU.
fn one_cpu_limit() -> Arc<dyn PodAdmitHandler> {
    Arc::new(FnHandler(Box::new(|attrs| {
        let cpu = attrs.pod.spec.as_ref().unwrap().containers[0]
            .resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
            .and_then(|m| m.get("cpu"))
            .map(|v| Quantity::parse(v).unwrap().value())
            .unwrap_or(0);
        if cpu > 1 {
            return PodAdmitResult {
                admit: false,
                reason: "OutOfcpu".into(),
                message: format!(
                    "not enough CPUs available for pod {}/{}, requested: {cpu}, available:1",
                    attrs.pod.metadata.namespace.as_deref().unwrap_or(""),
                    attrs.pod.metadata.name
                ),
            };
        }
        PodAdmitResult {
            admit: true,
            ..Default::default()
        }
    })))
}

fn requests_of(m: &Manager, uid: &str) -> Option<(String, String)> {
    let r = m.get_container_resource_allocation(uid, "c1")?;
    let req = r.requests?;
    Some((req["cpu"].clone(), req["memory"].clone()))
}

#[test]
fn allocation_state_add_pod() {
    let p1_small = mkpod(POD1, "pod1", "ns1", "1", "1Gi");
    let p1_large = mkpod(POD1, "pod1", "ns1", "2", "2Gi");
    let p2_small = mkpod(POD2, "pod2", "ns2", "1", "1Gi");
    let p2_large = mkpod(POD2, "pod2", "ns2", "2", "2Gi");
    let small = || Some(("1".to_string(), "1Gi".to_string()));
    let large = || Some(("2".to_string(), "2Gi".to_string()));

    struct Case {
        name: &'static str,
        ippr: bool,
        initial: Vec<(&'static str, Pod)>,
        active: Vec<Pod>,
        add: Pod,
        handler: bool,
        admit: bool,
        reason: &'static str,
        message: &'static str,
        expected: Vec<(&'static str, Option<(String, String)>)>,
    }
    let cases = vec![
        Case { name: "IPPR Enabled - New pod admitted and allocated resources updated", ippr: true, initial: vec![], active: vec![], add: p1_small.clone(), handler: false, admit: true, reason: "", message: "", expected: vec![(POD1, small())] },
        Case { name: "IPPR Disabled - New pod admitted but allocated resources not updated", ippr: false, initial: vec![], active: vec![], add: p1_small.clone(), handler: false, admit: true, reason: "", message: "", expected: vec![(POD1, None)] },
        Case { name: "IPPR Enabled - New pod not admitted due to insufficient resources", ippr: true, initial: vec![(POD1, p1_small.clone())], active: vec![p1_small.clone()], add: p2_large.clone(), handler: true, admit: false, reason: "OutOfcpu", message: "not enough CPUs available for pod ns2/pod2, requested: 2, available:1", expected: vec![(POD1, small()), (POD2, None)] },
        Case { name: "IPPR Disabled - New pod not admitted due to insufficient resources", ippr: false, initial: vec![(POD1, p1_small.clone())], active: vec![p1_small.clone()], add: p2_large.clone(), handler: true, admit: false, reason: "OutOfcpu", message: "not enough CPUs available for pod ns2/pod2, requested: 2, available:1", expected: vec![] },
        Case { name: "IPPR Enabled - no pod resize request. Resource request same as existing allocation", ippr: true, initial: vec![(POD1, p1_small.clone()), (POD2, p2_small.clone())], active: vec![p1_small.clone()], add: p1_small.clone(), handler: false, admit: true, reason: "", message: "", expected: vec![(POD1, small()), (POD2, small())] },
        Case { name: "IPPR Enabled - current allocation not found for added pod. Allocated resources updated.", ippr: true, initial: vec![], active: vec![p1_small.clone()], add: p1_large.clone(), handler: false, admit: true, reason: "", message: "", expected: vec![(POD1, large())] },
        Case { name: "IPPR Enabled - request different from current allocation. Pod still admitted based on existing allocation, allocated resources unchanged.", ippr: true, initial: vec![(POD1, p1_small.clone()), (POD2, p2_small.clone())], active: vec![p1_small.clone(), p2_small.clone()], add: p1_large.clone(), handler: true, admit: true, reason: "", message: "", expected: vec![(POD1, small()), (POD2, small())] },
        Case { name: "IPPR Disabled - request different from current allocation. Admission fails. Allocated resources not updated.", ippr: false, initial: vec![(POD1, p1_small.clone())], active: vec![p1_small.clone()], add: p1_large.clone(), handler: true, admit: false, reason: "OutOfcpu", message: "not enough CPUs available for pod ns1/pod1, requested: 2, available:1", expected: vec![] },
    ];
    for c in cases {
        let mut m = Manager::new_in_memory(Gates {
            in_place_pod_vertical_scaling: c.ippr,
            in_place_pod_level_resources_vertical_scaling: false,
        });
        // Seeding the allocation goes through SetAllocatedResources, which the
        // test does with the manager's gate state: the IPPR-disabled manager
        // uses the same in-memory state (upstream `NewInMemoryManager`).
        for (_, p) in &c.initial {
            m.set_allocated_resources(p).unwrap();
        }
        if c.handler {
            m.add_pod_admit_handlers(vec![one_cpu_limit()]);
        }
        let (ok, reason, message) = m.add_pod(&c.active, &c.add);
        assert_eq!(ok, c.admit, "{}: admit", c.name);
        assert_eq!(reason, c.reason, "{}: reason", c.name);
        assert_eq!(message, c.message, "{}: message", c.name);
        for (uid, want) in &c.expected {
            if c.ippr || c.initial.iter().any(|(u, _)| u == uid) {
                assert_eq!(
                    &requests_of(&m, uid),
                    want,
                    "{}: allocation of {uid}",
                    c.name
                );
            }
        }
    }
}

#[test]
fn allocation_state_add_pod_hands_handlers_the_other_pods_only() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let s2 = seen.clone();
    let mut m = Manager::new_in_memory(Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: false,
    });
    m.add_pod_admit_handlers(vec![Arc::new(FnHandler(Box::new(move |a| {
        s2.lock()
            .unwrap()
            .extend(a.other_pods.iter().map(|p| p.metadata.uid.clone()));
        PodAdmitResult {
            admit: true,
            ..Default::default()
        }
    })))]);
    let p1 = mkpod(POD1, "pod1", "ns1", "1", "1Gi");
    let p2 = mkpod(POD2, "pod2", "ns2", "1", "1Gi");
    m.add_pod(&[p1.clone(), p2], &p1);
    // The pod being evaluated is filtered out (`slices.DeleteFunc` by UID).
    assert_eq!(*seen.lock().unwrap(), vec![POD2.to_string()]);
}

fn node_allocatable(cpu: &str, mem: &str) -> ResourceList {
    [("cpu", cpu), ("memory", mem)]
        .into_iter()
        .map(|(k, v)| (k.to_string(), Quantity::parse(v).unwrap()))
        .collect()
}

fn resize_manager(cfg: ResizeConfig) -> Manager {
    let mut m = Manager::new_in_memory(Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: false,
    });
    m.set_resize_config(cfg);
    m
}

fn guaranteed(uid: &str, cpu: &str, mem: &str) -> Pod {
    pod(&json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": uid, "name": "g", "namespace": "ns"},
        "spec": {"containers": [{"name": "c1", "image": "i",
            "resources": {"requests": {"cpu": cpu, "memory": mem}, "limits": {"cpu": cpu, "memory": mem}}}]}
    }))
}

#[test]
fn allocation_state_can_resize_pod_node_capacity() {
    let m = resize_manager(ResizeConfig {
        node_allocatable_absolute: node_allocatable("2", "4Gi"),
        ..Default::default()
    });
    let (ok, reason, msg) = m.can_resize_pod(&[], &mkpod(POD1, "p", "ns", "3", "1Gi"));
    assert!(!ok);
    assert_eq!(reason, "Infeasible");
    assert_eq!(
        msg,
        "Node didn't have enough capacity: cpu, requested: 3000, capacity: 2000"
    );
    // memory is reported first when both are too large.
    let (_, _, msg) = m.can_resize_pod(&[], &mkpod(POD1, "p", "ns", "3", "8Gi"));
    assert_eq!(
        msg,
        "Node didn't have enough capacity: memory, requested: 8589934592, capacity: 4294967296"
    );
    let (ok, reason, msg) = m.can_resize_pod(&[], &mkpod(POD1, "p", "ns", "1", "1Gi"));
    assert_eq!((ok, reason.as_str(), msg.as_str()), (true, "", ""));
}

#[test]
fn allocation_state_can_resize_pod_defers_when_admission_rejects() {
    let mut m = resize_manager(ResizeConfig {
        node_allocatable_absolute: node_allocatable("8", "8Gi"),
        ..Default::default()
    });
    m.add_pod_admit_handlers(vec![one_cpu_limit()]);
    let (ok, reason, msg) = m.can_resize_pod(&[], &mkpod(POD1, "pod1", "ns1", "2", "1Gi"));
    assert!(!ok);
    assert_eq!(reason, "Deferred");
    assert_eq!(
        msg,
        "not enough CPUs available for pod ns1/pod1, requested: 2, available:1"
    );
}

#[test]
fn allocation_state_can_resize_pod_guaranteed_with_static_managers() {
    let mut cfg = ResizeConfig {
        cpu_manager_policy: CPU_MANAGER_POLICY_STATIC.into(),
        memory_manager_policy: MEMORY_MANAGER_POLICY_STATIC.into(),
        memory_manager: true,
        node_allocatable_absolute: node_allocatable("8", "8Gi"),
        ..Default::default()
    };
    // Allocated at 1 cpu / 1Gi; the desired spec asks for more of both.
    let seed = |m: &Manager| {
        m.set_allocated_resources(&guaranteed(POD1, "1", "1Gi"))
            .unwrap()
    };

    let m = resize_manager(cfg.clone());
    seed(&m);
    let (ok, reason, msg) = m.can_resize_pod(&[], &guaranteed(POD1, "2", "1Gi"));
    assert!(!ok);
    assert_eq!(reason, "Infeasible");
    assert_eq!(
        msg,
        "Resize is infeasible for Guaranteed Pods alongside CPU Manager policy \"static\""
    );

    // cpu unchanged, memory resized: the memory manager policy rejects it.
    let (_, reason, msg) = m.can_resize_pod(&[], &guaranteed(POD1, "1", "2Gi"));
    assert_eq!(reason, "Infeasible");
    assert_eq!(
        msg,
        "Resize is infeasible for Guaranteed Pods alongside Memory Manager policy \"Static\""
    );

    // No change at all: feasible.
    assert!(m.can_resize_pod(&[], &guaranteed(POD1, "1", "1Gi")).0);

    // The exclusive-resources gates lift both restrictions.
    cfg.in_place_pod_vertical_scaling_exclusive_cpus = true;
    cfg.in_place_pod_vertical_scaling_exclusive_memory = true;
    let m = resize_manager(cfg);
    seed(&m);
    assert!(m.can_resize_pod(&[], &guaranteed(POD1, "2", "2Gi")).0);

    // A Burstable pod is not subject to the manager checks.
    let mut burstable_cfg = ResizeConfig {
        cpu_manager_policy: CPU_MANAGER_POLICY_STATIC.into(),
        node_allocatable_absolute: node_allocatable("8", "8Gi"),
        ..Default::default()
    };
    burstable_cfg.memory_manager = false;
    let m = resize_manager(burstable_cfg);
    assert!(m.can_resize_pod(&[], &mkpod(POD1, "p", "ns", "2", "1Gi")).0);
}

#[test]
fn allocation_state_get_resource_request() {
    let mut v = json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": "u", "name": "p"},
        "spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "250m", "memory": "1Ki"}}}],
                 "overhead": {"cpu": "50m", "memory": "1Ki", "example.com/x": "5"}}
    });
    let p = pod(&v);
    assert_eq!(get_resource_request(&p, "pods"), 1);
    assert_eq!(get_resource_request(&p, "cpu"), 300); // milli, overhead added
    assert_eq!(get_resource_request(&p, "memory"), 2048);
    // Overhead alone does not create a request.
    assert_eq!(get_resource_request(&p, "example.com/x"), 0);
    v["spec"]["containers"][0]["resources"] = json!({});
    assert_eq!(get_resource_request(&pod(&v), "cpu"), 0);
}
