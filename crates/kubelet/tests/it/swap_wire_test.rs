//! Ported from `pkg/kubelet/kuberuntime/kuberuntime_container_linux_test.go`
//! `TestGenerateLinuxContainerResourcesWithSwap`: the swap limit produced by
//! `generateLinuxContainerResources` -> `configureContainerSwapResources`,
//! observed on the CRI `LinuxContainerResources` of the container config.

use std::collections::HashMap;

use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::cri_runtime::translate;
use kubernetes_rs_kubelet::swap_util::{
    calc_swap_for_burstable_pods, SwapBehavior, SwapEnvironment, CGROUP2_MAX_SWAP_FILENAME,
};
use serde_json::{json, Value};

const GI: i64 = 1 << 30;
const MEMORY_CAPACITY: i64 = 40 * GI;
const SWAP_CAPACITY: i64 = 5 * GI;

#[derive(Clone, Copy, PartialEq)]
enum Qos {
    Burstable,
    BestEffort,
    Guaranteed,
}

struct Case {
    name: &'static str,
    cgroup_v2: bool,
    qos: Qos,
    swap_disabled_on_node: bool,
    swap_behavior: &'static str,
    add_container_without_requests: bool,
    add_guaranteed_container: bool,
    is_critical_pod: bool,
}

impl Case {
    fn new(name: &'static str, cgroup_v2: bool, qos: Qos, swap_behavior: &'static str) -> Self {
        Self {
            name,
            cgroup_v2,
            qos,
            swap_disabled_on_node: false,
            swap_behavior,
            add_container_without_requests: false,
            add_guaranteed_container: false,
            is_critical_pod: false,
        }
    }
    fn swap_disabled(mut self) -> Self {
        self.swap_disabled_on_node = true;
        self
    }
    fn no_requests(mut self) -> Self {
        self.add_container_without_requests = true;
        self
    }
    fn guaranteed_container(mut self) -> Self {
        self.add_guaranteed_container = true;
        self
    }
    fn critical(mut self) -> Self {
        self.is_critical_pod = true;
        self
    }
}

fn gen(env: &SwapEnvironment, pod: &Pod, i: usize) -> v1::LinuxContainerResources {
    let container = &pod.spec.as_ref().unwrap().containers[i];
    translate::container_config_with_mounts(
        pod,
        container,
        "img",
        &HashMap::new(),
        &HashMap::new(),
        &HashMap::new(),
        None,
        &HashMap::new(),
        false,
        &HashMap::new(),
        Some(env),
        &[],
    )
    .unwrap()
    .linux
    .unwrap()
    .resources
    .unwrap()
}

fn requests(mem: &str) -> Value {
    json!({"requests": {"memory": mem}})
}

#[test]
fn generate_linux_container_resources_with_swap() {
    use Qos::*;
    let cases = vec![
        // cgroup v1
        Case::new(
            "cgroups v1, LimitedSwap, Burstable QoS",
            false,
            Burstable,
            "LimitedSwap",
        ),
        Case::new(
            "cgroups v1, LimitedSwap, Best-effort QoS",
            false,
            BestEffort,
            "LimitedSwap",
        ),
        // No swapBehavior: NoSwap is the default.
        Case::new("no swapBehavior", true, BestEffort, ""),
        Case::new(
            "Best-effort QoS, cgroups v2, NoSwap",
            true,
            BestEffort,
            "NoSwap",
        ),
        Case::new(
            "Burstable QoS, cgroups v2, LimitedSwap (best-effort label)",
            true,
            Burstable,
            "LimitedSwap",
        ),
        Case::new(
            "Guaranteed QoS, cgroups v2, LimitedSwap",
            true,
            Guaranteed,
            "LimitedSwap",
        ),
        Case::new(
            "Burstable, v2, LimitedSwap, guaranteed container",
            true,
            Burstable,
            "LimitedSwap",
        )
        .guaranteed_container(),
        Case::new(
            "Burstable QoS, cgroups v2, LimitedSwap",
            true,
            Burstable,
            "LimitedSwap",
        ),
        Case::new(
            "Burstable, v2, LimitedSwap, container with no requests",
            true,
            Burstable,
            "LimitedSwap",
        )
        .no_requests(),
        // Swap disabled on the node.
        Case::new(
            "Swap disabled, v1, LimitedSwap, Burstable",
            false,
            Burstable,
            "LimitedSwap",
        )
        .swap_disabled(),
        Case::new(
            "Swap disabled, v1, LimitedSwap, Best-effort",
            false,
            BestEffort,
            "LimitedSwap",
        )
        .swap_disabled(),
        Case::new("Swap disabled, no swapBehavior", true, BestEffort, "").swap_disabled(),
        Case::new(
            "Swap disabled, v2, LimitedSwap, Burstable",
            true,
            Burstable,
            "LimitedSwap",
        )
        .swap_disabled(),
        Case::new(
            "Swap disabled, v2, LimitedSwap, Guaranteed",
            true,
            Guaranteed,
            "LimitedSwap",
        )
        .swap_disabled(),
        Case::new(
            "Swap disabled, v2, guaranteed container",
            true,
            Burstable,
            "LimitedSwap",
        )
        .swap_disabled()
        .guaranteed_container(),
        Case::new(
            "Swap disabled, v2, no requests",
            true,
            Burstable,
            "LimitedSwap",
        )
        .swap_disabled()
        .no_requests(),
        // A critical pod gets no swap.
        Case::new(
            "critical pod, v2, LimitedSwap",
            true,
            Burstable,
            "LimitedSwap",
        )
        .critical(),
    ];

    for tc in cases {
        let (c1, c2) = match tc.qos {
            Burstable => (
                requests("1Gi"),
                if tc.add_container_without_requests {
                    json!({})
                } else if tc.add_guaranteed_container {
                    json!({"requests": {"memory": "2Gi"}, "limits": {"memory": "2Gi"}})
                } else {
                    requests("2Gi")
                },
            ),
            Guaranteed => (
                json!({"requests": {"memory": "1Gi", "cpu": "1"}, "limits": {"memory": "1Gi", "cpu": "1"}}),
                json!({"requests": {"memory": "2Gi", "cpu": "1"}, "limits": {"memory": "2Gi", "cpu": "1"}}),
            ),
            BestEffort => (json!({}), json!({})),
        };
        let priority = tc.is_critical_pod.then_some(2_000_000_000);
        let pod: Pod = serde_json::from_value(json!({
            "metadata": {"name": "foo", "namespace": "bar", "uid": "12345678"},
            "spec": {
                "priority": priority,
                "containers": [
                    {"name": "c1", "resources": c1},
                    {"name": "c2", "resources": c2},
                ]
            }
        }))
        .unwrap();
        let env = SwapEnvironment {
            behavior: SwapBehavior::from_config(tc.swap_behavior),
            swap_controller_available: !tc.swap_disabled_on_node,
            cgroup2_unified: tc.cgroup_v2,
            memory_capacity: MEMORY_CAPACITY as u64,
            swap_capacity: SWAP_CAPACITY as u64,
        };
        let r1 = gen(&env, &pod, 0);
        let r2 = gen(&env, &pod, 1);
        let name = tc.name;

        if tc.swap_disabled_on_node {
            // expectSwapDisabled
            for r in [&r1, &r2] {
                if tc.cgroup_v2 {
                    assert!(!r.unified.contains_key(CGROUP2_MAX_SWAP_FILENAME), "{name}");
                } else {
                    assert_eq!(r.memory_swap_limit_in_bytes, 0, "{name}");
                }
            }
            continue;
        }

        let expect_no_swap = |r: &v1::LinuxContainerResources| {
            if tc.cgroup_v2 {
                assert_eq!(r.unified[CGROUP2_MAX_SWAP_FILENAME], "0", "{name}");
            } else {
                assert_eq!(
                    r.memory_limit_in_bytes, r.memory_swap_limit_in_bytes,
                    "{name}"
                );
            }
        };
        if tc.is_critical_pod
            || !tc.cgroup_v2
            || (tc.swap_behavior == "LimitedSwap" && tc.qos != Burstable)
            || tc.swap_behavior != "LimitedSwap"
        {
            expect_no_swap(&r1);
            expect_no_swap(&r2);
            continue;
        }

        let c1_swap = calc_swap_for_burstable_pods(GI, MEMORY_CAPACITY, SWAP_CAPACITY).unwrap();
        let c2_swap = if !tc.add_container_without_requests && !tc.add_guaranteed_container {
            calc_swap_for_burstable_pods(2 * GI, MEMORY_CAPACITY, SWAP_CAPACITY).unwrap()
        } else {
            0
        };
        // expectSwap (cgroup v2 only reaches here)
        assert_eq!(
            r1.unified[CGROUP2_MAX_SWAP_FILENAME],
            c1_swap.to_string(),
            "{name}"
        );
        assert_eq!(
            r2.unified[CGROUP2_MAX_SWAP_FILENAME],
            c2_swap.to_string(),
            "{name}"
        );
    }
}

/// Without a swap environment (e.g. a non-Linux or unconfigured runtime) no
/// swap resource is set, as when `getSwapControllerAvailable` is false.
#[test]
fn no_environment_sets_no_swap_resources() {
    let pod: Pod = serde_json::from_value(json!({
        "metadata": {"name": "foo", "namespace": "bar"},
        "spec": {"containers": [{"name": "c1", "resources": requests("1Gi")}]}
    }))
    .unwrap();
    let c = &pod.spec.as_ref().unwrap().containers[0];
    let cfg = translate::container_config(
        &pod,
        c,
        "img",
        &HashMap::new(),
        &HashMap::new(),
        &HashMap::new(),
    )
    .unwrap();
    let r = cfg.linux.unwrap().resources.unwrap();
    assert_eq!(r.memory_swap_limit_in_bytes, 0);
    assert!(!r.unified.contains_key(CGROUP2_MAX_SWAP_FILENAME));
}
