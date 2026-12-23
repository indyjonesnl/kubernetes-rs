//! `TestGetHugepageLimitsFromResources`
//! (`pkg/kubelet/kuberuntime/kuberuntime_container_linux_test.go:532-830`),
//! with the host page sizes passed in.

use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_common::resources::pod::{Container, Pod};
use kubernetes_rs_kubelet_runtime::hugepages::{hugepage_limits, page_sizes_from_file_names};
use serde_json::{json, Value};

/// The `(2MB, 1GB)` limits of a container limiting `container`, in a pod
/// limiting `pod` at pod level.
fn limits(pod: Value, container: Value) -> (u64, u64) {
    let container: Container = serde_json::from_value(
        json!({"name": "c", "image": "i", "resources": {"limits": container}}),
    )
    .unwrap();
    let mut spec = json!({"containers": []});
    if !pod.is_null() {
        spec["resources"] = json!({"limits": pod});
    }
    let pod: Pod =
        serde_json::from_value(json!({"metadata": {"name": "p"}, "spec": spec})).unwrap();
    let got = hugepage_limits(&pod, &container, &["2MB".to_string(), "1GB".to_string()]);
    let sizes: Vec<&str> = got.iter().map(|l| l.page_size.as_str()).collect();
    assert_eq!(sizes, ["2MB", "1GB"]);
    (got[0].limit, got[1].limit)
}

const MI: u64 = 1 << 20;
const GI: u64 = 1 << 30;

#[test]
fn hugepage_limits_of_a_container() {
    let none = Value::Null;
    let of = |c: Value| limits(none.clone(), c);
    assert_eq!(of(json!({"hugepages-2Mi": "2Mi"})), (2 * MI, 0));
    assert_eq!(of(json!({"hugepages-1Gi": "2Gi"})), (0, 2 * GI));
    // "2MB" / "1GB" are not quantities: skipped.
    assert_eq!(of(json!({"hugepages-2MB": "2Mi"})), (0, 0));
    assert_eq!(of(json!({"hugepages-1GB": "2Gi"})), (0, 0));
    assert_eq!(
        of(json!({"hugepages-2Mi": "2Mi", "hugepages-1Gi": "2Gi"})),
        (2 * MI, 2 * GI)
    );
    assert_eq!(of(json!({"memory": "1Gi"})), (0, 0));
}

#[test]
#[serial_test::serial]
fn pod_level_hugepage_limits_apply_unless_the_container_has_its_own() {
    let pod = json!({"hugepages-2Mi": "4Mi", "hugepages-1Gi": "4Gi"});
    assert_eq!(limits(pod.clone(), json!({})), (4 * MI, 4 * GI));
    assert_eq!(
        limits(pod.clone(), json!({"hugepages-2Mi": "2Mi"})),
        (2 * MI, 4 * GI)
    );
    assert_eq!(
        limits(pod, json!({"hugepages-2Mi": "2Mi", "hugepages-1Gi": "2Gi"})),
        (2 * MI, 2 * GI)
    );
}

#[test]
#[serial_test::serial]
fn pod_level_hugepage_limits_are_ignored_with_the_gate_off() {
    let _gate = with_feature(Feature::PodLevelResources, false);
    let pod = json!({"hugepages-2Mi": "4Mi", "hugepages-1Gi": "4Gi"});
    assert_eq!(limits(pod, json!({"hugepages-2Mi": "2Mi"})), (2 * MI, 0));
}

#[test]
fn page_sizes_are_named_after_the_sysfs_directories() {
    let names = [
        "hugepages-64kB",
        "hugepages-2048kB",
        "hugepages-1048576kB",
        "hugepages-2048MB",
        "other",
    ]
    .map(String::from);
    assert_eq!(page_sizes_from_file_names(&names), ["64KB", "2MB", "1GB"]);
}
