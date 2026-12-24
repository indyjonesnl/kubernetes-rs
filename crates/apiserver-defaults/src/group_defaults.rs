//! `SetObjectDefaults_*` (pkg/apis/*/v1/zz_generated.defaults.go) of the
//! kinds that are defaulted both by their registry strategy and after a patch,
//! which `kubernetes-rs-apiserver-admission` does below the handler crates.

use kubernetes_rs_common::feature_gates::{enabled, Feature};
use kubernetes_rs_common::resources::csi::{FSGroupPolicy, VolumeLifecycleMode};
use kubernetes_rs_common::resources::devicetaintrule::DeviceTaintRule;
use kubernetes_rs_common::resources::endpointslice::EndpointSlice;
use kubernetes_rs_common::resources::volume::{PersistentVolumeReclaimPolicy, VolumeBindingMode};
use kubernetes_rs_common::resources::{
    CSIDriver, HPAScalingPolicy, HPAScalingRules, HorizontalPodAutoscaler, MetricSpec,
    MetricTarget, PriorityClass, ResourceMetricSource, StorageClass,
};

/// `autoscaling.DefaultCPUUtilization` (pkg/apis/autoscaling/annotations.go:34).
const DEFAULT_CPU_UTILIZATION: i32 = 80;

fn default_scale_up_rules() -> HPAScalingRules {
    // defaultHPAScaleUpRules (pkg/apis/autoscaling/v2/defaults.go:30-47).
    HPAScalingRules {
        stabilization_window_seconds: Some(0),
        select_policy: Some("Max".to_string()),
        policies: Some(vec![
            HPAScalingPolicy {
                policy_type: "Pods".to_string(),
                value: 4,
                period_seconds: 15,
            },
            HPAScalingPolicy {
                policy_type: "Percent".to_string(),
                value: 100,
                period_seconds: 15,
            },
        ]),
        tolerance: None,
    }
}

fn default_scale_down_rules() -> HPAScalingRules {
    // defaultHPAScaleDownRules (defaults.go:48-62): the stabilization window
    // stays unset, the controller's flag supplies it.
    HPAScalingRules {
        stabilization_window_seconds: None,
        select_policy: Some("Max".to_string()),
        policies: Some(vec![HPAScalingPolicy {
            policy_type: "Percent".to_string(),
            value: 100,
            period_seconds: 15,
        }]),
        tolerance: None,
    }
}

/// `copyHPAScalingRules` (defaults.go:121-137): every non-nil field of `from`
/// overrides the default in `to`.
fn copy_scaling_rules(from: Option<&HPAScalingRules>, mut to: HPAScalingRules) -> HPAScalingRules {
    let Some(from) = from else { return to };
    if from.select_policy.is_some() {
        to.select_policy = from.select_policy.clone();
    }
    if from.stabilization_window_seconds.is_some() {
        to.stabilization_window_seconds = from.stabilization_window_seconds;
    }
    if from.policies.is_some() {
        to.policies = from.policies.clone();
    }
    if from.tolerance.is_some() {
        to.tolerance = from.tolerance.clone();
    }
    to
}

/// The autoscaling/v2 defaulting a decoded HorizontalPodAutoscaler goes
/// through: `SetDefaults_HorizontalPodAutoscaler`
/// (pkg/apis/autoscaling/v2/defaults.go:64-100). Runs on create and update.
pub fn apply_horizontal_pod_autoscaler_defaults(hpa: &mut HorizontalPodAutoscaler) {
    // The stored version, whichever one the request was written in
    // (`autoscaling/v1` bodies are converted onto it, #2100).
    hpa.type_meta.api_version = "autoscaling/v2".to_string();
    hpa.type_meta.kind = "HorizontalPodAutoscaler".to_string();
    let spec = &mut hpa.spec;
    spec.min_replicas.get_or_insert(1);

    if spec.metrics.as_ref().is_none_or(|m| m.is_empty()) {
        spec.metrics = Some(vec![MetricSpec {
            metric_type: "Resource".to_string(),
            resource: Some(ResourceMetricSource {
                name: "cpu".to_string(),
                target: MetricTarget {
                    target_type: "Utilization".to_string(),
                    value: None,
                    average_value: None,
                    average_utilization: Some(DEFAULT_CPU_UTILIZATION),
                },
            }),
            pods: None,
            object: None,
            external: None,
            container_resource: None,
        }]);
    }

    // SetDefaults_HorizontalPodAutoscalerBehavior: a behavior with any rule
    // gets both directions fully populated.
    if let Some(behavior) = spec.behavior.as_mut() {
        behavior.scale_up = Some(copy_scaling_rules(
            behavior.scale_up.as_ref(),
            default_scale_up_rules(),
        ));
        behavior.scale_down = Some(copy_scaling_rules(
            behavior.scale_down.as_ref(),
            default_scale_down_rules(),
        ));
    }
}

/// The v1 defaulting a decoded EndpointSlice goes through:
/// `SetDefaults_EndpointPort` (pkg/apis/discovery/v1/defaults.go) — a port
/// has a name, empty by default, and without a protocol is TCP.
pub fn apply_endpoint_slice_defaults(slice: &mut EndpointSlice) {
    for port in &mut slice.ports {
        port.name.get_or_insert_default();
        if port.protocol.is_empty() {
            port.protocol = "TCP".to_string();
        }
    }
}

/// The v1 defaulting a decoded PriorityClass goes through:
/// `SetDefaults_PriorityClass` (pkg/apis/scheduling/v1/defaults.go).
pub fn apply_priority_class_defaults(pc: &mut PriorityClass) {
    if pc.preemption_policy.is_none() {
        pc.preemption_policy = Some("PreemptLowerPriority".to_string());
    }
}

/// The v1 defaulting a decoded StorageClass goes through:
/// `SetDefaults_StorageClass` (pkg/apis/storage/v1/defaults.go:31-41).
pub fn apply_storage_class_defaults(sc: &mut StorageClass) {
    if sc.reclaim_policy.is_none() {
        sc.reclaim_policy = Some(PersistentVolumeReclaimPolicy::Delete);
    }
    if sc.volume_binding_mode.is_none() {
        sc.volume_binding_mode = Some(VolumeBindingMode::Immediate);
    }
}

/// `SetObjectDefaults_VolumeAttachment`
/// (pkg/apis/storage/v1/zz_generated.defaults.go:66-114).
pub fn apply_volume_attachment_defaults(
    va: &mut kubernetes_rs_common::resources::VolumeAttachment,
) {
    if let Some(inline) = va.spec.source.inline_volume_spec.as_mut() {
        crate::defaults::default_persistent_volume_sources(inline);
    }
}

/// The v1 defaulting a decoded CSIDriver goes through: `SetDefaults_CSIDriver`
/// (pkg/apis/storage/v1/defaults.go:43-71). Runs on create and update.
pub fn apply_csi_driver_defaults(driver: &mut CSIDriver) {
    let s = &mut driver.spec;
    s.attach_required.get_or_insert(true);
    s.pod_info_on_mount.get_or_insert(false);
    s.storage_capacity.get_or_insert(false);
    s.fs_group_policy
        .get_or_insert(FSGroupPolicy::ReadWriteOnceWithFSType);
    if s.volume_lifecycle_modes
        .as_ref()
        .is_none_or(|v| v.is_empty())
    {
        s.volume_lifecycle_modes = Some(vec![VolumeLifecycleMode::Persistent]);
    }
    s.requires_republish.get_or_insert(false);
    if enabled(Feature::SELinuxMountReadWriteOncePod) {
        s.se_linux_mount.get_or_insert(false);
    }
}

/// The v1alpha3 defaulting a decoded DeviceTaintRule goes through:
/// `SetDefaults_DeviceTaint` (`pkg/apis/resource/v1alpha3/defaults.go:31-35`)
/// sets `timeAdded` to the current time truncated to the second.
pub fn apply_device_taint_rule_defaults(rule: &mut DeviceTaintRule) {
    if rule.spec.taint.time_added.is_none() {
        let now = chrono::Utc::now();
        rule.spec.taint.time_added = chrono::DateTime::from_timestamp(now.timestamp(), 0);
    }
}

/// `SetDefaults_HorizontalPodAutoscaler` of `autoscaling/v1`
/// (pkg/apis/autoscaling/v1/defaults.go), on the JSON: there is no typed v1
/// object. The CPU utilization default is part of the conversion.
pub fn apply_horizontal_pod_autoscaler_v1_defaults(object: &mut serde_json::Value) {
    if let Some(spec) = object["spec"].as_object_mut() {
        let min_replicas = spec.entry("minReplicas").or_insert(serde_json::Value::Null);
        if min_replicas.is_null() {
            *min_replicas = 1.into();
        }
    }
}
