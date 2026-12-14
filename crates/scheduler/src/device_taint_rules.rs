//! DeviceTaintRule patching for DRA ResourceSlices (`resource.k8s.io/v1alpha3`).
//!
//! Port of `staging/src/k8s.io/dynamic-resource-allocation/resourceslice/tracker/tracker.go`
//! (`applyPatches`): given the pod's ResourceSlices, append the taints of
//! every matching DeviceTaintRule to the matching devices. The scheduler's
//! dynamic-resources plugin calls this in PreFilter when the `DRADeviceTaintRules`
//! feature gate is on (the tracker's `EnableDeviceTaintRules` does the same).
//!
//! Semantics (matching upstream exactly):
//! - A nil `deviceSelector` (or a selector without a `device`) matches the
//!   rule against every device of the slice — the taint is appended to all of
//!   them. Note the v1alpha3 `types.go` doc comment on `DeviceTaintRuleSpec.DeviceSelector`
//!   says "without a selector, no devices are matched"; the upstream tests
//!   (`TestListPatchedResourceSlices`, the `"patch-all-slices"` case with
//!   `taintAllDevicesRule`, which has no selector) expect ALL devices to match,
//!   and the tracker code confirms it. The doc comment is stale; the port
//!   follows the code and the tests.
//! - A `driver` mismatch skips the rule entirely (no taints, no device changes).
//! - A `pool` mismatch skips the rule entirely.
//! - A `device` mismatch skips that device only.
//! - Slices are cloned only when at least one taint is appended (upstream
//!   defers the DeepCopy to the point of first mutation).

use kubernetes_rs_common::resources::devicetaintrule::DeviceTaintRule;
use kubernetes_rs_common::resources::dra::ResourceSlice;

/// Append every matching DeviceTaintRule's taint to the devices of `slice`.
///
/// Returns the patched slice. When no rule applies, the patched slice is
/// equal to the input (a clone is still returned to keep the signature
/// simple; upstream returns the same object in that case).
pub fn apply_device_taint_rules(slice: &ResourceSlice, rules: &[DeviceTaintRule]) -> ResourceSlice {
    let mut patched: Option<ResourceSlice> = None;
    for rule in rules {
        let device_selector = rule.spec.device_selector.as_ref();
        let mut device_name: Option<&str> = None;
        if let Some(sel) = device_selector {
            if let Some(driver) = &sel.driver {
                if driver != &slice.spec.driver {
                    continue;
                }
            }
            if let Some(pool) = &sel.pool {
                if pool != &slice.spec.pool.name {
                    continue;
                }
            }
            device_name = sel.device.as_deref();
        }
        for (d_index, device) in slice.spec.devices.iter().enumerate() {
            if let Some(name) = device_name {
                if name != device.name {
                    continue;
                }
            }
            let p = patched.get_or_insert_with(|| slice.clone());
            p.spec.devices[d_index].taints.push(rule.spec.taint.clone());
        }
    }
    patched.unwrap_or_else(|| slice.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slice(driver: &str, pool: &str, devices: &[&str]) -> ResourceSlice {
        let mut slice: ResourceSlice = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "s"},
            "spec": {
                "driver": driver,
                "pool": {"name": pool, "generation": 1, "resourceSliceCount": 1},
                "devices": devices.iter().map(|d| serde_json::json!({"name": d})).collect::<Vec<_>>(),
            },
        }))
        .unwrap();
        // Name the pool deterministically for assertions.
        slice.spec.pool.name = pool.to_string();
        slice
    }

    fn rule(device_selector: Option<serde_json::Value>) -> DeviceTaintRule {
        let mut spec = serde_json::json!({
            "taint": {"key": "example.com/tainted", "effect": "NoExecute"},
        });
        if let Some(ds) = device_selector {
            spec["deviceSelector"] = ds;
        }
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": "rule"},
            "spec": spec,
        }))
        .unwrap()
    }

    #[test]
    fn no_rules_leaves_slice_unchanged() {
        let s = slice("d", "p", &["dev0", "dev1"]);
        let patched = apply_device_taint_rules(&s, &[]);
        assert_eq!(patched, s);
    }

    #[test]
    fn nil_selector_taints_all_devices() {
        let s = slice("d", "p", &["dev0", "dev1"]);
        let patched = apply_device_taint_rules(&s, &[rule(None)]);
        assert_eq!(patched.spec.devices.len(), 2);
        for d in &patched.spec.devices {
            assert_eq!(d.taints.len(), 1);
            assert_eq!(d.taints[0].key, "example.com/tainted");
        }
    }

    #[test]
    fn driver_mismatch_skips_rule() {
        let s = slice("d", "p", &["dev0"]);
        let patched =
            apply_device_taint_rules(&s, &[rule(Some(serde_json::json!({"driver": "other"})))]);
        assert!(patched.spec.devices[0].taints.is_empty());
    }

    #[test]
    fn pool_mismatch_skips_rule() {
        let s = slice("d", "p", &["dev0"]);
        let patched =
            apply_device_taint_rules(&s, &[rule(Some(serde_json::json!({"pool": "other"})))]);
        assert!(patched.spec.devices[0].taints.is_empty());
    }

    #[test]
    fn device_mismatch_taints_only_named_device() {
        let s = slice("d", "p", &["dev0", "dev1"]);
        let patched =
            apply_device_taint_rules(&s, &[rule(Some(serde_json::json!({"device": "dev1"})))]);
        assert!(patched.spec.devices[0].taints.is_empty());
        assert_eq!(patched.spec.devices[1].taints.len(), 1);
    }

    #[test]
    fn multiple_rules_append_in_order() {
        let s = slice("d", "p", &["dev0"]);
        let r1 = serde_json::from_value::<DeviceTaintRule>(serde_json::json!({
            "metadata": {"name": "r1"},
            "spec": {"taint": {"key": "k1"}},
        }))
        .unwrap();
        let r2 = serde_json::from_value::<DeviceTaintRule>(serde_json::json!({
            "metadata": {"name": "r2"},
            "spec": {"taint": {"key": "k2"}},
        }))
        .unwrap();
        let patched = apply_device_taint_rules(&s, &[r1, r2]);
        let keys: Vec<&str> = patched.spec.devices[0]
            .taints
            .iter()
            .map(|t| t.key.as_str())
            .collect();
        assert_eq!(keys, vec!["k1", "k2"]);
    }

    #[test]
    fn empty_device_list_is_fine() {
        let s = slice("d", "p", &[]);
        let patched = apply_device_taint_rules(&s, &[rule(None)]);
        assert!(patched.spec.devices.is_empty());
    }

    #[test]
    fn does_not_mutate_input_or_existing_taints() {
        let mut s = slice("d", "p", &["dev0"]);
        s.spec.devices[0]
            .taints
            .push(kubernetes_rs_common::resources::dra::DeviceTaint {
                key: "existing".to_string(),
                value: None,
                effect: None,
                time_added: None,
            });
        let input = s.clone();
        let patched = apply_device_taint_rules(&s, &[rule(None)]);
        assert_eq!(s, input, "input must not be mutated");
        assert_eq!(patched.spec.devices[0].taints.len(), 2);
        assert_eq!(patched.spec.devices[0].taints[0].key, "existing");
        assert_eq!(patched.spec.devices[0].taints[1].key, "example.com/tainted");
    }
}
