//! ResourceSlice (resource.k8s.io / DRA) validation — port of upstream
//! Kubernetes `pkg/apis/resource/validation/validation.go::ValidateResourceSlice`
//! (release-1.35).
//!
//! CEL compilation is not involved: `ResourceSlice` has no expressions.
//! ObjectMeta is validated separately.

use crate::csinode::validate_csi_driver_name;
use crate::field::{BadValue, Error, ErrorList, Path};
use crate::metav1::{
    is_dns1123_label, is_dns1123_subdomain, is_valid_label_value, regex_error, validate_label_name,
};
use crate::pod::validate_node_selector;
use crate::resourceclaim::too_many_max_items;
use kubernetes_rs_resources::dra::{
    CapacityRequestPolicy, CapacityRequestPolicyRange, CounterSet, Device, DeviceAttribute,
    DeviceCapacity, DeviceCounterConsumption, DeviceTaint, DeviceTaintEffect,
};
use kubernetes_rs_resources::pod::{NodeSelector, NodeSelectorRequirement};
use kubernetes_rs_resources::{ResourceSlice, ResourceSliceSpec};
use kubernetes_rs_types::quantity::Quantity;
use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;

/// Port of upstream `validateNodeName` (resource/validation): node names use
/// `corevalidation.ValidateNodeName`, which is `NameIsDNSSubdomain` — a
/// DNS-1123 subdomain.
fn validate_node_name(name: &str, fld_path: &Path) -> ErrorList {
    is_dns1123_subdomain(name)
        .into_iter()
        .map(|msg| Error::invalid(fld_path, name.to_string(), msg))
        .collect()
}

const POOL_NAME_MAX_LENGTH: usize = 253;
/// Upstream `resource.DeviceTaintsMaxLength` (`pkg/apis/resource/types.go:614`).
const DEVICE_TAINTS_MAX_LENGTH: usize = 16;
/// Upstream `resource.ResourceSliceMaxDeviceCounterConsumptionsPerDevice`
/// (`pkg/apis/resource/types.go:268`).
const MAX_COUNTER_CONSUMPTIONS_PER_DEVICE: usize = 2;
/// Upstream `resource.ResourceSliceMaxCountersPerCounterSet` and
/// `...PerDeviceCounterConsumption` (`pkg/apis/resource/types.go:263,272`).
const MAX_COUNTERS_PER_SET: usize = 32;
/// The effects `validDeviceTaintEffects` holds
/// (`pkg/apis/resource/validation/validation.go:1389`).
const DEVICE_TAINT_EFFECTS: &[&str] = &["NoExecute", "NoSchedule", "None"];
const RESOURCE_SLICE_MAX_DEVICES: usize = 128;
/// `ResourceSliceMaxCounterSets` (`pkg/apis/resource/types.go:259`).
const RESOURCE_SLICE_MAX_COUNTER_SETS: usize = 8;
/// `ResourceSliceMaxDevicesWithTaintsOrConsumesCounters` (`types.go:252`).
const RESOURCE_SLICE_MAX_DEVICES_WITH_TAINTS_OR_COUNTERS: usize = 64;
/// `ResourceSliceMaxAttributesAndCapacitiesPerDevice` (`types.go:549`).
const MAX_ATTRIBUTES_AND_CAPACITIES_PER_DEVICE: usize = 32;
/// `DeviceMaxDomainLength`, `DeviceMaxIDLength` and
/// `DeviceAttributeMaxValueLength` (`types.go:573-611`).
const DEVICE_MAX_DOMAIN_LENGTH: usize = 63;
const DEVICE_MAX_ID_LENGTH: usize = 32;
const DEVICE_ATTRIBUTE_MAX_VALUE_LENGTH: usize = 64;
/// `attributeAndCapacityMaxKeyLength` (`validation.go:79`).
const ATTRIBUTE_AND_CAPACITY_MAX_KEY_LENGTH: usize =
    DEVICE_MAX_DOMAIN_LENGTH + 1 + DEVICE_MAX_ID_LENGTH;
/// `validation.DNS1123LabelMaxLength`, the counter key truncation length.
const COUNTER_MAX_KEY_LENGTH: usize = 63;

/// `semverRe` (`validation.go:887-905`), with ASCII digits as Go's `\d`.
static SEMVER_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(concat!(
        r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)",
        r"(-(0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)",
        r"(\.(0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*))*)?",
        r"(\+[0-9a-zA-Z-]+(\.[0-9a-zA-Z-]+)*)?$",
    ))
    .expect("semver regex")
});

/// Validate a `ResourceSlice` on create. Mirrors upstream
/// `ValidateResourceSlice` (minus ObjectMeta).
pub fn validate_resource_slice(slice: &ResourceSlice) -> ErrorList {
    validate_resource_slice_spec(&slice.spec, None, &Path::new("spec"))
}

/// Validate a `ResourceSlice` on update. Mirrors upstream
/// `ValidateResourceSliceUpdate`.
pub fn validate_resource_slice_update(new: &ResourceSlice, old: &ResourceSlice) -> ErrorList {
    validate_resource_slice_spec(&new.spec, Some(&old.spec), &Path::new("spec"))
}

/// `validateResourceSliceSpec` (`validation.go:649-730`).
fn validate_resource_slice_spec(
    spec: &ResourceSliceSpec,
    old_spec: Option<&ResourceSliceSpec>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    // driver — CSI driver name (upstream `validateDriverName` =
    // `corevalidation.ValidateCSIDriverName`): required, ≤63 chars, DNS-1123
    // subdomain when lowercased.
    let driver_path = fld_path.child("driver");
    errs.extend(validate_csi_driver_name(&spec.driver, &driver_path));

    // pool.
    let pool_path = fld_path.child("pool");
    errs.extend(validate_pool_name(
        &spec.pool.name,
        &pool_path.child("name"),
    ));
    if spec.pool.resource_slice_count <= 0 {
        errs.push(Error::invalid(
            &pool_path.child("resourceSliceCount"),
            spec.pool.resource_slice_count,
            "must be greater than zero",
        ));
    }
    if spec.pool.generation < 0 {
        errs.push(Error::invalid(
            &pool_path.child("generation"),
            spec.pool.generation,
            "must be greater than or equal to zero",
        ));
    }

    // `pool.name`, `driver` and `nodeName` are immutable.
    if let Some(old) = old_spec {
        if spec.pool.name != old.pool.name {
            errs.push(Error::invalid(
                &pool_path.child("name"),
                spec.pool.name.clone(),
                "field is immutable",
            ));
        }
        if spec.driver != old.driver {
            errs.push(Error::invalid(
                &driver_path,
                spec.driver.clone(),
                "field is immutable",
            ));
        }
        if spec.node_name != old.node_name {
            errs.push(Error::invalid(
                &fld_path.child("nodeName"),
                spec.node_name.clone().unwrap_or_default(),
                "field is immutable",
            ));
        }
    }

    // Exactly one of nodeName / nodeSelector / allNodes / perDeviceNodeSelection.
    let mut set_fields: Vec<&str> = Vec::new();
    if let Some(node_name) = &spec.node_name {
        if node_name.is_empty() {
            errs.push(Error::invalid(
                &fld_path.child("nodeName"),
                String::new(),
                "must be either unset or set to a non-empty string",
            ));
        } else {
            set_fields.push("`nodeName`");
            errs.extend(validate_node_name(node_name, &fld_path.child("nodeName")));
        }
    }
    if let Some(selector) = &spec.node_selector {
        set_fields.push("`nodeSelector`");
        let path = fld_path.child("nodeSelector");
        errs.extend(validate_node_selector(selector, &path));
        // One term simplifies merging the selectors of different slices.
        if selector.node_selector_terms.len() != 1 {
            errs.push(Error::invalid(
                &path.child("nodeSelectorTerms"),
                node_selector_terms_bad_value(selector),
                "must have exactly one node selector term",
            ));
        }
    }
    if let Some(all_nodes) = spec.all_nodes {
        if all_nodes {
            set_fields.push("`allNodes`");
        } else {
            errs.push(Error::invalid(
                &fld_path.child("allNodes"),
                false,
                "must be either unset or set to true",
            ));
        }
    }
    if let Some(per_device) = spec.per_device_node_selection {
        if per_device {
            set_fields.push("`perDeviceNodeSelection`");
        } else {
            errs.push(Error::invalid(
                &fld_path.child("perDeviceNodeSelection"),
                false,
                "must be either unset or set to true",
            ));
        }
    }
    if set_fields.is_empty() {
        errs.push(Error::required(
            fld_path,
            "exactly one of `nodeName`, `nodeSelector`, `allNodes`, `perDeviceNodeSelection` is required",
        ));
    } else if set_fields.len() > 1 {
        errs.push(Error::invalid(
            fld_path,
            format!("{{{}}}", set_fields.join(", ")),
            "exactly one of `nodeName`, `nodeSelector`, `allNodes`, `perDeviceNodeSelection` is required, but multiple fields are set",
        ));
    }

    // Presence, not length (`!= nil`): an explicit `[]` counts.
    if spec.shared_counters.is_present() && spec.devices.is_present() {
        errs.push(Error::invalid(
            fld_path,
            String::new(),
            "only one of `sharedCounters` or `devices` is allowed",
        ));
    }

    // devices (`validateSet`, :1193-1220: the size check short-circuits).
    let devices_path = fld_path.child("devices");
    let has_taints_or_counters = spec
        .devices
        .iter()
        .any(|d| !d.taints.is_empty() || !d.consumes_counters.is_empty());
    let max_devices = if has_taints_or_counters {
        RESOURCE_SLICE_MAX_DEVICES_WITH_TAINTS_OR_COUNTERS
    } else {
        RESOURCE_SLICE_MAX_DEVICES
    };
    if spec.devices.len() > max_devices {
        errs.push(too_many_max_items(
            &devices_path,
            spec.devices.len(),
            max_devices,
        ));
    } else {
        for (i, device) in spec.devices.iter().enumerate() {
            let old_device =
                old_spec.and_then(|o| o.devices.iter().find(|d| d.name == device.name));
            errs.extend(validate_device(
                device,
                old_device,
                &devices_path.index(i),
                spec.per_device_node_selection == Some(true),
            ));
        }
        let mut seen: HashSet<&str> = HashSet::new();
        for (i, device) in spec.devices.iter().enumerate() {
            if !seen.insert(device.name.as_str()) {
                errs.push(Error::duplicate(
                    &devices_path.index(i),
                    device.name.clone(),
                ));
            }
        }
    }

    // sharedCounters (upstream `validateResourceSliceSpec` runs `validateSet`
    // over them with `validateCounterSet`, validation.go:723-727). The size
    // check short-circuits (`validateSet`, :1198-1204).
    let shared_path = fld_path.child("sharedCounters");
    if spec.shared_counters.len() > RESOURCE_SLICE_MAX_COUNTER_SETS {
        errs.push(too_many_max_items(
            &shared_path,
            spec.shared_counters.len(),
            RESOURCE_SLICE_MAX_COUNTER_SETS,
        ));
        return errs;
    }
    for (i, set) in spec.shared_counters.iter().enumerate() {
        errs.extend(validate_counter_set(set, &shared_path.index(i)));
    }
    let mut seen_sets: HashSet<&str> = HashSet::new();
    for (i, set) in spec.shared_counters.iter().enumerate() {
        if !seen_sets.insert(set.name.as_str()) {
            errs.push(Error::duplicate(&shared_path.index(i), set.name.clone()));
        }
    }

    errs
}

/// Port of upstream `validateDevice`
/// (`pkg/apis/resource/validation/validation.go:801-870`).
fn validate_device(
    device: &Device,
    old_device: Option<&Device>,
    fld_path: &Path,
    per_device_node_selection: bool,
) -> ErrorList {
    let mut errs = validate_device_name(&device.name, &fld_path.child("name"));

    let count = device.attributes.as_ref().map_or(0, BTreeMap::len)
        + device.capacity.as_ref().map_or(0, BTreeMap::len);
    if count > MAX_ATTRIBUTES_AND_CAPACITIES_PER_DEVICE {
        errs.push(Error::invalid(
            fld_path,
            BadValue::I64(count as i64),
            format!(
                "the total number of attributes and capacities must not exceed {MAX_ATTRIBUTES_AND_CAPACITIES_PER_DEVICE}"
            ),
        ));
    }

    let attributes_path = fld_path.child("attributes");
    for (key, attribute) in device.attributes.iter().flatten() {
        let key_path = attributes_path.key(truncate_if_too_long(
            key,
            ATTRIBUTE_AND_CAPACITY_MAX_KEY_LENGTH,
        ));
        errs.extend(validate_qualified_name(key, &key_path));
        errs.extend(validate_device_attribute(attribute, &key_path));
    }

    let allow_multiple = device.allow_multiple_allocations == Some(true);
    let capacity_path = fld_path.child("capacity");
    for (key, cap) in device.capacity.iter().flatten() {
        let key_path = capacity_path.key(truncate_if_too_long(
            key,
            ATTRIBUTE_AND_CAPACITY_MAX_KEY_LENGTH,
        ));
        errs.extend(validate_qualified_name(key, &key_path));
        if allow_multiple {
            errs.extend(validate_multi_allocatable_device_capacity(cap, &key_path));
        } else {
            errs.extend(validate_single_allocatable_device_capacity(cap, &key_path));
        }
    }

    // Unchanged taints are not validated again.
    if old_device.is_none_or(|old| old.taints != device.taints) {
        let taints_path = fld_path.child("taints");
        if device.taints.len() > DEVICE_TAINTS_MAX_LENGTH {
            errs.push(too_many_max_items(
                &taints_path,
                device.taints.len(),
                DEVICE_TAINTS_MAX_LENGTH,
            ));
        } else {
            for (i, taint) in device.taints.iter().enumerate() {
                errs.extend(validate_device_taint(taint, None, &taints_path.index(i)));
            }
        }
    }

    let consumes_path = fld_path.child("consumesCounters");
    if device.consumes_counters.len() > MAX_COUNTER_CONSUMPTIONS_PER_DEVICE {
        errs.push(too_many_max_items(
            &consumes_path,
            device.consumes_counters.len(),
            MAX_COUNTER_CONSUMPTIONS_PER_DEVICE,
        ));
    } else {
        for (i, consumption) in device.consumes_counters.iter().enumerate() {
            errs.extend(validate_device_counter_consumption(
                consumption,
                &consumes_path.index(i),
            ));
        }
        // Upstream keys the set on `counterSet` (validation.go:830-833).
        let mut seen: HashSet<&str> = HashSet::new();
        for (i, consumption) in device.consumes_counters.iter().enumerate() {
            if !seen.insert(consumption.counter_set.as_str()) {
                errs.push(Error::duplicate(
                    &consumes_path.index(i),
                    consumption.counter_set.clone(),
                ));
            }
        }
    }

    errs.extend(validate_device_node_selection(
        device,
        fld_path,
        per_device_node_selection,
    ));

    errs.extend(validate_device_binding_parameters(
        &device.binding_conditions,
        &device.binding_failure_conditions,
        fld_path,
    ));

    errs
}

/// Upstream `CapacityRequestPolicyDiscreteMaxOptions`
/// (`pkg/apis/resource/types.go:466`).
const CAPACITY_REQUEST_POLICY_DISCRETE_MAX_OPTIONS: usize = 10;

fn q(s: &str) -> Option<Quantity> {
    Quantity::parse(s).ok()
}

/// Port of `validateMultiAllocatableDeviceCapacity` (`validation.go:956-964`).
pub fn validate_multi_allocatable_device_capacity(
    cap: &DeviceCapacity,
    fld_path: &Path,
) -> ErrorList {
    let mut errs = ErrorList::new();
    if let Some(policy) = &cap.request_policy {
        if let Some(max) = q(&cap.value) {
            errs.extend(validate_request_policy(
                &max,
                policy,
                &fld_path.child("requestPolicy"),
            ));
        }
    }
    errs
}

/// Port of `validateSingleAllocatableDeviceCapacity` (`validation.go:966-973`).
fn validate_single_allocatable_device_capacity(cap: &DeviceCapacity, fld_path: &Path) -> ErrorList {
    let mut errs = ErrorList::new();
    if cap.request_policy.is_some() {
        errs.push(Error::forbidden(
            &fld_path.child("requestPolicy"),
            "allowMultipleAllocations must be true",
        ));
    }
    errs
}

/// Port of `validateRequestPolicy` (`validation.go:975-984`).
fn validate_request_policy(
    max_capacity: &Quantity,
    policy: &CapacityRequestPolicy,
    fld_path: &Path,
) -> ErrorList {
    let mut errs = ErrorList::new();
    if !policy.valid_values.is_empty() && policy.valid_range.is_some() {
        errs.push(Error::forbidden(
            fld_path,
            r#"exactly one policy can be specified, cannot specify "validValues" and "validRange" at the same time"#,
        ));
    } else {
        errs.extend(validate_valid_request_values(
            max_capacity,
            policy,
            fld_path,
        ));
    }
    errs
}

/// Port of `validateValidRequestValues` (`validation.go:986-1004`).
fn validate_valid_request_values(
    max_capacity: &Quantity,
    policy: &CapacityRequestPolicy,
    fld_path: &Path,
) -> ErrorList {
    let mut errs = ErrorList::new();
    if !policy.valid_values.is_empty() {
        match policy.default.as_deref().and_then(q) {
            None => errs.push(Error::required(
                &fld_path.child("default"),
                "required when validValues is defined",
            )),
            Some(default) => errs.extend(validate_request_policy_valid_values(
                &default,
                max_capacity,
                &policy.valid_values,
                &fld_path.child("validValues"),
            )),
        }
    } else if let Some(range) = &policy.valid_range {
        match policy.default.as_deref().and_then(q) {
            None => errs.push(Error::required(
                &fld_path.child("default"),
                "required when validRange is defined",
            )),
            Some(default) => errs.extend(validate_request_policy_range(
                &default,
                max_capacity,
                range,
                &fld_path.child("validRange"),
            )),
        }
    }
    errs
}

/// Port of `validateRequestPolicyValidValues` (`validation.go:1006-1033`),
/// including the `validateSet` size short-circuit (`validation.go:1193-1203`)
/// and the `quantityKey` duplicate check (`:1232`).
fn validate_request_policy_valid_values(
    default: &Quantity,
    max_capacity: &Quantity,
    valid_values: &[String],
    fld_path: &Path,
) -> ErrorList {
    let mut errs = ErrorList::new();
    let vals: Vec<Quantity> = valid_values.iter().filter_map(|v| q(v)).collect();
    for i in 0..vals.len().saturating_sub(1) {
        if vals[i].cmp_value(&vals[i + 1]) == std::cmp::Ordering::Greater {
            errs.push(Error::invalid(
                &fld_path.index(i + 1),
                vals[i + 1].canonical_string(),
                "values must be sorted in ascending order",
            ));
        }
    }
    if vals.len() > CAPACITY_REQUEST_POLICY_DISCRETE_MAX_OPTIONS {
        errs.push(too_many_max_items(
            fld_path,
            vals.len(),
            CAPACITY_REQUEST_POLICY_DISCRETE_MAX_OPTIONS,
        ));
        return errs;
    }
    let mut found_default = false;
    let mut seen: HashSet<i128> = HashSet::new();
    for (i, option) in vals.iter().enumerate() {
        let ip = fld_path.index(i);
        if option.cmp_value(max_capacity) == std::cmp::Ordering::Greater {
            errs.push(Error::invalid(
                &ip,
                option.canonical_string(),
                format!(
                    "option is larger than capacity value: {}",
                    max_capacity.canonical_string()
                ),
            ));
        }
        if option.cmp_value(default) == std::cmp::Ordering::Equal {
            found_default = true;
        }
    }
    for (i, option) in vals.iter().enumerate() {
        let key = option.value();
        if !seen.insert(key) {
            errs.push(Error::duplicate(&fld_path.index(i), key.to_string()));
        }
    }
    if !found_default {
        errs.push(Error::invalid(
            fld_path,
            default.canonical_string(),
            "default value is not valid according to the requestPolicy",
        ));
    }
    errs
}

/// Port of `validateRequestPolicyRange` (`validation.go:1035-1075`).
fn validate_request_policy_range(
    default: &Quantity,
    max_capacity: &Quantity,
    range: &CapacityRequestPolicyRange,
    fld_path: &Path,
) -> ErrorList {
    use std::cmp::Ordering::Greater;
    let mut errs = ErrorList::new();
    let Some(min) = range.min.as_deref().and_then(q) else {
        errs.push(Error::required(
            &fld_path.child("min"),
            "required when validRange is defined",
        ));
        return errs;
    };
    let max_s = max_capacity.canonical_string();
    if min.cmp_value(max_capacity) == Greater {
        errs.push(Error::invalid(
            &fld_path.child("min"),
            min.canonical_string(),
            format!("min is larger than capacity value: {max_s}"),
        ));
    }
    if default.cmp_value(&min) == std::cmp::Ordering::Less {
        errs.push(Error::invalid(
            &fld_path.child("min"),
            default.canonical_string(),
            format!("default is less than min: {}", min.canonical_string()),
        ));
    }
    let max = range.max.as_deref().and_then(q);
    if let Some(max) = &max {
        if min.cmp_value(max) == Greater {
            errs.push(Error::invalid(
                &fld_path.child("max"),
                min.canonical_string(),
                format!("min is larger than max: {}", max.canonical_string()),
            ));
        }
        if max.cmp_value(max_capacity) == Greater {
            errs.push(Error::invalid(
                &fld_path.child("max"),
                max.canonical_string(),
                format!("max is larger than capacity value: {max_s}"),
            ));
        }
        if default.cmp_value(max) == Greater {
            errs.push(Error::invalid(
                &fld_path.child("max"),
                default.canonical_string(),
                format!("default is more than max: {}", max.canonical_string()),
            ));
        }
    }
    if let Some(step) = range.step.as_deref().and_then(q) {
        if let Some(added) = min.add(&step) {
            if added.cmp_value(max_capacity) == Greater {
                errs.push(Error::invalid(
                    &fld_path.child("step"),
                    step.canonical_string(),
                    format!(
                        "one step {} is larger than capacity value: {max_s}",
                        added.canonical_string()
                    ),
                ));
            }
        }
        errs.extend(validate_request_policy_range_step(
            default,
            &min,
            &step,
            &fld_path.child("step"),
        ));
        if let Some(max) = &max {
            errs.extend(validate_request_policy_range_step(
                max,
                &min,
                &step,
                &fld_path.child("step"),
            ));
        }
    }
    errs
}

/// Port of `validateRequestPolicyRangeStep` (`validation.go:1077-1088`).
fn validate_request_policy_range_step(
    value: &Quantity,
    min: &Quantity,
    step: &Quantity,
    fld_path: &Path,
) -> ErrorList {
    let mut errs = ErrorList::new();
    let step_val = step.value();
    // No zero-step guard, deliberately: upstream has none (`Step` carries no
    // validation tag and the imperative validation runs first,
    // `resourceslice/strategy.go:63`), so `added%stepVal` (`validation.go:1085`)
    // is an integer divide-by-zero panic that `WithPanicRecovery` answers 500
    // (`apiserver/pkg/server/filters/wrap.go:30-58`). `%` panics identically
    // here and the router's `CatchPanicLayer` gives the same 500 (#3250).
    let added = value.value().wrapping_sub(min.value());
    if added.wrapping_rem(step_val) != 0 {
        errs.push(Error::invalid(
            fld_path,
            value.canonical_string(),
            format!(
                "value is not a multiple of a given step ({}) from ({})",
                step.canonical_string(),
                min.canonical_string()
            ),
        ));
    }
    errs
}

/// Upstream `BindingConditionsMaxSize` / `BindingFailureConditionsMaxSize`
/// (`pkg/apis/resource/types.go:254-255`).
const BINDING_CONDITIONS_MAX_SIZE: usize = 4;

/// The bad value for an empty list. Upstream passes the Go slice itself, a
/// `[]string(nil)` when the field was absent, which `json.Marshal`s as `null`
/// (`validation_resourceclaim_test.go:1968`, `validation_resourceslice_test.go:977`).
fn nil_slice(list: &[String]) -> serde_json::Value {
    if list.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::Value::from(list.to_vec())
    }
}

/// Port of upstream `validateDeviceBindingParameters`
/// (`pkg/apis/resource/validation/validation.go:1450-1485`), shared with
/// `AllocationResult` validation upstream. `validateSlice` short-circuits on
/// the size cap (`:1176-1187`), so an oversized list reports only `TooMany`.
pub fn validate_device_binding_parameters(
    binding_conditions: &[String],
    binding_failure_conditions: &[String],
    fld_path: &Path,
) -> ErrorList {
    let mut errs = ErrorList::new();
    let bc_path = fld_path.child("bindingConditions");
    let bfc_path = fld_path.child("bindingFailureConditions");
    for (list, path) in [
        (binding_conditions, &bc_path),
        (binding_failure_conditions, &bfc_path),
    ] {
        if list.len() > BINDING_CONDITIONS_MAX_SIZE {
            errs.push(too_many_max_items(
                path,
                list.len(),
                BINDING_CONDITIONS_MAX_SIZE,
            ));
        } else {
            for (i, c) in list.iter().enumerate() {
                errs.extend(validate_label_name(c, &path.index(i)));
            }
        }
    }

    let mut seen: HashSet<&str> = HashSet::new();
    for (i, c) in binding_conditions.iter().enumerate() {
        if !seen.insert(c.as_str()) {
            errs.push(Error::duplicate(&bc_path.index(i), c.clone()));
        }
    }
    let mut seen: HashSet<&str> = HashSet::new();
    for (i, c) in binding_failure_conditions.iter().enumerate() {
        if !seen.insert(c.as_str()) {
            errs.push(Error::duplicate(&bfc_path.index(i), c.clone()));
        }
        if binding_conditions.contains(c) {
            errs.push(Error::invalid(
                &bfc_path.index(i),
                c.clone(),
                "bindingFailureConditions must not overlap with bindingConditions",
            ));
        }
    }

    if binding_conditions.is_empty() && !binding_failure_conditions.is_empty() {
        errs.push(Error::invalid(
            &bc_path,
            nil_slice(binding_conditions),
            "bindingConditions are required to use bindingFailureConditions",
        ));
    }
    if binding_failure_conditions.is_empty() && !binding_conditions.is_empty() {
        errs.push(Error::invalid(
            &bfc_path,
            nil_slice(binding_failure_conditions),
            "bindingFailureConditions are required to use bindingConditions",
        ));
    }
    errs
}

/// Port of upstream `validateDeviceName`, an alias of
/// `corevalidation.ValidateDNS1123Label`
/// (`pkg/apis/resource/validation/validation.go:73`;
/// `pkg/apis/core/validation/validation.go:158-164`). It has no empty-name
/// branch, so an empty name is an Invalid label (bad value `""`), not Required.
pub fn validate_device_name(name: &str, fld_path: &Path) -> ErrorList {
    is_dns1123_label(name)
        .into_iter()
        .map(|msg| Error::invalid(fld_path, name.to_string(), msg))
        .collect()
}

/// Port of upstream `validatePoolName`
/// (`pkg/apis/resource/validation/validation.go:82-96`): required, at most
/// `PoolNameMaxLength`, and every `/`-separated part a DNS-1123 subdomain.
/// Shared with the allocation results in a `ResourceClaim`'s status, which
/// upstream validates with this same function.
pub fn validate_pool_name(name: &str, fld_path: &Path) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    if name.is_empty() {
        errs.push(Error::required(fld_path, ""));
        return errs;
    }
    if name.len() > POOL_NAME_MAX_LENGTH {
        errs.push(Error::too_long(fld_path, POOL_NAME_MAX_LENGTH));
    }
    for part in name.split('/') {
        for msg in is_dns1123_subdomain(part) {
            errs.push(Error::invalid(fld_path, name.to_string(), msg));
        }
    }
    errs
}

/// Port of upstream `validateDeviceTaint`
/// (`pkg/apis/resource/validation/validation.go:1391-1408`). `key` goes through
/// `ValidateLabelName`, which includes the non-empty check, a non-empty `value`
/// through `validateLabelValue`, and `effect` is required with a closed set of
/// values, checked only for a new taint or one whose effect changed
/// (`oldTaint == nil || oldTaint.Effect != taint.Effect`).
pub fn validate_device_taint(
    taint: &DeviceTaint,
    old_taint: Option<&DeviceTaint>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs = validate_label_name(&taint.key, &fld_path.child("key"));
    if let Some(value) = taint.value.as_deref().filter(|v| !v.is_empty()) {
        // validation.go:1438-1447 `validateLabelValue`.
        for msg in is_valid_label_value(value) {
            errs.push(Error::invalid(
                &fld_path.child("value"),
                value.to_string(),
                msg,
            ));
        }
    }
    if old_taint.is_none_or(|old| old.effect != taint.effect) {
        match &taint.effect {
            None => errs.push(Error::required(&fld_path.child("effect"), "")),
            Some(effect) => {
                // validation.go:1402-1403: `!validDeviceTaintEffects.Has(...)`.
                if let DeviceTaintEffect::Unknown(effect) = effect {
                    errs.push(Error::not_supported(
                        &fld_path.child("effect"),
                        effect.clone(),
                        DEVICE_TAINT_EFFECTS,
                    ));
                }
            }
        }
    }
    errs
}

/// Port of upstream `validateDeviceCounterConsumption`
/// (`pkg/apis/resource/validation/validation.go:871-886`).
fn validate_device_counter_consumption(
    consumption: &DeviceCounterConsumption,
    fld_path: &Path,
) -> ErrorList {
    let mut errs = validate_counter_name(&consumption.counter_set, &fld_path.child("counterSet"));
    errs.extend(validate_counters(
        consumption
            .counters
            .iter()
            .flatten()
            .map(|(k, _)| k.as_str()),
        &fld_path.child("counters"),
    ));
    errs
}

/// Port of upstream `validateCounterSet`
/// (`pkg/apis/resource/validation/validation.go:771-787`).
fn validate_counter_set(set: &CounterSet, fld_path: &Path) -> ErrorList {
    let mut errs = validate_counter_name(&set.name, &fld_path.child("name"));
    errs.extend(validate_counters(
        set.counters.iter().flatten().map(|(k, _)| k.as_str()),
        &fld_path.child("counters"),
    ));
    errs
}

/// The `counters` half both counter validators share: required, capped at
/// upstream's per-set limit, and keyed by counter names (`validateMap`).
/// Upstream's `validateDeviceCounter` accepts any parsed quantity, and a
/// non-quantity fails to decode here.
fn validate_counters<'a>(keys: impl Iterator<Item = &'a str>, fld_path: &Path) -> ErrorList {
    let keys: Vec<&str> = keys.collect();
    if keys.is_empty() {
        return vec![Error::required(fld_path, "")];
    }
    if keys.len() > MAX_COUNTERS_PER_SET {
        return vec![Error::too_many(fld_path, keys.len(), MAX_COUNTERS_PER_SET)];
    }
    keys.into_iter()
        .flat_map(|key| {
            let key_path = fld_path.key(truncate_if_too_long(key, COUNTER_MAX_KEY_LENGTH));
            validate_counter_name(key, &key_path)
        })
        .collect()
}

/// `truncateIfTooLong` (`validation.go:1258-1270`). `max_len` is at least 16.
fn truncate_if_too_long(value: &str, max_len: usize) -> String {
    if value.len() <= max_len {
        return value.to_string();
    }
    let remaining = max_len - "...".len();
    let bytes = value.as_bytes();
    format!(
        "{}...{}",
        String::from_utf8_lossy(&bytes[..remaining.div_ceil(2)]),
        String::from_utf8_lossy(&bytes[bytes.len() - remaining / 2..]),
    )
}

/// `validateQualifiedName` (`validation.go:1100-1130`). As upstream, a name with
/// more than one slash is accepted.
fn validate_qualified_name(name: &str, fld_path: &Path) -> ErrorList {
    let parts: Vec<&str> = name.split('/').collect();
    match parts.as_slice() {
        [id] => validate_c_identifier(id, fld_path),
        [domain, id] => {
            let mut errs = if domain.is_empty() {
                vec![Error::invalid(
                    fld_path,
                    String::new(),
                    "the domain must not be empty",
                )]
            } else {
                validate_csi_driver_name(domain, fld_path)
            };
            if id.is_empty() {
                errs.push(Error::invalid(
                    fld_path,
                    String::new(),
                    "the name must not be empty",
                ));
            } else {
                errs.extend(validate_c_identifier(id, fld_path));
            }
            errs
        }
        _ => ErrorList::new(),
    }
}

/// `validateCIdentifier` (`validation.go:1140-1150`) with
/// `content.IsCIdentifier`.
fn validate_c_identifier(id: &str, fld_path: &Path) -> ErrorList {
    let mut errs = ErrorList::new();
    if id.len() > DEVICE_MAX_ID_LENGTH {
        errs.push(Error::too_long(fld_path, DEVICE_MAX_ID_LENGTH));
    }
    let valid = id
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !valid {
        errs.push(Error::invalid(
            fld_path,
            id.to_string(),
            regex_error(
                "a valid C identifier must start with alphabetic character or '_', followed by a string of alphanumeric characters or '_'",
                "[A-Za-z_][A-Za-z0-9_]*",
                &["my_name", "MY_NAME", "MyName"],
            ),
        ));
    }
    errs
}

/// `validateDeviceAttribute` (`validation.go:908-954`).
fn validate_device_attribute(attribute: &DeviceAttribute, fld_path: &Path) -> ErrorList {
    let mut errs = ErrorList::new();
    let mut num_fields =
        usize::from(attribute.bool_value.is_some()) + usize::from(attribute.int_value.is_some());
    if let Some(value) = &attribute.string_value {
        num_fields += 1;
        if value.len() > DEVICE_ATTRIBUTE_MAX_VALUE_LENGTH {
            errs.push(Error::too_long(
                &fld_path.child("string"),
                DEVICE_ATTRIBUTE_MAX_VALUE_LENGTH,
            ));
        }
    }
    if let Some(value) = &attribute.version_value {
        num_fields += 1;
        let path = fld_path.child("version");
        if !SEMVER_RE.is_match(value) {
            errs.push(Error::invalid(
                &path,
                value.clone(),
                "must be a string compatible with semver.org spec 2.0.0",
            ));
        }
        if value.len() > DEVICE_ATTRIBUTE_MAX_VALUE_LENGTH {
            errs.push(Error::too_long(&path, DEVICE_ATTRIBUTE_MAX_VALUE_LENGTH));
        }
    }
    let bad_value: BadValue = match num_fields {
        1 => return errs,
        0 => String::new().into(),
        // The internal type has no JSON tags.
        _ => serde_json::json!({
            "IntValue": attribute.int_value,
            "BoolValue": attribute.bool_value,
            "StringValue": attribute.string_value,
            "VersionValue": attribute.version_value,
        })
        .into(),
    };
    errs.push(Error::invalid(
        fld_path,
        bad_value,
        "exactly one value must be specified",
    ));
    errs
}

/// The per-device node selection half of `validateDevice`
/// (`validation.go:835-864`).
fn validate_device_node_selection(
    device: &Device,
    fld_path: &Path,
    per_device_node_selection: bool,
) -> ErrorList {
    let mut errs = ErrorList::new();
    if !per_device_node_selection {
        if device.node_name.is_some()
            || device.node_selector.is_some()
            || device.all_nodes.is_some()
        {
            errs.push(Error::invalid(
                fld_path,
                BadValue::Json(serde_json::Value::Null),
                "`nodeName`, `nodeSelector` and `allNodes` can only be set if `perDeviceNodeSelection` is set to true in the ResourceSlice spec",
            ));
        }
        return errs;
    }
    const ONE_OF: &str = "exactly one of `nodeName`, `nodeSelector`, or `allNodes` is required when `perDeviceNodeSelection` is set to true in the ResourceSlice spec";
    let mut set_fields: Vec<&str> = Vec::new();
    if let Some(node_name) = &device.node_name {
        if node_name.is_empty() {
            errs.push(Error::invalid(
                &fld_path.child("nodeName"),
                String::new(),
                "must not be empty",
            ));
        } else {
            set_fields.push("`nodeName`");
            errs.extend(validate_node_name(node_name, &fld_path.child("nodeName")));
        }
    }
    if let Some(selector) = &device.node_selector {
        set_fields.push("`nodeSelector`");
        errs.extend(validate_node_selector(
            selector,
            &fld_path.child("nodeSelector"),
        ));
    }
    if let Some(all_nodes) = device.all_nodes {
        if all_nodes {
            set_fields.push("`allNodes`");
        } else {
            errs.push(Error::invalid(
                &fld_path.child("allNodes"),
                false,
                "must be either unset or set to true",
            ));
        }
    }
    match set_fields.len() {
        0 => errs.push(Error::required(fld_path, ONE_OF)),
        1 => {}
        _ => errs.push(Error::invalid(
            fld_path,
            format!("{{{}}}", set_fields.join(", ")),
            ONE_OF,
        )),
    }
    errs
}

/// `spec.nodeSelector.nodeSelectorTerms` as Go renders the internal type,
/// which has no JSON tags.
fn node_selector_terms_bad_value(selector: &NodeSelector) -> BadValue {
    let requirements = |list: &Option<Vec<NodeSelectorRequirement>>| {
        list.as_ref().map(|list| {
            list.iter()
                .map(|r| {
                    serde_json::json!({"Key": r.key, "Operator": r.operator, "Values": r.values})
                })
                .collect::<Vec<_>>()
        })
    };
    serde_json::Value::Array(
        selector
            .node_selector_terms
            .iter()
            .map(|t| {
                serde_json::json!({
                    "MatchExpressions": requirements(&t.match_expressions),
                    "MatchFields": requirements(&t.match_fields),
                })
            })
            .collect(),
    )
    .into()
}

/// Upstream `validateCounterName` = `ValidateDNS1123Label`
/// (`pkg/apis/resource/validation/validation.go:76`), with the explicit
/// non-empty branch its callers add (`:773`, `:874`).
fn validate_counter_name(name: &str, fld_path: &Path) -> ErrorList {
    if name.is_empty() {
        return vec![Error::required(fld_path, "")];
    }
    is_dns1123_label(name)
        .into_iter()
        .map(|msg| Error::invalid(fld_path, name.to_string(), msg))
        .collect()
}
