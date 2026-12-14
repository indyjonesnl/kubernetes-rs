//! DRA allocator constraints: `constraint`, `matchAttributeConstraint` and
//! `lookupAttribute` (`staging/src/k8s.io/dynamic-resource-allocation/structured/internal/stable/allocator_stable.go:578-704`),
//! and `DeviceID` (`structured/schedulerapi/types.go:39`).
//!
//! Slice of #4928. Constraint construction from a claim (`Allocate`,
//! allocator_stable.go:204-224) is `constraints_for_claim`; an unknown
//! constraint type is the same error as upstream.

use std::collections::BTreeSet;

use kubernetes_rs_common::resources::dra::{Device, DeviceAttribute, ResourceClaim};

/// `schedulerapi.DeviceID`: driver, pool and device name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DeviceId {
    pub driver: String,
    pub pool: String,
    pub device: String,
}

impl DeviceId {
    /// `MakeDeviceID`.
    pub fn new(driver: &str, pool: &str, device: &str) -> Self {
        Self {
            driver: driver.to_string(),
            pool: pool.to_string(),
            device: device.to_string(),
        }
    }
}

impl std::fmt::Display for DeviceId {
    /// `DeviceID.String`: `driver/pool/device`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}/{}", self.driver, self.pool, self.device)
    }
}

/// `constraint` (allocator_stable.go:578-587).
pub trait Constraint: Send {
    /// Called whenever a device is about to be allocated: checks whether the
    /// device matches the constraint and if yes, tracks that it is allocated.
    fn add(
        &mut self,
        request_name: &str,
        sub_request_name: &str,
        device: &Device,
        device_id: &DeviceId,
    ) -> bool;

    /// For every successful `add` there is exactly one matching `remove`
    /// with the exact same parameters.
    fn remove(
        &mut self,
        request_name: &str,
        sub_request_name: &str,
        device: &Device,
        device_id: &DeviceId,
    );
}

/// `matchAttributeConstraint` (allocator_stable.go:596-603): all devices must
/// share the same value of the attribute. Only how many devices are in the set
/// is tracked, not which.
#[derive(Debug, Clone)]
pub struct MatchAttributeConstraint {
    request_names: BTreeSet<String>,
    attribute_name: String,
    attribute: Option<DeviceAttribute>,
    num_devices: i64,
}

impl MatchAttributeConstraint {
    pub fn new(request_names: &[String], attribute_name: &str) -> Self {
        Self {
            request_names: request_names.iter().cloned().collect(),
            attribute_name: attribute_name.to_string(),
            attribute: None,
            num_devices: 0,
        }
    }

    /// `matches` (allocator_stable.go:672-679).
    fn matches(&self, request_name: &str, sub_request_name: &str) -> bool {
        if sub_request_name.is_empty() {
            self.request_names.contains(request_name)
        } else {
            self.request_names.contains(request_name)
                || self
                    .request_names
                    .contains(&format!("{request_name}/{sub_request_name}"))
        }
    }
}

impl Constraint for MatchAttributeConstraint {
    fn add(
        &mut self,
        request_name: &str,
        sub_request_name: &str,
        device: &Device,
        device_id: &DeviceId,
    ) -> bool {
        if !self.request_names.is_empty() && !self.matches(request_name, sub_request_name) {
            // Device not affected by constraint.
            return true;
        }
        let Some(attribute) = lookup_attribute(device, device_id, &self.attribute_name) else {
            // Doesn't have the attribute.
            return false;
        };
        if self.num_devices == 0 {
            // The first device can always get picked.
            self.attribute = Some(attribute.clone());
            self.num_devices = 1;
            return true;
        }
        let first = self.attribute.as_ref();
        let same = if let Some(v) = &attribute.string_value {
            first.is_some_and(|f| f.string_value.as_ref() == Some(v))
        } else if let Some(v) = attribute.int_value {
            first.is_some_and(|f| f.int_value == Some(v))
        } else if let Some(v) = attribute.bool_value {
            first.is_some_and(|f| f.bool_value == Some(v))
        } else if let Some(v) = &attribute.version_value {
            // semver 2.0.0 requires minimal form, so exact string equality.
            first.is_some_and(|f| f.version_value.as_ref() == Some(v))
        } else {
            // Unknown value type, cannot match.
            false
        };
        if !same {
            return false;
        }
        self.num_devices += 1;
        true
    }

    fn remove(&mut self, request_name: &str, sub_request_name: &str, _: &Device, _: &DeviceId) {
        if !self.request_names.is_empty() && !self.matches(request_name, sub_request_name) {
            // Device not affected by constraint.
            return;
        }
        self.num_devices -= 1;
    }
}

/// `lookupAttribute` (allocator_stable.go:681-704): a fully-qualified match,
/// else the bare ID when the attribute's domain is the device's driver.
pub fn lookup_attribute<'a>(
    device: &'a Device,
    device_id: &DeviceId,
    attribute_name: &str,
) -> Option<&'a DeviceAttribute> {
    let attributes = device.attributes.as_ref()?;
    if let Some(attr) = attributes.get(attribute_name) {
        return Some(attr);
    }
    // Should not happen for a valid fully qualified name.
    let index = attribute_name.find('/')?;
    if attribute_name[..index] != device_id.driver {
        // Not an attribute of the driver and not found above.
        return None;
    }
    attributes.get(&attribute_name[index + 1..])
}

/// The constraint loop of `Allocate` (allocator_stable.go:204-224): one
/// constraint per `claim.Spec.Devices.Constraints` entry.
pub fn constraints_for_claim(claim: &ResourceClaim) -> Result<Vec<Box<dyn Constraint>>, String> {
    claim
        .spec
        .devices
        .constraints
        .iter()
        .enumerate()
        .map(|(i, c)| match &c.match_attribute {
            Some(attr) => {
                Ok(Box::new(MatchAttributeConstraint::new(&c.requests, attr))
                    as Box<dyn Constraint>)
            }
            // Unknown constraint type!
            None => Err(format!(
                "claim {}/{}, constraint #{}: empty constraint (unsupported constraint type?)",
                claim.metadata.namespace.as_deref().unwrap_or(""),
                claim.metadata.name,
                i
            )),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dev(attrs: serde_json::Value) -> Device {
        serde_json::from_value(json!({"name": "d", "attributes": attrs})).unwrap()
    }

    fn id() -> DeviceId {
        DeviceId::new("drv", "pool", "d")
    }

    #[test]
    fn lookup_qualified_and_driver_domain() {
        let d = dev(json!({"drv/model": {"string": "a"}, "other": {"int": 1}}));
        assert!(lookup_attribute(&d, &id(), "drv/model").is_some());
        // domain == driver: bare id is looked up.
        let d2 = dev(json!({"model": {"string": "a"}}));
        assert!(lookup_attribute(&d2, &id(), "drv/model").is_some());
        // other domain, not found.
        assert!(lookup_attribute(&d2, &id(), "x.io/model").is_none());
        // no slash.
        assert!(lookup_attribute(&d2, &id(), "model").is_some());
        assert!(lookup_attribute(&d2, &id(), "nope").is_none());
    }

    #[test]
    fn match_attribute_add_remove() {
        let mut c = MatchAttributeConstraint::new(&["a".into(), "b/sub".into()], "drv/model");
        let x = dev(json!({"model": {"string": "x"}}));
        let y = dev(json!({"model": {"string": "y"}}));
        let none = dev(json!({}));
        // not affected by the constraint
        assert!(c.add("other", "", &none, &id()));
        // affected but attribute missing
        assert!(!c.add("a", "", &none, &id()));
        assert!(c.add("a", "", &x, &id()));
        assert!(c.add("b", "sub", &x, &id()));
        assert!(!c.add("a", "", &y, &id()));
        c.remove("b", "sub", &x, &id());
        c.remove("a", "", &x, &id());
        // set empty again: a different value is acceptable.
        assert!(c.add("a", "", &y, &id()));
    }

    #[test]
    fn match_attribute_types_must_agree() {
        let mut c = MatchAttributeConstraint::new(&[], "drv/n");
        assert!(c.add("r", "", &dev(json!({"n": {"int": 1}})), &id()));
        assert!(!c.add("r", "", &dev(json!({"n": {"string": "1"}})), &id()));
        assert!(c.add("r", "", &dev(json!({"n": {"int": 1}})), &id()));
        assert!(!c.add("r", "", &dev(json!({"n": {"bool": true}})), &id()));
    }

    #[test]
    fn empty_constraint_is_an_error() {
        let claim: ResourceClaim = serde_json::from_value(json!({
            "metadata": {"name": "c", "namespace": "ns"},
            "spec": {"devices": {"constraints": [{"requests": ["a"]}]}}
        }))
        .unwrap();
        let e = constraints_for_claim(&claim).err().unwrap();
        assert!(e.contains("constraint #0: empty constraint"), "{e}");
    }
}
