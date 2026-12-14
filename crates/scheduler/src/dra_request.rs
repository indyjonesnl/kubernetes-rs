//! DRA allocator request accessors and `createNodeSelector`
//! (`staging/src/k8s.io/dynamic-resource-allocation/structured/internal/stable/allocator_stable.go:1269-1438`):
//! `requestAccessor` with its `exactDeviceRequestAccessor` and
//! `deviceSubRequestAccessor` implementations, `createNodeSelector`,
//! `addNewNodeSelectorRequirements` and `containsNodeSelectorRequirement`.
//!
//! Slice of #4928. Upstream reads `Count`/`AllocationMode` after API
//! defaulting (`ExactCount`, count 1); the accessors apply the same defaults
//! here because decoded objects keep them optional.

use std::collections::BTreeSet;

use kubernetes_rs_common::resources::dra::{
    Device, DeviceAllocationMode, DeviceRequest, DeviceSelector, DeviceSubRequest,
    DeviceToleration, ResourceSlice,
};
use kubernetes_rs_common::resources::{NodeSelector, NodeSelectorRequirement, NodeSelectorTerm};

/// `requestAccessor` (allocator_stable.go:1328-1337): lets the allocator work
/// with either a `DeviceRequest` (its `Exactly`) or a `DeviceSubRequest`.
pub trait RequestAccessor {
    fn name(&self) -> &str;
    fn device_class_name(&self) -> &str;
    fn allocation_mode(&self) -> DeviceAllocationMode;
    fn count(&self) -> i64;
    fn admin_access(&self) -> bool;
    fn has_admin_access(&self) -> bool;
    fn selectors(&self) -> &[DeviceSelector];
    fn tolerations(&self) -> &[DeviceToleration];
}

/// Count defaulting shared by SetDefaults_ExactDeviceRequest and
/// SetDefaults_DeviceSubRequest (pkg/apis/resource/v1/defaults.go).
fn default_count(mode: DeviceAllocationMode, count: i64) -> i64 {
    if mode == DeviceAllocationMode::ExactCount && count == 0 {
        1
    } else {
        count
    }
}

fn mode(m: &Option<DeviceAllocationMode>) -> DeviceAllocationMode {
    // API defaulting: SetDefaults_ExactDeviceRequest.
    m.clone().unwrap_or(DeviceAllocationMode::ExactCount)
}

/// `exactDeviceRequestAccessor` (:1341-1375). Upstream dereferences
/// `request.Exactly` unconditionally (callers only build it for requests with
/// `Exactly` set); an absent `Exactly` reads as an empty request here.
#[derive(Clone)]
pub struct ExactDeviceRequestAccessor<'a> {
    pub request: &'a DeviceRequest,
}

impl RequestAccessor for ExactDeviceRequestAccessor<'_> {
    fn name(&self) -> &str {
        &self.request.name
    }
    fn device_class_name(&self) -> &str {
        self.request
            .exactly
            .as_ref()
            .map_or("", |e| &e.device_class_name)
    }
    fn allocation_mode(&self) -> DeviceAllocationMode {
        mode(
            &self
                .request
                .exactly
                .as_ref()
                .and_then(|e| e.allocation_mode.clone()),
        )
    }
    fn count(&self) -> i64 {
        // SetDefaults_ExactDeviceRequest (pkg/apis/resource/v1/defaults.go:31-39):
        // count 0 becomes 1 only for ExactCount; All keeps 0.
        let count = self
            .request
            .exactly
            .as_ref()
            .and_then(|e| e.count)
            .unwrap_or(0);
        default_count(self.allocation_mode(), count)
    }
    fn admin_access(&self) -> bool {
        self.request
            .exactly
            .as_ref()
            .and_then(|e| e.admin_access)
            .unwrap_or(false)
    }
    fn has_admin_access(&self) -> bool {
        self.request
            .exactly
            .as_ref()
            .is_some_and(|e| e.admin_access.is_some())
    }
    fn selectors(&self) -> &[DeviceSelector] {
        self.request.exactly.as_ref().map_or(&[], |e| &e.selectors)
    }
    fn tolerations(&self) -> &[DeviceToleration] {
        self.request
            .exactly
            .as_ref()
            .map_or(&[], |e| &e.tolerations)
    }
}

/// `deviceSubRequestAccessor` (:1379-1413): sub-requests never have admin access.
#[derive(Clone)]
pub struct DeviceSubRequestAccessor<'a> {
    pub sub_request: &'a DeviceSubRequest,
}

impl RequestAccessor for DeviceSubRequestAccessor<'_> {
    fn name(&self) -> &str {
        &self.sub_request.name
    }
    fn device_class_name(&self) -> &str {
        &self.sub_request.device_class_name
    }
    fn allocation_mode(&self) -> DeviceAllocationMode {
        mode(&self.sub_request.allocation_mode)
    }
    fn count(&self) -> i64 {
        // SetDefaults_DeviceSubRequest (pkg/apis/resource/v1/defaults.go:41-49).
        default_count(self.allocation_mode(), self.sub_request.count.unwrap_or(0))
    }
    fn admin_access(&self) -> bool {
        false
    }
    fn has_admin_access(&self) -> bool {
        false
    }
    fn selectors(&self) -> &[DeviceSelector] {
        &self.sub_request.selectors
    }
    fn tolerations(&self) -> &[DeviceToleration] {
        &self.sub_request.tolerations
    }
}

/// One allocated device as `createNodeSelector` sees it
/// (`internalDeviceResult`'s `Device` and `slice`).
pub struct SelectedDevice<'a> {
    pub device: &'a Device,
    pub slice: &'a ResourceSlice,
}

/// `createNodeSelector` (allocator_stable.go:1269-1322): the node selector
/// limiting where the allocated devices are available, `None` when they are
/// available everywhere.
pub fn create_node_selector(result: &[SelectedDevice<'_>]) -> Result<Option<NodeSelector>, String> {
    // Selector with one term. That term gets extended with additional
    // requirements from the different devices.
    let mut term = NodeSelectorTerm::default();
    let mut fields: Vec<NodeSelectorRequirement> = Vec::new();
    let mut exprs: Vec<NodeSelectorRequirement> = Vec::new();

    for r in result {
        let spec = &r.slice.spec;
        let (node_name, node_selector) = if spec.per_device_node_selection.unwrap_or(false) {
            (r.device.node_name.as_ref(), r.device.node_selector.as_ref())
        } else {
            (spec.node_name.as_ref(), spec.node_selector.as_ref())
        };
        if let Some(name) = node_name {
            // At least one device is local to one node. This restricts the
            // allocation to that node.
            return Ok(Some(NodeSelector {
                node_selector_terms: vec![NodeSelectorTerm {
                    match_expressions: None,
                    match_fields: Some(vec![NodeSelectorRequirement {
                        key: "metadata.name".to_string(),
                        operator: "In".to_string(),
                        values: Some(vec![name.clone()]),
                    }]),
                }],
            }));
        }
        if let Some(selector) = node_selector {
            match selector.node_selector_terms.len() {
                // Nothing?
                0 => {}
                // Add all terms if they are not present already.
                1 => {
                    let t = &selector.node_selector_terms[0];
                    add_new_node_selector_requirements(
                        t.match_fields.as_deref().unwrap_or(&[]),
                        &mut fields,
                    );
                    add_new_node_selector_requirements(
                        t.match_expressions.as_deref().unwrap_or(&[]),
                        &mut exprs,
                    );
                }
                // This shouldn't occur, validation must prevent creation of such slices.
                n => {
                    return Err(format!(
                        "unsupported ResourceSlice.NodeSelector with {n} terms"
                    ))
                }
            }
        }
    }

    if !fields.is_empty() || !exprs.is_empty() {
        // We have a valid node selector.
        term.match_fields = (!fields.is_empty()).then_some(fields);
        term.match_expressions = (!exprs.is_empty()).then_some(exprs);
        return Ok(Some(NodeSelector {
            node_selector_terms: vec![term],
        }));
    }
    // Available everywhere.
    Ok(None)
}

/// `addNewNodeSelectorRequirements` (:1415-1421).
fn add_new_node_selector_requirements(
    from: &[NodeSelectorRequirement],
    to: &mut Vec<NodeSelectorRequirement>,
) {
    for requirement in from {
        if !contains_node_selector_requirement(to, requirement) {
            to.push(requirement.clone());
        }
    }
}

/// `containsNodeSelectorRequirement` (:1423-1438): same key, operator and
/// set of values.
fn contains_node_selector_requirement(
    requirements: &[NodeSelectorRequirement],
    requirement: &NodeSelectorRequirement,
) -> bool {
    let values: BTreeSet<&String> = requirement.values.iter().flatten().collect();
    requirements.iter().any(|e| {
        e.key == requirement.key
            && e.operator == requirement.operator
            && e.values.iter().flatten().collect::<BTreeSet<_>>() == values
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn slice(spec: serde_json::Value) -> ResourceSlice {
        let mut s = json!({"driver": "d", "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}, "devices": [{"name": "dev"}]});
        for (k, v) in spec.as_object().unwrap() {
            s[k] = v.clone();
        }
        serde_json::from_value(json!({"metadata": {"name": "s"}, "spec": s})).unwrap()
    }

    fn sel(s: &ResourceSlice) -> SelectedDevice<'_> {
        SelectedDevice {
            device: &s.spec.devices[0],
            slice: s,
        }
    }

    fn ns(expr_key: &str, v: &str) -> serde_json::Value {
        json!({"nodeSelectorTerms": [{"matchExpressions": [{"key": expr_key, "operator": "In", "values": [v]}]}]})
    }

    #[test]
    fn node_name_wins() {
        let a = slice(json!({"nodeName": "n1"}));
        let b = slice(json!({"nodeSelector": ns("zone", "z")}));
        let r = create_node_selector(&[sel(&b), sel(&a)]).unwrap().unwrap();
        let f = r.node_selector_terms[0].match_fields.as_ref().unwrap();
        assert_eq!(f[0].key, "metadata.name");
        assert_eq!(f[0].values.as_ref().unwrap(), &vec!["n1".to_string()]);
    }

    #[test]
    fn selectors_merge_without_duplicates() {
        let a = slice(json!({"nodeSelector": ns("zone", "z")}));
        let b = slice(json!({"nodeSelector": ns("zone", "z")}));
        let c = slice(json!({"nodeSelector": ns("rack", "r")}));
        let r = create_node_selector(&[sel(&a), sel(&b), sel(&c)])
            .unwrap()
            .unwrap();
        assert_eq!(r.node_selector_terms.len(), 1);
        assert_eq!(
            r.node_selector_terms[0]
                .match_expressions
                .as_ref()
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn available_everywhere_and_errors() {
        let all = slice(json!({"allNodes": true}));
        assert!(create_node_selector(&[sel(&all)]).unwrap().is_none());
        let two = slice(json!({"nodeSelector": {"nodeSelectorTerms": [{}, {}]}}));
        let e = create_node_selector(&[sel(&two)]).unwrap_err();
        assert!(e.contains("with 2 terms"), "{e}");
    }

    #[test]
    fn per_device_node_selection_uses_the_device() {
        let mut s = slice(json!({"perDeviceNodeSelection": true}));
        s.spec.devices[0].node_name = Some("n2".into());
        let r = create_node_selector(&[sel(&s)]).unwrap().unwrap();
        assert_eq!(
            r.node_selector_terms[0].match_fields.as_ref().unwrap()[0]
                .values
                .as_ref()
                .unwrap()[0],
            "n2"
        );
    }

    #[test]
    fn accessors_default_and_sub_request_has_no_admin_access() {
        let r: DeviceRequest = serde_json::from_value(json!({
            "name": "r", "exactly": {"deviceClassName": "c", "adminAccess": true}
        }))
        .unwrap();
        let a = ExactDeviceRequestAccessor { request: &r };
        assert_eq!(a.count(), 1);
        assert_eq!(a.allocation_mode(), DeviceAllocationMode::ExactCount);
        assert!(a.admin_access() && a.has_admin_access());
        let s: DeviceSubRequest =
            serde_json::from_value(json!({"name": "s", "deviceClassName": "c", "count": 3}))
                .unwrap();
        let b = DeviceSubRequestAccessor { sub_request: &s };
        assert_eq!(b.count(), 3);
        assert!(!b.admin_access() && !b.has_admin_access());
    }

    #[test]
    fn count_defaulting_matches_set_defaults() {
        let sub = |v| -> DeviceSubRequest {
            let mut o = json!({"name": "s", "deviceClassName": "c"});
            o.as_object_mut().unwrap().extend(v);
            serde_json::from_value(o).unwrap()
        };
        let m = |j: serde_json::Value| j.as_object().unwrap().clone();
        let count = |s: &DeviceSubRequest| DeviceSubRequestAccessor { sub_request: s }.count();
        assert_eq!(count(&sub(m(json!({"count": 0})))), 1);
        assert_eq!(count(&sub(m(json!({})))), 1);
        assert_eq!(count(&sub(m(json!({"allocationMode": "All"})))), 0);
        assert_eq!(
            count(&sub(m(json!({"allocationMode": "All", "count": 0})))),
            0
        );
        let ex = |v: serde_json::Value| -> DeviceRequest {
            serde_json::from_value(json!({"name": "r", "exactly": v})).unwrap()
        };
        let c = |r: &DeviceRequest| ExactDeviceRequestAccessor { request: r }.count();
        assert_eq!(c(&ex(json!({"deviceClassName": "c", "count": 0}))), 1);
        assert_eq!(
            c(&ex(
                json!({"deviceClassName": "c", "allocationMode": "All"})
            )),
            0
        );
    }
}
