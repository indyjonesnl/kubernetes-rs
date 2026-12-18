//! Node strategies and storage — port of `pkg/registry/core/node/strategy.go`
//! and `pkg/registry/core/node/storage/storage.go`.

use std::sync::Arc;

use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_common::resources::Node;
use kubernetes_rs_storage::StorageBackend;
use kubernetes_rs_validation::ipaddress::get_warnings_for_cidr;
use kubernetes_rs_validation::node::{validate_node, validate_node_update};
use kubernetes_rs_validation_base::field::{ErrorList, Path};

use kubernetes_rs_apiserver_registry::generic::Store;
use kubernetes_rs_apiserver_registry::rest::{
    GroupResource, NamespaceScopedStrategy, RequestContext, RestCreateStrategy, RestDeleteStrategy,
    RestUpdateStrategy,
};
use kubernetes_rs_common::fieldmanager::ResetFields;

/// `SetDefaults_NodeStatus` (pkg/apis/core/v1/defaults.go:346-354): with no
/// allocatable, allocatable is capacity. `NodeStatus` is a struct upstream,
/// never absent.
pub fn convert_to_internal(node: &mut Node) {
    // `Convert_v1_NodeSpec_To_core_NodeSpec` (pkg/apis/core/v1/conversion.go:
    // 334-346): `podCIDR` is authoritative when it differs from `podCIDRs[0]`,
    // and fills an empty `podCIDRs`. The internal type has only `PodCIDRs`;
    // `Convert_core_NodeSpec_To_v1_NodeSpec` (:320-331) sets `podCIDR` back to
    // `podCIDRs[0]`, so both fields end up agreeing.
    if let Some(spec) = node.spec.as_mut() {
        let cidr = spec.pod_cidr.clone().unwrap_or_default();
        let first = spec.pod_cidrs.as_ref().and_then(|c| c.first()).cloned();
        if !cidr.is_empty() && first.as_deref().is_some_and(|f| f != cidr) {
            spec.pod_cidrs = Some(vec![cidr.clone()]);
        }
        if !cidr.is_empty() && spec.pod_cidrs.as_ref().is_none_or(|c| c.is_empty()) {
            spec.pod_cidrs = Some(vec![cidr]);
        }
        if let Some(first) = spec.pod_cidrs.as_ref().and_then(|c| c.first()) {
            spec.pod_cidr = Some(first.clone());
        }
    }
    let status = node.status.get_or_insert_with(Default::default);
    if status.allocatable.is_none() && status.capacity.is_some() {
        status.allocatable = status.capacity.clone();
    }
    // SetObjectDefaults_Node (zz_generated.defaults.go:121-125).
    kubernetes_rs_apiserver_defaults::defaults::default_resource_list(&mut status.capacity);
    kubernetes_rs_apiserver_defaults::defaults::default_resource_list(&mut status.allocatable);
}

/// `dropDisabledFields` (strategy.go:94-118). `spec.configSource` is cleared on
/// create, and on update unless the old node already used it
/// (`nodeConfigSourceInUse`, strategy.go:121-129). RuntimeHandlers and Features
/// are behind gates that are on (RecursiveReadOnlyMounts and
/// SupplementalGroupsPolicy are GA and locked). `status.declaredFeatures` is
/// behind the alpha `NodeDeclaredFeatures` gate.
fn drop_disabled_fields(node: &mut Node, old: Option<&Node>) {
    // Create: `node.Spec.ConfigSource = nil` (:98); update when the old node did
    // not use it (:103-105).
    let config_source_in_use = old
        .and_then(|o| o.spec.as_ref())
        .is_some_and(|s| s.config_source.is_some());
    if old.is_none() || !config_source_in_use {
        if let Some(spec) = node.spec.as_mut() {
            spec.config_source = None;
        }
    }
    let status = node.status.get_or_insert_with(Default::default);
    if old.is_none() {
        status.config = None;
    }
    let declared_in_use = old
        .and_then(|o| o.status.as_ref())
        .is_some_and(|s| s.declared_features.is_some());
    if !feature_gates::enabled(Feature::NodeDeclaredFeatures) && !declared_in_use {
        status.declared_features = None;
    }
}

/// `nodeWarnings` (strategy.go:295-314).
fn node_warnings(node: &Node) -> Vec<String> {
    let mut warnings = Vec::new();
    let spec = node.spec.as_ref();
    if spec.is_some_and(|s| s.config_source.is_some()) {
        // KEP https://github.com/kubernetes/enhancements/issues/281
        warnings.push("spec.configSource: the feature is removed".to_string());
    }
    if spec
        .and_then(|s| s.external_id.as_deref())
        .is_some_and(|id| !id.is_empty())
    {
        warnings.push(
            "spec.externalID: this field is deprecated, and is unused by Kubernetes".to_string(),
        );
    }
    let cidrs_path = Path::new("spec").child("podCIDRs");
    warnings.extend(
        spec.and_then(|s| s.pod_cidrs.as_ref())
            .into_iter()
            .flatten()
            .enumerate()
            .flat_map(|(i, value)| get_warnings_for_cidr(&cidrs_path.index(i), value)),
    );
    warnings
}

/// `nodeStrategy` (strategy.go:47-55).
pub struct Strategy;

impl NamespaceScopedStrategy for Strategy {
    fn namespace_scoped(&self) -> bool {
        false
    }
}

impl RestCreateStrategy<Node> for Strategy {
    /// `PrepareForCreate` (strategy.go:79-83): nodes may set status on
    /// create, so only disabled fields are dropped.
    fn prepare_for_create(&self, _ctx: &RequestContext, obj: &mut Node) {
        drop_disabled_fields(obj, None);
    }

    /// strategy.go:131-135.
    fn validate(&self, _ctx: &RequestContext, obj: &Node) -> ErrorList {
        validate_node(obj)
    }

    fn warnings_on_create(&self, _ctx: &RequestContext, obj: &Node) -> Vec<String> {
        node_warnings(obj)
    }
}

impl RestUpdateStrategy<Node> for Strategy {
    /// strategy.go:74-77.
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// `PrepareForUpdate` (strategy.go:85-92): status only changes through
    /// `/status`.
    fn prepare_for_update(&self, _ctx: &RequestContext, obj: &mut Node, old: &Node) {
        obj.status = old.status.clone();
        drop_disabled_fields(obj, Some(old));
    }

    /// strategy.go:146-150.
    fn validate_update(&self, _ctx: &RequestContext, obj: &Node, old: &Node) -> ErrorList {
        let mut errs = validate_node(obj);
        errs.extend(validate_node_update(obj, old));
        errs
    }

    fn warnings_on_update(&self, _ctx: &RequestContext, obj: &Node, _old: &Node) -> Vec<String> {
        node_warnings(obj)
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }

    /// `GetResetFields` (core/node/strategy.go:64-72): `status`.
    fn get_reset_fields(&self) -> ResetFields {
        ResetFields::new().with("v1", &[&["status"]])
    }
}

/// Nodes use the default delete strategy.
impl RestDeleteStrategy<Node> for Strategy {}

/// `nodeStatusStrategy` (strategy.go:161-211): the update strategy of
/// `/status`.
pub struct StatusStrategy;

impl NamespaceScopedStrategy for StatusStrategy {
    fn namespace_scoped(&self) -> bool {
        false
    }
}

impl RestUpdateStrategy<Node> for StatusStrategy {
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// strategy.go:179-187: only status may change, and `status.config` only
    /// if it was already set.
    fn prepare_for_update(&self, _ctx: &RequestContext, obj: &mut Node, old: &Node) {
        obj.spec = old.spec.clone();
        let config_in_use = old.status.as_ref().is_some_and(|s| s.config.is_some());
        if !config_in_use {
            if let Some(status) = obj.status.as_mut() {
                status.config = None;
            }
        }
    }

    /// strategy.go:200-202.
    fn validate_update(&self, _ctx: &RequestContext, obj: &Node, old: &Node) -> ErrorList {
        validate_node_update(obj, old)
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }

    /// `GetResetFields` (core/node/strategy.go:169-177): `spec`.
    fn get_reset_fields(&self) -> ResetFields {
        ResetFields::new().with("v1", &[&["spec"]])
    }
}

/// `NewStorage` (storage/storage.go:96-121): the Node store. It does not set
/// `ReturnDeletedObject`, so a DELETE that removes the node returns a Status.
pub fn new_store(storage: Arc<StorageBackend>) -> Store<Node, StorageBackend> {
    Store::new(storage, GroupResource::new("", "nodes"), Arc::new(Strategy))
        .with_decode_defaulter(convert_to_internal)
}

/// The `/status` store: the Node store updating with [`StatusStrategy`]
/// (storage.go:119-121).
pub fn new_status_store(storage: Arc<StorageBackend>) -> Store<Node, StorageBackend> {
    new_store(storage).with_update_strategy(Arc::new(StatusStrategy))
}
