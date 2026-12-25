//! In-tree scheduler plugin objects dispatched through the framework
//! (`fwk` traits). Plugins migrate here from the inline pipeline in
//! `scheduler.rs` one at a time (#3455).

use crate::advanced::toleration_matches_taint;
use crate::framework_runtime::names;
use crate::framework_runtime::PluginHandle;
use crate::fwk::{
    BindPlugin, ClaimWriteError, Code, CycleState, FilterPlugin, Handle, NodeInfo, NodeScore,
    Plugin, PostFilterPlugin, PreBindPlugin, PreFilterExtensions, PreFilterPlugin, PreFilterResult,
    PreScorePlugin, ReservePlugin, ScorePlugin, SignFragment, SignPlugin, Status,
};
use crate::signers;
use async_trait::async_trait;
use kubernetes_rs_common::resources::pod::{
    NodeAffinity, NodeSelector, PreferredSchedulingTerm, Toleration,
};
use kubernetes_rs_common::resources::{Node, Pod, Taint};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The per-profile plugin arguments the Filter plugin factories read
/// (`runtime.PluginFactory`'s `args`).
#[derive(Default)]
pub struct FilterPluginArgs<'a> {
    /// `NodeAffinityArgs.AddedAffinity`.
    pub added_affinity: Option<&'a NodeAffinity>,
    /// The NodeResourcesFit scoring strategy.
    pub fit_scorer: Option<&'a crate::score::ResourceAllocationScorer>,
    /// The NodeResourcesBalancedAllocation scoring strategy.
    pub balanced_scorer: Option<&'a crate::score::ResourceAllocationScorer>,
    /// `InterPodAffinityArgs`.
    pub inter_pod_affinity: crate::inter_pod_affinity_score::Args,
    /// `PodTopologySpreadArgs`.
    pub pod_topology_spread: Option<&'a crate::pod_topology_spread_score::Args>,
    /// `NodeResourcesFitArgs.IgnoredResources` / `IgnoredResourceGroups`.
    pub fit_ignored: Option<&'a FitIgnoredResources>,
    /// `VolumeBindingArgs.Shape`.
    pub volume_shape: Option<&'a [crate::volume_binding::FunctionShapePoint]>,
    /// `DynamicResourcesArgs` (`FilterTimeout`, `BindingTimeout`), defaulted;
    /// `None` when the profile has no such pluginConfig, in which case the
    /// scheme defaults apply.
    pub dynamic_resources: Option<crate::scheduler_config::DynamicResourcesArgs>,
    /// The `fwk.Handle` the factories are given.
    pub handle: PluginHandle,
}

/// The factory for an in-tree Filter plugin by name, `None` for names
/// that are not (yet) plugin objects.
pub fn new_filter_plugin(name: &str, args: &FilterPluginArgs<'_>) -> Option<Arc<dyn FilterPlugin>> {
    match name {
        names::NODE_RESOURCES_FIT => Some(Arc::new(NodeResourcesFit {
            ignored: args.fit_ignored.cloned().unwrap_or_default(),
        })),
        names::NODE_PORTS => Some(Arc::new(NodePorts)),
        names::NODE_AFFINITY => Some(Arc::new(NodeAffinityPlugin::new(args.added_affinity))),
        names::NODE_UNSCHEDULABLE => Some(Arc::new(NodeUnschedulable)),
        names::NODE_NAME => Some(Arc::new(NodeName)),
        names::NODE_VOLUME_LIMITS => Some(Arc::new(NodeVolumeLimits)),
        names::VOLUME_RESTRICTIONS => Some(Arc::new(VolumeRestrictions)),
        names::VOLUME_ZONE => Some(Arc::new(VolumeZone)),
        names::VOLUME_BINDING => Some(Arc::new(VolumeBinding)),
        names::DYNAMIC_RESOURCES => Some(Arc::new(DynamicResources::new(
            args.dynamic_resources.as_ref(),
        ))),
        names::POD_TOPOLOGY_SPREAD => Some(Arc::new(PodTopologySpreadFilter {
            args: args.pod_topology_spread.cloned().unwrap_or_default(),
        })),
        names::INTER_POD_AFFINITY => Some(Arc::new(InterPodAffinity)),
        names::TAINT_TOLERATION => Some(Arc::new(TaintToleration)),
        names::NODE_DECLARED_FEATURES => Some(Arc::new(NodeDeclaredFeatures::new())),
        _ => None,
    }
}

/// The factory for an in-tree PreFilter plugin by name, `None` for names
/// that are not (yet) plugin objects.
pub fn new_pre_filter_plugin(
    name: &str,
    args: &FilterPluginArgs<'_>,
) -> Option<Arc<dyn PreFilterPlugin>> {
    match name {
        names::NODE_AFFINITY => Some(Arc::new(NodeAffinityPlugin::new(args.added_affinity))),
        names::NODE_DECLARED_FEATURES => Some(Arc::new(NodeDeclaredFeatures::new())),
        names::NODE_PORTS => Some(Arc::new(NodePorts)),
        names::NODE_RESOURCES_FIT => Some(Arc::new(NodeResourcesFit {
            ignored: args.fit_ignored.cloned().unwrap_or_default(),
        })),
        names::NODE_VOLUME_LIMITS => Some(Arc::new(NodeVolumeLimits)),
        names::VOLUME_RESTRICTIONS => Some(Arc::new(VolumeRestrictions)),
        names::VOLUME_ZONE => Some(Arc::new(VolumeZone)),
        names::VOLUME_BINDING => Some(Arc::new(VolumeBinding)),
        names::DYNAMIC_RESOURCES => Some(Arc::new(DynamicResources::new(
            args.dynamic_resources.as_ref(),
        ))),
        names::INTER_POD_AFFINITY => Some(Arc::new(InterPodAffinity)),
        names::POD_TOPOLOGY_SPREAD => Some(Arc::new(PodTopologySpreadFilter {
            args: args.pod_topology_spread.cloned().unwrap_or_default(),
        })),
        _ => None,
    }
}

/// The factory for an in-tree PreScore plugin by name.
pub fn new_pre_score_plugin(
    name: &str,
    args: &FilterPluginArgs<'_>,
) -> Option<Arc<dyn PreScorePlugin>> {
    match name {
        names::TAINT_TOLERATION => Some(Arc::new(TaintToleration)),
        names::NODE_AFFINITY => Some(Arc::new(NodeAffinityPlugin::new(args.added_affinity))),
        names::NODE_RESOURCES_FIT => Some(Arc::new(ResourceScore::fit(args.fit_scorer))),
        names::NODE_RESOURCES_BALANCED_ALLOCATION => {
            Some(Arc::new(ResourceScore::balanced(args.balanced_scorer)))
        }
        names::INTER_POD_AFFINITY => Some(Arc::new(InterPodAffinityScore {
            args: args.inter_pod_affinity,
            handle: args.handle.clone(),
        })),
        names::POD_TOPOLOGY_SPREAD => Some(Arc::new(PodTopologySpreadScore {
            args: args.pod_topology_spread.cloned().unwrap_or_default(),
            handle: args.handle.clone(),
        })),
        names::VOLUME_BINDING => Some(Arc::new(VolumeBindingScore::new(
            args.volume_shape
                .map_or_else(crate::volume_binding::default_shape, <[_]>::to_vec),
        ))),
        _ => None,
    }
}

/// The factory for an in-tree Score plugin by name.
pub fn new_score_plugin(name: &str, args: &FilterPluginArgs<'_>) -> Option<Arc<dyn ScorePlugin>> {
    match name {
        names::TAINT_TOLERATION => Some(Arc::new(TaintToleration)),
        names::NODE_AFFINITY => Some(Arc::new(NodeAffinityPlugin::new(args.added_affinity))),
        names::NODE_RESOURCES_FIT => Some(Arc::new(ResourceScore::fit(args.fit_scorer))),
        names::NODE_RESOURCES_BALANCED_ALLOCATION => {
            Some(Arc::new(ResourceScore::balanced(args.balanced_scorer)))
        }
        names::DYNAMIC_RESOURCES => Some(Arc::new(DynamicResources::new(
            args.dynamic_resources.as_ref(),
        ))),
        names::IMAGE_LOCALITY => Some(Arc::new(ImageLocality)),
        names::INTER_POD_AFFINITY => Some(Arc::new(InterPodAffinityScore {
            args: args.inter_pod_affinity,
            handle: args.handle.clone(),
        })),
        names::POD_TOPOLOGY_SPREAD => Some(Arc::new(PodTopologySpreadScore {
            args: args.pod_topology_spread.cloned().unwrap_or_default(),
            handle: args.handle.clone(),
        })),
        names::VOLUME_BINDING => Some(Arc::new(VolumeBindingScore::new(
            args.volume_shape
                .map_or_else(crate::volume_binding::default_shape, <[_]>::to_vec),
        ))),
        _ => None,
    }
}

/// The factory for an in-tree Reserve plugin by name. Every extension point
/// of DynamicResources is built from the same `DynamicResourcesArgs`, as
/// upstream's single plugin instance (dynamicresources.go:150-195).
pub fn new_reserve_plugin(
    name: &str,
    args: &FilterPluginArgs<'_>,
) -> Option<Arc<dyn ReservePlugin>> {
    match name {
        names::VOLUME_BINDING => Some(Arc::new(VolumeBinding)),
        names::DYNAMIC_RESOURCES => Some(Arc::new(DynamicResources::new(
            args.dynamic_resources.as_ref(),
        ))),
        _ => None,
    }
}

/// The factory for an in-tree PreBind plugin by name (DynamicResources is
/// built from the same args as at the other extension points).
pub fn new_pre_bind_plugin(
    name: &str,
    args: &FilterPluginArgs<'_>,
) -> Option<Arc<dyn PreBindPlugin>> {
    match name {
        names::VOLUME_BINDING => Some(Arc::new(VolumeBinding)),
        names::DYNAMIC_RESOURCES => Some(Arc::new(DynamicResources::new(
            args.dynamic_resources.as_ref(),
        ))),
        _ => None,
    }
}

/// The factory for an in-tree Bind plugin by name.
pub fn new_bind_plugin(name: &str) -> Option<Arc<dyn BindPlugin>> {
    match name {
        names::DEFAULT_BINDER => Some(Arc::new(DefaultBinder)),
        _ => None,
    }
}

/// `defaultbinder.DefaultBinder`
/// (`plugins/defaultbinder/default_binder.go`): binds the pod through the
/// API (here the data plane) with a Binding to the node.
pub struct DefaultBinder;

impl Plugin for DefaultBinder {
    fn name(&self) -> &'static str {
        names::DEFAULT_BINDER
    }
}

#[async_trait]
impl BindPlugin for DefaultBinder {
    async fn bind(
        &self,
        _state: &CycleState,
        pod: &Pod,
        node_name: &str,
        handle: &dyn Handle,
    ) -> Status {
        match handle.bind_pod(pod, node_name).await {
            Ok(()) => Status::success(),
            Err(e) => Status::from_error(e),
        }
    }
}

/// The signer for an in-tree plugin by name, `None` for plugins that cannot
/// sign pods (not yet plugin objects, or without a `SignPod`).
pub fn new_sign_plugin(name: &str) -> Option<Arc<dyn SignPlugin>> {
    match name {
        names::NODE_UNSCHEDULABLE => Some(Arc::new(NodeUnschedulable)),
        names::NODE_NAME => Some(Arc::new(NodeName)),
        names::TAINT_TOLERATION => Some(Arc::new(TaintToleration)),
        names::NODE_AFFINITY => Some(Arc::new(NodeAffinityPlugin::new(None))),
        names::NODE_PORTS => Some(Arc::new(NodePorts)),
        names::NODE_DECLARED_FEATURES => Some(Arc::new(NodeDeclaredFeatures::new())),
        names::NODE_RESOURCES_FIT => Some(Arc::new(NodeResourcesFit::default())),
        names::NODE_RESOURCES_BALANCED_ALLOCATION => Some(Arc::new(BalancedAllocation)),
        names::VOLUME_RESTRICTIONS => Some(Arc::new(VolumeRestrictions)),
        names::VOLUME_ZONE => Some(Arc::new(VolumeZone)),
        names::NODE_VOLUME_LIMITS => Some(Arc::new(NodeVolumeLimits)),
        names::VOLUME_BINDING => Some(Arc::new(VolumeBinding)),
        names::DYNAMIC_RESOURCES => Some(Arc::new(DynamicResources::default())),
        names::POD_TOPOLOGY_SPREAD => Some(Arc::new(PodTopologySpread)),
        names::INTER_POD_AFFINITY => Some(Arc::new(InterPodAffinity)),
        names::IMAGE_LOCALITY => Some(Arc::new(ImageLocality)),
        _ => None,
    }
}

/// A Success status with `fragments`.
fn signed(fragments: Vec<SignFragment>) -> (Vec<SignFragment>, Status) {
    (fragments, Status::success())
}

/// `framework.ErrNotFound`-style failure reading PreFilter state: PreFilter
/// was not invoked for the plugin (`getPreFilterState`).
fn missing_state(key: &str) -> Status {
    Status::from_error(format!("reading {key:?} from cycleState: not found"))
}

/// `nodeunschedulable.ErrReasonUnschedulable`.
pub const ERR_REASON_UNSCHEDULABLE: &str = "node(s) were unschedulable";

/// `nodeunschedulable.NodeUnschedulable`
/// (`pkg/scheduler/framework/plugins/nodeunschedulable/node_unschedulable.go`):
/// filters nodes that set `node.Spec.Unschedulable=true` unless the pod
/// tolerates the `{key=node.kubernetes.io/unschedulable, effect=NoSchedule}`
/// taint.
pub struct NodeUnschedulable;

impl Plugin for NodeUnschedulable {
    fn name(&self) -> &'static str {
        names::NODE_UNSCHEDULABLE
    }
}

fn pod_tolerates_unschedulable(pod: &Pod) -> bool {
    let taint = Taint {
        key: "node.kubernetes.io/unschedulable".to_string(),
        value: None,
        effect: "NoSchedule".to_string(),
        time_added: None,
    };
    pod.spec
        .as_ref()
        .and_then(|s| s.tolerations.as_deref())
        .unwrap_or(&[])
        .iter()
        .any(|t| toleration_matches_taint(t, &taint))
}

#[async_trait]
impl FilterPlugin for NodeUnschedulable {
    async fn filter(&self, _state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let unschedulable = node_info
            .node()
            .spec
            .as_ref()
            .and_then(|s| s.unschedulable)
            .unwrap_or(false);
        if !unschedulable {
            return Status::success();
        }
        // If the pod tolerates the unschedulable taint, it also tolerates
        // `node.Spec.Unschedulable` (node_unschedulable.go:Filter).
        if !pod_tolerates_unschedulable(pod) {
            return Status::new(
                Code::UnschedulableAndUnresolvable,
                vec![ERR_REASON_UNSCHEDULABLE.to_string()],
            );
        }
        Status::success()
    }
}

/// `nodename.ErrReason`.
pub const ERR_REASON_NODE_NAME: &str = "node(s) didn't match the requested node name";

use crate::node_declared_features::NodeDeclaredFeatures;

/// `nodename.NodeName` (`plugins/nodename/node_name.go`): filters nodes that
/// do not match the name in `pod.Spec.NodeName`.
pub struct NodeName;

impl Plugin for NodeName {
    fn name(&self) -> &'static str {
        names::NODE_NAME
    }
}

#[async_trait]
impl FilterPlugin for NodeName {
    async fn filter(&self, _state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        // `nodeInfo.Node() == nil` is an Error upstream; a Node here always exists.
        let wanted = pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_deref())
            .unwrap_or("");
        if !wanted.is_empty() && wanted != node_info.node().metadata.name {
            return Status::new(
                Code::UnschedulableAndUnresolvable,
                vec![ERR_REASON_NODE_NAME.to_string()],
            );
        }
        Status::success()
    }
}

/// `tainttoleration.TaintToleration` Filter
/// (`plugins/tainttoleration/taint_toleration.go:119-132`): a node with a
/// NoSchedule/NoExecute taint the pod does not tolerate is rejected
/// (`FindMatchingUntoleratedTaint` with `DoNotScheduleTaintsFilterFunc`).
pub struct TaintToleration;

impl Plugin for TaintToleration {
    fn name(&self) -> &'static str {
        names::TAINT_TOLERATION
    }
}

#[async_trait]
impl FilterPlugin for TaintToleration {
    async fn filter(&self, _state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let taints = node_info
            .node()
            .spec
            .as_ref()
            .and_then(|s| s.taints.as_deref())
            .unwrap_or(&[]);
        let tolerations = pod
            .spec
            .as_ref()
            .and_then(|s| s.tolerations.as_deref())
            .unwrap_or(&[]);
        if !crate::queue::hints::taints::has_untolerated_do_not_schedule_taint(taints, tolerations)
        {
            return Status::success();
        }
        Status::new(
            Code::UnschedulableAndUnresolvable,
            vec!["node(s) had untolerated taint(s)".to_string()],
        )
    }
}

/// `errReasonEnforced` (node_affinity.go:66-67).
pub const ERR_REASON_ENFORCED: &str = "node(s) didn't match scheduler-enforced node affinity";
/// `ErrReasonPod` (node_affinity.go:63-64).
pub const ERR_REASON_POD: &str = "node(s) didn't match Pod's node affinity/selector";

/// `errReasonConflict` (node_affinity.go:69-70).
pub const ERR_REASON_CONFLICT: &str = "pod affinity terms conflict";

/// `preFilterStateKey` of the NodeAffinity plugin (`"PreFilter" + Name`).
const NODE_AFFINITY_STATE_KEY: &str = "PreFilterNodeAffinity";

/// `nodeaffinity.RequiredNodeAffinity` (`component-helpers/scheduling/corev1/nodeaffinity`):
/// the pod's `spec.nodeSelector` and required node affinity, which a node
/// must both match. Also the NodeAffinity plugin's `preFilterState`.
struct RequiredNodeAffinity {
    node_selector: Option<HashMap<String, String>>,
    required_affinity: Option<NodeSelector>,
}

impl RequiredNodeAffinity {
    /// `GetRequiredNodeAffinity(pod)`.
    fn from_pod(pod: &Pod) -> Self {
        let spec = pod.spec.as_ref();
        Self {
            node_selector: spec.and_then(|s| s.node_selector.clone()),
            required_affinity: spec
                .and_then(|s| s.affinity.as_ref())
                .and_then(|a| a.node_affinity.as_ref())
                .and_then(|na| {
                    na.required_during_scheduling_ignored_during_execution
                        .clone()
                }),
        }
    }

    /// `RequiredNodeAffinity.Match`.
    fn matches(&self, node: &Node) -> bool {
        if let Some(selector) = &self.node_selector {
            let ok = match node.metadata.labels.as_ref() {
                None => selector.is_empty(),
                Some(l) => selector.iter().all(|(k, v)| l.get(k) == Some(v)),
            };
            if !ok {
                return false;
            }
        }
        match &self.required_affinity {
            Some(required) => kubernetes_rs_common::affinity::matches_node_selector(node, required),
            None => true,
        }
    }
}

/// `nodeaffinity.NodeAffinity` (`plugins/nodeaffinity/node_affinity.go`).
///
/// PreFilter (:159-209) skips pods the plugin has nothing to do with,
/// caches `GetRequiredNodeAffinity(pod)` in CycleState, and narrows the
/// candidate nodes when every required term pins `metadata.name` through a
/// `matchFields` `In` requirement. Filter (:217-238) checks the
/// scheduler-enforced `addedAffinity` first, then the cached pod
/// selector/affinity (recomputed from the pod when PreFilter did not run, as
/// upstream does at :225-231).
pub struct NodeAffinityPlugin {
    /// `addedNodeSelector`.
    added_node_selector: Option<NodeSelector>,
    /// `addedPrefSchedTerms`.
    added_pref_sched_terms: Option<Vec<PreferredSchedulingTerm>>,
}

impl NodeAffinityPlugin {
    pub fn new(added_affinity: Option<&NodeAffinity>) -> Self {
        Self {
            added_node_selector: added_affinity.and_then(|a| {
                a.required_during_scheduling_ignored_during_execution
                    .clone()
            }),
            added_pref_sched_terms: added_affinity.and_then(|a| {
                a.preferred_during_scheduling_ignored_during_execution
                    .clone()
            }),
        }
    }
}

impl Plugin for NodeAffinityPlugin {
    fn name(&self) -> &'static str {
        names::NODE_AFFINITY
    }
}

#[async_trait]
impl PreFilterPlugin for NodeAffinityPlugin {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        _handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        let spec = pod.spec.as_ref();
        let required = spec
            .and_then(|s| s.affinity.as_ref())
            .and_then(|a| a.node_affinity.as_ref())
            .and_then(|na| {
                na.required_during_scheduling_ignored_during_execution
                    .as_ref()
            });
        if required.is_none()
            && self.added_node_selector.is_none()
            && spec.is_none_or(|s| s.node_selector.is_none())
        {
            // NodeAffinity Filter has nothing to do with the Pod.
            return (None, Status::new(Code::Skip, Vec::new()));
        }

        state.write(NODE_AFFINITY_STATE_KEY, RequiredNodeAffinity::from_pod(pod));

        let Some(required) = required.filter(|r| !r.node_selector_terms.is_empty()) else {
            return (None, Status::success());
        };

        // Check if there is affinity to a specific node and return it.
        let mut node_names: Option<HashSet<String>> = None;
        for term in &required.node_selector_terms {
            let mut term_node_names: Option<HashSet<String>> = None;
            for r in term.match_fields.iter().flatten() {
                if r.key == "metadata.name" && r.operator == "In" {
                    // The requirements are ANDed, so intersect the nodes.
                    let s: HashSet<String> = r.values.iter().flatten().cloned().collect();
                    term_node_names = Some(match term_node_names {
                        None => s,
                        Some(t) => t.intersection(&s).cloned().collect(),
                    });
                }
            }
            let Some(term_node_names) = term_node_names else {
                // This term has no node.Name field affinity, so all nodes
                // are eligible because the terms are ORed.
                return (None, Status::success());
            };
            node_names
                .get_or_insert_with(HashSet::new)
                .extend(term_node_names);
        }
        match node_names {
            // Every term has conflicting affinity to node.Name: the pod will
            // not match any node.
            Some(n) if n.is_empty() => (
                None,
                Status::new(
                    Code::UnschedulableAndUnresolvable,
                    vec![ERR_REASON_CONFLICT.to_string()],
                ),
            ),
            Some(n) => (
                Some(PreFilterResult {
                    node_names: Some(n),
                }),
                Status::success(),
            ),
            None => (None, Status::success()),
        }
    }
}

#[async_trait]
impl FilterPlugin for NodeAffinityPlugin {
    async fn filter(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let node = node_info.node();
        if let Some(added) = &self.added_node_selector {
            if !kubernetes_rs_common::affinity::matches_node_selector(node, added) {
                return Status::new(
                    Code::UnschedulableAndUnresolvable,
                    vec![ERR_REASON_ENFORCED.to_string()],
                );
            }
        }
        // Fall back to computing the required selector here when PreFilter
        // is disabled.
        let matched = match state.read::<RequiredNodeAffinity>(NODE_AFFINITY_STATE_KEY) {
            Some(s) => s.matches(node),
            None => RequiredNodeAffinity::from_pod(pod).matches(node),
        };
        if !matched {
            return Status::new(
                Code::UnschedulableAndUnresolvable,
                vec![ERR_REASON_POD.to_string()],
            );
        }
        Status::success()
    }
}

/// `nodeports.ErrReason`.
pub const ERR_REASON_NODE_PORTS: &str =
    "node(s) didn't have free ports for the requested pod ports";

/// `preFilterStateKey` of the NodePorts plugin.
const NODE_PORTS_STATE_KEY: &str = "PreFilterNodePorts";

/// `nodeports.preFilterState`: the pod's wanted (hostPort, protocol, hostIP).
struct NodePortsState(Vec<(u16, String, String)>);

/// `nodeports.NodePorts` (`plugins/nodeports/node_ports.go`): PreFilter
/// (:75-83) caches the pod's host ports in CycleState, and returns Skip when
/// it has none so Filter does not run; Filter (:162-174) checks that they
/// are free on the node, and is an Error if PreFilter state is missing.
pub struct NodePorts;

impl Plugin for NodePorts {
    fn name(&self) -> &'static str {
        names::NODE_PORTS
    }
}

#[async_trait]
impl PreFilterPlugin for NodePorts {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        _handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        let wanted = crate::advanced::collect_host_ports(pod);
        // Skip if a pod has no ports.
        if wanted.is_empty() {
            return (None, Status::new(Code::Skip, Vec::new()));
        }
        state.write(NODE_PORTS_STATE_KEY, NodePortsState(wanted));
        (None, Status::success())
    }
}

#[async_trait]
impl FilterPlugin for NodePorts {
    async fn filter(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let Some(NodePortsState(wanted)) = state.read(NODE_PORTS_STATE_KEY) else {
            return missing_state(NODE_PORTS_STATE_KEY);
        };
        if crate::advanced::fits_host_ports(
            &node_info.node().metadata.name,
            wanted,
            node_info.pods(),
        ) {
            return Status::success();
        }
        Status::new(Code::Unschedulable, vec![ERR_REASON_NODE_PORTS.to_string()])
    }
}

/// `noderesources.Fit` Filter (`plugins/noderesources/fit.go:586-619`,
/// `fitsRequest` :649-736): the node must have room for the pod's requests
/// (cpu, memory, ephemeral-storage, scalar/extended resources) and for one
/// more pod.
///
/// PreFilter (:304-318) computes the pod's request once into CycleState;
/// Filter (:586-619) reads it, and is an Error if it is missing.
///
/// Deviations:
/// - PreFilter's SidecarContainers-disabled rejection and pod-level
///   resources are not ported (restartable init containers are always
///   supported here).
/// - The DRA extended-resource delegation (`shouldDelegateResourceToDRA`) is
///   not honoured yet.
#[derive(Default)]
pub struct NodeResourcesFit {
    pub ignored: FitIgnoredResources,
}

/// `NodeResourcesFitArgs.IgnoredResources` and `IgnoredResourceGroups`
/// (fit.go:93-94, :218-219): extended resources, by name or by group
/// (the part before the `/`), that Filter does not check.
#[derive(Default, Clone, Debug)]
pub struct FitIgnoredResources {
    pub resources: HashSet<String>,
    pub groups: HashSet<String>,
}

impl FitIgnoredResources {
    /// The skip in `fitsRequest` (fit.go:710-718): only extended resources
    /// can be ignored.
    fn ignores(&self, name: &str) -> bool {
        if !kubernetes_rs_common::quota::is_extended_resource_name(name) {
            return false;
        }
        // rName is guaranteed to have a slash due to API validation.
        let prefix = if self.groups.is_empty() {
            ""
        } else {
            name.split('/').next().unwrap_or("")
        };
        self.resources.contains(name) || self.groups.contains(prefix)
    }
}

impl Plugin for NodeResourcesFit {
    fn name(&self) -> &'static str {
        names::NODE_RESOURCES_FIT
    }
}

/// The pods `NodeInfo` holds: the scheduler's pod informer leaves out the
/// terminal ones (`status.phase!=Succeeded,status.phase!=Failed`), while
/// terminating pods still count against the node until they are gone.
pub(crate) fn counts_against_node(pod: &Pod) -> bool {
    !matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_ref()),
        Some(kubernetes_rs_common::types::Phase::Succeeded)
            | Some(kubernetes_rs_common::types::Phase::Failed)
    )
}

/// `preFilterStateKey` of the NodeResourcesFit plugin.
const NODE_RESOURCES_FIT_STATE_KEY: &str = "PreFilterNodeResourcesFit";

/// `noderesources.preFilterState`: the pod's computed resource request.
struct FitState(HashMap<String, i64>);

#[async_trait]
impl PreFilterPlugin for NodeResourcesFit {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        _handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        state.write(
            NODE_RESOURCES_FIT_STATE_KEY,
            FitState(crate::advanced::pod_request_amounts(pod)),
        );
        (None, Status::success())
    }
}

#[async_trait]
impl FilterPlugin for NodeResourcesFit {
    async fn filter(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        use crate::advanced::{parse_resource_quantity, pod_request_amounts};
        use crate::score::is_scalar_resource_name;

        let Some(FitState(request)) = state.read(NODE_RESOURCES_FIT_STATE_KEY) else {
            return missing_state(NODE_RESOURCES_FIT_STATE_KEY);
        };
        // A node that reports no allocatable has none of any resource, so
        // `GetAllowedPodNumber()` is 0 and the pod does not fit ("Too many
        // pods"), as for any node out of room.
        let no_allocatable = HashMap::new();
        let allocatable = node_info
            .node()
            .status
            .as_ref()
            .and_then(|s| s.allocatable.as_ref())
            .unwrap_or(&no_allocatable);
        let alloc = |name: &str| -> i64 {
            allocatable
                .get(name)
                .map(|q| parse_resource_quantity(q, name))
                .unwrap_or(0)
        };

        // `NodeInfo.Requested` and `len(GetPods())` over the node's pods.
        let mut requested: HashMap<String, i64> = HashMap::new();
        let mut pod_count = 0i64;
        for p in node_info.pods().filter(|p| counts_against_node(p)) {
            pod_count += 1;
            for (k, v) in pod_request_amounts(p) {
                *requested.entry(k).or_insert(0) += v;
            }
        }
        let used = |name: &str| requested.get(name).copied().unwrap_or(0);

        // (reason, unresolvable)
        let mut insufficient: Vec<(String, bool)> = Vec::new();

        let allowed_pod_number = alloc("pods");
        if pod_count + 1 > allowed_pod_number {
            insufficient.push(("Too many pods".to_string(), false));
        }

        let want = |name: &str| request.get(name).copied().unwrap_or(0);
        let scalars: Vec<(&String, &i64)> = {
            let mut v: Vec<_> = request
                .iter()
                .filter(|(k, v)| is_scalar_resource_name(k) && **v != 0)
                .collect();
            v.sort();
            v
        };
        if want("cpu") == 0
            && want("memory") == 0
            && want("ephemeral-storage") == 0
            && scalars.is_empty()
        {
            return Self::status(insufficient);
        }

        for (name, reason) in [
            ("cpu", "Insufficient cpu"),
            ("memory", "Insufficient memory"),
            ("ephemeral-storage", "Insufficient ephemeral-storage"),
        ] {
            let w = want(name);
            if w > 0 && w > alloc(name) - used(name) {
                insufficient.push((reason.to_string(), w > alloc(name)));
            }
        }
        for (name, w) in scalars {
            if self.ignored.ignores(name) {
                continue;
            }
            if *w > alloc(name) - used(name) {
                insufficient.push((format!("Insufficient {name}"), *w > alloc(name)));
            }
        }
        Self::status(insufficient)
    }
}

impl NodeResourcesFit {
    /// The status `Filter` builds from the insufficient resources
    /// (fit.go:604-617): all reasons are kept, and any unresolvable one makes
    /// the status UnschedulableAndUnresolvable.
    fn status(insufficient: Vec<(String, bool)>) -> Status {
        if insufficient.is_empty() {
            return Status::success();
        }
        let code = if insufficient.iter().any(|(_, unresolvable)| *unresolvable) {
            Code::UnschedulableAndUnresolvable
        } else {
            Code::Unschedulable
        };
        Status::new(code, insufficient.into_iter().map(|(r, _)| r).collect())
    }
}

pub use crate::pod_topology_spread_filter::{
    ERR_REASON_CONSTRAINTS_NOT_MATCH, ERR_REASON_NODE_LABEL_NOT_MATCH,
};

/// `preFilterStateKey` of the PodTopologySpread plugin.
const POD_TOPOLOGY_SPREAD_STATE_KEY: &str = "PreFilterPodTopologySpread";

/// `podtopologyspread.PodTopologySpread` signer (see [`PodTopologySpreadFilter`]
/// for PreFilter and Filter, [`PodTopologySpreadScore`] for scoring).
pub struct PodTopologySpread;

impl Plugin for PodTopologySpread {
    fn name(&self) -> &'static str {
        names::POD_TOPOLOGY_SPREAD
    }
}

/// `podtopologyspread.PodTopologySpread` PreFilter and Filter
/// (`plugins/podtopologyspread/filtering.go:154-163`, `:321-358`) over
/// [`crate::pod_topology_spread_filter`]: a node violating a `DoNotSchedule`
/// constraint is Unschedulable, a node missing a constraint's topology label
/// UnschedulableAndUnresolvable.
///
/// `PreFilterExtensions` (`filtering.go:186-213`) patch the counts for the
/// preemption dry run and nominated pods.
#[derive(Default)]
pub struct PodTopologySpreadFilter {
    pub args: crate::pod_topology_spread_score::Args,
}

impl Plugin for PodTopologySpreadFilter {
    fn name(&self) -> &'static str {
        names::POD_TOPOLOGY_SPREAD
    }
}

#[async_trait]
impl PreFilterPlugin for PodTopologySpreadFilter {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        use crate::pod_topology_spread_score as pts;
        let default_selector = if pts::needs_default_selector_for(pod, &self.args, "DoNotSchedule")
        {
            match handle.default_selector_inputs(pod).await {
                Ok(inputs) => Some(pts::default_selector(pod, &inputs)),
                Err(e) => return (None, Status::from_error(format!("reading listers: {e}"))),
            }
        } else {
            None
        };
        let by_node = pts::pods_by_node(all_pods);
        match crate::pod_topology_spread_filter::pre_filter(
            pod,
            nodes,
            &by_node,
            &self.args,
            default_selector.as_ref(),
        ) {
            Ok(Some(s)) => {
                state.write_cloneable(POD_TOPOLOGY_SPREAD_STATE_KEY, s);
                (None, Status::success())
            }
            Ok(None) => (None, Status::new(Code::Skip, Vec::new())),
            Err(e) => (None, Status::from_error(e)),
        }
    }

    fn pre_filter_extensions(&self) -> Option<&dyn PreFilterExtensions> {
        Some(self)
    }
}

/// Patches the PodTopologySpread state: `getPreFilterState` +
/// `updateWithPod` (`filtering.go:186-213`).
fn update_pts_state(
    state: &mut CycleState,
    pod_to_schedule: &Pod,
    pod: &Pod,
    node_info: &NodeInfo<'_>,
    delta: i64,
) -> Status {
    match state.read_mut::<crate::pod_topology_spread_filter::PreFilterState>(
        POD_TOPOLOGY_SPREAD_STATE_KEY,
    ) {
        Some(s) => {
            s.update_with_pod(pod, pod_to_schedule, node_info.node(), delta);
            Status::success()
        }
        None => Status::from_error(format!(
            "reading {POD_TOPOLOGY_SPREAD_STATE_KEY:?} from cycleState: not found"
        )),
    }
}

impl PreFilterExtensions for PodTopologySpreadFilter {
    fn add_pod(
        &self,
        state: &mut CycleState,
        pod_to_schedule: &Pod,
        pod_to_add: &Pod,
        node_info: &NodeInfo<'_>,
    ) -> Status {
        update_pts_state(state, pod_to_schedule, pod_to_add, node_info, 1)
    }

    fn remove_pod(
        &self,
        state: &mut CycleState,
        pod_to_schedule: &Pod,
        pod_to_remove: &Pod,
        node_info: &NodeInfo<'_>,
    ) -> Status {
        update_pts_state(state, pod_to_schedule, pod_to_remove, node_info, -1)
    }
}

#[async_trait]
impl FilterPlugin for PodTopologySpreadFilter {
    async fn filter(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let Some(s) = state.read::<crate::pod_topology_spread_filter::PreFilterState>(
            POD_TOPOLOGY_SPREAD_STATE_KEY,
        ) else {
            return missing_state(POD_TOPOLOGY_SPREAD_STATE_KEY);
        };
        match crate::pod_topology_spread_filter::filter(s, pod, node_info.node()) {
            None => Status::success(),
            Some((reason, true)) => {
                Status::new(Code::UnschedulableAndUnresolvable, vec![reason.to_string()])
            }
            Some((reason, false)) => Status::new(Code::Unschedulable, vec![reason.to_string()]),
        }
    }
}

pub use crate::inter_pod_affinity_filter::{
    ERR_REASON_AFFINITY_RULES_NOT_MATCH, ERR_REASON_ANTI_AFFINITY_RULES_NOT_MATCH,
    ERR_REASON_EXISTING_ANTI_AFFINITY_RULES_NOT_MATCH,
};

/// `preFilterStateKey` of the InterPodAffinity plugin.
const INTER_POD_AFFINITY_STATE_KEY: &str = "PreFilterInterPodAffinity";

/// `interpodaffinity.InterPodAffinity` PreFilter and Filter
/// (`plugins/interpodaffinity/filtering.go:277-310`, `:424-432`) over
/// [`crate::inter_pod_affinity_filter`]: required pod affinity unmet is
/// UnschedulableAndUnresolvable, required pod anti-affinity violated (the
/// incoming pod's, or an existing pod's against the incoming pod) is
/// Unschedulable.
///
/// `PreFilterExtensions` (`filtering.go:312-342`) patch the counts for the
/// preemption dry run and nominated pods.
pub struct InterPodAffinity;

impl Plugin for InterPodAffinity {
    fn name(&self) -> &'static str {
        names::INTER_POD_AFFINITY
    }
}

#[async_trait]
impl PreFilterPlugin for InterPodAffinity {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        use crate::inter_pod_affinity_filter as ipa;
        let namespaces = if ipa::needs_namespaces(pod, all_pods) {
            match handle.list_namespaces().await {
                Ok(n) => n,
                Err(e) => return (None, Status::from_error(format!("listing namespaces: {e}"))),
            }
        } else {
            Vec::new()
        };
        match ipa::pre_filter(pod, nodes, all_pods, &namespaces) {
            Ok(Some(s)) => {
                state.write_cloneable(INTER_POD_AFFINITY_STATE_KEY, s);
                (None, Status::success())
            }
            Ok(None) => (None, Status::new(Code::Skip, Vec::new())),
            Err(ipa::PreFilterError::Unresolvable(m)) => (
                None,
                Status::new(Code::UnschedulableAndUnresolvable, vec![m]),
            ),
            Err(ipa::PreFilterError::Error(m)) => (None, Status::from_error(m)),
        }
    }

    fn pre_filter_extensions(&self) -> Option<&dyn PreFilterExtensions> {
        Some(self)
    }
}

/// `getPreFilterState` + `updateWithPod` (`filtering.go:312-342`).
fn update_ipa_state(
    state: &mut CycleState,
    pod: &Pod,
    node_info: &NodeInfo<'_>,
    multiplier: i64,
) -> Status {
    match state
        .read_mut::<crate::inter_pod_affinity_filter::PreFilterState>(INTER_POD_AFFINITY_STATE_KEY)
    {
        Some(s) => {
            s.update_with_pod(pod, node_info.node(), multiplier);
            Status::success()
        }
        None => Status::from_error(format!(
            "error reading {INTER_POD_AFFINITY_STATE_KEY:?} from cycleState: not found"
        )),
    }
}

impl PreFilterExtensions for InterPodAffinity {
    fn add_pod(
        &self,
        state: &mut CycleState,
        _pod_to_schedule: &Pod,
        pod_to_add: &Pod,
        node_info: &NodeInfo<'_>,
    ) -> Status {
        update_ipa_state(state, pod_to_add, node_info, 1)
    }

    fn remove_pod(
        &self,
        state: &mut CycleState,
        _pod_to_schedule: &Pod,
        pod_to_remove: &Pod,
        node_info: &NodeInfo<'_>,
    ) -> Status {
        update_ipa_state(state, pod_to_remove, node_info, -1)
    }
}

#[async_trait]
impl FilterPlugin for InterPodAffinity {
    async fn filter(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let Some(s) = state
            .read::<crate::inter_pod_affinity_filter::PreFilterState>(INTER_POD_AFFINITY_STATE_KEY)
        else {
            return missing_state(INTER_POD_AFFINITY_STATE_KEY);
        };
        match crate::inter_pod_affinity_filter::filter(s, node_info.node()) {
            None => Status::success(),
            Some((reason, true)) => {
                Status::new(Code::UnschedulableAndUnresolvable, vec![reason.to_string()])
            }
            Some((reason, false)) => Status::new(Code::Unschedulable, vec![reason.to_string()]),
        }
    }
}

/// `preFilterStateKey` of the NodeVolumeLimits plugin.
const NODE_VOLUME_LIMITS_STATE_KEY: &str = "PreFilterNodeVolumeLimits";

/// The listers Filter reads, snapshotted once per cycle by PreFilter.
struct NodeVolumeLimitsState(crate::node_volume_limits::NodeVolumeLimitsSnapshot);

/// `nodevolumelimits.CSILimits` (`plugins/nodevolumelimits/csi.go`):
/// PreFilter (:219-229) returns Skip for a pod without PVC, ephemeral or
/// inline-migratable volumes; Filter (:236-345) counts the node's attached
/// CSI volumes against the driver limits.
///
/// Deviation: upstream's plugin holds informer-backed listers; here PreFilter
/// takes one snapshot of them through the [`Handle`] and Filter reads it from
/// CycleState. A Filter without that state (PreFilter not enabled for the
/// profile) does not check, as before this plugin was an object. A failed
/// snapshot is a PreFilter error, which aborts the cycle
/// (schedule_one.go:496-497).
pub struct NodeVolumeLimits;

impl Plugin for NodeVolumeLimits {
    fn name(&self) -> &'static str {
        names::NODE_VOLUME_LIMITS
    }
}

#[async_trait]
impl PreFilterPlugin for NodeVolumeLimits {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        if !crate::node_volume_limits::CsiLimits::pre_filter(pod) {
            return (None, Status::new(Code::Skip, Vec::new()));
        }
        match handle.node_volume_limits_snapshot().await {
            Ok(snap) => {
                state.write(NODE_VOLUME_LIMITS_STATE_KEY, NodeVolumeLimitsState(snap));
                (None, Status::success())
            }
            Err(e) => (None, Status::from_error(e)),
        }
    }
}

#[async_trait]
impl FilterPlugin for NodeVolumeLimits {
    async fn filter(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        use crate::node_volume_limits::{CsiLimits, FilterStatus};
        let Some(NodeVolumeLimitsState(snap)) = state.read(NODE_VOLUME_LIMITS_STATE_KEY) else {
            return Status::success();
        };
        let on_node: Vec<&Pod> = node_info.pods().collect();
        match CsiLimits::new(snap).filter(pod, node_info.node(), &on_node) {
            FilterStatus::Success => Status::success(),
            FilterStatus::Unschedulable(m) => Status::new(Code::Unschedulable, vec![m]),
            FilterStatus::UnschedulableAndUnresolvable(m) => {
                Status::new(Code::UnschedulableAndUnresolvable, vec![m])
            }
            FilterStatus::Error(m) => Status::from_error(m),
        }
    }
}

/// `stateKey` of the VolumeBinding plugin.
const VOLUME_BINDING_STATE_KEY: &str = "PreFilterVolumeBinding";

/// `volumebinding.stateData`: the listers snapshot and the pod's claims from
/// PreFilter, and Filter's per-node result.
struct VolumeBindingFilterState {
    snap: crate::volume_binding::VolumeSnapshot,
    claims: crate::volume_binding::PodVolumeClaims,
    /// `podVolumesByNode` and `allBound`; Filter and Reserve run on a shared
    /// `&CycleState`, so this is behind a lock (upstream's `state.Lock()`).
    bind: std::sync::Mutex<crate::volume_bind::VolumeBindingState>,
}

/// Forget the per-node results of an earlier pass over the nodes.
pub fn clear_pod_volumes_by_node(state: &CycleState) {
    if let Some(s) = state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) {
        s.bind
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pod_volumes_by_node
            .clear();
    }
}

/// `stateData.podVolumesByNode` as the VolumeBinding Filter left it (empty
/// when the plugin did not run).
pub fn pod_volumes_by_node(
    state: &CycleState,
) -> HashMap<String, crate::volume_binding::PodVolumes> {
    state
        .read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY)
        .map(|s| {
            s.bind
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pod_volumes_by_node
                .clone()
        })
        .unwrap_or_default()
}

/// `volumebinding.VolumeBinding` PreFilter and Filter
/// (`plugins/volumebinding/volume_binding.go:360-390`, `:424-453`). PreFilter:
/// a pod without PVCs is Skip; a missing/lost/deleting PVC or an unbound
/// Immediate claim is UnschedulableAndUnresolvable; other failures are
/// Errors. Filter (`FindPodVolumes`): bound PV node affinity and matching or
/// provisionable unbound WaitForFirstConsumer claims, UnschedulableAndUnresolvable
/// with the binder's reasons otherwise.
///
/// Reserve (:531-553), PreBindPreFlight/PreBind (:555-601) and Unreserve
/// (:603-615) follow below; scoring is [`VolumeBindingScore`].
pub struct VolumeBinding;

impl Plugin for VolumeBinding {
    fn name(&self) -> &'static str {
        names::VOLUME_BINDING
    }
}

#[async_trait]
impl PreFilterPlugin for VolumeBinding {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        use crate::volume_binding::{self, PreFilterOutcome};
        // If the pod does not reference any PVC, there is nothing to do.
        if !volume_binding::pod_references_pvcs(pod) {
            return (None, Status::new(Code::Skip, Vec::new()));
        }
        let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
        let snap = match handle.volume_binding_snapshot(ns).await {
            Ok(snap) => snap,
            Err(e) => return (None, Status::from_error(e)),
        };
        match volume_binding::pre_filter(pod, &snap) {
            PreFilterOutcome::Skip => (None, Status::new(Code::Skip, Vec::new())),
            PreFilterOutcome::Unresolvable(m) => (
                None,
                Status::new(Code::UnschedulableAndUnresolvable, vec![m]),
            ),
            PreFilterOutcome::Error(m) => (None, Status::from_error(m)),
            PreFilterOutcome::Ready(claims) => {
                state.write(
                    VOLUME_BINDING_STATE_KEY,
                    VolumeBindingFilterState {
                        snap,
                        claims,
                        bind: Default::default(),
                    },
                );
                (None, Status::success())
            }
        }
    }
}

#[async_trait]
impl FilterPlugin for VolumeBinding {
    async fn filter(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let Some(s) = state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) else {
            return missing_state(VOLUME_BINDING_STATE_KEY);
        };
        let node = node_info.node();
        match crate::volume_binding::find_pod_volumes(pod, &s.claims, node, &s.snap) {
            Err(e) => Status::from_error(e),
            Ok((_, reasons)) if !reasons.is_empty() => Status::new(
                Code::UnschedulableAndUnresolvable,
                reasons.into_iter().map(str::to_string).collect(),
            ),
            Ok((vols, _)) => {
                let mut b = s.bind.lock().unwrap_or_else(|e| e.into_inner());
                // `state.hasStaticBindings` is derived from the map by
                // `pre_score_skip`.
                b.pod_volumes_by_node
                    .insert(node.metadata.name.clone(), vols);
                Status::success()
            }
        }
    }
}

/// `volumebinding.VolumeBinding` Reserve, PreBindPreFlight, PreBind and
/// Unreserve (`volume_binding.go:531-615`), over [`crate::volume_bind`] through
/// the [`Handle`]'s binder.
///
/// Deviation: a pod without PVCs has no VolumeBinding state here (upstream's
/// PreFilter writes an empty `stateData` before its `Skip`); every hook is
/// then a no-op, as it is for the empty state.
#[async_trait]
impl ReservePlugin for VolumeBinding {
    /// volume_binding.go Reserve (:531-553).
    async fn reserve(
        &self,
        state: &CycleState,
        pod: &Pod,
        node_name: &str,
        handle: &dyn Handle,
    ) -> Status {
        let Some(s) = state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) else {
            return Status::success();
        };
        let mut b = s.bind.lock().unwrap_or_else(|e| e.into_inner());
        match handle.volume_reserve(&mut b, pod, node_name) {
            Ok(()) => Status::success(),
            Err(e) => Status::from_error(e),
        }
    }

    /// volume_binding.go Unreserve (:603-615).
    async fn unreserve(&self, state: &CycleState, pod: &Pod, node_name: &str, handle: &dyn Handle) {
        let Some(s) = state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) else {
            return;
        };
        let b = s.bind.lock().unwrap_or_else(|e| e.into_inner());
        handle.volume_unreserve(&b, pod, node_name);
    }
}

#[async_trait]
impl PreBindPlugin for VolumeBinding {
    /// volume_binding.go PreBindPreFlight (:555-568).
    fn pre_bind_pre_flight(&self, state: &CycleState, _pod: &Pod, node_name: &str) -> Status {
        use crate::volume_bind::PreBindPreFlight;
        let Some(s) = state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) else {
            return Status::new(Code::Skip, Vec::new());
        };
        let b = s.bind.lock().unwrap_or_else(|e| e.into_inner());
        match crate::volume_bind::pre_bind_preflight(&b, node_name) {
            Ok(PreBindPreFlight::Skip) => Status::new(Code::Skip, Vec::new()),
            Ok(PreBindPreFlight::Run) => Status::success(),
            Err(e) => Status::from_error(e),
        }
    }

    /// volume_binding.go PreBind (:570-601). `BindPodVolumes` polls, so it
    /// runs on a copy of the state that is stored back for `Unreserve`.
    async fn pre_bind(
        &self,
        state: &CycleState,
        pod: &Pod,
        node_name: &str,
        handle: &dyn Handle,
    ) -> Status {
        let Some(s) = state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) else {
            return Status::success();
        };
        let mut working = s.bind.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let result = handle.volume_pre_bind(&mut working, pod, node_name).await;
        *s.bind.lock().unwrap_or_else(|e| e.into_inner()) = working;
        match result {
            Ok(()) => Status::success(),
            Err(e) => Status::from_error(e),
        }
    }
}

/// How long PreFilter retries `ListAllAllocatedDevices`
/// (`wait.PollUntilContextTimeout`, dynamicresources.go:522).
const ALLOCATED_DEVICES_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// `stateKey` of the DynamicResources plugin.
const DYNAMIC_RESOURCES_STATE_KEY: &str = "PreFilterDynamicResources";

/// `dynamicresources.stateData`: the pod's resolved claims, and the
/// ResourceSlices when an allocated claim has devices to place.
#[derive(Default)]
struct DynamicResourcesState {
    claims: Vec<kubernetes_rs_common::resources::ResourceClaim>,
    slices: Vec<kubernetes_rs_common::resources::ResourceSlice>,
    /// `stateData.allocator`: set when the scheduler has claims to allocate.
    allocator: Option<crate::dra_setup::AllocatorSetup>,
    /// `stateData.nodeAllocations`: what Filter's `Allocate` found per node,
    /// for Reserve.
    node_allocations: std::sync::Mutex<
        std::collections::HashMap<
            String,
            Vec<kubernetes_rs_common::resources::dra::AllocationResult>,
        >,
    >,
    /// `informationsForClaim[index].allocation`: the allocation Reserve
    /// picked for the claim at `index`, which PreBind writes.
    allocations: std::sync::Mutex<
        std::collections::HashMap<usize, kubernetes_rs_common::resources::dra::AllocationResult>,
    >,
    /// `stateData.unavailableClaims`: claims whose allocation is not usable
    /// on some node (node selector mismatch, binding failure or timeout),
    /// which PostFilter may deallocate.
    unavailable_claims: std::sync::Mutex<std::collections::BTreeSet<usize>>,
    /// `state.claims.set(index, claim)` (dynamicresources.go:1100-1101): the
    /// claims as PreBind updated them, for Unreserve.
    updated: std::sync::Mutex<
        std::collections::HashMap<usize, kubernetes_rs_common::resources::ResourceClaim>,
    >,
}

/// The ResourceSlices PreFilter stored for the cycle (after DeviceTaintRule
/// patching), for tests that assert the patched result.
#[doc(hidden)]
pub fn dynamic_resources_state_slices(
    state: &CycleState,
) -> Option<Vec<kubernetes_rs_common::resources::ResourceSlice>> {
    state
        .read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY)
        .map(|s| s.slices.clone())
}

/// `dynamicresources.DynamicResources` (`plugins/dynamicresources/dynamicresources.go`):
/// PreFilter (:402-) resolves the pod's ResourceClaims (a missing or deleting
/// claim is UnschedulableAndUnresolvable, :350-395) and Skips pods without
/// any; Filter (:631-) rejects a node outside an allocated claim's node
/// selector.
///
/// Filter runs the structured-parameters allocator (`dra_allocate`) for the
/// claims that are not allocated yet and keeps the per-node result for Reserve.
///
/// Deviations: an allocated claim's devices must be
/// advertised by a ResourceSlice of the node (driver, pool, device). A
/// ResourceClaimTemplate reference is resolved through the pod's
/// `status.resourceClaimStatuses` and the claim's owner is checked
/// (`resourceclaim.Name`/`IsForPod`, see [`crate::dra_claim`]);
/// extended-resource DRA, device binding conditions and the corresponding
/// parts of PreBind are not ported. The in-flight map lives in a scheduler-wide
/// [`crate::dra_allocated::ClaimTracker`] next to the claim assume cache and
/// the `AllocatedDevices` its events maintain. The pod's own claims are read
/// from the apiserver, not from that cache. Claims and slices are read once in
/// PreFilter rather than per node.
pub struct DynamicResources {
    /// `pl.filterTimeout` (dynamicresources.go:141); only used with
    /// `DRASchedulerFilterTimeout`, which the defaulting already accounts for.
    pub filter_timeout: Option<std::time::Duration>,
    /// `pl.bindingTimeout` (dynamicresources.go:142).
    pub binding_timeout: Option<std::time::Duration>,
    /// The poll interval of `PreBind`'s wait for binding conditions
    /// (`wait.PollUntilContextTimeout(ctx, 5*time.Second, ..)`, :1109).
    pub binding_poll: std::time::Duration,
}

impl Default for DynamicResources {
    /// `SetDefaults_DynamicResourcesArgs` for the default feature gates.
    fn default() -> Self {
        Self::new(None)
    }
}

impl DynamicResources {
    /// `New` (dynamicresources.go:150-195): the timeouts from the plugin's
    /// args, or the scheme defaults when the profile has none. A non-positive
    /// timeout means none (`pl.filterTimeout > 0`, :693).
    pub fn new(args: Option<&crate::scheduler_config::DynamicResourcesArgs>) -> Self {
        let mut a = args.cloned().unwrap_or_default();
        if args.is_none() {
            a.set_defaults(crate::scheduler_config::DynamicResourcesFeatures::from_gates());
        }
        let duration = |n: Option<i64>| {
            n.filter(|n| *n > 0)
                .map(|n| std::time::Duration::from_nanos(n as u64))
        };
        Self {
            filter_timeout: duration(a.filter_timeout),
            binding_timeout: duration(a.binding_timeout),
            binding_poll: std::time::Duration::from_secs(5),
        }
    }

    /// Both gates of `pl.fts.EnableDRADeviceBindingConditions &&
    /// pl.fts.EnableDRAResourceClaimDeviceStatus` (dynamicresources.go:1093).
    fn binding_conditions_enabled() -> bool {
        use kubernetes_rs_common::feature_gates::{enabled, Feature};
        enabled(Feature::DRADeviceBindingConditions)
            && enabled(Feature::DRAResourceClaimDeviceStatus)
    }

    /// `isClaimTimeout` (dynamicresources.go:1318-1337): the binding timeout
    /// of a claim whose allocation lists binding conditions has passed.
    fn is_claim_timeout(&self, claim: &kubernetes_rs_common::resources::ResourceClaim) -> bool {
        if !Self::binding_conditions_enabled() {
            return false;
        }
        let Some(allocation) = claim.status.as_ref().and_then(|s| s.allocation.as_ref()) else {
            return false;
        };
        let Some(stamp) = allocation.allocation_timestamp else {
            return false;
        };
        let timeout = self.binding_timeout.unwrap_or_default();
        allocation
            .devices
            .results
            .iter()
            .any(|r| !r.binding_conditions.is_empty())
            && stamp + chrono::Duration::from_std(timeout).unwrap_or_default() < chrono::Utc::now()
    }

    /// `isPodReadyForBinding` (dynamicresources.go:1342-1362): refresh every
    /// claim and check its binding conditions.
    async fn is_pod_ready_for_binding(
        &self,
        s: &DynamicResourcesState,
        handle: &dyn Handle,
    ) -> Result<bool, String> {
        for (index, claim) in s.claims.iter().enumerate() {
            let ns = claim.metadata.namespace.as_deref().unwrap_or("default");
            let claim = handle
                .resource_claim(ns, &claim.metadata.name)
                .await
                .map_err(|e| e.to_string())?;
            s.updated
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(index, claim.clone());
            if !is_claim_ready_for_binding(&claim)? {
                if self.is_claim_timeout(&claim) {
                    return Err(format!("claim {} binding timeout", claim.metadata.name));
                }
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// `isClaimReadyForBinding` (dynamicresources.go:1284-1316): true iff all
/// binding conditions are true and no binding failure condition is, which
/// includes the case of no binding conditions. A set failure condition is an
/// error.
fn is_claim_ready_for_binding(
    claim: &kubernetes_rs_common::resources::ResourceClaim,
) -> Result<bool, String> {
    let Some(status) = claim.status.as_ref() else {
        return Ok(false);
    };
    let Some(allocation) = status.allocation.as_ref() else {
        return Ok(false);
    };
    for result in &allocation.devices.results {
        if result.binding_conditions.is_empty() {
            continue;
        }
        // getAllocatedDeviceStatus (:1406-1413)
        let Some(device) = status.devices.iter().find(|d| {
            d.device == result.device && d.driver == result.driver && d.pool == result.pool
        }) else {
            return Ok(false);
        };
        let find = |t: &str| device.conditions.iter().find(|c| c.condition_type == t);
        for cond in &result.binding_failure_conditions {
            if let Some(c) = find(cond).filter(|c| c.status == "True") {
                return Err(format!(
                    "claim {} binding failed: reason={}, message={:?}",
                    claim.metadata.name,
                    c.reason.as_deref().unwrap_or(""),
                    c.message.as_deref().unwrap_or("")
                ));
            }
        }
        for cond in &result.binding_conditions {
            if !find(cond).is_some_and(|c| c.status == "True") {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// `hasBindingConditions` (dynamicresources.go:1367-1381).
fn has_binding_conditions(claims: &[kubernetes_rs_common::resources::ResourceClaim]) -> bool {
    claims.iter().any(|c| {
        c.status
            .as_ref()
            .and_then(|s| s.allocation.as_ref())
            .is_some_and(|a| {
                a.devices
                    .results
                    .iter()
                    .any(|r| !r.binding_conditions.is_empty())
            })
    })
}

impl Plugin for DynamicResources {
    fn name(&self) -> &'static str {
        names::DYNAMIC_RESOURCES
    }
}

/// `claim.Status.Allocation`.
fn claim_allocation(
    c: &kubernetes_rs_common::resources::ResourceClaim,
) -> Option<&kubernetes_rs_common::resources::dra::AllocationResult> {
    c.status.as_ref().and_then(|s| s.allocation.as_ref())
}

/// `statusUnschedulable` for PreFilter.
fn unresolvable_unschedulable(m: String) -> (Option<PreFilterResult>, Status) {
    (None, Status::new(Code::Unschedulable, vec![m]))
}

/// `validateDeviceClass` (dynamicresources.go:588-603). A lookup error other
/// than NotFound is ignored, as upstream does ("If the class cannot be
/// retrieved, allocation cannot proceed" but only NotFound is reported).
async fn validate_device_class(
    handle: &dyn Handle,
    device_class_name: &str,
    request_name: &str,
) -> Option<Status> {
    if device_class_name.is_empty() {
        return Some(Status::from_error(format!(
            "request {request_name}: unsupported request type"
        )));
    }
    match handle.device_class(device_class_name).await {
        // Here the pod is "unschedulable": it sleeps in the unschedulable
        // queue until a DeviceClass event occurs.
        Ok(None) => Some(Status::new(
            Code::Unschedulable,
            vec![format!(
                "request {request_name}: device class {device_class_name} does not exist"
            )],
        )),
        _ => None,
    }
}

#[async_trait]
impl PreFilterPlugin for DynamicResources {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        // "We just initialize an empty state to record that observation for
        // the other functions" (dynamicresources.go:407-413): PostFilter
        // reads it for pods without claims and after a rejection below.
        state.write(
            DYNAMIC_RESOURCES_STATE_KEY,
            DynamicResourcesState::default(),
        );
        let refs = pod
            .spec
            .as_ref()
            .and_then(|s| s.resource_claims.as_deref())
            .unwrap_or(&[]);
        if refs.is_empty() {
            return (None, Status::new(Code::Skip, Vec::new()));
        }
        let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
        let unresolvable = |m: String| {
            (
                None,
                Status::new(Code::UnschedulableAndUnresolvable, vec![m]),
            )
        };
        let mut claims = Vec::with_capacity(refs.len());
        for r in refs {
            // `foreachPodResourceClaim` (dynamicresources.go:366-400):
            // `resourceclaim.Name`, a nil name is skipped, then the claim must
            // exist, not be deleting and, for a template claim, be owned by
            // the pod (`resourceclaim.IsForPod`).
            let (name, must_check_owner) = match crate::dra_claim::name(pod, r) {
                Ok(v) => v,
                Err(e) => return unresolvable(e),
            };
            let Some(name) = name else { continue };
            match handle.resource_claim(ns, &name).await {
                Ok(c) if c.metadata.deletion_timestamp.is_some() => {
                    return unresolvable(format!("resourceclaim {name:?} is being deleted"))
                }
                Ok(c) => {
                    if must_check_owner {
                        if let Err(e) = crate::dra_claim::is_for_pod(pod, &c) {
                            return unresolvable(e);
                        }
                    }
                    claims.push(c)
                }
                Err(e) => return unresolvable(e),
            }
        }
        let mut num_claims_to_allocate = 0;
        for claim in &claims {
            if claim_allocation(claim).is_some() {
                continue;
            }
            num_claims_to_allocate += 1;
            // Allocation in flight? Better wait for that to finish, see
            // inFlightAllocations (dynamicresources.go:453-458).
            if handle.claim_has_pending_allocation(&claim.metadata.uid) {
                return unresolvable_unschedulable(format!(
                    "resource claim {} is in the process of being allocated",
                    crate::dra_allocator::kobj(claim)
                ));
            }
            // Check all requests and device classes. If a class does not
            // exist, scheduling cannot proceed, no matter how the claim is
            // being allocated (dynamicresources.go:467-496).
            for request in &claim.spec.devices.requests {
                if let Some(exactly) = &request.exactly {
                    if let Some(st) =
                        validate_device_class(handle, &exactly.device_class_name, &request.name)
                            .await
                    {
                        return (None, st);
                    }
                } else if !request.first_available.is_empty() {
                    if !crate::dra_setup::allocator_features().prioritized_list {
                        return unresolvable_unschedulable(format!(
                            "resource claim {}, request {}: has subrequests, but the DRAPrioritizedList feature is disabled",
                            crate::dra_allocator::kobj(claim),
                            request.name
                        ));
                    }
                    for sub in &request.first_available {
                        let qualified = format!("{}/{}", request.name, sub.name);
                        if let Some(st) =
                            validate_device_class(handle, &sub.device_class_name, &qualified).await
                        {
                            return (None, st);
                        }
                    }
                } else {
                    return unresolvable_unschedulable(format!(
                        "resource claim {}, request {}: unknown request type",
                        crate::dra_allocator::kobj(claim),
                        request.name
                    ));
                }
            }
        }
        let needs_slices = num_claims_to_allocate > 0
            || claims
                .iter()
                .any(|c| claim_allocation(c).is_some_and(|a| !a.devices.results.is_empty()));
        let mut slices = if needs_slices {
            match handle.resource_slices().await {
                Ok(s) => s,
                Err(e) => return (None, Status::from_error(e)),
            }
        } else {
            Vec::new()
        };
        // The tracker applies DeviceTaintRules to ResourceSlices when
        // DRADeviceTaintRules is on (scheduler.go tracker setup; the
        // dynamicresources PreFilter consumes the patched slices via
        // `ListPatchedResourceSlices`).
        if needs_slices
            && kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::DRADeviceTaintRules,
            )
        {
            match handle.device_taint_rules().await {
                Ok(rules) => {
                    for slice in &mut slices {
                        *slice = crate::device_taint_rules::apply_device_taint_rules(slice, &rules);
                    }
                }
                Err(e) => return (None, Status::from_error(e)),
            }
        }
        let allocator = if num_claims_to_allocate > 0 {
            // Claims (and thus their devices) are treated as "allocated" when
            // they carry an allocation; this does not change during
            // filtering, so it is determined once. Retried while the set
            // changes underneath (dynamicresources.go:521-556).
            let deadline = std::time::Instant::now() + ALLOCATED_DEVICES_TIMEOUT;
            let allocated_devices = loop {
                match handle.list_all_allocated_devices().await {
                    Ok(devices) => break devices,
                    Err(crate::fwk::AllocatedDevicesError::Concurrent(e))
                        if std::time::Instant::now() < deadline =>
                    {
                        tracing::trace!(error = %e, "ListAllAllocatedDevices, trying again");
                        tokio::task::yield_now().await;
                    }
                    Err(e) => {
                        return (
                            None,
                            Status::from_error(format!("gather allocation state: {e}")),
                        )
                    }
                }
            };
            let mut classes = crate::dra_setup::ClassMap::default();
            for claim in claims.iter().filter(|c| claim_allocation(c).is_none()) {
                for request in &claim.spec.devices.requests {
                    let names = request
                        .exactly
                        .iter()
                        .map(|e| e.device_class_name.as_str())
                        .chain(
                            request
                                .first_available
                                .iter()
                                .map(|s| s.device_class_name.as_str()),
                        );
                    for name in names {
                        if name.is_empty() || classes.0.contains_key(name) {
                            continue;
                        }
                        if let Ok(Some(class)) = handle.device_class(name).await {
                            classes
                                .0
                                .insert(name.to_string(), std::sync::Arc::new(class));
                        }
                    }
                }
            }
            let mut setup = crate::dra_setup::AllocatorSetup::new(
                crate::dra_setup::allocator_features(),
                allocated_devices,
                classes,
                slices.clone(),
            );
            setup.filter_timeout = self.filter_timeout;
            Some(setup)
        } else {
            None
        };
        state.write(
            DYNAMIC_RESOURCES_STATE_KEY,
            DynamicResourcesState {
                claims,
                slices,
                allocator,
                node_allocations: Default::default(),
                allocations: Default::default(),
                unavailable_claims: Default::default(),
                updated: Default::default(),
            },
        );
        (None, Status::success())
    }
}

#[async_trait]
impl ReservePlugin for DynamicResources {
    /// dynamicresources.go:919-1014. Claims that are allocated are only
    /// assumed to be reservable ("we assume that reserving will work and only
    /// do it for real during binding"). For the claims the scheduler
    /// allocates, the per-node result of Filter is recorded for PreBind and
    /// signalled as in flight so that other pods do not take the devices.
    async fn reserve(
        &self,
        state: &CycleState,
        _pod: &Pod,
        node_name: &str,
        handle: &dyn Handle,
    ) -> Status {
        let Some(s) = state.read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY) else {
            return Status::success();
        };
        let to_allocate: Vec<(usize, &kubernetes_rs_common::resources::ResourceClaim)> = s
            .claims
            .iter()
            .enumerate()
            .filter(|(_, c)| claim_allocation(c).is_none())
            .collect();
        if to_allocate.is_empty() {
            // Nothing left to do.
            return Status::success();
        }
        // Prepare allocation of claims handled by the scheduler.
        if s.allocator.is_some() {
            let allocations = s
                .node_allocations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(node_name)
                .cloned()
                .unwrap_or_default();
            if allocations.is_empty() {
                // We checked before that the node is suitable. This shouldn't
                // have failed, so treat this as an error.
                return Status::from_error("claim allocation not found for node".to_string());
            }
            // Sanity check: do we have results for all pending claims?
            if allocations.len() != to_allocate.len() {
                return Status::from_error(format!(
                    "internal error, have {} allocations, {} claims to allocate, want {} claims",
                    allocations.len(),
                    to_allocate.len(),
                    to_allocate.len()
                ));
            }
            for ((index, claim), allocation) in to_allocate.into_iter().zip(allocations) {
                s.allocations
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(index, allocation.clone());
                // Strictly speaking, only the allocation is needed; the full
                // object is kept realistic for debugging and the allocator.
                let mut claim = claim.clone();
                let finalizers = claim.metadata.finalizers.get_or_insert_with(Vec::new);
                if !finalizers.iter().any(|f| f == CLAIM_FINALIZER) {
                    finalizers.push(CLAIM_FINALIZER.to_string());
                }
                claim.status.get_or_insert_with(Default::default).allocation = Some(allocation);
                handle.signal_claim_pending_allocation(&claim.metadata.uid.clone(), &claim);
            }
        }
        Status::success()
    }

    /// dynamicresources.go:1018-1066: remove the pod from `reservedFor` of
    /// the allocated claims that list it. A failure is only logged; "we will
    /// get here again when pod scheduling is retried". Upstream sends a
    /// strategic-merge patch, which needs no fresh claim; here the claim is
    /// re-read and updated, retrying on conflict.
    async fn unreserve(
        &self,
        state: &CycleState,
        pod: &Pod,
        _node_name: &str,
        handle: &dyn Handle,
    ) {
        let Some(s) = state.read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY) else {
            return;
        };
        let updated = s.updated.lock().unwrap_or_else(|e| e.into_inner()).clone();
        for (index, original) in s.claims.iter().enumerate() {
            let claim = updated.get(&index).unwrap_or(original);
            // If allocation was in-flight, then it's not anymore and the
            // assume cache goes back to the informer's claim
            // (dynamicresources.go:1034-1038).
            if handle.remove_claim_pending_allocation(&claim.metadata.uid) {
                handle.assumed_claim_restore(
                    claim.metadata.namespace.as_deref().unwrap_or("default"),
                    &claim.metadata.name,
                );
            }
            let allocated = claim
                .status
                .as_ref()
                .is_some_and(|st| st.allocation.is_some());
            if !allocated || !crate::dra_claim::is_reserved_for_pod(pod, claim) {
                continue;
            }
            let ns = claim.metadata.namespace.as_deref().unwrap_or("default");
            let mut attempt = claim.clone();
            for retry in 0..CLAIM_UPDATE_ATTEMPTS {
                if retry > 0 {
                    match handle.resource_claim(ns, &claim.metadata.name).await {
                        Ok(c) => attempt = c,
                        Err(e) => {
                            tracing::error!(claim = %claim.metadata.name, error = %e, "unreserve");
                            break;
                        }
                    }
                }
                if let Some(st) = attempt.status.as_mut() {
                    st.reserved_for.retain(|r| r.uid != pod.metadata.uid);
                }
                match handle.update_resource_claim_status(&attempt).await {
                    Ok(_) => break,
                    Err(ClaimWriteError::Conflict(_)) if retry + 1 < CLAIM_UPDATE_ATTEMPTS => {}
                    Err(e) => {
                        tracing::error!(claim = %claim.metadata.name, error = %e, "unreserve");
                        break;
                    }
                }
            }
        }
    }
}

/// `resourceapi.Finalizer`.
const CLAIM_FINALIZER: &str = "resource.kubernetes.io/delete-protection";

/// `retry.DefaultRetry` (`Steps: 5`).
const CLAIM_UPDATE_ATTEMPTS: usize = 5;

#[async_trait]
impl PreBindPlugin for DynamicResources {
    /// dynamicresources.go:1130-1144.
    fn pre_bind_pre_flight(&self, state: &CycleState, _pod: &Pod, _node_name: &str) -> Status {
        match state.read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY) {
            Some(s) if !s.claims.is_empty() => Status::success(),
            _ => Status::new(Code::Skip, Vec::new()),
        }
    }

    /// dynamicresources.go:1068-1128 and `bindClaim` (:1146-1244): every claim
    /// that does not list the pod gets the pod appended to
    /// `status.reservedFor`, and the allocation Reserve recorded for it is
    /// written together with the finalizer; then, with device binding
    /// conditions, wait until the claims are ready for binding.
    async fn pre_bind(
        &self,
        state: &CycleState,
        pod: &Pod,
        node_name: &str,
        handle: &dyn Handle,
    ) -> Status {
        let Some(s) = state.read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY) else {
            return Status::success();
        };
        for (index, claim) in s.claims.iter().enumerate() {
            if crate::dra_claim::is_reserved_for_pod(pod, claim) {
                continue;
            }
            let allocation = s
                .allocations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&index)
                .cloned();
            let result = bind_claim(claim, allocation.as_ref(), pod, handle).await;
            // Before the in-flight entry goes, so that the devices are never
            // in neither place (dynamicresources.go:1157-1173).
            if let Ok(updated) = &result {
                handle.assume_claim_after_api_call(updated);
            }
            // The scheduler was handling allocation. Now that has completed,
            // either successfully or with a failure (the deferred
            // RemoveClaimPendingAllocation of bindClaim, :1175-1179).
            if allocation.is_some() {
                handle.remove_claim_pending_allocation(&claim.metadata.uid);
            }
            match result {
                Ok(updated) => {
                    tracing::debug!(pod = %pod.metadata.name, node = node_name, claim = %updated.metadata.name, "reserved");
                    s.updated
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(index, updated);
                }
                Err(e) => return Status::from_error(e),
            }
        }
        if !Self::binding_conditions_enabled() {
            // No binding conditions: the claim is reserved for the pod and
            // the scheduler can proceed with binding.
            return Status::success();
        }
        // We need to check if the device is attached to the node.
        let current: Vec<_> = {
            let updated = s.updated.lock().unwrap_or_else(|e| e.into_inner());
            s.claims
                .iter()
                .enumerate()
                .map(|(i, c)| updated.get(&i).unwrap_or(c).clone())
                .collect()
        };
        if !has_binding_conditions(&current) {
            return Status::success();
        }
        // We need to wait for the device to be attached to the node.
        handle
            .record_normal_event(
                pod,
                "BindingConditionsPending",
                &format!("waiting for binding conditions for device on node {node_name}"),
            )
            .await;
        // wait.PollUntilContextTimeout(ctx, interval, bindingTimeout, true, ..)
        let poll = async {
            loop {
                match self.is_pod_ready_for_binding(s, handle).await {
                    Ok(true) => return Ok(()),
                    Ok(false) => tokio::time::sleep(self.binding_poll).await,
                    Err(e) => return Err(e),
                }
            }
        };
        match tokio::time::timeout(self.binding_timeout.unwrap_or_default(), poll).await {
            Ok(Ok(())) => Status::success(),
            Ok(Err(e)) => Status::from_error(e),
            // Returning an error here causes another scheduling attempt. In
            // that next attempt, PreFilter will detect the timeout or error
            // and try to recover.
            Err(_) => Status::from_error("device binding timeout".to_string()),
        }
    }
}

/// `bindClaim`'s retry loop (dynamicresources.go:1200-1244): "We can simply
/// try to add the pod here without checking preconditions. The apiserver will
/// tell us with a non-conflict error if this isn't possible." On a conflict
/// the latest claim is fetched and the update retried.
async fn bind_claim(
    claim: &kubernetes_rs_common::resources::ResourceClaim,
    allocation: Option<&kubernetes_rs_common::resources::dra::AllocationResult>,
    pod: &Pod,
    handle: &dyn Handle,
) -> Result<kubernetes_rs_common::resources::ResourceClaim, String> {
    use kubernetes_rs_common::resources::dra::ResourceClaimConsumerReference;
    let ns = claim.metadata.namespace.as_deref().unwrap_or("default");
    let mut claim = claim.clone();
    let mut refresh = false;
    let mut last = String::new();
    for _ in 0..CLAIM_UPDATE_ATTEMPTS {
        if refresh {
            claim = handle
                .resource_claim(ns, &claim.metadata.name)
                .await
                .map_err(|e| {
                    format!(
                        "get updated claim {}/{} after conflict: {e}",
                        ns, claim.metadata.name
                    )
                })?;
        }
        refresh = true;
        if claim.metadata.deletion_timestamp.is_some() {
            return Err(format!(
                "claim {}/{} got deleted in the meantime",
                ns, claim.metadata.name
            ));
        }
        // Do we need to store an allocation result from Reserve?
        if let Some(allocation) = allocation {
            if claim
                .status
                .as_ref()
                .is_some_and(|s| s.allocation.is_some())
            {
                return Err(format!(
                    "claim {}/{} got allocated elsewhere in the meantime",
                    ns, claim.metadata.name
                ));
            }
            // The finalizer needs to be added in a normal update. If we were
            // interrupted in the past, it might already be set and we simply
            // continue.
            let finalizers = claim.metadata.finalizers.get_or_insert_with(Vec::new);
            if !finalizers.iter().any(|f| f == CLAIM_FINALIZER) {
                finalizers.push(CLAIM_FINALIZER.to_string());
                match handle.update_resource_claim(&claim).await {
                    Ok(updated) => claim = updated,
                    Err(ClaimWriteError::Conflict(m)) => {
                        last = m;
                        continue;
                    }
                    Err(e) => {
                        return Err(format!(
                            "add finalizer to claim {}/{}: {e}",
                            ns, claim.metadata.name
                        ))
                    }
                }
            }
            claim.status.get_or_insert_with(Default::default).allocation = Some(allocation.clone());
        }

        // We can simply try to add the pod here without checking
        // preconditions. The apiserver will tell us with a non-conflict error
        // if this isn't possible.
        claim
            .status
            .get_or_insert_with(Default::default)
            .reserved_for
            .push(ResourceClaimConsumerReference {
                api_group: None,
                resource: "pods".to_string(),
                name: pod.metadata.name.clone(),
                uid: pod.metadata.uid.clone(),
            });
        if DynamicResources::binding_conditions_enabled() {
            if let Some(a) = claim.status.as_mut().and_then(|s| s.allocation.as_mut()) {
                if a.allocation_timestamp.is_none() {
                    a.allocation_timestamp = Some(chrono::Utc::now());
                }
            }
        }
        match handle.update_resource_claim_status(&claim).await {
            Ok(updated) => return Ok(updated),
            Err(ClaimWriteError::Conflict(m)) => last = m,
            Err(e) => {
                return Err(if allocation.is_some() {
                    format!(
                        "add allocation and reservation to claim {}/{}: {e}",
                        ns, claim.metadata.name
                    )
                } else {
                    format!(
                        "add reservation to claim {}/{}: {e}",
                        ns, claim.metadata.name
                    )
                })
            }
        }
    }
    Err(format!(
        "add reservation to claim {}/{}: {last}",
        ns, claim.metadata.name
    ))
}

#[async_trait]
impl FilterPlugin for DynamicResources {
    async fn filter(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        let Some(s) = state.read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY) else {
            return missing_state(DYNAMIC_RESOURCES_STATE_KEY);
        };
        let node = node_info.node();
        let mut unavailable = Vec::new();
        for (index, claim) in s.claims.iter().enumerate() {
            let Some(allocation) = claim.status.as_ref().and_then(|st| st.allocation.as_ref())
            else {
                // The claim is not allocated yet, don't have to check
                // anything else (:666-669).
                continue;
            };
            // This node selector only gets set if the claim is allocated.
            if let Some(selector) = &allocation.node_selector {
                if !kubernetes_rs_common::affinity::matches_node_selector(node, selector) {
                    unavailable.push(index);
                    continue;
                }
            }
            // A device the allocation names that this node does not advertise
            // makes the claim unavailable here, exactly like a node selector
            // mismatch above. This check has no upstream counterpart (upstream
            // relies on the allocation's node selector alone); it is recorded
            // as unavailable rather than returning early so that the common
            // tail (:743-760) remembers the claim and PostFilter can
            // deallocate it.
            let all_on_node = allocation.devices.results.iter().all(|result| {
                s.slices.iter().any(|slice| {
                    slice.spec.driver == result.driver
                        && slice.spec.pool.name == result.pool
                        && slice.spec.node_name.as_deref() == Some(node.metadata.name.as_str())
                        && slice.spec.devices.iter().any(|d| d.name == result.device)
                })
            });
            if !all_on_node {
                unavailable.push(index);
                continue;
            }
            // The claim is allocated, check whether it is ready for binding
            // (:672-681). If the claim is not ready yet (ready false, no
            // error) and binding has timed out or binding has failed (err
            // non-nil), then the scheduler should consider deallocating this
            // claim in PostFilter to unblock trying other devices.
            if Self::binding_conditions_enabled() {
                let ready = is_claim_ready_for_binding(claim);
                if ready.is_err() || ready == Ok(false) && self.is_claim_timeout(claim) {
                    unavailable.push(index);
                }
            }
        }
        // Use the allocator to check the node and cache the result in case
        // the node is picked (dynamicresources.go:684-740, 762-768).
        if let Some(setup) = &s.allocator {
            let to_allocate: Vec<_> = s
                .claims
                .iter()
                .filter(|c| {
                    c.status
                        .as_ref()
                        .and_then(|st| st.allocation.as_ref())
                        .is_none()
                })
                .cloned()
                .collect();
            match setup.allocate(node, &to_allocate) {
                Err(e) if e.deadline_exceeded => {
                    return Status::new(
                        Code::Unschedulable,
                        vec!["timed out trying to allocate devices".to_string()],
                    );
                }
                Err(e) if e.failed_allocation_on_node => {
                    // Not a fatal error, allocation on other nodes may proceed.
                    return Status::new(Code::Unschedulable, vec![e.message]);
                }
                // This should only fail if there is something wrong with the
                // claim or class: abort scheduling of the pod.
                Err(e) => return Status::from_error(e.message),
                // Check for exact length just to be sure. In practice this is
                // all-or-nothing.
                Ok(a) => match a {
                    Some(a) if a.len() == to_allocate.len() => {
                        if !unavailable.is_empty() {
                            return remember_unavailable(s, unavailable);
                        }
                        // Reserve uses this information.
                        s.node_allocations
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(node.metadata.name.clone(), a);
                    }
                    _ => {
                        return Status::new(
                            Code::Unschedulable,
                            vec!["cannot allocate all claims".to_string()],
                        )
                    }
                },
            }
        }
        if !unavailable.is_empty() {
            return remember_unavailable(s, unavailable);
        }
        Status::success()
    }
}

/// `resourceapi.FirstAvailableDeviceRequestMaxSize`.
const FIRST_AVAILABLE_DEVICE_REQUEST_MAX_SIZE: i64 = 8;

/// `computeScore` (dynamicresources.go:857-905): every allocated subrequest of
/// a prioritized list adds more the earlier it is in the list. `unallocated`
/// are this cycle's allocations for the claims without one, in claim order.
fn compute_score(
    claims: &[kubernetes_rs_common::resources::ResourceClaim],
    unallocated: &[kubernetes_rs_common::resources::dra::AllocationResult],
) -> Result<i64, String> {
    let mut score = 0;
    let mut unallocated_iter = unallocated.iter();
    for claim in claims {
        let allocation = match claim_allocation(claim) {
            Some(allocation) => allocation,
            None => unallocated_iter.next().ok_or_else(|| {
                format!(
                    "number of allocations {} is smaller than number of claims needing allocation",
                    unallocated.len()
                )
            })?,
        };
        let allocated: std::collections::HashSet<&str> = allocation
            .devices
            .results
            .iter()
            .map(|r| r.request.as_str())
            .filter(|r| crate::dra_claim::is_sub_request_ref(r))
            .collect();
        for request in &claim.spec.devices.requests {
            if request.exactly.is_some() {
                continue;
            }
            for (i, sub) in (0i64..).zip(&request.first_available) {
                let sub_request =
                    crate::dra_claim::create_sub_request_ref(&request.name, &sub.name);
                if allocated.contains(sub_request.as_str()) {
                    score += FIRST_AVAILABLE_DEVICE_REQUEST_MAX_SIZE - i;
                }
            }
        }
    }
    Ok(score)
}

/// `Score` / `NormalizeScore` (dynamicresources.go:832-918).
impl ScorePlugin for DynamicResources {
    fn score(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        if !crate::dra_setup::allocator_features().prioritized_list {
            return (0, Status::success());
        }
        let Some(s) = state.read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY) else {
            return (0, missing_state(DYNAMIC_RESOURCES_STATE_KEY));
        };
        let allocations = s.node_allocations.lock().unwrap_or_else(|e| e.into_inner());
        let Some(allocations) = allocations.get(&node_info.node().metadata.name) else {
            return (0, Status::success());
        };
        match compute_score(&s.claims, allocations) {
            Ok(score) => (score, Status::success()),
            Err(e) => (0, Status::from_error(e)),
        }
    }

    fn normalize_score(
        &self,
        _state: &CycleState,
        _pod: &Pod,
        scores: &mut [NodeScore],
    ) -> Option<Status> {
        normalize(scores, false);
        Some(Status::success())
    }
}

/// Filter's tail (dynamicresources.go:743-760): remember all unavailable
/// claims, observed concurrently by PostFilter, and fail the node.
fn remember_unavailable(s: &DynamicResourcesState, unavailable: Vec<usize>) -> Status {
    s.unavailable_claims
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .extend(unavailable);
    Status::new(
        Code::UnschedulableAndUnresolvable,
        vec!["resourceclaim not available on the node".to_string()],
    )
}

#[async_trait]
impl PostFilterPlugin for DynamicResources {
    /// `PostFilter` (dynamicresources.go:777-830): "checks whether there are
    /// allocated claims that could get deallocated to help get the Pod
    /// schedulable. If yes, it picks one and requests its deallocation." The
    /// special claim of extended resources (DRAExtendedResource) is not
    /// handled here yet.
    async fn post_filter(&self, state: &CycleState, pod: &Pod, handle: &dyn Handle) -> Status {
        let Some(s) = state.read::<DynamicResourcesState>(DYNAMIC_RESOURCES_STATE_KEY) else {
            return missing_state(DYNAMIC_RESOURCES_STATE_KEY);
        };
        // If a Pod doesn't have any resource claims attached to it, there is
        // no need for further processing.
        if s.claims.is_empty() {
            return Status::new(
                Code::Unschedulable,
                vec!["no new claims to deallocate".to_string()],
            );
        }
        let unavailable: Vec<usize> = s
            .unavailable_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect();
        // Upstream picks one claim randomly "because there is no better
        // heuristic" (map iteration order); the lowest index is as good.
        for index in unavailable {
            let claim = &s.claims[index];
            let reserved = claim
                .status
                .as_ref()
                .map(|st| st.reserved_for.as_slice())
                .unwrap_or_default();
            if reserved.is_empty() || reserved.len() == 1 && reserved[0].uid == pod.metadata.uid {
                let mut claim = claim.clone();
                if let Some(st) = claim.status.as_mut() {
                    st.reserved_for.clear();
                    st.allocation = None;
                    st.devices.clear();
                }
                tracing::debug!(pod = %pod.metadata.name, claim = %claim.metadata.name, "Deallocation of ResourceClaim");
                return match handle.update_resource_claim_status(&claim).await {
                    Ok(_) => Status::new(
                        Code::Unschedulable,
                        vec!["deallocation of ResourceClaim completed".to_string()],
                    ),
                    Err(e) => Status::from_error(e.to_string()),
                };
            }
        }
        Status::new(
            Code::Unschedulable,
            vec!["still not schedulable".to_string()],
        )
    }
}

// SignPod of each plugin object (see `fwk::SignPlugin`).

impl SignPlugin for NodeUnschedulable {
    /// node_unschedulable.go:135-139.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        signed(vec![SignFragment::new(
            signers::TOLERATIONS_SIGNER_NAME,
            signers::tolerations_signer(pod),
        )])
    }
}

impl SignPlugin for NodeName {
    /// node_name.go:72-76.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        let name = pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_deref())
            .unwrap_or("");
        signed(vec![SignFragment::new(
            signers::NODE_NAME_SIGNER_NAME,
            serde_json::json!(name),
        )])
    }
}

impl SignPlugin for TaintToleration {
    /// taint_toleration.go:62-66.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        signed(vec![SignFragment::new(
            signers::TOLERATIONS_SIGNER_NAME,
            signers::tolerations_signer(pod),
        )])
    }
}

impl SignPlugin for NodeAffinityPlugin {
    /// node_affinity.go:79-88.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        let selector = pod.spec.as_ref().and_then(|s| s.node_selector.as_ref());
        signed(vec![
            SignFragment::new(
                signers::NODE_AFFINITY_SIGNER_NAME,
                signers::node_affinity_signer(pod),
            ),
            SignFragment::new(
                signers::NODE_SELECTOR_SIGNER_NAME,
                serde_json::to_value(selector).unwrap_or_default(),
            ),
        ])
    }
}

impl SignPlugin for NodePorts {
    /// node_ports.go:68-72.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        signed(vec![SignFragment::new(
            signers::HOST_PORTS_SIGNER_NAME,
            signers::host_ports_signer(pod),
        )])
    }
}

/// The `ResourcesSignerName` fragment of `Fit.SignPod` (fit.go:174-185) and
/// `BalancedAllocation.SignPod` (balanced_allocation.go:121-134), which are
/// the same: the pod's requests (`computePodResourceRequest`), refused while
/// DRAExtendedResource is on because the request then depends on the
/// DeviceClasses.
fn resources_fragment(pod: &Pod) -> (Vec<SignFragment>, Status) {
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::DRAExtendedResource,
    ) {
        return (
            Vec::new(),
            Status::new(
                Code::Unschedulable,
                vec!["signature disabled when dra extended resources enabled".to_string()],
            ),
        );
    }
    let request: std::collections::BTreeMap<_, _> = crate::advanced::pod_request_amounts(pod)
        .into_iter()
        .collect();
    signed(vec![SignFragment::new(
        signers::RESOURCES_SIGNER_NAME,
        serde_json::json!(request),
    )])
}

impl SignPlugin for NodeResourcesFit {
    /// fit.go:174-185.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        resources_fragment(pod)
    }
}

/// `noderesources.BalancedAllocation` as a signer. Its Score runs through
/// [`ResourceScore`]; this object only carries `SignPod`.
pub struct BalancedAllocation;

impl Plugin for BalancedAllocation {
    fn name(&self) -> &'static str {
        names::NODE_RESOURCES_BALANCED_ALLOCATION
    }
}

impl SignPlugin for BalancedAllocation {
    /// balanced_allocation.go:121-134.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        resources_fragment(pod)
    }
}

/// `volumerestrictions.ErrReasonDiskConflict`.
pub const ERR_REASON_DISK_CONFLICT: &str = "node(s) had no available disk";
/// `volumerestrictions.ErrReasonReadWriteOncePodConflict`.
pub const ERR_REASON_READ_WRITE_ONCE_POD_CONFLICT: &str = "node(s) unavailable due to PersistentVolumeClaim with ReadWriteOncePod access mode already in-use by another pod";

/// `preFilterStateKey` of the VolumeRestrictions plugin.
const VOLUME_RESTRICTIONS_STATE_KEY: &str = "PreFilterVolumeRestrictions";

/// `volumerestrictions.preFilterState`: the pod's ReadWriteOncePod PVCs and
/// how many of them scheduled pods already reference.
#[derive(Clone)]
struct VolumeRestrictionsState {
    read_write_once_pod_pvcs: HashSet<String>,
    conflicting_pvc_ref_count: i64,
}

impl VolumeRestrictionsState {
    /// `conflictingPVCRefCountForPod`: how many of `pod`'s PVC references are
    /// one of the ReadWriteOncePod PVCs.
    fn conflicting_pvc_ref_count_for_pod(&self, pod: &Pod) -> i64 {
        pod.spec
            .iter()
            .flat_map(|s| s.volumes.iter().flatten())
            .filter_map(|v| v.persistent_volume_claim.as_ref())
            .filter(|c| self.read_write_once_pod_pvcs.contains(&c.claim_name))
            .count() as i64
    }
}

/// `volumerestrictions.VolumeRestrictions`
/// (`plugins/volumerestrictions/volume_restrictions.go`): PreFilter (:174-201)
/// finds the pod's ReadWriteOncePod PVCs and whether a scheduled pod already
/// uses one, and Skips when the pod has no legacy disk volume and no
/// conflicting PVC; Filter (:318-327) rejects a node that holds a conflicting
/// GCE PD / AWS EBS / RBD / ISCSI volume, and any node when a
/// ReadWriteOncePod PVC is in use.
pub struct VolumeRestrictions;

impl Plugin for VolumeRestrictions {
    fn name(&self) -> &'static str {
        names::VOLUME_RESTRICTIONS
    }
}

impl SignPlugin for VolumeRestrictions {
    /// volume_restrictions.go:105-110.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        volumes_fragment(pod)
    }
}

#[async_trait]
impl PreFilterPlugin for VolumeRestrictions {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        all_pods: &[Pod],
        handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        use crate::queue::volume_hints::volume_restrictions::needs_restrictions_check;
        let volumes = pod
            .spec
            .iter()
            .flat_map(|s| s.volumes.iter().flatten())
            .collect::<Vec<_>>();
        let needs_check = volumes.iter().any(|v| needs_restrictions_check(v));

        // `readWriteOncePodPVCsForPod` (:254-272).
        let ns = pod.metadata.namespace.as_deref().unwrap_or("");
        let mut pvcs: HashSet<String> = HashSet::new();
        if volumes.iter().any(|v| v.persistent_volume_claim.is_some()) {
            let snapshot = match handle.volume_binding_snapshot(ns).await {
                Ok(s) => s,
                Err(e) => return (None, Status::from_error(e)),
            };
            for v in &volumes {
                let Some(claim) = &v.persistent_volume_claim else {
                    continue;
                };
                let pvc = snapshot.pvcs.iter().find(|p| {
                    p.metadata.namespace.as_deref().unwrap_or("") == ns
                        && p.metadata.name == claim.claim_name
                });
                let Some(pvc) = pvc else {
                    // `apierrors.IsNotFound(err)` (:185-187).
                    return (
                        None,
                        Status::new(
                            Code::UnschedulableAndUnresolvable,
                            vec![format!(
                                "persistentvolumeclaim {:?} not found",
                                claim.claim_name
                            )],
                        ),
                    );
                };
                let read_write_once_pod = pvc
                    .spec
                    .access_modes
                    .iter()
                    .flatten()
                    .any(|m| format!("{m:?}") == "ReadWriteOncePod");
                if read_write_once_pod {
                    pvcs.insert(pvc.metadata.name.clone());
                }
            }
        }

        // `calPreFilterState` (:239-252): `IsPVCUsedByPods` is membership in
        // the snapshot's set of PVCs referenced by pods bound to a node
        // (`createUsedPVCSet`).
        let used: HashSet<(&str, &str)> = all_pods
            .iter()
            .filter(|p| {
                p.spec
                    .as_ref()
                    .and_then(|s| s.node_name.as_deref())
                    .is_some_and(|n| !n.is_empty())
            })
            .flat_map(|p| {
                let pns = p.metadata.namespace.as_deref().unwrap_or("");
                p.spec
                    .iter()
                    .flat_map(|s| s.volumes.iter().flatten())
                    .filter_map(move |v| {
                        v.persistent_volume_claim
                            .as_ref()
                            .map(|c| (pns, c.claim_name.as_str()))
                    })
            })
            .collect();
        let conflicting = pvcs
            .iter()
            .filter(|c| used.contains(&(ns, c.as_str())))
            .count() as i64;

        if !needs_check && conflicting == 0 {
            return (None, Status::new(Code::Skip, Vec::new()));
        }
        // `write_cloneable`: AddPod / RemovePod patch it through `read_mut`
        // (volume_restrictions.go:204-221), on the clone each node gets.
        state.write_cloneable(
            VOLUME_RESTRICTIONS_STATE_KEY,
            VolumeRestrictionsState {
                read_write_once_pod_pvcs: pvcs,
                conflicting_pvc_ref_count: conflicting,
            },
        );
        (None, Status::success())
    }

    fn pre_filter_extensions(&self) -> Option<&dyn PreFilterExtensions> {
        Some(self)
    }
}

/// `getPreFilterState` + `updateWithPod` (:71-73, :204-221).
fn update_volume_restrictions_state(state: &mut CycleState, pod: &Pod, delta: i64) -> Status {
    match state.read_mut::<VolumeRestrictionsState>(VOLUME_RESTRICTIONS_STATE_KEY) {
        Some(s) => {
            s.conflicting_pvc_ref_count += delta * s.conflicting_pvc_ref_count_for_pod(pod);
            Status::success()
        }
        None => missing_state(VOLUME_RESTRICTIONS_STATE_KEY),
    }
}

impl PreFilterExtensions for VolumeRestrictions {
    fn add_pod(
        &self,
        state: &mut CycleState,
        _pod_to_schedule: &Pod,
        pod_to_add: &Pod,
        _node_info: &NodeInfo<'_>,
    ) -> Status {
        update_volume_restrictions_state(state, pod_to_add, 1)
    }

    fn remove_pod(
        &self,
        state: &mut CycleState,
        _pod_to_schedule: &Pod,
        pod_to_remove: &Pod,
        _node_info: &NodeInfo<'_>,
    ) -> Status {
        update_volume_restrictions_state(state, pod_to_remove, -1)
    }
}

#[async_trait]
impl FilterPlugin for VolumeRestrictions {
    async fn filter(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        use crate::queue::volume_hints::volume_restrictions::{
            is_volume_conflict, needs_restrictions_check,
        };
        // `satisfyVolumeConflicts` (:276-289).
        for v in pod.spec.iter().flat_map(|s| s.volumes.iter().flatten()) {
            if !needs_restrictions_check(v) {
                continue;
            }
            if node_info.pods().any(|ev| is_volume_conflict(v, ev)) {
                return Status::new(
                    Code::Unschedulable,
                    vec![ERR_REASON_DISK_CONFLICT.to_string()],
                );
            }
        }
        let Some(s) = state.read::<VolumeRestrictionsState>(VOLUME_RESTRICTIONS_STATE_KEY) else {
            return missing_state(VOLUME_RESTRICTIONS_STATE_KEY);
        };
        // `satisfyReadWriteOncePod` (:292-300).
        if s.conflicting_pvc_ref_count > 0 {
            return Status::new(
                Code::Unschedulable,
                vec![ERR_REASON_READ_WRITE_ONCE_POD_CONFLICT.to_string()],
            );
        }
        Status::success()
    }
}

const VOLUME_ZONE_STATE_KEY: &str = "PreFilterVolumeZone";

/// `volumezone.ErrReasonConflict`.
pub const ERR_REASON_VOLUME_ZONE_CONFLICT: &str = "node(s) had no available volume zone";

/// `volumezone.topologyLabels` (volume_zone.go:84-89).
const VOLUME_ZONE_TOPOLOGY_LABELS: [&str; 4] = [
    "failure-domain.beta.kubernetes.io/zone",
    "failure-domain.beta.kubernetes.io/region",
    "topology.kubernetes.io/zone",
    "topology.kubernetes.io/region",
];

/// `volumezone.translateToGALabel` (volume_zone.go:91-99).
fn translate_to_ga_label(label: &str) -> &str {
    match label {
        "failure-domain.beta.kubernetes.io/region" => "topology.kubernetes.io/region",
        "failure-domain.beta.kubernetes.io/zone" => "topology.kubernetes.io/zone",
        o => o,
    }
}

/// `volumezone.pvTopology`.
struct PvTopology {
    key: &'static str,
    values: HashSet<String>,
}

struct VolumeZoneState {
    /// `getPVbyPod`'s answer; the error Status only comes from the run
    /// without PreFilter.
    pod_pv_topologies: Result<Vec<PvTopology>, Status>,
}

/// `volumehelpers.LabelZonesToSet` (cloud-provider/volume/helpers/zones.go:
/// 33-35, 52-66): split on `__`, trim, an empty element is an error.
fn label_zones_to_set(v: &str) -> Option<HashSet<String>> {
    let mut set = HashSet::new();
    for z in v.split("__") {
        let z = z.trim();
        if z.is_empty() {
            return None;
        }
        set.insert(z.to_string());
    }
    Some(set)
}

/// `VolumeZone.getPVTopologies` (volume_zone.go:387-404): a label whose value
/// does not parse is ignored.
fn pv_topologies(pv: &kubernetes_rs_common::resources::PersistentVolume) -> Vec<PvTopology> {
    let mut out = Vec::new();
    for key in VOLUME_ZONE_TOPOLOGY_LABELS {
        if let Some(v) = pv.metadata.labels.as_ref().and_then(|l| l.get(key)) {
            if let Some(values) = label_zones_to_set(v) {
                out.push(PvTopology { key, values });
            }
        }
    }
    out
}

/// `volumezone.VolumeZone` (`plugins/volumezone/volume_zone.go`): PreFilter
/// (:119-130) resolves the topology labels of the PVs bound to the pod's
/// PVCs and Skips when there are none; Filter (:198-246) requires each of
/// them to match the node's equivalent (beta or GA) label.
pub struct VolumeZone;

impl Plugin for VolumeZone {
    fn name(&self) -> &'static str {
        names::VOLUME_ZONE
    }
}

impl SignPlugin for VolumeZone {
    /// volume_zone.go:107-112.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        volumes_fragment(pod)
    }
}

/// `VolumeZone.getPVbyPod` (volume_zone.go:133-175).
async fn get_pv_by_pod(pod: &Pod, handle: &dyn Handle) -> Result<Vec<PvTopology>, Status> {
    use crate::volume_binding::claim_class;
    use kubernetes_rs_common::resources::volume::VolumeBindingMode;
    let unresolvable = |m: String| Status::new(Code::UnschedulableAndUnresolvable, vec![m]);
    let ns = pod.metadata.namespace.as_deref().unwrap_or("");
    let claims: Vec<&str> = pod
        .spec
        .iter()
        .flat_map(|s| s.volumes.iter().flatten())
        .filter_map(|v| v.persistent_volume_claim.as_ref())
        .map(|c| c.claim_name.as_str())
        .collect();
    let mut topologies = Vec::new();
    if !claims.is_empty() {
        let snapshot = match handle.volume_binding_snapshot(ns).await {
            Ok(s) => s,
            Err(e) => return Err(Status::from_error(e)),
        };
        for name in claims {
            if name.is_empty() {
                return Err(unresolvable("PersistentVolumeClaim had no name".into()));
            }
            let Some(pvc) = snapshot.pvcs.iter().find(|p| {
                p.metadata.namespace.as_deref().unwrap_or("") == ns && p.metadata.name == name
            }) else {
                return Err(unresolvable(format!(
                    "persistentvolumeclaim {name:?} not found"
                )));
            };
            let pv_name = pvc.spec.volume_name.clone().unwrap_or_default();
            if pv_name.is_empty() {
                let sc_name = claim_class(pvc);
                if sc_name.is_empty() {
                    return Err(unresolvable(
                        "PersistentVolumeClaim had no pv name and storageClass name".into(),
                    ));
                }
                let Some(class) = snapshot.classes.iter().find(|c| c.metadata.name == sc_name)
                else {
                    return Err(unresolvable(format!(
                        "storageclass.storage.k8s.io {sc_name:?} not found"
                    )));
                };
                match &class.volume_binding_mode {
                    None => {
                        return Err(unresolvable(format!(
                            "VolumeBindingMode not set for StorageClass {sc_name:?}"
                        )))
                    }
                    // Skip unbound volumes.
                    Some(VolumeBindingMode::WaitForFirstConsumer) => continue,
                    Some(_) => return Err(unresolvable("PersistentVolume had no name".into())),
                }
            }
            let Some(pv) = snapshot.pvs.iter().find(|p| p.metadata.name == pv_name) else {
                return Err(unresolvable(format!(
                    "persistentvolume {pv_name:?} not found"
                )));
            };
            topologies.extend(pv_topologies(pv));
        }
    }
    Ok(topologies)
}

#[async_trait]
impl PreFilterPlugin for VolumeZone {
    /// :119-130.
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        let topologies = match get_pv_by_pod(pod, handle).await {
            Ok(t) if t.is_empty() => return (None, Status::new(Code::Skip, Vec::new())),
            Ok(t) => t,
            Err(status) => return (None, status),
        };
        state.write(
            VOLUME_ZONE_STATE_KEY,
            VolumeZoneState {
                pod_pv_topologies: Ok(topologies),
            },
        );
        (None, Status::success())
    }

    fn pre_filter_extensions(&self) -> Option<&dyn PreFilterExtensions> {
        None
    }
}

#[async_trait]
impl FilterPlugin for VolumeZone {
    async fn filter(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        // Fast path (:202-204).
        if pod
            .spec
            .as_ref()
            .and_then(|s| s.volumes.as_ref())
            .is_none_or(|v| v.is_empty())
        {
            return Status::success();
        }
        // Without PreFilter state the topologies come from
        // `pre_filter_not_run`, which the framework has run by now.
        let Some(s) = state.read::<VolumeZoneState>(VOLUME_ZONE_STATE_KEY) else {
            return Status::success();
        };
        let topologies = match &s.pod_pv_topologies {
            Ok(t) => t,
            Err(status) => return status.clone(),
        };
        let labels = node_info.node().metadata.labels.as_ref();
        let has = |k: &str| labels.is_some_and(|l| l.contains_key(k));
        if !VOLUME_ZONE_TOPOLOGY_LABELS.iter().any(|k| has(k)) {
            // A single-zone cluster's node may carry no topology labels.
            return Status::success();
        }
        for t in topologies {
            let v =
                labels.and_then(|l| l.get(t.key).or_else(|| l.get(translate_to_ga_label(t.key))));
            if !v.is_some_and(|v| t.values.contains(v)) {
                return Status::new(
                    Code::UnschedulableAndUnresolvable,
                    vec![ERR_REASON_VOLUME_ZONE_CONFLICT.to_string()],
                );
            }
        }
        Status::success()
    }

    /// The `getPVbyPod` fallback of Filter (:209-216).
    async fn pre_filter_not_run(&self, state: &mut CycleState, pod: &Pod, handle: &dyn Handle) {
        let pod_pv_topologies = get_pv_by_pod(pod, handle).await;
        state.write(VOLUME_ZONE_STATE_KEY, VolumeZoneState { pod_pv_topologies });
    }
}

fn volumes_fragment(pod: &Pod) -> (Vec<SignFragment>, Status) {
    signed(vec![SignFragment::new(
        signers::VOLUMES_SIGNER_NAME,
        signers::volumes_signer(pod),
    )])
}

impl SignPlugin for NodeVolumeLimits {
    /// csi.go:664-668.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        volumes_fragment(pod)
    }
}

impl SignPlugin for VolumeBinding {
    /// volume_binding.go:99-103.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        volumes_fragment(pod)
    }
}

impl SignPlugin for DynamicResources {
    /// dynamicresources.go:202-207.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        let claims = pod.spec.as_ref().and_then(|s| s.resource_claims.as_ref());
        if claims.is_some_and(|c| !c.is_empty()) {
            return (
                Vec::new(),
                Status::new(
                    Code::Unschedulable,
                    vec!["pods with dra resource claims are not signable".to_string()],
                ),
            );
        }
        signed(Vec::new())
    }
}

impl SignPlugin for PodTopologySpread {
    /// podtopologyspread/plugin.go:93-103 (no default constraints are
    /// configurable here).
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        let constraints = pod
            .spec
            .as_ref()
            .and_then(|s| s.topology_spread_constraints.as_ref());
        if constraints.is_some_and(|c| !c.is_empty()) {
            return (
                Vec::new(),
                Status::new(
                    Code::Unschedulable,
                    vec!["pods with topology constraints are not signable".to_string()],
                ),
            );
        }
        signed(Vec::new())
    }
}

impl SignPlugin for InterPodAffinity {
    /// interpodaffinity/plugin.go:63-79 (`IgnorePreferredTermsOfExistingPods`
    /// is not configurable here, so the pod's labels are always included).
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        let affinity = pod.spec.as_ref().and_then(|s| s.affinity.as_ref());
        if affinity.is_some_and(|a| a.pod_affinity.is_some() || a.pod_anti_affinity.is_some()) {
            return (
                Vec::new(),
                Status::new(
                    Code::Unschedulable,
                    vec!["pods with InterPodAffinity are not signable".to_string()],
                ),
            );
        }
        signed(vec![SignFragment::new(
            signers::LABELS_SIGNER_NAME,
            serde_json::to_value(pod.metadata.labels.as_ref()).unwrap_or_default(),
        )])
    }
}

/// `preScoreStateKey` of the TaintToleration plugin.
const TAINT_TOLERATION_SCORE_STATE_KEY: &str = "PreScoreTaintToleration";

/// `tainttoleration.preScoreState`: the pod's PreferNoSchedule tolerations.
struct TaintTolerationScoreState(Vec<Toleration>);

#[async_trait]
impl PreScorePlugin for TaintToleration {
    /// taint_toleration.go PreScore (:178-193).
    async fn pre_score(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        nodes: &[&Node],
        _all_pods: &[Pod],
        _all_nodes: &[Node],
        _handle: &dyn Handle,
    ) -> Status {
        if nodes.is_empty() {
            return Status::success();
        }
        state.write(
            TAINT_TOLERATION_SCORE_STATE_KEY,
            TaintTolerationScoreState(crate::score::tolerations_prefer_no_schedule(pod)),
        );
        Status::success()
    }
}

impl ScorePlugin for TaintToleration {
    /// taint_toleration.go Score (:195-210): the number of intolerable
    /// PreferNoSchedule taints on the node.
    fn score(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        let Some(TaintTolerationScoreState(tols)) = state.read(TAINT_TOLERATION_SCORE_STATE_KEY)
        else {
            return (0, missing_state(TAINT_TOLERATION_SCORE_STATE_KEY));
        };
        (
            crate::score::count_intolerable_taints_prefer_no_schedule(node_info.node(), tols),
            Status::success(),
        )
    }

    /// `NormalizeScore` (:212-215): fewer intolerable taints is better, so
    /// the default normalisation is reversed.
    fn normalize_score(
        &self,
        _state: &CycleState,
        _pod: &Pod,
        scores: &mut [NodeScore],
    ) -> Option<Status> {
        normalize(scores, true);
        Some(Status::success())
    }
}

/// `helper.DefaultNormalizeScore(fwk.MaxNodeScore, reverse, scores)`.
fn normalize(scores: &mut [NodeScore], reverse: bool) {
    let mut v: Vec<i64> = scores.iter().map(|s| s.score).collect();
    crate::score::default_normalize_score(crate::score::MAX_NODE_SCORE, reverse, &mut v);
    for (s, n) in scores.iter_mut().zip(v) {
        s.score = n;
    }
}

/// `preScoreStateKey` of the NodeAffinity plugin.
const NODE_AFFINITY_SCORE_STATE_KEY: &str = "PreScoreNodeAffinity";

/// `nodeaffinity.preScoreState`: the pod's preferred scheduling terms.
struct NodeAffinityScoreState(Vec<PreferredSchedulingTerm>);

/// `PreferredSchedulingTerms.Score`: the summed weight of the terms matching
/// the node.
fn preferred_terms_score(terms: &[PreferredSchedulingTerm], node: &Node) -> i64 {
    terms
        .iter()
        .filter(|t| {
            t.weight != 0
                && kubernetes_rs_common::affinity::matches_node_selector_term(node, &t.preference)
        })
        .map(|t| i64::from(t.weight))
        .sum()
}

#[async_trait]
impl PreScorePlugin for NodeAffinityPlugin {
    /// node_affinity.go PreScore (:253-267): Skip when neither the pod nor
    /// the plugin's added affinity prefers anything.
    async fn pre_score(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[&Node],
        _all_pods: &[Pod],
        _all_nodes: &[Node],
        _handle: &dyn Handle,
    ) -> Status {
        let preferred = pod
            .spec
            .as_ref()
            .and_then(|s| s.affinity.as_ref())
            .and_then(|a| a.node_affinity.as_ref())
            .and_then(|n| {
                n.preferred_during_scheduling_ignored_during_execution
                    .clone()
            });
        // `getPodPreferredNodeAffinity` (:240-247): a term that does not parse
        // is an Error status (`framework.AsStatus(err)`), not a non-match.
        if let Some(err) = preferred
            .as_deref()
            .and_then(kubernetes_rs_common::affinity::preferred_scheduling_terms_error)
        {
            return Status::new(Code::Error, vec![err]);
        }
        if preferred.is_none() && self.added_pref_sched_terms.is_none() {
            return Status::new(Code::Skip, Vec::new());
        }
        state.write(
            NODE_AFFINITY_SCORE_STATE_KEY,
            NodeAffinityScoreState(preferred.unwrap_or_default()),
        );
        Status::success()
    }
}

impl ScorePlugin for NodeAffinityPlugin {
    /// node_affinity.go Score (:269-296): the terms from the pod's affinity
    /// and from the plugin's default affinity.
    fn score(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        let node = node_info.node();
        let mut score = 0;
        // `addedPrefSchedTerms.Score(node)` (:276-278).
        if let Some(terms) = &self.added_pref_sched_terms {
            score += preferred_terms_score(terms, node);
        }
        // `s.preferredNodeAffinity.Score(node)` (:280-283).
        if let Some(NodeAffinityScoreState(terms)) = state.read(NODE_AFFINITY_SCORE_STATE_KEY) {
            score += preferred_terms_score(terms, node);
        }
        (score, Status::success())
    }

    /// `NormalizeScore` (:299): `helper.DefaultNormalizeScore(MaxNodeScore, false, ...)`.
    fn normalize_score(
        &self,
        _state: &CycleState,
        _pod: &Pod,
        scores: &mut [NodeScore],
    ) -> Option<Status> {
        normalize(scores, false);
        Some(Status::success())
    }
}

/// `preScoreStateKey` of the resource scorers (one per plugin).
fn resource_score_state_key(plugin: &str) -> String {
    format!("PreScore{plugin}")
}

/// The pod's requests and every node's usage, from PreScore.
struct ResourceScoreState {
    pod_requests: Vec<i64>,
    usages: std::collections::HashMap<String, crate::score::NodeUsage>,
}

/// The score side of `noderesources.Fit` (fit.go PreScore/Score, :215-260)
/// and `noderesources.BalancedAllocation` (balanced_allocation.go
/// PreScore/Score), which share `resourceAllocationScorer`
/// (resource_allocation.go). PreScore computes the pod's requests (and
/// Balanced skips best-effort pods); Score scores the node's usage plus the
/// pod's requests with the plugin's strategy.
///
/// Deviation: a node's usage is computed in PreScore from the cycle's pods
/// for every node, rather than read from an incrementally maintained
/// `NodeInfo`. Neither plugin has score extensions (no normalisation).
pub struct ResourceScore {
    name: &'static str,
    scorer: crate::score::ResourceAllocationScorer,
    skip_best_effort: bool,
}

impl ResourceScore {
    pub fn fit(scorer: Option<&crate::score::ResourceAllocationScorer>) -> Self {
        Self {
            name: names::NODE_RESOURCES_FIT,
            scorer: scorer
                .cloned()
                .unwrap_or_else(crate::score::ResourceAllocationScorer::default_fit),
            skip_best_effort: false,
        }
    }

    pub fn balanced(scorer: Option<&crate::score::ResourceAllocationScorer>) -> Self {
        Self {
            name: names::NODE_RESOURCES_BALANCED_ALLOCATION,
            scorer: scorer
                .cloned()
                .unwrap_or_else(crate::score::ResourceAllocationScorer::default_balanced),
            skip_best_effort: true,
        }
    }
}

impl Plugin for ResourceScore {
    fn name(&self) -> &'static str {
        self.name
    }
}

#[async_trait]
impl PreScorePlugin for ResourceScore {
    async fn pre_score(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[&Node],
        all_pods: &[Pod],
        _all_nodes: &[Node],
        _handle: &dyn Handle,
    ) -> Status {
        let pod_requests = self.scorer.pod_requests(pod);
        // balanced_allocation.go PreScore: best-effort pods are skipped.
        if self.skip_best_effort
            && crate::score::ResourceAllocationScorer::is_best_effort(&pod_requests)
        {
            return Status::new(Code::Skip, Vec::new());
        }
        state.write(
            &resource_score_state_key(self.name),
            ResourceScoreState {
                pod_requests,
                usages: crate::score::node_usages(all_pods),
            },
        );
        Status::success()
    }
}

impl ScorePlugin for ResourceScore {
    fn score(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        let key = resource_score_state_key(self.name);
        let Some(s) = state.read::<ResourceScoreState>(&key) else {
            return (0, missing_state(&key));
        };
        let node = node_info.node();
        let usage = s
            .usages
            .get(&node.metadata.name)
            .cloned()
            .unwrap_or_default();
        match self.scorer.score(node, &usage, &s.pod_requests) {
            Ok(score) => (score, Status::success()),
            Err(m) => (0, Status::from_error(m)),
        }
    }
}

/// Key of ImageLocality's lazily computed image summary.
const IMAGE_LOCALITY_STATE_KEY: &str = "ImageLocalityImageStates";

/// The per-image `ImageStateSummary` over every node and the node count.
struct ImageLocalityState {
    states: std::collections::HashMap<String, (i64, usize)>,
    total_num_nodes: usize,
}

/// `imagelocality.ImageLocality` (`plugins/imagelocality/image_locality.go`):
/// favours nodes that already have the pod's container images, weighted by
/// how widely each image has spread (the "node heating" mitigation).
///
/// Deviation: upstream reads `nodeInfo.GetImageStates()`, maintained by the
/// scheduler cache; here the first Score of a cycle summarises the images of
/// every node and the rest of the cycle reuses it. No PreScore, no score
/// extensions.
pub struct ImageLocality;

impl Plugin for ImageLocality {
    fn name(&self) -> &'static str {
        names::IMAGE_LOCALITY
    }
}

impl ScorePlugin for ImageLocality {
    /// image_locality.go Score (:78-88).
    fn score(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        let all_nodes = node_info.all_nodes();
        let s = state.read_or_init(IMAGE_LOCALITY_STATE_KEY, || {
            let refs: Vec<&Node> = all_nodes.iter().collect();
            ImageLocalityState {
                states: crate::score::image_states(&refs),
                total_num_nodes: all_nodes.len(),
            }
        });
        (
            crate::score::image_locality_score(node_info.node(), pod, &s.states, s.total_num_nodes),
            Status::success(),
        )
    }
}

impl SignPlugin for ImageLocality {
    /// image_locality.go SignPod (:53-66): the sorted, normalised image names
    /// of the containers and init containers.
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        let mut names: Vec<String> = pod
            .spec
            .iter()
            .flat_map(|s| {
                s.containers
                    .iter()
                    .chain(s.init_containers.iter().flatten())
            })
            .map(|c| crate::score::normalized_image_name(&c.image))
            .collect();
        names.sort();
        names.dedup();
        signed(vec![SignFragment::new(
            signers::IMAGE_NAMES_SIGNER_NAME,
            serde_json::json!(names),
        )])
    }
}

/// Key of the InterPodAffinity PreScore state (`preScoreStateKey`).
const INTER_POD_AFFINITY_SCORE_STATE_KEY: &str = "PreScoreInterPodAffinity";

/// `interpodaffinity.InterPodAffinity` PreScore/Score/NormalizeScore
/// (`scoring.go:135-275`) over [`crate::inter_pod_affinity_score`].
///
/// Deviation: the namespace list (`nsLister`) is read through
/// [`Handle::list_namespaces`] only when a term carries a
/// `namespaceSelector`, as before this was a plugin object.
pub struct InterPodAffinityScore {
    pub args: crate::inter_pod_affinity_score::Args,
    /// Kept for `Handle.Parallelizer()`.
    pub handle: PluginHandle,
}

impl Plugin for InterPodAffinityScore {
    fn name(&self) -> &'static str {
        names::INTER_POD_AFFINITY
    }
}

#[async_trait]
impl PreScorePlugin for InterPodAffinityScore {
    /// scoring.go PreScore (:135-244): `Skip` when there is nothing to score.
    async fn pre_score(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[&Node],
        all_pods: &[Pod],
        all_nodes: &[Node],
        handle: &dyn Handle,
    ) -> Status {
        let namespaces = if crate::inter_pod_affinity_score::needs_namespaces(pod, all_pods) {
            match handle.list_namespaces().await {
                Ok(n) => n,
                Err(e) => return Status::from_error(format!("listing namespaces: {e}")),
            }
        } else {
            Vec::new()
        };
        match crate::inter_pod_affinity_score::pre_score(
            pod,
            all_nodes,
            all_pods,
            &namespaces,
            &self.args,
            self.handle.parallelizer(),
        ) {
            Ok(Some(s)) => {
                state.write(INTER_POD_AFFINITY_SCORE_STATE_KEY, s);
                Status::success()
            }
            Ok(None) => Status::new(Code::Skip, Vec::new()),
            Err(e) => Status::from_error(e),
        }
    }
}

impl ScorePlugin for InterPodAffinityScore {
    /// scoring.go Score (:259-275).
    fn score(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        let Some(s) = state.read::<crate::inter_pod_affinity_score::PreScoreState>(
            INTER_POD_AFFINITY_SCORE_STATE_KEY,
        ) else {
            return (0, missing_state(INTER_POD_AFFINITY_SCORE_STATE_KEY));
        };
        (
            crate::inter_pod_affinity_score::score(s, node_info.node()),
            Status::success(),
        )
    }

    /// scoring.go NormalizeScore (:277-317).
    fn normalize_score(
        &self,
        _state: &CycleState,
        _pod: &Pod,
        scores: &mut [NodeScore],
    ) -> Option<Status> {
        let mut v: Vec<i64> = scores.iter().map(|s| s.score).collect();
        crate::score::normalize_inter_pod_affinity(&mut v);
        for (s, n) in scores.iter_mut().zip(v) {
            s.score = n;
        }
        Some(Status::success())
    }
}

/// Key of the PodTopologySpread PreScore state (`preScoreStateKey`).
const POD_TOPOLOGY_SPREAD_SCORE_STATE_KEY: &str = "PreScorePodTopologySpread";

/// `podtopologyspread.PodTopologySpread` PreScore/Score/NormalizeScore
/// (`scoring.go:126-271`) over [`crate::pod_topology_spread_score`].
pub struct PodTopologySpreadScore {
    pub args: crate::pod_topology_spread_score::Args,
    /// Kept for `Handle.Parallelizer()`.
    pub handle: PluginHandle,
}

impl Plugin for PodTopologySpreadScore {
    fn name(&self) -> &'static str {
        names::POD_TOPOLOGY_SPREAD
    }
}

#[async_trait]
impl PreScorePlugin for PodTopologySpreadScore {
    /// scoring.go PreScore (:126-199): `Skip` when there is nothing to score.
    async fn pre_score(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        nodes: &[&Node],
        all_pods: &[Pod],
        all_nodes: &[Node],
        handle: &dyn Handle,
    ) -> Status {
        use crate::pod_topology_spread_score as pts;
        let default_selector = if pts::needs_default_selector(pod, &self.args) {
            match handle.default_selector_inputs(pod).await {
                Ok(inputs) => Some(pts::default_selector(pod, &inputs)),
                Err(e) => return Status::from_error(format!("reading listers: {e}")),
            }
        } else {
            None
        };
        let by_node = pts::pods_by_node(all_pods);
        match pts::pre_score(
            pod,
            nodes,
            all_nodes,
            &by_node,
            &self.args,
            default_selector.as_ref(),
            self.handle.parallelizer(),
        ) {
            Ok(Some(s)) => {
                state.write(POD_TOPOLOGY_SPREAD_SCORE_STATE_KEY, s);
                Status::success()
            }
            Ok(None) => Status::new(Code::Skip, Vec::new()),
            Err(e) => Status::from_error(e),
        }
    }
}

impl ScorePlugin for PodTopologySpreadScore {
    /// scoring.go Score (:204-231).
    fn score(&self, state: &CycleState, pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        let Some(s) = state.read::<crate::pod_topology_spread_score::PreScoreState>(
            POD_TOPOLOGY_SPREAD_SCORE_STATE_KEY,
        ) else {
            return (0, missing_state(POD_TOPOLOGY_SPREAD_SCORE_STATE_KEY));
        };
        let pods: Vec<&Pod> = node_info.pods().collect();
        (
            crate::pod_topology_spread_score::score(s, pod, node_info.node(), &pods),
            Status::success(),
        )
    }

    /// scoring.go NormalizeScore (:234-271).
    fn normalize_score(
        &self,
        state: &CycleState,
        _pod: &Pod,
        scores: &mut [NodeScore],
    ) -> Option<Status> {
        let Some(s) = state.read::<crate::pod_topology_spread_score::PreScoreState>(
            POD_TOPOLOGY_SPREAD_SCORE_STATE_KEY,
        ) else {
            return Some(missing_state(POD_TOPOLOGY_SPREAD_SCORE_STATE_KEY));
        };
        let names: Vec<String> = scores.iter().map(|s| s.name.clone()).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut v: Vec<i64> = scores.iter().map(|s| s.score).collect();
        crate::pod_topology_spread_score::normalize_score(s, &names, &mut v);
        for (s, n) in scores.iter_mut().zip(v) {
            s.score = n;
        }
        Some(Status::success())
    }
}

/// `volumebinding.VolumeBinding` PreScore and Score
/// (`volume_binding.go:456-523`) over [`crate::volume_binding`]; reads the
/// per-node `PodVolumes` the Filter left in the state.
///
/// Deviation: a pod without PVCs has no VolumeBinding state here (upstream's
/// PreFilter writes an empty `stateData` before its `Skip`); a missing state
/// reads as "no per-node volumes", which scores 0 as the empty state does.
pub struct VolumeBindingScore {
    /// `pl.scorer`, built from `VolumeBindingArgs.Shape`; upstream leaves it
    /// nil when `StorageCapacityScoring` is off, here the gate is read per
    /// call.
    scorer: Box<dyn Fn(&crate::volume_binding::ClassResourceMap) -> i64 + Send + Sync>,
}

impl VolumeBindingScore {
    pub fn new(shape: Vec<crate::volume_binding::FunctionShapePoint>) -> Self {
        Self {
            scorer: Box::new(crate::volume_binding::build_scorer_function(&shape)),
        }
    }
}

fn storage_capacity_scoring() -> bool {
    kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::StorageCapacityScoring,
    )
}

impl Plugin for VolumeBindingScore {
    fn name(&self) -> &'static str {
        names::VOLUME_BINDING
    }
}

#[async_trait]
impl PreScorePlugin for VolumeBindingScore {
    /// volume_binding.go PreScore (:456-468).
    async fn pre_score(
        &self,
        state: &mut CycleState,
        _pod: &Pod,
        _nodes: &[&Node],
        _all_pods: &[Pod],
        _all_nodes: &[Node],
        _handle: &dyn Handle,
    ) -> Status {
        let enabled = storage_capacity_scoring();
        if !enabled {
            // `pl.scorer == nil`
            return Status::new(Code::Skip, Vec::new());
        }
        let skip = match state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) {
            Some(s) => crate::volume_binding::pre_score_skip(
                &s.bind
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pod_volumes_by_node,
                enabled,
            ),
            None => false,
        };
        if skip {
            Status::new(Code::Skip, Vec::new())
        } else {
            Status::success()
        }
    }
}

impl ScorePlugin for VolumeBindingScore {
    /// volume_binding.go Score (:471-523).
    fn score(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> (i64, Status) {
        let enabled = storage_capacity_scoring();
        if !enabled {
            return (0, Status::success());
        }
        let Some(s) = state.read::<VolumeBindingFilterState>(VOLUME_BINDING_STATE_KEY) else {
            return (0, Status::success());
        };
        let by_node = s.bind.lock().unwrap_or_else(|e| e.into_inner());
        (
            crate::volume_binding::score(
                by_node
                    .pod_volumes_by_node
                    .get(&node_info.node().metadata.name),
                &*self.scorer,
                enabled,
            ),
            Status::success(),
        )
    }
}
