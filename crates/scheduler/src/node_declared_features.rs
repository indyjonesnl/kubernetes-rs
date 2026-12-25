//! The `NodeDeclaredFeatures` plugin (KEP-5328), behind the alpha gate of the
//! same name.
//!
//! Upstream: `pkg/scheduler/framework/plugins/nodedeclaredfeatures/
//! nodedeclaredfeatures.go`.

use std::collections::BTreeSet;

use async_trait::async_trait;
use kubernetes_rs_common::feature_gates::{self, Feature};
pub use kubernetes_rs_common::node_declared_features::infer_for_pod_scheduling;
use kubernetes_rs_common::resources::{Node, Pod};

use crate::framework_runtime::names;
use crate::fwk::{
    Code, CycleState, FilterPlugin, Handle, NodeInfo, Plugin, PreFilterPlugin, PreFilterResult,
    SignFragment, SignPlugin, Status,
};

const PRE_FILTER_STATE_KEY: &str = "PreFilterNodeDeclaredFeatures";

struct Requirements(BTreeSet<String>);

pub struct NodeDeclaredFeatures {
    enabled: bool,
}

impl NodeDeclaredFeatures {
    /// `New`: does nothing unless the gate is on.
    pub fn new() -> Self {
        Self {
            enabled: feature_gates::enabled(Feature::NodeDeclaredFeatures),
        }
    }
}

impl Default for NodeDeclaredFeatures {
    fn default() -> Self {
        Self::new()
    }
}

impl Plugin for NodeDeclaredFeatures {
    fn name(&self) -> &'static str {
        names::NODE_DECLARED_FEATURES
    }
}

#[async_trait]
impl PreFilterPlugin for NodeDeclaredFeatures {
    async fn pre_filter(
        &self,
        state: &mut CycleState,
        pod: &Pod,
        _nodes: &[Node],
        _all_pods: &[Pod],
        _handle: &dyn Handle,
    ) -> (Option<PreFilterResult>, Status) {
        let skip = || (None, Status::new(Code::Skip, Vec::new()));
        if !self.enabled {
            return skip();
        }
        let requirements = infer_for_pod_scheduling(pod);
        if requirements.is_empty() {
            return skip();
        }
        state.write(PRE_FILTER_STATE_KEY, Requirements(requirements));
        (None, Status::success())
    }
}

#[async_trait]
impl FilterPlugin for NodeDeclaredFeatures {
    async fn filter(&self, state: &CycleState, _pod: &Pod, node_info: &NodeInfo<'_>) -> Status {
        if !self.enabled {
            return Status::success();
        }
        let Some(Requirements(requirements)) = state.read(PRE_FILTER_STATE_KEY) else {
            return Status::from_error(format!(
                "error reading \"{PRE_FILTER_STATE_KEY}\" from cycle-state: not found"
            ));
        };
        // `MatchNodeFeatureSet`.
        let declared = node_info
            .node()
            .status
            .as_ref()
            .and_then(|s| s.declared_features.as_deref())
            .unwrap_or_default();
        let unsatisfied: Vec<&str> = requirements
            .iter()
            .filter(|r| !declared.contains(r))
            .map(String::as_str)
            .collect();
        if unsatisfied.is_empty() {
            return Status::success();
        }
        Status::new(
            Code::UnschedulableAndUnresolvable,
            vec![format!(
                "node declared features check failed - unsatisfied requirements: {}",
                unsatisfied.join(", ")
            )],
        )
    }
}

impl SignPlugin for NodeDeclaredFeatures {
    fn sign_pod(&self, pod: &Pod) -> (Vec<SignFragment>, Status) {
        // Disabled, the plugin adds nothing. (Upstream has no framework to
        // infer with there: `New` leaves `ndfFramework` nil.)
        if !self.enabled {
            return (Vec::new(), Status::success());
        }
        let features: Vec<String> = infer_for_pod_scheduling(pod).into_iter().collect();
        (
            vec![SignFragment::new(
                crate::signers::FEATURES_SIGNER_NAME,
                serde_json::json!(features),
            )],
            Status::success(),
        )
    }
}
