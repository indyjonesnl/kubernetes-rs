//! The `NodeDeclaredFeatureValidator` plugin
//! (`plugin/pkg/admission/nodedeclaredfeatures/admission.go`): a bound pod is
//! only updated in ways its node has declared support for.

use kubernetes_rs_common::feature_gates::{enabled, Feature};
use kubernetes_rs_common::node_declared_features::infer_for_pod_update;
use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_storage::Storage;

/// `Plugin.Validate`, for an UPDATE of `pods` or `pods/resize`. `Err` is the
/// cause the caller wraps in `admission.NewForbidden`.
pub async fn validate<S: Storage>(storage: &S, old: &Pod, new: &Pod) -> Result<(), String> {
    if !enabled(Feature::NodeDeclaredFeatures) {
        return Ok(());
    }
    let Some(node_name) = new
        .spec
        .as_ref()
        .and_then(|s| s.node_name.as_deref())
        .filter(|n| !n.is_empty())
    else {
        return Ok(());
    };
    // The generation only moves when the spec changes.
    if old.metadata.generation == new.metadata.generation {
        return Ok(());
    }
    let requirements = infer_for_pod_update(old, new);
    if requirements.is_empty() {
        return Ok(());
    }
    let key = kubernetes_rs_storage::build_key("nodes", None, node_name);
    let node: Node = storage.get(&key).await.map_err(|e| match e {
        kubernetes_rs_common::Error::NotFound(_) => format!("node \"{node_name}\" not found"),
        e => format!("failed to get node \"{node_name}\": {e}"),
    })?;
    let declared = node
        .status
        .as_ref()
        .and_then(|s| s.declared_features.as_deref())
        .unwrap_or_default();
    let missing: Vec<&str> = requirements
        .iter()
        .filter(|r| !declared.contains(r))
        .map(String::as_str)
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "pod update requires features {} which are not available on node \"{node_name}\"",
        missing.join(", ")
    ))
}
