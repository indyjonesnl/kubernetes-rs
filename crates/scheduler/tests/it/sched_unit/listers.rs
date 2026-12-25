//! A `fwk::Handle` over an empty cluster: no Services, controllers or
//! namespaces, as the listers return for a cluster with none.
use async_trait::async_trait;
use kubernetes_rs_common::resources::{Namespace, Pod};
use kubernetes_rs_scheduler::fwk::Handle;
use kubernetes_rs_scheduler::pod_topology_spread_score::DefaultSelectorInputs;

pub struct EmptyListers;

#[async_trait]
impl Handle for EmptyListers {
    async fn default_selector_inputs(&self, _pod: &Pod) -> Result<DefaultSelectorInputs, String> {
        Ok(DefaultSelectorInputs {
            service_selectors: Vec::new(),
            owner: None,
        })
    }

    async fn list_namespaces(&self) -> Result<Vec<Namespace>, String> {
        Ok(Vec::new())
    }
}

/// A cycle runs PreFilter before any scoring; DynamicResources' Score reads
/// the state its PreFilter wrote (dynamicresources.go:839-842).
pub async fn pre_filter_dynamic_resources(
    state: &mut kubernetes_rs_scheduler::fwk::CycleState,
    pod: &kubernetes_rs_common::resources::Pod,
) {
    use kubernetes_rs_scheduler::fwk::PreFilterPlugin;
    kubernetes_rs_scheduler::in_tree::DynamicResources::default()
        .pre_filter(
            state,
            pod,
            &[],
            &[],
            &kubernetes_rs_scheduler::fwk::NoHandle,
        )
        .await;
}
