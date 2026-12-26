//! The `Recreate` strategy (pkg/controller/deployment/recreate.go).

use crate::controller_ref_manager::get_controller_of;
use crate::deployment::DeploymentController;
use crate::deployment_util::deployment_complete;
use kubernetes_rs_common::resources::{Deployment, Pod, ReplicaSet};
use kubernetes_rs_common::types::{label_selector_as_selector, Phase};
use kubernetes_rs_storage::{build_prefix, Storage};

impl<S: Storage + 'static> DeploymentController<S> {
    /// `rolloutRecreate`: all old pods are gone before the new ReplicaSet is
    /// created or scaled up.
    pub(crate) async fn rollout_recreate(
        &self,
        deployment: &Deployment,
        replicasets: &[ReplicaSet],
    ) -> kubernetes_rs_common::Result<()> {
        let new_name = self
            .find_new_replicaset(replicasets, deployment)
            .map(|rs| rs.metadata.name.clone());
        let (new, old): (Vec<&ReplicaSet>, Vec<&ReplicaSet>) = replicasets
            .iter()
            .partition(|rs| Some(&rs.metadata.name) == new_name.as_ref());
        let new = new.first().copied();

        // `scaleDownOldReplicaSetsForRecreate`.
        let mut scaled_down = false;
        for rs in old.iter().filter(|rs| rs.spec.replicas > 0) {
            self.scale_if_resized(deployment, rs, 0).await?;
            scaled_down = true;
        }
        // "Do not process a deployment when it has old pods running."
        if scaled_down || self.old_pods_running(deployment, new, &old).await? {
            return self.update_deployment_status(deployment).await;
        }

        match new {
            // `scaleUpNewReplicaSetForRecreate`.
            Some(rs) => {
                self.scale_if_resized(deployment, rs, deployment.spec.replicas.unwrap_or(1))
                    .await?
            }
            None => self.create_replicaset(deployment).await?,
        }

        let complete = deployment
            .status
            .as_ref()
            .is_some_and(|status| deployment_complete(deployment, status));
        if complete {
            self.cleanup_deployment(deployment, &old).await?;
        }
        self.update_deployment_status(deployment).await
    }

    /// `oldPodsRunning`: an old ReplicaSet still reports replicas, or one of
    /// its pods has not reached a terminal phase. A terminating pod counts.
    async fn old_pods_running(
        &self,
        deployment: &Deployment,
        new: Option<&ReplicaSet>,
        old: &[&ReplicaSet],
    ) -> kubernetes_rs_common::Result<bool> {
        // `util.GetActualReplicaCountForReplicaSets`.
        if old
            .iter()
            .any(|rs| rs.status.as_ref().is_some_and(|s| s.replicas > 0))
        {
            return Ok(true);
        }
        // `getPodMapForDeployment`: the selected pods of these ReplicaSets.
        let selector = label_selector_as_selector(deployment.spec.selector.as_ref())
            .map_err(kubernetes_rs_common::Error::InvalidResource)?;
        let namespace = deployment.metadata.namespace.as_deref();
        let pods: Vec<Pod> = self
            .storage
            .list(&build_prefix("pods", Some(namespace.unwrap_or("default"))))
            .await?;
        Ok(pods.iter().any(|pod| {
            selector.matches(pod.metadata.labels.as_ref())
                && get_controller_of(&pod.metadata).is_some_and(|owner| {
                    old.iter().any(|rs| rs.metadata.uid == owner.uid)
                        && new.is_none_or(|rs| rs.metadata.uid != owner.uid)
                })
                && !matches!(
                    pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                    Some(Phase::Succeeded | Phase::Failed)
                )
        }))
    }
}
