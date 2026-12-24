//! `rollback` to a previous revision, requested through the deprecated
//! annotation (pkg/controller/deployment/rollback.go).

use crate::deployment::DeploymentController;
use crate::deployment_util::{skipped_annotation, REVISION_ANNOTATION};
use kubernetes_rs_common::resources::{Deployment, EventType, ReplicaSet};
use kubernetes_rs_storage::{build_key, Storage};

/// `apps.DeprecatedRollbackTo`.
pub(crate) const ROLLBACK_TO_ANNOTATION: &str = "deprecated.deployment.rollback.to";

/// `getRollbackTo`: the requested revision; an invalid one is ignored.
pub(crate) fn rollback_to(deployment: &Deployment) -> Option<i64> {
    deployment
        .metadata
        .annotations
        .as_ref()?
        .get(ROLLBACK_TO_ANNOTATION)?
        .parse()
        .ok()
}

/// `Revision`: 0 without the annotation, `None` if it cannot be read.
fn revision(rs: &ReplicaSet) -> Option<i64> {
    match rs
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get(REVISION_ANNOTATION))
    {
        Some(value) => value.parse().ok(),
        None => Some(0),
    }
}

/// `LastRevision`: the second highest revision.
fn last_revision(replica_sets: &[ReplicaSet]) -> i64 {
    let (mut max, mut second) = (0, 0);
    for value in replica_sets.iter().filter_map(revision) {
        if value >= max {
            second = max;
            max = value;
        } else if value > second {
            second = value;
        }
    }
    second
}

/// `SetFromReplicaSetTemplate` and `SetDeploymentAnnotationsTo`.
fn roll_back_to(deployment: &mut Deployment, rs: &ReplicaSet) {
    deployment.spec.template = rs.spec.template.clone();
    if let Some(labels) = deployment
        .spec
        .template
        .metadata
        .as_mut()
        .and_then(|m| m.labels.as_mut())
    {
        labels.remove("pod-template-hash");
    }
    let annotations = deployment
        .metadata
        .annotations
        .get_or_insert_with(Default::default);
    annotations.retain(|key, _| skipped_annotation(key));
    for (key, value) in rs.metadata.annotations.iter().flatten() {
        if !skipped_annotation(key) {
            annotations.insert(key.clone(), value.clone());
        }
    }
}

impl<S: Storage + 'static> DeploymentController<S> {
    /// `rollback`: copy the template of the requested revision into the
    /// Deployment. The request is cleared in every case.
    pub(crate) async fn rollback(
        &self,
        deployment: &Deployment,
        replica_sets: &[ReplicaSet],
        requested: i64,
    ) -> kubernetes_rs_common::Result<()> {
        let namespace = deployment.metadata.namespace.as_deref();
        let key = build_key("deployments", namespace, &deployment.metadata.name);
        let mut updated = self.latest(&key, deployment);

        let target = match requested {
            0 => last_revision(replica_sets),
            revision => revision,
        };
        if target == 0 {
            self.record_deployment_event(
                deployment,
                EventType::Warning,
                "DeploymentRollbackRevisionNotFound",
                "Unable to find last revision.",
            )
            .await;
            return self.clear_rollback_to(&key, updated).await;
        }

        let Some(rs) = replica_sets.iter().find(|rs| revision(rs) == Some(target)) else {
            self.record_deployment_event(
                deployment,
                EventType::Warning,
                "DeploymentRollbackRevisionNotFound",
                "Unable to find the revision to rollback to.",
            )
            .await;
            return self.clear_rollback_to(&key, updated).await;
        };

        // `rollbackToTemplate`.
        let performed = !self.replicaset_matches_template(rs, &updated);
        if performed {
            roll_back_to(&mut updated, rs);
        } else {
            let message = format!(
                "The rollback revision contains the same template as current deployment {:?}",
                deployment.metadata.name
            );
            self.record_deployment_event(
                deployment,
                EventType::Warning,
                "DeploymentRollbackTemplateUnchanged",
                &message,
            )
            .await;
        }
        self.clear_rollback_to(&key, updated).await?;
        if performed {
            let message = format!(
                "Rolled back deployment {:?} to revision {target}",
                deployment.metadata.name
            );
            self.record_deployment_event(
                deployment,
                EventType::Normal,
                "DeploymentRollback",
                &message,
            )
            .await;
        }
        Ok(())
    }

    /// `updateDeploymentAndClearRollbackTo`.
    async fn clear_rollback_to(
        &self,
        key: &str,
        mut deployment: Deployment,
    ) -> kubernetes_rs_common::Result<()> {
        if let Some(annotations) = deployment.metadata.annotations.as_mut() {
            annotations.remove(ROLLBACK_TO_ANNOTATION);
        }
        self.storage.update(key, &deployment).await?;
        Ok(())
    }
}
