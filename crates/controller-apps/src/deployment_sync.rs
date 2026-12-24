//! Scaling and cleanup of a Deployment's ReplicaSets.
//!
//! Port of `sync`, `scale`, `scaleReplicaSet`, `cleanupDeployment` and
//! `isScalingEvent` (pkg/controller/deployment/sync.go), with
//! `FindActiveOrLatest`, `IsSaturated` and `GetDesiredReplicasAnnotation`
//! (util/deployment_util.go). Events are not recorded yet.

use crate::deployment::DeploymentController;
use crate::deployment_util::{
    get_replica_set_fraction, get_replica_set_proportion, max_surge, set_replicas_annotations,
    DESIRED_REPLICAS_ANNOTATION, MAX_REPLICAS_ANNOTATION, REVISION_ANNOTATION,
};
use kubernetes_rs_common::resources::{Deployment, EventType, ReplicaSet};
use kubernetes_rs_storage::{build_key, Storage};
use std::cmp::Ordering;
use tracing::info;

/// `getRollbackTo` (rollback.go): whether a rollback is requested.
fn rollback_requested(deployment: &Deployment) -> bool {
    deployment
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get("deprecated.deployment.rollback.to"))
        .is_some_and(|revision| revision.parse::<i64>().is_ok())
}

/// `getNonNegativeInt32FromAnnotationVerbose`.
fn replicas_annotation(rs: &ReplicaSet, name: &str) -> Option<i32> {
    let value = rs.metadata.annotations.as_ref()?.get(name)?;
    value.parse::<i32>().ok().filter(|replicas| *replicas >= 0)
}

/// `ReplicaSetsByCreationTimestamp`.
fn by_creation(a: &ReplicaSet, b: &ReplicaSet) -> Ordering {
    a.metadata
        .creation_timestamp
        .cmp(&b.metadata.creation_timestamp)
        .then_with(|| a.metadata.name.cmp(&b.metadata.name))
}

/// `isScalingEvent`: an active ReplicaSet was sized for another replica count.
pub(crate) fn is_scaling_event(deployment: &Deployment, replica_sets: &[ReplicaSet]) -> bool {
    let desired = deployment.spec.replicas.unwrap_or(1);
    replica_sets
        .iter()
        .filter(|rs| rs.spec.replicas > 0)
        .filter_map(|rs| replicas_annotation(rs, DESIRED_REPLICAS_ANNOTATION))
        .any(|annotated| annotated != desired)
}

/// `FindActiveOrLatest`: the only active ReplicaSet, or the newest if none is.
fn find_active_or_latest<'a>(
    new_rs: Option<&'a ReplicaSet>,
    old: &[&'a ReplicaSet],
) -> Option<&'a ReplicaSet> {
    let mut active = old
        .iter()
        .copied()
        .chain(new_rs)
        .filter(|rs| rs.spec.replicas > 0);
    match (active.next(), active.next()) {
        (None, _) => new_rs.or_else(|| old.iter().copied().max_by(|a, b| by_creation(a, b))),
        (only, None) => only,
        _ => None,
    }
}

/// `IsSaturated`.
fn is_saturated(deployment: &Deployment, rs: Option<&ReplicaSet>) -> bool {
    let desired = deployment.spec.replicas.unwrap_or(1);
    rs.is_some_and(|rs| {
        rs.spec.replicas == desired
            && replicas_annotation(rs, DESIRED_REPLICAS_ANNOTATION) == Some(desired)
            && rs.status.as_ref().map_or(0, |s| s.available_replicas) == desired
    })
}

impl<S: Storage + 'static> DeploymentController<S> {
    /// `sync`: for a paused Deployment and for scaling events.
    pub(crate) async fn sync(&self, deployment: &Deployment) -> kubernetes_rs_common::Result<()> {
        let replica_sets = self.list_owned_replicasets(deployment).await?;
        let new_rs = self.find_new_replicaset(&replica_sets, deployment);
        let old: Vec<&ReplicaSet> = replica_sets
            .iter()
            .filter(|rs| new_rs.is_none_or(|new| new.metadata.name != rs.metadata.name))
            .collect();
        self.scale(deployment, new_rs, &old).await?;

        if deployment.spec.paused.unwrap_or(false) && !rollback_requested(deployment) {
            self.cleanup_deployment(deployment, &old).await?;
        }

        let replica_sets = self.list_owned_replicasets(deployment).await?;
        self.sync_deployment_status(deployment, &replica_sets).await
    }

    /// `scale`: scale the only active ReplicaSet to the Deployment's size, or
    /// distribute the change over the active ones in proportion to their size.
    async fn scale(
        &self,
        deployment: &Deployment,
        new_rs: Option<&ReplicaSet>,
        old: &[&ReplicaSet],
    ) -> kubernetes_rs_common::Result<()> {
        let desired = deployment.spec.replicas.unwrap_or(1);
        if let Some(rs) = find_active_or_latest(new_rs, old) {
            return self.scale_if_resized(deployment, rs, desired).await;
        }

        // A saturated new ReplicaSet: the old ones go to zero.
        if is_saturated(deployment, new_rs) {
            for rs in old.iter().filter(|rs| rs.spec.replicas > 0) {
                self.scale_if_resized(deployment, rs, 0).await?;
            }
            return Ok(());
        }

        let rolling = deployment
            .spec
            .strategy
            .as_ref()
            .is_none_or(|s| s.strategy_type == "RollingUpdate");
        if !rolling {
            return Ok(());
        }

        let mut active: Vec<&ReplicaSet> = old
            .iter()
            .copied()
            .chain(new_rs)
            .filter(|rs| rs.spec.replicas > 0)
            .collect();
        let total: i32 = active.iter().map(|rs| rs.spec.replicas).sum();
        let surge = max_surge(deployment);
        let allowed = if desired > 0 {
            desired.saturating_add(surge)
        } else {
            0
        };
        let to_add = allowed - total;
        // Larger first; among equals newer first when growing, older first
        // when shrinking.
        active.sort_by(|a, b| {
            b.spec
                .replicas
                .cmp(&a.spec.replicas)
                .then_with(|| match to_add.cmp(&0) {
                    Ordering::Greater => by_creation(b, a),
                    _ => by_creation(a, b),
                })
        });

        let status_replicas = deployment
            .status
            .as_ref()
            .and_then(|s| s.replicas)
            .unwrap_or(0);
        let mut added = 0;
        let mut sizes: Vec<i32> = Vec::with_capacity(active.len());
        for rs in &active {
            let proportion = get_replica_set_proportion(
                rs.spec.replicas,
                || {
                    get_replica_set_fraction(
                        rs.spec.replicas,
                        replicas_annotation(rs, MAX_REPLICAS_ANNOTATION),
                        desired,
                        surge,
                        status_replicas,
                    )
                },
                to_add,
                added,
            );
            sizes.push(rs.spec.replicas + proportion);
            added += proportion;
        }
        // The leftover goes to the largest.
        if let Some(first) = sizes.first_mut() {
            if to_add != 0 {
                *first = (*first + to_add - added).max(0);
            }
        }

        for (rs, size) in active.into_iter().zip(sizes) {
            self.scale_replica_set(deployment, rs, size).await?;
        }
        Ok(())
    }

    /// `scaleReplicaSetAndRecordEvent`: nothing to do at the size already.
    pub(crate) async fn scale_if_resized(
        &self,
        deployment: &Deployment,
        rs: &ReplicaSet,
        replicas: i32,
    ) -> kubernetes_rs_common::Result<()> {
        if rs.spec.replicas == replicas {
            return Ok(());
        }
        self.scale_replica_set(deployment, rs, replicas).await
    }

    /// `scaleReplicaSet`: the size and the replica annotations in one write.
    async fn scale_replica_set(
        &self,
        deployment: &Deployment,
        rs: &ReplicaSet,
        replicas: i32,
    ) -> kubernetes_rs_common::Result<()> {
        let namespace = rs.metadata.namespace.as_deref().unwrap_or("default");
        let key = build_key("replicasets", Some(namespace), &rs.metadata.name);
        // Read again: this sync may already have written it.
        let mut updated: ReplicaSet = self.storage.get(&key).await?;
        let desired = deployment.spec.replicas.unwrap_or(1);
        let max = desired.saturating_add(max_surge(deployment));
        let annotated = set_replicas_annotations(&mut updated, desired, max);
        if updated.spec.replicas == replicas && !annotated {
            return Ok(());
        }
        info!(
            "Scaling ReplicaSet {}/{} from {} to {}",
            namespace, rs.metadata.name, updated.spec.replicas, replicas
        );
        let old_replicas = updated.spec.replicas;
        updated.spec.replicas = replicas;
        self.storage.update(&key, &updated).await?;
        // `scaleReplicaSet` (sync.go:420-435): only a change of size.
        if old_replicas != replicas {
            let direction = if old_replicas < replicas {
                "up"
            } else {
                "down"
            };
            let message = format!(
                "Scaled {direction} replica set {} from {old_replicas} to {replicas}",
                rs.metadata.name
            );
            self.record_deployment_event(
                deployment,
                EventType::Normal,
                "ScalingReplicaSet",
                &message,
            )
            .await;
        }
        Ok(())
    }

    /// `cleanupDeployment`: delete the oldest old ReplicaSets beyond
    /// `revisionHistoryLimit` that are scaled down and observed.
    pub(crate) async fn cleanup_deployment(
        &self,
        deployment: &Deployment,
        old: &[&ReplicaSet],
    ) -> kubernetes_rs_common::Result<()> {
        // `HasRevisionHistoryLimit`: unset or MaxInt32 keeps everything.
        let Some(limit) = deployment
            .spec
            .revision_history_limit
            .filter(|limit| *limit != i32::MAX)
        else {
            return Ok(());
        };
        let mut cleanable: Vec<&ReplicaSet> = old
            .iter()
            .copied()
            .filter(|rs| rs.metadata.deletion_timestamp.is_none())
            .collect();
        let excess = cleanable.len().saturating_sub(limit.max(0) as usize);
        // `ReplicaSetsByRevision`: by age if a revision cannot be read.
        let revision = |rs: &ReplicaSet| {
            rs.metadata
                .annotations
                .as_ref()
                .and_then(|a| a.get(REVISION_ANNOTATION))
                .map_or(Some(0), |v| v.parse::<i64>().ok())
        };
        cleanable.sort_by(|a, b| match (revision(a), revision(b)) {
            (Some(x), Some(y)) if x != y => x.cmp(&y),
            _ => by_creation(a, b),
        });

        for rs in cleanable.into_iter().take(excess) {
            let status = rs.status.clone().unwrap_or_default();
            if status.replicas != 0
                || rs.spec.replicas != 0
                || rs.metadata.generation.unwrap_or(0) > status.observed_generation.unwrap_or(0)
            {
                continue;
            }
            let namespace = rs.metadata.namespace.as_deref().unwrap_or("default");
            let key = build_key("replicasets", Some(namespace), &rs.metadata.name);
            info!(
                "Cleaning up old ReplicaSet {}/{} (revisionHistoryLimit={})",
                namespace, rs.metadata.name, limit
            );
            match self.storage.delete(&key).await {
                Ok(()) | Err(kubernetes_rs_common::Error::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}
