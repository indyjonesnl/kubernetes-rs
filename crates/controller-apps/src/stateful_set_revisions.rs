//! The StatefulSet controller's revision history: `ControllerRevision`s built,
//! reused, renumbered and truncated as upstream does
//! (`pkg/controller/statefulset/stateful_set_control.go` and
//! `stateful_set_utils.go`).

use crate::controller_history::{
    create_controller_revision, equal_revision, find_equal_revisions, new_controller_revision,
    sort_controller_revisions, ControllerRevisionClient, CreateRevisionError, RevisionParent,
};
use crate::controller_ref_manager::get_controller_of;
use anyhow::Result;
use kubernetes_rs_common::resources::{ControllerRevision, Pod, PodTemplateSpec, StatefulSet};
use kubernetes_rs_common::types::Selector;
use kubernetes_rs_storage::{build_key, build_prefix, Storage};
use std::collections::HashSet;
use std::sync::Arc;

/// `apps.StatefulSetRevisionLabel`; its value is the revision's name.
pub const STATEFUL_SET_REVISION_LABEL: &str = "controller-revision-hash";

/// `getPatch`: the strategic merge patch that restores the set's pod template.
pub fn get_patch(set: &StatefulSet) -> Result<serde_json::Value> {
    patch_for_template(&set.spec.template)
}

fn patch_for_template(template: &PodTemplateSpec) -> Result<serde_json::Value> {
    // Without the `serviceAccount` alias, which only repeats the name: the
    // revision must not move when a stored template gains it.
    let template = kubernetes_rs_common::defaults::template_without_service_account_alias(template);
    let mut template = serde_json::to_value(template)?;
    numbers_as_float64(&mut template);
    template["$patch"] = "replace".into();
    Ok(serde_json::json!({"spec": {"template": template}}))
}

/// Upstream's `getPatch` reads the encoded set back with `encoding/json`,
/// where every number is a `float64`: an integer beyond 2^53 is rounded, and
/// marshalled with the shortest digits that give that float.
fn numbers_as_float64(value: &mut serde_json::Value) {
    use serde_json::Value;
    match value {
        Value::Number(n) if n.as_i64().is_some_and(|i| i.unsigned_abs() > 1 << 53) => {
            let float = n.as_f64().map(Value::from).unwrap_or_default();
            let digits = kubernetes_rs_common::go_json::marshal(&float);
            // Near `int64`'s limits the digits fall outside it, and must
            // fail to decode as they do upstream: above the maximum they stay
            // unsigned, below the minimum they stay a float, which
            // `go_json` writes with those same digits.
            if let Ok(rounded) = digits.parse::<i64>() {
                *n = rounded.into();
            } else if let Ok(rounded) = digits.parse::<u64>() {
                *n = rounded.into();
            } else if let Value::Number(float) = float {
                *n = float;
            }
        }
        Value::Array(items) => items.iter_mut().for_each(numbers_as_float64),
        Value::Object(fields) => fields.values_mut().for_each(numbers_as_float64),
        _ => {}
    }
}

/// `newRevision`.
fn new_revision(
    set: &StatefulSet,
    revision: i64,
    collision_count: Option<i32>,
) -> Result<ControllerRevision> {
    let labels = set
        .spec
        .template
        .metadata
        .as_ref()
        .and_then(|m| m.labels.clone())
        .unwrap_or_default();
    let mut cr = new_controller_revision(
        &RevisionParent {
            api_version: "apps/v1",
            kind: "StatefulSet",
            name: &set.metadata.name,
            uid: &set.metadata.uid,
        },
        &labels,
        get_patch(set)?,
        revision,
        collision_count,
    );
    cr.metadata.namespace = set.metadata.namespace.clone();
    cr.metadata.annotations = set.metadata.annotations.clone();
    Ok(cr)
}

/// The template a revision's patch carries. The patch replaces
/// `spec.template` whole (`$patch: replace`).
fn revision_template(revision: &ControllerRevision) -> Result<PodTemplateSpec> {
    let mut template = revision
        .data
        .as_ref()
        .and_then(|d| d.pointer("/spec/template"))
        .and_then(|t| t.as_object())
        .cloned()
        .ok_or_else(|| {
            anyhow::anyhow!("revision {} has no spec.template", revision.metadata.name)
        })?;
    template.remove("$patch");
    Ok(serde_json::from_value(template.into())?)
}

/// `ApplyRevision`: a copy of the set with the revision's state restored.
pub fn apply_revision(set: &StatefulSet, revision: &ControllerRevision) -> Result<StatefulSet> {
    let mut clone = set.clone();
    clone.spec.template = revision_template(revision)?;
    Ok(clone)
}

/// `setMatchesLatestExistingRevision` (gate
/// `StatefulSetSemanticRevisionComparison`, on by default): a stored revision
/// that only differs in serialization is not a template change.
fn set_matches_latest_existing_revision(
    proposed: &ControllerRevision,
    latest: &ControllerRevision,
) -> bool {
    let Ok(data) = revision_template(latest).and_then(|t| patch_for_template(&t)) else {
        return false;
    };
    let mut reconstructed = proposed.clone();
    reconstructed.data = Some(data);
    equal_revision(proposed, &reconstructed)
}

/// `realHistory.ListControllerRevisions`: the revisions the selector matches
/// that are controlled by the set or by nothing.
pub async fn list_revisions<S: Storage>(
    storage: &S,
    set: &StatefulSet,
    selector: &Selector,
) -> Result<Vec<ControllerRevision>> {
    let namespace = set.metadata.namespace.as_deref().unwrap_or("");
    let revisions: Vec<ControllerRevision> = storage
        .list(&build_prefix("controllerrevisions", Some(namespace)))
        .await?;
    Ok(revisions
        .into_iter()
        .filter(|r| {
            selector.matches(r.metadata.labels.as_ref())
                && get_controller_of(&r.metadata).is_none_or(|c| c.uid == set.metadata.uid)
        })
        .collect())
}

struct StorageRevisions<S>(Arc<S>);

#[async_trait::async_trait]
impl<S: Storage + 'static> ControllerRevisionClient for StorageRevisions<S> {
    async fn create(
        &self,
        namespace: &str,
        revision: &ControllerRevision,
    ) -> Result<ControllerRevision, CreateRevisionError> {
        let key = build_key(
            "controllerrevisions",
            Some(namespace),
            &revision.metadata.name,
        );
        match self.0.create(&key, revision).await {
            Ok(created) => Ok(created),
            Err(kubernetes_rs_common::Error::AlreadyExists(_)) => {
                Err(CreateRevisionError::AlreadyExists)
            }
            Err(e) => Err(CreateRevisionError::Other(e.into())),
        }
    }

    async fn get(&self, namespace: &str, name: &str) -> Result<ControllerRevision> {
        let key = build_key("controllerrevisions", Some(namespace), name);
        Ok(self.0.get(&key).await?)
    }
}

/// The result of [`get_stateful_set_revisions`].
pub struct StatefulSetRevisions {
    pub current: ControllerRevision,
    pub update: ControllerRevision,
    pub collision_count: i32,
}

/// `getStatefulSetRevisions`. `revisions` is sorted in place.
pub async fn get_stateful_set_revisions<S: Storage + 'static>(
    storage: &Arc<S>,
    set: &StatefulSet,
    revisions: &mut [ControllerRevision],
) -> Result<StatefulSetRevisions> {
    sort_controller_revisions(revisions);
    let status = set.status.as_ref();
    let mut collision_count = status.and_then(|s| s.collision_count).unwrap_or(0);
    let next = revisions.last().map_or(1, |r| r.revision + 1);
    let mut update = new_revision(set, next, Some(collision_count))?;

    let equal = find_equal_revisions(revisions, &update);
    let latest = revisions.last();
    match (equal.last(), latest) {
        // The equivalent revision is immediately prior: nothing changed.
        (Some(equal), Some(latest)) if equal_revision(latest, equal) => update = latest.clone(),
        // A rollback: the equivalent revision takes the next number
        // (`UpdateControllerRevision`).
        (Some(equal), _) => {
            let mut renumbered = (*equal).clone();
            if renumbered.revision != update.revision {
                renumbered.revision = update.revision;
                let key = build_key(
                    "controllerrevisions",
                    set.metadata.namespace.as_deref(),
                    &renumbered.metadata.name,
                );
                renumbered = storage.update(&key, &renumbered).await?;
            }
            update = renumbered;
        }
        (None, Some(latest)) if set_matches_latest_existing_revision(&update, latest) => {
            update = latest.clone()
        }
        _ => {
            update = create_controller_revision(
                &StorageRevisions(storage.clone()),
                &set.metadata.name,
                set.metadata.namespace.as_deref().unwrap_or(""),
                &update,
                Some(&mut collision_count),
            )
            .await?
        }
    }

    let current = status
        .and_then(|s| s.current_revision.as_deref())
        .and_then(|name| revisions.iter().find(|r| r.metadata.name == name))
        .cloned()
        .unwrap_or_else(|| update.clone());

    Ok(StatefulSetRevisions {
        current,
        update,
        collision_count,
    })
}

/// `truncateHistory`: delete the oldest revisions that neither a pod, the
/// current nor the update revision refers to, beyond `revisionHistoryLimit`.
pub async fn truncate_history<S: Storage>(
    storage: &S,
    set: &StatefulSet,
    pods: &[Pod],
    revisions: &[ControllerRevision],
    current: &ControllerRevision,
    update: &ControllerRevision,
) -> Result<()> {
    let mut live: HashSet<&str> = HashSet::from([
        current.metadata.name.as_str(),
        update.metadata.name.as_str(),
    ]);
    live.extend(
        pods.iter()
            .filter_map(|p| p.metadata.labels.as_ref()?.get(STATEFUL_SET_REVISION_LABEL))
            .map(String::as_str),
    );
    let history: Vec<&ControllerRevision> = revisions
        .iter()
        .filter(|r| !live.contains(r.metadata.name.as_str()))
        .collect();
    // Defaulted to 10 (`SetDefaults_StatefulSet`).
    let Ok(limit) = usize::try_from(set.spec.revision_history_limit.unwrap_or(10)) else {
        return Ok(());
    };
    for revision in history.iter().take(history.len().saturating_sub(limit)) {
        let key = build_key(
            "controllerrevisions",
            set.metadata.namespace.as_deref(),
            &revision.metadata.name,
        );
        storage.delete(&key).await?;
    }
    Ok(())
}
