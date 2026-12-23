// Deletion handling with finalizer support
//
// Implements:
// - Graceful deletion with finalizers
// - Deletion timestamp management
// - Cascade deletion support

use crate::types::{DeletionPropagation, ObjectMeta};
use chrono::{DateTime, Duration, SubsecRound, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Deletion request with options
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteOptions {
    /// Deletion propagation policy
    #[serde(skip_serializing_if = "Option::is_none")]
    pub propagation_policy: Option<DeletionPropagation>,

    /// Grace period seconds before deletion
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grace_period_seconds: Option<i64>,

    /// Preconditions for deletion
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preconditions: Option<Preconditions>,

    /// Whether to orphan dependents (deprecated, use propagation_policy)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub orphan_dependents: Option<bool>,

    /// Whether to perform a dry run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<Vec<String>>,

    /// IgnoreStoreReadErrorWithClusterBreakingPotential allows the API server
    /// to bypass the storage read step during deletion. This is only intended
    /// for break-glass recovery (cluster-breaking scenarios) and is mutually
    /// exclusive with every other DeleteOptions field. Mirrors upstream
    /// `metav1.DeleteOptions.IgnoreStoreReadErrorWithClusterBreakingPotential`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ignore_store_read_error_with_cluster_breaking_potential: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Preconditions {
    /// UID must match
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,

    /// ResourceVersion must match
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_version: Option<String>,
}

impl Default for DeleteOptions {
    fn default() -> Self {
        Self {
            propagation_policy: Some(DeletionPropagation::Background),
            grace_period_seconds: Some(30),
            preconditions: None,
            orphan_dependents: None,
            dry_run: None,
            ignore_store_read_error_with_cluster_breaking_potential: None,
        }
    }
}

/// Result of a deletion attempt
#[derive(Debug, Clone, PartialEq)]
pub enum DeletionResult {
    /// Resource was deleted immediately
    Deleted,

    /// Resource was marked for deletion (has finalizers)
    MarkedForDeletion,

    /// Deletion was deferred (precondition failed)
    Deferred(String),
}

/// `rest.GarbageCollectionPolicy` (apiserver `pkg/registry/rest/delete.go:40-47`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GarbageCollectionPolicy {
    DeleteDependents,
    OrphanDependents,
    /// The resource does not support garbage collection: DELETE never adds a
    /// GC finalizer.
    Unsupported,
}

/// What `BeforeDelete` decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeleteDecision {
    /// The object must be updated with a deletion timestamp rather than
    /// removed now.
    pub graceful: bool,
    /// A graceful deletion is already under way and this request changes
    /// nothing.
    pub graceful_pending: bool,
}

/// `metav1.FinalizerOrphanDependents`.
const FINALIZER_ORPHAN_DEPENDENTS: &str = "orphan";
/// `metav1.FinalizerDeleteDependents`.
const FINALIZER_DELETE_DEPENDENTS: &str = "foregroundDeletion";

/// `deletionFinalizersForGarbageCollection` (apiserver
/// `pkg/registry/generic/registry/store.go:976-1004`), for a store with garbage
/// collection enabled. Returns whether the finalizer list changed, and the list
/// to store.
pub fn deletion_finalizers_for_garbage_collection(
    policy: Option<GarbageCollectionPolicy>,
    existing: Vec<String>,
    options: &DeleteOptions,
) -> (bool, Vec<String>) {
    let should_orphan = should_orphan_dependents(policy, &existing, options);
    let should_delete = should_delete_dependents(policy, &existing, options);

    let mut new_finalizers: Vec<String> = existing
        .iter()
        .filter(|f| {
            f.as_str() != FINALIZER_ORPHAN_DEPENDENTS && f.as_str() != FINALIZER_DELETE_DEPENDENTS
        })
        .cloned()
        .collect();
    if should_orphan {
        new_finalizers.push(FINALIZER_ORPHAN_DEPENDENTS.to_string());
    }
    if should_delete {
        new_finalizers.push(FINALIZER_DELETE_DEPENDENTS.to_string());
    }

    let old: std::collections::BTreeSet<&String> = existing.iter().collect();
    let new: std::collections::BTreeSet<&String> = new_finalizers.iter().collect();
    if old == new {
        return (false, existing);
    }
    (true, new_finalizers)
}

/// `shouldOrphanDependents` (store.go:883-929).
fn should_orphan_dependents(
    policy: Option<GarbageCollectionPolicy>,
    finalizers: &[String],
    options: &DeleteOptions,
) -> bool {
    if policy == Some(GarbageCollectionPolicy::Unsupported) {
        return false;
    }
    // An explicit policy set at deletion time overrides everything.
    if let Some(orphan) = options.orphan_dependents {
        return orphan;
    }
    match options.propagation_policy {
        Some(DeletionPropagation::Orphan) => return true,
        Some(DeletionPropagation::Background | DeletionPropagation::Foreground) => return false,
        // Upstream's switch has no default case (store.go:901-908).
        Some(DeletionPropagation::Unknown(_)) | None => {}
    }
    // A finalizer already on the object overrides the default.
    for f in finalizers {
        match f.as_str() {
            FINALIZER_ORPHAN_DEPENDENTS => return true,
            FINALIZER_DELETE_DEPENDENTS => return false,
            _ => {}
        }
    }
    policy == Some(GarbageCollectionPolicy::OrphanDependents)
}

/// `shouldDeleteDependents` (store.go:935-969).
fn should_delete_dependents(
    policy: Option<GarbageCollectionPolicy>,
    finalizers: &[String],
    options: &DeleteOptions,
) -> bool {
    if policy == Some(GarbageCollectionPolicy::Unsupported) {
        return false;
    }
    if options.orphan_dependents.is_some() {
        return false;
    }
    match options.propagation_policy {
        Some(DeletionPropagation::Foreground) => return true,
        Some(DeletionPropagation::Background | DeletionPropagation::Orphan) => return false,
        Some(DeletionPropagation::Unknown(_)) | None => {}
    }
    for f in finalizers {
        match f.as_str() {
            FINALIZER_DELETE_DEPENDENTS => return true,
            FINALIZER_ORPHAN_DEPENDENTS => return false,
            _ => {}
        }
    }
    false
}

/// The finalizers the first delete of a namespace stores, or `None` when they
/// do not change (`REST.Delete`, `pkg/registry/core/namespace/storage/storage.go:178-238`,
/// with `shouldHaveOrphanFinalizer` `:268-277` and
/// `shouldHaveDeleteDependentsFinalizer` `:279-288`).
pub fn namespace_deletion_finalizers(
    current: &[String],
    options: &DeleteOptions,
) -> Option<Vec<String>> {
    let has = |f: &str| current.iter().any(|c| c == f);
    let want_orphan = match (options.orphan_dependents, &options.propagation_policy) {
        (Some(orphan), _) => orphan,
        (None, Some(policy)) => *policy == DeletionPropagation::Orphan,
        (None, None) => has(FINALIZER_ORPHAN_DEPENDENTS),
    };
    let want_delete = match (options.orphan_dependents, &options.propagation_policy) {
        (Some(orphan), _) => !orphan,
        (None, Some(policy)) => *policy == DeletionPropagation::Foreground,
        (None, None) => has(FINALIZER_DELETE_DEPENDENTS),
    };
    let should_have = [
        (FINALIZER_ORPHAN_DEPENDENTS, want_orphan),
        (FINALIZER_DELETE_DEPENDENTS, want_delete),
    ];
    if should_have.iter().all(|(f, want)| has(f) == *want) {
        return None;
    }
    let mut new: Vec<String> = current
        .iter()
        .filter(|f| {
            !should_have
                .iter()
                .any(|(g, want)| f.as_str() == *g && !want)
        })
        .cloned()
        .collect();
    for (f, want) in should_have {
        if want && !new.iter().any(|c| c == f) {
            new.push(f.to_string());
        }
    }
    Some(new)
}

/// `markAsDeleting` (store.go:1009-1029).
pub fn mark_as_deleting(meta: &mut ObjectMeta, now: DateTime<Utc>) {
    let now = now.trunc_subsecs(0);
    // The generation bump for resources without graceful deletion; graceful
    // ones get it in [`start_graceful_deletion`].
    if meta.deletion_timestamp.is_none() {
        if let Some(g) = meta.generation.filter(|g| *g > 0) {
            meta.generation = Some(g + 1);
        }
    }
    if meta
        .deletion_timestamp
        .is_none_or(|existing| existing > now)
    {
        meta.deletion_timestamp = Some(now);
    }
    meta.deletion_grace_period_seconds = Some(0);
}

/// The branch of `BeforeDelete` (`pkg/registry/rest/delete.go:107-152`) for an
/// object a graceful strategy is already deleting.
pub fn pending_graceful_deletion(
    meta: &mut ObjectMeta,
    deletion_timestamp: DateTime<Utc>,
    options: &mut DeleteOptions,
) -> DeleteDecision {
    const PENDING: DeleteDecision = DeleteDecision {
        graceful: false,
        graceful_pending: true,
    };
    // A negative stored value counts as 1s (`delete.go:97-99`), and is what an
    // update of the object stores.
    if meta.deletion_grace_period_seconds.is_some_and(|g| g < 0) {
        meta.deletion_grace_period_seconds = Some(1);
    }
    // The grace period may only be shortened. A stored grace period of 0 means
    // a previous delete updated the object but failed to remove it; delete now
    // to recover.
    let existing_period = match meta.deletion_grace_period_seconds {
        None | Some(0) => {
            return DeleteDecision {
                graceful: false,
                graceful_pending: false,
            }
        }
        Some(p) => p,
    };
    let Some(mut period) = options.grace_period_seconds else {
        options.grace_period_seconds = meta.deletion_grace_period_seconds;
        return PENDING;
    };
    if period >= existing_period {
        return PENDING;
    }
    // Move the deletion timestamp back by the old grace period and forward by
    // the new one.
    let mut new_deletion_timestamp =
        deletion_timestamp - Duration::seconds(existing_period) + Duration::seconds(period);
    // Prevent shortening the grace period moving the timestamp into the past.
    let now = Utc::now().trunc_subsecs(0);
    if new_deletion_timestamp < now {
        new_deletion_timestamp = now;
        if period != 0 {
            // A graceful deletion was requested but the whole grace period has
            // already expired: shorten to the minimum while still treating
            // this as graceful, so another actor makes the final delete with a
            // zero grace period.
            period = 1;
        }
    }
    meta.deletion_timestamp = Some(new_deletion_timestamp);
    meta.deletion_grace_period_seconds = Some(period);
    DeleteDecision {
        graceful: true,
        graceful_pending: false,
    }
}

/// The first graceful deletion (`pkg/registry/rest/delete.go:163-172`).
pub fn start_graceful_deletion(meta: &mut ObjectMeta, period: i64) {
    meta.deletion_timestamp = Some(Utc::now().trunc_subsecs(0) + Duration::seconds(period));
    meta.deletion_grace_period_seconds = Some(period);
    // Setting the deletion timestamp changes how the object's controllers
    // behave, so it bumps generation (if set).
    if let Some(generation) = meta.generation.filter(|g| *g > 0) {
        meta.generation = Some(generation + 1);
    }
}

/// `podStrategy.CheckGracefulDelete` (`pkg/registry/core/pod/strategy.go`).
/// Every pod is deleted gracefully; this settles the period.
pub fn pod_check_graceful_delete(
    node_name: Option<&str>,
    terminated: bool,
    termination_grace_period_seconds: Option<i64>,
    options: &mut DeleteOptions,
) -> bool {
    // user has specified a value; otherwise use the default if set, or delete
    // the pod immediately (0)
    let mut period = options
        .grace_period_seconds
        .unwrap_or_else(|| termination_grace_period_seconds.unwrap_or(0));
    // if the pod is not scheduled, delete immediately
    if node_name.unwrap_or("").is_empty() {
        period = 0;
    }
    // if the pod is already terminated, delete immediately
    if terminated {
        period = 0;
    }
    if period < 0 {
        period = 1;
    }
    // ensure the options and the pod are in sync
    options.grace_period_seconds = Some(period);
    true
}

/// Process a deletion request
pub fn process_deletion(
    resource: &mut Value,
    options: &DeleteOptions,
) -> Result<DeletionResult, DeletionError> {
    // Extract metadata
    let metadata = resource
        .get_mut("metadata")
        .and_then(|v| v.as_object_mut())
        .ok_or(DeletionError::InvalidResource(
            "Missing metadata".to_string(),
        ))?;

    // Check preconditions
    if let Some(preconditions) = &options.preconditions {
        if let Some(required_uid) = &preconditions.uid {
            let current_uid = metadata
                .get("uid")
                .and_then(|v| v.as_str())
                .ok_or(DeletionError::InvalidResource("Missing UID".to_string()))?;

            if current_uid != required_uid {
                return Ok(DeletionResult::Deferred(
                    "UID precondition failed".to_string(),
                ));
            }
        }

        if let Some(required_version) = &preconditions.resource_version {
            let current_version = metadata
                .get("resourceVersion")
                .and_then(|v| v.as_str())
                .ok_or(DeletionError::InvalidResource(
                    "Missing resourceVersion".to_string(),
                ))?;

            if current_version != required_version {
                return Ok(DeletionResult::Deferred(
                    "ResourceVersion precondition failed".to_string(),
                ));
            }
        }
    }

    // Check if resource has finalizers
    let has_finalizers = metadata
        .get("finalizers")
        .and_then(|v| v.as_array())
        .map(|arr| !arr.is_empty())
        .unwrap_or(false);

    // If already marked for deletion, check if we can delete now
    if metadata.contains_key("deletionTimestamp") {
        if has_finalizers {
            return Ok(DeletionResult::MarkedForDeletion);
        } else {
            return Ok(DeletionResult::Deleted);
        }
    }

    // Set deletion timestamp
    let deletion_timestamp = Utc::now();
    metadata.insert(
        "deletionTimestamp".to_string(),
        serde_json::to_value(deletion_timestamp)
            .map_err(|e| DeletionError::Internal(e.to_string()))?,
    );

    // Set grace period
    if let Some(grace_period) = options.grace_period_seconds {
        metadata.insert(
            "deletionGracePeriodSeconds".to_string(),
            serde_json::Value::Number(grace_period.into()),
        );
    }

    // Add finalizers based on propagation policy
    let propagation = options
        .propagation_policy
        .clone()
        .unwrap_or(DeletionPropagation::Background);

    match propagation {
        DeletionPropagation::Foreground => {
            add_finalizer(metadata, "foregroundDeletion")?;
        }
        DeletionPropagation::Orphan => {
            add_finalizer(metadata, "orphan")?;
        }
        DeletionPropagation::Background | DeletionPropagation::Unknown(_) => {
            // No additional finalizer needed
        }
    }

    // Check again after potentially adding finalizers
    let has_finalizers_now = metadata
        .get("finalizers")
        .and_then(|v| v.as_array())
        .map(|arr| !arr.is_empty())
        .unwrap_or(false);

    if has_finalizers_now {
        Ok(DeletionResult::MarkedForDeletion)
    } else {
        Ok(DeletionResult::Deleted)
    }
}

/// Add a finalizer to metadata
fn add_finalizer(
    metadata: &mut serde_json::Map<String, Value>,
    finalizer: &str,
) -> Result<(), DeletionError> {
    let finalizers = metadata
        .entry("finalizers".to_string())
        .or_insert_with(|| Value::Array(vec![]));

    if let Some(arr) = finalizers.as_array_mut() {
        let finalizer_value = Value::String(finalizer.to_string());
        if !arr.contains(&finalizer_value) {
            arr.push(finalizer_value);
        }
        Ok(())
    } else {
        Err(DeletionError::InvalidResource(
            "Finalizers is not an array".to_string(),
        ))
    }
}

/// Remove a finalizer from metadata
pub fn remove_finalizer(
    metadata: &mut serde_json::Map<String, Value>,
    finalizer: &str,
) -> Result<(), DeletionError> {
    if let Some(finalizers) = metadata.get_mut("finalizers") {
        if let Some(arr) = finalizers.as_array_mut() {
            let finalizer_value = Value::String(finalizer.to_string());
            arr.retain(|v| v != &finalizer_value);
        }
    }
    Ok(())
}

/// Check if a resource is being deleted
pub fn is_being_deleted(resource: &Value) -> bool {
    resource
        .get("metadata")
        .and_then(|m| m.get("deletionTimestamp"))
        .is_some()
}

/// Check if a resource can be deleted (no finalizers)
pub fn can_be_deleted(resource: &Value) -> bool {
    is_being_deleted(resource) && !has_finalizers(resource)
}

/// Check if a resource has finalizers
pub fn has_finalizers(resource: &Value) -> bool {
    resource
        .get("metadata")
        .and_then(|m| m.get("finalizers"))
        .and_then(|f| f.as_array())
        .map(|arr| !arr.is_empty())
        .unwrap_or(false)
}

/// Errors that can occur during deletion
#[derive(Debug, thiserror::Error)]
pub enum DeletionError {
    #[error("Invalid resource: {0}")]
    InvalidResource(String),

    #[error("Precondition failed: {0}")]
    PreconditionFailed(String),

    #[error("Internal error: {0}")]
    Internal(String),
}
