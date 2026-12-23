//! What the api-server does with a client's DELETE and PATCH, for the backends
//! that have no api-server in the path: `Store.Delete` and the
//! finalizer-emptying half of `Store.Update`
//! (`staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go`).

use kubernetes_rs_common::deletion::{
    deletion_finalizers_for_garbage_collection, mark_as_deleting, namespace_deletion_finalizers,
    pending_graceful_deletion, pod_check_graceful_delete, start_graceful_deletion, DeleteDecision,
    DeleteOptions, GarbageCollectionPolicy,
};
use kubernetes_rs_common::patch::{apply_patch_with_schema, PatchSchema, PatchType};
use kubernetes_rs_common::types::{DeletionPropagation, ObjectMeta};
use kubernetes_rs_common::{Error, Result};
use serde_json::Value;

use crate::{Preconditions, Storage};

/// Attempts of the `GuaranteedUpdate` loop before giving up on a busy object.
const MAX_ATTEMPTS: usize = 8;

/// The resource segment of `/registry/{resource}/...`.
fn resource_of(key: &str) -> &str {
    key.trim_start_matches('/').split('/').nth(1).unwrap_or("")
}

/// A custom resource is stored under `<group>_<plural>`; no built-in plural
/// holds a `_`.
fn is_custom_resource(key: &str) -> bool {
    resource_of(key).contains('_')
}

/// `DefaultGarbageCollectionPolicy` of the built-in strategies that do not
/// delete dependents: `rcStrategy`
/// (`pkg/registry/core/replicationcontroller/strategy.go:61-72`, core/v1),
/// `jobStrategy` (`pkg/registry/batch/job/strategy.go:62-74`, batch/v1) and
/// `eventStrategy` (`pkg/registry/core/event/strategy.go:47-49`). The others
/// answer `DeleteDependents` or nothing, which decide alike.
fn default_garbage_collection_policy(resource: &str) -> Option<GarbageCollectionPolicy> {
    match resource {
        "replicationcontrollers" | "jobs" => Some(GarbageCollectionPolicy::OrphanDependents),
        "events" => Some(GarbageCollectionPolicy::Unsupported),
        _ => None,
    }
}

fn object_meta(key: &str, obj: &Value) -> Result<ObjectMeta> {
    serde_json::from_value(obj.get("metadata").cloned().unwrap_or(Value::Null))
        .map_err(|e| Error::Internal(format!("decoding metadata of {key}: {e}")))
}

/// Write the fields the delete path changes back onto the stored object,
/// leaving the rest of it as it was read.
fn set_deletion_fields(obj: &mut Value, meta: &ObjectMeta) -> Result<()> {
    let encoded = serde_json::to_value(meta).map_err(Error::Serialization)?;
    let Some(target) = obj.get_mut("metadata").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    for field in [
        "deletionTimestamp",
        "deletionGracePeriodSeconds",
        "generation",
        "finalizers",
    ] {
        match encoded.get(field) {
            Some(v) if !v.is_null() => {
                target.insert(field.to_string(), v.clone());
            }
            _ => {
                target.remove(field);
            }
        }
    }
    Ok(())
}

fn str_at<'a>(obj: &'a Value, pointer: &str) -> Option<&'a str> {
    obj.pointer(pointer).and_then(Value::as_str)
}

fn has_spec_finalizers(obj: &Value) -> bool {
    obj.pointer("/spec/finalizers")
        .and_then(Value::as_array)
        .is_some_and(|f| !f.is_empty())
}

/// `BeforeDelete` (`pkg/registry/rest/delete.go:75-175`), past the
/// preconditions. Pods are the one graceful resource.
fn before_delete(
    resource: &str,
    obj: &Value,
    meta: &mut ObjectMeta,
    options: &mut DeleteOptions,
) -> DeleteDecision {
    const NOT_GRACEFUL: DeleteDecision = DeleteDecision {
        graceful: false,
        graceful_pending: false,
    };
    if resource != "pods" {
        return NOT_GRACEFUL;
    }
    if let Some(timestamp) = meta.deletion_timestamp {
        return pending_graceful_deletion(meta, timestamp, options);
    }
    let terminated = matches!(str_at(obj, "/status/phase"), Some("Failed" | "Succeeded"));
    if !pod_check_graceful_delete(
        str_at(obj, "/spec/nodeName"),
        terminated,
        obj.pointer("/spec/terminationGracePeriodSeconds")
            .and_then(Value::as_i64),
        options,
    ) {
        return NOT_GRACEFUL;
    }
    start_graceful_deletion(meta, options.grace_period_seconds.unwrap_or(0));
    DeleteDecision {
        graceful: true,
        graceful_pending: false,
    }
}

/// `Store.Delete` (store.go:1131-1220) with
/// `updateForGracefulDeletionAndFinalizers` (store.go:1031-1128), and the
/// namespace's own `REST.Delete`
/// (`pkg/registry/core/namespace/storage/storage.go:138-256`).
pub(crate) async fn delete<S: Storage + ?Sized>(
    storage: &S,
    key: &str,
    preconditions: &Preconditions,
    policy: Option<DeletionPropagation>,
) -> Result<()> {
    let resource = resource_of(key);
    for _ in 0..MAX_ATTEMPTS {
        let mut obj: Value = storage.get(key).await?;
        preconditions.check(key, &obj)?;
        let mut meta = object_meta(key, &obj)?;
        let mut options = DeleteOptions {
            propagation_policy: policy.clone(),
            grace_period_seconds: None,
            preconditions: None,
            orphan_dependents: None,
            dry_run: None,
            ignore_store_read_error_with_cluster_breaking_potential: None,
        };
        let original = obj.clone();

        // The first delete of a namespace only starts its termination, and the
        // object stays while `spec.finalizers` remain.
        if resource == "namespaces" {
            if meta.deletion_timestamp.is_none() {
                meta.deletion_timestamp = Some(chrono::Utc::now());
                let current = meta.finalizers.as_deref().unwrap_or_default();
                if let Some(new) = namespace_deletion_finalizers(current, &options) {
                    meta.finalizers = Some(new);
                }
                set_deletion_fields(&mut obj, &meta)?;
                obj["status"]["phase"] = "Terminating".into();
                match storage.update::<Value>(key, &obj).await {
                    Ok(_) => return Ok(()),
                    Err(Error::Conflict(_)) => continue,
                    Err(e) => return Err(e),
                }
            }
            if has_spec_finalizers(&obj) {
                return Ok(());
            }
        }

        let decision = before_delete(resource, &obj, &mut meta, &mut options);
        // Finalizers cannot be changed through DeleteOptions once a graceful
        // deletion is pending.
        if decision.graceful_pending {
            return Ok(());
        }
        let (update_finalizers, finalizers) = deletion_finalizers_for_garbage_collection(
            default_garbage_collection_policy(resource),
            meta.finalizers.clone().unwrap_or_default(),
            &options,
        );
        if update_finalizers {
            meta.finalizers = (!finalizers.is_empty()).then_some(finalizers);
        }
        let pending_finalizers = meta.finalizers.as_ref().is_some_and(|f| !f.is_empty());
        if !decision.graceful && !pending_finalizers {
            if update_finalizers {
                // The GC finalizers were all the object had: store that they
                // are gone before removing it.
                set_deletion_fields(&mut obj, &meta)?;
                match storage.update::<Value>(key, &obj).await {
                    Ok(updated) => {
                        return delete_updated(storage, key, preconditions, &updated).await
                    }
                    Err(Error::Conflict(_)) => continue,
                    Err(e) => return Err(e),
                }
            }
            return storage.delete_with_preconditions(key, preconditions).await;
        }

        if !decision.graceful {
            mark_as_deleting(&mut meta, chrono::Utc::now());
        }
        set_deletion_fields(&mut obj, &meta)?;
        let grace = options.grace_period_seconds.unwrap_or(0);
        let held = pending_finalizers || (decision.graceful && grace > 0);
        // etcd3 does not write an unchanged object.
        let updated = if obj == original {
            obj
        } else {
            match storage.update::<Value>(key, &obj).await {
                Ok(updated) => updated,
                Err(Error::Conflict(_)) => continue,
                Err(e) => return Err(e),
            }
        };
        if held {
            return Ok(());
        }
        // A graceful resource deleted without grace races other components
        // (kubernetes#19403).
        return match delete_updated(storage, key, preconditions, &updated).await {
            Err(Error::NotFound(_)) => Ok(()),
            other => other,
        };
    }
    Err(Error::Conflict(format!(
        "delete: exhausted {MAX_ATTEMPTS} CAS retries for {key}"
    )))
}

/// The removal that follows an update: a resourceVersion precondition now
/// refers to the revision just written (store.go:1185-1193).
async fn delete_updated<S: Storage + ?Sized>(
    storage: &S,
    key: &str,
    preconditions: &Preconditions,
    updated: &Value,
) -> Result<()> {
    let mut preconditions = preconditions.clone();
    if preconditions.resource_version.is_some() {
        preconditions.resource_version =
            str_at(updated, "/metadata/resourceVersion").map(str::to_string);
    }
    storage.delete_with_preconditions(key, &preconditions).await
}

/// `ShouldDeleteDuringUpdate` (store.go:565-586), and the namespace's
/// `ShouldDeleteNamespaceDuringUpdate` (storage.go:258-266).
fn should_delete_during_update(
    key: &str,
    new: &ObjectMeta,
    old: &ObjectMeta,
    updated: &Value,
) -> bool {
    new.finalizers.as_ref().is_none_or(Vec::is_empty)
        && old.deletion_timestamp.is_some()
        && matches!(old.deletion_grace_period_seconds, None | Some(0))
        && (resource_of(key) != "namespaces" || !has_spec_finalizers(updated))
}

/// A PATCH through `Store.Update`: a `metadata.uid` in the patch is a
/// precondition (store.go:626-632), and an update that empties the finalizers
/// of an object pending deletion removes it (store.go:773-777,
/// `deleteWithoutFinalizers` :588-613). A custom resource answers a strategic
/// merge patch with 415, as its handler does
/// (apiextensions-apiserver `pkg/apiserver/customresource_handler.go`).
pub(crate) async fn patch<S: Storage + ?Sized>(
    storage: &S,
    key: &str,
    patch: &Value,
    patch_type: PatchType,
) -> Result<Value> {
    if patch_type == PatchType::StrategicMergePatch && is_custom_resource(key) {
        return Err(Error::UnsupportedMediaType(
            "the body of the request was in an unknown format - accepted media types include: application/json-patch+json, application/merge-patch+json, application/apply-patch+yaml".to_string(),
        ));
    }
    let want_uid = str_at(patch, "/metadata/uid").map(str::to_string);
    for _ in 0..MAX_ATTEMPTS {
        let current: Value = storage.get(key).await?;
        if let Some(uid) = &want_uid {
            Preconditions::new_uid(uid.clone()).check(key, &current)?;
        }
        let schema = PatchSchema::for_object(&current);
        let patched = apply_patch_with_schema(&current, patch, patch_type.clone(), schema.as_ref())
            .map_err(|e| Error::InvalidResource(format!("invalid patch for {key}: {e}")))?;
        let old = object_meta(key, &current)?;
        let result =
            if should_delete_during_update(key, &object_meta(key, &patched)?, &old, &patched) {
                let guard = Preconditions {
                    uid: (!old.uid.is_empty()).then(|| old.uid.clone()),
                    resource_version: old.resource_version.clone(),
                };
                match storage.delete_with_preconditions(key, &guard).await {
                    Ok(()) | Err(Error::NotFound(_)) => Ok(patched),
                    Err(e) => Err(e),
                }
            } else {
                storage.update::<Value>(key, &patched).await
            };
        match result {
            Err(Error::Conflict(_)) => continue,
            other => return other,
        }
    }
    Err(Error::Conflict(format!(
        "patch: exhausted {MAX_ATTEMPTS} CAS retries for {key}"
    )))
}
