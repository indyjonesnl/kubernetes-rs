//! `fieldmanager.IgnoreManagedFieldsTimestampsTransformer`: an update that
//! changes nothing but `managedFields[].time` is reverted to the stored
//! timestamps, so it neither bumps the resourceVersion nor emits a watch event.
//!
//! Port of `staging/src/k8s.io/apiserver/pkg/endpoints/handlers/fieldmanager/
//! equality.go:112-197`, called by `Store.Update` right after `BeforeUpdate`
//! (`registry/generic/registry/store.go:757-761`): "FieldManager can't know about
//! changes like normalized fields, defaulted fields and other mutations."
//!
//! The procedure and its three exits are upstream's, in order:
//! 1. managedFields added or removed, or empty: return (`unequal_objects_fast`),
//!    so a client that writes a field whose value did not change still ends up
//!    as its manager;
//! 2. every entry's time unchanged: nothing to revert (`unequal_objects_fast`);
//! 3. entries differ in more than their time: return (`unequal_objects_fast`);
//! 4. the whole object equal once the times are ignored: copy the old times
//!    over the new ones (`equal_objects`), else leave the new object
//!    (`unequal_objects_slow`).
//!
//! `KUBE_APISERVER_AVOID_NOOP_SSA_TIMESTAMP_UPDATES=false` turns it off
//! (`getAvoidTimestampEqualities`, equality.go:40-47).
//!
//! Typed objects are compared with [`semantic_equal_ignoring_managed_fields_time`]
//! (`equality.Semantic`, equality.go:49-69). Custom resources are upstream's
//! `*unstructured.Unstructured`: the equality registered for that type
//! ([`equal_ignoring_value_at_path`], equality.go:62-110) compares everything
//! but `metadata.managedFields` as written.

use std::sync::OnceLock;
use std::time::Instant;

use kubernetes_rs_common::equality::semantic_equal_ignoring_managed_fields_time;
use kubernetes_rs_common::types::ManagedFieldsEntry;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_middleware::timestamp_comparison::record_timestamp_comparison_latency;
use serde_json::Value;

use crate::rest::Object;

const ENV_AVOID_NOOP_TIMESTAMP_UPDATES: &str = "KUBE_APISERVER_AVOID_NOOP_SSA_TIMESTAMP_UPDATES";

/// Go's `strconv.ParseBool`.
fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

/// `getAvoidTimestampEqualities`: read once; only a value that parses as false
/// leaves the equalities empty. Any other value is logged and ignored, as upstream does.
fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| match std::env::var(ENV_AVOID_NOOP_TIMESTAMP_UPDATES) {
        Ok(v) => match parse_bool(&v) {
            Some(false) => false,
            Some(true) => true,
            None => {
                tracing::error!(
                    "failed to parse envar {ENV_AVOID_NOOP_TIMESTAMP_UPDATES}: invalid syntax {v:?}"
                );
                true
            }
        },
        Err(_) => true,
    })
}

/// `equalIgnoringValueAtPath` (equality.go:87-110). The values it compares
/// came out of JSON, so none is a typed nil and `DeepEqual` is plain equality.
pub fn equal_ignoring_value_at_path(a: &Value, b: &Value, path: &[&str]) -> bool {
    let Some((head, rest)) = path.split_first() else {
        return true; // found the value to ignore
    };
    let (Some(a), Some(b)) = (a.as_object(), b.as_object()) else {
        return true; // can't traverse into non-maps, ignore
    };
    a.len() == b.len()
        && a.iter().all(|(k, a_val)| {
            b.get(k).is_some_and(|b_val| {
                if k == head {
                    equal_ignoring_value_at_path(a_val, b_val, rest)
                } else {
                    a_val == b_val
                }
            })
        })
}

/// `eqFn(newObj, oldObj)` once the managedFields are known to be equal but for
/// their times.
fn equal_objects<T: Object>(new: &T, old: &T, unstructured: bool) -> Result<bool> {
    let to_value = |obj: &T| {
        serde_json::to_value(obj)
            .map_err(|e| Error::Internal(format!("failed to compare objects: {e}")))
    };
    let (mut new, mut old) = (to_value(new)?, to_value(old)?);
    if !unstructured {
        return Ok(semantic_equal_ignoring_managed_fields_time(new, old));
    }
    // Upstream's custom resource storage converts the stored object to the
    // request's version before the update, so the two apiVersions are equal
    // there. Ours keeps the stored one on the old object.
    for v in [&mut new, &mut old] {
        if let Some(m) = v.as_object_mut() {
            m.remove("apiVersion");
        }
    }
    Ok(equal_ignoring_value_at_path(
        &new,
        &old,
        &["metadata", "managedFields"],
    ))
}

fn transform<T: Object>(
    new: &mut T,
    old: &T,
    unstructured: bool,
    outcome: &mut &'static str,
) -> Result<()> {
    let old_fields = old.metadata().managed_fields.as_deref().unwrap_or(&[]);
    let new_fields = new.metadata().managed_fields.as_deref().unwrap_or(&[]);

    // "Return early if any managed fields entry was added/removed", and when
    // there are none the transformation makes no sense.
    if old_fields.len() != new_fields.len() || new_fields.is_empty() {
        return Ok(());
    }
    // "Only makes sense if the managed fields has at least one changed timestamp."
    if new_fields
        .iter()
        .zip(old_fields)
        .all(|(n, o)| n.time == o.time)
    {
        return Ok(());
    }
    // The managed fields are compared first, modulo time: if they differ the
    // slow whole-object comparison is skipped.
    let same_but_time = |n: &ManagedFieldsEntry, o: &ManagedFieldsEntry| {
        let (mut n, mut o) = (n.clone(), o.clone());
        n.time = None;
        o.time = None;
        n == o
    };
    if !new_fields
        .iter()
        .zip(old_fields)
        .all(|(n, o)| same_but_time(n, o))
    {
        return Ok(());
    }

    if equal_objects(new, old, unstructured)? {
        // "Simply replace possibly changed new timestamps with their old values."
        let old_times: Vec<_> = old_fields.iter().map(|e| e.time).collect();
        if let Some(fields) = new.metadata_mut().managed_fields.as_mut() {
            for (e, t) in fields.iter_mut().zip(old_times) {
                e.time = t;
            }
        }
        *outcome = "equal_objects";
    } else {
        *outcome = "unequal_objects_slow";
    }
    Ok(())
}

/// `IgnoreManagedFieldsTimestampsTransformer(ctx, newObj, oldObj)`.
/// `unstructured` is upstream's `newObj.(*unstructured.Unstructured)`.
pub fn ignore_managed_fields_timestamps<T: Object>(
    new: &mut T,
    old: &T,
    unstructured: bool,
) -> Result<()> {
    if !enabled() {
        return Ok(());
    }
    let start = Instant::now();
    let mut outcome = "unequal_objects_fast";
    let res = transform(new, old, unstructured, &mut outcome);
    if res.is_err() {
        outcome = "error";
    }
    record_timestamp_comparison_latency(outcome, start.elapsed());
    res
}
