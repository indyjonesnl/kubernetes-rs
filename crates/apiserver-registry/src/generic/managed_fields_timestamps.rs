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
//! Deviation: upstream compares with `equality.Semantic`, where a `resource.Quantity`
//! equals a differently written one and nil equals an empty slice or map. Here the
//! two objects are compared as JSON values with `null` and `[]` dropped, so a
//! difference that is only the spelling of a Quantity counts as unequal and the new
//! timestamps are kept. That errs towards writing, never towards losing a change:
//! the transformer only ever reverts timestamps. Not ported: the unstructured
//! (custom resource) variant with `DeepEqualWithNilDifferentFromEmpty`, as custom
//! resources do not go through this store.

use std::sync::OnceLock;
use std::time::Instant;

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

/// Recursively drop `null` and `[]`, so a missing field equals a nil or empty one
/// (`equality.Semantic`: "empty and nil slices and maps are equal").
fn normalize(v: &mut Value) {
    match v {
        Value::Object(m) => {
            for x in m.values_mut() {
                normalize(x);
            }
            m.retain(|_, x| !x.is_null() && !matches!(x, Value::Array(a) if a.is_empty()));
        }
        Value::Array(a) => a.iter_mut().for_each(normalize),
        _ => {}
    }
}

/// The object as JSON with every managedFields time ignored.
fn comparable<T: Object>(obj: &T) -> Result<Value> {
    let mut v = serde_json::to_value(obj)
        .map_err(|e| Error::Internal(format!("failed to compare objects: {e}")))?;
    if let Some(entries) = v
        .pointer_mut("/metadata/managedFields")
        .and_then(Value::as_array_mut)
    {
        for e in entries {
            if let Some(m) = e.as_object_mut() {
                m.remove("time");
            }
        }
    }
    normalize(&mut v);
    Ok(v)
}

fn transform<T: Object>(new: &mut T, old: &T, outcome: &mut &'static str) -> Result<()> {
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

    if comparable(new)? == comparable(old)? {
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
pub fn ignore_managed_fields_timestamps<T: Object>(new: &mut T, old: &T) -> Result<()> {
    if !enabled() {
        return Ok(());
    }
    let start = Instant::now();
    let mut outcome = "unequal_objects_fast";
    let res = transform(new, old, &mut outcome);
    if res.is_err() {
        outcome = "error";
    }
    record_timestamp_comparison_latency(outcome, start.elapsed());
    res
}
