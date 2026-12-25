//! Patch creation: apimachinery `pkg/util/strategicpatch/patch.go`
//! (`CreateTwoWayMergePatch`, `CreateThreeWayMergePatch`),
//! `pkg/util/jsonmergepatch/patch.go` (`CreateThreeWayJSONMergePatch`) and
//! `pkg/util/mergepatch/util.go` (preconditions, conflicts).
//!
//! These are what client-side `kubectl apply` sends: `original` is the last
//! applied configuration, `modified` the manifest and `current` the live
//! object.

use serde_json::{Map, Value};

use super::mergepatch::{
    err_bad_arg_type, err_bad_patch_type, err_no_merge_key, go_fmt_v, go_type_name, GO_SLICE,
};
use super::{
    apply_merge_patch, extract_retain_keys_strategy, merge_slice_with_special_elements,
    remove_directives_deep, slice_elements_are_maps, validate_patch_with_set_order_list,
    PatchError, PatchSchema,
};

const DIRECTIVE: &str = "$patch";
const RETAIN_KEYS: &str = "$retainKeys";
const DELETE_FROM_PRIMITIVE_LIST: &str = "$deleteFromPrimitiveList/";
const SET_ELEMENT_ORDER: &str = "$setElementOrder/";

type Object = Map<String, Value>;

/// Why no patch could be created.
#[derive(Debug, thiserror::Error)]
pub enum CreatePatchError {
    /// `mergepatch.ErrBadJSONDoc`.
    #[error("invalid JSON document")]
    BadJsonDocument,
    /// `mergepatch.ErrConflict`.
    #[error("patch:\n{patch}\nconflicts with changes made from original to current:\n{current}\n")]
    Conflict { patch: String, current: String },
    /// `mergepatch.ErrPreconditionFailed`.
    #[error("precondition failed for: {0}")]
    PreconditionFailed(String),
    #[error("{0}")]
    Other(String),
}

impl From<PatchError> for CreatePatchError {
    fn from(err: PatchError) -> Self {
        match err {
            PatchError::Uninterpreted(msg) => CreatePatchError::Other(msg),
            other => CreatePatchError::Other(other.to_string()),
        }
    }
}

fn other(msg: impl Into<String>) -> CreatePatchError {
    CreatePatchError::Other(msg.into())
}

type Result<T> = std::result::Result<T, CreatePatchError>;

/// `mergepatch.PreconditionFunc`: false rejects the patch.
pub type PreconditionFunc = Box<dyn Fn(&Object) -> bool + Send + Sync>;

/// Fails when the patch changes `key`.
pub fn require_key_unchanged(key: &str) -> PreconditionFunc {
    let key = key.to_string();
    Box::new(move |patch| !patch.contains_key(&key))
}

/// Fails when the patch changes `metadata.<key>`.
pub fn require_metadata_key_unchanged(key: &str) -> PreconditionFunc {
    let key = key.to_string();
    Box::new(move |patch| {
        patch
            .get("metadata")
            .and_then(Value::as_object)
            .is_none_or(|m| !m.contains_key(&key))
    })
}

fn decode(doc: &[u8]) -> Result<Object> {
    if doc.is_empty() {
        return Ok(Object::new());
    }
    match serde_json::from_slice(doc) {
        Ok(Value::Object(m)) => Ok(m),
        Ok(Value::Null) => Ok(Object::new()),
        _ => Err(CreatePatchError::BadJsonDocument),
    }
}

#[derive(Clone, Copy, Default)]
struct DiffOptions {
    set_element_order: bool,
    ignore_changes_and_additions: bool,
    ignore_deletions: bool,
    build_retain_keys: bool,
}

/// `CreateTwoWayMergePatch`.
pub fn create_two_way_merge_patch(
    original: &[u8],
    modified: &[u8],
    schema: &PatchSchema,
    preconditions: &[PreconditionFunc],
) -> Result<Value> {
    let options = DiffOptions {
        set_element_order: true,
        ..Default::default()
    };
    let patch = diff_maps(&mut decode(original)?, &decode(modified)?, schema, options)?;
    check_preconditions(patch, preconditions).map(Value::Object)
}

/// The precondition loop of the strategic patch creators: the first failure
/// is `mergepatch.NewErrPreconditionFailed` of the patch.
fn check_preconditions(patch: Object, preconditions: &[PreconditionFunc]) -> Result<Object> {
    if preconditions.iter().all(|f| f(&patch)) {
        return Ok(patch);
    }
    Err(CreatePatchError::PreconditionFailed(go_fmt_v(
        &Value::Object(patch),
    )))
}

/// `CreateThreeWayMergePatch`: the additions and changes from `current` to
/// `modified`, plus the deletions from `original` to `modified`. Without
/// `overwrite`, a key changed differently in `current` is a conflict.
pub fn create_three_way_merge_patch(
    original: &[u8],
    modified: &[u8],
    current: &[u8],
    schema: &PatchSchema,
    overwrite: bool,
    preconditions: &[PreconditionFunc],
) -> Result<Value> {
    let mut original = decode(original)?;
    let modified = decode(modified)?;
    let mut current = decode(current)?;

    let delta = diff_maps(
        &mut current,
        &modified,
        schema,
        DiffOptions {
            set_element_order: true,
            ignore_deletions: true,
            ..Default::default()
        },
    )?;
    let deletions = diff_maps(
        &mut original,
        &modified,
        schema,
        DiffOptions {
            set_element_order: true,
            ignore_changes_and_additions: true,
            ..Default::default()
        },
    )?;
    let patch = merge_map(deletions, delta, schema)?;

    let patch = check_preconditions(patch, preconditions)?;

    if !overwrite {
        let changed = diff_maps(&mut original, &current, schema, DiffOptions::default())?;
        if maps_have_conflicts(&patch, &changed, Some(schema))? {
            return Err(conflict(patch, changed));
        }
    }

    Ok(Value::Object(patch))
}

fn conflict(patch: Object, current: Object) -> CreatePatchError {
    // `mergepatch.ToYAMLOrError`.
    let yaml = |m| serde_yaml::to_string(&m).unwrap_or_else(|e| e.to_string());
    CreatePatchError::Conflict {
        patch: yaml(patch),
        current: yaml(current),
    }
}

/// `diffMaps`. `original` is mutable because upstream sorts its merging
/// scalar lists in place (`diffListsOfScalars`), which its later comparison
/// with `modified` observes.
fn diff_maps(
    original: &mut Object,
    modified: &Object,
    schema: &PatchSchema,
    options: DiffOptions,
) -> Result<Object> {
    let mut patch = Object::new();
    let mut retain_keys = Vec::new();

    for (key, new) in modified {
        if options.build_retain_keys && !new.is_null() {
            retain_keys.push(Value::String(key.clone()));
        }
        let Some(old) = original.get_mut(key) else {
            if !options.ignore_changes_and_additions {
                patch.insert(key.clone(), new.clone());
            }
            continue;
        };
        if key == DIRECTIVE {
            if !old.is_string() || !new.is_string() {
                return Err(other(format!("invalid value for special key: {DIRECTIVE}")));
            }
            if old != new {
                patch.insert(key.clone(), new.clone());
            }
            continue;
        }
        if go_type_name(old) != go_type_name(new) {
            if !options.ignore_changes_and_additions {
                patch.insert(key.clone(), new.clone());
            }
            continue;
        }
        match (old, new) {
            (Value::Object(o), Value::Object(m)) => {
                let (sub, meta) = match schema.lookup_struct(key) {
                    Ok(found) => found,
                    // Identical values need no patch metadata.
                    Err(_) if o == m => continue,
                    Err(e) => return Err(other(e)),
                };
                let (retain, strategy) = extract_retain_keys_strategy(&meta.strategies)?;
                if strategy == "replace" {
                    if !options.ignore_changes_and_additions {
                        patch.insert(key.clone(), new.clone());
                    }
                    continue;
                }
                let options = DiffOptions {
                    build_retain_keys: retain,
                    ..options
                };
                let diff = diff_maps(o, m, &sub, options)?;
                if !diff.is_empty() {
                    patch.insert(key.clone(), Value::Object(diff));
                }
            }
            (Value::Array(o), Value::Array(m)) => {
                let (sub, meta) = match schema.lookup_slice(key) {
                    Ok(found) => found,
                    Err(_) if o == m => continue,
                    Err(e) => return Err(other(e)),
                };
                let (retain, strategy) = extract_retain_keys_strategy(&meta.strategies)?;
                if strategy != "merge" {
                    if !options.ignore_changes_and_additions && o != m {
                        patch.insert(key.clone(), new.clone());
                    }
                    continue;
                }
                let options = DiffOptions {
                    build_retain_keys: retain,
                    ..options
                };
                let diff = diff_lists(o, m, &sub, &meta.merge_key, options)?;
                if !diff.patch.is_empty() {
                    patch.insert(key.clone(), Value::Array(diff.patch));
                }
                if !diff.delete.is_empty() {
                    patch.insert(
                        format!("{DELETE_FROM_PRIMITIVE_LIST}{key}"),
                        Value::Array(diff.delete),
                    );
                }
                if !diff.order.is_empty() {
                    patch.insert(
                        format!("{SET_ELEMENT_ORDER}{key}"),
                        Value::Array(diff.order),
                    );
                }
            }
            (old, new) => {
                if !options.ignore_changes_and_additions && old != new {
                    patch.insert(key.clone(), new.clone());
                }
            }
        }
    }

    // `updatePatchIfMissing`.
    if !options.ignore_deletions {
        for key in original.keys() {
            if !modified.contains_key(key) {
                patch.insert(key.clone(), Value::Null);
            }
        }
    }

    // `hasAdditionalNewField`.
    let cleared = || {
        original
            .iter()
            .any(|(k, v)| !v.is_null() && !modified.contains_key(k))
    };
    if !retain_keys.is_empty() && (!patch.is_empty() || cleared()) {
        sort_scalars(&mut retain_keys);
        patch.insert(RETAIN_KEYS.to_string(), Value::Array(retain_keys));
    }
    Ok(patch)
}

#[derive(Default)]
struct ListDiff {
    patch: Vec<Value>,
    delete: Vec<Value>,
    order: Vec<Value>,
}

/// `diffLists`, for a list with the `merge` strategy.
fn diff_lists(
    original: &mut [Value],
    modified: &[Value],
    schema: &PatchSchema,
    merge_key: &str,
    options: DiffOptions,
) -> Result<ListDiff> {
    let mut diff = ListDiff::default();
    if original.is_empty() {
        if !options.ignore_changes_and_additions {
            diff.patch = modified.to_vec();
        }
        return Ok(diff);
    }

    if slice_elements_are_maps(&[original, modified])? {
        let (patch, delete) = diff_lists_of_maps(original, modified, schema, merge_key, options)?;
        diff.patch = normalize_slice_order(patch, modified, Some(merge_key))?;
        let order_same = is_order_same(original, modified, merge_key)?;
        // Deletions go to the end of the patch list.
        diff.patch.extend(delete);
        if options.set_element_order
            && ((!options.ignore_changes_and_additions && (!diff.patch.is_empty() || !order_same))
                || (!options.ignore_deletions && !diff.patch.is_empty()))
        {
            diff.order = modified
                .iter()
                .map(|v| {
                    let mut item = Object::new();
                    item.insert(merge_key.to_string(), v[merge_key].clone());
                    Value::Object(item)
                })
                .collect();
        }
    } else {
        let (add, delete) = diff_lists_of_scalars(original, modified, options);
        diff.patch = normalize_slice_order(add, modified, None)?;
        diff.delete = delete;
        if options.set_element_order
            && ((!options.ignore_deletions && !diff.delete.is_empty())
                || (!options.ignore_changes_and_additions && *original != *modified))
        {
            diff.order = modified.to_vec();
        }
    }
    Ok(diff)
}

fn is_order_same(original: &[Value], modified: &[Value], merge_key: &str) -> Result<bool> {
    if original.len() != modified.len() {
        return Ok(false);
    }
    for (o, m) in original.iter().zip(modified) {
        if merge_key_value(o, merge_key)? != merge_key_value(m, merge_key)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn merge_key_value<'a>(item: &'a Value, merge_key: &str) -> Result<&'a Value> {
    let Some(map) = item.as_object() else {
        return Err(other(err_bad_arg_type("map[string]interface {}", item)));
    };
    map.get(merge_key)
        .ok_or_else(|| other(err_no_merge_key(item, merge_key)))
}

/// `sortScalars`: by the `%v` rendering.
fn sort_scalars(list: &mut [Value]) {
    list.sort_by_cached_key(go_fmt_v);
}

fn deduplicate(list: Vec<Value>) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::with_capacity(list.len());
    for v in list {
        if !out.contains(&v) {
            out.push(v);
        }
    }
    out
}

/// `diffListsOfScalars`: (additions, deletions).
fn diff_lists_of_scalars(
    original: &mut [Value],
    modified: &[Value],
    options: DiffOptions,
) -> (Vec<Value>, Vec<Value>) {
    sort_scalars(original);
    let mut sorted = modified.to_vec();
    sort_scalars(&mut sorted);
    let (mut add, mut delete) = (Vec::new(), Vec::new());
    let (mut o, mut m) = (0, 0);
    while o < original.len() || m < sorted.len() {
        let ordering = match (original.get(o), sorted.get(m)) {
            (Some(a), Some(b)) => go_fmt_v(a).cmp(&go_fmt_v(b)),
            (Some(_), None) => std::cmp::Ordering::Less,
            _ => std::cmp::Ordering::Greater,
        };
        match ordering {
            std::cmp::Ordering::Equal => {
                o += 1;
                m += 1;
            }
            std::cmp::Ordering::Less => {
                if !options.ignore_deletions {
                    delete.push(original[o].clone());
                }
                o += 1;
            }
            std::cmp::Ordering::Greater => {
                if !options.ignore_changes_and_additions {
                    add.push(sorted[m].clone());
                }
                m += 1;
            }
        }
    }
    (add, deduplicate(delete))
}

/// `diffListsOfMaps`: (additions and changes, delete directives).
fn diff_lists_of_maps(
    original: &[Value],
    modified: &[Value],
    schema: &PatchSchema,
    merge_key: &str,
    options: DiffOptions,
) -> Result<(Vec<Value>, Vec<Value>)> {
    let sorted = |list: &[Value]| {
        let mut list = list.to_vec();
        list.sort_by_cached_key(|v| go_fmt_v(v.get(merge_key).unwrap_or(&Value::Null)));
        list
    };
    let mut original = sorted(original);
    let modified = sorted(modified);
    let (mut patch, mut delete) = (Vec::new(), Vec::new());
    let (mut o, mut m) = (0, 0);
    while o < original.len() || m < modified.len() {
        let old = match original.get(o) {
            Some(v) => Some(go_fmt_v(merge_key_value(v, merge_key)?)),
            None => None,
        };
        let new = match modified.get(m) {
            Some(v) => Some(go_fmt_v(merge_key_value(v, merge_key)?)),
            None => None,
        };
        let ordering = match (&old, &new) {
            (Some(a), Some(b)) => a.cmp(b),
            (Some(_), None) => std::cmp::Ordering::Less,
            _ => std::cmp::Ordering::Greater,
        };
        match ordering {
            std::cmp::Ordering::Equal => {
                let (Value::Object(a), Value::Object(b)) = (&mut original[o], &modified[m]) else {
                    return Err(other("list element is not a map"));
                };
                let mut diff = diff_maps(a, b, schema, options)?;
                if !diff.is_empty() {
                    diff.insert(merge_key.to_string(), modified[m][merge_key].clone());
                    patch.push(Value::Object(diff));
                }
                o += 1;
                m += 1;
            }
            std::cmp::Ordering::Greater => {
                if !options.ignore_changes_and_additions {
                    patch.push(modified[m].clone());
                }
                m += 1;
            }
            std::cmp::Ordering::Less => {
                if !options.ignore_deletions {
                    let mut item = Object::new();
                    item.insert(merge_key.to_string(), original[o][merge_key].clone());
                    item.insert(DIRECTIVE.to_string(), Value::String("delete".into()));
                    delete.push(Value::Object(item));
                }
                o += 1;
            }
        }
    }
    Ok((patch, delete))
}

/// `index`: the position of an item, by merge key value for a list of maps.
fn index_of(list: &[Value], item: &Value, merge_key: Option<&str>) -> Option<usize> {
    let value = |v: &Value| match merge_key {
        Some(key) => v.get(key).cloned(),
        None => Some(v.clone()),
    };
    let wanted = value(item);
    list.iter().position(|v| value(v) == wanted)
}

/// `normalizeSliceOrder`: sort by `order`, delete directives last.
fn normalize_slice_order(
    list: Vec<Value>,
    order: &[Value],
    merge_key: Option<&str>,
) -> Result<Vec<Value>> {
    let (mut list, delete) = match merge_key {
        Some(key) => {
            for item in list.iter().chain(order) {
                merge_key_value(item, key)?;
            }
            list.into_iter()
                .partition(|v| v.get(DIRECTIVE).and_then(Value::as_str) != Some("delete"))
        }
        None => (list, Vec::new()),
    };
    // Items missing from `order` keep their place relative to each other.
    list.sort_by_key(|v| index_of(order, v, merge_key).unwrap_or(usize::MAX));
    list.extend(delete);
    Ok(list)
}

/// `normalizeElementOrder` over `partition*ByPresentInList` and
/// `mergeSortedSlice`.
fn normalize_element_order(
    merged: Vec<Value>,
    patch_order: &[Value],
    server_order: &[Value],
    merge_key: Option<&str>,
) -> Result<Vec<Value>> {
    if let Some(key) = merge_key {
        for item in &merged {
            merge_key_value(item, key)?;
        }
    }
    let (patch, server): (Vec<Value>, Vec<Value>) = merged
        .into_iter()
        .partition(|v| index_of(patch_order, v, merge_key).is_some());
    let patch = normalize_slice_order(patch, patch_order, merge_key)?;
    let server = normalize_slice_order(server, server_order, merge_key)?;
    let mut out = Vec::with_capacity(patch.len() + server.len());
    let (mut i, mut j) = (0, 0);
    while i < server.len() || j < patch.len() {
        let take_server = j >= patch.len()
            || (i < server.len()
                && matches!(
                    (
                        index_of(server_order, &server[i], merge_key),
                        index_of(server_order, &patch[j], merge_key),
                    ),
                    (Some(l), Some(r)) if l < r
                ));
        if take_server {
            out.push(server[i].clone());
            i += 1;
        } else {
            out.push(patch[j].clone());
            j += 1;
        }
    }
    Ok(out)
}

/// `mergeMap` with `MergeParallelList: false`: `original` is itself a patch,
/// so directives are carried over instead of applied.
fn merge_map(mut original: Object, mut patch: Object, schema: &PatchSchema) -> Result<Object> {
    if let Some(directive) = patch.get(DIRECTIVE) {
        return match directive.as_str() {
            Some("replace") => {
                patch.remove(DIRECTIVE);
                Ok(patch)
            }
            Some("delete") => Ok(Object::new()),
            _ => {
                let directive = directive.clone();
                Err(other(err_bad_patch_type(&directive, &Value::Object(patch))))
            }
        };
    }

    // `applyRetainKeysDirective`.
    if let Some(retain) = patch.remove(RETAIN_KEYS) {
        match original.get(RETAIN_KEYS) {
            Some(existing) if *existing != retain => {
                return Err(other(format!(
                    "{} and {} are not deep equal: this may happen when calculating the 3-way diff patch",
                    go_fmt_v(existing),
                    go_fmt_v(&retain)
                )));
            }
            Some(_) => {}
            None => {
                original.insert(RETAIN_KEYS.to_string(), retain);
            }
        }
    }

    merge_patch_into_original(&mut original, &mut patch, schema)?;

    for (key, value) in patch {
        // `preprocessDeletionListForMerging`.
        if key.starts_with(DELETE_FROM_PRIMITIVE_LIST) {
            original.insert(key, value);
            continue;
        }
        if value.is_null() {
            original.remove(&key);
        }
        let merged = match (original.remove(&key), value) {
            (Some(Value::Object(o)), Value::Object(p)) => {
                let (sub, meta) = schema.lookup_struct(&key).map_err(other)?;
                let (_, strategy) = extract_retain_keys_strategy(&meta.strategies)?;
                Some(Value::Object(if strategy == "replace" {
                    p
                } else {
                    merge_map(o, p, &sub)?
                }))
            }
            (Some(Value::Array(o)), Value::Array(p)) => {
                let (sub, meta) = schema.lookup_slice(&key).map_err(other)?;
                let (_, strategy) = extract_retain_keys_strategy(&meta.strategies)?;
                Some(Value::Array(if strategy == "merge" {
                    merge_slice(o, p, &sub, &meta.merge_key)?
                } else {
                    p
                }))
            }
            (_, value) => remove_directives_deep(&value),
        };
        if let Some(merged) = merged {
            original.insert(key, merged);
        }
    }
    Ok(original)
}

/// `mergePatchIntoOriginal` with `MergeParallelList: false`.
fn merge_patch_into_original(
    original: &mut Object,
    patch: &mut Object,
    schema: &PatchSchema,
) -> Result<()> {
    let directives: Vec<String> = patch
        .keys()
        .filter(|k| k.starts_with(SET_ELEMENT_ORDER))
        .cloned()
        .collect();
    for directive in directives {
        let Some(order) = patch.remove(&directive) else {
            continue;
        };
        match original.get(&directive) {
            Some(existing) if *existing != order => {
                return Err(other("invalid patch format of setElementOrder list"));
            }
            Some(_) => {}
            None => {
                original.insert(directive.clone(), order.clone());
            }
        }
        let field = &directive[SET_ELEMENT_ORDER.len()..];
        let list = |v: Option<&Value>| match v {
            Some(Value::Array(a)) => Ok(Some(a.clone())),
            None => Ok(None),
            Some(v) => Err(other(err_bad_arg_type(GO_SLICE, v))),
        };
        let order = list(Some(&order))?.unwrap_or_default();
        let old = list(original.get(field))?;
        let new = list(patch.get(field))?;
        let (sub, meta) = schema.lookup_slice(field).map_err(other)?;
        let (_, strategy) = extract_retain_keys_strategy(&meta.strategies)?;
        let merge_key = (!meta.merge_key.is_empty()).then_some(meta.merge_key.as_str());
        let id = |v: &Value| match merge_key {
            Some(key) => v.get(key).map(Value::to_string),
            None => Some(v.to_string()),
        };
        validate_patch_with_set_order_list(new.as_deref().unwrap_or(&[]), &order, &id, merge_key)?;
        let merged = match (&old, &new) {
            (None, None) => continue,
            (Some(o), None) => o.clone(),
            (None, Some(n)) => match remove_directives_deep(&Value::Array(n.clone())) {
                Some(Value::Array(a)) => a,
                _ => continue,
            },
            (Some(o), Some(n)) if strategy == "merge" => {
                merge_slice(o.clone(), n.clone(), &sub, &meta.merge_key)?
            }
            (Some(_), Some(n)) => n.clone(),
        };
        let old = old.unwrap_or_default();
        slice_elements_are_maps(&[&old, new.as_deref().unwrap_or(&[])])?;
        let ordered = normalize_element_order(merged, &order, &old, merge_key)?;
        original.insert(field.to_string(), Value::Array(ordered));
        patch.remove(field);
    }
    Ok(())
}

/// `mergeSlice` with `MergeParallelList: false`.
fn merge_slice(
    original: Vec<Value>,
    patch: Vec<Value>,
    schema: &PatchSchema,
    merge_key: &str,
) -> Result<Vec<Value>> {
    if original.is_empty() && patch.is_empty() {
        return Ok(original);
    }
    if !slice_elements_are_maps(&[&original, &patch])? {
        let merged = deduplicate(original.iter().chain(&patch).cloned().collect());
        return normalize_element_order(merged, &patch, &original, None);
    }
    if merge_key.is_empty() {
        return Err(other(format!(
            "cannot merge lists without merge key for {}",
            schema.name()
        )));
    }
    let (original, patch) = merge_slice_with_special_elements(&original, &patch, merge_key)?;
    let mut merged = original.clone();
    for item in &patch {
        let value = merge_key_value(item, merge_key)?;
        match merged.iter().position(|v| v.get(merge_key) == Some(value)) {
            Some(i) => {
                let (Value::Object(o), Value::Object(p)) = (merged[i].take(), item.clone()) else {
                    return Err(other("list element is not a map"));
                };
                merged[i] = Value::Object(merge_map(o, p, schema)?);
            }
            None => merged.push(item.clone()),
        }
    }
    normalize_element_order(merged, &patch, &original, Some(merge_key))
}

/// `mergingMapFieldsHaveConflicts`. `schema` is only absent for scalars.
fn values_have_conflicts(
    left: &Value,
    right: &Value,
    schema: Option<&PatchSchema>,
    strategy: &str,
    merge_key: &str,
) -> Result<bool> {
    match (left, right) {
        (Value::Object(l), Value::Object(r)) => {
            // A directive operates on the whole map.
            if l.get(DIRECTIVE) != r.get(DIRECTIVE) {
                return Ok(true);
            }
            if strategy == "replace" {
                return Ok(false);
            }
            maps_have_conflicts(l, r, schema)
        }
        (Value::Array(l), Value::Array(r)) => {
            slices_have_conflicts(l, r, schema, strategy, merge_key)
        }
        (Value::Object(_) | Value::Array(_), _) => Ok(true),
        _ => Ok(left != right),
    }
}

/// `mapsHaveConflicts`.
fn maps_have_conflicts(
    left: &Object,
    right: &Object,
    schema: Option<&PatchSchema>,
) -> Result<bool> {
    for (key, l) in left {
        if key == DIRECTIVE || key == RETAIN_KEYS {
            continue;
        }
        let Some(r) = right.get(key) else {
            continue;
        };
        let found = match (l, schema) {
            (Value::Array(_), Some(s)) => Some(s.lookup_slice(key).map_err(other)?),
            (Value::Object(_), Some(s)) => Some(s.lookup_struct(key).map_err(other)?),
            _ => None,
        };
        let conflicts = match &found {
            Some((sub, meta)) => {
                let (_, strategy) = extract_retain_keys_strategy(&meta.strategies)?;
                values_have_conflicts(l, r, Some(sub), &strategy, &meta.merge_key)?
            }
            None => values_have_conflicts(l, r, None, "", "")?,
        };
        if conflicts {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `slicesHaveConflicts`.
fn slices_have_conflicts(
    left: &[Value],
    right: &[Value],
    schema: Option<&PatchSchema>,
    strategy: &str,
    merge_key: &str,
) -> Result<bool> {
    let maps = slice_elements_are_maps(&[left, right])?;
    if strategy == "merge" {
        // Merging lists of scalars cannot conflict.
        if !maps {
            return Ok(false);
        }
        let keyed = |list: &[Value]| -> Result<Object> {
            list.iter()
                .map(|v| Ok((go_fmt_v(merge_key_value(v, merge_key)?), v.clone())))
                .collect()
        };
        let (left, right) = (keyed(left)?, keyed(right)?);
        for (key, l) in &left {
            if let Some(r) = right.get(key) {
                if values_have_conflicts(l, r, schema, "", "")? {
                    return Ok(true);
                }
            }
        }
        return Ok(false);
    }
    if left.len() != right.len() {
        return Ok(true);
    }
    let (mut left, mut right) = (left.to_vec(), right.to_vec());
    if !maps {
        left = deduplicate(left);
        right = deduplicate(right);
        sort_scalars(&mut left);
        sort_scalars(&mut right);
    }
    for (l, r) in left.iter().zip(&right) {
        if values_have_conflicts(l, r, schema, "", "")? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `jsonpatch.CreateMergePatch` of two objects
/// (`evanphx/json-patch.v4` `merge.go` `getDiff`).
pub fn create_merge_patch(original: &Object, modified: &Object) -> Object {
    let mut patch = Object::new();
    for (key, new) in modified {
        let value = match (original.get(key), new) {
            (Some(Value::Object(o)), Value::Object(n)) => {
                let diff = create_merge_patch(o, n);
                if diff.is_empty() {
                    continue;
                }
                Value::Object(diff)
            }
            (Some(old), new) if json_equal(old, new) => continue,
            (_, new) => new.clone(),
        };
        patch.insert(key.clone(), value);
    }
    for key in original.keys() {
        if !modified.contains_key(key) {
            patch.insert(key.clone(), Value::Null);
        }
    }
    patch
}

/// Equality as `encoding/json` sees it, where every number is a float.
fn json_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| json_equal(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|w| json_equal(v, w)))
        }
        _ => a == b,
    }
}

/// `keepOrDeleteNullInObj`: only the nulls, or everything else.
fn keep_or_delete_null(patch: &Object, keep_null: bool) -> Object {
    let mut out = Object::new();
    for (key, value) in patch {
        match value {
            Value::Null => {
                if keep_null {
                    out.insert(key.clone(), Value::Null);
                }
            }
            // An explicitly set empty map is a value, not an empty patch.
            Value::Object(m) if m.is_empty() => {
                if !keep_null {
                    out.insert(key.clone(), value.clone());
                }
            }
            Value::Object(m) => {
                let sub = keep_or_delete_null(m, keep_null);
                if !sub.is_empty() {
                    out.insert(key.clone(), Value::Object(sub));
                }
            }
            _ => {
                if !keep_null {
                    out.insert(key.clone(), value.clone());
                }
            }
        }
    }
    out
}

/// `mergepatch.HasConflicts`.
fn has_conflicts(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Object(l), Value::Object(r)) => l
            .iter()
            .any(|(k, v)| r.get(k).is_some_and(|w| has_conflicts(v, w))),
        (Value::Array(l), Value::Array(r)) => {
            l.len() != r.len() || l.iter().zip(r).any(|(a, b)| has_conflicts(a, b))
        }
        _ => left != right,
    }
}

/// `CreateThreeWayJSONMergePatch`, for kinds without patch metadata.
pub fn create_three_way_json_merge_patch(
    original: &[u8],
    modified: &[u8],
    current: &[u8],
    preconditions: &[PreconditionFunc],
) -> Result<Value> {
    let original = decode(original)?;
    let modified = decode(modified)?;
    let current = decode(current)?;

    let additions = keep_or_delete_null(&create_merge_patch(&current, &modified), false);
    let deletions = keep_or_delete_null(&create_merge_patch(&original, &modified), true);
    if maps_conflict_as_json(&additions, &deletions) {
        return Err(conflict(additions, deletions));
    }
    let patch = apply_merge_patch(&Value::Object(deletions), &Value::Object(additions))?;
    if let Some(object) = patch.as_object() {
        if !preconditions.iter().all(|f| f(object)) {
            // A plain error here, not `ErrPreconditionFailed`: upstream's
            // `meetPreconditions` returns an `fmt.Errorf` with its `false`
            // (`jsonmergepatch/patch.go:152-160`) and the caller returns that
            // error first (`:79-82`), so `NewErrPreconditionFailed` at `:84`
            // is never reached and `IsPreconditionFailed` is false.
            return Err(other(format!(
                "precondition failed for: {}",
                go_fmt_v(&patch)
            )));
        }
    }
    Ok(patch)
}

fn maps_conflict_as_json(left: &Object, right: &Object) -> bool {
    left.iter()
        .any(|(k, v)| right.get(k).is_some_and(|w| has_conflicts(v, w)))
}
