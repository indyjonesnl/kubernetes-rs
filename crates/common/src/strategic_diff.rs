//! Two-way strategic-merge diff (`strategicpatch.CreateTwoWayMergePatch`,
//! staging/src/k8s.io/apimachinery/pkg/util/strategicpatch/patch.go) with
//! `SetElementOrder: true`, shared by the kubelet's `PatchNodeStatus` and the
//! scheduler's `util.PatchPodStatus`.
//!
//! Deviation: upstream drives the diff from the Go struct's patch-meta tags;
//! there is no Rust reflection equivalent, so callers tabulate the
//! `patchStrategy:"merge"` lists of their type in a [`MergeListKey`] resolver.

use serde_json::Value;

/// Resolver for the dotted JSON path of a list: `Some(Some(key))` is a list of
/// maps keyed by `patchMergeKey`, `Some(None)` a merged list of scalars and
/// `None` a list replaced whole (patch.go:336 `handleSliceDiff` default arm).
pub type MergeListKey = fn(&str) -> Option<Option<&'static str>>;

fn sv(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// `diffMaps` (patch.go:168-234) with `SetElementOrder: true`.
pub fn diff_maps(
    original: &serde_json::Map<String, Value>,
    modified: &serde_json::Map<String, Value>,
    path: &str,
    merge_list_key: MergeListKey,
) -> Result<serde_json::Map<String, Value>, String> {
    let mut patch = serde_json::Map::new();
    for (key, mv) in modified {
        let Some(ov) = original.get(key) else {
            patch.insert(key.clone(), mv.clone());
            continue;
        };
        let child = if path.is_empty() {
            key.clone()
        } else {
            format!("{path}.{key}")
        };
        match (ov, mv) {
            (Value::Object(o), Value::Object(m)) => {
                let sub = diff_maps(o, m, &child, merge_list_key)?;
                if !sub.is_empty() {
                    patch.insert(key.clone(), Value::Object(sub));
                }
            }
            (Value::Array(o), Value::Array(m)) => match merge_list_key(&child) {
                Some(merge_key) => {
                    let (add, del, order) = diff_lists(o, m, merge_key, merge_list_key)?;
                    if !add.is_empty() {
                        patch.insert(key.clone(), Value::Array(add));
                    }
                    if !del.is_empty() {
                        patch.insert(format!("$deleteFromPrimitiveList/{key}"), Value::Array(del));
                    }
                    if !order.is_empty() {
                        patch.insert(format!("$setElementOrder/{key}"), Value::Array(order));
                    }
                }
                None => {
                    if ov != mv {
                        patch.insert(key.clone(), mv.clone());
                    }
                }
            },
            _ => {
                // Differing types or scalars: replacePatchFieldIfNotEqual.
                if ov != mv {
                    patch.insert(key.clone(), mv.clone());
                }
            }
        }
    }
    // updatePatchIfMissing (:368-379): clear keys absent from modified.
    for key in original.keys() {
        if !modified.contains_key(key) {
            patch.insert(key.clone(), Value::Null);
        }
    }
    Ok(patch)
}

type ListDiff = (Vec<Value>, Vec<Value>, Vec<Value>);

/// `diffLists` (patch.go:548-615): (patchList, deleteList, setOrderList).
fn diff_lists(
    original: &[Value],
    modified: &[Value],
    merge_key: Option<&str>,
    merge_list_key: MergeListKey,
) -> Result<ListDiff, String> {
    if original.is_empty() {
        return Ok((modified.to_vec(), vec![], vec![]));
    }
    let Some(mk) = merge_key else {
        // diffListsOfScalars (:632-690)
        let mut add: Vec<Value> = modified
            .iter()
            .filter(|v| !original.contains(v))
            .cloned()
            .collect();
        let mut del: Vec<Value> = original
            .iter()
            .filter(|v| !modified.contains(v))
            .cloned()
            .collect();
        add.dedup();
        del.dedup();
        let order = if !del.is_empty() || original != modified {
            modified.to_vec()
        } else {
            vec![]
        };
        return Ok((add, del, order));
    };
    let key_of = |v: &Value| -> Result<String, String> {
        v.get(mk)
            .map(sv)
            .ok_or_else(|| format!("map: {v} does not contain declared merge key: {mk}"))
    };
    for v in original.iter().chain(modified.iter()) {
        key_of(v)?;
    }
    // diffListsOfMaps (:700-770): walk both lists sorted by merge key.
    let mut o: Vec<&Value> = original.iter().collect();
    let mut m: Vec<&Value> = modified.iter().collect();
    o.sort_by_key(|v| key_of(v).unwrap_or_default());
    m.sort_by_key(|v| key_of(v).unwrap_or_default());
    let (mut oi, mut mi) = (0, 0);
    let mut patch: Vec<Value> = vec![];
    let mut deletions: Vec<Value> = vec![];
    while oi < o.len() || mi < m.len() {
        let ok = o.get(oi).map(|v| key_of(v).unwrap_or_default());
        let mkv = m.get(mi).map(|v| key_of(v).unwrap_or_default());
        match (ok, mkv) {
            (Some(a), Some(b)) if a == b => {
                let (Value::Object(ao), Value::Object(bo)) = (o[oi], m[mi]) else {
                    return Err("list element is not a map".into());
                };
                let mut d = diff_maps(ao, bo, "", merge_list_key)?;
                if !d.is_empty() {
                    d.insert(mk.to_string(), bo[mk].clone());
                    patch.push(Value::Object(d));
                }
                oi += 1;
                mi += 1;
            }
            (Some(a), Some(b)) if a > b => {
                patch.push(m[mi].clone());
                mi += 1;
            }
            (None, Some(_)) => {
                patch.push(m[mi].clone());
                mi += 1;
            }
            _ => {
                // CreateDeleteDirective: {mergeKey: v, "$patch": "delete"}
                let mut d = serde_json::Map::new();
                d.insert(mk.to_string(), o[oi][mk].clone());
                d.insert("$patch".into(), Value::String("delete".into()));
                deletions.push(Value::Object(d));
                oi += 1;
            }
        }
    }
    // normalizeSliceOrder: patch items follow `modified` order.
    let pos = |v: &Value| {
        let k = v.get(mk).map(sv).unwrap_or_default();
        modified
            .iter()
            .position(|x| x.get(mk).map(sv).unwrap_or_default() == k)
            .unwrap_or(usize::MAX)
    };
    patch.sort_by_key(pos);
    let order_same = original.len() == modified.len()
        && original
            .iter()
            .zip(modified)
            .all(|(a, b)| a.get(mk).map(sv) == b.get(mk).map(sv));
    patch.extend(deletions);
    let order = if !patch.is_empty() || !order_same {
        modified
            .iter()
            .map(|v| {
                let mut d = serde_json::Map::new();
                d.insert(mk.to_string(), v[mk].clone());
                Value::Object(d)
            })
            .collect()
    } else {
        vec![]
    };
    Ok((patch, vec![], order))
}
