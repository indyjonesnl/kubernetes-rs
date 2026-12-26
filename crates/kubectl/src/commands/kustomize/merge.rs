//! kyaml's strategic merge (`merge2.Merge`), which is not the apiserver's:
//! vendor/sigs.k8s.io/kustomize/kyaml/yaml/merge2/{merge2,smpdirective}.go and
//! kyaml/yaml/walk/{walk,map,associative_sequence}.go, with
//! `ListIncreaseDirection: prepend` as `patchstrategicmerge.Filter` sets it.

use super::transformers::str_of;
use anyhow::{bail, Result};
use kubernetes_rs_common::patch::PatchSchema;
use serde_yaml::{Mapping, Value};

const DIRECTIVE: &str = "$patch";

/// One `openapi.ResourceSchema`: the type and the patch extensions of a field.
#[derive(Clone)]
struct Schema {
    ty: PatchSchema,
    merge: bool,
    merge_key: String,
}

impl Schema {
    /// `openapi.SchemaForResourceType` of the object's `apiVersion` and `kind`.
    fn of_resource(node: &Value) -> Option<Schema> {
        let api_version = str_of(node, "apiVersion");
        let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
        Some(Schema {
            ty: PatchSchema::for_kind(group, version, str_of(node, "kind"))?,
            merge: false,
            merge_key: String::new(),
        })
    }

    /// `ResourceSchema.Field`.
    fn field(&self, name: &str) -> Option<Schema> {
        let (ty, merge, merge_key) = self.ty.property(name)?;
        Some(Schema {
            ty,
            merge,
            merge_key,
        })
    }

    /// `ResourceSchema.Elements`.
    fn elements(&self) -> Option<Schema> {
        Some(Schema {
            ty: self.ty.elements()?,
            merge: false,
            merge_key: String::new(),
        })
    }

    /// `PatchStrategyAndKeyList`: `x-kubernetes-list-map-keys` wins over the
    /// merge key. These are all the merged lists of the API that have more
    /// than one list map key (api/openapi-spec/swagger.json: the `ports` of a
    /// container and of a Service, `topologySpreadConstraints`).
    fn merge_keys(&self) -> Vec<&str> {
        match self.merge_key.as_str() {
            "" => Vec::new(),
            "containerPort" => vec!["containerPort", "protocol"],
            "port" => vec!["port", "protocol"],
            "topologyKey" => vec!["topologyKey", "whenUnsatisfiable"],
            key => vec![key],
        }
    }
}

#[derive(PartialEq)]
enum Directive {
    Merge,
    Replace,
    Delete,
}

impl Directive {
    fn parse(value: &Value) -> Result<Directive> {
        Ok(match value.as_str() {
            Some("merge") => Directive::Merge,
            Some("replace") => Directive::Replace,
            Some("delete") => Directive::Delete,
            _ => bail!(
                "unknown patch strategy '{}'",
                value.as_str().unwrap_or_default()
            ),
        })
    }
}

/// `determineSmpDirective`: read the directive of `patch`, and remove it.
fn take_directive(patch: &mut Value) -> Result<Directive> {
    match patch {
        Value::Mapping(map) => match map.remove(DIRECTIVE) {
            Some(value) => Directive::parse(&value),
            None => Ok(Directive::Merge),
        },
        Value::Sequence(seq) => {
            // An element with more than `$patch` in it is not for the list.
            let found = seq.iter().find_map(|e| {
                let map = e.as_mapping()?;
                Some((map.len(), map.get(DIRECTIVE)?.clone()))
            });
            match found {
                Some((1, value)) => {
                    let directive = Directive::parse(&value)?;
                    seq.retain(|e| e.get(DIRECTIVE) != Some(&value));
                    Ok(directive)
                }
                _ => Ok(Directive::Merge),
            }
        }
        _ => Ok(Directive::Merge),
    }
}

fn kind_of(node: &Value) -> &'static str {
    match node {
        Value::Mapping(_) => "MappingNode",
        Value::Sequence(_) => "SequenceNode",
        _ => "ScalarNode",
    }
}

/// `merge2.Merge` of the patch `src` into `dest`.
pub(super) fn merge(dest: &Value, src: &Value) -> Result<Option<Value>> {
    walk(Some(dest), Some(src), None)
}

/// `Walker.Walk`: `None` for a source is a missing node and for the result a
/// cleared one; `Value::Null` is an explicit null.
fn walk(
    dest: Option<&Value>,
    src: Option<&Value>,
    schema: Option<Schema>,
) -> Result<Option<Value>> {
    let present = [dest, src].into_iter().flatten().filter(|n| !n.is_null());
    let schema = schema.or_else(|| present.clone().find_map(Schema::of_resource));
    let kind = present.clone().next().map(kind_of);
    if let Some(kind) = kind {
        if let Some(other) = present.clone().map(kind_of).find(|k| *k != kind) {
            bail!("wrong node kind: expected {kind} but got {other}");
        }
    }
    match kind {
        Some("ScalarNode") => Ok(match src {
            Some(Value::Null) => None,
            Some(value) => Some(value.clone()),
            None => dest.cloned(),
        }),
        Some("SequenceNode") => walk_list(dest, src, schema),
        _ => walk_map(dest, src, schema),
    }
}

/// `Merger.VisitMap` and `Walker.walkMap`.
fn walk_map(
    dest: Option<&Value>,
    src: Option<&Value>,
    schema: Option<Schema>,
) -> Result<Option<Value>> {
    let mut patch = src.cloned();
    let directive = match patch.as_mut() {
        Some(patch) => take_directive(patch)?,
        None => Directive::Merge,
    };
    let (dest, patch) = match dest {
        Some(dest) if !dest.is_null() => match (patch, directive) {
            (Some(Value::Null), _) | (_, Directive::Delete) => return Ok(None),
            // The patch takes the place of both sources.
            (patch, Directive::Replace) => (patch.clone(), patch),
            (patch, Directive::Merge) => (Some(dest.clone()), patch),
        },
        // An explicit null the patch says nothing about stays.
        Some(dest) if patch.is_none() => return Ok(Some(dest.clone())),
        _ => match (patch, directive) {
            (_, Directive::Delete) => return Ok(None),
            (patch, _) => (patch.clone(), patch),
        },
    };
    let (Some(Value::Mapping(mut out)), patch) = (dest, patch) else {
        return Ok(None);
    };
    let empty = Mapping::new();
    let patch = patch.as_ref().and_then(Value::as_mapping).unwrap_or(&empty);
    let mut keys: Vec<Value> = out.keys().cloned().collect();
    keys.extend(patch.keys().filter(|k| !out.contains_key(*k)).cloned());
    for key in keys {
        let field = key
            .as_str()
            .and_then(|k| schema.as_ref().and_then(|s| s.field(k)));
        match walk(out.get(&key), patch.get(&key), field)? {
            Some(value) => {
                out.insert(key, value);
            }
            None => {
                out.remove(&key);
            }
        }
    }
    Ok(Some(Value::Mapping(out)))
}

/// `Merger.VisitList` and `Walker.walkAssociativeSequence`. A list the patch
/// does not mention goes through the merge too.
fn walk_list(
    dest: Option<&Value>,
    src: Option<&Value>,
    schema: Option<Schema>,
) -> Result<Option<Value>> {
    // Without a schema that says `merge`, the patch's list is the result.
    let Some(schema) = schema.filter(|s| s.merge) else {
        return Ok(match src {
            Some(Value::Null) => None,
            Some(value) => Some(value.clone()),
            None => dest.cloned(),
        });
    };
    let mut patch = match src {
        Some(Value::Null) => return Ok(None),
        Some(patch) => Some(patch.clone()),
        None => None,
    };
    let keys = schema.merge_keys();
    // `Merger.VisitList` hands back the patch's list before it reads the
    // directive when the target has none, so a `$patch` element stays one.
    let unread = !keys.is_empty() && dest.is_none_or(Value::is_null);
    let directive = match patch.as_mut() {
        Some(patch) if !unread => take_directive(patch)?,
        _ => Directive::Merge,
    };
    if directive == Directive::Delete {
        return Ok(None);
    }
    let elements_of = |list: Option<Value>| match list {
        Some(Value::Sequence(elements)) => elements,
        _ => Vec::new(),
    };
    let mut nodes = elements_of(patch);
    let patch: Vec<usize> = (0..nodes.len()).collect();
    let dest = match dest {
        Some(dest) if !dest.is_null() && directive == Directive::Merge => {
            let dest = elements_of(Some(dest.clone()));
            let ids = (nodes.len()..nodes.len() + dest.len()).collect();
            nodes.extend(dest);
            ids
        }
        // The patch's list is both sources.
        _ => patch.clone(),
    };
    if keys.is_empty() {
        // A list of primitives: the patch's values, then the others.
        let mut out: Vec<Value> = Vec::new();
        for &id in patch.iter().chain(&dest) {
            if !out.contains(&nodes[id]) {
                out.push(nodes[id].clone());
            }
        }
        return Ok(Some(Value::Sequence(out)));
    }
    let shared = dest == patch;
    let list = AssociativeList {
        nodes,
        dest,
        patch,
        shared,
    };
    Ok(Some(Value::Sequence(list.merge(&keys, &schema)?)))
}

/// The two sources of an associative list. Elements are numbered because
/// upstream holds pointers: an element it merges into is changed in the
/// target's list, and one element can be in a list twice.
struct AssociativeList {
    nodes: Vec<Value>,
    dest: Vec<usize>,
    patch: Vec<usize>,
    /// The two are one list, so what is removed from one leaves both.
    shared: bool,
}

impl AssociativeList {
    /// `Walker.setAssociativeSequenceElements`.
    fn merge(mut self, keys: &[&str], schema: &Schema) -> Result<Vec<Value>> {
        // `elementValues`: the patch's elements first, as prepending wants.
        let mut values_list: Vec<Vec<String>> = Vec::new();
        for &id in self.patch.iter().chain(&self.dest) {
            if !self.nodes[id].is_mapping() {
                continue;
            }
            let values: Vec<String> = keys
                .iter()
                .map(|k| self.nodes[id].get(*k).map(scalar_text).unwrap_or_default())
                .collect();
            if !values_list.contains(&values) {
                values_list.push(values);
            }
        }
        if keys.len() > 1 {
            merge_values(&mut values_list);
        }
        // `validateKeys`: the keys any element has, or all if none has any.
        let mut used: Vec<bool> = (0..keys.len())
            .map(|i| values_list.iter().any(|v| !v[i].is_empty()))
            .collect();
        if !used.contains(&true) {
            used.fill(true);
        }
        let valid_keys: Vec<&str> = keys
            .iter()
            .zip(&used)
            .filter_map(|(k, used)| used.then_some(*k))
            .collect();

        let mut added: Vec<usize> = Vec::new();
        for values in &values_list {
            let valid_values: Vec<&str> = values
                .iter()
                .zip(&used)
                .filter_map(|(v, used)| used.then_some(v.as_str()))
                .collect();
            // `elementValueList` leaves out the keys this element has no
            // value for, unless it has none at all.
            let mut wanted: Vec<(&str, &str)> = valid_keys
                .iter()
                .copied()
                .zip(valid_values.iter().copied())
                .collect();
            if wanted.iter().any(|(_, v)| !v.is_empty()) {
                wanted.retain(|(_, v)| !v.is_empty());
            }
            let dest = self.element(&self.dest, &wanted);
            let patch = self.element(&self.patch, &wanted);
            let replace = patch.is_some_and(|id| {
                self.nodes[id].get(DIRECTIVE).and_then(Value::as_str) == Some("replace")
            });
            let mut value = walk(
                dest.map(|id| &self.nodes[id]),
                patch.map(|id| &self.nodes[id]),
                schema.elements(),
            )?;
            // The walk takes the directive out of the patch for good.
            if let Some(Value::Mapping(map)) = patch.map(|id| &mut self.nodes[id]) {
                map.remove(DIRECTIVE);
            }
            // When the two are one element, that goes for the result too.
            if let Some(Value::Mapping(map)) = value.as_mut().filter(|_| dest == patch) {
                map.remove(DIRECTIVE);
            }
            // The result is the target's element, or the patch's when that
            // is new or takes the other's place.
            let id = if replace { patch } else { dest.or(patch) };
            let value = value.filter(|v| !v.as_mapping().is_some_and(Mapping::is_empty));
            let (Some(id), Some(value)) = (id, value) else {
                self.dest = self.set_element(&self.dest, &valid_keys, &valid_values, None);
                if self.shared {
                    self.patch.clone_from(&self.dest);
                }
                continue;
            };
            self.nodes[id] = value;
            if let Value::Mapping(map) = &mut self.nodes[id] {
                for (key, value) in valid_keys.iter().zip(&valid_values) {
                    if !value.is_empty() && !map.contains_key(*key) {
                        // An untagged scalar: a number reads back as one.
                        let scalar = serde_yaml::from_str(value)
                            .unwrap_or_else(|_| Value::String((*value).to_string()));
                        map.insert(Value::String((*key).to_string()), scalar);
                    }
                }
            }
            added = self.set_element(&added, &valid_keys, &valid_values, Some(id));
        }
        let out = if values_list.is_empty() {
            self.dest.clone()
        } else {
            self.append(added, &valid_keys)
        };
        Ok(out.into_iter().map(|id| self.nodes[id].clone()).collect())
    }

    /// `ElementMatcher`: the first element that has exactly these values.
    fn element(&self, list: &[usize], wanted: &[(&str, &str)]) -> Option<usize> {
        list.iter().copied().find(|&id| {
            self.nodes[id].is_mapping()
                && wanted
                    .iter()
                    .all(|(k, v)| self.nodes[id].get(*k).map(scalar_text).as_deref() == Some(*v))
        })
    }

    /// `ElementSetter`: put `element` in the place of every element that
    /// matches, or at the end; without one, remove them. An empty value
    /// matches any element that has the key, a key without a value goes by
    /// the one before it, and with no values at all the maps are dropped.
    fn set_element(
        &self,
        list: &[usize],
        keys: &[&str],
        values: &[&str],
        element: Option<usize>,
    ) -> Vec<usize> {
        let mut out = Vec::new();
        let mut matched = false;
        for &id in list {
            let node = &self.nodes[id];
            if node.is_null() || node.as_mapping().is_some_and(Mapping::is_empty) {
                continue;
            }
            if !node.is_mapping() {
                out.push(id);
                continue;
            }
            let mut has = false;
            let found = (0..keys.len()).all(|i| {
                if let Some(value) = values.get(i) {
                    has = node
                        .get(keys[i])
                        .is_some_and(|v| value.is_empty() || scalar_text(v) == *value);
                }
                has
            });
            if !found {
                if !values.is_empty() {
                    out.push(id);
                }
                continue;
            }
            matched = true;
            out.extend(element);
        }
        if !matched {
            out.extend(element);
        }
        out
    }

    /// `appendListNode` of the target's list onto the merged elements.
    fn append(&self, mut out: Vec<usize>, keys: &[&str]) -> Vec<usize> {
        for &id in &self.dest {
            let mut values = Vec::new();
            for key in keys {
                match self.nodes[id].get(*key) {
                    Some(value) => values.push(scalar_text(value)),
                    None => out.push(id),
                }
            }
            let values: Vec<&str> = values.iter().map(String::as_str).collect();
            if keys.len() > 1 {
                out = self.set_element(&out, keys, &values, None);
            }
            out = self.set_element(&out, keys, &values, Some(id));
        }
        out
    }
}

/// `mergeValues`: two elements are one if their values differ only where one
/// of them has none.
fn merge_values(list: &mut [Vec<String>]) {
    for i in 0..list.len() {
        let first = list[i].clone();
        for j in 0..list.len() {
            let pairs = || first.iter().zip(&list[j]);
            if pairs().all(|(a, b)| a == b || a.is_empty() || b.is_empty())
                && pairs().any(|(a, b)| a == b)
            {
                let merged: Vec<String> = pairs()
                    .map(|(a, b)| if a.is_empty() { b } else { a }.clone())
                    .collect();
                list[i] = merged.clone();
                list[j] = merged;
            }
        }
    }
}

fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}
