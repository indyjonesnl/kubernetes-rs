//! The `patches`, `patchesStrategicMerge` and `patchesJson6902` fields: the
//! `PatchTransformer`, `PatchStrategicMergeTransformer` and
//! `PatchJson6902Transformer` of
//! vendor/sigs.k8s.io/kustomize/api/internal/builtins/, configured as
//! api/internal/target/kusttarget_configplugin.go does.

use super::generators::Loader;
use super::merge;
use super::nameref::{name_of, History};
use super::output;
use super::transformers::{null_default, str_of};
use anyhow::{anyhow, bail, Context, Result};
use kubernetes_rs_common::label_selector::LabelSelector;
use serde::Deserialize;
use serde_yaml::{Mapping, Value};
use std::collections::{BTreeMap, HashMap};

/// `types.Selector` (api/types/selector.go).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Selector {
    #[serde(deserialize_with = "null_default")]
    group: String,
    #[serde(deserialize_with = "null_default")]
    version: String,
    #[serde(deserialize_with = "null_default")]
    kind: String,
    #[serde(deserialize_with = "null_default")]
    name: String,
    #[serde(deserialize_with = "null_default")]
    namespace: String,
    #[serde(deserialize_with = "null_default")]
    annotation_selector: String,
    #[serde(deserialize_with = "null_default")]
    label_selector: String,
}

/// `types.Patch` (api/types/patch.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Patch {
    #[serde(deserialize_with = "null_default")]
    path: String,
    #[serde(deserialize_with = "null_default")]
    patch: String,
    target: Option<Selector>,
    #[serde(deserialize_with = "null_default")]
    options: BTreeMap<String, bool>,
}

/// The patch fields of one kustomization file.
#[derive(Debug, Default)]
pub(super) struct Patches {
    pub(super) strategic_merge: Vec<String>,
    pub(super) patches: Vec<Patch>,
    pub(super) json6902: Vec<Patch>,
}

/// One configured strategic merge or JSON patch transformer.
pub(super) enum Transformer {
    /// Each patch goes to the object of its own id. `Some` is where a
    /// `patches` entry came from, which only its transformer's error tells.
    ById(Vec<Value>, Options, bool),
    Targeted(Selector, Value, Options),
    /// `store_previous_id`: `patches` records it, `patchesJson6902` does not.
    Json {
        target: Selector,
        ops: serde_json::Value,
        store_previous_id: bool,
    },
}

#[derive(Clone, Copy, Default)]
pub(super) struct Options {
    allow_name_change: bool,
    allow_kind_change: bool,
}

/// `Factory.SliceFromBytes`: the objects of a strategic merge patch.
fn objects(text: &str) -> Result<Vec<Value>> {
    let mut read = serde_yaml::Deserializer::from_str(text)
        .map(Value::deserialize)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    output::expand_merge_keys(&mut read)?;
    let mut docs = super::inline_lists(read)?;
    // Unlike a resource's, a patch's null annotation stays one: it deletes.
    let nulls: Vec<Vec<Value>> = docs.iter().map(null_annotations).collect();
    output::stringify_annotations(text, &mut docs);
    for (doc, nulls) in docs.iter_mut().zip(nulls) {
        for key in nulls {
            if let Some(Value::Mapping(map)) = metadata_map(doc, "annotations") {
                map.insert(key, Value::Null);
            }
        }
    }
    Ok(docs)
}

fn metadata_map<'a>(doc: &'a mut Value, field: &str) -> Option<&'a mut Value> {
    doc.get_mut("metadata")?.get_mut(field)
}

fn null_annotations(doc: &Value) -> Vec<Value> {
    doc.get("metadata")
        .and_then(|m| m.get("annotations"))
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .filter(|(_, v)| v.is_null())
        .map(|(k, _)| k.clone())
        .collect()
}

/// `Resource.CopyMergeMetaDataFieldsFrom` on the copy `resWrangler.ApplySmPatch`
/// makes of a patch: it rewrites the labels and annotations as strings, so a
/// null becomes the text `null` and deletes nothing.
fn copy_metadata(patch: &Value) -> Value {
    let mut patch = patch.clone();
    stringify(&mut patch, "labels");
    stringify(&mut patch, "annotations");
    patch
}

/// `GetValue` of each scalar of a metadata map, written back as a string.
fn stringify(doc: &mut Value, field: &str) {
    if let Some(Value::Mapping(map)) = metadata_map(doc, field) {
        for (_, value) in map.iter_mut() {
            let text = match value {
                Value::Null => "null".to_string(),
                Value::Bool(b) => b.to_string(),
                Value::Number(n) => n.to_string(),
                _ => continue,
            };
            *value = Value::String(text);
        }
    }
}

/// `SetAnnotations` of an empty map removes the field.
fn drop_empty_annotations(doc: &mut Value) {
    if let Some(Value::Mapping(metadata)) = doc.get_mut("metadata") {
        if metadata
            .get("annotations")
            .and_then(Value::as_mapping)
            .is_some_and(Mapping::is_empty)
        {
            metadata.remove("annotations");
        }
    }
}

/// `jsonPatchFromBytes`: JSON as it is, else YAML, holding an array or null.
fn json_operations(text: &str) -> Result<serde_json::Value> {
    if text.is_empty() {
        bail!("empty json patch operations");
    }
    let ops: serde_json::Value = if text.starts_with('[') {
        serde_json::from_str(text)?
    } else {
        serde_yaml::from_str(text)?
    };
    // `DecodePatch` of `null` is a patch with no operations.
    if ops.is_null() {
        return Ok(serde_json::Value::Array(Vec::new()));
    }
    if !ops.is_array() {
        bail!("json patch is not a list of operations");
    }
    Ok(ops)
}

fn load_text(loader: &Loader, path: &str) -> Result<String> {
    Ok(String::from_utf8(loader.load(path)?)?)
}

impl Patches {
    /// The `PatchStrategicMergeTransformer` and `PatchTransformer`s, which run
    /// before every other transformer.
    pub(super) fn strategic_and_patches(&self, loader: &Loader) -> Result<Vec<Transformer>> {
        let mut out = Vec::new();
        if !self.strategic_merge.is_empty() {
            let mut loaded = Vec::new();
            for entry in &self.strategic_merge {
                // The entry may be the patch itself, else it is a path.
                let docs = match objects(entry) {
                    Ok(docs) => docs,
                    Err(_) => load_text(loader, entry)
                        .and_then(|text| objects(&text))
                        .with_context(|| format!("patch {entry:?}"))?,
                };
                loaded.extend(docs);
            }
            if loaded.is_empty() {
                bail!(
                    "patch appears to be empty; files=[{}], Patch=",
                    self.strategic_merge.join(" ")
                );
            }
            let loaded = loaded.iter().map(copy_metadata).collect();
            out.push(Transformer::ById(loaded, Options::default(), false));
        }
        for patch in &self.patches {
            out.push(configure(patch, loader)?);
        }
        Ok(out)
    }

    /// The `PatchJson6902Transformer`s, which run after the annotations.
    pub(super) fn json6902(&self, loader: &Loader) -> Result<Vec<Transformer>> {
        let mut out = Vec::new();
        for patch in &self.json6902 {
            let Some(target) = patch.target.clone().filter(|t| !t.name.is_empty()) else {
                bail!("must specify the target name");
            };
            let text = match (patch.path.as_str(), patch.patch.as_str()) {
                ("", "") => bail!("empty file path and empty jsonOp"),
                ("", inline) => inline.to_string(),
                (path, "") => {
                    let text = load_text(loader, path)?;
                    if text.is_empty() {
                        bail!("patch file '{path}' empty seems to be empty");
                    }
                    text
                }
                _ => bail!("must specify a file path or jsonOp, not both"),
            };
            let ops = json_operations(&text).with_context(|| format!("decoding {text}"))?;
            if ops.as_array().is_some_and(Vec::is_empty) {
                bail!(
                    "patch appears to be empty; file={}, JsonOp={text}",
                    patch.path
                );
            }
            out.push(Transformer::Json {
                target,
                ops,
                store_previous_id: false,
            });
        }
        Ok(out)
    }
}

/// `PatchTransformerPlugin.Config`.
fn configure(patch: &Patch, loader: &Loader) -> Result<Transformer> {
    let inline = patch.patch.trim();
    let config = || format!("path: {:?}\npatch: {inline:?}", patch.path);
    let (text, source) = match (inline, patch.path.as_str()) {
        ("", "") => bail!("must specify one of patch and path in\n{}", config()),
        ("", path) => (
            load_text(loader, path)
                .with_context(|| format!("failed to get the patch file from path({path})"))?,
            format!("[path: {path:?}]"),
        ),
        (inline, "") => (inline.to_string(), format!("[patch: {inline:?}]")),
        _ => bail!("patch and path can't be set at the same time\n{}", config()),
    };
    let option = |name: &str| patch.options.get(name).copied().unwrap_or_default();
    let options = Options {
        allow_name_change: option("allowNameChange"),
        allow_kind_change: option("allowKindChange"),
    };
    match (objects(&text), json_operations(&text)) {
        (Ok(docs), _) if !docs.is_empty() => match &patch.target {
            None => Ok(Transformer::ById(docs, options, true)),
            Some(target) if docs.len() == 1 => Ok(Transformer::Targeted(
                target.clone(),
                copy_metadata(&docs[0]),
                options,
            )),
            Some(_) => bail!(
                "Multiple Strategic-Merge Patches in one `patches` entry is not allowed to set \
                 `patches.target` field: {source}"
            ),
        },
        // No object in it: `PatchTransformerPlugin.Transform` takes it for a
        // JSON patch, and one of no text changes nothing.
        (Ok(_), ops) => match &patch.target {
            Some(_) if text.is_empty() => json_patch(patch, serde_json::Value::Array(Vec::new())),
            Some(_) => json_patch(patch, ops?),
            None => bail!("must specify a target for JSON patch {source}"),
        },
        (_, Ok(ops)) => match &patch.target {
            Some(_) => json_patch(patch, ops),
            None => bail!("must specify a target for JSON patch {source}"),
        },
        _ => bail!("unable to parse SM or JSON patch from {source}"),
    }
}

/// The JSON patch of a `patches` entry that has a target.
fn json_patch(patch: &Patch, ops: serde_json::Value) -> Result<Transformer> {
    Ok(Transformer::Json {
        target: patch.target.clone().unwrap_or_default(),
        ops,
        store_previous_id: true,
    })
}

/// `anchorRegex`.
fn anchored(pattern: &str) -> Result<Option<regex::Regex>> {
    if pattern.is_empty() {
        return Ok(None);
    }
    Ok(Some(regex::Regex::new(&format!("^(?:{pattern})$"))?))
}

fn string_map(doc: &Value, field: &str) -> HashMap<String, String> {
    doc.get("metadata")
        .and_then(|m| m.get(field))
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| Some((k.as_str()?.to_string(), v.as_str()?.to_string())))
        .collect()
}

/// `resWrangler.Select`: the indices of the objects `selector` matches, by
/// their present or their original name and namespace.
fn select(docs: &[Value], histories: &[History], selector: &Selector) -> Result<Vec<usize>> {
    let group = anchored(&selector.group)?;
    let version = anchored(&selector.version)?;
    let kind = anchored(&selector.kind)?;
    let name = anchored(&selector.name)?;
    let namespace = anchored(&selector.namespace)?;
    let labels = LabelSelector::parse(&selector.label_selector)?;
    let annotations = LabelSelector::parse(&selector.annotation_selector)?;
    let is = |pattern: &Option<regex::Regex>, value: &str| {
        pattern.as_ref().is_none_or(|p| p.is_match(value))
    };
    let mut out = Vec::new();
    for (i, (doc, history)) in docs.iter().zip(histories).enumerate() {
        let api_version = str_of(doc, "apiVersion");
        let (g, v) = api_version.split_once('/').unwrap_or(("", api_version));
        let current = output::namespace_of(doc);
        let (original_name, original_namespace) = history
            .original_id()
            .unwrap_or((name_of(doc), current.as_deref()));
        let in_namespace = |ns: Option<&str>| is(&namespace, ns.unwrap_or("_non_namespaceable_"));
        if (in_namespace(original_namespace) || in_namespace(current.as_deref()))
            && (is(&name, original_name) || is(&name, name_of(doc)))
            && is(&group, g)
            && is(&version, v)
            && is(&kind, str_of(doc, "kind"))
            && labels.matches(&string_map(doc, "labels"))
            && annotations.matches(&string_map(doc, "annotations"))
        {
            out.push(i);
        }
    }
    Ok(out)
}

fn set_metadata(doc: &mut Value, key: &str, value: &str) {
    let Value::Mapping(doc) = doc else { return };
    let metadata = doc
        .entry("metadata".into())
        .or_insert_with(|| Value::Mapping(Mapping::new()));
    let Value::Mapping(metadata) = metadata else {
        return;
    };
    if value.is_empty() {
        metadata.remove(key);
    } else {
        metadata.insert(key.into(), value.into());
    }
}

fn set_field(doc: &mut Value, key: &str, value: &str) {
    if let Value::Mapping(doc) = doc {
        doc.insert(key.into(), value.into());
    }
}

/// `Resource.ApplySmPatch`; whether the object is left.
fn apply_strategic(
    doc: &mut Value,
    history: &mut History,
    patch: &Value,
    options: Options,
) -> Result<bool> {
    let name = name_of(doc).to_string();
    let namespace = doc
        .get("metadata")
        .map_or("", |m| str_of(m, "namespace"))
        .to_string();
    let kind = str_of(doc, "kind").to_string();
    if options.allow_name_change || options.allow_kind_change {
        history.store_previous_id(doc);
    }
    match merge::merge(doc, patch)? {
        Some(merged) if !merged.as_mapping().is_some_and(Mapping::is_empty) => *doc = merged,
        _ => return Ok(false),
    }
    if !options.allow_kind_change {
        set_field(doc, "kind", &kind);
    }
    if !options.allow_name_change {
        set_metadata(doc, "name", &name);
    }
    set_metadata(doc, "namespace", &namespace);
    drop_empty_annotations(doc);
    Ok(true)
}

fn apply_json(doc: &mut Value, ops: &serde_json::Value) -> Result<()> {
    let original = serde_json::to_value(&*doc)?;
    let patched = kubernetes_rs_common::patch::apply_json_patch(&original, ops)
        .map_err(|e| anyhow!("{e}"))?;
    *doc = serde_yaml::to_value(patched)?;
    stringify(doc, "annotations");
    drop_empty_annotations(doc);
    Ok(())
}

impl Transformer {
    pub(super) fn transform(
        &self,
        docs: &mut Vec<Value>,
        histories: &mut Vec<History>,
    ) -> Result<()> {
        match self {
            Transformer::ById(patches, options, from_patches) => {
                for patch in patches {
                    // `GetById`: the one object which is or was the patch's.
                    let found: Vec<usize> = (0..docs.len())
                        .filter(|&i| histories[i].any_id_is(&docs[i], patch))
                        .collect();
                    let [i] = found[..] else {
                        let id = output::id_string(patch);
                        let count = if found.is_empty() { "no" } else { "multiple" };
                        let error = format!(
                            "{count} matches for Id {id}; failed to find unique target for patch \
                             {id}"
                        );
                        if *from_patches {
                            bail!("no resource matches strategic merge patch \"{id}\": {error}");
                        }
                        bail!(error);
                    };
                    if !apply_strategic(&mut docs[i], &mut histories[i], patch, *options)? {
                        docs.remove(i);
                        histories.remove(i);
                    }
                }
            }
            Transformer::Targeted(target, patch, options) => {
                let selected = select(docs, histories, target).with_context(|| {
                    format!("unable to find patch target {target:?} in `resources`")
                })?;
                for i in selected.into_iter().rev() {
                    // `ApplySmPatch`: the patch takes the target's version.
                    let mut patch = patch.clone();
                    set_field(&mut patch, "apiVersion", str_of(&docs[i], "apiVersion"));
                    if !apply_strategic(&mut docs[i], &mut histories[i], &patch, *options)? {
                        docs.remove(i);
                        histories.remove(i);
                    }
                }
            }
            Transformer::Json {
                target,
                ops,
                store_previous_id,
            } => {
                for i in select(docs, histories, target)? {
                    if *store_previous_id {
                        histories[i].store_previous_id(&docs[i]);
                    }
                    apply_json(&mut docs[i], ops)?;
                }
            }
        }
        output::reject_duplicates(docs)
    }
}
