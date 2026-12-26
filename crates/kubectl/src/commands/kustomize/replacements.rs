//! The `replacements` field, which runs after every other transformer:
//! vendor/sigs.k8s.io/kustomize/api/internal/builtins/ReplacementTransformer.go,
//! api/filters/replacement/replacement.go and the field paths of
//! kyaml/yaml/match.go (`PathMatcher`) and kyaml/yaml/fns.go (`PathGetter`).

use super::generators::Loader;
use super::nameref::{name_of, History};
use super::output;
use super::transformers::{null_default, str_of};
use anyhow::{bail, Context, Result};
use kubernetes_rs_common::label_selector::LabelSelector;
use serde::Deserialize;
use serde_yaml::value::{Tag, TaggedValue};
use serde_yaml::{Mapping, Value};
use std::collections::HashMap;

/// `resid.ResId` with the selectors of `types.Selector` (api/types/selector.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Selector {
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

/// `types.FieldOptions` (api/types/replacement.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FieldOptions {
    #[serde(deserialize_with = "null_default")]
    delimiter: String,
    #[serde(deserialize_with = "null_default")]
    index: i64,
    #[serde(deserialize_with = "null_default")]
    #[allow(dead_code)] // Upstream does not implement it either.
    encoding: String,
    #[serde(deserialize_with = "null_default")]
    create: bool,
}

/// `types.SourceSelector`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Source {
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
    field_path: String,
    options: Option<FieldOptions>,
}

/// `types.TargetSelector`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct TargetSelector {
    select: Option<Selector>,
    #[serde(deserialize_with = "null_default")]
    reject: Vec<Selector>,
    #[serde(deserialize_with = "null_default")]
    field_paths: Vec<String>,
    options: Option<FieldOptions>,
}

/// `types.ReplacementField`: a `Replacement`, or the path of a file of them.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Replacement {
    #[serde(deserialize_with = "null_default")]
    path: String,
    source: Option<Source>,
    targets: Option<Vec<TargetSelector>>,
    source_value: Option<String>,
}

/// The `replacements` of one kustomization file.
pub(super) fn decode(value: Option<&Value>) -> Result<Vec<Replacement>> {
    match value {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(v) => serde_yaml::from_value(v.clone())
            .map_err(|e| anyhow::anyhow!("invalid Kustomization: replacements: {e}")),
    }
}

/// `ReplacementTransformerPlugin.Config`: read the files of replacements.
pub(super) fn configure(entries: Vec<Replacement>, loader: &Loader) -> Result<Vec<Replacement>> {
    let mut out = Vec::new();
    for entry in entries {
        if entry.path.is_empty() {
            out.push(entry);
            continue;
        }
        if entry.source.is_some() || entry.targets.as_ref().is_some_and(|t| !t.is_empty()) {
            bail!("cannot specify both path and inline replacement");
        }
        let content: Value = serde_yaml::from_slice(&loader.load(&entry.path)?)?;
        match content {
            Value::Sequence(_) => out.extend(serde_yaml::from_value::<Vec<Replacement>>(content)?),
            Value::Mapping(_) => out.push(serde_yaml::from_value(content)?),
            _ => bail!("unsupported replacement type encountered within replacement path"),
        }
    }
    Ok(out)
}

/// The ids of an object, present and earlier (`utils.MakeResIds`), as name and
/// effective namespace.
fn ids(doc: &Value, history: &History) -> Vec<(String, Option<String>)> {
    let mut ids = vec![(name_of(doc).to_string(), output::namespace_of(doc))];
    ids.extend(history.previous_ids());
    ids
}

/// `ResId.IsSelectedBy`, over every id of the object.
fn selected(
    doc: &Value,
    history: &History,
    [group, version, kind, name, namespace]: [&str; 5],
) -> bool {
    let api_version = str_of(doc, "apiVersion");
    let (g, v) = api_version.split_once('/').unwrap_or(("", api_version));
    let is = |want: &str, have: &str| want.is_empty() || want == have;
    let in_namespace = |have: &Option<String>| {
        // A selector without a namespace takes any; a namespaced one compares
        // effective namespaces.
        namespace.is_empty() || have.as_deref() == Some(namespace)
    };
    is(group, g)
        && is(version, v)
        && is(kind, str_of(doc, "kind"))
        && ids(doc, history)
            .iter()
            .any(|(n, ns)| is(name, n) && in_namespace(ns))
}

impl Selector {
    fn id(&self) -> [&str; 5] {
        [
            &self.group,
            &self.version,
            &self.kind,
            &self.name,
            &self.namespace,
        ]
    }

    fn has_label_or_annotation_selector(&self) -> bool {
        !self.label_selector.is_empty() || !self.annotation_selector.is_empty()
    }

    fn matches_labels_and_annotations(&self, doc: &Value) -> Result<bool> {
        let map = |field: &str| -> HashMap<String, String> {
            doc.get("metadata")
                .and_then(|m| m.get(field))
                .and_then(Value::as_mapping)
                .into_iter()
                .flatten()
                .filter_map(|(k, v)| Some((k.as_str()?.to_string(), v.as_str()?.to_string())))
                .collect()
        };
        Ok(
            LabelSelector::parse(&self.annotation_selector)?.matches(&map("annotations"))
                && LabelSelector::parse(&self.label_selector)?.matches(&map("labels")),
        )
    }
}

impl Source {
    /// `SourceSelector.String`.
    fn display(&self) -> String {
        let or =
            |value: &str, empty: &str| if value.is_empty() { empty } else { value }.to_string();
        let mut out = format!(
            "{}.{}.{}/{}.{}",
            or(&self.kind, "[noKind]"),
            or(&self.version, "[noVer]"),
            or(&self.group, "[noGrp]"),
            or(&self.name, "[noName]"),
            or(&self.namespace, "[noNs]")
        );
        if !self.field_path.is_empty() {
            out = format!("{out}:{}", self.field_path);
        }
        if let Some(o) = self
            .options
            .as_ref()
            .filter(|o| !o.delimiter.is_empty() || o.create)
        {
            out = format!("{out}:{}({}), create={}", o.delimiter, o.index, o.create);
        }
        out
    }
}

/// `SmarterPathSplitter` (kyaml/utils/pathsplitter.go) on `.`: `\.` escapes
/// the delimiter, and `[...]` holds a list match (with `=`) or a key with dots.
fn split_path(path: &str) -> Vec<String> {
    let mut escaped: Vec<String> = Vec::new();
    let mut pieces = path.split('.').peekable();
    if path.starts_with('.') {
        pieces.next();
    }
    for piece in pieces {
        match escaped.last_mut() {
            Some(last) if last.ends_with('\\') => {
                last.pop();
                last.push('.');
                last.push_str(piece);
            }
            _ => escaped.push(piece.to_string()),
        }
    }
    let mut out = Vec::new();
    let mut pieces = escaped.into_iter();
    while let Some(mut element) = pieces.next() {
        if element.starts_with('[') && !element.ends_with(']') {
            for piece in pieces.by_ref() {
                element.push('.');
                element.push_str(&piece);
                if piece.ends_with(']') {
                    break;
                }
            }
            if !element.contains('=') {
                element = element.trim_matches(['[', ']']).to_string();
            }
        }
        out.push(element);
    }
    out
}

/// `[name=value]` (`SplitIndexNameValue`).
fn list_match(part: &str) -> Result<Option<(&str, &str)>> {
    let Some(inner) = part.strip_prefix('[').and_then(|p| p.strip_suffix(']')) else {
        return Ok(None);
    };
    match inner.split_once('=') {
        Some(pair) => Ok(Some(pair)),
        None => bail!("list path element must contain fieldName=fieldValue for element to match"),
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::Null => "null".to_string(),
        // A tag changes the type of a scalar, not its text (`yaml.GetValue`).
        Value::Tagged(tagged) => text(&tagged.value),
        _ => String::new(),
    }
}

/// `PathGetter.Filter`: the one node a source's field path names.
fn lookup<'a>(mut node: &'a Value, path: &[String]) -> Result<Option<&'a Value>> {
    for part in path.iter().map(|p| p.trim()).filter(|p| !p.is_empty()) {
        let next = if let Ok(index) = part.parse::<i64>() {
            let Ok(index) = usize::try_from(index) else {
                bail!("array index {index} cannot be negative");
            };
            node.as_sequence().and_then(|s| s.get(index))
        } else if part == "-" {
            node.as_sequence().and_then(|s| s.last())
        } else if part == "*" {
            bail!("wildcard is not supported in PathGetter");
        } else if let Some((key, value)) = list_match(part)? {
            node.as_sequence().and_then(|s| {
                s.iter().find(|e| {
                    let field = if key.is_empty() { Some(*e) } else { e.get(key) };
                    field.is_some_and(|f| text(f) == value)
                })
            })
        } else {
            node.get(part)
        };
        match next {
            Some(next) => node = next,
            None => return Ok(None),
        }
    }
    Ok(Some(node))
}

/// `getRefinedValue`.
fn refine(value: &Value, options: Option<&FieldOptions>) -> Result<Value> {
    let Some(options) = options.filter(|o| !o.delimiter.is_empty()) else {
        return Ok(value.clone());
    };
    if value.is_mapping() || value.is_sequence() {
        bail!("delimiter option can only be used with scalar nodes");
    }
    let whole = text(value);
    let parts: Vec<&str> = whole.split(options.delimiter.as_str()).collect();
    match usize::try_from(options.index)
        .ok()
        .and_then(|i| parts.get(i))
    {
        Some(part) => Ok(Value::String((*part).to_string())),
        None => bail!(
            "options.index {} is out of bounds for value {whole}",
            options.index
        ),
    }
}

/// `getReplacement`.
fn source_value(docs: &[Value], histories: &[History], replacement: &Replacement) -> Result<Value> {
    let source = match (&replacement.source_value, &replacement.source) {
        (Some(_), Some(_)) => bail!("value and resource selectors are mutually exclusive"),
        (Some(value), None) => return Ok(Value::String(value.clone())),
        (None, Some(source)) => source,
        (None, None) => bail!("replacements must specify a source and at least one target"),
    };
    let id = [
        source.group.as_str(),
        &source.version,
        &source.kind,
        &source.name,
        &source.namespace,
    ];
    let mut matches = docs
        .iter()
        .zip(histories)
        .filter(|(doc, history)| selected(doc, history, id));
    let Some((doc, _)) = matches.next() else {
        bail!("nothing selected by {}", source.display());
    };
    if matches.next().is_some() {
        bail!("multiple matches for selector {}", source.display());
    }
    let field_path = match source.field_path.as_str() {
        "" => "metadata.name",
        path => path,
    };
    let found = lookup(doc, &split_path(field_path))
        .context("error looking up replacement source")?
        .filter(|v| match v {
            Value::Null => false,
            Value::Mapping(m) => !m.is_empty(),
            Value::Sequence(s) => !s.is_empty(),
            _ => true,
        });
    let Some(found) = found else {
        bail!(
            "fieldPath `{field_path}` is missing for replacement source {}",
            source.display()
        );
    };
    refine(found, source.options.as_ref())
}

/// A scalar read from its text, as YAML resolves an untagged node.
fn resolve(text: String) -> Value {
    match serde_yaml::from_str::<Value>(&text) {
        Ok(value @ (Value::Bool(_) | Value::Number(_) | Value::Null)) => value,
        _ => Value::String(text),
    }
}

/// The tag of the scalars `PathMatcher` makes, which upstream leaves untagged
/// (`NewScalarRNode`): they take a value of any type. No YAML tag has a space.
fn untagged() -> Tag {
    Tag::new("untagged node")
}

fn made(value: Value) -> Value {
    Value::Tagged(Box::new(TaggedValue {
        tag: untagged(),
        value,
    }))
}

/// Drop the marks of [`made`] once every replacement has run.
fn unmark(node: &mut Value) {
    match node {
        Value::Tagged(tagged) if tagged.tag == untagged() => {
            *node = std::mem::take(&mut tagged.value);
        }
        Value::Tagged(tagged) => unmark(&mut tagged.value),
        Value::Mapping(map) => map.iter_mut().for_each(|(_, v)| unmark(v)),
        Value::Sequence(seq) => seq.iter_mut().for_each(unmark),
        _ => {}
    }
}

fn short_tag(value: &Value) -> &'static str {
    match value {
        Value::Null => "!!null",
        Value::Bool(_) => "!!bool",
        Value::Number(n) if n.is_f64() => "!!float",
        Value::Number(_) => "!!int",
        _ => "!!str",
    }
}

/// `setFieldValue`. A scalar target takes the text and keeps its own tag, which
/// the build then decodes the text by.
fn set_field(target: &mut Value, value: &Value, options: Option<&FieldOptions>) -> Result<()> {
    let mut value = value.clone();
    if let Some(options) = options.filter(|o| !o.delimiter.is_empty()) {
        if target.is_mapping() || target.is_sequence() {
            bail!("delimiter option can only be used with scalar nodes");
        }
        let whole = text(target);
        let mut parts: Vec<String> = whole
            .split(options.delimiter.as_str())
            .map(str::to_string)
            .collect();
        let new = text(&value);
        match usize::try_from(options.index) {
            Err(_) => parts.insert(0, new),
            Ok(i) if i >= parts.len() => parts.push(new),
            Ok(i) => parts[i] = new,
        }
        value = Value::String(parts.join(&options.delimiter));
    }
    // `is_mapping` and `is_sequence` see through a tag.
    if target.is_mapping() || target.is_sequence() {
        *target = value;
        return Ok(());
    }
    let new = text(&value);
    match target {
        Value::Tagged(tagged) if tagged.tag == untagged() => tagged.value = resolve(new),
        // A local tag stays on the node; the output decodes it as a string.
        Value::Tagged(tagged) => tagged.value = Value::String(new),
        Value::String(_) => *target = Value::String(new),
        _ => {
            let resolved = resolve(new.clone());
            let (want, have) = (short_tag(target), short_tag(&resolved));
            // An integer is also a float.
            if want != have && (want, have) != ("!!float", "!!int") {
                bail!("yaml: cannot decode {have} `{new}` as a {want}");
            }
            *target = resolved;
        }
    }
    Ok(())
}

/// What `PathMatcher` creates for a missing path part.
#[derive(Clone, Copy)]
enum Create {
    Mapping,
    Sequence,
    Scalar,
}

impl Create {
    fn of(value: &Value) -> Create {
        if value.is_mapping() {
            Create::Mapping
        } else if value.is_sequence() {
            Create::Sequence
        } else {
            Create::Scalar
        }
    }

    /// `getPathPartKind`, as an empty node.
    fn node(self, next: Option<&String>) -> Value {
        let kind = match next {
            None => self,
            Some(n) if n.parse::<usize>().is_ok() || (n.starts_with('[') && n.ends_with(']')) => {
                Create::Sequence
            }
            Some(_) => Create::Mapping,
        };
        match kind {
            Create::Mapping => Value::Mapping(Mapping::new()),
            Create::Sequence => Value::Sequence(Vec::new()),
            Create::Scalar => made(Value::Null),
        }
    }
}

/// `PathMatcher.filter`: call `set` on every node `path` matches, and count
/// them.
fn each_match(
    node: &mut Value,
    path: &[String],
    create: Option<Create>,
    set: &mut dyn FnMut(&mut Value) -> Result<()>,
) -> Result<usize> {
    let Some((part, rest)) = path.split_first() else {
        set(node)?;
        return Ok(1);
    };
    let wrong = |want: &str| anyhow::anyhow!("wrong node kind: expected {want}");
    if let Ok(index) = part.parse::<usize>() {
        let seq = node
            .as_sequence_mut()
            .ok_or_else(|| wrong("SequenceNode"))?;
        if let Some(create) = create.filter(|_| seq.len() == index) {
            seq.push(create.node(rest.first()));
        }
        let len = seq.len();
        let Some(element) = seq.get_mut(index) else {
            bail!("index {index} specified but only {len} elements found");
        };
        return each_match(element, rest, create, set);
    }
    if part == "*" {
        let seq = node
            .as_sequence_mut()
            .ok_or_else(|| wrong("SequenceNode"))?;
        return seq
            .iter_mut()
            .try_fold(0, |n, e| Ok(n + each_match(e, rest, create, set)?));
    }
    if let Some((key, value)) = list_match(part)? {
        let pattern = regex::Regex::new(value)?;
        let seq = node
            .as_sequence_mut()
            .ok_or_else(|| wrong("SequenceNode"))?;
        let mut count = 0;
        let matching = |e: &Value| {
            let field = if key.is_empty() { Some(e) } else { e.get(key) };
            field.is_some_and(|f| pattern.is_match(&text(f)))
        };
        for element in seq.iter_mut().filter(|e| matching(e)) {
            // A primitive match names the element itself.
            let rest = if key.is_empty() { &path[1..1] } else { rest };
            count += each_match(element, rest, create, set)?;
        }
        if count > 0 || create.is_none() {
            return Ok(count);
        }
        // `doSeq` makes both the element and its match field with
        // `NewScalarRNode`, which has no tag: YAML types them by their text.
        let element = if key.is_empty() {
            // The value it takes decides the type.
            made(Value::Null)
        } else {
            let mut map = Mapping::new();
            map.insert(key.into(), made(resolve(value.to_string())));
            Value::Mapping(map)
        };
        seq.push(element);
        let rest = if key.is_empty() { &path[1..1] } else { rest };
        let last = seq.len() - 1;
        return each_match(&mut seq[last], rest, create, set);
    }
    let map = node.as_mapping_mut().ok_or_else(|| wrong("MappingNode"))?;
    if let Some(create) = create {
        if !map.contains_key(part.as_str()) {
            map.insert(part.as_str().into(), create.node(rest.first()));
        }
    }
    match map.get_mut(part.as_str()) {
        Some(field) => each_match(field, rest, create, set),
        None => Ok(0),
    }
}

/// `copyValueToTarget`.
fn copy_value(doc: &mut Value, value: &Value, target: &TargetSelector) -> Result<()> {
    let default = ["metadata.name".to_string()];
    let paths = if target.field_paths.is_empty() {
        &default[..]
    } else {
        &target.field_paths
    };
    let create = target
        .options
        .as_ref()
        .is_some_and(|o| o.create)
        .then(|| Create::of(value));
    for path in paths {
        let error = if create.is_some() {
            format!("unable to find or create field {path:?} in replacement target")
        } else {
            format!("unable to find field {path:?} in replacement target")
        };
        let count = each_match(doc, &split_path(path), create, &mut |node| {
            set_field(node, value, target.options.as_ref())
        })
        .context(error.clone())?;
        if count == 0 {
            bail!(error);
        }
    }
    Ok(())
}

/// `SetAnnotations`, which the build runs on every resource.
fn stringify_annotations(doc: &mut Value) {
    let annotations = doc
        .get_mut("metadata")
        .and_then(|m| m.get_mut("annotations"))
        .and_then(Value::as_mapping_mut);
    for (_, value) in annotations.into_iter().flatten() {
        if !value.is_string() {
            *value = Value::String(text(value));
        }
    }
}

/// `replacement.Filter.Filter`.
pub(super) fn apply(
    replacements: &[Replacement],
    docs: &mut [Value],
    histories: &[History],
) -> Result<()> {
    for replacement in replacements {
        let (true, Some(targets)) = (
            replacement.source.is_some() || replacement.source_value.is_some(),
            &replacement.targets,
        ) else {
            bail!("replacements must specify a source and at least one target");
        };
        let value = source_value(docs, histories, replacement)?;
        for target in targets {
            let Some(select) = &target.select else {
                bail!("target must specify resources to select");
            };
            'docs: for (doc, history) in docs.iter_mut().zip(histories) {
                if !select.matches_labels_and_annotations(doc)? {
                    continue;
                }
                for reject in &target.reject {
                    if reject.has_label_or_annotation_selector()
                        && reject.matches_labels_and_annotations(doc)?
                    {
                        continue 'docs;
                    }
                }
                let rejected = target
                    .reject
                    .iter()
                    .filter(|r| r.id().iter().any(|f| !f.is_empty()))
                    .any(|r| selected(doc, history, r.id()));
                if !rejected && selected(doc, history, select.id()) {
                    copy_value(doc, &value, target)?;
                    stringify_annotations(doc);
                }
            }
        }
    }
    docs.iter_mut().for_each(unmark);
    Ok(())
}
