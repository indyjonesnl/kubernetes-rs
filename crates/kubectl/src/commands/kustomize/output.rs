//! What `Kustomizer.Run` does with the accumulated resources: `IgnoreLocal`,
//! `applySortOrder`, `AsYaml`, and the objects the loader and `ResMap.Append`
//! reject. Paths below are under vendor/sigs.k8s.io/kustomize/.

use anyhow::{bail, Result};
use regex::Regex;
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_yaml::{Mapping, Value};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;
use std::sync::LazyLock;

/// `konfig.IgnoredByKustomizeAnnotation`.
const LOCAL_CONFIG: &str = "config.kubernetes.io/local-config";

/// `defaultOrderFirst` (api/internal/builtins/SortOrderTransformer.go).
const ORDER_FIRST: [&str; 22] = [
    "Namespace",
    "ResourceQuota",
    "StorageClass",
    "CustomResourceDefinition",
    "ServiceAccount",
    "PodSecurityPolicy",
    "Role",
    "ClusterRole",
    "RoleBinding",
    "ClusterRoleBinding",
    "ConfigMap",
    "Secret",
    "Endpoints",
    "Service",
    "LimitRange",
    "PriorityClass",
    "PersistentVolume",
    "PersistentVolumeClaim",
    "Deployment",
    "StatefulSet",
    "CronJob",
    "PodDisruptionBudget",
];

/// `defaultOrderLast`.
const ORDER_LAST: [&str; 2] = [
    "MutatingWebhookConfiguration",
    "ValidatingWebhookConfiguration",
];

/// The cluster-scoped types of `precomputedIsNamespaceScoped`
/// (kyaml/openapi/openapi.go), as (apiVersion, kind). `IsNamespaceScoped` is
/// keyed by both; a type it does not know counts as namespaced.
const CLUSTER_SCOPED: [(&str, &str); 36] = [
    (
        "admissionregistration.k8s.io/v1",
        "MutatingWebhookConfiguration",
    ),
    (
        "admissionregistration.k8s.io/v1",
        "ValidatingWebhookConfiguration",
    ),
    (
        "admissionregistration.k8s.io/v1beta1",
        "MutatingWebhookConfiguration",
    ),
    (
        "admissionregistration.k8s.io/v1beta1",
        "ValidatingWebhookConfiguration",
    ),
    ("apiextensions.k8s.io/v1", "CustomResourceDefinition"),
    ("apiextensions.k8s.io/v1beta1", "CustomResourceDefinition"),
    ("apiregistration.k8s.io/v1", "APIService"),
    ("apiregistration.k8s.io/v1beta1", "APIService"),
    ("certificates.k8s.io/v1", "CertificateSigningRequest"),
    ("certificates.k8s.io/v1beta1", "CertificateSigningRequest"),
    ("flowcontrol.apiserver.k8s.io/v1beta1", "FlowSchema"),
    (
        "flowcontrol.apiserver.k8s.io/v1beta1",
        "PriorityLevelConfiguration",
    ),
    ("networking.k8s.io/v1", "IngressClass"),
    ("networking.k8s.io/v1beta1", "IngressClass"),
    ("node.k8s.io/v1", "RuntimeClass"),
    ("node.k8s.io/v1beta1", "RuntimeClass"),
    ("policy/v1beta1", "PodSecurityPolicy"),
    ("rbac.authorization.k8s.io/v1", "ClusterRole"),
    ("rbac.authorization.k8s.io/v1", "ClusterRoleBinding"),
    ("rbac.authorization.k8s.io/v1beta1", "ClusterRole"),
    ("rbac.authorization.k8s.io/v1beta1", "ClusterRoleBinding"),
    ("scheduling.k8s.io/v1", "PriorityClass"),
    ("scheduling.k8s.io/v1beta1", "PriorityClass"),
    ("storage.k8s.io/v1", "CSIDriver"),
    ("storage.k8s.io/v1", "CSINode"),
    ("storage.k8s.io/v1", "StorageClass"),
    ("storage.k8s.io/v1", "VolumeAttachment"),
    ("storage.k8s.io/v1beta1", "CSIDriver"),
    ("storage.k8s.io/v1beta1", "CSINode"),
    ("storage.k8s.io/v1beta1", "StorageClass"),
    ("storage.k8s.io/v1beta1", "VolumeAttachment"),
    ("v1", "ComponentStatus"),
    ("v1", "Namespace"),
    ("v1", "Node"),
    ("v1", "NodeProxyOptions"),
    ("v1", "PersistentVolume"),
];

/// `types.SortOptions` (api/types/sortoptions.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct SortOptions {
    order: Option<String>,
    legacy_sort_options: Option<LegacySortOptions>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct LegacySortOptions {
    order_first: Option<Vec<String>>,
    order_last: Option<Vec<String>>,
}

pub(super) fn decode_sort_options(value: Option<&Value>) -> Result<Option<SortOptions>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            // `DisallowUnknownFields`, in its own words.
            let legacy = v.get("legacySortOptions");
            unknown_field(Some(v), &["order", "legacySortOptions"])?;
            unknown_field(legacy, &["orderFirst", "orderLast"])?;
            serde_yaml::from_value(v.clone())
                .map(Some)
                .map_err(|e| anyhow::anyhow!("invalid Kustomization: sortOptions: {e}"))
        }
    }
}

fn unknown_field(value: Option<&Value>, known: &[&str]) -> Result<()> {
    let keys = value.and_then(Value::as_mapping).into_iter().flatten();
    for key in keys.filter_map(|(key, _)| key.as_str()) {
        if !known.contains(&key) {
            bail!("invalid Kustomization: json: unknown field \"{key}\"");
        }
    }
    Ok(())
}

/// `resid.TotallyNotANamespace`.
const NOT_A_NAMESPACE: &str = "_non_namespaceable_";

/// The `group/version`, kind, name and namespace of an object.
struct Id<'a> {
    api_version: &'a str,
    group: &'a str,
    version: &'a str,
    kind: &'a str,
    name: String,
    namespace: String,
}

fn id(doc: &Value) -> Id<'_> {
    let api_version = doc
        .get("apiVersion")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
    let meta = doc.get("metadata");
    // `ResourceMeta` decodes both into strings, so any scalar is its text.
    let field = |name: &str| match meta.and_then(|m| m.get(name)) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    };
    Id {
        api_version,
        group,
        version,
        kind: doc.get("kind").and_then(Value::as_str).unwrap_or_default(),
        name: field("name"),
        namespace: field("namespace"),
    }
}

fn or<'a>(value: &'a str, empty: &'a str) -> &'a str {
    if value.is_empty() {
        empty
    } else {
        value
    }
}

impl Id<'_> {
    /// `Gvk.String`.
    fn gvk(&self) -> String {
        format!(
            "{}.{}.{}",
            or(self.kind, "[noKind]"),
            or(self.version, "[noVer]"),
            or(self.group, "[noGrp]")
        )
    }

    /// `ResId.EffectiveNamespace`. A type the table does not know is namespaced,
    /// also when its CRD is among the resources: upstream learns other scopes
    /// only from the `openapi` field, which the native build rejects.
    fn effective_namespace(&self) -> &str {
        if CLUSTER_SCOPED.contains(&(self.api_version, self.kind)) {
            NOT_A_NAMESPACE
        } else {
            or(&self.namespace, "default")
        }
    }
}

/// `Factory.dropBadNodes`: `GetValidatedMetadata`.
pub(super) fn validate(doc: &Value) -> Result<()> {
    let id = id(doc);
    let object = || serde_json::to_string(doc).unwrap_or_default();
    if id.kind.is_empty() {
        bail!("missing kind in object {}", object());
    }
    if !id.kind.ends_with("List") && id.name.is_empty() {
        bail!("missing metadata.name in object {}", object());
    }
    Ok(())
}

/// `resWrangler.Append`: no two resources with the same `ResId`.
pub(super) fn reject_duplicates(docs: &[Value]) -> Result<()> {
    let mut seen = HashSet::new();
    for doc in docs {
        let id = id(doc);
        let namespace = id.effective_namespace().to_string();
        if !seen.insert((id.gvk(), id.name.clone(), namespace)) {
            bail!(
                "may not add resource with an already registered id: {}/{}.{}",
                id.gvk(),
                or(&id.name, "[noName]"),
                or(&id.namespace, "[noNs]")
            );
        }
    }
    Ok(())
}

/// Reads a document again, shaped like its parsed value, with every scalar as
/// its source text.
struct Text<'a>(&'a Value);

impl<'de> DeserializeSeed<'de> for Text<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        match self.0 {
            Value::Mapping(map) => d.deserialize_map(TextMap(map)),
            Value::Sequence(seq) => d.deserialize_seq(TextSeq(seq)),
            Value::Tagged(tagged) => Text(&tagged.value).deserialize(d),
            _ => String::deserialize(d).map(Value::String),
        }
    }
}

struct TextMap<'a>(&'a Mapping);

impl<'de> Visitor<'de> for TextMap<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("the parsed mapping")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Mapping::new();
        // The parsed mapping keeps the document's order.
        for value in self.0.values() {
            let Some(key) = map.next_key::<String>()? else {
                break;
            };
            out.insert(Value::String(key), map.next_value_seed(Text(value))?);
        }
        Ok(Value::Mapping(out))
    }
}

struct TextSeq<'a>(&'a [Value]);

impl<'de> Visitor<'de> for TextSeq<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("the parsed sequence")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut out = Vec::new();
        for value in self.0 {
            let Some(text) = seq.next_element_seed(Text(value))? else {
                break;
            };
            out.push(text);
        }
        Ok(Value::Sequence(out))
    }
}

/// The objects of `text`, list items included, as `Text` with merge keys
/// expanded. A document with a key that is no scalar is left out.
fn source_texts(text: &str) -> Vec<Value> {
    let mut queue: Vec<Value> = serde_yaml::Deserializer::from_str(text)
        .zip(serde_yaml::Deserializer::from_str(text))
        .filter_map(|(parsed, again)| {
            let parsed = Value::deserialize(parsed).ok()?;
            let mut source = Text(&parsed).deserialize(again).ok()?;
            source.apply_merge().ok()?;
            Some(source)
        })
        .collect();
    let mut objects = Vec::new();
    while let Some(object) = queue.pop() {
        if let Some(Value::Sequence(items)) = object.get("items") {
            queue.extend(items.iter().cloned());
        }
        objects.push(object);
    }
    objects
}

/// `yaml.merge`: the `<<` keys of every mapping are expanded, a key of the
/// mapping itself winning over a merged one.
pub(super) fn expand_merge_keys(docs: &mut [Value]) -> Result<()> {
    docs.iter_mut()
        .try_for_each(|doc| doc.apply_merge().map_err(Into::into))
}

/// `RNode.SetAnnotations` (kyaml/yaml/rnode.go), which the build runs on every
/// resource: each value is a string holding the scalar's text (`GetValue`, so
/// `TRUE` is not `true`; empty for a list or mapping), and an empty map is
/// removed. Puts that text back into the objects read from `text`.
pub(super) fn stringify_annotations(text: &str, docs: &mut [Value]) {
    let sources = source_texts(text);
    for doc in docs.iter_mut() {
        let id = id(doc);
        let source = sources.iter().find(|source| {
            // A null is read as its text.
            let same = |value: &str, path: &[&str]| {
                let text = path
                    .iter()
                    .try_fold(*source, |v, key| v.get(*key))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                value == text || (value.is_empty() && matches!(text, "~" | "null"))
            };
            same(id.api_version, &["apiVersion"])
                && same(id.kind, &["kind"])
                && same(&id.name, &["metadata", "name"])
                && same(&id.namespace, &["metadata", "namespace"])
        });
        let texts = source
            .and_then(|s| s.get("metadata"))
            .and_then(|m| m.get("annotations"));
        let Value::Mapping(doc) = doc else { continue };
        // Writing the annotations creates `metadata`.
        let metadata = doc.entry("metadata".into()).or_insert(Value::Null);
        if metadata.is_null() {
            *metadata = Value::Mapping(Default::default());
        }
        let Value::Mapping(metadata) = metadata else {
            continue;
        };
        match metadata.get_mut("annotations") {
            Some(Value::Mapping(annotations)) if !annotations.is_empty() => {
                for (key, value) in annotations.iter_mut() {
                    let source = key.as_str().and_then(|k| texts?.get(k));
                    let text = match (source.and_then(Value::as_str), &*value) {
                        (_, Value::Sequence(_) | Value::Mapping(_)) => String::new(),
                        (Some(text), _) => text.to_string(),
                        // The document could not be read as text.
                        (None, Value::String(s)) => s.clone(),
                        (None, Value::Bool(b)) => b.to_string(),
                        (None, Value::Number(n)) => n.to_string(),
                        (None, _) => String::new(),
                    };
                    *value = Value::String(text);
                }
            }
            Some(_) => {
                metadata.remove("annotations");
            }
            None => {}
        }
    }
}

/// `KustTarget.IgnoreLocal` (`Factory.DropLocalNodes`). Only the root target
/// runs it, after accumulation: a local object still counts in
/// `reject_duplicates`.
pub(super) fn drop_local(docs: &mut Vec<Value>) {
    docs.retain(|doc| {
        doc.get("metadata")
            .and_then(|m| m.get("annotations"))
            .and_then(|a| a.get(LOCAL_CONFIG))
            .is_none_or(|value| value.as_str() == Some("false"))
    });
}

/// `SortOrderTransformerPlugin.Transform`; without `sortOptions`, kubectl asks
/// for the legacy order (`ReorderOptionLegacy`).
pub(super) fn sort(docs: &mut [Value], options: Option<&SortOptions>) -> Result<()> {
    let mut first: Vec<&str> = ORDER_FIRST.to_vec();
    let mut last: Vec<&str> = ORDER_LAST.to_vec();
    if let Some(options) = options {
        let legacy = options.legacy_sort_options.as_ref();
        match options.order.as_deref().unwrap_or_default() {
            "legacy" => {}
            "fifo" if legacy.is_none() => return Ok(()),
            "fifo" => bail!("the field 'sortOptions.legacySortOptions' is set but the selected sort order is 'fifo', not 'legacy'"),
            _ => bail!("the field 'sortOptions.order' must be one of [fifo, legacy]"),
        }
        if let Some(legacy) = legacy {
            first = legacy
                .order_first
                .iter()
                .flatten()
                .map(String::as_str)
                .collect();
            last = legacy
                .order_last
                .iter()
                .flatten()
                .map(String::as_str)
                .collect();
        }
    }
    sort_by_kind(docs, &first, &last);
    Ok(())
}

/// `Writer.WriteIndividualFiles` (kustomize/v5/commands/build/writer.go): the
/// file name of every object, `[namespace_]group_version_kind_name.yaml`. The
/// namespace is part of it when the namespaced objects have more than one.
pub(super) fn individual_files(docs: &[Value]) -> Vec<(String, &Value)> {
    // `TotallyNotANamespace` marks the cluster-scoped ones.
    let namespaces: HashSet<String> = docs
        .iter()
        .map(|d| id(d).effective_namespace().to_string())
        .filter(|n| n != NOT_A_NAMESPACE)
        .collect();
    docs.iter()
        .map(|doc| {
            let id = id(doc);
            let namespace = id.effective_namespace();
            let gvk: Vec<&str> = [id.group, id.version, id.kind]
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect();
            let mut name = format!("{}_{}.yaml", gvk.join("_"), id.name).to_lowercase();
            if namespaces.len() > 1 && namespace != NOT_A_NAMESPACE {
                name = format!("{}_{name}", namespace.to_lowercase());
            }
            (name, doc)
        })
        .collect()
}

/// `legacyIDSorter`.
fn sort_by_kind(docs: &mut [Value], first: &[&str], last: &[&str]) {
    let rank = |kind: &str| -> isize {
        if let Some(i) = last.iter().rposition(|k| *k == kind) {
            i as isize + 1
        } else if let Some(i) = first.iter().rposition(|k| *k == kind) {
            i as isize - first.len() as isize
        } else {
            0
        }
    };
    // `legacyGVKSortString`.
    let gvk = |id: &Id| {
        format!(
            "{}_{}_{}",
            or(id.group, "~G"),
            or(id.version, "~V"),
            or(id.kind, "~K")
        )
    };
    docs.sort_by(|a, b| {
        let (a, b) = (id(a), id(b));
        if (a.group, a.version, a.kind) != (b.group, b.version, b.kind) {
            let by_rank = rank(a.kind).cmp(&rank(b.kind));
            let by_gvk = gvk(&a).cmp(&gvk(&b));
            let reversed = a.kind == "Namespace"
                && b.kind == "Namespace"
                && (a.group.is_empty() || b.group.is_empty());
            return by_rank.then(if reversed { by_gvk.reverse() } else { by_gvk });
        }
        // `legacyResIDSortString`.
        let key = |id: &Id| format!("{}|{}", or(&id.namespace, "~X"), or(&id.name, "~N"));
        key(&a).cmp(&key(&b))
    });
}

/// A Unicode general category, as Go's `unicode` package tests it.
struct Category(LazyLock<Regex>);

impl Category {
    fn has(&self, c: char) -> bool {
        self.0.is_match(c.encode_utf8(&mut [0; 4]))
    }
}

/// `unicode.IsLetter`.
static LETTER: Category = Category(LazyLock::new(|| Regex::new(r"^\p{L}$").unwrap()));
/// `unicode.IsDigit`.
static DIGIT: Category = Category(LazyLock::new(|| Regex::new(r"^\p{Nd}$").unwrap()));

/// `keyList.Less` (go.yaml.in/yaml/v2/sorter.go) on two string keys: letters
/// after other characters, and runs of digits by their value.
fn go_key_order(a: &str, b: &str) -> Ordering {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    for i in 0..a.len().min(b.len()) {
        if a[i] == b[i] {
            continue;
        }
        match (LETTER.has(a[i]), LETTER.has(b[i])) {
            (true, true) => return a[i].cmp(&b[i]),
            (true, false) => return Ordering::Greater,
            (false, true) => return Ordering::Less,
            (false, false) => {}
        }
        // A leading zero counts only after a non-zero digit.
        let zero = (a[i] == '0' || b[i] == '0')
            && a[..i]
                .iter()
                .rev()
                .take_while(|c| DIGIT.has(**c))
                .any(|c| *c != '0');
        let number = |s: &[char]| {
            let digits = s[i..].iter().take_while(|c| DIGIT.has(**c));
            digits.fold((i64::from(zero), 0usize), |(n, len), c| {
                // `int64(r - '0')`, for digits of any script.
                let d = i64::from(u32::from(*c)) - i64::from(b'0');
                (n.wrapping_mul(10).wrapping_add(d), len + 1)
            })
        };
        return number(&a).cmp(&number(&b)).then(a[i].cmp(&b[i]));
    }
    a.len().cmp(&b.len())
}

/// The keys of `AsYaml`. `RNode.MarshalJSON` (kyaml/yaml/rnode.go) decodes into
/// `map[string]interface{}`, so a key of the object itself is taken as text,
/// while a nested mapping with any other key becomes a `map[interface{}]`
/// that JSON cannot encode. `JSONToYAML` then only sorts strings.
pub(super) fn sort_keys(doc: &mut Value) -> Result<()> {
    if let Value::Mapping(map) = doc {
        *map = std::mem::take(map)
            .into_iter()
            .filter_map(|(key, value)| match key {
                Value::Number(n) => Some((Value::String(n.to_string()), value)),
                Value::Bool(b) => Some((Value::String(b.to_string()), value)),
                // A null key does not decode into a string: the entry is lost.
                Value::Null => None,
                key => Some((key, value)),
            })
            .collect();
    }
    sort_string_keys(doc)
}

fn sort_string_keys(value: &mut Value) -> Result<()> {
    match value {
        Value::Mapping(map) => {
            let mut entries = std::mem::take(map)
                .into_iter()
                .map(|(key, value)| match key {
                    Value::String(key) => Ok((key, value)),
                    _ => bail!("json: unsupported type: map[interface {{}}]interface {{}}"),
                })
                .collect::<Result<Vec<_>>>()?;
            // `keyList.Less` is not transitive ("a1b2" < "a9" < "a10" <
            // "a1b2"), which `slice::sort_by` may panic on. Insertion sort is
            // what Go's `sort.Sort` runs on up to 12 keys; above that upstream's
            // order for such keys follows its random map iteration.
            for i in 1..entries.len() {
                let mut j = i;
                while j > 0 && go_key_order(&entries[j].0, &entries[j - 1].0).is_lt() {
                    entries.swap(j, j - 1);
                    j -= 1;
                }
            }
            for (key, mut child) in entries {
                sort_string_keys(&mut child)?;
                map.insert(Value::String(key), child);
            }
        }
        Value::Sequence(items) => items.iter_mut().try_for_each(sort_string_keys)?,
        _ => {}
    }
    Ok(())
}
