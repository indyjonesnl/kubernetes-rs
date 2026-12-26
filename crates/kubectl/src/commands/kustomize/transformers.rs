//! The builtin transformers of `kustomize build`: `namespace`, `namePrefix`,
//! `nameSuffix`, `labels`, `commonLabels`, `commonAnnotations`, `replicas`,
//! `images` and the patches. Paths below are under vendor/sigs.k8s.io/kustomize/.

use super::generators::Loader;
use super::nameref::History;
use super::namespace;
use super::patches::{Patch, Patches};
use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer};
use serde_yaml::{Mapping, Value};
use std::collections::BTreeMap;

/// The deprecation warnings of `Kustomization.CheckDeprecatedFields` for the
/// supported fields (api/types/kustomization.go).
const DEPRECATED_FIELDS: [(&str, &str); 5] = [
    ("bases", "resources"),
    ("commonLabels", "labels"),
    ("imageTags", "images"),
    ("patchesJson6902", "patches"),
    ("patchesStrategicMerge", "patches"),
];

/// Kustomization fields this module implements.
pub(super) const FIELDS: [&str; 12] = [
    "namespace",
    "namePrefix",
    "nameSuffix",
    "commonLabels",
    "labels",
    "commonAnnotations",
    "replicas",
    "images",
    "imageTags",
    "patches",
    "patchesStrategicMerge",
    "patchesJson6902",
];

/// `types.FieldSpec` (api/types/fieldspec.go).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct FieldSpec {
    #[serde(deserialize_with = "null_default")]
    group: String,
    #[serde(deserialize_with = "null_default")]
    version: String,
    #[serde(deserialize_with = "null_default")]
    kind: String,
    #[serde(deserialize_with = "null_default")]
    pub(super) path: String,
    #[serde(deserialize_with = "null_default")]
    create: bool,
}

/// `types.Label` (api/types/labels.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Label {
    #[serde(deserialize_with = "null_default")]
    pairs: BTreeMap<String, Option<String>>,
    #[serde(deserialize_with = "null_default")]
    include_selectors: bool,
    #[serde(deserialize_with = "null_default")]
    include_templates: bool,
    #[serde(deserialize_with = "null_default")]
    fields: Vec<FieldSpec>,
}

/// `types.Image` (api/types/image.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Image {
    #[serde(deserialize_with = "null_default")]
    name: String,
    #[serde(deserialize_with = "null_default")]
    new_name: String,
    #[serde(deserialize_with = "null_default")]
    tag_suffix: String,
    #[serde(deserialize_with = "null_default")]
    new_tag: String,
    #[serde(deserialize_with = "null_default")]
    digest: String,
}

/// `types.Replica` (api/types/replica.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Replica {
    #[serde(deserialize_with = "null_default")]
    name: String,
    #[serde(deserialize_with = "null_default")]
    count: i64,
}

/// `encoding/json` leaves the zero value for an explicit `null`.
pub(super) fn null_default<'de, D, T>(d: D) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// The decoded transformer fields of one kustomization file.
#[derive(Debug, Default)]
pub(super) struct Transformers {
    namespace: String,
    name_prefix: String,
    name_suffix: String,
    common_labels: BTreeMap<String, Option<String>>,
    labels: Vec<Label>,
    common_annotations: BTreeMap<String, Option<String>>,
    replicas: Vec<Replica>,
    images: Vec<Image>,
    patches: Patches,
    /// Whether any field is non-nil for `Kustomization.CheckEmpty`.
    pub(super) non_empty: bool,
}

fn decode<T: Default + serde::de::DeserializeOwned>(map: &Mapping, name: &str) -> Result<T> {
    match map.get(name) {
        None | Some(Value::Null) => Ok(T::default()),
        Some(v) => serde_yaml::from_value(v.clone())
            .map_err(|e| anyhow::anyhow!("invalid Kustomization: {name}: {e}")),
    }
}

impl Transformers {
    /// The transformer part of `Kustomization.Unmarshal` and
    /// `FixKustomization` (api/types/kustomization.go): `imageTags` is
    /// appended to `images`.
    pub(super) fn decode(map: &Mapping) -> Result<Self> {
        let present = |n: &str| map.get(n).is_some_and(|v| !v.is_null());
        let mut images: Vec<Image> = decode(map, "images")?;
        let image_tags: Vec<Image> = decode(map, "imageTags")?;
        let non_empty = [
            "commonLabels",
            "labels",
            "commonAnnotations",
            "replicas",
            "images",
            "patches",
            "patchesStrategicMerge",
            "patchesJson6902",
        ]
        .into_iter()
        .any(present)
            || !image_tags.is_empty();
        images.extend(image_tags);
        let namespace: String = decode(map, "namespace")?;
        let name_prefix: String = decode(map, "namePrefix")?;
        let name_suffix: String = decode(map, "nameSuffix")?;
        let non_empty = non_empty
            || [&namespace, &name_prefix, &name_suffix]
                .iter()
                .any(|s| !s.is_empty());
        Ok(Self {
            namespace,
            name_prefix,
            name_suffix,
            common_labels: decode(map, "commonLabels")?,
            labels: decode(map, "labels")?,
            common_annotations: decode(map, "commonAnnotations")?,
            replicas: decode(map, "replicas")?,
            images,
            patches: Patches {
                // A null entry is the empty string, as yaml decodes it.
                strategic_merge: decode::<Vec<Option<String>>>(map, "patchesStrategicMerge")?
                    .into_iter()
                    .map(Option::unwrap_or_default)
                    .collect(),
                patches: decode::<Vec<Patch>>(map, "patches")?,
                json6902: decode(map, "patchesJson6902")?,
            },
            non_empty,
        })
    }

    /// `KustTarget.runTransformers`, in the order of
    /// `configureBuiltinTransformers`
    /// (api/internal/target/kusttarget_configplugin.go): strategic merge
    /// patches, patches, namespace, prefix, suffix, labels, annotations, JSON
    /// patches, replicas, images. Every transformer is configured before any
    /// runs.
    pub(super) fn apply(
        &self,
        docs: &mut Vec<Value>,
        histories: &mut Vec<History>,
        loader: &Loader,
    ) -> Result<()> {
        let patches = self.patches.strategic_and_patches(loader)?;
        let labels = self.label_transformers()?;
        let json_patches = self.patches.json6902(loader)?;
        for patch in &patches {
            patch.transform(docs, histories)?;
        }
        namespace::transform(docs, histories, &self.namespace)?;
        add_affix(
            docs,
            histories,
            &self.name_prefix,
            History::add_prefix,
            |n| format!("{}{n}", self.name_prefix),
        )?;
        add_affix(
            docs,
            histories,
            &self.name_suffix,
            History::add_suffix,
            |n| format!("{n}{}", self.name_suffix),
        )?;
        for (pairs, specs) in &labels {
            set_entries(docs, pairs, specs)?;
        }
        if !self.common_annotations.is_empty() {
            set_entries(docs, &self.common_annotations, &common_annotation_specs())?;
        }
        for patch in &json_patches {
            patch.transform(docs, histories)?;
        }
        for replica in &self.replicas {
            set_replicas(docs, histories, replica)?;
        }
        for image in &self.images {
            set_image(docs, image)?;
        }
        Ok(())
    }

    /// The `LabelTransformer` configurator: one transformer per `labels`
    /// entry, then one for `commonLabels`.
    #[allow(clippy::type_complexity)]
    fn label_transformers(
        &self,
    ) -> Result<Vec<(&BTreeMap<String, Option<String>>, Vec<FieldSpec>)>> {
        let mut out = Vec::new();
        for label in &self.labels {
            let mut specs = label.fields.clone();
            if label.include_selectors {
                merge_all(&mut specs, common_label_specs())?;
            } else {
                if label.include_templates {
                    merge_all(&mut specs, metadata_label_specs())?;
                }
                merge_all(&mut specs, vec![spec("", "", "", "metadata/labels", true)])?;
            }
            out.push((&label.pairs, specs));
        }
        if !self.common_labels.is_empty() {
            out.push((&self.common_labels, common_label_specs()));
        }
        Ok(out)
    }
}

/// Print the deprecation warnings `KustTarget.Load` writes to stderr.
pub(super) fn warn_deprecated(map: &Mapping) {
    for (old, new) in DEPRECATED_FIELDS {
        if map.get(old).is_some_and(|v| !v.is_null()) {
            eprintln!(
                "# Warning: '{old}' is deprecated. Please use '{new}' instead. Run 'kustomize edit fix' to update your Kustomization automatically."
            );
        }
    }
}

pub(super) fn spec(group: &str, version: &str, kind: &str, path: &str, create: bool) -> FieldSpec {
    FieldSpec {
        group: group.into(),
        version: version.into(),
        kind: kind.into(),
        path: path.into(),
        create,
    }
}

/// `FsSlice.MergeAll` / `MergeOne` (api/types/fieldspec.go).
fn merge_all(into: &mut Vec<FieldSpec>, incoming: Vec<FieldSpec>) -> Result<()> {
    let selected = |have: &str, want: &str| want.is_empty() || have == want;
    for x in incoming {
        let existing = into.iter().find(|s| {
            selected(&s.group, &x.group)
                && selected(&s.version, &x.version)
                && selected(&s.kind, &x.kind)
                && s.path == x.path
        });
        match existing {
            Some(s) if s.create != x.create => anyhow::bail!("conflicting fieldspecs"),
            Some(_) => {}
            None => into.push(x),
        }
    }
    Ok(())
}

/// `metadataLabelsFieldSpecs`
/// (api/internal/konfig/builtinpluginconsts/metadatalabels.go).
fn metadata_label_specs() -> Vec<FieldSpec> {
    const TEMPLATE: &str = "spec/template/metadata/labels";
    vec![
        spec("", "", "", "metadata/labels", true),
        spec("", "v1", "ReplicationController", TEMPLATE, true),
        spec("", "", "Deployment", TEMPLATE, true),
        spec("", "", "ReplicaSet", TEMPLATE, true),
        spec("", "", "DaemonSet", TEMPLATE, true),
        spec("apps", "", "StatefulSet", TEMPLATE, true),
        spec(
            "apps",
            "",
            "StatefulSet",
            "spec/volumeClaimTemplates[]/metadata/labels",
            true,
        ),
        spec("batch", "", "Job", TEMPLATE, true),
        spec(
            "batch",
            "",
            "CronJob",
            "spec/jobTemplate/metadata/labels",
            true,
        ),
        spec(
            "batch",
            "",
            "CronJob",
            "spec/jobTemplate/spec/template/metadata/labels",
            true,
        ),
    ]
}

/// `commonLabelFieldSpecs`
/// (api/internal/konfig/builtinpluginconsts/commonlabels.go).
fn common_label_specs() -> Vec<FieldSpec> {
    const MATCH: &str = "spec/selector/matchLabels";
    let mut out = vec![
        spec("", "v1", "Service", "spec/selector", true),
        spec("", "v1", "ReplicationController", "spec/selector", true),
        spec("", "", "Deployment", MATCH, true),
    ];
    let affinity = |out: &mut Vec<FieldSpec>, kind: &str| {
        for affinity in ["podAffinity", "podAntiAffinity"] {
            for tail in [
                "preferredDuringSchedulingIgnoredDuringExecution/podAffinityTerm",
                "requiredDuringSchedulingIgnoredDuringExecution",
            ] {
                let path = format!(
                    "spec/template/spec/affinity/{affinity}/{tail}/labelSelector/matchLabels"
                );
                out.push(spec("apps", "", kind, &path, false));
            }
        }
        out.push(spec(
            "apps",
            "",
            kind,
            "spec/template/spec/topologySpreadConstraints/labelSelector/matchLabels",
            false,
        ));
    };
    affinity(&mut out, "Deployment");
    out.push(spec("", "", "ReplicaSet", MATCH, true));
    out.push(spec("", "", "DaemonSet", MATCH, true));
    out.push(spec("apps", "", "StatefulSet", MATCH, true));
    affinity(&mut out, "StatefulSet");
    out.extend([
        spec("batch", "", "Job", MATCH, false),
        spec(
            "batch",
            "",
            "CronJob",
            "spec/jobTemplate/spec/selector/matchLabels",
            false,
        ),
        spec("policy", "", "PodDisruptionBudget", MATCH, false),
    ]);
    for path in [
        "spec/podSelector/matchLabels",
        "spec/ingress/from/podSelector/matchLabels",
        "spec/egress/to/podSelector/matchLabels",
    ] {
        out.push(spec("networking.k8s.io", "", "NetworkPolicy", path, false));
    }
    out.extend(metadata_label_specs());
    out
}

/// `commonAnnotationFieldSpecs`
/// (api/internal/konfig/builtinpluginconsts/commonannotations.go).
fn common_annotation_specs() -> Vec<FieldSpec> {
    const TEMPLATE: &str = "spec/template/metadata/annotations";
    vec![
        spec("", "", "", "metadata/annotations", true),
        spec("", "v1", "ReplicationController", TEMPLATE, true),
        spec("", "", "Deployment", TEMPLATE, true),
        spec("", "", "ReplicaSet", TEMPLATE, true),
        spec("", "", "DaemonSet", TEMPLATE, true),
        spec("", "", "StatefulSet", TEMPLATE, true),
        spec("batch", "", "Job", TEMPLATE, true),
        spec(
            "batch",
            "",
            "CronJob",
            "spec/jobTemplate/metadata/annotations",
            true,
        ),
        spec(
            "batch",
            "",
            "CronJob",
            "spec/jobTemplate/spec/template/metadata/annotations",
            true,
        ),
    ]
}

pub(super) fn str_of<'a>(doc: &'a Value, key: &str) -> &'a str {
    doc.get(key).and_then(Value::as_str).unwrap_or("")
}

/// `isMatchGVK` (api/filters/fieldspec/fieldspec.go).
pub(super) fn matches_gvk(spec: &FieldSpec, doc: &Value) -> bool {
    let api_version = str_of(doc, "apiVersion");
    let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
    (spec.kind.is_empty() || spec.kind == str_of(doc, "kind"))
        && (spec.group.is_empty() || spec.group == group)
        && (spec.version.is_empty() || spec.version == version)
}

/// `utils.PathSplitter` (kyaml/utils/pathsplitter.go): `\/` escapes a slash.
fn split_path(path: &str) -> Vec<String> {
    let mut parts = path.split('/').peekable();
    if path.starts_with('/') {
        parts.next();
    }
    let mut out: Vec<String> = Vec::new();
    for part in parts {
        match out.last_mut() {
            Some(last) if last.ends_with('\\') => {
                last.pop();
                last.push('/');
                last.push_str(part);
            }
            _ => out.push(part.to_string()),
        }
    }
    out
}

/// The `CreateKind` of `fieldspec.Filter`.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum CreateKind {
    /// Never create (the image filter).
    None,
    Mapping,
    Scalar,
}

type SetFn<'a> = dyn FnMut(&mut Value) -> Result<()> + 'a;

/// `fieldspec.Filter.filter` and `handleMap`: walk `path`, through every
/// element of each sequence on the way, and call `set` on what it names.
fn walk(
    node: &mut Value,
    path: &[String],
    create: bool,
    kind: CreateKind,
    set: &mut SetFn,
) -> Result<()> {
    let Some((head, rest)) = path.split_first() else {
        return set(node);
    };
    match node {
        Value::Null => Ok(()),
        Value::Sequence(seq) => {
            for element in seq {
                walk(element, path, create, kind, set)?;
            }
            Ok(())
        }
        Value::Mapping(map) => {
            let name = head.strip_suffix("[]").unwrap_or(head);
            let is_sequence = name.len() != head.len();
            if name.is_empty() {
                anyhow::bail!("cannot set or create an empty field name");
            }
            let creating = create && kind != CreateKind::None && !is_sequence;
            if creating && !map.contains_key(name) {
                let value = if rest.is_empty() && kind == CreateKind::Scalar {
                    Value::Null
                } else {
                    Value::Mapping(Mapping::new())
                };
                map.insert(Value::String(name.to_string()), value);
            }
            let Some(field) = map.get_mut(name) else {
                return Ok(());
            };
            // A null field takes the type the path expects.
            if field.is_null() {
                if is_sequence {
                    *field = Value::Sequence(Vec::new());
                } else if creating && !(rest.is_empty() && kind == CreateKind::Scalar) {
                    *field = Value::Mapping(Mapping::new());
                }
            }
            walk(field, rest, create, kind, set)
        }
        _ => anyhow::bail!("expected sequence or mapping node"),
    }
}

/// Apply one field spec to one object, if its GVK matches.
pub(super) fn apply_spec(
    doc: &mut Value,
    spec: &FieldSpec,
    kind: CreateKind,
    set: &mut SetFn,
) -> Result<()> {
    if !matches_gvk(spec, doc) {
        return Ok(());
    }
    let object = format!(
        "{}/{}",
        str_of(doc, "kind"),
        doc.get("metadata").map_or("", |m| str_of(m, "name"))
    );
    walk(doc, &split_path(&spec.path), spec.create, kind, set)
        .with_context(|| format!("considering field '{}' of object {object}", spec.path))
}

/// `labels.Filter` and `annotations.Filter` (api/filters/): set every pair,
/// in key order, in every matching field.
fn set_entries(
    docs: &mut [Value],
    pairs: &BTreeMap<String, Option<String>>,
    specs: &[FieldSpec],
) -> Result<()> {
    for doc in docs {
        for (key, value) in pairs {
            let value = value.clone().unwrap_or_default();
            for spec in specs {
                apply_spec(doc, spec, CreateKind::Mapping, &mut |node| {
                    let Value::Mapping(map) = node else {
                        anyhow::bail!("wrong node kind: expected MappingNode");
                    };
                    map.insert(Value::String(key.clone()), Value::String(value.clone()));
                    Ok(())
                })?;
            }
        }
    }
    Ok(())
}

/// `PrefixTransformerPlugin.Transform` and `SuffixTransformerPlugin.Transform`
/// (api/internal/builtins/) with their one field spec, `metadata/name`.
fn add_affix(
    docs: &mut [Value],
    histories: &mut [History],
    affix: &str,
    record: fn(&mut History, &str),
    rename: impl Fn(&str) -> String,
) -> Result<()> {
    if affix.is_empty() {
        return Ok(());
    }
    // `prefixFieldSpecsToSkip` and `suffixFieldSpecsToSkip`.
    let skip = [
        spec("", "", "CustomResourceDefinition", "", false),
        spec("apiregistration.k8s.io", "", "APIService", "", false),
        spec("", "", "Namespace", "", false),
    ];
    let name = spec("", "", "", "metadata/name", false);
    for (doc, history) in docs.iter_mut().zip(histories) {
        if skip.iter().any(|s| matches_gvk(s, doc)) {
            continue;
        }
        record(history, affix);
        history.store_previous_id(doc);
        apply_spec(doc, &name, CreateKind::Scalar, &mut |node| {
            if let Value::String(s) = node {
                *s = rename(s);
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// `ReplicaCountTransformerPlugin.Transform` with `replicasFieldSpecs`
/// (api/internal/builtins/ReplicaCountTransformer.go).
fn set_replicas(docs: &mut [Value], histories: &[History], replica: &Replica) -> Result<()> {
    // Not the order of builtinpluginconsts/replicas.go: `TransformerConfig.sortFields`
    // (api/internal/plugins/builtinconfig/transformerconfig.go), run on load and
    // on Merge, sorts by `Gvk.IsLessThan` (kyaml/resid/gvk.go), and the no-match
    // error lists them in that order.
    const KINDS: [&str; 4] = [
        "Deployment",
        "StatefulSet",
        "ReplicaSet",
        "ReplicationController",
    ];
    let mut found = false;
    for kind in KINDS {
        let spec = spec("", "", kind, "spec/replicas", true);
        for (doc, history) in docs.iter_mut().zip(histories) {
            if !history.any_name_is(doc, &replica.name) || !matches_gvk(&spec, doc) {
                continue;
            }
            found = true;
            apply_spec(doc, &spec, CreateKind::Scalar, &mut |node| {
                if matches!(node, Value::Mapping(_) | Value::Sequence(_)) {
                    anyhow::bail!("wrong node kind: expected ScalarNode");
                }
                *node = Value::Number(replica.count.into());
                Ok(())
            })?;
        }
    }
    if !found {
        let gvks: Vec<String> = KINDS
            .iter()
            .map(|k| format!("{k}.[noVer].[noGrp]"))
            .collect();
        anyhow::bail!(
            "resource with name {} does not match a config with the following GVK [{}]",
            replica.name,
            gvks.join(" ")
        );
    }
    Ok(())
}

/// `image.Split` (api/internal/image/image.go): name, tag and digest.
fn split_image(image: &str) -> (&str, &str, &str) {
    // A colon before the first slash is a registry port, not a tag.
    let slash = image.find('/').unwrap_or(0);
    let search = &image[slash..];
    let at = search.find('@').map(|i| i + slash);
    let colon = search.find(':').map(|i| i + slash);
    match (colon, at) {
        (None, None) => (image, "", ""),
        (colon, Some(at)) if colon.is_none_or(|c| at < c) => (&image[..at], "", &image[at + 1..]),
        (Some(colon), Some(at)) => (&image[..colon], &image[colon + 1..at], &image[at + 1..]),
        (Some(colon), None) => (&image[..colon], &image[colon + 1..], ""),
        // Covered by the guarded arm above.
        (None, Some(at)) => (&image[..at], "", &image[at + 1..]),
    }
}

/// `imageTagUpdater.SetImageValue` (api/filters/imagetag/updater.go).
fn update_image(node: &mut Value, pattern: &regex::Regex, image: &Image) -> Result<()> {
    let value = match node {
        Value::String(s) => s,
        Value::Mapping(_) | Value::Sequence(_) => {
            anyhow::bail!("wrong node kind: expected ScalarNode")
        }
        _ => return Ok(()),
    };
    if !pattern.is_match(value) {
        return Ok(());
    }
    let (mut name, mut tag, mut digest) = {
        let (n, t, d) = split_image(value);
        (n.to_string(), t.to_string(), d.to_string())
    };
    if !image.new_name.is_empty() {
        name.clone_from(&image.new_name);
    }
    // Overriding tag or digest replaces both original values.
    if !image.new_tag.is_empty() {
        tag.clone_from(&image.new_tag);
        digest.clone_from(&image.digest);
    } else if !image.digest.is_empty() {
        tag.clear();
        digest.clone_from(&image.digest);
    } else if !image.tag_suffix.is_empty() {
        tag.push_str(&image.tag_suffix);
        digest.clear();
    }
    if !tag.is_empty() {
        name = format!("{name}:{tag}");
    }
    if !digest.is_empty() {
        name = format!("{name}@{digest}");
    }
    *value = name;
    Ok(())
}

/// `imagetag.LegacyFilter`'s `findFieldsFilter`: every `containers` and
/// `initContainers` list at any depth (api/filters/imagetag/legacy.go).
fn walk_containers(node: &mut Value, pattern: &regex::Regex, image: &Image) -> Result<()> {
    match node {
        Value::Mapping(map) => {
            for (key, value) in map.iter_mut() {
                walk_containers(value, pattern, image)?;
                if !matches!(key.as_str(), Some("containers" | "initContainers")) {
                    continue;
                }
                if let Value::Sequence(containers) = value {
                    for container in containers {
                        if let Some(field) = container.get_mut("image") {
                            update_image(field, pattern, image)?;
                        }
                    }
                }
            }
        }
        Value::Sequence(seq) => {
            for element in seq {
                walk_containers(element, pattern, image)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// `ImageTagTransformerPlugin.Transform`: the legacy filter, then the
/// `imagesFieldSpecs` one. CustomResourceDefinitions are left alone.
fn set_image(docs: &mut [Value], image: &Image) -> Result<()> {
    // `image.IsImageMatched`: the name is used as a regular expression.
    let pattern = regex::Regex::new(&format!(
        "^{}(:[a-zA-Z0-9_.{{}}-]*)?(@sha256:[a-zA-Z0-9_.{{}}-]*)?$",
        image.name
    ))
    .with_context(|| format!("invalid image name {:?}", image.name))?;
    let specs: Vec<FieldSpec> = ["spec", "spec/template/spec"]
        .iter()
        .flat_map(|root| {
            [
                "containers[]/image",
                "initContainers[]/image",
                "volumes[]/image/reference",
            ]
            .iter()
            .map(move |leaf| spec("", "", "", &format!("{root}/{leaf}"), true))
        })
        .collect();
    for doc in docs.iter_mut() {
        if str_of(doc, "kind") != "CustomResourceDefinition" {
            walk_containers(doc, &pattern, image)?;
        }
    }
    for doc in docs.iter_mut() {
        if str_of(doc, "kind") == "CustomResourceDefinition" {
            continue;
        }
        for spec in &specs {
            apply_spec(doc, spec, CreateKind::None, &mut |node| {
                update_image(node, &pattern, image)
            })?;
        }
    }
    Ok(())
}
