//! `configMapGenerator`, `secretGenerator` and `generatorOptions`. Paths below
//! are under vendor/sigs.k8s.io/kustomize/.

use super::nameref::History;
use super::output;
use super::transformers::null_default;
use crate::commands::cp::go_clean;
use crate::commands::create_sources::{encode_hash, go_marshal, parse_file_source};
use anyhow::{anyhow, bail, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use serde_yaml::{Mapping, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Kustomization fields this module implements.
pub(super) const FIELDS: [&str; 3] = ["configMapGenerator", "secretGenerator", "generatorOptions"];

/// `types.GeneratorOptions` (api/types/generatoroptions.go).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Options {
    #[serde(deserialize_with = "null_default")]
    labels: BTreeMap<String, String>,
    #[serde(deserialize_with = "null_default")]
    annotations: BTreeMap<String, String>,
    #[serde(deserialize_with = "null_default")]
    disable_name_suffix_hash: bool,
    #[serde(deserialize_with = "null_default")]
    immutable: bool,
}

impl Options {
    /// `MergeGlobalOptionsIntoLocal`: the generator's own entries win.
    fn merge_global(&mut self, global: &Options) {
        for (mine, theirs) in [
            (&mut self.labels, &global.labels),
            (&mut self.annotations, &global.annotations),
        ] {
            for (key, value) in theirs {
                mine.entry(key.clone()).or_insert_with(|| value.clone());
            }
        }
        self.disable_name_suffix_hash |= global.disable_name_suffix_hash;
        self.immutable |= global.immutable;
    }
}

/// `types.ConfigMapArgs` (api/types/generatorargs.go, kvpairsources.go).
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ConfigMapArgs {
    #[serde(deserialize_with = "null_default")]
    namespace: String,
    #[serde(deserialize_with = "null_default")]
    name: String,
    #[serde(deserialize_with = "null_default")]
    behavior: String,
    #[serde(deserialize_with = "null_default")]
    literals: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    files: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    envs: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    env: String,
    #[serde(deserialize_with = "null_default")]
    options: Options,
}

/// `types.SecretArgs`: the same fields and `type`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SecretArgs {
    #[serde(deserialize_with = "null_default")]
    namespace: String,
    #[serde(deserialize_with = "null_default")]
    name: String,
    #[serde(deserialize_with = "null_default")]
    behavior: String,
    #[serde(deserialize_with = "null_default")]
    literals: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    files: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    envs: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    env: String,
    #[serde(deserialize_with = "null_default")]
    options: Options,
    #[serde(rename = "type", deserialize_with = "null_default")]
    type_: String,
}

/// `types.GenerationBehavior`; anything else is "unspecified", which creates.
#[derive(Clone, Copy, PartialEq)]
enum Behavior {
    Create,
    Replace,
    Merge,
}

impl Behavior {
    fn new(s: &str) -> Self {
        match s {
            "replace" => Self::Replace,
            "merge" => Self::Merge,
            _ => Self::Create,
        }
    }
}

/// One generator of either kind, with the global options merged in.
#[derive(Debug)]
struct Generator {
    /// The `type` of a Secret; `None` generates a ConfigMap.
    secret_type: Option<String>,
    args: ConfigMapArgs,
}

/// The generator fields of one kustomization file.
#[derive(Debug, Default)]
pub(super) struct Generators {
    generators: Vec<Generator>,
    /// Whether any field is non-nil for `Kustomization.CheckEmpty`.
    pub(super) non_empty: bool,
}

fn decode<T: Default + serde::de::DeserializeOwned>(map: &Mapping, name: &str) -> Result<T> {
    match map.get(name) {
        None | Some(Value::Null) => Ok(T::default()),
        Some(v) => serde_yaml::from_value(v.clone())
            .map_err(|e| anyhow!("invalid Kustomization: {name}: {e}")),
    }
}

impl Generators {
    /// In the order of `configureBuiltinGenerators`
    /// (api/internal/target/kusttarget_configplugin.go): ConfigMaps first.
    pub(super) fn decode(map: &Mapping) -> Result<Self> {
        let global: Options = decode(map, "generatorOptions")?;
        let config_maps: Vec<ConfigMapArgs> = decode(map, "configMapGenerator")?;
        let secrets: Vec<SecretArgs> = decode(map, "secretGenerator")?;
        let secrets = secrets.into_iter().map(|s| Generator {
            secret_type: Some(if s.type_.is_empty() {
                "Opaque".to_string()
            } else {
                s.type_
            }),
            args: ConfigMapArgs {
                namespace: s.namespace,
                name: s.name,
                behavior: s.behavior,
                literals: s.literals,
                files: s.files,
                envs: s.envs,
                env: s.env,
                options: s.options,
            },
        });
        let mut generators: Vec<Generator> = config_maps
            .into_iter()
            .map(|args| Generator {
                secret_type: None,
                args,
            })
            .chain(secrets)
            .collect();
        for generator in &mut generators {
            generator.args.options.merge_global(&global);
            // `FixKustomization`: the deprecated `env` is one more of `envs`.
            let env = std::mem::take(&mut generator.args.env);
            if !env.is_empty() {
                generator.args.envs.push(env);
            }
        }
        Ok(Self {
            generators,
            non_empty: FIELDS
                .iter()
                .any(|f| map.get(*f).is_some_and(|v| !v.is_null())),
        })
    }

    /// `KustTarget.runGenerators`: generate, and absorb into what was
    /// accumulated.
    pub(super) fn run(
        &self,
        docs: &mut Vec<Value>,
        histories: &mut Vec<History>,
        root: &Path,
        root_only: bool,
    ) -> Result<()> {
        let loader = Loader { root, root_only };
        for generator in &self.generators {
            let doc = generator.generate(&loader)?;
            absorb(docs, histories, doc, &generator.args)?;
        }
        Ok(())
    }
}

/// `FileLoader.Load` for a local file (api/internal/loader/fileloader.go).
pub(super) struct Loader<'a> {
    pub(super) root: &'a Path,
    pub(super) root_only: bool,
}

impl Loader<'_> {
    pub(super) fn load(&self, path: &str) -> Result<Vec<u8>> {
        if path.contains("://") {
            bail!("remote file {path:?} is not supported");
        }
        // `filepath.Join` cleans lexically: `a/` and `missing/../a` are `a`.
        let joined = PathBuf::from(go_clean(&self.root.join(path).to_string_lossy()));
        let resolved = std::fs::canonicalize(&joined)
            .with_context(|| format!("evalsymlink failure on '{}'", joined.display()))?;
        // `RestrictionRootOnly` (api/internal/loader/loadrestrictions.go). A
        // directory is not iterated, whatever `KvPairSources.FileSources`
        // (api/types/kvpairsources.go) says: `keyValuesFromFileSources`
        // (api/kv/kv.go) loads each source as one file.
        if self.root_only && resolved.is_dir() {
            bail!("'{}' must resolve to a file", joined.display());
        }
        if self.root_only && !resolved.starts_with(self.root) {
            bail!(
                "security; file '{}' is not in or below '{}'",
                joined.display(),
                self.root.display()
            );
        }
        std::fs::read(&resolved).with_context(|| format!("failed to read {}", joined.display()))
    }
}

impl Generator {
    /// `kv.loader.Load` (api/kv/kv.go): env files, then literals, then files.
    /// No key is validated: `FieldValidator` (api/internal/validate/
    /// fieldvalidator.go), which `krusty` uses, returns nil from
    /// `IsEnvVarName` and `ErrIfInvalidKey`.
    fn pairs(&self, loader: &Loader) -> Result<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::new();
        // Go's `%v` of a `[]string`.
        let list = |sources: &[String]| format!("[{}]", sources.join(" "));
        let args = &self.args;
        args.envs
            .iter()
            .try_for_each(|path| env_pairs(&loader.load(path)?, &mut out))
            .with_context(|| format!("env source files: {}", list(&args.envs)))?;
        for source in &args.literals {
            out.push(
                literal_pair(source)
                    .with_context(|| format!("literal sources {}", list(&args.literals)))?,
            );
        }
        for source in &args.files {
            let pair = file_source(source).and_then(|(key, path)| Ok((key, loader.load(&path)?)));
            out.push(pair.with_context(|| format!("file sources: {}", list(&args.files)))?);
        }
        Ok(out)
    }

    /// `MakeConfigMap` / `MakeSecret` (api/internal/generators/).
    fn generate(&self, loader: &Loader) -> Result<Value> {
        let name = &self.args.name;
        if name.is_empty() {
            bail!("a configmap must have a name");
        }
        let mut data = BTreeMap::new();
        for (key, value) in self.pairs(loader).context("loading KV pairs")? {
            if data.insert(key.clone(), value).is_some() {
                bail!("configmap {name} illegally repeats the key `{key}`");
            }
        }
        let mut doc = Mapping::new();
        doc.insert("apiVersion".into(), "v1".into());
        let mut metadata = Mapping::new();
        metadata.insert("name".into(), name.as_str().into());
        if !self.args.namespace.is_empty() {
            metadata.insert("namespace".into(), self.args.namespace.as_str().into());
        }
        let options = &self.args.options;
        for (field, entries) in [
            ("labels", &options.labels),
            ("annotations", &options.annotations),
        ] {
            if !entries.is_empty() {
                metadata.insert(field.into(), string_map(entries.clone()));
            }
        }
        match &self.secret_type {
            Some(secret_type) => {
                doc.insert("kind".into(), "Secret".into());
                doc.insert("type".into(), secret_type.as_str().into());
                // `LoadMapIntoSecretData` creates `data` even with no keys.
                let data = data.into_iter().map(|(k, v)| (k, wrapped_base64(&v)));
                doc.insert("data".into(), string_map(data.collect()));
            }
            None => {
                doc.insert("kind".into(), "ConfigMap".into());
                // `LoadMapIntoConfigMapData`: what is not UTF-8 is binaryData.
                let mut text = BTreeMap::new();
                let mut binary = BTreeMap::new();
                for (key, value) in data {
                    match String::from_utf8(value) {
                        Ok(value) => text.insert(key, value),
                        Err(e) => binary.insert(key, wrapped_base64(e.as_bytes())),
                    };
                }
                for (field, entries) in [("data", text), ("binaryData", binary)] {
                    if !entries.is_empty() {
                        doc.insert(field.into(), string_map(entries));
                    }
                }
            }
        }
        doc.insert("metadata".into(), Value::Mapping(metadata));
        if options.immutable {
            doc.insert("immutable".into(), true.into());
        }
        Ok(Value::Mapping(doc))
    }
}

fn string_map(entries: BTreeMap<String, String>) -> Value {
    Value::Mapping(
        entries
            .into_iter()
            .map(|(k, v)| (Value::from(k), Value::from(v)))
            .collect(),
    )
}

/// `encodeBase64` (kyaml/yaml/datamap.go): from 70 characters on, every line
/// of 70 ends in a newline.
fn wrapped_base64(value: &[u8]) -> String {
    let encoded = STANDARD.encode(value);
    if encoded.len() < 70 {
        return encoded;
    }
    encoded
        .as_bytes()
        .chunks(70)
        .flat_map(|line| line.iter().map(|&b| char::from(b)).chain(['\n']))
        .collect()
}

/// `keyValuesFromLines`: a line with no `=` has the empty value.
fn env_pairs(content: &[u8], out: &mut Vec<(String, Vec<u8>)>) -> Result<()> {
    for (number, line) in content.split(|b| *b == b'\n').enumerate() {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let mut line = std::str::from_utf8(line)
            .map_err(|_| anyhow!("line {number} has invalid utf8 bytes"))?;
        if number == 0 {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
        }
        let line = line.trim_start();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line.split_once('=').unwrap_or((line, ""));
        if !key.is_empty() {
            out.push((key.to_string(), value.as_bytes().to_vec()));
        }
    }
    Ok(())
}

/// `parseLiteralSource` and `removeQuotes`.
fn literal_pair(source: &str) -> Result<(String, Vec<u8>)> {
    let (key, value) = source
        .split_once('=')
        .filter(|(key, _)| !key.is_empty())
        .ok_or_else(|| anyhow!("invalid literal source {source}, expected key=value"))?;
    let value = ['"', '\'']
        .iter()
        .find_map(|&q| value.strip_prefix(q)?.strip_suffix(q))
        .unwrap_or(value);
    Ok((key.to_string(), value.as_bytes().to_vec()))
}

/// `generators.ParseFileSource`: kubectl's, with kustomize's messages.
fn file_source(source: &str) -> Result<(String, String)> {
    parse_file_source(source).map_err(|_| match source.split_once('=') {
        Some(("", path)) if !path.contains('=') => {
            anyhow!("missing key name for file path {path:?} in source {source:?}")
        }
        Some((key, "")) => anyhow!("missing file path for key name {key:?} in source {source:?}"),
        _ => anyhow!("source {source:?} key name or file path contains '='"),
    })
}

/// `resWrangler.appendReplaceOrMerge` (api/resmap/reswrangler.go).
fn absorb(
    docs: &mut Vec<Value>,
    histories: &mut Vec<History>,
    mut doc: Value,
    args: &ConfigMapArgs,
) -> Result<()> {
    let behavior = Behavior::new(&args.behavior);
    let hash = !args.options.disable_name_suffix_hash;
    let matches: Vec<usize> = (0..docs.len())
        .filter(|&i| histories[i].any_id_is(&docs[i], &doc))
        .collect();
    let id = output::id_string(&doc);
    let index = match matches.as_slice() {
        [] if behavior == Behavior::Create => {
            let mut history = History::default();
            history.needs_hash = hash;
            docs.push(doc);
            histories.push(history);
            return Ok(());
        }
        [] => bail!("id {id} does not exist; cannot merge or replace"),
        [index] if behavior != Behavior::Create => *index,
        [_] => bail!("id {id} exists; behavior must be merge or replace"),
        _ => bail!("found multiple objects that could accept merge of {id}"),
    };
    inherit(&mut doc, &docs[index], behavior)?;
    // `CopyMergeMetaDataFieldsFrom`: `mergeStringMapsWithBuildAnnotations`
    // takes the build annotations from the old object, then drops the hash one
    // if the new object lacks it, so the suffix is appended only if both ask
    // for it. An object from `resources` never does.
    histories[index].needs_hash &= hash;
    docs[index] = doc;
    Ok(())
}

/// `CopyMergeMetaDataFieldsFrom`, and for `merge` `MergeDataMapFrom` and
/// `MergeBinaryDataMapFrom` (api/resource/resource.go).
fn inherit(new: &mut Value, old: &Value, behavior: Behavior) -> Result<()> {
    let new = new.as_mapping_mut().context("generated object")?;
    if behavior == Behavior::Merge {
        for field in ["data", "binaryData"] {
            merge_under(new, old, field);
        }
    }
    let old_metadata = old.get("metadata");
    let metadata = new
        .get_mut("metadata")
        .and_then(Value::as_mapping_mut)
        .context("generated metadata")?;
    for field in ["labels", "annotations"] {
        if let Some(old_metadata) = old_metadata {
            merge_under(metadata, old_metadata, field);
        }
    }
    for field in ["name", "namespace"] {
        match old_metadata.and_then(|m| m.get(field)) {
            Some(value) => metadata.insert(field.into(), value.clone()),
            None => metadata.remove(field),
        };
    }
    Ok(())
}

/// Add the entries of `old[field]` that `new[field]` does not have.
fn merge_under(new: &mut Mapping, old: &Value, field: &str) {
    let Some(old) = old.get(field).and_then(Value::as_mapping) else {
        return;
    };
    if old.is_empty() {
        return;
    }
    let mut merged = old.clone();
    if let Some(mine) = new.get(field).and_then(Value::as_mapping) {
        for (k, v) in mine {
            merged.insert(k.clone(), v.clone());
        }
    }
    new.insert(field.into(), Value::Mapping(merged));
}

/// `HashTransformerPlugin.Transform` (api/internal/builtins/), with
/// `Hasher.Hash` (api/hasher/hasher.go). Unlike kubectl's `--append-hash` it
/// leaves `immutable` out of the hash.
pub(super) fn add_hashes(docs: &mut [Value], histories: &mut [History]) -> Result<()> {
    for (doc, history) in docs.iter_mut().zip(histories) {
        if !history.needs_hash {
            continue;
        }
        let name = super::nameref::name_of(doc).to_string();
        let json = serde_json::to_value(&*doc)?;
        // A field the object does not have is hashed as "".
        let field = |name: &str| json.get(name).cloned().unwrap_or_else(|| "".into());
        let secret = json["kind"] == "Secret";
        let mut hashed = serde_json::json!({
            "kind": json["kind"],
            // `getNodeValues` looks up "metadata/name" as one field, which no
            // object has, so kustomize never hashes the name.
            "name": "",
            "data": field("data"),
        });
        if secret {
            hashed["type"] = field("type");
        }
        let extra = if secret { "stringData" } else { "binaryData" };
        if json[extra].is_object() {
            hashed[extra] = json[extra].clone();
        }
        history.store_previous_id(doc);
        let hash = encode_hash(&go_marshal(&hashed));
        doc.get_mut("metadata")
            .and_then(Value::as_mapping_mut)
            .context("metadata of a generated object")?
            .insert("name".into(), format!("{name}-{hash}").into());
    }
    Ok(())
}
