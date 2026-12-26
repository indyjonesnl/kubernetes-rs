use anyhow::{Context, Result};
use serde_yaml::Value;
use std::path::{Path, PathBuf};
use std::process::Command;

mod generators;
mod merge;
mod nameref;
mod namespace;
mod output;
mod patches;
mod replacements;
mod transformers;

/// `konfig.RecognizedKustomizationFileNames()`
/// (vendor/sigs.k8s.io/kustomize/api/konfig/general.go).
pub const KUSTOMIZATION_FILE_NAMES: [&str; 3] =
    ["kustomization.yaml", "kustomization.yml", "Kustomization"];

/// json field names of `types.Kustomization` (api/types/kustomization.go).
const KNOWN_KUSTOMIZATION_FIELDS: [&str; 33] = [
    "metadata",
    "openapi",
    "namePrefix",
    "nameSuffix",
    "namespace",
    "commonLabels",
    "labels",
    "commonAnnotations",
    "patchesStrategicMerge",
    "patchesJson6902",
    "patches",
    "images",
    "imageTags",
    "replacements",
    "replicas",
    "vars",
    "sortOptions",
    "resources",
    "components",
    "crds",
    "bases",
    "configMapGenerator",
    "secretGenerator",
    "helmGlobals",
    "helmCharts",
    "helmChartInflationGenerator",
    "generatorOptions",
    "configurations",
    "generators",
    "transformers",
    "validators",
    "buildMetadata",
    "kind",
];

/// Native `kustomize build` for a subset of `krusty.Kustomizer.Run`
/// (vendor/sigs.k8s.io/kustomize/api/krusty): files and nested kustomization
/// directories are loaded in order, then each level's `configMapGenerator` and
/// `secretGenerator` add to them, its `components` add to and transform the
/// result, and `namespace`, `patchesStrategicMerge`, `patches`, `namePrefix`,
/// `nameSuffix`, `patchesJson6902`, `labels`, `commonLabels`,
/// `commonAnnotations`, `replicas`, `images` and `replacements` transform what
/// it accumulated, and the root then appends the content hashes and fixes the
/// name references. Any other field (`vars`, ...) is rejected instead of being
/// silently ignored, because
/// applying a half-transformed result would be wrong; use an external
/// `kustomize` for those.
pub fn build(dir: &Path) -> Result<Vec<Value>> {
    build_with(dir, &BuildOptions::default())
}

/// The flags of `kustomize build` the native build has
/// (vendor/sigs.k8s.io/kustomize/kustomize/v5/commands/build/build.go).
#[derive(Debug, Default, clap::Args)]
pub struct BuildOptions {
    /// If specified, write output to this path.
    #[arg(short = 'o', long)]
    pub output: Option<String>,

    /// If set to 'LoadRestrictionsNone', local kustomizations may load files
    /// from outside their root. This does, however, break the relocatability
    /// of the kustomization.
    #[arg(long)]
    pub load_restrictor: Option<String>,

    /// Reorder the resources just before output. Use 'legacy' to apply a
    /// legacy reordering (Namespaces first, Webhooks last, etc). Use 'none' to
    /// suppress a final reordering. Deprecated: use the 'sortOptions' field in
    /// kustomization.yaml instead.
    #[arg(long)]
    pub reorder: Option<String>,
}

impl BuildOptions {
    /// `Validate`: `validateFlagLoadRestrictor`, then `validateFlagReorderOutput`.
    fn validate(&self) -> Result<()> {
        if let Some(value) = self.load_restrictor.as_deref() {
            if !matches!(
                value,
                "LoadRestrictionsRootOnly" | "LoadRestrictionsNone" | ""
            ) {
                anyhow::bail!(
                    "illegal flag value --load-restrictor {value}; legal values: \
                     [LoadRestrictionsRootOnly LoadRestrictionsNone]"
                );
            }
        }
        if let Some(value) = self.reorder.as_deref() {
            if !matches!(value, "legacy" | "none") {
                anyhow::bail!("illegal flag value --reorder {value}; legal values: [legacy none]");
            }
        }
        Ok(())
    }

    /// The flags as given, for an external `kustomize`.
    fn args(&self) -> impl Iterator<Item = String> + '_ {
        [
            ("--output", &self.output),
            ("--load-restrictor", &self.load_restrictor),
            ("--reorder", &self.reorder),
        ]
        .into_iter()
        .filter_map(|(flag, value)| value.as_ref().map(|v| format!("{flag}={v}")))
    }
}

fn build_with(dir: &Path, options: &BuildOptions) -> Result<Vec<Value>> {
    let root = std::fs::canonicalize(dir)
        .with_context(|| format!("accumulating resources: '{}'", dir.display()))?;
    let root_only = options.load_restrictor.as_deref() != Some("LoadRestrictionsNone");
    let Accumulated {
        mut docs,
        mut histories,
        sort_options,
    } = build_at(
        &root,
        &mut vec![root.clone()],
        root_only,
        Target::Root,
        Accumulated::default(),
    )?;
    // `KustTarget.addHashesToNames`, for the root's accumulation.
    generators::add_hashes(&mut docs, &mut histories)?;
    // `ResAccumulator.FixBackReferences`, before `IgnoreLocal`.
    nameref::fix_references(&mut docs, &histories)?;
    // `Kustomizer.Run`: only the root's `sortOptions` count.
    output::drop_local(&mut docs);
    // `applySortOrder` (api/krusty/kustomizer.go): the kustomization file
    // takes precedence over `--reorder`.
    if sort_options.is_some() && options.reorder.is_some() {
        eprintln!(
            "Warning: Sorting order is set both in 'kustomization.yaml' ('sortOptions') and in \
             a CLI flag ('--reorder'). Using the kustomization file over the CLI flag."
        );
    }
    if sort_options.is_some() || options.reorder.as_deref() != Some("none") {
        output::sort(&mut docs, sort_options.as_ref())?;
    }
    docs.iter_mut().try_for_each(output::sort_keys)?;
    Ok(docs)
}

/// What one kustomization root yields.
#[derive(Default)]
struct Accumulated {
    docs: Vec<Value>,
    /// Per object, what it was called before the transformers.
    histories: Vec<nameref::History>,
    sort_options: Option<output::SortOptions>,
}

/// How a kustomization root was reached (`KustTarget.accumulateDirectory`).
#[derive(Clone, Copy, PartialEq)]
enum Target {
    Root,
    Resource,
    Component,
}

/// `KustTarget.accumulateTarget` for one kustomization root, adding to
/// `accumulated`: nothing, or for a component what its parent has so far.
/// `visited` is the loader root history used by
/// `FileLoader.errIfArgEqualOrHigher` (fileloader.go).
fn build_at(
    root: &Path,
    visited: &mut Vec<PathBuf>,
    root_only: bool,
    target: Target,
    accumulated: Accumulated,
) -> Result<Accumulated> {
    let dir = root;
    // `LoadKustFile` (internal/target/kusttarget.go:100): exactly one.
    let found: Vec<PathBuf> = KUSTOMIZATION_FILE_NAMES
        .iter()
        .map(|n| dir.join(n))
        .filter(|p| p.is_file())
        .collect();
    let file = match found.as_slice() {
        [] => anyhow::bail!(
            "unable to find one of 'kustomization.yaml', 'kustomization.yml' or 'Kustomization' in directory '{}'",
            dir.display()
        ),
        [one] => one.clone(),
        _ => anyhow::bail!("Found multiple kustomization files under: {}", dir.display()),
    };
    let text = std::fs::read_to_string(&file)
        .with_context(|| format!("failed to read {}", file.display()))?;
    let k: Value = serde_yaml::from_str(&text)
        .with_context(|| format!("failed to parse {}", file.display()))?;
    // `types.Kustomization.Unmarshal` decodes into a struct with
    // DisallowUnknownFields (api/types/kustomization.go:340).
    let map = match &k {
        Value::Mapping(m) => m.clone(),
        Value::Null => Default::default(),
        _ => anyhow::bail!(
            "invalid Kustomization: cannot unmarshal a non-mapping document into Kustomization"
        ),
    };
    let str_field = |name: &str| -> Result<String> {
        match map.get(name) {
            None | Some(Value::Null) => Ok(String::new()),
            Some(Value::String(s)) => Ok(s.clone()),
            Some(_) => anyhow::bail!(
                "invalid Kustomization: cannot unmarshal non-string into Kustomization.{name} of type string"
            ),
        }
    };
    let kind = str_field("kind")?;
    let api_version = str_field("apiVersion")?;
    // `metadata` decodes into `*types.ObjectMeta` with DisallowUnknownFields
    // (api/types/objectmeta.go).
    match map.get("metadata") {
        None | Some(Value::Null) => {}
        Some(Value::Mapping(m)) => {
            for (mk, mv) in m {
                let mk = mk.as_str().unwrap_or_default();
                match (mk, mv) {
                    ("name" | "namespace", Value::String(_) | Value::Null) => {}
                    ("labels" | "annotations", Value::Null) => {}
                    ("labels" | "annotations", Value::Mapping(kv))
                        if kv
                            .iter()
                            .all(|(k, v)| k.is_string() && matches!(v, Value::String(_) | Value::Null)) => {}
                    ("name" | "namespace" | "labels" | "annotations", _) => anyhow::bail!(
                        "invalid Kustomization: json: cannot unmarshal into Kustomization.metadata.{mk} of the wrong type"
                    ),
                    _ => anyhow::bail!(
                        "invalid Kustomization: json: unknown field \"{mk}\""
                    ),
                }
            }
        }
        Some(_) => anyhow::bail!(
            "invalid Kustomization: cannot unmarshal non-object into Kustomization.metadata of type types.ObjectMeta"
        ),
    }
    for (key, val) in &map {
        let key = key.as_str().unwrap_or_default();
        match key {
            "apiVersion" | "kind" | "metadata" | "resources" | "bases" | "sortOptions"
            | "components" => {}
            _ if transformers::FIELDS.contains(&key) => {}
            "replacements" => {}
            _ if generators::FIELDS.contains(&key) => {}
            _ if KNOWN_KUSTOMIZATION_FIELDS.contains(&key) => {
                if !val.is_null() {
                    anyhow::bail!("kustomization field {key:?} is not supported")
                }
            }
            _ => anyhow::bail!("invalid Kustomization: json: unknown field \"{key}\""),
        }
    }
    // Decoded with the rest of `Unmarshal`, before any check on the content.
    let transforms = transformers::Transformers::decode(&map)?;
    let generators = generators::Generators::decode(&map)?;
    transformers::warn_deprecated(&map);
    let sort_options = output::decode_sort_options(map.get("sortOptions"))?;
    // `Kustomization.CheckEmpty` (types/kustomization.go:310), after
    // `FixKustomization`; TypeMeta is ignored. A present `resources: []` is
    // a non-nil slice, so it is not empty.
    let present = |n: &str| map.get(n).is_some_and(|v| !v.is_null());
    // `append(Resources, Bases...)` leaves a nil slice nil when `bases` is empty.
    let bases_non_empty = map
        .get("bases")
        .and_then(Value::as_sequence)
        .is_some_and(|s| !s.is_empty());
    if !present("resources")
        && !bases_non_empty
        && !present("metadata")
        && !present("sortOptions")
        && !present("components")
        && !present("replacements")
        && !transforms.non_empty
        && !generators.non_empty
    {
        anyhow::bail!("kustomization.yaml is empty");
    }
    // `EnforceFields` (types/kustomization.go:324).
    let mut errs = Vec::new();
    if !kind.is_empty() && kind != "Kustomization" && kind != "Component" {
        errs.push("kind should be Kustomization or Component".to_string());
    }
    let required = if kind == "Component" {
        "kustomize.config.k8s.io/v1alpha1"
    } else {
        "kustomize.config.k8s.io/v1beta1"
    };
    if !api_version.is_empty() && api_version != required {
        errs.push(format!("apiVersion for {kind} should be {required}"));
    }
    if !errs.is_empty() {
        anyhow::bail!(
            "Failed to read kustomization file under {}:\n{}",
            dir.display(),
            errs.join("\n")
        );
    }
    // `FixKustomization`: deprecated `bases` are appended to `resources`.
    let mut resources = string_list(&map, "resources")?;
    resources.extend(string_list(&map, "bases")?);
    let components = string_list(&map, "components")?;
    if target == Target::Component && kind != "Component" {
        anyhow::bail!(
            "expected kind 'Component' for path '{}' but got '{}'",
            dir.display(),
            if kind.is_empty() {
                "Kustomization"
            } else {
                &kind
            }
        );
    }
    if target == Target::Resource && kind == "Component" {
        anyhow::bail!("expected kind != 'Component' for path '{}'", dir.display());
    }
    let Accumulated {
        docs: mut out,
        mut histories,
        ..
    } = accumulated;
    for rel in resources {
        let rel = rel.as_str();
        if rel.contains("://") {
            anyhow::bail!("remote kustomization resource {rel:?} is not supported");
        }
        let joined = if Path::new(rel).is_absolute() {
            PathBuf::from(rel)
        } else {
            root.join(rel)
        };
        // Resolve symlinks like filesys.CleanedAbs / ConfirmDir.
        let resolved = std::fs::canonicalize(&joined);
        if let Some(p) = resolved.as_ref().ok().filter(|p| p.is_dir()) {
            // `KustTarget.accumulateResources`: not a file, so load as a base
            // via `FileLoader.New`.
            let p = new_root(rel, p, visited)?;
            visited.push(p.clone());
            let r = build_at(
                &p,
                visited,
                root_only,
                Target::Resource,
                Accumulated::default(),
            );
            visited.pop();
            let r = r?;
            out.extend(r.docs);
            histories.extend(r.histories);
            continue;
        }
        let p = resolved.with_context(|| {
            format!("accumulating resources: accumulateFile {rel:?}: no such file")
        })?;
        // RestrictionRootOnly (api/internal/loader/loadrestrictions.go:15):
        // the default; files must be in or below the loader root, after
        // symlink resolution. `--load-restrictor LoadRestrictionsNone` is
        // `RestrictionNone`.
        if root_only && !p.starts_with(root) {
            anyhow::bail!(
                "accumulating resources: accumulateFile {rel:?}: security; file '{}' is not in or below '{}'",
                joined.display(),
                root.display()
            );
        }
        let mut read = crate::manifest::read_documents(&p.to_string_lossy())
            .with_context(|| format!("accumulating resources: accumulateFile {rel:?}"))?;
        output::expand_merge_keys(&mut read)
            .with_context(|| format!("accumulating resources: accumulateFile {rel:?}"))?;
        let mut docs = inline_lists(read)?;
        output::stringify_annotations(&std::fs::read_to_string(&p)?, &mut docs);
        histories.extend(docs.iter().map(|_| nameref::History::default()));
        out.extend(docs);
    }
    output::reject_duplicates(&out)?;
    generators.run(&mut out, &mut histories, root, root_only)?;
    // `accumulateComponents`: each works on everything accumulated so far.
    for rel in &components {
        // Components are always directories.
        let p = std::fs::canonicalize(root.join(rel))
            .ok()
            .filter(|p| p.is_dir())
            .with_context(|| {
                format!("accumulating components: loader.New \"'{rel}' is not a directory\"")
            })?;
        let p = new_root(rel, &p, visited)
            .map_err(|e| anyhow::anyhow!("accumulating components: loader.New \"{e}\""))?;
        visited.push(p.clone());
        let r = build_at(
            &p,
            visited,
            root_only,
            Target::Component,
            Accumulated {
                docs: out,
                histories,
                sort_options: None,
            },
        );
        visited.pop();
        let r = r.context("accumulating components: accumulateDirectory")?;
        out = r.docs;
        histories = r.histories;
    }
    let loader = generators::Loader { root, root_only };
    let replacements =
        replacements::configure(replacements::decode(map.get("replacements"))?, &loader)?;
    transforms.apply(&mut out, &mut histories, &loader)?;
    // `ReplacementTransformer` is the last of `configureBuiltinTransformers`.
    replacements::apply(&replacements, &mut out, &histories)?;
    Ok(Accumulated {
        docs: out,
        histories,
        sort_options,
    })
}

/// `FileLoader.New` (api/internal/loader/fileloader.go) for a directory.
fn new_root(rel: &str, resolved: &Path, visited: &[PathBuf]) -> Result<PathBuf> {
    if Path::new(rel).is_absolute() {
        anyhow::bail!("new root '{rel}' cannot be absolute");
    }
    // errIfArgEqualOrHigher (fileloader.go:258)
    if let Some(v) = visited.iter().find(|v| v.starts_with(resolved)) {
        anyhow::bail!(
            "cycle detected: candidate root '{}' contains visited root '{}'",
            resolved.display(),
            v.display()
        );
    }
    Ok(resolved.to_path_buf())
}

/// A `[]string` field of the kustomization.
fn string_list(map: &serde_yaml::Mapping, field: &str) -> Result<Vec<String>> {
    let seq = match map.get(field) {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Sequence(seq)) => seq,
        Some(_) => anyhow::bail!(
            "invalid Kustomization: cannot unmarshal non-sequence into Kustomization.{field} of type []string"
        ),
    };
    seq.iter()
        .map(|e| match e {
            Value::String(s) => Ok(s.clone()),
            _ => anyhow::bail!(
                "invalid Kustomization: cannot unmarshal non-string entry into Kustomization.{field} of type []string"
            ),
        })
        .collect()
}

/// `Factory.inlineAnyEmbeddedLists` (api/resource/factory.go): a `FooList`
/// with `items` is replaced by the items, so transformers see each object.
fn inline_lists(docs: Vec<Value>) -> Result<Vec<Value>> {
    let mut queue: std::collections::VecDeque<Value> = docs.into();
    let mut out = Vec::new();
    while let Some(doc) = queue.pop_front() {
        let kind = doc.get("kind").and_then(Value::as_str).unwrap_or_default();
        // `dropBadNodes`: `IsNilOrEmpty` nodes are skipped.
        if doc.is_null() || doc.as_mapping().is_some_and(|m| m.is_empty()) {
            continue;
        }
        if !doc.is_mapping() {
            anyhow::bail!("missing Resource metadata");
        }
        output::validate(&doc)?;
        if !kind.ends_with("List") {
            out.push(doc);
            continue;
        }
        match doc.get("items") {
            None => out.push(doc),
            Some(Value::Null) => {}
            Some(Value::Sequence(items)) => queue.extend(items.iter().cloned()),
            Some(_) => anyhow::bail!("expected array in {kind}/items"),
        }
    }
    Ok(out)
}

/// `build` serialised as one multi-document YAML stream.
pub fn build_yaml(dir: &Path) -> Result<String> {
    as_yaml(&build(dir)?)
}

/// `ResMap.AsYaml`.
fn as_yaml(docs: &[Value]) -> Result<String> {
    let mut s = String::new();
    for (i, d) in docs.iter().enumerate() {
        if i > 0 {
            s.push_str("---\n");
        }
        s.push_str(&crate::printers::go_yaml::to_go_yaml(d)?);
    }
    Ok(s)
}

/// Build for `apply -k`: an installed external `kustomize` (full krusty
/// pipeline) takes precedence, as in `execute`; the native builder is used
/// only when it is not installed. Failures are explicit, never a partially
/// transformed result.
pub fn build_yaml_preferring_external(dir: &Path) -> Result<String> {
    match Command::new("kustomize").arg("build").arg(dir).output() {
        Ok(o) if o.status.success() => Ok(String::from_utf8_lossy(&o.stdout).into_owned()),
        Ok(o) => anyhow::bail!("{}", String::from_utf8_lossy(&o.stderr).trim_end()),
        Err(_) => build_yaml(dir),
    }
}

/// `NewCmdBuild`'s `RunE`: to stdout, to the file `--output` names, or one
/// file per object if that is a directory.
fn write_build(dir: &Path, options: &BuildOptions) -> Result<()> {
    let docs = build_with(dir, options)?;
    match options.output.as_deref().filter(|p| !p.is_empty()) {
        None => print!("{}", as_yaml(&docs)?),
        Some(path) if Path::new(path).is_dir() => {
            for (name, doc) in output::individual_files(&docs) {
                write_file(
                    &Path::new(path).join(name),
                    &as_yaml(std::slice::from_ref(doc))?,
                )?;
            }
        }
        Some(path) => write_file(Path::new(path), &as_yaml(&docs)?)?,
    }
    Ok(())
}

fn write_file(path: &Path, yaml: &str) -> Result<()> {
    std::fs::write(path, yaml).with_context(|| format!("failed to write {}", path.display()))
}

/// Build a set of KRM resources using a kustomization.yaml file.
///
/// Equivalent to:
///   kubectl kustomize <dir>
///   kubectl kustomize <url>
pub fn execute(dir: &str, options: &BuildOptions) -> Result<()> {
    if let Err(e) = options.validate() {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
    // `MarkDeprecated`.
    if options.reorder.is_some() {
        eprintln!(
            "Flag --reorder has been deprecated, use the new 'sortOptions' field in \
             kustomization.yaml instead."
        );
    }
    // Check if the kustomize binary is available
    let kustomize_result = Command::new("kustomize")
        .arg("build")
        .arg(dir)
        .args(options.args())
        .output();

    match kustomize_result {
        Ok(output) => {
            if output.status.success() {
                print!("{}", String::from_utf8_lossy(&output.stdout));
            } else {
                let stderr = String::from_utf8_lossy(&output.stderr);
                eprintln!("{}", stderr);
                std::process::exit(output.status.code().unwrap_or(1));
            }
        }
        Err(_) => {
            // No external kustomize: use the native resources-only builder.
            match write_build(Path::new(dir), options) {
                Ok(()) => {}
                Err(e) => {
                    eprintln!("error: {e:#}");
                    eprintln!(
                        "(install kustomize for full support: https://kubectl.docs.kubernetes.io/installation/kustomize/)"
                    );
                    std::process::exit(1);
                }
            }
        }
    }

    Ok(())
}
