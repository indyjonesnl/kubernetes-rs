//! What `kubectl label` and `kubectl annotate` share: their flags and the
//! resource builder chain of `RunLabel` / `RunAnnotate`
//! (`staging/src/k8s.io/kubectl/pkg/cmd/{label,annotate}`, release-1.35).

use crate::discovery::RestMapper;
use crate::ops::build_path;
use crate::record::Recorder;
use crate::resource_builder::{
    build_targets, normalize_multiple_resources_args, read_objects, Selection,
};
use anyhow::{bail, Result};
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::Value;

/// `LabelOptions` / `AnnotateOptions`.
#[derive(Debug, Clone, Default)]
pub struct PairArgs {
    /// `(TYPE NAME... | TYPE/NAME...) KEY=VAL... KEY-...`.
    pub args: Vec<String>,
    pub namespace: String,
    pub enforce_namespace: bool,
    pub filenames: Vec<String>,
    pub recursive: bool,
    pub kustomize: Option<String>,
    pub selector: Option<String>,
    pub field_selector: Option<String>,
    pub all: bool,
    pub all_namespaces: bool,
    pub local: bool,
    pub overwrite: bool,
    /// Sent in the patch as an optimistic lock.
    pub resource_version: String,
    /// `none`, `client` or `server`.
    pub dry_run: String,
    pub list: bool,
    /// Empty sends no `fieldManager`.
    pub field_manager: String,
    pub output: Option<String>,
    pub show_managed_fields: bool,
    /// `--record`.
    pub recorder: Recorder,
}

impl PairArgs {
    fn has_files(&self) -> bool {
        !self.filenames.is_empty() || self.kustomize.is_some()
    }

    fn has_selector(&self) -> bool {
        let set = |v: &Option<String>| v.as_deref().is_some_and(|v| !v.is_empty());
        set(&self.selector) || set(&self.field_selector)
    }
}

/// `cmdutil.GetResourcesAndPairs` (helpers.go:757).
pub fn get_resources_and_pairs(
    args: &[String],
    pair_type: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    let (mut resources, mut pairs) = (Vec::new(), Vec::new());
    for s in args {
        let pair = (s.contains('=') && !s.starts_with('=')) || (s.ends_with('-') && s != "-");
        if pair {
            pairs.push(s.clone());
        } else if pairs.is_empty() {
            resources.push(s.clone());
        } else {
            bail!("all resources must be specified before {pair_type} changes: {s}");
        }
    }
    Ok((resources, pairs))
}

/// The flag checks both commands make; `example` is the file name in their
/// `--local` messages.
pub(crate) fn validate(a: &PairArgs, resources: &[String], example: &str) -> Result<()> {
    let set = |v: &Option<String>| v.as_deref().is_some_and(|v| !v.is_empty());
    if a.all && set(&a.selector) {
        bail!("cannot set --all and --selector at the same time");
    }
    if a.all && set(&a.field_selector) {
        bail!("cannot set --all and --field-selector at the same time");
    }
    if a.local {
        if a.dry_run == "server" {
            bail!("cannot specify --local and --dry-run=server - did you mean --dry-run=client?");
        }
        if !resources.is_empty() {
            bail!("can only use local files by -f {example}.yaml or --filename={example}.json when --local=true is set");
        }
        if !a.has_files() {
            bail!("one or more files must be specified as -f {example}.yaml or --filename={example}.json");
        }
    } else if resources.is_empty() && !a.has_files() {
        bail!("one or more resources must be specified as <resource> <name> or <resource>/<name>");
    }
    Ok(())
}

/// One `resource.Info`: the object and, unless `--local`, its URL.
pub(crate) struct Info {
    pub path: Option<String>,
    pub object: Value,
}

pub(crate) struct Infos {
    pub infos: Vec<Info>,
    /// `ContinueOnError`.
    pub errors: Vec<anyhow::Error>,
    /// `IntoSingleItemImplied`.
    pub single: bool,
}

/// `singleItemImplied` (builder.go:979, :1062, :1122).
fn single_item_implied(a: &PairArgs, resources: &[String]) -> Result<bool> {
    if a.has_files() {
        let [file] = a.filenames.as_slice() else {
            return Ok(false);
        };
        return Ok(file != "-"
            && !std::path::Path::new(file).is_dir()
            && crate::commands::apply::collect_files(&a.filenames, a.recursive)?.len() == 1);
    }
    if a.all || a.has_selector() {
        return Ok(false);
    }
    let resources = normalize_multiple_resources_args(resources);
    Ok(match resources.first() {
        Some(first) if first.contains('/') => resources.len() == 1,
        _ => resources.len() == 2,
    })
}

pub(crate) async fn infos(client: &ApiClient, a: &PairArgs, resources: &[String]) -> Result<Infos> {
    let selection = Selection {
        args: resources,
        // `AllNamespaces` empties the builder's namespace.
        namespace: if a.all_namespaces && !a.local {
            ""
        } else {
            &a.namespace
        },
        enforce_namespace: a.enforce_namespace,
        filenames: &a.filenames,
        recursive: a.recursive,
        kustomize: a.kustomize.as_deref(),
        selector: a.selector.as_deref(),
        field_selector: a.field_selector.as_deref(),
        chunk_size: 0,
        all: a.all,
        all_namespaces: a.all_namespaces,
    };
    let mut out = Infos {
        infos: Vec::new(),
        errors: Vec::new(),
        single: false,
    };
    if a.local {
        // `LocalParam`: no server, and no `LabelSelectorParam`.
        out.infos = read_objects(&selection, &mut out.errors)?
            .into_iter()
            .map(|object| Info { path: None, object })
            .collect();
    } else {
        let mut mapper = RestMapper::from_server(client).await?;
        let (targets, errors) = build_targets(client, &selection, &mut mapper).await?;
        out.errors = errors;
        for t in targets {
            let path = build_path(&t.mapping, Some(&t.namespace), Some(&t.name));
            // `Latest()`: an object read from a file is fetched again.
            let object = match t.object.filter(|_| !selection.from_files()) {
                Some(mut object) => {
                    // List items may come without their TypeMeta.
                    if object.get("kind").is_none() {
                        let group = &t.mapping.group;
                        let version = &t.mapping.version;
                        object["apiVersion"] = if group.is_empty() {
                            version.clone().into()
                        } else {
                            format!("{group}/{version}").into()
                        };
                        object["kind"] = t.mapping.kind.clone().into();
                    }
                    object
                }
                None => match client.get::<Value>(&path).await {
                    Ok(object) => object,
                    Err(GetError::NotFound(s)) => {
                        out.errors.push(s.into());
                        continue;
                    }
                    Err(GetError::Other(e)) => {
                        out.errors.push(e);
                        continue;
                    }
                },
            };
            out.infos.push(Info {
                path: Some(path),
                object,
            });
        }
    }
    out.single = single_item_implied(a, resources)?;
    Ok(out)
}

/// The `Listing <what> for Kind.group/name:` block of `--list`.
pub(crate) fn print_list(
    out: &mut dyn std::io::Write,
    what: &str,
    field: &str,
    object: &Value,
    listed: &Value,
    single: bool,
) -> Result<()> {
    let mut indent = "";
    if !single {
        indent = " ";
        let text = |v: &Value, p: &str| {
            v.pointer(p)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string()
        };
        let api_version = text(object, "/apiVersion");
        let group = api_version.rsplit_once('/').map_or("", |(g, _)| g);
        writeln!(
            out,
            "Listing {what} for {}.{group}/{}:",
            text(object, "/kind"),
            text(object, "/metadata/name")
        )?;
    }
    for (k, v) in super::label::string_map(listed, field) {
        writeln!(out, "{indent}{k}={v}")?;
    }
    Ok(())
}
