//! `kubectl patch`, a port of `staging/src/k8s.io/kubectl/pkg/cmd/patch/patch.go`
//! (release-1.35): `NewCmdPatch`, `PatchOptions.Validate`, `RunPatch` and
//! `getPatchedJSON`.

use crate::commands::get::{evaluate_jsonpath, evaluate_jsonpath_with, OutputFormat};
use crate::discovery::RestMapper;
use crate::ops::build_path;
use crate::record::Recorder;
use crate::resource_builder::{aggregate, build_targets, read_objects, Selection};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::api_status::ApiStatusError;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::patch::{apply_patch_with_schema, PatchSchema, PatchType};
use serde_json::Value;
use std::io::Write;

/// Flags of `kubectl patch` (`PatchOptions`).
#[derive(Debug, Clone)]
pub struct PatchArgs {
    /// `TYPE NAME...` or `TYPE/NAME...`.
    pub args: Vec<String>,
    pub namespace: String,
    pub enforce_namespace: bool,
    pub patch: Option<String>,
    pub patch_file: Option<String>,
    /// `--type`: `json`, `merge` or `strategic`.
    pub patch_type: String,
    /// `--dry-run`: `none`, `client` or `server`.
    pub dry_run: String,
    pub filenames: Vec<String>,
    pub recursive: bool,
    pub kustomize: Option<String>,
    pub local: bool,
    /// `-o/--output`; `None` prints `<resource> patched`.
    pub output: Option<String>,
    pub show_managed_fields: bool,
    pub field_manager: String,
    pub subresource: String,
    /// `--record`.
    pub recorder: Recorder,
}

impl Default for PatchArgs {
    fn default() -> Self {
        Self {
            args: Vec::new(),
            namespace: "default".to_string(),
            enforce_namespace: false,
            patch: None,
            patch_file: None,
            patch_type: "strategic".to_string(),
            dry_run: "none".to_string(),
            filenames: Vec::new(),
            recursive: false,
            kustomize: None,
            local: false,
            output: None,
            show_managed_fields: false,
            field_manager: "kubectl-patch".to_string(),
            subresource: String::new(),
            recorder: Recorder::default(),
        }
    }
}

/// `PatchOptions.Validate` (patch.go:172).
pub fn validate(a: &PatchArgs) -> Result<PatchType> {
    let patch = a.patch.as_deref().unwrap_or("");
    let patch_file = a.patch_file.as_deref().unwrap_or("");
    if !patch.is_empty() && !patch_file.is_empty() {
        bail!("cannot specify --patch and --patch-file together");
    }
    if patch.is_empty() && patch_file.is_empty() {
        bail!("must specify --patch or --patch-file containing the contents of the patch");
    }
    if a.local && !a.args.is_empty() {
        bail!("cannot specify --local and server resources");
    }
    if a.local && a.dry_run == "server" {
        bail!("cannot specify --local and --dry-run=server - did you mean --dry-run=client?");
    }
    match a.patch_type.to_lowercase().as_str() {
        "" | "strategic" => Ok(PatchType::StrategicMergePatch),
        "merge" => Ok(PatchType::JsonMergePatch),
        "json" => Ok(PatchType::JsonPatch),
        _ => bail!(
            "--type must be one of [json merge strategic], not {:?}",
            a.patch_type
        ),
    }
}

/// `-p`/`--patch-file` contents as JSON (`yaml.ToJSON`).
fn read_patch(a: &PatchArgs) -> Result<Value> {
    let text = match a.patch_file.as_deref().filter(|f| !f.is_empty()) {
        Some(file) => {
            std::fs::read_to_string(file).map_err(|e| anyhow!("unable to read patch file: {e}"))?
        }
        None => a.patch.clone().unwrap_or_default(),
    };
    serde_yaml::from_str(&text).map_err(|e| {
        anyhow!(
            "unable to parse {:?}: {e}",
            a.patch.as_deref().unwrap_or("")
        )
    })
}

/// `getPatchedJSON` (patch.go:292): the patch applied on the client.
fn patched_locally(original: &Value, patch: &Value, patch_type: PatchType) -> Result<Value> {
    let schema = PatchSchema::for_object(original);
    if patch_type == PatchType::StrategicMergePatch && schema.is_none() {
        let field = |k: &str| original.get(k).and_then(Value::as_str).unwrap_or("");
        bail!(
            "strategic merge patch is not supported for {}, Kind={} locally, try --type merge",
            field("apiVersion"),
            field("kind")
        );
    }
    Ok(apply_patch_with_schema(
        original,
        patch,
        patch_type,
        schema.as_ref(),
    )?)
}

/// `PrintFlags.ToPrinter` for `NewPrintFlags("patched")`: `None` and `name`
/// use the name printer; an unknown format is an error before any work.
pub(crate) fn printer(output: Option<&str>) -> Result<Option<OutputFormat>> {
    let Some(o) = output.filter(|o| !o.is_empty()) else {
        return Ok(None);
    };
    let format = OutputFormat::from_str(o)?;
    if matches!(
        format,
        OutputFormat::Table
            | OutputFormat::Wide
            | OutputFormat::CustomColumns(_)
            | OutputFormat::CustomColumnsFile(_)
    ) {
        bail!(
            "unable to match a printer suitable for the output format \"{o}\", allowed formats are: json,jsonpath,jsonpath-as-json,jsonpath-file,kyaml,name,yaml"
        );
    }
    Ok(Some(format))
}

/// `NamePrinter.PrintObj` (cli-runtime/pkg/printers/name.go): `kind.group/name`.
fn resource_name(obj: &Value) -> String {
    let field = |k: &str| obj.get(k).and_then(Value::as_str).unwrap_or("");
    let group = field("apiVersion").rsplit_once('/').map_or("", |(g, _)| g);
    let kind = field("kind").to_lowercase();
    let name = obj
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .filter(|n| !n.is_empty())
        .unwrap_or("<unknown>");
    if group.is_empty() {
        format!("{kind}/{name}")
    } else {
        format!("{kind}.{group}/{name}")
    }
}

fn print(
    out: &mut dyn Write,
    a: &PatchArgs,
    format: Option<&OutputFormat>,
    obj: Value,
    changed: bool,
) -> Result<()> {
    // `patchOperation`.
    let no_change = if changed { "" } else { " (no change)" };
    print_object(
        out,
        format,
        obj,
        &format!("patched{no_change}"),
        &a.dry_run,
        a.show_managed_fields,
    )
}

/// The printer [`printer`] chose; `operation` is the name printer's verb,
/// which `PrintFlagsWithDryRunStrategy` suffixes with the dry run.
pub(crate) fn print_object(
    out: &mut dyn Write,
    format: Option<&OutputFormat>,
    mut obj: Value,
    operation: &str,
    dry_run: &str,
    show_managed_fields: bool,
) -> Result<()> {
    // `OmitManagedFieldsPrinter` wraps every printer but the name one.
    if !show_managed_fields && !matches!(format, None | Some(OutputFormat::Name)) {
        crate::commands::diff::omit_managed_fields(&mut obj);
    }
    match format {
        None => {
            let dry_run = match dry_run {
                "client" => " (dry run)",
                "server" => " (server dry run)",
                _ => "",
            };
            writeln!(out, "{} {operation}{dry_run}", resource_name(&obj))?;
        }
        Some(OutputFormat::Name) => writeln!(out, "{}", resource_name(&obj))?,
        Some(OutputFormat::Json) => writeln!(out, "{}", serde_json::to_string_pretty(&obj)?)?,
        Some(OutputFormat::Yaml) => write!(out, "{}", crate::printers::go_yaml::marshal(&obj)?)?,
        Some(OutputFormat::Kyaml) => write!(out, "{}", crate::printers::kyaml::to_kyaml(&obj)?)?,
        Some(OutputFormat::KyamlTyped) => {
            write!(out, "{}", crate::printers::kyaml::to_kyaml_typed(&obj)?)?
        }
        Some(OutputFormat::JsonPath(e)) => write!(out, "{}", evaluate_jsonpath(&obj, e)?)?,
        Some(OutputFormat::JsonPathAsJson(e)) => {
            write!(out, "{}", evaluate_jsonpath_with(&obj, e, true)?)?
        }
        Some(OutputFormat::GoTemplate(printer)) => {
            crate::commands::get::write_go_template(out, printer, &obj)?
        }
        // Rejected by `printer`.
        Some(_) => bail!("unsupported output format"),
    }
    Ok(())
}

/// `Helper.Patch`, with `RunPatch`'s message for an unsupported patch type.
async fn patch_server(
    client: &ApiClient,
    a: &PatchArgs,
    path: &str,
    patch: &Value,
    patch_type: &PatchType,
    kind: &str,
) -> Result<Value> {
    let path = super::label::patch_url(path, a.dry_run == "server", &a.field_manager);
    client
        .patch::<_, Value>(&path, patch, patch_type.content_type())
        .await
        .map_err(|e| {
            if e.downcast_ref::<ApiStatusError>()
                .is_some_and(|s| s.code == 415)
            {
                anyhow!(
                    "{} is not supported by {kind}: {e}",
                    patch_type.content_type()
                )
            } else {
                e
            }
        })
}

/// `RunPatch` (patch.go:195).
pub async fn execute(client: &ApiClient, a: &PatchArgs, out: &mut dyn Write) -> Result<()> {
    let patch_type = validate(a)?;
    let format = printer(a.output.as_deref())?;
    let patch = read_patch(a)?;
    let selection = Selection {
        args: &a.args,
        namespace: &a.namespace,
        enforce_namespace: a.enforce_namespace,
        filenames: &a.filenames,
        recursive: a.recursive,
        kustomize: a.kustomize.as_deref(),
        ..Selection::default()
    };
    let mut count = 0;
    let mut errs: Vec<anyhow::Error> = Vec::new();
    if a.local {
        // `LocalParam`: no server, so no mapping and no namespace defaulting.
        let objects = if selection.from_files() {
            read_objects(&selection, &mut errs)?
        } else {
            Vec::new()
        };
        for obj in objects {
            count += 1;
            match patched_locally(&obj, &patch, patch_type.clone()) {
                Ok(patched) => {
                    let changed = patched != obj;
                    print(out, a, format.as_ref(), patched, changed)?;
                }
                Err(e) => errs.push(e),
            }
        }
    } else {
        let mut mapper = RestMapper::from_server(client).await?;
        let (targets, info_errs) = build_targets(client, &selection, &mut mapper).await?;
        errs = info_errs;
        for t in targets {
            let mut path = build_path(&t.mapping, Some(&t.namespace), Some(&t.name));
            if !a.subresource.is_empty() {
                path = format!("{path}/{}", a.subresource);
            }
            // `RetrieveLazy`: what "no change" and a client dry run compare
            // against.
            let original = match t.object {
                Some(o) => o,
                None => match client.get::<Value>(&path).await {
                    Ok(o) => o,
                    Err(GetError::NotFound(s)) => {
                        errs.push(s.into());
                        continue;
                    }
                    Err(GetError::Other(e)) => {
                        errs.push(e);
                        continue;
                    }
                },
            };
            count += 1;
            let patched = if a.dry_run == "client" {
                patched_locally(&original, &patch, patch_type.clone())
            } else {
                let kind = format!("{}, Kind={}", t.mapping.version, t.mapping.kind);
                let kind = if t.mapping.group.is_empty() {
                    kind
                } else {
                    format!("{}/{kind}", t.mapping.group)
                };
                patch_server(client, a, &path, &patch, &patch_type, &kind).await
            };
            match patched {
                Ok(mut patched) => {
                    let changed = patched != original;
                    // "if the recorder makes a change, compute and create
                    // another patch" (patch.go:268); its failure is only
                    // logged, and a client dry run never gets here upstream.
                    if a.dry_run != "client" {
                        if let Some(record) = a.recorder.merge_patch(&patched) {
                            // A failure is only logged (`klog.V(4)`).
                            if let Ok(recorded) = patch_server(
                                client,
                                a,
                                &path,
                                &record,
                                &PatchType::JsonMergePatch,
                                "",
                            )
                            .await
                            {
                                patched = recorded;
                            }
                        }
                    }
                    print(out, a, format.as_ref(), patched, changed)?;
                }
                Err(e) => errs.push(e),
            }
        }
    }
    if let Some(e) = aggregate(errs) {
        return Err(e);
    }
    if count == 0 {
        bail!("no objects passed to patch");
    }
    Ok(())
}
