//! `kubectl edit`.
//!
//! The editor launcher is a port of
//! `staging/src/k8s.io/kubectl/pkg/cmd/util/editor/editor.go` (`Editor`,
//! `NewDefaultEditor`, `defaultEnvEditor`, `defaultEnvShell`, `LaunchTempFile`)
//! and `launcher_others.go` (`args`, `Launch`). Upstream also wraps the editor
//! run in `term.TTY.Safe` (terminal state save/restore); not ported here.

/// `editor.Editor`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Editor {
    pub args: Vec<String>,
    pub shell: bool,
}

/// `defaultEnvShell`.
fn default_env_shell(lookup: &dyn Fn(&str) -> Option<String>) -> Vec<String> {
    let windows = cfg!(windows);
    let shell = lookup("SHELL")
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| if windows { "cmd" } else { "/bin/bash" }.to_string());
    let flag = if shell == "cmd" { "/C" } else { "-c" };
    vec![shell, flag.to_string()]
}

/// `defaultEnvEditor`: first non-empty variable of `envs` wins, else `vi`
/// (`notepad` on Windows); an editor with spaces is split on spaces unless it
/// contains quotes or a backslash, which are punted to the shell.
pub fn default_env_editor(
    envs: &[&str],
    lookup: &dyn Fn(&str) -> Option<String>,
) -> (Vec<String>, bool) {
    let mut editor = String::new();
    for env in envs {
        if !env.is_empty() {
            editor = lookup(env).unwrap_or_default();
        }
        if !editor.is_empty() {
            break;
        }
    }
    if editor.is_empty() {
        editor = if cfg!(windows) { "notepad" } else { "vi" }.to_string();
    }
    if !editor.contains(' ') {
        return (vec![editor], false);
    }
    if !editor.contains(['"', '\'', '\\']) {
        return (editor.split(' ').map(str::to_string).collect(), false);
    }
    // rather than parse the shell arguments ourselves, punt to the shell
    let mut args = default_env_shell(lookup);
    args.push(editor);
    (args, true)
}

impl Editor {
    /// `NewDefaultEditor`.
    pub fn new_default(envs: &[&str]) -> Editor {
        let (args, shell) = default_env_editor(envs, &|k| std::env::var(k).ok());
        Editor { args, shell }
    }

    /// `Editor.args` (launcher_others.go): `%q` quotes the path.
    pub fn args_for(&self, path: &str) -> Vec<String> {
        let mut args = self.args.clone();
        if self.shell {
            let last = args.pop().unwrap_or_default();
            args.push(format!("{last} {path:?}"));
        } else {
            args.push(path.to_string());
        }
        args
    }

    /// `Editor.Launch` (launcher_others.go).
    pub fn launch(&self, path: &std::path::Path) -> Result<()> {
        if self.args.is_empty() {
            anyhow::bail!("no editor defined, can't open {}", path.display());
        }
        let abs = std::path::absolute(path)?;
        let args = self.args_for(&abs.to_string_lossy());
        match Command::new(&args[0]).args(&args[1..]).status() {
            Ok(st) if st.success() => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                anyhow::bail!("unable to launch the editor {:?}", self.args.join(" "))
            }
            _ => anyhow::bail!(
                "there was a problem with the editor {:?}",
                self.args.join(" ")
            ),
        }
    }

    /// `Editor.LaunchTempFile`: returns the edited bytes and the temp path
    /// (kept for the caller to clean up).
    pub fn launch_temp_file(
        &self,
        prefix: &str,
        suffix: &str,
        content: &[u8],
    ) -> Result<(Vec<u8>, std::path::PathBuf)> {
        let file = tempfile::Builder::new()
            .prefix(prefix)
            .suffix(suffix)
            .tempfile()?;
        let (_, path) = file.keep().map_err(|e| e.error)?;
        if let Err(e) = fs::write(&path, content) {
            let _ = fs::remove_file(&path);
            return Err(e.into());
        }
        self.launch(&path)?;
        let bytes = fs::read(&path)?;
        Ok((bytes, path))
    }
}

use crate::commands::create_common::{create_or_update_annotation, get_validation_directive};
use crate::commands::describe::typed::status_message;
use crate::commands::get::OutputFormat;
use crate::commands::label::patch_url;
use crate::commands::patch::{print_object, printer};
use crate::discovery::{ResourceMapping, RestMapper};
use crate::ops::build_path;
use crate::record::Recorder;
use crate::resource_builder::{
    aggregate, build_targets, file_target, resource_requests, Selection, Target,
};
use crate::validation::Validator;
use anyhow::{anyhow, bail, Context, Result};
use kubernetes_rs_client::api_status::{self, ApiStatusError};
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::patch::three_way::{
    create_merge_patch, create_two_way_merge_patch, require_key_unchanged,
    require_metadata_key_unchanged, CreatePatchError,
};
use kubernetes_rs_common::patch::{PatchSchema, PatchType};
use serde_json::Value;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;

/// `EditOptions` (kubectl/pkg/cmd/util/editor/editoptions.go) as the flags of
/// cmd/edit/edit.go fill it.
#[derive(Debug, Clone, Default)]
pub struct EditArgs {
    /// `TYPE NAME...`, `TYPE/NAME...` or `TYPE1,TYPE2`.
    pub args: Vec<String>,
    pub namespace: String,
    pub enforce_namespace: bool,
    /// `-f/--filename`.
    pub filenames: Vec<String>,
    /// `-R/--recursive`.
    pub recursive: bool,
    /// `-k/--kustomize`.
    pub kustomize: Option<String>,
    /// `-o/--output`: json edits JSON; also the format of the result.
    pub output: Option<String>,
    pub show_managed_fields: bool,
    /// `--output-patch`.
    pub output_patch: bool,
    /// Defaults to `true` on Windows (`edit.go`: `WindowsLineEndings: goruntime.GOOS == "windows"`).
    pub windows_line_endings: bool,
    /// `--subresource`: edit e.g. `status` of the object.
    pub subresource: Option<String>,
    /// `--record`: `Recorder.Record` in `EditOptions.visitAnnotation`.
    pub recorder: Recorder,
    /// `--save-config` (`ApplyAnnotation`).
    pub save_config: bool,
    /// `--validate`; `None` is its default, strict.
    pub validate: Option<String>,
    /// `--field-manager`, default `kubectl-edit`.
    pub field_manager: String,
}

/// Finish with the file the user edited, as `EditOptions.Run`: removed on
/// success, otherwise kept and named (`preservedFile`, editoptions.go).
pub fn preserve_on_error<T>(result: Result<T>, path: &std::path::Path) -> Result<T> {
    if result.is_ok() {
        let _ = fs::remove_file(path);
    } else if path.exists() {
        eprintln!(
            "A copy of your changes has been stored to \"{}\"",
            path.display()
        );
    }
    result
}

/// `crlf.NewCRLFWriter`: every `\n` not already preceded by `\r` becomes `\r\n`.
pub fn to_crlf(s: &str) -> String {
    s.replace("\r\n", "\n").replace('\n', "\r\n")
}

/// `editHeader.writeTo`; `apply_mode` is `ApplyEditMode`.
pub(crate) fn header(reasons: &[String], apply_mode: bool) -> String {
    let mut out = String::from(if apply_mode {
        "# Please edit the 'last-applied-configuration' annotations below.\n\
         # Lines beginning with a '#' will be ignored, and an empty file will abort the edit.\n\
         #\n"
    } else {
        "# Please edit the object below. Lines beginning with a '#' will be ignored,\n\
         # and an empty file will abort the edit. If an error occurs while saving this file will be\n\
         # reopened with the relevant failures.\n\
         #\n"
    });
    for reason in reasons {
        out.push_str(&format!("# {}\n#\n", hash_on_line_break(reason)));
    }
    out
}

/// `hashOnLineBreak`: every continuation line is a comment too.
fn hash_on_line_break(s: &str) -> String {
    let mut lines = s.split('\n');
    let mut out = lines.next().unwrap_or_default().to_string();
    for line in lines {
        out.push_str(if line.starts_with('#') || line.is_empty() {
            "\n"
        } else {
            "\n# "
        });
        out.push_str(line);
    }
    out
}

/// `cmdutil.ManualStrip`: drop the comment lines (not `#!`).
pub(crate) fn manual_strip(text: &str) -> String {
    text.split_inclusive('\n')
        .filter(|line| {
            let line = line.trim();
            !line.starts_with('#') || line.starts_with("#!")
        })
        .collect()
}

/// `cmdutil.StripComments`: the content as data, or without its comment lines
/// when it does not parse.
pub(crate) fn strip_comments(text: &str) -> Result<Value, String> {
    serde_yaml::from_str(text).map_err(|_| manual_strip(text))
}

/// `hasLines`: some line is neither blank nor a comment.
pub(crate) fn has_lines(text: &str) -> bool {
    text.lines()
        .map(str::trim)
        .any(|l| !l.is_empty() && !l.starts_with('#'))
}

/// `preservedFile`: say where the user's edits are.
pub(crate) fn preserved(e: anyhow::Error, file: Option<&PathBuf>) -> anyhow::Error {
    if let Some(file) = file.filter(|f| f.exists()) {
        eprintln!(
            "A copy of your changes has been stored to \"{}\"",
            file.display()
        );
    }
    e
}

/// `metadata.uid`, the key `extractManagedFields` saves them under.
/// The header reason `editResults.addError` records for text that fails the
/// schema (`editoptions.go:318-324,832-852`).
pub(crate) fn invalid_reason(resource: &str, name: &str, error: &anyhow::Error) -> String {
    format!(
        "{resource} \"{name}\" was not valid:\n* <nil>: Invalid value: \"The edited file failed validation\": {error}"
    )
}

/// `<resource>[.<group>]` of an object's API path, as `addError` names it.
pub(crate) fn resource_of(path: &str) -> String {
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let plural = parts.len().checked_sub(2).map_or("", |i| parts[i]);
    match parts.as_slice() {
        ["apis", group, ..] => format!("{plural}.{group}"),
        _ => plural.to_string(),
    }
}

/// One object in the editor: the editor loop of `EditOptions.Run`.
pub(crate) struct EditSession<'a> {
    pub editor: &'a Editor,
    pub validator: Validator,
    pub apply_mode: bool,
    pub json: bool,
    pub windows_line_endings: bool,
    pub resource: String,
    pub name: &'a str,
}

impl EditSession<'_> {
    /// Edit `original`, reopening the editor while the text fails the schema.
    /// The text and the file holding it, or `None` when nothing is to be saved.
    pub async fn run(&mut self, original: &str) -> Result<Option<(String, PathBuf)>> {
        let (resource, name) = (self.resource.as_str(), self.name);
        let suffix = if self.json { ".json" } else { ".yaml" };
        let mut reasons: Vec<String> = Vec::new();
        let mut edited = String::new();
        let mut file: Option<PathBuf> = None;
        loop {
            let mut text = if self.json {
                String::new()
            } else {
                header(&reasons, self.apply_mode)
            };
            let retry = !reasons.is_empty();
            text.push_str(&if retry {
                manual_strip(&edited)
            } else {
                original.to_string()
            });
            if self.windows_line_endings {
                text = to_crlf(&text);
            }
            let (bytes, path) = self
                .editor
                .launch_temp_file("kubectl-edit-", suffix, text.as_bytes())
                .map_err(|e| preserved(e, file.as_ref()))?;
            let previous = std::mem::replace(&mut edited, String::from_utf8_lossy(&bytes).into());
            if retry && strip_comments(&previous) == strip_comments(&edited) {
                return Err(preserved(
                    anyhow!("Edit cancelled, no valid changes were saved."),
                    Some(&path),
                ));
            }
            if let Some(old) = file.replace(path.clone()) {
                let _ = fs::remove_file(old);
            }
            if let Err(e) = self.validator.validate_bytes(&edited).await {
                eprintln!("error: {resource} \"{name}\" is invalid");
                reasons = vec![invalid_reason(resource, name, &e)];
                continue;
            }
            let cancelled = if strip_comments(original) == strip_comments(&edited) {
                "Edit cancelled, no changes made."
            } else if !has_lines(&edited) {
                "Edit cancelled, saved file was empty."
            } else {
                return Ok(Some((edited.replace("\r\n", "\n"), path)));
            };
            let _ = fs::remove_file(path);
            eprintln!("{cancelled}");
            return Ok(None);
        }
    }
}

/// `info.Object` of the builder and the mapping it was found through.
struct Info {
    target: Target,
    object: Value,
}

/// `<resource>[.<group>]`, as `editResults.addError` names it.
fn resource_string(mapping: &ResourceMapping) -> String {
    match mapping.group.as_str() {
        "" => mapping.plural.clone(),
        group => format!("{}.{group}", mapping.plural),
    }
}

fn object_path(info: &Info, subresource: &str) -> String {
    let mut path = build_path(
        &info.target.mapping,
        Some(&info.target.namespace),
        Some(&info.target.name),
    );
    if !subresource.is_empty() {
        path = format!("{path}/{subresource}");
    }
    path
}

/// The builder of `EditOptions.Complete`:
/// `ResourceTypeOrNameArgs(true, args...).FilenameParam(..).Latest().Flatten()`.
/// Objects from files are fetched again; any failure ends the command.
async fn originals(
    client: &ApiClient,
    a: &EditArgs,
    mapper: &mut RestMapper,
    subresource: &str,
) -> Result<Vec<Info>> {
    let mut selection = Selection {
        args: &a.args,
        namespace: &a.namespace,
        enforce_namespace: a.enforce_namespace,
        filenames: &a.filenames,
        recursive: a.recursive,
        kustomize: a.kustomize.as_deref(),
        ..Selection::default()
    };
    // `allowEmptySelector`: types without a name select everything.
    if !selection.from_files() {
        let pairs = resource_requests(&a.args)?;
        selection.all = !pairs.is_empty() && pairs.iter().all(|(_, name)| name.is_none());
    }
    let from_files = selection.from_files();
    let (targets, mut errs) = build_targets(client, &selection, mapper).await?;
    let mut infos = Vec::new();
    for mut target in targets {
        let listed = target.object.take().filter(|_| !from_files);
        let mut info = Info {
            target,
            object: Value::Null,
        };
        info.object = match listed {
            Some(object) => object,
            None => match client.get::<Value>(&object_path(&info, subresource)).await {
                Ok(object) => object,
                Err(GetError::NotFound(status)) => {
                    errs.push(status.into());
                    continue;
                }
                Err(GetError::Other(e)) => {
                    errs.push(e);
                    continue;
                }
            },
        };
        // A typed list's items carry no type of their own.
        if let Some(object) = info.object.as_object_mut() {
            let m = &info.target.mapping;
            let api_version = match m.group.as_str() {
                "" => m.version.clone(),
                group => format!("{group}/{}", m.version),
            };
            object
                .entry("apiVersion")
                .or_insert_with(|| api_version.into());
            object
                .entry("kind")
                .or_insert_with(|| m.kind.clone().into());
        }
        infos.push(info);
    }
    match aggregate(errs) {
        Some(e) => Err(e),
        None if infos.is_empty() => Err(anyhow!("edit cancelled, no objects found")),
        None => Ok(infos),
    }
}

fn uid(object: &Value) -> Option<&Value> {
    object.pointer("/metadata/uid")
}

/// `restoreManagedFields`: the edited object gets back what the object of the
/// same uid had, whatever was typed in the editor.
pub(crate) fn restore_managed_fields<'a>(
    originals: impl IntoIterator<Item = &'a Value>,
    edited: &mut Value,
) {
    let saved = originals
        .into_iter()
        .find(|o| uid(o) == uid(edited))
        .and_then(|o| o.pointer("/metadata/managedFields"))
        .cloned();
    if let Some(m) = edited.get_mut("metadata").and_then(Value::as_object_mut) {
        match saved {
            Some(fields) => {
                m.insert("managedFields".into(), fields);
            }
            None => {
                m.remove("managedFields");
            }
        }
    }
}

/// The text the editor is given, without the header (`extractManagedFields`,
/// then `editPrinterOptions.PrintObj`): several objects are a `List`.
fn serialize(infos: &[Info], format: Option<&OutputFormat>) -> Result<String> {
    let mut objects: Vec<Value> = infos.iter().map(|i| i.object.clone()).collect();
    for object in &mut objects {
        if let Some(m) = object.get_mut("metadata").and_then(Value::as_object_mut) {
            m.remove("managedFields");
        }
    }
    let object = match objects.len() {
        1 => objects.remove(0),
        _ => serde_json::json!({
            "apiVersion": "v1", "items": objects, "kind": "List", "metadata": {}
        }),
    };
    Ok(match format {
        Some(OutputFormat::Json) => format!("{}\n", serde_json::to_string_pretty(&object)?),
        Some(OutputFormat::Kyaml) => crate::printers::kyaml::to_kyaml(&object)?,
        _ => crate::printers::go_yaml::marshal(&object)?,
    })
}

/// `updatedResultGetter`: the objects of the edited text.
async fn parse(
    client: &ApiClient,
    a: &EditArgs,
    mapper: &mut RestMapper,
    text: &str,
) -> Result<Vec<Info>> {
    let selection = Selection {
        namespace: &a.namespace,
        ..Selection::default()
    };
    let mut infos = Vec::new();
    for object in crate::manifest::parse_objects(text)? {
        let namespace = crate::ops::value_namespace(&object).unwrap_or_default();
        let name = crate::ops::value_name(&object).unwrap_or_default();
        let mut target = file_target(client, &selection, mapper, object)
            .await
            .map_err(|e| {
                anyhow!("resource mapping not found for name: {name:?} namespace: {namespace:?} from \"edited-file\": {e}\nensure CRDs are installed first")
            })?;
        let object = target.object.take().context("missing object")?;
        infos.push(Info { target, object });
    }
    Ok(infos)
}

/// `editResults`: why objects could not be saved.
#[derive(Default)]
struct Results {
    /// The header of the next session.
    reasons: Vec<String>,
    retryable: usize,
    not_found: usize,
    invalid: usize,
}

impl Results {
    /// `editResults.addError`.
    fn add_error(&mut self, error: &anyhow::Error, info: &Info) -> String {
        let resource = resource_string(&info.target.mapping);
        let name = &info.target.name;
        if api_status::is_invalid(error) {
            self.invalid += 1;
            let mut reason = format!("{resource} \"{name}\" was not valid");
            if let Some(status) = error.downcast_ref::<ApiStatusError>() {
                let causes: String = status
                    .details
                    .iter()
                    .flat_map(|details| details.cause_fields.iter())
                    .zip(&status.cause_messages)
                    .map(|(field, message)| format!("\n* {field}: {message}"))
                    .collect();
                if !causes.is_empty() {
                    reason = format!("{reason}:{causes}");
                }
            }
            self.reasons.push(reason);
            format!("error: {resource} \"{name}\" is invalid")
        } else if api_status::is_not_found(error) {
            self.not_found += 1;
            format!("error: {resource} \"{name}\" could not be found on the server")
        } else {
            self.retryable += 1;
            format!(
                "error: {resource} \"{name}\" could not be patched: {}",
                status_message(&error.to_string())
            )
        }
    }
}

/// The patch of `visitToPatch`: strategic for a kind with patch metadata, else
/// a JSON merge patch.
fn create_patch(
    mapping: &ResourceMapping,
    original: &Value,
    edited: &Value,
) -> Result<(Value, PatchType)> {
    const CHANGED: &str = "At least one of apiVersion, kind and name was changed";
    let preconditions = [
        require_key_unchanged("apiVersion"),
        require_key_unchanged("kind"),
        require_metadata_key_unchanged("name"),
        require_key_unchanged("managedFields"),
    ];
    match PatchSchema::for_kind(&mapping.group, &mapping.version, &mapping.kind) {
        Some(schema) => {
            let patch = create_two_way_merge_patch(
                &serde_json::to_vec(original)?,
                &serde_json::to_vec(edited)?,
                &schema,
                &preconditions,
            )
            .map_err(|e| match e {
                CreatePatchError::PreconditionFailed(_) => anyhow!(CHANGED),
                e => e.into(),
            })?;
            Ok((patch, PatchType::StrategicMergePatch))
        }
        None => {
            let (Some(original), Some(edited)) = (original.as_object(), edited.as_object()) else {
                return Err(anyhow!("the object is not a JSON object"));
            };
            let patch = create_merge_patch(original, edited);
            if !preconditions.iter().all(|holds| holds(&patch)) {
                return Err(anyhow!(CHANGED));
            }
            Ok((Value::Object(patch), PatchType::JsonMergePatch))
        }
    }
}

/// How the edited objects are saved and printed.
struct Save<'a> {
    client: &'a ApiClient,
    args: &'a EditArgs,
    validation: &'a str,
    format: Option<&'a OutputFormat>,
    subresource: &'a str,
}

impl Save<'_> {
    fn print(&self, out: &mut dyn Write, object: Value, operation: &str) -> Result<()> {
        print_object(
            out,
            self.format,
            object,
            operation,
            "none",
            self.args.show_managed_fields,
        )
    }

    /// `visitToPatch`.
    async fn patch(
        &self,
        originals: &[Info],
        updated: &[Info],
        results: &mut Results,
        out: &mut dyn Write,
    ) -> Result<()> {
        for info in updated {
            let original = originals
                .iter()
                .find(|o| uid(&o.object) == uid(&info.object))
                .ok_or_else(|| anyhow!("no original object found for {}", info.object))?;
            if original.object == info.object {
                self.print(out, info.object.clone(), "skipped")?;
                continue;
            }
            let (patch, patch_type) =
                create_patch(&info.target.mapping, &original.object, &info.object)?;
            if self.args.output_patch {
                writeln!(out, "Patch: {patch}")?;
            }
            let path = patch_url(
                &object_path(info, self.subresource),
                false,
                &self.args.field_manager,
            );
            let separator = if path.contains('?') { '&' } else { '?' };
            let path = format!("{path}{separator}fieldValidation={}", self.validation);
            match self
                .client
                .patch::<_, Value>(&path, &patch, patch_type.content_type())
                .await
            {
                Ok(patched) => self.print(out, patched, "edited")?,
                Err(e) => eprintln!("{}", results.add_error(&e, info)),
            }
        }
        Ok(())
    }
}

/// `EditOptions.Run` in `NormalEditMode`. `false` is `cmdutil.ErrExit`: the
/// command failed and has said why.
pub async fn execute(client: &ApiClient, a: &EditArgs, out: &mut dyn Write) -> Result<bool> {
    let format = printer(a.output.as_deref())?;
    // `editPrinterOptions`: the editor's printer knows these only.
    if !matches!(
        format,
        None | Some(OutputFormat::Json | OutputFormat::Yaml | OutputFormat::Kyaml)
    ) {
        bail!(
            "unable to match a printer suitable for the output format \"{}\", allowed formats are: json,kyaml,yaml",
            a.output.as_deref().unwrap_or_default()
        );
    }
    let json = format == Some(OutputFormat::Json);
    // `GetValidationDirective`: `--validate` defaults to strict.
    let validation = get_validation_directive(a.validate.as_deref().unwrap_or("strict"))?;
    let subresource = a.subresource.as_deref().unwrap_or("");
    let mut mapper = RestMapper::from_server(client).await?;
    let originals = originals(client, a, &mut mapper, subresource).await?;
    let save = Save {
        client,
        args: a,
        validation,
        format: format.as_ref(),
        subresource,
    };
    // `editor.NewDefaultEditor(editorEnvs())`: KUBE_EDITOR, then EDITOR.
    let editor = Editor::new_default(&["KUBE_EDITOR", "EDITOR"]);
    let suffix = if json { ".json" } else { ".yaml" };
    let mut validator = Validator::new(client, validation);

    let original = serialize(&originals, format.as_ref())?;
    let mut reasons: Vec<String> = Vec::new();
    let mut contains_error = false;
    let mut edited = String::new();
    let mut file: Option<PathBuf> = None;
    loop {
        let mut text = if json {
            String::new()
        } else {
            header(&reasons, false)
        };
        // After an error the user's edits are reopened.
        if contains_error {
            text.push_str(&manual_strip(&edited));
        } else {
            text.push_str(&original);
        }
        if a.windows_line_endings {
            text = to_crlf(&text);
        }
        let (bytes, path) = editor
            .launch_temp_file("kubectl-edit-", suffix, text.as_bytes())
            .map_err(|e| preserved(e, file.as_ref()))?;
        let previous = std::mem::replace(&mut edited, String::from_utf8_lossy(&bytes).into());
        if contains_error && strip_comments(&previous) == strip_comments(&edited) {
            return Err(preserved(
                anyhow!("Edit cancelled, no valid changes were saved."),
                Some(&path),
            ));
        }
        if let Some(old) = file.replace(path.clone()) {
            let _ = fs::remove_file(old);
        }
        if let Err(e) = validator.validate_bytes(&edited).await {
            let info = &originals[0];
            let resource = resource_string(&info.target.mapping);
            eprintln!("error: {resource} \"{}\" is invalid", info.target.name);
            reasons = vec![invalid_reason(&resource, &info.target.name, &e)];
            contains_error = true;
            continue;
        }
        if strip_comments(&original) == strip_comments(&edited) {
            let _ = fs::remove_file(path);
            eprintln!("Edit cancelled, no changes made.");
            return Ok(true);
        }
        if !has_lines(&edited) {
            let _ = fs::remove_file(path);
            eprintln!("Edit cancelled, saved file was empty.");
            return Ok(true);
        }
        let mut updated = match parse(client, a, &mut mapper, &edited).await {
            Ok(updated) => updated,
            Err(e) => {
                reasons = vec![format!("The edited file had a syntax error: {e}")];
                contains_error = true;
                continue;
            }
        };
        let mut results = Results::default();
        let saved = async {
            for info in &mut updated {
                restore_managed_fields(originals.iter().map(|o| &o.object), &mut info.object);
                // `RequireNamespace`.
                if info.target.mapping.namespaced {
                    let ns = &info.target.namespace;
                    if *ns != a.namespace {
                        bail!("the namespace from the provided object \"{ns}\" does not match the namespace \"{}\". You must pass '--namespace={ns}' to perform this operation.", a.namespace);
                    }
                    info.object["metadata"]["namespace"] = a.namespace.clone().into();
                }
            }
            // `visitAnnotation`.
            for info in &mut updated {
                if a.save_config {
                    create_or_update_annotation(true, &mut info.object);
                }
                a.recorder.record(&mut info.object);
            }
            save.patch(&originals, &updated, &mut results, out).await
        }
        .await;
        saved.map_err(|e| preserved(e, file.as_ref()))?;

        if results.retryable > 0 {
            eprintln!(
                "You can run `kubectl replace -f {}` to try this update again.",
                path.display()
            );
            return Ok(false);
        }
        if results.not_found > 0 {
            eprintln!(
                "The edits you made on deleted resources have been saved to \"{}\"",
                path.display()
            );
            return Ok(false);
        }
        if results.invalid == 0 {
            let _ = fs::remove_file(path);
            return Ok(true);
        }
        contains_error = !results.reasons.is_empty();
        reasons = results.reasons;
    }
}
