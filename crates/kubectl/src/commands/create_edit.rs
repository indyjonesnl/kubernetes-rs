//! `kubectl create --edit` and `kubectl create --raw`.
//!
//! `--edit` is `RunEditOnCreate` (kubectl/pkg/cmd/create/create.go:309-335):
//! `EditOptions.Run` (cmd/util/editor/editoptions.go:234) in
//! `EditBeforeCreateMode`, one editor session per object. As upstream, that
//! mode reads neither `--selector` nor `--dry-run`: the objects are created.
//! `--raw` is `rawhttp.RawPost` (cmd/util/rawhttp/raw.go).

use crate::commands::create::{read_sources, CreateFileArgs};
use crate::commands::create_common::{
    create_or_update_annotation, create_printer, create_query, get_validation_directive,
    DryRunStrategy,
};
use crate::commands::edit::{to_crlf, Editor};
use crate::commands::get::OutputFormat;
use crate::commands::patch::print_object;
use crate::discovery::RestMapper;
use crate::resource_builder::{aggregate, file_target, Selection, Target};
use anyhow::{anyhow, bail, Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::fs;
use std::io::Write;
use std::path::PathBuf;

/// The `--raw` checks of `CreateOptions.Validate` (create.go:154-180).
fn validate_raw<'a>(a: &'a CreateFileArgs, raw: &str, edit: bool) -> Result<&'a str> {
    if edit {
        bail!("--raw and --edit are mutually exclusive");
    }
    let [file] = a.files.as_slice() else {
        bail!("--raw can only use a single local file or stdin");
    };
    if file.starts_with("http://") || file.starts_with("https://") {
        bail!("--raw cannot read from a url");
    }
    if a.recursive {
        bail!("--raw and --recursive are mutually exclusive");
    }
    if a.selector.as_deref().is_some_and(|s| !s.is_empty()) {
        bail!("--raw and --selector (-l) are mutually exclusive");
    }
    if a.flags.output.as_deref().is_some_and(|o| !o.is_empty()) {
        bail!("--raw and --output are mutually exclusive");
    }
    crate::commands::get::raw_request_path(raw)?;
    Ok(file)
}

/// `kubectl create --raw URI -f FILE`: POST the file as it is and copy the
/// answer to `out`.
pub async fn raw(
    client: &ApiClient,
    a: &CreateFileArgs,
    uri: &str,
    edit: bool,
    out: &mut dyn Write,
) -> Result<()> {
    // `Complete` runs before `Validate`.
    get_validation_directive(&a.flags.validate)?;
    let file = validate_raw(a, uri, edit)?;
    let body = if file == "-" {
        let mut body = Vec::new();
        std::io::Read::read_to_end(&mut std::io::stdin(), &mut body)?;
        body
    } else {
        fs::read(file)?
    };
    let path = crate::commands::get::raw_request_path(uri)?;
    out.write_all(&client.post_raw(&path, body).await?)?;
    out.flush()?;
    Ok(())
}

/// `editHeader.writeTo` outside `ApplyEditMode`.
fn header(reasons: &[String]) -> String {
    let mut out = String::from(
        "# Please edit the object below. Lines beginning with a '#' will be ignored,\n\
         # and an empty file will abort the edit. If an error occurs while saving this file will be\n\
         # reopened with the relevant failures.\n\
         #\n",
    );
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
fn manual_strip(text: &str) -> String {
    text.split_inclusive('\n')
        .filter(|line| {
            let line = line.trim();
            !line.starts_with('#') || line.starts_with("#!")
        })
        .collect()
}

/// `cmdutil.StripComments`: the content as data, or without its comment lines
/// when it does not parse.
fn strip_comments(text: &str) -> Result<Value, String> {
    serde_yaml::from_str(text).map_err(|_| manual_strip(text))
}

/// `hasLines`: some line is neither blank nor a comment.
fn has_lines(text: &str) -> bool {
    text.lines()
        .map(str::trim)
        .any(|l| !l.is_empty() && !l.starts_with('#'))
}

/// `preservedFile`: say where the user's edits are.
fn preserved(e: anyhow::Error, file: Option<&PathBuf>) -> anyhow::Error {
    if let Some(file) = file.filter(|f| f.exists()) {
        eprintln!(
            "A copy of your changes has been stored to \"{}\"",
            file.display()
        );
    }
    e
}

/// `metadata.uid`, the key `extractManagedFields` saves them under.
fn uid(object: &Value) -> Option<&Value> {
    object.pointer("/metadata/uid")
}

/// `restoreManagedFields`: the edited object gets back what the object of the
/// same uid had, whatever was typed in the editor.
fn restore_managed_fields(original: &Value, edited: &mut Value) {
    let saved = original
        .pointer("/metadata/managedFields")
        .filter(|_| uid(original) == uid(edited))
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

/// What the builder's visitors leave in `info.Object`: the namespace of the
/// request (`SetNamespace`), none for a cluster-scoped object.
fn set_namespace(target: &Target, object: &mut Value) {
    if let Some(m) = object.get_mut("metadata").and_then(Value::as_object_mut) {
        if target.mapping.namespaced {
            m.insert("namespace".into(), target.namespace.clone().into());
        } else {
            m.remove("namespace");
        }
    }
}

/// How the edited objects are created and printed.
struct Create<'a> {
    client: &'a ApiClient,
    args: &'a CreateFileArgs,
    selection: Selection<'a>,
    validation: &'a str,
    format: Option<OutputFormat>,
    json: bool,
    windows_line_endings: bool,
}

/// `kubectl create --edit`.
pub async fn edit_on_create(
    client: &ApiClient,
    a: &CreateFileArgs,
    editor: &Editor,
    windows_line_endings: bool,
    out: &mut dyn Write,
) -> Result<()> {
    let validation = get_validation_directive(&a.flags.validate)?;
    let output = a.flags.output.as_deref().unwrap_or("");
    let format = create_printer(output)?;
    // `editPrinterOptions`: the editor's own printer knows json and yaml only.
    if !matches!(output.to_lowercase().as_str(), "" | "json" | "yaml") {
        bail!("unable to match a printer suitable for the output format \"{output}\", allowed formats are: json,yaml");
    }
    let mut errs = Vec::new();
    let mut validator = crate::validation::Validator::new(client, validation);
    let objects = read_sources(a, &mut validator, &mut errs).await?;
    let create = Create {
        client,
        args: a,
        selection: Selection {
            namespace: &a.namespace,
            enforce_namespace: a.enforce_namespace,
            ..Selection::default()
        },
        validation,
        format,
        json: output.eq_ignore_ascii_case("json"),
        windows_line_endings,
    };
    let mut mapper = RestMapper::from_server(client).await?;
    // `ContinueOnError`: a failed object does not stop the others.
    for (source, object) in objects {
        if let Err(e) = create.edit_one(editor, &mut mapper, object, out).await {
            errs.push(anyhow!("error when creating \"{source}\": {e}"));
        }
    }
    aggregate(errs).map_or(Ok(()), Err)
}

impl Create<'_> {
    async fn target(&self, mapper: &mut RestMapper, object: Value) -> Result<(Target, Value)> {
        let mut target = file_target(self.client, &self.selection, mapper, object).await?;
        let mut object = target.object.take().context("missing object")?;
        set_namespace(&target, &mut object);
        Ok((target, object))
    }

    /// The text the editor is given for `object`, without the header.
    fn serialize(&self, mut object: Value) -> Result<String> {
        // `extractManagedFields`.
        if let Some(m) = object.get_mut("metadata").and_then(Value::as_object_mut) {
            m.remove("managedFields");
        }
        Ok(if self.json {
            format!("{}\n", serde_json::to_string_pretty(&object)?)
        } else {
            serde_yaml::to_string(&object)?
        })
    }

    /// The objects of the edited text, or the syntax error to reopen with.
    async fn parse(&self, mapper: &mut RestMapper, text: &str) -> Result<Vec<(Target, Value)>> {
        let mut out = Vec::new();
        for object in crate::manifest::parse_objects(text)? {
            // The namespace is checked by the caller: it is no syntax error.
            let selection = Selection {
                namespace: &self.args.namespace,
                ..Selection::default()
            };
            let mut target = file_target(self.client, &selection, mapper, object).await?;
            let object = target.object.take().context("missing object")?;
            out.push((target, object));
        }
        Ok(out)
    }

    /// `editFn` of `EditOptions.Run` for one object.
    async fn edit_one(
        &self,
        editor: &Editor,
        mapper: &mut RestMapper,
        object: Value,
        out: &mut dyn Write,
    ) -> Result<()> {
        let (_, object) = self.target(mapper, object).await?;
        let original = self.serialize(object.clone())?;
        let mut reasons: Vec<String> = Vec::new();
        let mut edited = String::new();
        let mut file: Option<PathBuf> = None;
        let mut updated = loop {
            let mut text = if self.json {
                String::new()
            } else {
                header(&reasons)
            };
            // After an error the user's edits are reopened.
            let retry = !reasons.is_empty();
            text.push_str(&if retry {
                manual_strip(&edited)
            } else {
                original.clone()
            });
            if self.windows_line_endings {
                text = to_crlf(&text);
            }
            let suffix = if self.json { ".json" } else { ".yaml" };
            let (bytes, path) = editor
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
            if strip_comments(&original) == strip_comments(&edited) {
                let _ = fs::remove_file(path);
                eprintln!("Edit cancelled, no changes made.");
                return Ok(());
            }
            if !has_lines(&edited) {
                let _ = fs::remove_file(path);
                eprintln!("Edit cancelled, saved file was empty.");
                return Ok(());
            }
            match self.parse(mapper, &edited).await {
                Ok(updated) => break updated,
                Err(e) => reasons = vec![format!("The edited file had a syntax error: {e}")],
            }
        };
        for (_, edited) in &mut updated {
            restore_managed_fields(&object, edited);
        }
        self.create(updated, out)
            .await
            .map_err(|e| preserved(e, file.as_ref()))?;
        if let Some(file) = file {
            let _ = fs::remove_file(file);
        }
        Ok(())
    }

    /// `RequireNamespace`, `visitAnnotation` and `visitToCreate`.
    async fn create(&self, updated: Vec<(Target, Value)>, out: &mut dyn Write) -> Result<()> {
        let namespace = self.args.namespace.as_str();
        for (target, _) in &updated {
            if target.mapping.namespaced && target.namespace != namespace {
                let ns = &target.namespace;
                bail!("the namespace from the provided object \"{ns}\" does not match the namespace \"{namespace}\". You must pass '--namespace={ns}' to perform this operation.");
            }
        }
        for (target, mut object) in updated {
            set_namespace(&target, &mut object);
            create_or_update_annotation(self.args.flags.save_config, &mut object);
            self.args.recorder.record(&mut object);
            let ns = target.mapping.namespaced.then_some(namespace);
            let path = format!(
                "{}{}",
                crate::ops::build_path(&target.mapping, ns, None),
                // `RunEditOnCreate` sets it, whatever `--field-manager` says.
                create_query("kubectl-create", self.validation, DryRunStrategy::None)
            );
            let created: Value = self.client.post(&path, &object).await?;
            print_object(out, self.format.as_ref(), created, "created", "none", false)?;
        }
        Ok(())
    }
}
