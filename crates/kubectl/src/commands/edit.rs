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

use crate::commands::create_common::get_validation_directive;
use crate::record::Recorder;
use crate::validation::Validator;
use anyhow::{anyhow, Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// `EditOptions` flags (kubectl/pkg/cmd/util/editor/editoptions.go,
/// cmd/edit/edit.go): `--windows-line-endings`, `--subresource`.
#[derive(Debug, Clone, Default)]
pub struct EditFlags {
    /// Defaults to `true` on Windows (`edit.go`: `WindowsLineEndings: goruntime.GOOS == "windows"`).
    pub windows_line_endings: bool,
    /// `--subresource`: edit e.g. `status` or `scale` of the object.
    pub subresource: Option<String>,
    /// `--record`: `Recorder.Record` in `EditOptions.visitAnnotation`.
    pub recorder: Recorder,
    /// `--save-config` (`ApplyAnnotation`).
    pub save_config: bool,
    /// `--validate`; `None` is its default, strict.
    pub validate: Option<String>,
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

/// Edit a resource in an editor
pub async fn execute(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: &str,
    output_format: &str,
) -> Result<()> {
    execute_with(
        client,
        resource_type,
        name,
        namespace,
        output_format,
        &EditFlags::default(),
    )
    .await
}

/// [`execute`] with the `--windows-line-endings` / `--subresource` flags. A
/// resource type outside the built-in table (e.g. a CRD) is resolved through
/// discovery, as the resource builder does upstream.
pub async fn execute_with(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: &str,
    output_format: &str,
    flags: &EditFlags,
) -> Result<()> {
    // `editor.NewDefaultEditor(editorEnvs())`: KUBE_EDITOR, then EDITOR
    // (editoptions.go `editorEnvs`).
    let editor = Editor::new_default(&["KUBE_EDITOR", "EDITOR"]);

    // Get API path for resource
    let mut api_path = match get_resource_api_path(resource_type, namespace, name) {
        Ok(p) => p,
        Err(_) => {
            let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
            let m = mapper
                .resolve_or_refresh(client, resource_type)
                .await
                .ok_or_else(|| {
                    anyhow::anyhow!("the server doesn't have a resource type \"{resource_type}\"")
                })?;
            crate::ops::build_path(m, Some(namespace), Some(name))
        }
    };
    let object_path = api_path.clone();
    if let Some(sub) = flags.subresource.as_deref().filter(|s| !s.is_empty()) {
        api_path = format!("{api_path}/{sub}");
    }

    // Fetch current resource
    let resource: serde_json::Value = client
        .get(&api_path)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to get {} {}: {}", resource_type, name, e))?;

    // Convert to desired format
    let content = if output_format == "json" {
        serde_json::to_string_pretty(&resource)?
    } else {
        serde_yaml::to_string(&resource)?
    };

    // `GetValidationDirective`: `--validate` defaults to strict.
    let directive = get_validation_directive(flags.validate.as_deref().unwrap_or("strict"))?;
    let mut session = EditSession {
        editor: &editor,
        validator: Validator::new(client, directive),
        apply_mode: false,
        json: output_format == "json",
        windows_line_endings: flags.windows_line_endings,
        resource: resource_of(&object_path),
        name,
    };
    let Some((edited_content, temp_path)) = session.run(&content).await? else {
        return Ok(());
    };
    let saved = async {
        // Parse edited content
        let mut edited_resource: serde_json::Value = if output_format == "json" {
            serde_json::from_str(&edited_content).context("Failed to parse edited JSON")?
        } else {
            serde_yaml::from_str(&edited_content).context("Failed to parse edited YAML")?
        };

        // `visitAnnotation` (editoptions.go), after the no-change check:
        // `CreateOrUpdateAnnotation` under `--save-config`, then the recorder.
        if flags.save_config {
            crate::commands::apply::set_last_applied_annotation(&mut edited_resource);
        }
        flags.recorder.record(&mut edited_resource);

        // Update resource
        let _updated: serde_json::Value = client
            .put(
                &format!("{api_path}?fieldValidation={directive}"),
                &edited_resource,
            )
            .await
            .context("Failed to update resource")?;
        anyhow::Ok(())
    }
    .await;
    preserve_on_error(saved, &temp_path)?;

    println!("{}/{} edited", resource_type, name);

    Ok(())
}

pub fn get_resource_api_path(resource_type: &str, namespace: &str, name: &str) -> Result<String> {
    Ok(match resource_type {
        "pod" | "pods" | "po" => format!("/api/v1/namespaces/{}/pods/{}", namespace, name),
        "service" | "services" | "svc" => {
            format!("/api/v1/namespaces/{}/services/{}", namespace, name)
        }
        "deployment" | "deployments" | "deploy" => format!(
            "/apis/apps/v1/namespaces/{}/deployments/{}",
            namespace, name
        ),
        "statefulset" | "statefulsets" | "sts" => format!(
            "/apis/apps/v1/namespaces/{}/statefulsets/{}",
            namespace, name
        ),
        "daemonset" | "daemonsets" | "ds" => {
            format!("/apis/apps/v1/namespaces/{}/daemonsets/{}", namespace, name)
        }
        "replicaset" | "replicasets" | "rs" => format!(
            "/apis/apps/v1/namespaces/{}/replicasets/{}",
            namespace, name
        ),
        "job" | "jobs" => format!("/apis/batch/v1/namespaces/{}/jobs/{}", namespace, name),
        "cronjob" | "cronjobs" | "cj" => {
            format!("/apis/batch/v1/namespaces/{}/cronjobs/{}", namespace, name)
        }
        "configmap" | "configmaps" | "cm" => {
            format!("/api/v1/namespaces/{}/configmaps/{}", namespace, name)
        }
        "secret" | "secrets" => format!("/api/v1/namespaces/{}/secrets/{}", namespace, name),
        "serviceaccount" | "serviceaccounts" | "sa" => {
            format!("/api/v1/namespaces/{}/serviceaccounts/{}", namespace, name)
        }
        "ingress" | "ingresses" | "ing" => format!(
            "/apis/networking.k8s.io/v1/namespaces/{}/ingresses/{}",
            namespace, name
        ),
        "persistentvolumeclaim" | "persistentvolumeclaims" | "pvc" => format!(
            "/api/v1/namespaces/{}/persistentvolumeclaims/{}",
            namespace, name
        ),
        "persistentvolume" | "persistentvolumes" | "pv" => {
            format!("/api/v1/persistentvolumes/{}", name)
        }
        "storageclass" | "storageclasses" | "sc" => {
            format!("/apis/storage.k8s.io/v1/storageclasses/{}", name)
        }
        "namespace" | "namespaces" | "ns" => format!("/api/v1/namespaces/{}", name),
        "node" | "nodes" | "no" => format!("/api/v1/nodes/{}", name),
        "role" | "roles" => format!(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/{}/roles/{}",
            namespace, name
        ),
        "rolebinding" | "rolebindings" => format!(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/{}/rolebindings/{}",
            namespace, name
        ),
        "clusterrole" | "clusterroles" => {
            format!("/apis/rbac.authorization.k8s.io/v1/clusterroles/{}", name)
        }
        "clusterrolebinding" | "clusterrolebindings" => format!(
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/{}",
            name
        ),
        _ => anyhow::bail!("Unsupported resource type: {}", resource_type),
    })
}
