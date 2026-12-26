//! `rollout history|undo|restart|pause|resume` over the resources the builder
//! yields (`kubectl/pkg/cmd/rollout/rollout_{history,undo,restart,pause,resume}.go`
//! and `polymorphichelpers/object{restarter,pauser,resumer}.go`).

use super::pair_command::{infos, Info, PairArgs};
use super::patch::{print_object, printer};
use super::rollout_deployment;
use super::rollout_revisions::{self, RevisionedKind};
use crate::resource_builder::aggregate;
use crate::types::RolloutResourceArgs;
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::{json, Value};
use std::io::Write;

/// The namespace flags of the command line, resolved.
#[derive(Debug, Clone)]
pub struct Scope {
    pub namespace: String,
    /// `--namespace` was given.
    pub enforce_namespace: bool,
}

fn text<'a>(obj: &'a Value, pointer: &str) -> &'a str {
    obj.pointer(pointer).and_then(Value::as_str).unwrap_or("")
}

/// The builder chain all five commands share. `ResourceTypeOrNameArgs(true,
/// ...)`: a lone type selects every object of it.
pub(super) async fn resources(
    client: &ApiClient,
    r: &RolloutResourceArgs,
    scope: &Scope,
) -> Result<(Vec<Info>, Vec<anyhow::Error>)> {
    if r.args.is_empty() && r.filename.is_empty() && r.kustomize.is_none() {
        bail!("required resource not specified");
    }
    let lone_type = matches!(r.args.as_slice(), [one] if !one.contains('/'));
    let a = PairArgs {
        args: r.args.clone(),
        namespace: scope.namespace.clone(),
        enforce_namespace: scope.enforce_namespace,
        filenames: r.filename.clone(),
        recursive: r.recursive,
        kustomize: r.kustomize.clone(),
        selector: r.selector.clone(),
        all: lone_type && r.selector.is_none(),
        ..Default::default()
    };
    let found = infos(client, &a, &r.args).await?;
    Ok((found.infos, found.errors))
}

/// `schema.GroupKind.String()`.
pub(super) fn group_kind(obj: &Value) -> String {
    let group = text(obj, "/apiVersion")
        .rsplit_once('/')
        .map_or("", |(g, _)| g);
    match group {
        "" => text(obj, "/kind").to_string(),
        group => format!("{}.{group}", text(obj, "/kind")),
    }
}

/// The kinds with a history viewer and rollbacker.
enum Workload {
    Deployment,
    Revisioned(RevisionedKind),
}

fn workload(obj: &Value) -> Option<Workload> {
    match group_kind(obj).as_str() {
        "Deployment.apps" => Some(Workload::Deployment),
        "DaemonSet.apps" => Some(Workload::Revisioned(RevisionedKind::DaemonSet)),
        "StatefulSet.apps" => Some(Workload::Revisioned(RevisionedKind::StatefulSet)),
        _ => None,
    }
}

/// `RolloutHistoryOptions.Run`.
pub async fn history(
    client: &ApiClient,
    r: &RolloutResourceArgs,
    scope: &Scope,
    revision: i64,
    out: &mut dyn Write,
) -> Result<()> {
    if revision < 0 {
        bail!("revision must be a positive integer: {revision}");
    }
    let format = printer(r.output.as_deref())?.map(super::get::OutputFormat::typed);
    let (found, mut errors) = resources(client, r, scope).await?;
    let mut documents = 0;
    for Info { object, .. } in found {
        let namespace = text(&object, "/metadata/namespace").to_string();
        let name = text(&object, "/metadata/name").to_string();
        let result: Result<()> = async {
            let kind = workload(&object).ok_or_else(|| {
                anyhow!(
                    "no history viewer has been implemented for {:?}",
                    group_kind(&object)
                )
            })?;
            if format.is_none() {
                let info = match kind {
                    Workload::Deployment => {
                        rollout_deployment::view_history(client, &namespace, &name, revision)
                            .await?
                    }
                    Workload::Revisioned(k) => {
                        rollout_revisions::view_history(client, k, &namespace, &name, revision)
                            .await?
                    }
                };
                let with_revision = match revision {
                    0 => String::new(),
                    n => format!("with revision #{n}"),
                };
                return print_object(
                    out,
                    None,
                    object.clone(),
                    &format!("{with_revision}\n{info}"),
                    "none",
                    false,
                );
            }
            let mut history = match kind {
                Workload::Deployment => {
                    rollout_deployment::history_objects(client, &namespace, &name).await?
                }
                Workload::Revisioned(k) => {
                    rollout_revisions::history_objects(client, k, &namespace, &name).await?
                }
            };
            if revision > 0 {
                let one = history
                    .remove(&revision)
                    .ok_or_else(|| anyhow!("unable to find the specified revision"))?;
                history = [(revision, one)].into();
            }
            for one in history.into_values() {
                // `YAMLPrinter` separates the documents it writes.
                if documents > 0 && matches!(format, Some(super::get::OutputFormat::Yaml)) {
                    writeln!(out, "---")?;
                }
                documents += 1;
                print_object(out, format.as_ref(), one, "", "none", r.show_managed_fields)?;
            }
            Ok(())
        }
        .await;
        errors.extend(result.err());
    }
    aggregate(errors).map_or(Ok(()), Err)
}

/// `UndoOptions.RunUndo`.
pub async fn undo(
    client: &ApiClient,
    r: &RolloutResourceArgs,
    scope: &Scope,
    to_revision: i64,
    dry_run: &str,
    out: &mut dyn Write,
) -> Result<()> {
    let dry_run = super::label::validate_dry_run(dry_run).map_err(anyhow::Error::msg)?;
    let format = printer(r.output.as_deref())?.map(super::get::OutputFormat::typed);
    let (found, mut errors) = resources(client, r, scope).await?;
    for Info { object, .. } in found {
        let namespace = text(&object, "/metadata/namespace");
        let name = text(&object, "/metadata/name");
        let operation = match workload(&object) {
            Some(Workload::Deployment) => {
                rollout_deployment::rollback(client, namespace, name, to_revision, dry_run).await
            }
            Some(Workload::Revisioned(k)) => {
                rollout_revisions::rollback(client, k, namespace, name, to_revision, dry_run).await
            }
            None => Err(anyhow!(
                "no rollbacker has been implemented for {:?}",
                group_kind(&object)
            )),
        };
        match operation {
            Ok(operation) => print_object(
                out,
                format.as_ref(),
                object,
                &operation,
                dry_run,
                r.show_managed_fields,
            )?,
            Err(e) => errors.push(e),
        }
    }
    aggregate(errors).map_or(Ok(()), Err)
}

/// The sub commands that patch each object.
#[derive(Debug, Clone, Copy)]
pub enum Action {
    Restart,
    Pause,
    Resume,
}

impl Action {
    /// `defaultObjectRestarter` / `defaultObjectPauser` /
    /// `defaultObjectResumer`: the strategic merge patch for `obj`.
    fn patch(self, obj: &Value, now: &str) -> Result<Value> {
        let deployment = group_kind(obj) == "Deployment.apps";
        let paused = obj.pointer("/spec/paused") == Some(&json!(true));
        match self {
            Self::Restart => {
                if workload(obj).is_none() {
                    bail!("restarting is not supported");
                }
                if deployment && paused {
                    bail!("can't restart paused deployment (run rollout resume first)");
                }
                let current = obj
                    .pointer("/spec/template/metadata/annotations")
                    .and_then(|a| a.get(RESTARTED_AT))
                    .and_then(Value::as_str);
                Ok(if current == Some(now) {
                    json!({})
                } else {
                    json!({"spec": {"template": {"metadata": {"annotations": {RESTARTED_AT: now}}}}})
                })
            }
            Self::Pause if !deployment => bail!("pausing is not supported"),
            Self::Pause if paused => bail!("is already paused"),
            Self::Pause => Ok(json!({"spec": {"paused": true}})),
            Self::Resume if !deployment => bail!("resuming is not supported"),
            Self::Resume if !paused => bail!("is not paused"),
            // `paused` is `omitempty`: false is a removed field.
            Self::Resume => Ok(json!({"spec": {"paused": null}})),
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Self::Restart => "restarted",
            Self::Pause => "paused",
            Self::Resume => "resumed",
        }
    }
}

const RESTARTED_AT: &str = "kubectl.kubernetes.io/restartedAt";

/// `RestartOptions.RunRestart`, `PauseOptions.RunPause` and
/// `ResumeOptions.RunResume`.
pub async fn patch_each(
    client: &ApiClient,
    r: &RolloutResourceArgs,
    scope: &Scope,
    action: Action,
    field_manager: &str,
    out: &mut dyn Write,
) -> Result<()> {
    let format = printer(r.output.as_deref())?.map(super::get::OutputFormat::typed);
    let (found, mut errors) = resources(client, r, scope).await?;
    if found.is_empty() && errors.is_empty() {
        eprintln!("No resources found in {} namespace.", scope.namespace);
        return Ok(());
    }
    // Go's `time.RFC3339`.
    let now = chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for Info { path, object } in found {
        let path = path.unwrap_or_default();
        let name = text(&object, "/metadata/name");
        let patch = match action.patch(&object, &now) {
            Ok(patch) => patch,
            Err(e) => {
                let group = text(&object, "/apiVersion")
                    .rsplit_once('/')
                    .map_or(String::new(), |(g, _)| format!(".{g}"));
                let resource = path.rsplit('/').nth(1).unwrap_or_default();
                errors.push(anyhow!("error: {resource}{group} {name:?} {e}"));
                continue;
            }
        };
        if patch == json!({}) {
            errors.push(anyhow!("failed to create patch for {name}: if restart has already been triggered within the past second, please wait before attempting to trigger another"));
            continue;
        }
        let url = super::label::patch_url(&path, false, field_manager);
        match client
            .patch::<_, Value>(&url, &patch, "application/strategic-merge-patch+json")
            .await
        {
            Ok(patched) => print_object(
                out,
                format.as_ref(),
                patched,
                action.operation(),
                "none",
                r.show_managed_fields,
            )?,
            Err(e) => errors.push(anyhow!("failed to patch: {e}")),
        }
    }
    aggregate(errors).map_or(Ok(()), Err)
}
