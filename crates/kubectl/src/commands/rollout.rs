use super::rollout_resources::{self, Action, Scope};
use crate::resource_builder::aggregate;
use crate::types::{RolloutCommands, RolloutResourceArgs};
use anyhow::Result;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::reflector::ApiListWatch;
use kubernetes_rs_client::watch::WatchEvent;
use kubernetes_rs_client::watch_until::{
    until_with_sync, Context as WaitContext, UntilError, WatchItem,
};
use serde_json::Value;
use std::sync::Arc;

/// Execute rollout commands
pub async fn execute(
    client: &ApiClient,
    command: RolloutCommands,
    default_namespace: &str,
    enforce_namespace: bool,
) -> Result<()> {
    run(
        client,
        command,
        default_namespace,
        enforce_namespace,
        &mut std::io::stdout(),
    )
    .await
}

/// [`execute`] writing to `out` (`status` still prints to stdout).
pub async fn run(
    client: &ApiClient,
    command: RolloutCommands,
    default_namespace: &str,
    enforce_namespace: bool,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    let scope = |namespace: &Option<String>| Scope {
        namespace: namespace
            .clone()
            .unwrap_or_else(|| default_namespace.to_string()),
        enforce_namespace: enforce_namespace || namespace.is_some(),
    };
    match command {
        RolloutCommands::Status {
            args,
            namespace,
            filename,
            recursive,
            kustomize,
            watch,
            revision,
            timeout,
            selector,
        } => {
            let scope = scope(&namespace);
            let resources = RolloutResourceArgs {
                args,
                filename,
                recursive,
                kustomize,
                selector,
                ..Default::default()
            };
            let opts = RolloutStatusOptions {
                watch,
                revision,
                timeout: Some(super::exec::parse_go_duration(&timeout)?),
            };
            rollout_status_run(client, &resources, &scope, &opts).await
        }
        RolloutCommands::History {
            resources,
            revision,
        } => {
            let scope = scope(&resources.namespace);
            rollout_resources::history(client, &resources, &scope, revision, out).await
        }
        RolloutCommands::Undo {
            resources,
            to_revision,
            dry_run,
        } => {
            let scope = scope(&resources.namespace);
            rollout_resources::undo(client, &resources, &scope, to_revision, &dry_run, out).await
        }
        RolloutCommands::Restart {
            resources,
            field_manager,
        } => {
            let scope = scope(&resources.namespace);
            let action = Action::Restart;
            rollout_resources::patch_each(client, &resources, &scope, action, &field_manager, out)
                .await
        }
        RolloutCommands::Pause {
            resources,
            field_manager,
        } => {
            let scope = scope(&resources.namespace);
            let action = Action::Pause;
            rollout_resources::patch_each(client, &resources, &scope, action, &field_manager, out)
                .await
        }
        RolloutCommands::Resume {
            resources,
            field_manager,
        } => {
            let scope = scope(&resources.namespace);
            let action = Action::Resume;
            rollout_resources::patch_each(client, &resources, &scope, action, &field_manager, out)
                .await
        }
    }
}

/// Options of `kubectl rollout status` (rollout_status.go `RolloutStatusOptions`).
#[derive(Debug, Clone)]
pub struct RolloutStatusOptions {
    /// `--watch` (default true): keep watching until the rollout is done.
    pub watch: bool,
    /// `--revision`: pin to a revision (0 = latest).
    pub revision: i64,
    /// `--timeout`: give up watching after this long (None = forever).
    pub timeout: Option<std::time::Duration>,
}

impl Default for RolloutStatusOptions {
    fn default() -> Self {
        Self {
            watch: true,
            revision: 0,
            timeout: None,
        }
    }
}

fn i64_at(v: &Value, path: &[&str]) -> i64 {
    let mut cur = v;
    for p in path {
        match cur.get(p) {
            Some(n) => cur = n,
            None => return 0,
        }
    }
    cur.as_i64().unwrap_or(0)
}

fn opt_i64_at(v: &Value, path: &[&str]) -> Option<i64> {
    let mut cur = v;
    for p in path {
        cur = cur.get(p)?;
    }
    cur.as_i64()
}

fn str_at<'a>(v: &'a Value, path: &[&str]) -> &'a str {
    let mut cur = v;
    for p in path {
        match cur.get(p) {
            Some(n) => cur = n,
            None => return "",
        }
    }
    cur.as_str().unwrap_or("")
}

/// `StatusViewerFor` + `StatusViewer.Status`
/// (`staging/src/k8s.io/kubectl/pkg/polymorphichelpers/rollout_status.go`,
/// release-1.35): returns the message, whether the rollout is done, or the
/// error. `Err((msg, done))` mirrors the DaemonSet/StatefulSet strategy error
/// that is returned together with `done=true`.
pub fn rollout_status_message(
    kind: &str,
    obj: &Value,
    revision: i64,
) -> std::result::Result<(String, bool), String> {
    match kind {
        "Deployment" => deployment_status(obj, revision),
        "DaemonSet" => daemon_set_status(obj),
        "StatefulSet" => stateful_set_status(obj),
        other => Err(format!("no status viewer has been implemented for {other}")),
    }
}

/// `DeploymentStatusViewer.Status`.
fn deployment_status(obj: &Value, revision: i64) -> std::result::Result<(String, bool), String> {
    let name = str_at(obj, &["metadata", "name"]);
    if revision > 0 {
        // deploymentutil.Revision: absent annotation is 0, else ParseInt.
        let deployment_rev = match obj
            .get("metadata")
            .and_then(|m| m.get("annotations"))
            .and_then(|a| a.get("deployment.kubernetes.io/revision"))
            .and_then(|v| v.as_str())
        {
            None => 0,
            Some(v) => v
                .parse::<i64>()
                .map_err(|e| format!("cannot get the revision of deployment \"{name}\": {e}"))?,
        };
        if revision != deployment_rev {
            return Err(format!(
                "desired revision ({revision}) is different from the running revision ({deployment_rev})"
            ));
        }
    }
    if i64_at(obj, &["metadata", "generation"]) <= i64_at(obj, &["status", "observedGeneration"]) {
        // GetDeploymentCondition(Progressing) / TimedOutReason
        let timed_out = obj
            .get("status")
            .and_then(|s| s.get("conditions"))
            .and_then(|c| c.as_array())
            .and_then(|cs| {
                cs.iter()
                    .find(|c| c.get("type").and_then(|t| t.as_str()) == Some("Progressing"))
            })
            .map(|c| c.get("reason").and_then(|r| r.as_str()) == Some("ProgressDeadlineExceeded"))
            .unwrap_or(false);
        if timed_out {
            return Err(format!(
                "deployment \"{name}\" exceeded its progress deadline"
            ));
        }
        let updated = i64_at(obj, &["status", "updatedReplicas"]);
        let replicas = i64_at(obj, &["status", "replicas"]);
        let available = i64_at(obj, &["status", "availableReplicas"]);
        if let Some(spec_replicas) = opt_i64_at(obj, &["spec", "replicas"]) {
            if updated < spec_replicas {
                return Ok((
                    format!("Waiting for deployment \"{name}\" rollout to finish: {updated} out of {spec_replicas} new replicas have been updated...\n"),
                    false,
                ));
            }
        }
        if replicas > updated {
            return Ok((
                format!("Waiting for deployment \"{name}\" rollout to finish: {} old replicas are pending termination...\n", replicas - updated),
                false,
            ));
        }
        if available < updated {
            return Ok((
                format!("Waiting for deployment \"{name}\" rollout to finish: {available} of {updated} updated replicas are available...\n"),
                false,
            ));
        }
        return Ok((
            format!("deployment \"{name}\" successfully rolled out\n"),
            true,
        ));
    }
    Ok((
        "Waiting for deployment spec update to be observed...\n".into(),
        false,
    ))
}

/// `DaemonSetStatusViewer.Status`. The upstream strategy error message names
/// `RollingUpdateStatefulSetStrategyType` (also "RollingUpdate").
fn daemon_set_status(obj: &Value) -> std::result::Result<(String, bool), String> {
    let name = str_at(obj, &["metadata", "name"]);
    // appsv1 defaults an empty type to RollingUpdate on the server side; an
    // object without the field is only produced by a defaulting-less caller.
    let strategy = str_at(obj, &["spec", "updateStrategy", "type"]);
    if strategy != "RollingUpdate" {
        return Err("rollout status is only available for RollingUpdate strategy type".into());
    }
    if i64_at(obj, &["metadata", "generation"]) <= i64_at(obj, &["status", "observedGeneration"]) {
        let updated = i64_at(obj, &["status", "updatedNumberScheduled"]);
        let desired = i64_at(obj, &["status", "desiredNumberScheduled"]);
        let available = i64_at(obj, &["status", "numberAvailable"]);
        if updated < desired {
            return Ok((
                format!("Waiting for daemon set \"{name}\" rollout to finish: {updated} out of {desired} new pods have been updated...\n"),
                false,
            ));
        }
        if available < desired {
            return Ok((
                format!("Waiting for daemon set \"{name}\" rollout to finish: {available} of {desired} updated pods are available...\n"),
                false,
            ));
        }
        return Ok((
            format!("daemon set \"{name}\" successfully rolled out\n"),
            true,
        ));
    }
    Ok((
        "Waiting for daemon set spec update to be observed...\n".into(),
        false,
    ))
}

/// `StatefulSetStatusViewer.Status`.
fn stateful_set_status(obj: &Value) -> std::result::Result<(String, bool), String> {
    if str_at(obj, &["spec", "updateStrategy", "type"]) != "RollingUpdate" {
        return Err("rollout status is only available for RollingUpdate strategy type".into());
    }
    let observed = i64_at(obj, &["status", "observedGeneration"]);
    if observed == 0 || i64_at(obj, &["metadata", "generation"]) > observed {
        return Ok((
            "Waiting for statefulset spec update to be observed...\n".into(),
            false,
        ));
    }
    let replicas = opt_i64_at(obj, &["spec", "replicas"]);
    let ready = i64_at(obj, &["status", "readyReplicas"]);
    let updated = i64_at(obj, &["status", "updatedReplicas"]);
    if let Some(r) = replicas {
        if ready < r {
            return Ok((
                format!("Waiting for {} pods to be ready...\n", r - ready),
                false,
            ));
        }
    }
    // The strategy type is RollingUpdate here, so upstream's
    // `RollingUpdate != nil` branch decides.
    if obj
        .get("spec")
        .and_then(|s| s.get("updateStrategy"))
        .and_then(|u| u.get("rollingUpdate"))
        .is_some_and(|v| !v.is_null())
    {
        if let (Some(r), Some(partition)) = (
            replicas,
            opt_i64_at(
                obj,
                &["spec", "updateStrategy", "rollingUpdate", "partition"],
            ),
        ) {
            if updated < r - partition {
                return Ok((
                    format!("Waiting for partitioned roll out to finish: {updated} out of {} new pods have been updated...\n", r - partition),
                    false,
                ));
            }
        }
        return Ok((
            format!("partitioned roll out complete: {updated} new pods have been updated...\n"),
            true,
        ));
    }
    let update_rev = str_at(obj, &["status", "updateRevision"]);
    let current_rev = str_at(obj, &["status", "currentRevision"]);
    if update_rev != current_rev {
        return Ok((
            format!("waiting for statefulset rolling update to complete {updated} pods at revision {update_rev}...\n"),
            false,
        ));
    }
    Ok((
        format!(
            "statefulset rolling update complete {} pods at revision {current_rev}...\n",
            i64_at(obj, &["status", "currentReplicas"])
        ),
        true,
    ))
}

/// `RolloutStatusOptions.Validate` (rollout_status.go:147).
pub fn validate_status_args(args: &[String], filenames: &[String], revision: i64) -> Result<()> {
    if args.is_empty() && filenames.is_empty() {
        anyhow::bail!("required resource not specified");
    }
    if revision < 0 {
        anyhow::bail!("revision must be a positive integer: {revision}");
    }
    Ok(())
}

/// `RolloutStatusOptions.Run` (rollout_status.go:160): every resource the
/// builder yields, `ContinueOnError`.
pub async fn rollout_status_run(
    client: &ApiClient,
    r: &RolloutResourceArgs,
    scope: &Scope,
    opts: &RolloutStatusOptions,
) -> Result<()> {
    let files: Vec<String> = r.filename.iter().chain(&r.kustomize).cloned().collect();
    validate_status_args(&r.args, &files, opts.revision)?;
    let (found, mut errors) = rollout_resources::resources(client, r, scope).await?;
    if found.is_empty() && errors.is_empty() {
        eprintln!("No resources found in {} namespace.", scope.namespace);
    }
    for info in found {
        let watched = match info.path {
            Some(path) => watch_status(client, &path, &info.object, opts).await,
            None => Err(anyhow::anyhow!("resource has no server path")),
        };
        errors.extend(watched.err());
    }
    aggregate(errors).map_or(Ok(()), Err)
}

/// `StatusViewerFor` (polymorphichelpers/rollout_status.go:35), then
/// `UntilWithSync` over the object selected by `metadata.name`: print each
/// status message and stop when done, or at once with `--watch=false`.
async fn watch_status(
    client: &ApiClient,
    path: &str,
    object: &Value,
    opts: &RolloutStatusOptions,
) -> Result<()> {
    let group_kind = rollout_resources::group_kind(object);
    let kind = match group_kind.as_str() {
        "Deployment.apps" => "Deployment",
        "DaemonSet.apps" => "DaemonSet",
        "StatefulSet.apps" => "StatefulSet",
        other => anyhow::bail!("no status viewer has been implemented for {other}"),
    };
    let (collection, name) = path.rsplit_once('/').unwrap_or(("", path));
    let lw = ApiListWatch::new(
        Arc::new(client.shared()),
        format!("{collection}?fieldSelector=metadata.name%3D{name}"),
    );
    let (watch, revision) = (opts.watch, opts.revision);
    let condition = Box::new(move |item: &WatchItem<Value>| match item {
        Ok(WatchEvent::Added(o) | WatchEvent::Modified(o)) => {
            let (msg, done) =
                rollout_status_message(kind, o, revision).map_err(anyhow::Error::msg)?;
            print!("{msg}");
            Ok(done || !watch)
        }
        // Not to silently watch a recreated object.
        Ok(WatchEvent::Deleted(_)) => Err(anyhow::anyhow!("object has been deleted")),
        _ => Ok(false),
    });
    // `ContextWithOptionalTimeout`: one per resource.
    let mut context = WaitContext::background();
    if let Some(timeout) = opts.timeout.filter(|t| !t.is_zero()) {
        context = context.with_timeout(timeout);
    }
    let (_, result) = until_with_sync(
        context,
        Arc::new(lw),
        |o: &Value| crate::ops::value_name(o).unwrap_or_default(),
        None,
        vec![condition],
    )
    .await;
    match result {
        Ok(()) => Ok(()),
        Err(UntilError::Condition(e)) => Err(e),
        Err(e) => Err(e.into()),
    }
}
