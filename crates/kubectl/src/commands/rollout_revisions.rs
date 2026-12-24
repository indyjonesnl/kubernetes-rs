//! DaemonSet and StatefulSet rollout history and rollback, which live in
//! ControllerRevisions: `DaemonSetHistoryViewer`, `StatefulSetHistoryViewer`
//! (`kubectl/pkg/polymorphichelpers/history.go`) and `DaemonSetRollbacker`,
//! `StatefulSetRollbacker` (`polymorphichelpers/rollback.go`).

use super::describe::events::PrefixWriter;
use super::describe::workloads::describe_pod_template;
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::patch::{apply_patch, PatchType};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const CHANGE_CAUSE: &str = "kubernetes.io/change-cause";

/// The workload kinds whose history is a set of ControllerRevisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevisionedKind {
    DaemonSet,
    StatefulSet,
}

impl RevisionedKind {
    pub fn parse(resource_type: &str) -> Option<Self> {
        match resource_type {
            "daemonset" | "daemonsets" | "ds" | "daemonset.apps" | "daemonsets.apps" => {
                Some(Self::DaemonSet)
            }
            "statefulset" | "statefulsets" | "sts" | "statefulset.apps" | "statefulsets.apps" => {
                Some(Self::StatefulSet)
            }
            _ => None,
        }
    }

    fn kind(self) -> &'static str {
        match self {
            Self::DaemonSet => "DaemonSet",
            Self::StatefulSet => "StatefulSet",
        }
    }

    /// The `kind.group` the name printer writes before the object name.
    pub fn resource(self) -> &'static str {
        match self {
            Self::DaemonSet => "daemonset.apps",
            Self::StatefulSet => "statefulset.apps",
        }
    }

    fn plural(self) -> &'static str {
        match self {
            Self::DaemonSet => "daemonsets",
            Self::StatefulSet => "statefulsets",
        }
    }
}

fn revision_of(history: &Value) -> i64 {
    history.get("revision").and_then(Value::as_i64).unwrap_or(0)
}

fn path(kind: RevisionedKind, namespace: &str, name: &str) -> String {
    format!(
        "/apis/apps/v1/namespaces/{namespace}/{}/{name}",
        kind.plural()
    )
}

/// `daemonSetHistory` / `statefulSetHistory`: the workload and the
/// ControllerRevisions its selector matches and it controls.
async fn workload_history(
    client: &ApiClient,
    kind: RevisionedKind,
    namespace: &str,
    name: &str,
) -> Result<(Value, Vec<Value>)> {
    let workload: Value = client
        .get(&path(kind, namespace, name))
        .await
        .map_err(|e| anyhow!("failed to retrieve {} {name}: {e}", kind.kind()))?;
    let selector = super::exec::label_selector_string(workload.pointer("/spec/selector"))
        .map_err(|e| anyhow!("failed to create selector for {} {name}: {e}", kind.kind()))?;
    let list: Value = client
        .get(&format!(
            "/apis/apps/v1/namespaces/{namespace}/controllerrevisions{}",
            crate::ops::label_selector_query(Some(&selector))
        ))
        .await
        .map_err(|e| {
            anyhow!(
                "unable to find history controlled by {} {name}: {e}",
                kind.kind()
            )
        })?;
    // `metav1.IsControlledBy`
    let uid = workload.pointer("/metadata/uid");
    let history = list
        .get("items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|h| {
            h.pointer("/metadata/ownerReferences")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .any(|r| r.get("controller") == Some(&json!(true)) && r.get("uid") == uid)
        })
        .cloned()
        .collect();
    Ok((workload, history))
}

/// `applyDaemonSetHistory` / `applyRevision`: the pod template the workload
/// would have with the revision's strategic merge patch applied.
fn template_of(workload: &Value, history: &Value) -> Result<Value> {
    let data = history.get("data").cloned().unwrap_or_else(|| json!({}));
    let applied =
        apply_patch(workload, &data, PatchType::StrategicMergePatch).map_err(|e| anyhow!("{e}"))?;
    Ok(applied
        .pointer("/spec/template")
        .cloned()
        .unwrap_or(Value::Null))
}

/// `printTemplate`.
pub(crate) fn print_template(template: &Value) -> String {
    let mut w = PrefixWriter::new();
    describe_pod_template(Some(template), &mut w);
    w.finish()
}

/// `GetHistory`: the workload as each revision would make it.
pub async fn history_objects(
    client: &ApiClient,
    kind: RevisionedKind,
    namespace: &str,
    name: &str,
) -> Result<BTreeMap<i64, Value>> {
    let (workload, history) = workload_history(client, kind, namespace, name).await?;
    history
        .iter()
        .map(|h| {
            let data = h.get("data").cloned().unwrap_or_else(|| json!({}));
            let applied = apply_patch(&workload, &data, PatchType::StrategicMergePatch)
                .map_err(|e| anyhow!("{e}"))?;
            Ok((revision_of(h), applied))
        })
        .collect()
}

/// `printHistory`: the overview of all revisions, or one revision's pod
/// template when `revision` is non-zero.
pub async fn view_history(
    client: &ApiClient,
    kind: RevisionedKind,
    namespace: &str,
    name: &str,
    revision: i64,
) -> Result<String> {
    let (workload, history) = workload_history(client, kind, namespace, name).await?;
    let by_revision: BTreeMap<i64, &Value> = history.iter().map(|h| (revision_of(h), h)).collect();
    if by_revision.is_empty() {
        return Ok("No rollout history found.".to_string());
    }
    if revision > 0 {
        let found = by_revision
            .get(&revision)
            .ok_or_else(|| anyhow!("unable to find the specified revision"))?;
        let template = template_of(&workload, found).map_err(|_| {
            let name = found.pointer("/metadata/name").and_then(Value::as_str);
            anyhow!("unable to parse history {}", name.unwrap_or_default())
        })?;
        return Ok(print_template(&template));
    }
    let mut w = PrefixWriter::new();
    w.write_line("REVISION\tCHANGE-CAUSE");
    for (number, history) in by_revision {
        let cause = history
            .get("metadata")
            .and_then(|m| m.get("annotations"))
            .and_then(|a| a.get(CHANGE_CAUSE))
            .and_then(Value::as_str)
            .filter(|c| !c.is_empty())
            .unwrap_or("<none>");
        w.write_line(&format!("{number}\t{cause}"));
    }
    Ok(w.finish())
}

/// `DaemonSetRollbacker.Rollback` / `StatefulSetRollbacker.Rollback`; returns
/// the operation the name printer reports. `to_revision` 0 means the previous
/// revision; `dry_run` is `none`, `client` or `server`.
pub async fn rollback(
    client: &ApiClient,
    kind: RevisionedKind,
    namespace: &str,
    name: &str,
    to_revision: i64,
    dry_run: &str,
) -> Result<String> {
    let not_found = || anyhow!("unable to find specified revision {to_revision} in history");
    if to_revision < 0 {
        return Err(not_found());
    }
    let (workload, mut history) = workload_history(client, kind, namespace, name).await?;
    if to_revision == 0 && history.len() <= 1 {
        bail!("no last revision to roll back to");
    }
    // `findHistory`
    let target = if to_revision == 0 {
        history.sort_by_key(revision_of);
        history.get(history.len() - 2)
    } else {
        history.iter().find(|h| revision_of(h) == to_revision)
    }
    .ok_or_else(not_found)?;

    if dry_run == "client" {
        return Ok(print_template(&template_of(&workload, target)?));
    }

    // `daemonSetMatch` / `statefulsetMatch`: the revision's data is the current
    // template plus `$patch: replace`. Compared as JSON values, not bytes.
    let mut current = workload
        .pointer("/spec/template")
        .cloned()
        .unwrap_or_else(|| json!({}));
    current["$patch"] = json!("replace");
    let data = target.get("data").cloned().unwrap_or_else(|| json!({}));
    if data == json!({"spec": {"template": current}}) {
        return Ok(format!(
            "skipped rollback (current template already matches revision {to_revision})"
        ));
    }

    let _: Value = client
        .patch(
            &super::label::patch_url(&path(kind, namespace, name), dry_run == "server", ""),
            &data,
            "application/strategic-merge-patch+json",
        )
        .await
        .map_err(|e| anyhow!("failed restoring revision {to_revision}: {e}"))?;
    Ok("rolled back".to_string())
}
