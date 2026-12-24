//! Deployment rollout history and rollback, which live in ReplicaSets:
//! `DeploymentHistoryViewer` (`kubectl/pkg/polymorphichelpers/history.go`),
//! `DeploymentRollbacker` (`polymorphichelpers/rollback.go`) and the ReplicaSet
//! helpers of `kubectl/pkg/util/deployment/deployment.go`.

use super::describe::events::PrefixWriter;
use super::rollout_revisions::print_template;
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

const CHANGE_CAUSE: &str = "kubernetes.io/change-cause";
const REVISION: &str = "deployment.kubernetes.io/revision";
const HASH_LABEL: &str = "pod-template-hash";

/// `annotationsToSkip`: the deployment keeps its own value of these.
const ANNOTATIONS_TO_SKIP: [&str; 6] = [
    "kubectl.kubernetes.io/last-applied-configuration",
    REVISION,
    "deployment.kubernetes.io/revision-history",
    "deployment.kubernetes.io/desired-replicas",
    "deployment.kubernetes.io/max-replicas",
    "deprecated.deployment.rollback.to",
];

fn text<'a>(obj: &'a Value, pointer: &str) -> &'a str {
    obj.pointer(pointer).and_then(Value::as_str).unwrap_or("")
}

fn annotations(obj: &Value) -> Map<String, Value> {
    obj.pointer("/metadata/annotations")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

/// `deploymentutil.Revision`: no annotation is 0; `None` when unparsable.
fn revision_of(rs: &Value) -> Option<i64> {
    match annotations(rs).get(REVISION) {
        None => Some(0),
        Some(v) => v.as_str()?.parse().ok(),
    }
}

fn template_of(obj: &Value) -> Value {
    obj.pointer("/spec/template")
        .cloned()
        .unwrap_or_else(|| json!({}))
}

fn remove_hash_label(template: &mut Value) {
    if let Some(labels) = template
        .pointer_mut("/metadata/labels")
        .and_then(Value::as_object_mut)
    {
        labels.remove(HASH_LABEL);
    }
}

/// `apiequality.Semantic.DeepEqual` treats an absent and an empty map or list
/// as equal; an empty struct (`emptyDir: {}`) is still distinct from none.
fn normalize(value: &mut Value) {
    const MAPS: [&str; 5] = [
        "labels",
        "annotations",
        "nodeSelector",
        "limits",
        "requests",
    ];
    match value {
        Value::Object(m) => {
            for v in m.values_mut() {
                normalize(v);
            }
            m.retain(|k, v| match v {
                Value::Null => false,
                Value::Array(a) => !a.is_empty(),
                Value::Object(o) => !(o.is_empty() && MAPS.contains(&k.as_str())),
                _ => true,
            });
        }
        Value::Array(a) => a.iter_mut().for_each(normalize),
        _ => {}
    }
}

/// `equalIgnoreHash`.
fn equal_ignore_hash(a: &Value, b: &Value) -> bool {
    let clean = |t: &Value| {
        let mut t = t.clone();
        remove_hash_label(&mut t);
        normalize(&mut t);
        t
    };
    clean(a) == clean(b)
}

/// `GetAllReplicaSets`: the ReplicaSets the deployment controls, old ones by
/// creation time and the new one (the oldest with its template) last.
async fn replica_sets(client: &ApiClient, deployment: &Value) -> Result<Vec<Value>> {
    let namespace = text(deployment, "/metadata/namespace");
    let selector = super::exec::label_selector_string(deployment.pointer("/spec/selector"))
        .map_err(|e| anyhow!("{e}"))?;
    let list: Value = client
        .get(&format!(
            "/apis/apps/v1/namespaces/{namespace}/replicasets{}",
            crate::ops::label_selector_query(Some(&selector))
        ))
        .await?;
    // `metav1.IsControlledBy`
    let uid = deployment.pointer("/metadata/uid");
    let mut owned: Vec<Value> = list
        .get("items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|rs| {
            rs.pointer("/metadata/ownerReferences")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .any(|r| r.get("controller") == Some(&json!(true)) && r.get("uid") == uid)
        })
        .cloned()
        .map(|mut rs| {
            // List items come without their TypeMeta.
            rs["apiVersion"] = json!("apps/v1");
            rs["kind"] = json!("ReplicaSet");
            rs
        })
        .collect();
    owned.sort_by(|a, b| {
        let key = |rs: &Value| {
            (
                text(rs, "/metadata/creationTimestamp").to_string(),
                text(rs, "/metadata/name").to_string(),
            )
        };
        key(a).cmp(&key(b))
    });
    let template = template_of(deployment);
    if let Some(new) = owned
        .iter()
        .position(|rs| equal_ignore_hash(&template_of(rs), &template))
    {
        let new = owned.remove(new);
        owned.push(new);
    }
    Ok(owned)
}

async fn get_deployment(client: &ApiClient, namespace: &str, name: &str) -> Result<Value> {
    client
        .get(&format!(
            "/apis/apps/v1/namespaces/{namespace}/deployments/{name}"
        ))
        .await
        .map_err(|e| anyhow!("failed to retrieve deployment {name}: {e}"))
}

/// `GetHistory`: the ReplicaSet of every revision.
pub async fn history_objects(
    client: &ApiClient,
    namespace: &str,
    name: &str,
) -> Result<BTreeMap<i64, Value>> {
    let deployment = get_deployment(client, namespace, name).await?;
    let sets = replica_sets(client, &deployment)
        .await
        .map_err(|e| anyhow!("failed to retrieve replica sets from deployment {name}: {e}"))?;
    Ok(sets
        .into_iter()
        .filter_map(|rs| revision_of(&rs).map(|v| (v, rs)))
        .collect())
}

/// `ViewHistory`: the overview of all revisions, or one revision's pod template
/// when `revision` is non-zero.
pub async fn view_history(
    client: &ApiClient,
    namespace: &str,
    name: &str,
    revision: i64,
) -> Result<String> {
    let mut templates = BTreeMap::new();
    for (number, rs) in history_objects(client, namespace, name).await? {
        let mut template = template_of(&rs);
        let cause = annotations(&rs).remove(CHANGE_CAUSE);
        if let Some(cause) = cause.filter(|c| c.as_str().is_some_and(|c| !c.is_empty())) {
            template["metadata"]["annotations"][CHANGE_CAUSE] = cause;
        }
        templates.insert(number, template);
    }
    if templates.is_empty() {
        return Ok("No rollout history found.".to_string());
    }
    if revision > 0 {
        let template = templates
            .get(&revision)
            .ok_or_else(|| anyhow!("unable to find the specified revision"))?;
        return Ok(print_template(template));
    }
    let mut w = PrefixWriter::new();
    w.write_line("REVISION\tCHANGE-CAUSE");
    for (number, template) in templates {
        let cause = annotations(&template)
            .get(CHANGE_CAUSE)
            .and_then(Value::as_str)
            .filter(|c| !c.is_empty())
            .unwrap_or("<none>")
            .to_string();
        w.write_line(&format!("{number}\t{cause}"));
    }
    Ok(w.finish())
}

/// `deploymentRevision`: the ReplicaSet of `to_revision`, or for 0 the one
/// with the second highest revision.
fn replica_set_for_revision(sets: Vec<Value>, to_revision: i64, name: &str) -> Result<Value> {
    let (mut latest, mut previous) = (None::<(i64, Value)>, None::<(i64, Value)>);
    for rs in sets {
        let Some(v) = revision_of(&rs) else { continue };
        if to_revision == 0 {
            if latest.as_ref().is_none_or(|(l, _)| *l < v) {
                previous = latest.replace((v, rs));
            } else if previous.as_ref().is_none_or(|(p, _)| *p < v) {
                previous = Some((v, rs));
            }
        } else if to_revision == v {
            return Ok(rs);
        }
    }
    if to_revision > 0 {
        bail!("unable to find specified revision {to_revision} in history");
    }
    previous
        .map(|(_, rs)| rs)
        .ok_or_else(|| anyhow!("no rollout history found for deployment \"{name}\""))
}

/// `DeploymentRollbacker.Rollback`; returns the operation the name printer
/// reports. `dry_run` is `none`, `client` or `server`.
pub async fn rollback(
    client: &ApiClient,
    namespace: &str,
    name: &str,
    to_revision: i64,
    dry_run: &str,
) -> Result<String> {
    if to_revision < 0 {
        bail!("unable to find specified revision {to_revision} in history");
    }
    let deployment = get_deployment(client, namespace, name).await?;
    let sets = replica_sets(client, &deployment)
        .await
        .map_err(|e| anyhow!("failed to retrieve replica sets from deployment {name}: {e}"))?;
    let rs = replica_set_for_revision(sets, to_revision, name)?;
    let mut template = template_of(&rs);
    if dry_run == "client" {
        return Ok(print_template(&template));
    }
    if deployment.pointer("/spec/paused") == Some(&json!(true)) {
        bail!("you cannot rollback a paused deployment; resume it first with 'kubectl rollout resume' and try again");
    }
    if equal_ignore_hash(&template, &template_of(&deployment)) {
        return Ok(format!(
            "skipped rollback (current template already matches revision {to_revision})"
        ));
    }
    remove_hash_label(&mut template);

    let skip = |k: &str| ANNOTATIONS_TO_SKIP.contains(&k);
    let mut restored: Map<String, Value> = annotations(&deployment)
        .into_iter()
        .filter(|(k, _)| skip(k))
        .collect();
    restored.extend(annotations(&rs).into_iter().filter(|(k, _)| !skip(k)));
    // `getDeploymentPatch`: replace the template and the annotations.
    let patch = json!([
        {"op": "replace", "path": "/spec/template", "value": template},
        {"op": "replace", "path": "/metadata/annotations", "value": restored},
    ]);
    let path = format!("/apis/apps/v1/namespaces/{namespace}/deployments/{name}");
    let _: Value = client
        .patch(
            &super::label::patch_url(&path, dry_run == "server", ""),
            &patch,
            "application/json-patch+json",
        )
        .await
        .map_err(|e| anyhow!("failed restoring revision {to_revision}: {e}"))?;
    Ok("rolled back".to_string())
}
