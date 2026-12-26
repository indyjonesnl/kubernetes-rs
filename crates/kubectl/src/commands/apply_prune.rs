//! `kubectl apply --prune`, ported from release-1.35
//! `staging/src/k8s.io/kubectl/pkg/cmd/apply/prune.go` and
//! `pkg/util/prune/prune.go`.

use crate::commands::apply_patcher::DeleteSettings;
use crate::discovery::{ResourceMapping, RestMapper};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashSet};

/// The default allowlist (prune.go:28-52): group, version, kind, namespaced.
const DEFAULT_PRUNE_RESOURCES: &[(&str, &str, &str, bool)] = &[
    ("", "v1", "ConfigMap", true),
    ("", "v1", "Endpoints", true),
    ("", "v1", "PersistentVolumeClaim", true),
    ("", "v1", "Pod", true),
    ("", "v1", "ReplicationController", true),
    ("", "v1", "Secret", true),
    ("", "v1", "Service", true),
    ("batch", "v1", "Job", true),
    ("batch", "v1", "CronJob", true),
    ("networking.k8s.io", "v1", "Ingress", true),
    ("apps", "v1", "DaemonSet", true),
    ("apps", "v1", "Deployment", true),
    ("apps", "v1", "ReplicaSet", true),
    ("apps", "v1", "StatefulSet", true),
    ("", "v1", "Namespace", false),
    ("", "v1", "PersistentVolume", false),
];

const LAST_APPLIED_ANNOTATION: &str = "kubectl.kubernetes.io/last-applied-configuration";

/// What the applied objects touched (`VisitedUids`, `VisitedNamespaces`).
#[derive(Debug, Default)]
pub struct Visited {
    pub uids: HashSet<String>,
    pub namespaces: BTreeSet<String>,
}

/// `ParseResources` (prune.go:105-138) over `<group/version/kind>`; empty means
/// the default allowlist. Resolved before anything is applied.
pub async fn resources(
    client: &ApiClient,
    mapper: &mut RestMapper,
    allowlist: &[String],
) -> Result<Vec<ResourceMapping>> {
    let mut wanted: Vec<(String, String, String)> = Vec::new();
    for gvk in allowlist {
        let parts: Vec<&str> = gvk.split('/').collect();
        let [group, version, kind] = parts[..] else {
            bail!("invalid GroupVersionKind format: {gvk}, please follow <group/version/kind>");
        };
        let group = if group == "core" { "" } else { group };
        wanted.push((group.into(), version.into(), kind.into()));
    }
    if wanted.is_empty() {
        wanted = DEFAULT_PRUNE_RESOURCES
            .iter()
            .map(|(g, v, k, _)| (g.to_string(), v.to_string(), k.to_string()))
            .collect();
    }
    let mut mappings = Vec::new();
    for (group, version, kind) in wanted {
        let api_version = if group.is_empty() {
            version.clone()
        } else {
            format!("{group}/{version}")
        };
        let mapping = mapper
            .resolve_gvk_or_refresh(client, &api_version, &kind)
            .await
            .ok_or_else(|| {
                anyhow!("invalid resource {group}/{version}, Kind={kind}: no matches for kind \"{kind}\" in version \"{api_version}\"")
            })?;
        mappings.push(mapping);
    }
    Ok(mappings)
}

/// The `pruner` of one `apply`.
pub struct Pruner<'a> {
    pub client: &'a ApiClient,
    /// `--selector`; `None` with `--all`.
    pub selector: Option<&'a str>,
    /// `--cascade` and `--grace-period`.
    pub delete: &'a DeleteSettings,
    pub visited: &'a Visited,
    pub dry_run_client: bool,
    pub dry_run_server: bool,
}

impl Pruner<'_> {
    /// `pruneAll` (prune.go:64-86): namespaced resources in every visited
    /// namespace, then the cluster-scoped ones. Appends each pruned object and
    /// its mapping to `pruned`, in order; on an error it holds what was pruned
    /// before it.
    pub async fn prune_all(
        &self,
        mappings: &[ResourceMapping],
        pruned: &mut Vec<(ResourceMapping, Value)>,
    ) -> Result<()> {
        for namespace in &self.visited.namespaces {
            for m in mappings.iter().filter(|m| m.namespaced) {
                self.prune(Some(namespace), m, pruned).await?;
            }
        }
        for m in mappings.iter().filter(|m| !m.namespaced) {
            self.prune(None, m, pruned).await?;
        }
        Ok(())
    }

    /// `prune` (prune.go:88-127): only what `apply` created (it carries the
    /// last-applied annotation) and this run did not visit.
    async fn prune(
        &self,
        namespace: Option<&String>,
        m: &ResourceMapping,
        pruned: &mut Vec<(ResourceMapping, Value)>,
    ) -> Result<()> {
        let query = crate::ops::label_selector_query(self.selector);
        let namespace = namespace.map(String::as_str);
        let items = crate::ops::list_value(self.client, m, namespace, false, &query).await?;
        for item in items {
            if !should_prune(&item, &self.visited.uids) {
                continue;
            }
            let name = item["metadata"]["name"].as_str().unwrap_or("").to_string();
            if !self.dry_run_client {
                let path = crate::ops::build_path(m, namespace, Some(&name));
                let mut options = self.delete.options();
                if self.dry_run_server {
                    options["dryRun"] = json!(["All"]);
                }
                self.client.delete_checked(&path, &options).await?;
            }
            pruned.push((m.clone(), item));
        }
        Ok(())
    }
}

fn should_prune(object: &Value, visited: &HashSet<String>) -> bool {
    object["metadata"]["annotations"][LAST_APPLIED_ANNOTATION].is_string()
        && !object["metadata"]["uid"]
            .as_str()
            .is_some_and(|uid| visited.contains(uid))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_unvisited_applied_objects_are_pruned() {
        let visited = HashSet::from(["kept".to_string()]);
        let object = |uid: &str, applied: bool| {
            let mut o = json!({"metadata": {"uid": uid}});
            if applied {
                o["metadata"]["annotations"] = json!({LAST_APPLIED_ANNOTATION: "{}"});
            }
            o
        };
        assert!(should_prune(&object("gone", true), &visited));
        assert!(!should_prune(&object("kept", true), &visited));
        assert!(!should_prune(&object("gone", false), &visited));
    }
}
