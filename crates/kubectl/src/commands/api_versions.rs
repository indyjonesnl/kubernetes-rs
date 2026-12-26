//! `kubectl api-versions` (`staging/src/k8s.io/kubectl/pkg/cmd/apiresources/apiversions.go`,
//! release-1.35).

use crate::discovery::{global_cache, RestMapper};
use anyhow::{anyhow, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::io::Write;

/// `ExtractGroupVersions(ServerGroups())` over the `/api` and `/apis`
/// documents, aggregated (`SplitGroupsAndResources`) or legacy
/// (`APIVersions` / `APIGroupList`), as client-go's `GroupsAndMaybeResources`
/// accepts either per endpoint.
fn group_versions(document: &Value) -> Vec<String> {
    let list = |v: &Value, key: &str| -> Vec<Value> {
        v.get(key)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let text = |v: &Value| v.as_str().unwrap_or_default().to_string();
    match document.get("kind").and_then(Value::as_str) {
        Some("APIGroupDiscoveryList") => list(document, "items")
            .iter()
            .flat_map(|group| {
                let name = text(&group["metadata"]["name"]);
                list(group, "versions").into_iter().map(move |v| {
                    let version = text(&v["version"]);
                    if name.is_empty() {
                        version
                    } else {
                        format!("{name}/{version}")
                    }
                })
            })
            .collect(),
        Some("APIGroupList") => list(document, "groups")
            .iter()
            .flat_map(|group| list(group, "versions"))
            .map(|v| text(&v["groupVersion"]))
            .collect(),
        _ => list(document, "versions").iter().map(text).collect(),
    }
}

/// `RunAPIVersions`: fresh data from the server, sorted.
pub async fn execute(client: &ApiClient, args: &[String], out: &mut dyn Write) -> Result<()> {
    if !args.is_empty() {
        return Err(anyhow!(
            "unexpected arguments: [{}]\nSee 'kubectl api-versions -h' for help and examples",
            args.join(" ")
        ));
    }
    let cache = global_cache();
    if let Some(c) = &cache {
        c.invalidate();
    }
    let (core, apis) = RestMapper::discovery_documents(client, &cache)
        .await
        .map_err(|e| {
            // `%v` of the request's error, without our own context.
            let cause = e.chain().nth(1).unwrap_or_else(|| e.as_ref());
            anyhow!("couldn't get available api versions from server: {cause}")
        })?;
    let mut versions = group_versions(&core);
    versions.extend(group_versions(&apis));
    versions.sort();
    for version in versions {
        writeln!(out, "{version}")?;
    }
    Ok(())
}
