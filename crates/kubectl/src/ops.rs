use crate::discovery::ResourceMapping;
use anyhow::{Context, Result};
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::Value;

/// Render a typed `GetError` the way upstream kubectl surfaces server
/// failures: an `ApiStatusError` (a body-decoded `Status` with a reason,
/// or the `NewGenericServerResponse` fallback) renders as
/// `Error from server (<reason>): <message>`. The legacy `Resource not found`
/// string is dropped in favor of the server's own message.
pub fn map_get_error(err: GetError) -> anyhow::Error {
    match err {
        GetError::NotFound(status) => anyhow::Error::new(status),
        GetError::Other(e) => e,
    }
}

/// Build the API path for a resource. When `name` is `None` the collection
/// path is returned; otherwise the item path. For cluster-scoped resources the
/// namespace is ignored.
pub fn build_path(m: &ResourceMapping, namespace: Option<&str>, name: Option<&str>) -> String {
    let base = if m.group.is_empty() {
        format!("/api/{}", m.version)
    } else {
        format!("/apis/{}/{}", m.group, m.version)
    };
    let mut path = if m.namespaced {
        let ns = namespace.unwrap_or("default");
        format!("{base}/namespaces/{ns}/{}", m.plural)
    } else {
        format!("{base}/{}", m.plural)
    };
    if let Some(n) = name {
        path.push('/');
        path.push_str(n);
    }
    path
}

/// Read `metadata.name` from a resource Value.
pub fn value_name(v: &Value) -> Option<String> {
    v.pointer("/metadata/name")
        .and_then(|n| n.as_str())
        .map(String::from)
}

/// Read `metadata.namespace` from a resource Value.
pub fn value_namespace(v: &Value) -> Option<String> {
    v.pointer("/metadata/namespace")
        .and_then(|n| n.as_str())
        .map(String::from)
}

/// Apply a resource Value (create-or-replace). Returns the action taken
/// ("created" or "configured") and the server response body.
///
/// `namespace`: the explicit `-n` flag value, or `None` when unset (falls back
/// to the body's metadata.namespace, then "default").
///
/// `query`: an optional query-string suffix (e.g. `?dryRun=All&fieldManager=...`)
/// appended to the PUT/POST URLs. The existence check is performed on the bare
/// item path so a query string never changes how we detect create-vs-replace.
pub async fn apply_value(
    client: &ApiClient,
    m: &ResourceMapping,
    namespace: Option<&str>,
    body: &Value,
    query: &str,
) -> Result<(&'static str, Value)> {
    let name = value_name(body).context("resource is missing metadata.name")?;
    let ns = if m.namespaced {
        Some(
            namespace
                .map(String::from)
                .or_else(|| value_namespace(body))
                .unwrap_or_else(|| "default".to_string()),
        )
    } else {
        None
    };
    let item = build_path(m, ns.as_deref(), Some(&name));
    let collection = build_path(m, ns.as_deref(), None);
    if client.resource_exists(&item).await? {
        let resp: Value = client.put(&format!("{item}{query}"), body).await?;
        Ok(("configured", resp))
    } else {
        // apply.go `applyOneObject`: a create drops the nulls, after the
        // annotation was taken from the object with them.
        let mut body = body.clone();
        prune_nulls_from_map(&mut body);
        let resp: Value = client.post(&format!("{collection}{query}"), &body).await?;
        Ok(("created", resp))
    }
}

/// `pruneNullsFromMap` (apply.go:775-796): null map values are removed at any
/// depth; null list elements stay.
pub(crate) fn prune_nulls_from_map(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|_, v| !v.is_null());
            map.values_mut().for_each(prune_nulls_from_map);
        }
        Value::Array(items) => items.iter_mut().for_each(prune_nulls_from_map),
        _ => {}
    }
}

/// GET a single resource as a Value.
pub async fn get_value(
    client: &ApiClient,
    m: &ResourceMapping,
    namespace: Option<&str>,
    name: &str,
) -> Result<Value> {
    let ns = if m.namespaced {
        Some(namespace.unwrap_or("default").to_string())
    } else {
        None
    };
    let path = build_path(m, ns.as_deref(), Some(name));
    client.get::<Value>(&path).await.map_err(map_get_error)
}

/// Build the collection path for a LIST. When `all_namespaces` is true for a
/// namespaced resource the cluster-wide path is used (no `/namespaces/{ns}`
/// segment), e.g. `/api/v1/pods` rather than `/api/v1/namespaces/default/pods`.
pub fn list_path(m: &ResourceMapping, namespace: Option<&str>, all_namespaces: bool) -> String {
    if m.namespaced && all_namespaces {
        // Cluster-wide path: no /namespaces/{ns} segment
        let base = if m.group.is_empty() {
            format!("/api/{}", m.version)
        } else {
            format!("/apis/{}/{}", m.group, m.version)
        };
        format!("{}/{}", base, m.plural)
    } else {
        let ns = if m.namespaced {
            Some(namespace.unwrap_or("default").to_string())
        } else {
            None
        };
        build_path(m, ns.as_deref(), None)
    }
}

/// Build the `?labelSelector=<encoded>` query suffix for a LIST, or an empty
/// string when no selector is given. Percent-encodes the selector value so
/// set-based expressions (which may contain spaces / parens) survive transport.
pub fn label_selector_query(selector: Option<&str>) -> String {
    match selector.filter(|s| !s.is_empty()) {
        None => String::new(),
        Some(sel) => {
            let encoded: String = sel
                .chars()
                .map(|c| match c {
                    'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' | '~' | '=' | ',' | '!' => {
                        c.to_string()
                    }
                    ' ' => "+".to_string(),
                    _ => format!("%{:02X}", c as u8),
                })
                .collect();
            format!("?labelSelector={encoded}")
        }
    }
}

/// GET a resource collection; returns the `.items` array as Values. When
/// `all_namespaces` is true for a namespaced resource the cluster-wide
/// collection path is used (no namespace segment). `query` is an optional
/// query-string suffix (e.g. `?labelSelector=...`) appended to the path.
pub async fn list_value(
    client: &ApiClient,
    m: &ResourceMapping,
    namespace: Option<&str>,
    all_namespaces: bool,
    query: &str,
) -> Result<Vec<Value>> {
    let base = format!("{}{}", list_path(m, namespace, all_namespaces), query);
    let mut items: Vec<Value> = Vec::new();
    let mut cont = String::new();
    loop {
        let path = with_continue(&base, &cont);
        let list: Value = client.get::<Value>(&path).await.map_err(map_get_error)?;
        if let Some(i) = list.get("items").and_then(|i| i.as_array()) {
            items.extend(i.iter().cloned());
        }
        cont = list_continue(&list);
        if cont.is_empty() {
            return Ok(items);
        }
    }
}

/// `metadata.continue` of a list or Table response (empty when exhausted).
pub fn list_continue(list: &Value) -> String {
    list.pointer("/metadata/continue")
        .and_then(|c| c.as_str())
        .unwrap_or_default()
        .to_string()
}

/// `path` with `continue=<token>` appended. A no-op for an empty token, so an
/// unchunked request (no `limit`) is one GET: the server only returns a
/// continue token when a limit was sent (`RequestChunksOf`,
/// cli-runtime/pkg/resource/builder.go).
pub fn with_continue(path: &str, token: &str) -> String {
    if token.is_empty() {
        return path.to_string();
    }
    let sep = if path.contains('?') { '&' } else { '?' };
    format!(
        "{path}{sep}continue={}",
        crate::commands::get::urlencoding::encode(token)
    )
}

/// GET a resource collection asking the server for a `meta.k8s.io` Table
/// (`GetOptions.transformRequests`, kubectl/pkg/cmd/get/get.go:424). The
/// response is returned as-is: a Table when the server negotiated it, the
/// plain list otherwise (decode with `printers::table::Table::from_value`).
pub async fn list_table(
    client: &ApiClient,
    m: &ResourceMapping,
    namespace: Option<&str>,
    all_namespaces: bool,
    query: &str,
) -> Result<Value> {
    let base = format!("{}{}", list_path(m, namespace, all_namespaces), query);
    let mut merged: Option<Value> = None;
    let mut cont = String::new();
    loop {
        let path = with_continue(&base, &cont);
        let page: Value = client
            .get_with_accept(&path, crate::printers::table::TABLE_ACCEPT)
            .await
            .map_err(map_get_error)?;
        cont = list_continue(&page);
        match merged.as_mut() {
            None => merged = Some(page),
            Some(acc) => {
                // Later pages only contribute rows (or items for a plain list).
                for key in ["rows", "items"] {
                    if let Some(extra) = page.get(key).and_then(|r| r.as_array()).cloned() {
                        if let Some(dst) = acc.get_mut(key).and_then(|r| r.as_array_mut()) {
                            dst.extend(extra);
                        }
                    }
                }
            }
        }
        if cont.is_empty() {
            return Ok(merged.unwrap_or(Value::Null));
        }
    }
}

/// DELETE a single resource by name.
///
/// `query` is an optional query-string suffix (e.g. `?gracePeriodSeconds=0&dryRun=All`)
/// appended to the path, consistent with the pattern used by `apply_value` and
/// `list_value`.  Callers that need propagationPolicy in the request body should
/// build it separately and call `client.delete_with_options` directly.
pub async fn delete_value(
    client: &ApiClient,
    m: &ResourceMapping,
    namespace: Option<&str>,
    name: &str,
    query: &str,
    body: Option<&serde_json::Value>,
) -> Result<reqwest::StatusCode> {
    let ns = if m.namespaced {
        Some(namespace.unwrap_or("default").to_string())
    } else {
        None
    };
    let path = build_path(m, ns.as_deref(), Some(name));
    let full_path = format!("{path}{query}");
    // query is already encoded into `full_path`; pass no extra query_params
    client.delete_with_options(&full_path, &[], body).await
}

/// `delete_value` that also returns the response body (the deleted object).
pub async fn delete_value_with_response(
    client: &ApiClient,
    m: &ResourceMapping,
    namespace: Option<&str>,
    name: &str,
    query: &str,
    body: Option<&serde_json::Value>,
) -> Result<(reqwest::StatusCode, Option<serde_json::Value>)> {
    let ns = if m.namespaced {
        Some(namespace.unwrap_or("default").to_string())
    } else {
        None
    };
    let path = build_path(m, ns.as_deref(), Some(name));
    let full_path = format!("{path}{query}");
    client
        .delete_with_options_value(&full_path, &[], body)
        .await
}

/// Format a resource label the way kubectl does: "pod/name" for core-group
/// resources, "deployment.apps/name" for grouped resources.
pub fn resource_label(m: &ResourceMapping, name: &str) -> String {
    if m.group.is_empty() {
        format!("{}/{}", m.singular, name)
    } else {
        format!("{}.{}/{}", m.singular, m.group, name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_client::api_status::ApiStatusError;

    fn status_err(reason: &str, message: &str) -> ApiStatusError {
        ApiStatusError {
            code: 404,
            reason: reason.to_string(),
            message: message.to_string(),
            retry_after_seconds: None,
            causes: Vec::new(),
            cause_messages: Vec::new(),
            cause_fields: None,
        }
    }

    #[test]
    fn map_get_error_not_found_renders_server_status_and_keeps_it_typed() {
        let status = status_err(
            "NotFound",
            "Error from server (NotFound): pods \"x\" not found",
        );
        let err = map_get_error(GetError::NotFound(status));
        assert_eq!(
            err.to_string(),
            "Error from server (NotFound): pods \"x\" not found"
        );
        // The typed status stays reachable for is_not_found / reason_and_code
        // lookups (the legacy "Resource not found" string wrapped nothing).
        assert!(err
            .chain()
            .any(|c| c.downcast_ref::<ApiStatusError>().is_some()));
    }

    #[test]
    fn map_get_error_other_passes_through() {
        let err = map_get_error(GetError::Other(anyhow::anyhow!("boom")));
        assert_eq!(err.to_string(), "boom");
        assert!(err
            .chain()
            .all(|c| c.downcast_ref::<ApiStatusError>().is_none()));
    }
}
