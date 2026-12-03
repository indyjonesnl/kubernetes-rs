//! Dynamic (unstructured) client: CRUD on any group/version/resource.
//!
//! Port of `staging/src/k8s.io/client-go/dynamic/simple.go`
//! (`dynamicClient`, `dynamicResourceClient`, `makeURLSegments`,
//! `validateNamespaceWithOptionalName`) over [`ApiClient`]. Objects are
//! `serde_json::Value` (`unstructured.Unstructured`).
//!
//! Slice 1: Get, List, Create, Update, UpdateStatus, Delete, Patch and
//! DeleteCollection. Not yet ported: Watch, Apply/ApplyStatus (the apply
//! request path), `GetOptions`/`ListOptions` typed parameter encoding (options
//! are passed as raw query pairs).

use anyhow::{anyhow, Result};
use serde_json::Value;

use crate::http::{ApiClient, GetError};

/// `schema.GroupVersionResource`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupVersionResource {
    pub group: String,
    pub version: String,
    pub resource: String,
}

impl GroupVersionResource {
    pub fn new(group: &str, version: &str, resource: &str) -> Self {
        Self {
            group: group.to_string(),
            version: version.to_string(),
            resource: resource.to_string(),
        }
    }
}

/// `dynamic.Interface` / `dynamicClient`.
#[derive(Clone)]
pub struct DynamicClient {
    client: std::sync::Arc<ApiClient>,
}

impl DynamicClient {
    /// `NewForConfig` / `NewForConfigAndClient`: wraps a configured client.
    pub fn new(client: ApiClient) -> Self {
        Self {
            client: std::sync::Arc::new(client),
        }
    }

    /// `Resource(gvr)`.
    pub fn resource(&self, gvr: GroupVersionResource) -> ResourceClient {
        ResourceClient {
            client: self.client.clone(),
            resource: gvr,
            namespace: String::new(),
        }
    }
}

/// `dynamicResourceClient`.
#[derive(Clone)]
pub struct ResourceClient {
    client: std::sync::Arc<ApiClient>,
    resource: GroupVersionResource,
    namespace: String,
}

/// `path.IsValidPathSegmentName` (apimachinery/pkg/api/validation/path/name.go):
/// `.` and `..` are illegal names, `/` and `%` illegal content.
pub fn is_valid_path_segment_name(name: &str) -> Vec<String> {
    for illegal in [".", ".."] {
        if name == illegal {
            return vec![format!("may not be '{illegal}'")];
        }
    }
    ["/", "%"]
        .into_iter()
        .filter(|c| name.contains(c))
        .map(|c| format!("may not contain '{c}'"))
        .collect()
}

/// `validateNamespaceWithOptionalName`.
fn validate(namespace: &str, name: Option<&str>) -> Result<()> {
    let msgs = is_valid_path_segment_name(namespace);
    if !msgs.is_empty() {
        return Err(anyhow!("invalid namespace {namespace:?}: {msgs:?}"));
    }
    if let Some(n) = name {
        let msgs = is_valid_path_segment_name(n);
        if !msgs.is_empty() {
            return Err(anyhow!("invalid resource name {n:?}: {msgs:?}"));
        }
    }
    Ok(())
}

fn query(opts: &[(&str, &str)]) -> String {
    if opts.is_empty() {
        return String::new();
    }
    let kv: Vec<String> = opts.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("?{}", kv.join("&"))
}

fn get_err(e: GetError) -> anyhow::Error {
    match e {
        GetError::NotFound(s) => s.into(),
        GetError::Other(e) => e,
    }
}

impl ResourceClient {
    /// `Namespace(ns)`: an empty namespace addresses cluster scope.
    pub fn namespace(&self, ns: &str) -> ResourceClient {
        let mut c = self.clone();
        c.namespace = ns.to_string();
        c
    }

    /// `makeURLSegments`, joined into an absolute path.
    pub fn url_path(&self, name: &str, subresources: &[&str]) -> String {
        let mut segs: Vec<&str> = Vec::new();
        if self.resource.group.is_empty() {
            segs.push("api");
        } else {
            segs.extend(["apis", self.resource.group.as_str()]);
        }
        segs.push(&self.resource.version);
        if !self.namespace.is_empty() {
            segs.extend(["namespaces", self.namespace.as_str()]);
        }
        segs.push(&self.resource.resource);
        if !name.is_empty() {
            segs.push(name);
        }
        segs.extend(subresources.iter().copied());
        format!("/{}", segs.join("/"))
    }

    fn name_of(obj: &Value) -> Result<String> {
        let n = obj
            .pointer("/metadata/name")
            .and_then(|n| n.as_str())
            .unwrap_or_default();
        if n.is_empty() {
            return Err(anyhow!("name is required"));
        }
        Ok(n.to_string())
    }

    /// `Get`.
    pub async fn get(&self, name: &str, opts: &[(&str, &str)], sub: &[&str]) -> Result<Value> {
        if name.is_empty() {
            return Err(anyhow!("name is required"));
        }
        validate(&self.namespace, Some(name))?;
        let path = format!("{}{}", self.url_path(name, sub), query(opts));
        self.client.get::<Value>(&path).await.map_err(get_err)
    }

    /// `List`.
    pub async fn list(&self, opts: &[(&str, &str)]) -> Result<Value> {
        validate(&self.namespace, None)?;
        let path = format!("{}{}", self.url_path("", &[]), query(opts));
        self.client.get::<Value>(&path).await.map_err(get_err)
    }

    /// `Create`. A name is only required when a subresource is addressed.
    pub async fn create(&self, obj: &Value, opts: &[(&str, &str)], sub: &[&str]) -> Result<Value> {
        let name = if sub.is_empty() {
            String::new()
        } else {
            Self::name_of(obj)?
        };
        validate(
            &self.namespace,
            Some(&name).filter(|n| !n.is_empty()).map(|n| n.as_str()),
        )?;
        let path = format!("{}{}", self.url_path(&name, sub), query(opts));
        self.client.post(&path, obj).await
    }

    /// `Update`.
    pub async fn update(&self, obj: &Value, opts: &[(&str, &str)], sub: &[&str]) -> Result<Value> {
        let name = Self::name_of(obj)?;
        validate(&self.namespace, Some(&name))?;
        let path = format!("{}{}", self.url_path(&name, sub), query(opts));
        self.client.put(&path, obj).await
    }

    /// `UpdateStatus`.
    pub async fn update_status(&self, obj: &Value, opts: &[(&str, &str)]) -> Result<Value> {
        self.update(obj, opts, &["status"]).await
    }

    /// `Delete` (the body is `DeleteOptions`; here its query-parameter form).
    pub async fn delete(&self, name: &str, opts: &[(String, String)], sub: &[&str]) -> Result<()> {
        if name.is_empty() {
            return Err(anyhow!("name is required"));
        }
        validate(&self.namespace, Some(name))?;
        self.client
            .delete_with_options(&self.url_path(name, sub), opts, None)
            .await
            .map(|_| ())
    }

    /// `DeleteCollection`.
    pub async fn delete_collection(&self, list_opts: &[(String, String)]) -> Result<()> {
        validate(&self.namespace, None)?;
        self.client
            .delete_with_options(&self.url_path("", &[]), list_opts, None)
            .await
            .map(|_| ())
    }

    /// `Patch` with the given `Content-Type` (`types.PatchType`).
    pub async fn patch(
        &self,
        name: &str,
        patch_type: &str,
        data: &Value,
        opts: &[(&str, &str)],
        sub: &[&str],
    ) -> Result<Value> {
        if name.is_empty() {
            return Err(anyhow!("name is required"));
        }
        validate(&self.namespace, Some(name))?;
        let path = format!("{}{}", self.url_path(name, sub), query(opts));
        self.client.patch(&path, data, patch_type).await
    }
}
