//! Dynamic (unstructured) client: CRUD on any group/version/resource.
//!
//! Port of `staging/src/k8s.io/client-go/dynamic/simple.go`
//! (`dynamicClient`, `dynamicResourceClient`, `makeURLSegments`,
//! `validateNamespaceWithOptionalName`) over [`ApiClient`]. Objects are
//! `serde_json::Value` (`unstructured.Unstructured`).
//!
//! Ported: Get, List, Create, Update, UpdateStatus, Delete, DeleteCollection,
//! Watch, Patch, Apply and ApplyStatus.
//!
//! Deviations, stated plainly:
//! - `metav1.*Options` are not typed. Get/List/Create/Update/Patch/Watch take raw
//!   query pairs, encoded and sorted like `url.Values.Encode`
//!   (`SpecificallyVersionedParams`); `DeleteOptions` is a JSON value sent as the
//!   request body (`Body(&opts)`); `ApplyOptions` is a struct converted with
//!   `ToPatchOptions`.
//! - No `ConfigFor`/`New`/`NewForConfig*`: a [`DynamicClient`] wraps an
//!   already-built [`ApiClient`] (`NewForConfigAndClient`). The CBOR content
//!   types behind `ClientsAllowCBOR`/`ClientsPreferCBOR` are not implemented.
//! - Results are `serde_json::Value`, not `unstructured.Unstructured`/
//!   `UnstructuredList`.

use anyhow::{anyhow, Context, Result};
use futures::Stream;
use serde_json::Value;

use crate::http::{ApiClient, GetError};
use crate::watch::WatchEvent;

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

/// `path.Clean` (path/path.go:72-138), a lexical port: collapses `//`, drops `.`
/// elements, resolves `..` against the preceding element (a rooted path cannot
/// go above `/`), and returns `.` for an empty result.
fn go_path_clean(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }
    let p = path.as_bytes();
    let rooted = p[0] == b'/';
    let n = p.len();
    let mut out: Vec<u8> = Vec::with_capacity(n);
    let (mut r, mut dotdot) = (0usize, 0usize);
    if rooted {
        out.push(b'/');
        r = 1;
        dotdot = 1;
    }
    while r < n {
        if p[r] == b'/' {
            // empty path element
            r += 1;
        } else if p[r] == b'.' && (r + 1 == n || p[r + 1] == b'/') {
            // . element
            r += 1;
        } else if p[r] == b'.' && r + 1 < n && p[r + 1] == b'.' && (r + 2 == n || p[r + 2] == b'/')
        {
            // .. element: remove to the last /
            r += 2;
            if out.len() > dotdot {
                let mut w = out.len() - 1;
                while w > dotdot && out[w] != b'/' {
                    w -= 1;
                }
                out.truncate(w);
            } else if !rooted {
                if !out.is_empty() {
                    out.push(b'/');
                }
                out.extend_from_slice(b"..");
                dotdot = out.len();
            }
        } else {
            // a real path element
            if (rooted && out.len() != 1) || (!rooted && !out.is_empty()) {
                out.push(b'/');
            }
            while r < n && p[r] != b'/' {
                out.push(p[r]);
                r += 1;
            }
        }
    }
    if out.is_empty() {
        return ".".to_string();
    }
    String::from_utf8(out).expect("path.Clean keeps whole UTF-8 elements")
}

/// `path.Join` (path/path.go:155-173): empty elements are ignored, the rest
/// joined with `/` and cleaned; no elements, or only empty ones, give `""`.
fn go_path_join(elems: &[&str]) -> String {
    if elems.iter().all(|e| e.is_empty()) {
        return String::new();
    }
    let mut buf = String::new();
    for e in elems {
        if !buf.is_empty() || !e.is_empty() {
            if !buf.is_empty() {
                buf.push('/');
            }
            buf.push_str(e);
        }
    }
    go_path_clean(&buf)
}

/// `url.URL.EscapedPath` for a `URL.Path` (url.go:719-730, `escape(path,
/// encodePath)`; `shouldEscape` url.go:103-170): ASCII letters, digits and
/// `-_.~` stay, so do the reserved `$&+,/:;=@` (only `?` of those is escaped),
/// and every other byte (a space, `#`, `%`, `*`, non-ASCII, ...) is `%XX`.
/// Without it a name containing `?` or `#` would start the query or fragment.
fn path_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'a'..=b'z'
            | b'A'..=b'Z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
            | b'$'
            | b'&'
            | b'+'
            | b','
            | b'/'
            | b':'
            | b';'
            | b'='
            | b'@' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// `url.QueryEscape` (net/url/url.go `escape(s, encodeQueryComponent)`): only
/// ASCII letters, digits and `-_.~` stay; a space is `+`; every other byte is
/// `%XX`. (`form_urlencoded` differs: it escapes `~` and keeps `*`.)
pub(crate) fn query_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// `?` + `url.Values.Encode` (url.go:1003-1021): keys sorted, the values of one
/// key in the order they were added, keys and values `QueryEscape`d.
fn query(opts: &[(&str, &str)]) -> String {
    if opts.is_empty() {
        return String::new();
    }
    let mut sorted = opts.to_vec();
    // Stable: repeated keys keep their insertion order, as `Values.Add` appends.
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    let pairs: Vec<String> = sorted
        .iter()
        .map(|(k, v)| format!("{}={}", query_escape(k), query_escape(v)))
        .collect();
    format!("?{}", pairs.join("&"))
}

/// `metav1.ApplyOptions` (types.go:~680-700).
#[derive(Debug, Clone, Default)]
pub struct ApplyOptions {
    pub dry_run: Vec<String>,
    pub force: bool,
    pub field_manager: String,
}

impl ApplyOptions {
    /// `ToPatchOptions` (types.go:700-702) as query pairs: `force` is always
    /// sent (it is a pointer to `o.Force`), `fieldManager` and `dryRun` only
    /// when set.
    fn to_patch_query(&self) -> Vec<(&str, &str)> {
        let mut q: Vec<(&str, &str)> = self
            .dry_run
            .iter()
            .map(|d| ("dryRun", d.as_str()))
            .collect();
        if !self.field_manager.is_empty() {
            q.push(("fieldManager", &self.field_manager));
        }
        q.push(("force", if self.force { "true" } else { "false" }));
        q
    }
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

    /// `makeURLSegments`, joined into an absolute path and escaped the way
    /// `url.URL.EscapedPath` writes the `AbsPath` of a request (`path_escape`).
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
        // `AbsPath` (rest/request.go:380): `path.Join(base.Path, path.Join(segments...))`
        // with the base path `/` (RESTClient adds the trailing slash).
        let rel = go_path_join(&segs);
        path_escape(&go_path_join(&["/", &rel]))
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

    /// `Delete`: `delete_options` (`metav1.DeleteOptions`, `{}` for the zero
    /// value) is the request body (`Body(&opts)`). A 404 is an error here, as
    /// `result.Error()` returns it.
    pub async fn delete(&self, name: &str, delete_options: &Value, sub: &[&str]) -> Result<()> {
        if name.is_empty() {
            return Err(anyhow!("name is required"));
        }
        validate(&self.namespace, Some(name))?;
        self.client
            .delete_checked(&self.url_path(name, sub), delete_options)
            .await
            .map(|_| ())
    }

    /// `DeleteCollection`: `delete_options` is the body, `list_opts` the
    /// `metav1.ListOptions` query.
    pub async fn delete_collection(
        &self,
        delete_options: &Value,
        list_opts: &[(&str, &str)],
    ) -> Result<()> {
        validate(&self.namespace, None)?;
        let path = format!("{}{}", self.url_path("", &[]), query(list_opts));
        self.client
            .delete_checked(&path, delete_options)
            .await
            .map(|_| ())
    }

    /// `Watch`: `opts.Watch = true`, then a GET on the collection path. Events
    /// come from [`crate::watch::watch_stream`]; an error from establishing the
    /// watch keeps its typed status.
    pub async fn watch(
        &self,
        opts: &[(&str, &str)],
    ) -> Result<impl Stream<Item = Result<WatchEvent<Value>>>> {
        validate(&self.namespace, None)?;
        let opts: Vec<(&str, &str)> = opts
            .iter()
            .copied()
            .filter(|(k, _)| *k != "watch")
            .collect();
        let path = format!("{}{}", self.url_path("", &[]), query(&opts));
        crate::watch::watch_stream::<Value>(&self.client, &path, None).await
    }

    /// `Patch` with the given `Content-Type` (`types.PatchType`); `data` is
    /// sent as is (`Body(data []byte)`), so a non-JSON patch document works.
    pub async fn patch(
        &self,
        name: &str,
        patch_type: &str,
        data: &[u8],
        opts: &[(&str, &str)],
        sub: &[&str],
    ) -> Result<Value> {
        if name.is_empty() {
            return Err(anyhow!("name is required"));
        }
        validate(&self.namespace, Some(name))?;
        let path = format!("{}{}", self.url_path(name, sub), query(opts));
        self.client
            .patch_bytes(&path, data.to_vec(), patch_type)
            .await
    }

    /// `Apply`: server-side apply of `obj` (`apply.NewRequest`: a PATCH of the
    /// JSON-encoded object with `Content-Type: application/apply-patch+yaml`,
    /// `ApplyYAMLPatchType`).
    pub async fn apply(
        &self,
        name: &str,
        obj: &Value,
        opts: &ApplyOptions,
        sub: &[&str],
    ) -> Result<Value> {
        if name.is_empty() {
            return Err(anyhow!("name is required"));
        }
        validate(&self.namespace, Some(name))?;
        if obj
            .pointer("/metadata/managedFields")
            .and_then(|m| m.as_array())
            .is_some_and(|m| !m.is_empty())
        {
            return Err(anyhow!(
                "cannot apply an object with managed fields already set.\n\t\tUse the client-go/applyconfigurations \"UnstructructuredExtractor\" to obtain the unstructured ApplyConfiguration for the given field manager that you can use/modify here to apply"
            ));
        }
        let path = format!(
            "{}{}",
            self.url_path(name, sub),
            query(&opts.to_patch_query())
        );
        // `apply.NewRequest`: `json.Marshal(obj)` is the body.
        let body = serde_json::to_vec(obj).context("failed to marshal apply configuration")?;
        self.client
            .patch_bytes(&path, body, "application/apply-patch+yaml")
            .await
    }

    /// `ApplyStatus`.
    pub async fn apply_status(
        &self,
        name: &str,
        obj: &Value,
        opts: &ApplyOptions,
    ) -> Result<Value> {
        self.apply(name, obj, opts, &["status"]).await
    }
}
