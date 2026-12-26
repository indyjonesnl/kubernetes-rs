//! Client-side apply of one object: `applyOneObject` (apply.go) and the
//! `Patcher` (patcher.go) of staging/src/k8s.io/kubectl/pkg/cmd/apply/.

use super::apply::LAST_APPLIED_ANNOTATION;
use super::delete::CascadeStrategy;
use crate::commands::create_sources::go_marshal;
use crate::discovery::ResourceMapping;
use crate::discovery_cache::OpenApiV3Client;
use crate::ops::{build_path, map_get_error, prune_nulls_from_map};
use crate::resource_builder::add_source_to_err;
use anyhow::{Context, Result};
use kubernetes_rs_client::api_status::{is_conflict, is_invalid};
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::patch::meta::PatchSchema;
use kubernetes_rs_common::patch::three_way::{
    create_three_way_json_merge_patch, create_three_way_merge_patch, require_key_unchanged,
    require_metadata_key_unchanged, CreatePatchError,
};
use serde_json::{json, Map, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::Instant;

/// `maxPatchRetry`.
const MAX_PATCH_RETRY: usize = 5;
/// `triesBeforeBackOff`.
const TRIES_BEFORE_BACK_OFF: usize = 1;
/// `patchRetryBackOffPeriod`.
const PATCH_RETRY_BACK_OFF: Duration = Duration::from_secs(1);

/// What applying an object did to it.
#[derive(Debug, PartialEq)]
pub enum Applied {
    Created,
    Configured,
    /// The patch was empty, so nothing was sent.
    Unchanged,
}

const STRATEGIC_MERGE_PATCH: &str = "application/strategic-merge-patch+json";
const MERGE_PATCH: &str = "application/merge-patch+json";
const GVK_EXTENSION: &str = "x-kubernetes-group-version-kind";

/// The three documents of a three-way patch.
struct Documents {
    /// `util.GetOriginalConfiguration`: the last-applied configuration.
    original: Vec<u8>,
    modified: Vec<u8>,
    current: Vec<u8>,
    /// `Patcher.Overwrite`.
    overwrite: bool,
}

impl Documents {
    fn new(modified: &Value, current: &Value, overwrite: bool) -> Result<Self> {
        let original = current
            .pointer("/metadata/annotations")
            .and_then(|a| a.get(LAST_APPLIED_ANNOTATION))
            .and_then(Value::as_str)
            .unwrap_or_default();
        Ok(Self {
            original: original.as_bytes().to_vec(),
            modified: serde_json::to_vec(modified)?,
            current: serde_json::to_vec(current)?,
            overwrite,
        })
    }

    fn strategic(&self, schema: &PatchSchema) -> std::result::Result<Value, CreatePatchError> {
        create_three_way_merge_patch(
            &self.original,
            &self.modified,
            &self.current,
            schema,
            self.overwrite,
            &[],
        )
    }
}

/// The OpenAPI documents a patch is built from (`Patcher.OpenAPIV3Root` and
/// `Patcher.OpenAPIGetter`), fetched once per command.
pub struct OpenApiPatch {
    client: ApiClient,
    v3: Arc<OpenApiV3Client>,
    v2: OnceCell<Option<Value>>,
    overwrite: bool,
    enabled: bool,
}

impl OpenApiPatch {
    pub fn new(client: &ApiClient) -> Self {
        Self {
            client: crate::discovery::discovery_client(client),
            v3: crate::discovery_cache::global_openapi_v3(),
            v2: OnceCell::new(),
            overwrite: true,
            enabled: true,
        }
    }

    /// `--overwrite`: without it a key that the manifest and the server both
    /// changed is a conflict.
    pub fn overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    /// `--openapi-patch`: without it only the built-in types are consulted.
    pub fn openapi_patch(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// The patch from the live object to `modified`, and its content type
    /// (`patchSimple`): strategic if the server's OpenAPI v3, else v2, says
    /// the resource takes one, else as the built-in types have it.
    pub async fn create_patch(
        &self,
        mapping: &ResourceMapping,
        modified: &Value,
        current: &Value,
    ) -> Result<(&'static str, Value)> {
        let documents = Documents::new(modified, current, self.overwrite)?;
        let patch = match self.enabled {
            false => None,
            true => match self.v3_patch(mapping, &documents).await {
                Some(patch) => Some(patch),
                None => self.v2_patch(mapping, &documents).await,
            },
        };
        match patch {
            Some(patch) => Ok((STRATEGIC_MERGE_PATCH, patch)),
            None => from_builtins(&documents, modified, current),
        }
    }

    /// `gvkSupportsPatchOpenAPIV3` and `buildStrategicMergePatchFromOpenAPIV3`.
    /// `None` falls back to v2.
    async fn v3_patch(&self, mapping: &ResourceMapping, documents: &Documents) -> Option<Value> {
        let group_version = match mapping.group.as_str() {
            "" => format!("api/{}", mapping.version),
            group => format!("apis/{group}/{}", mapping.version),
        };
        let paths = self.v3.paths(&self.client).await.ok()?;
        let bytes = paths
            .get(&group_version)?
            .schema(&self.client, "application/json")
            .await
            .ok()?;
        let spec: Value = serde_json::from_slice(&bytes).ok()?;
        let patch = spec
            .get("paths")?
            .as_object()?
            .values()
            .filter_map(|path| path.get("patch"))
            .find(|patch| {
                patch
                    .get(GVK_EXTENSION)
                    .is_some_and(|gvk| gvk_matches(mapping, gvk))
            })?;
        patch
            .pointer("/requestBody/content")?
            .get(STRATEGIC_MERGE_PATCH)?;
        let built = match spec
            .pointer("/components/schemas")
            .and_then(Value::as_object)
        {
            Some(schemas) => {
                let root = definition_of(schemas, mapping)?;
                let schema = PatchSchema::from_openapi(schemas, root, "#/components/schemas/");
                documents.strategic(&schema).map_err(|e| e.to_string())
            }
            None => Err("OpenAPI V3 Components is nil".to_string()),
        };
        built
            .map_err(|e| eprintln!("warning: error calculating patch from openapi v3 spec: {e}"))
            .ok()
    }

    /// `getPatchTypeFromOpenAPI` and `buildStrategicMergeFromOpenAPI`.
    /// `None` falls back to the built-in types.
    async fn v2_patch(&self, mapping: &ResourceMapping, documents: &Documents) -> Option<Value> {
        let spec = self
            .v2
            .get_or_init(|| async { self.client.get("/openapi/v2").await.ok() })
            .await
            .as_ref()?;
        // `GetConsumes`.
        let patch = spec
            .get("paths")?
            .as_object()?
            .values()
            .filter_map(|path| path.get("patch"))
            .find(|patch| {
                patch
                    .get(GVK_EXTENSION)
                    .is_some_and(|gvk| gvk_matches(mapping, gvk))
            })?;
        patch
            .get("consumes")?
            .as_array()?
            .iter()
            .find(|c| c.as_str() == Some(STRATEGIC_MERGE_PATCH))?;
        let definitions = spec.get("definitions")?.as_object()?;
        let root = definition_of(definitions, mapping)?;
        let schema = PatchSchema::from_openapi(definitions, root, "#/definitions/");
        documents
            .strategic(&schema)
            .map_err(|e| eprintln!("warning: error calculating patch from openapi spec: {e}"))
            .ok()
    }
}

/// `gvkMatchesSingle`.
fn gvk_matches(mapping: &ResourceMapping, gvk: &Value) -> bool {
    let is = |key: &str, want: &str| gvk.get(key).and_then(Value::as_str) == Some(want);
    is("group", &mapping.group) && is("version", &mapping.version) && is("kind", &mapping.kind)
}

/// The definition that lists the kind (`gvkMatchesArray`, `LookupResource`).
fn definition_of<'a>(
    definitions: &'a Map<String, Value>,
    mapping: &ResourceMapping,
) -> Option<&'a str> {
    definitions
        .iter()
        .find(|(_, definition)| {
            definition
                .get(GVK_EXTENSION)
                .and_then(Value::as_array)
                .is_some_and(|list| list.iter().any(|gvk| gvk_matches(mapping, gvk)))
        })
        .map(|(name, _)| name.as_str())
}

/// The last step of `patchSimple`: strategic for a kind built into the scheme,
/// else a JSON merge patch.
fn from_builtins(
    documents: &Documents,
    modified: &Value,
    current: &Value,
) -> Result<(&'static str, Value)> {
    // `createPatchErrFormat`.
    let failed = |cause: String| {
        anyhow::anyhow!(
            "creating patch with:\noriginal:\n{}\nmodified:\n{modified}\ncurrent:\n{current}\nfor: {cause}",
            String::from_utf8_lossy(&documents.original)
        )
    };
    match PatchSchema::for_object(modified) {
        Some(schema) => {
            let patch = documents
                .strategic(&schema)
                .map_err(|e| failed(e.to_string()))?;
            Ok((STRATEGIC_MERGE_PATCH, patch))
        }
        None => {
            let preconditions = [
                require_key_unchanged("apiVersion"),
                require_key_unchanged("kind"),
                require_metadata_key_unchanged("name"),
            ];
            let patch = create_three_way_json_merge_patch(
                &documents.original,
                &documents.modified,
                &documents.current,
                &preconditions,
            )
            // `buildMergePatch`. Upstream's "At least one of apiVersion, kind and name was
            // changed" is never reached: a failed JSON precondition is not
            // `IsPreconditionFailed` (jsonmergepatch/patch.go:79-85).
            .map_err(|e| failed(e.to_string()))?;
            Ok((MERGE_PATCH, patch))
        }
    }
}

/// `asDeleteOptions` (prune.go:155): the delete of `--force` and `--prune`.
#[derive(Debug, Clone, Default)]
pub struct DeleteSettings {
    /// `--cascade`.
    pub cascade: CascadeStrategy,
    /// `--grace-period`; `None` is -1, the server's default.
    pub grace_period: Option<i64>,
}

impl DeleteSettings {
    pub fn options(&self) -> Value {
        let mut options = json!({"propagationPolicy": self.cascade.propagation_policy()});
        if let Some(seconds) = self.grace_period.filter(|g| *g >= 0) {
            options["gracePeriodSeconds"] = seconds.into();
        }
        options
    }
}

/// `Patcher.Force`: what `deleteAndCreate` deletes with, and how long it waits
/// for the object to go.
#[derive(Debug, Clone, Default)]
pub struct Force {
    pub delete: DeleteSettings,
    /// `--timeout`; 0 looks once.
    pub timeout: Duration,
}

/// What a `Patcher` writes to: one object of one resource.
pub struct Patcher<'a> {
    pub client: &'a ApiClient,
    pub openapi: &'a OpenApiPatch,
    pub mapping: &'a ResourceMapping,
    /// The object, to read it again after a conflict.
    pub item: &'a str,
    /// The query of the write.
    pub query: &'a str,
    /// `Patcher.ResourceVersion`: the version the patch is locked to.
    pub resource_version: Option<&'a str>,
    /// `--force`: replace an object that cannot be patched.
    pub force: Option<&'a Force>,
    /// `Info.Source`, named by a refused patch; empty names none.
    pub source: &'a str,
}

impl Patcher<'_> {
    /// `patchSimple`: the object as it is after patching `current`.
    async fn patch_simple(
        &self,
        modified: &Value,
        current: &Value,
        sent: &mut String,
    ) -> Result<(Applied, Value)> {
        let (content_type, mut patch) = self
            .openapi
            .create_patch(self.mapping, modified, current)
            .await?;
        if patch.as_object().is_some_and(|p| p.is_empty()) {
            return Ok((Applied::Unchanged, current.clone()));
        }
        // `addResourceVersion`.
        if let Some(version) = self.resource_version {
            patch["metadata"]["resourceVersion"] = Value::from(version);
        }
        *sent = go_marshal(&patch);
        let path = format!("{}{}", self.item, self.query);
        let patched = self.client.patch(&path, &patch, content_type).await?;
        Ok((Applied::Configured, patched))
    }

    /// `deleteAndCreate`: `original` is put back if `modified` is refused.
    async fn delete_and_create(
        &self,
        force: &Force,
        modified: &Value,
        original: Value,
    ) -> Result<(Applied, Value)> {
        self.client
            .delete_checked(self.item, &force.delete.options())
            .await?;
        // `PollUntilContextTimeout`, immediate, every second.
        let deadline = Instant::now() + force.timeout;
        loop {
            match self.client.get::<Value>(self.item).await {
                Err(GetError::NotFound(_)) => break,
                Err(e) => return Err(map_get_error(e)),
                Ok(_) => {}
            }
            let next = Instant::now() + Duration::from_secs(1);
            tokio::time::sleep_until(next.min(deadline)).await;
            if next >= deadline {
                anyhow::bail!("context deadline exceeded");
            }
        }
        let (collection, _) = self
            .item
            .rsplit_once('/')
            .context("object without a name")?;
        let collection = format!("{collection}{}", self.query);
        match create(self.client, &collection, modified.clone()).await {
            Ok(created) => Ok((Applied::Configured, created)),
            Err(error) => match create(self.client, &collection, original).await {
                Ok(_) => Err(error),
                Err(restore) => Err(anyhow::anyhow!(
                    "An error occurred force-replacing the existing object with the newly provided one:\n\n{error}.\n\nAdditionally, an error occurred attempting to restore the original object:\n\n{restore}"
                )),
            },
        }
    }

    /// `Patcher.Patch`: a conflict is retried on the object read again.
    /// `sent` is left holding the patch, or the object that replaced it.
    pub async fn patch(
        &self,
        modified: &Value,
        current: &Value,
        sent: &mut String,
    ) -> Result<(Applied, Value)> {
        let mut current = current.clone();
        let mut result = self.patch_simple(modified, &current, sent).await;
        for attempt in 1..=MAX_PATCH_RETRY {
            if !result.as_ref().is_err_and(is_conflict) {
                break;
            }
            if attempt > TRIES_BEFORE_BACK_OFF {
                tokio::time::sleep(PATCH_RETRY_BACK_OFF).await;
            }
            current = self
                .client
                .get::<Value>(self.item)
                .await
                .map_err(map_get_error)?;
            result = self.patch_simple(modified, &current, sent).await;
        }
        match (result, self.force) {
            (Err(e), Some(force)) if is_conflict(&e) || is_invalid(&e) => {
                *sent = go_marshal(modified);
                self.delete_and_create(force, modified, current).await
            }
            (result, _) => result.map_err(|e| add_source_to_err("patching", self.source, e)),
        }
    }
}

/// `Helper.CreateWithOptions` with `modify`: nulls and the resourceVersion are
/// dropped, so that an exported object, or the one read, can be created.
async fn create(client: &ApiClient, path: &str, mut body: Value) -> Result<Value> {
    prune_nulls_from_map(&mut body);
    if let Some(metadata) = body.get_mut("metadata").and_then(Value::as_object_mut) {
        metadata.remove("resourceVersion");
    }
    client.post(path, &body).await
}

/// `Info.String()` (cli-runtime resource/visitor.go).
pub(crate) fn info_string(mapping: &ResourceMapping, namespace: &str, name: &str) -> String {
    // `GroupVersionResource.String` and `GroupVersionKind.String`: the core
    // group is empty, so it starts with the slash.
    let group_version = format!("{}/{}", mapping.group, mapping.version);
    format!(
        "Resource: \"{group_version}, Resource={}\", GroupVersionKind: \"{group_version}, Kind={}\"\nName: \"{name}\", Namespace: \"{namespace}\"",
        mapping.plural, mapping.kind
    )
}

/// The `AddSourceToErr` text of a failed `info.Get()` (apply.go).
pub(crate) fn retrieving_current(mapping: &ResourceMapping, namespace: &str, name: &str) -> String {
    format!(
        "retrieving current configuration of:\n{}\nfrom server for:",
        info_string(mapping, namespace, name)
    )
}

/// Create the object, or patch the one that exists.
///
/// `body` carries the last-applied annotation. `namespace` is the `-n` flag;
/// without it the body's own, then `default`. `query` is that of the write.
#[allow(clippy::too_many_arguments)]
pub async fn apply_object(
    client: &ApiClient,
    openapi: &OpenApiPatch,
    mapping: &ResourceMapping,
    namespace: Option<&str>,
    body: &Value,
    query: &str,
    force: Option<&Force>,
    source: &str,
) -> Result<(Applied, Value)> {
    let name = crate::ops::value_name(body).context("resource is missing metadata.name")?;
    let namespace = mapping.namespaced.then(|| {
        namespace
            .map(String::from)
            .or_else(|| crate::ops::value_namespace(body))
            .unwrap_or_else(|| "default".to_string())
    });
    let item = build_path(mapping, namespace.as_deref(), Some(&name));
    let current = match client.get::<Value>(&item).await {
        Ok(current) => current,
        Err(GetError::NotFound(_)) => {
            // A create drops the nulls, after the annotation was taken from
            // the object with them.
            let collection = build_path(mapping, namespace.as_deref(), None);
            let collection = format!("{collection}{query}");
            let created = create(client, &collection, body.clone())
                .await
                .map_err(|e| add_source_to_err("creating", source, e))?;
            return Ok((Applied::Created, created));
        }
        Err(e) => {
            let namespace = namespace.as_deref().unwrap_or_default();
            let verb = retrieving_current(mapping, namespace, &name);
            return Err(add_source_to_err(&verb, source, map_get_error(e)));
        }
    };
    if current
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(LAST_APPLIED_ANNOTATION))
        .is_none()
    {
        eprintln!(
            "Warning: resource {}/{name} is missing the {LAST_APPLIED_ANNOTATION} annotation which is required by kubectl apply. kubectl apply should only be used on resources created declaratively by either kubectl create --save-config or kubectl apply. The missing annotation will be patched automatically.",
            mapping.plural
        );
    }

    // The builder sets the namespace on every namespaced object it reads; a
    // last-applied configuration with one must not look like a deletion.
    let mut modified = body.clone();
    if let Some(namespace) = &namespace {
        modified["metadata"]["namespace"] = Value::from(namespace.clone());
    }

    let patcher = Patcher {
        client,
        openapi,
        mapping,
        item: &item,
        query,
        resource_version: None,
        force,
        source,
    };
    let mut sent = String::new();
    let (applied, object) = patcher
        .patch(&modified, &current, &mut sent)
        .await
        .map_err(|e| {
            let namespace = namespace.as_deref().unwrap_or_default();
            let info = info_string(mapping, namespace, &name);
            let verb = format!("applying patch:\n{sent}\nto:\n{info}\nfor:");
            add_source_to_err(&verb, source, e)
        })?;
    warn_if_deleting(&object);
    Ok((applied, object))
}

/// `WarnIfDeleting`.
pub(crate) fn warn_if_deleting(object: &Value) {
    if object.pointer("/metadata/deletionTimestamp").is_some() {
        let name = crate::ops::value_name(object).unwrap_or_default();
        eprintln!("Warning: Detected changes to resource {name} which is currently being deleted.");
    }
}
