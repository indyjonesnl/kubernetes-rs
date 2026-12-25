//! Client-side schema validation for a server without the `fieldValidation`
//! query parameter: `Factory.Validator`
//! (`kubectl/pkg/cmd/util/factory_client_access.go`).
//!
//! * `paramVerifyingSchema` (`kubectl/pkg/validation/schema.go`) runs the
//!   schema only when the server does not support the parameter.
//! * The verifiers are `cli-runtime/pkg/resource/query_param_verifier{_v3,}.go`
//!   behind `NewFallbackQueryParamVerifier`.
//! * The schema is `schemaValidation` (`kubectl/pkg/validation/validation.go`)
//!   over the `/openapi/v2` definitions, walked as
//!   `kube-openapi/pkg/util/proto/validation/types.go` does.
//!
//! `NoDoubleKeySchema` has no counterpart: the manifest parser already refuses
//! a duplicated key.

use std::collections::{BTreeMap, HashMap};

use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::{Map, Value};

use crate::discovery_cache::OpenApiV3Client;

/// `resource.stopValidateMessage` (visitor.go).
const STOP_VALIDATE: &str =
    "if you choose to ignore these errors, turn validation off with --validate=false";

/// One `apiVersion`/`kind`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Gvk {
    group: String,
    version: String,
    kind: String,
}

impl Gvk {
    /// `GroupVersionKind.String()`.
    fn text(&self) -> String {
        format!("{}/{}, Kind={}", self.group, self.version, self.kind)
    }
}

// ---------------------------------------------------------------------------
// proto.Schema (kube-openapi/pkg/util/proto/document.go)
// ---------------------------------------------------------------------------

struct Schema {
    /// `GetPath().String()`: the definition and the fields down to here.
    path: String,
    node: Node,
}

enum Node {
    Ref(String),
    Map(Box<Schema>),
    Array(Box<Schema>),
    Kind {
        fields: HashMap<String, Schema>,
        required: Vec<String>,
    },
    Primitive(String),
    Arbitrary,
}

/// `ParseSchema`.
fn parse_schema(s: &Value, path: String) -> Schema {
    if let Some(r) = s.get("$ref").and_then(Value::as_str) {
        let name = r.strip_prefix("#/definitions/").unwrap_or(r).to_string();
        return Schema {
            path,
            node: Node::Ref(name),
        };
    }
    let kind_of = |properties: &Map<String, Value>, path: &str| Node::Kind {
        fields: properties
            .iter()
            .map(|(name, sub)| (name.clone(), parse_schema(sub, format!("{path}.{name}"))))
            .collect(),
        required: s
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
    };
    let properties = s.get("properties").and_then(Value::as_object);
    let node = match s.get("type").and_then(Value::as_str) {
        None => match properties {
            Some(p) => kind_of(p, &path),
            None => Node::Arbitrary,
        },
        Some("object") => match properties {
            Some(p) => kind_of(p, &path),
            None => Node::Map(Box::new(match s.get("additionalProperties") {
                Some(sub @ Value::Object(_)) => parse_schema(sub, path.clone()),
                _ => Schema {
                    path: path.clone(),
                    node: Node::Arbitrary,
                },
            })),
        },
        Some("array") => Node::Array(Box::new(match s.get("items") {
            Some(sub) => parse_schema(sub, path.clone()),
            None => Schema {
                path: path.clone(),
                node: Node::Arbitrary,
            },
        })),
        Some(primitive) => Node::Primitive(primitive.to_string()),
    };
    Schema { path, node }
}

/// `openapi.Resources` (`kubectl/pkg/util/openapi/openapi.go`).
struct Resources {
    models: HashMap<String, Schema>,
    resources: HashMap<Gvk, String>,
}

impl Resources {
    fn new(document: &Value) -> Self {
        let mut models = HashMap::new();
        let mut resources = HashMap::new();
        let definitions = document.get("definitions").and_then(Value::as_object);
        for (name, definition) in definitions.into_iter().flatten() {
            let gvks = definition
                .get("x-kubernetes-group-version-kind")
                .and_then(Value::as_array);
            for gvk in gvks.into_iter().flatten().filter_map(gvk_of_extension) {
                resources.insert(gvk, name.clone());
            }
            models.insert(name.clone(), parse_schema(definition, name.clone()));
        }
        Self { models, resources }
    }

    /// `LookupResource`.
    fn lookup(&self, gvk: &Gvk) -> Option<&Schema> {
        self.models.get(self.resources.get(gvk)?)
    }
}

/// One entry of `x-kubernetes-group-version-kind`.
fn gvk_of_extension(v: &Value) -> Option<Gvk> {
    let field = |k: &str| v.get(k)?.as_str().map(str::to_string);
    Some(Gvk {
        group: field("group")?,
        version: field("version")?,
        kind: field("kind").filter(|k| !k.is_empty())?,
    })
}

// ---------------------------------------------------------------------------
// proto/validation/types.go
// ---------------------------------------------------------------------------

/// `itemFactory(path, v).Accept(schema)`, appending the errors' texts.
fn validate_item(
    resources: &Resources,
    schema: &Schema,
    value: &Value,
    path: &str,
    errors: &mut Vec<String>,
) {
    let invalid_type = |expected: &str, actual: &str| {
        format!(
            "ValidationError({path}): invalid type for {}: got \"{actual}\", expected \"{expected}\"",
            schema.path
        )
    };
    let nil = |path: &str| format!("unknown object type \"nil\" in {path}");
    // `VisitReference`.
    if let Node::Ref(name) = &schema.node {
        if let Some(model) = resources.models.get(name) {
            validate_item(resources, model, value, path, errors);
        }
        return;
    }
    match value {
        Value::Null => errors.push(nil(path)),
        Value::Object(object) => match &schema.node {
            Node::Primitive(t) => errors.push(invalid_type(t, "map")),
            Node::Array(_) => errors.push(invalid_type("array", "map")),
            Node::Map(sub) => {
                for (key, v) in object.iter().collect::<BTreeMap<_, _>>() {
                    validate_item(resources, sub, v, &format!("{path}.{key}"), errors);
                }
            }
            Node::Kind { fields, required } => {
                for (key, v) in object.iter().collect::<BTreeMap<_, _>>() {
                    if v.is_null() {
                        continue;
                    }
                    match fields.get(key) {
                        Some(field) => {
                            validate_item(resources, field, v, &format!("{path}.{key}"), errors)
                        }
                        None => errors.push(format!(
                            "ValidationError({path}): unknown field \"{key}\" in {}",
                            schema.path
                        )),
                    }
                }
                for name in required {
                    if object.get(name).is_none_or(Value::is_null) {
                        errors.push(format!(
                            "ValidationError({path}): missing required field \"{name}\" in {}",
                            schema.path
                        ));
                    }
                }
            }
            Node::Arbitrary | Node::Ref(_) => {}
        },
        Value::Array(array) => match &schema.node {
            Node::Primitive(t) => errors.push(invalid_type(t, "array")),
            Node::Array(sub) => {
                for (i, v) in array.iter().enumerate() {
                    let item = format!("{path}[{i}]");
                    if v.is_null() {
                        errors.push(format!("ValidationError({path}): {}", nil(&item)));
                    } else {
                        validate_item(resources, sub, v, &item, errors);
                    }
                }
            }
            Node::Map(_) => errors.push(invalid_type("map", "array")),
            Node::Kind { .. } => errors.push(invalid_type("map", "array")),
            Node::Arbitrary | Node::Ref(_) => {}
        },
        scalar => {
            // `encoding/json` decodes every number into a float64.
            let kind = match scalar {
                Value::Bool(_) => "boolean",
                Value::Number(_) => "number",
                _ => "string",
            };
            match &schema.node {
                Node::Primitive(t) => {
                    let ok = match t.as_str() {
                        "boolean" => kind == "boolean",
                        "integer" | "number" => kind == "number",
                        "string" => true,
                        _ => false,
                    };
                    if !ok {
                        errors.push(invalid_type(t, kind));
                    }
                }
                Node::Array(_) => errors.push(invalid_type("array", kind)),
                Node::Map(_) | Node::Kind { .. } => errors.push(invalid_type("map", kind)),
                Node::Arbitrary | Node::Ref(_) => {}
            }
        }
    }
}

/// `getObjectKind`.
fn object_kind(object: &Value) -> std::result::Result<Gvk, Vec<String>> {
    let Some(fields) = object.as_object() else {
        return Err(vec!["invalid object to validate".into()]);
    };
    let mut errors = Vec::new();
    let (mut group, mut version) = (String::new(), String::new());
    match fields.get("apiVersion") {
        None | Some(Value::Null) => errors.push("apiVersion not set".to_string()),
        // `ParseGroupVersion`.
        Some(Value::String(s)) => match s.split('/').collect::<Vec<_>>()[..] {
            [v] => version = v.to_string(),
            [g, v] => (group, version) = (g.to_string(), v.to_string()),
            _ => errors.push(format!("unexpected GroupVersion string: {s}")),
        },
        Some(_) => errors.push("apiVersion isn't string type".to_string()),
    }
    let kind = match fields.get("kind") {
        Some(Value::String(s)) => s.clone(),
        None | Some(Value::Null) => {
            errors.push("kind not set".to_string());
            String::new()
        }
        Some(_) => {
            errors.push("kind isn't string type".to_string());
            String::new()
        }
    };
    if errors.is_empty() {
        Ok(Gvk {
            group,
            version,
            kind,
        })
    } else {
        Err(errors)
    }
}

/// `utilerrors.NewAggregate(errs).Error()`.
fn aggregate(errors: Vec<String>) -> String {
    let mut seen = Vec::new();
    for e in errors {
        if !seen.contains(&e) {
            seen.push(e);
        }
    }
    match seen.len() {
        1 => seen.remove(0),
        _ => format!("[{}]", seen.join(", ")),
    }
}

/// `validateResource`, and `validateList` for a `v1` `List`.
fn validate_object(resources: &Resources, object: &Value, gvk: &Gvk) -> Vec<String> {
    let mut errors = Vec::new();
    let one = |object: &Value, gvk: &Gvk, errors: &mut Vec<String>| {
        // A resource the document does not have is skipped.
        if let Some(schema) = resources.lookup(gvk) {
            validate_item(resources, schema, object, &gvk.kind, errors);
        }
    };
    if gvk.group.is_empty() && gvk.version == "v1" && gvk.kind == "List" {
        let Some(items) = object.get("items").and_then(Value::as_array) else {
            return vec!["invalid object to validate".into()];
        };
        for item in items {
            match object_kind(item) {
                Ok(gvk) => one(item, &gvk, &mut errors),
                Err(e) => errors.extend(e),
            }
        }
    } else {
        one(object, gvk, &mut errors);
    }
    errors
}

// ---------------------------------------------------------------------------
// The verifiers (cli-runtime/pkg/resource)
// ---------------------------------------------------------------------------

enum Support {
    Yes,
    /// `paramUnsupportedError`.
    No,
}

/// `supportsQueryParamV3`: `Err` when no patch operation is for `gvk`.
fn supports_v3(document: &Value, gvk: &Gvk) -> Result<Support> {
    let Some(paths) = document.get("paths").and_then(Value::as_object) else {
        bail!("Invalid OpenAPI V3 document");
    };
    for path in paths.values() {
        let Some(patch) = path.get("patch") else {
            continue;
        };
        if patch
            .get("x-kubernetes-group-version-kind")
            .and_then(gvk_of_extension)
            .as_ref()
            != Some(gvk)
        {
            continue;
        }
        return Ok(has_field_validation(
            patch,
            document,
            "/components/parameters",
        ));
    }
    bail!("Path not found for GVK ({}) in OpenAPI V3 doc", gvk.text())
}

/// Whether the operation lists the `fieldValidation` query parameter, directly
/// or through a `#/parameters/` reference.
fn has_field_validation(operation: &Value, document: &Value, globals: &str) -> Support {
    let parameters = operation.get("parameters").and_then(Value::as_array);
    for parameter in parameters.into_iter().flatten() {
        let parameter = match parameter.get("$ref").and_then(Value::as_str) {
            Some(r) => r
                .strip_prefix("#/parameters/")
                .and_then(|name| document.pointer(globals)?.get(name)),
            None => Some(parameter),
        };
        let is =
            |k: &str, v: &str| parameter.and_then(|p| p.get(k)).and_then(Value::as_str) == Some(v);
        if is("name", "fieldValidation") && is("in", "query") {
            return Support::Yes;
        }
    }
    Support::No
}

/// `supportsQueryParam` over `/openapi/v2`: `Err` when no patch operation is
/// for `gvk`.
fn supports_v2(document: &Value, gvk: &Gvk) -> Result<Support> {
    let paths = document.get("paths").and_then(Value::as_object);
    for path in paths.into_iter().flat_map(|p| p.values()) {
        let Some(patch) = path.get("patch") else {
            continue;
        };
        if patch
            .get("x-kubernetes-group-version-kind")
            .and_then(gvk_of_extension)
            .as_ref()
            != Some(gvk)
        {
            continue;
        }
        return Ok(has_field_validation(patch, document, "/parameters"));
    }
    bail!("couldn't find GVK in openapi")
}

fn namespace_gvk() -> Gvk {
    Gvk {
        group: String::new(),
        version: "v1".into(),
        kind: "Namespace".into(),
    }
}

/// `CRDFinder.HasCRD`.
async fn has_crd(client: &ApiClient, gvk: &Gvk) -> Result<bool> {
    let list: Value = client
        .get("/apis/apiextensions.k8s.io/v1/customresourcedefinitions")
        .await
        .map_err(|e| anyhow!("failed to check CRD: {e}"))?;
    let items = list.get("items").and_then(Value::as_array);
    Ok(items.into_iter().flatten().any(|crd| {
        let at = |p: &str| crd.pointer(p).and_then(Value::as_str);
        at("/spec/group") == Some(&gvk.group) && at("/spec/names/kind") == Some(&gvk.kind)
    }))
}

/// The validator of one command run: `Factory.Validator(directive)`.
pub struct Validator {
    client: ApiClient,
    openapi: std::sync::Arc<OpenApiV3Client>,
    /// `Strict`, `Warn` or `Ignore`.
    directive: &'static str,
    /// `newCachingVerifier`.
    verified: HashMap<Gvk, bool>,
    v2: Option<Value>,
    resources: Option<Resources>,
}

impl Validator {
    pub fn new(client: &ApiClient, directive: &'static str) -> Self {
        Self {
            client: crate::discovery::discovery_client(client),
            openapi: crate::discovery_cache::global_openapi_v3(),
            directive,
            verified: HashMap::new(),
            v2: None,
            resources: None,
        }
    }

    async fn v2(&mut self) -> Result<&Value> {
        if self.v2.is_none() {
            let document = self
                .client
                .get("/openapi/v2")
                .await
                .map_err(|e| anyhow!("failed to download openapi: {e}"))?;
            self.v2 = Some(document);
        }
        self.v2
            .as_ref()
            .ok_or_else(|| anyhow!("failed to download openapi"))
    }

    /// `queryParamVerifierV3.HasSupport`.
    async fn support_v3(&mut self, gvk: &Gvk) -> Result<Support> {
        let resource_path = |g: &Gvk| match g.group.as_str() {
            "" => format!("api/{}", g.version),
            group => format!("apis/{group}/{}", g.version),
        };
        let paths = self
            .openapi
            .paths(&self.client)
            .await
            .map_err(|e| anyhow!(e))?;
        let (group_version, of) = match paths.get(&resource_path(gvk)) {
            Some(gv) => (gv, gvk.clone()),
            // `GroupVersionNotFoundError`: a CRD the document does not list
            // yet is as capable as the built-in kinds.
            None => {
                if !has_crd(&self.client, gvk).await.unwrap_or(false) {
                    return Ok(Support::No);
                }
                let namespace = namespace_gvk();
                let gv = paths
                    .get(&resource_path(&namespace))
                    .ok_or_else(|| anyhow!("the /v1 OpenAPI document is missing"))?;
                (gv, namespace)
            }
        };
        let bytes = group_version
            .schema(&self.client, "application/json")
            .await
            .map_err(|e| anyhow!(e))?;
        supports_v3(&serde_json::from_slice(&bytes)?, &of)
    }

    /// `QueryParamVerifier.HasSupport`.
    async fn support_v2(&mut self, gvk: &Gvk) -> Result<Support> {
        let document = self.v2().await?;
        match supports_v2(document, gvk) {
            Ok(support) => Ok(support),
            Err(_) => match supports_v2(document, &namespace_gvk()) {
                Ok(Support::Yes) => Ok(if has_crd(&self.client, gvk).await? {
                    Support::Yes
                } else {
                    Support::No
                }),
                _ => Ok(Support::No),
            },
        }
    }

    /// `fallbackQueryParamVerifier.HasSupport`.
    async fn server_validates(&mut self, gvk: &Gvk) -> Result<bool> {
        if gvk.group.is_empty() && gvk.version == "v1" && gvk.kind == "List" {
            return Ok(false);
        }
        if let Some(known) = self.verified.get(gvk) {
            return Ok(*known);
        }
        let support = match self.support_v3(gvk).await {
            Ok(support) => support,
            // klog V(7): "openapi v3 error...falling back to legacy".
            Err(_) => self.support_v2(gvk).await?,
        };
        let validates = matches!(support, Support::Yes);
        self.verified.insert(gvk.clone(), validates);
        Ok(validates)
    }

    async fn errors(&mut self, object: &Value) -> Result<()> {
        let gvk = object_kind(object).map_err(|e| anyhow!(aggregate(e)))?;
        if self.server_validates(&gvk).await? {
            return Ok(());
        }
        match self.directive {
            "Strict" => {}
            "Warn" => {
                eprintln!("warning: cannot perform warn validation if server-side field validation is unsupported, skipping validation");
                return Ok(());
            }
            _ => return Ok(()),
        }
        if self.resources.is_none() {
            self.resources = Some(Resources::new(self.v2().await?));
        }
        let errors = match &self.resources {
            Some(resources) => validate_object(resources, object, &gvk),
            None => Vec::new(),
        };
        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow!(aggregate(errors)))
        }
    }

    /// `resource.ValidateSchema` inside the visitor: one document of `source`,
    /// lists not yet flattened.
    pub async fn validate(&mut self, source: &str, object: &Value) -> Result<()> {
        if self.directive == "Ignore" {
            return Ok(());
        }
        self.errors(object).await.map_err(|e| {
            anyhow!("error validating \"{source}\": error validating data: {e}; {STOP_VALIDATE}")
        })
    }

    /// `Schema.ValidateBytes` of the editor's text (`editoptions.go`), which
    /// reports the errors without the builder's file name around them.
    pub async fn validate_bytes(&mut self, text: &str) -> Result<()> {
        if self.directive == "Ignore" {
            return Ok(());
        }
        let document = crate::manifest::parse_documents(text)?.into_iter().next();
        self.errors(&document.unwrap_or_default()).await
    }

    /// [`Self::validate`] for every document of a manifest's text.
    pub async fn validate_manifest(&mut self, source: &str, text: &str) -> Result<()> {
        if self.directive == "Ignore" {
            return Ok(());
        }
        for document in crate::manifest::parse_documents(text)? {
            self.validate(source, &document).await?;
        }
        Ok(())
    }
}
