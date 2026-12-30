//! Port of `endpoints/handlers/rest.go`: the per-resource `RequestScope` and
//! the helpers every verb handler shares.

use std::collections::{HashMap, HashSet};

use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use kubernetes_rs_apiserver_defaults::validation::find_all_duplicate_json_keys;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{Decision, RequestAttributes};
use kubernetes_rs_common::dump::{decode_request_body, go_decodable_text, summarize_data};
use kubernetes_rs_common::fieldmanager::versionconverter::parse_group_version;
use kubernetes_rs_common::resource_encoding::Scheme;
use kubernetes_rs_common::types::OwnerReference;
use kubernetes_rs_common::{Error, Result};
use serde::Serialize;

use super::shadowed::{decode_in_document_order, merged_document};
use crate::state::ApiServerState;
use kubernetes_rs_apiserver_registry::rest::{Object, RequestContext, RestStorage};
use kubernetes_rs_apiserver_registry::ssa::{ApplyError, ApplyOptions, ApplyOutcome};

/// `MaxRequestBodyBytes` default: 3 MiB, "the same as etcd's maximum request
/// size" (staging/src/k8s.io/apiserver/pkg/server/config.go:253, :466).
pub const MAX_REQUEST_BODY_BYTES: i64 = 3 * 1024 * 1024;

/// `errors.NewRequestEntityTooLargeError` (apimachinery/pkg/api/errors/
/// errors.go): 413, reason `RequestEntityTooLarge`, message
/// `Request entity too large: <message>`.
pub fn request_entity_too_large_error(message: &str) -> Error {
    Error::Status(Box::new(kubernetes_rs_common::types::Status::failure(
        format!("Request entity too large: {message}"),
        "RequestEntityTooLarge",
        413,
    )))
}

/// The size check of `limitedReadBody` (rest.go:372-390) for a body that is
/// already buffered: a body of more than `limit` bytes is refused with
/// `limit is <limit>`; a `limit <= 0` reads without bound. Fails closed.
pub fn check_body_limit(body: &[u8], limit: i64) -> Result<()> {
    if limit > 0 && body.len() as u64 > limit as u64 {
        return Err(request_entity_too_large_error(&format!("limit is {limit}")));
    }
    Ok(())
}

/// Port of `limitedReadBody` (rest.go:372-390): read at most `limit + 1`
/// bytes of the request body and refuse it with 413 when it holds more than
/// `limit`. The stream is not read past `limit + 1` bytes, so an oversized
/// body is never buffered whole. `limit <= 0` reads the whole body.
pub async fn limited_read_body(body: axum::body::Body, limit: i64) -> Result<bytes::Bytes> {
    use futures::StreamExt;
    if limit <= 0 {
        return axum::body::to_bytes(body, usize::MAX)
            .await
            .map_err(|e| Error::BadRequest(e.to_string()));
    }
    let cap = limit as usize + 1;
    let mut stream = body.into_data_stream();
    let mut data = Vec::new();
    while data.len() < cap {
        match stream.next().await {
            Some(Ok(chunk)) => {
                let take = chunk.len().min(cap - data.len());
                data.extend_from_slice(&chunk[..take]);
            }
            Some(Err(e)) => return Err(Error::BadRequest(e.to_string())),
            None => break,
        }
    }
    check_body_limit(&data, limit)?;
    Ok(bytes::Bytes::from(data))
}

/// A resource's server-side apply: merge an apply configuration into the
/// live object (or into nothing, on create). Upstream's is the one
/// schema-driven `FieldManager.Apply`; ours is per resource until the
/// structured-merge port covers every type.
pub type ApplyFn<T> = fn(
    Option<&T>,
    &serde_json::Value,
    &ApplyOptions,
) -> std::result::Result<ApplyOutcome<T>, ApplyError>;

/// `RequestScope` (rest.go:63-101), reduced to what the handlers consult.
pub struct RequestScope<T: Object> {
    /// `Kind`: the GroupVersionKind served, and handed to admission.
    pub kind: GroupVersionKind,
    /// `Resource`: the GroupVersionResource served.
    pub resource: GroupVersionResource,
    /// `Subresource`: e.g. `status`, or `None` for the resource itself.
    pub subresource: Option<&'static str>,
    /// The `rest.Storage` behind the endpoints: a Store, or a subresource
    /// REST over one.
    pub store: Box<dyn RestStorage<T>>,
    /// Server-side apply, when the resource supports it.
    pub apply: Option<ApplyFn<T>>,
    /// What decoding a request body does beyond the field mapping: the
    /// scope's `Defaulter` and the conversion from the served version to the
    /// internal one. Upstream's codec runs both on every decode, and the
    /// patcher and the mutating-webhook dispatcher repeat them on the objects
    /// they build. Our served and internal types are one type, so only the
    /// behaviour remains — e.g. Secret's `stringData` folded into `data`.
    pub convert_to_internal: Option<fn(&mut T)>,
    /// How a PATCH reaches an object whose served version is not the stored
    /// one; see [`RequestVersionConversion`]. `None` for every resource that
    /// stores exactly what it serves.
    pub patch_conversion: Option<RequestVersionConversion>,
    /// `forbidCreateAdmission` wraps the admission chain
    /// (apiextensions-apiserver/pkg/apiserver/customresource_handler.go:388-401,
    /// :1523-1554): every `Create` is refused. Set only for custom resources
    /// whose CRD is Terminating.
    pub forbid_create: bool,
}

pub use kubernetes_rs_apiserver_registry::request_version_conversion::{
    RequestVersionConversion, StrictDecodeFn,
};

impl<T: Object> RequestScope<T> {
    /// The `apiVersion` a request body must carry, if it carries one.
    pub fn api_version(&self) -> String {
        if self.kind.group.is_empty() {
            self.kind.version.clone()
        } else {
            format!("{}/{}", self.kind.group, self.kind.version)
        }
    }

    /// Run [`Self::convert_to_internal`] on a freshly built object.
    pub(super) fn convert(&self, obj: &mut T) -> Result<()> {
        if let Some(convert) = self.convert_to_internal {
            convert(obj);
        }
        // `transformDecodeError` (handlers/rest.go:236-256): the codec
        // converts while decoding, so a failure is a decode error.
        self.store.convert_from_served(obj).map_err(|e| {
            let kind = &self.kind.kind;
            Error::BadRequest(format!(
                "{kind} in version {:?} cannot be handled as a {kind}: {e}",
                self.kind.version
            ))
        })?;
        self.store.decode_coerce(obj)
    }

    /// [`Self::convert`] for the object mutating admission produced:
    /// `GetObjectConvertor().Convert(VersionedObject, Object, nil)`
    /// (webhook/mutating/dispatcher.go:236) is the codec's converter, which
    /// coerces but does not default (`schemaCoercingConverter`).
    pub(super) fn convert_admitted(&self, obj: &mut T) -> Result<()> {
        if let Some(convert) = self.convert_to_internal {
            convert(obj);
        }
        // The dispatcher returns the converter's error as it is
        // (webhook/mutating/dispatcher.go:236-238).
        self.store
            .convert_from_served(obj)
            .map_err(Error::Internal)?;
        self.store.convert_coerce(obj)
    }

    /// `scope.FieldManager` (installer.go:697-722 `NewDefaultFieldManager`):
    /// the Update path's field manager for this resource or subresource.
    pub(super) fn field_manager(
        &self,
    ) -> kubernetes_rs_apiserver_registry::fieldmanager::FieldManager {
        let api_version = self.api_version();
        // The kind's `typeConverter`: the storage's own (a custom resource's
        // structural schema), else the vendored OpenAPI definition.
        let schema = self.store.field_schema().or_else(|| {
            kubernetes_rs_apiserver_registry::fieldmanager::schemas::builtin(
                &api_version,
                &self.kind.kind,
            )
        });
        kubernetes_rs_apiserver_registry::fieldmanager::FieldManager::new(
            &api_version,
            self.subresource,
            self.store.field_manager_reset_fields(),
        )
        .with_schema(schema)
        .with_converter(self.store.field_converter())
    }

    pub(super) fn namespace_scoped(&self) -> bool {
        self.store.namespace_scoped()
    }
}

/// The `WithAuthorization` filter's check for a resource request
/// (endpoints/filters/authorization.go).
pub async fn authorize(
    state: &ApiServerState,
    user: &UserInfo,
    verb: &str,
    resource: &GroupVersionResource,
    subresource: Option<&str>,
    namespace: Option<&str>,
    name: Option<&str>,
) -> Result<()> {
    let mut attrs = RequestAttributes::new(user.clone(), verb, resource.resource.clone())
        .with_api_group(resource.group.clone())
        .with_api_version(resource.version.clone());
    if let Some(subresource) = subresource {
        attrs = attrs.with_subresource(subresource);
    }
    if let Some(ns) = namespace {
        attrs = attrs.with_namespace(ns);
    } else if let (true, Some(name)) = (
        resource.group.is_empty() && resource.resource == "namespaces",
        name,
    ) {
        // requestinfo.go:194-197: a request on `/namespaces/{name}[/status|
        // /finalize]` carries the namespace's own name as its Namespace, so a
        // Role in that namespace grants it; the filter authorizes that.
        attrs = attrs.with_namespace(name);
    }
    if let Some(name) = name {
        attrs = attrs.with_name(name);
    }
    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => Ok(()),
        Decision::Deny(reason) => Err(Error::Forbidden(reason)),
    }
}

/// The `dryRun` query parameter as `metav1.*Options.DryRun` decodes it.
pub(crate) fn dry_run_param(params: &HashMap<String, String>) -> Option<Vec<String>> {
    params.get("dryRun").map(|v| vec![v.clone()])
}

/// `dryrun.IsDryRun` (apiserver/pkg/util/dryrun/dryrun.go): any value is a
/// dry run. The options validation that runs first admits only `All`.
pub fn is_dry_run(dry_run: Option<&[String]>) -> bool {
    dry_run.is_some_and(|d| !d.is_empty())
}

/// `decoder.Decode(body, &scope.Kind, r.New())` and the group version check
/// after it (create.go:128-148, update.go:119-142), as far as the body's
/// `apiVersion` and `kind` decide them, for the endpoint whose kind is
/// `group/version` `kind`. The JSON serializer fills what they omit
/// (`gvkWithDefaults`, runtime/serializer/json/json.go:116-128) and builds
/// whatever type they then name (`UseOrCreateObject`, runtime/codec.go:84-97),
/// which must be in the scheme and convert into the endpoint's type
/// (conversion/converter.go:216-224). `transformDecodeError`
/// (handlers/rest.go:245-256) words both failures. Whether a type is in the
/// scheme is what the scheme can create, not what is served.
///
/// An endpoint whose kind no scheme has is a custom resource's: its
/// unstructured decoder takes any kind, and `customResourceValidator` refuses
/// it later.
pub fn check_group_version_kind(
    value: &serde_json::Value,
    group: &str,
    version: &str,
    kind: &str,
    body: &[u8],
) -> Result<()> {
    let scheme = DecodeScheme::of(group);
    if scheme.go_type(group, version, kind).is_none() {
        return Ok(());
    }
    let api_version = value["apiVersion"].as_str().unwrap_or_default();
    let (mut data_group, mut data_version) = parse_group_version(api_version).map_err(|e| {
        Error::BadRequest(format!(
            "the object provided is unrecognized (must be of type {kind}): {e} ({})",
            summarize_data(body, 30)
        ))
    })?;
    let data_kind = value["kind"]
        .as_str()
        .filter(|k| !k.is_empty())
        .unwrap_or(kind);
    if data_version.is_empty() && (data_group.is_empty() || data_group == group) {
        data_group = group.to_string();
        data_version = version.to_string();
    }
    if (data_group.as_str(), data_version.as_str(), data_kind) == (group, version, kind) {
        return Ok(());
    }
    let api_version_of = |group: &str, version: &str| {
        if group.is_empty() {
            version.to_string()
        } else {
            format!("{group}/{version}")
        }
    };
    let data_api_version = api_version_of(&data_group, &data_version);
    let cannot_be_handled = |cause: String| {
        Error::BadRequest(format!(
            "{data_kind} in version {data_version:?} cannot be handled as a {kind}: {cause}"
        ))
    };
    // json.go:196-198: no version, even after the defaults.
    if data_version.is_empty() {
        return Err(cannot_be_handled(format!(
            "Object 'apiVersion' is missing in '{}'",
            go_decodable_text(body)
        )));
    }
    let Some(go_type) = scheme.go_type(&data_group, &data_version, data_kind) else {
        return Err(cannot_be_handled(format!(
            "no kind {data_kind:?} is registered for version {data_api_version:?} in scheme {:?}",
            scheme.name()
        )));
    };
    if (internal_package(&data_group), data_kind) != (internal_package(group), kind) {
        return Err(cannot_be_handled(format!(
            "converting ({go_type}) to ({}.{kind}): unknown conversion",
            internal_package(group)
        )));
    }
    // Another served version of this type converts, and is then refused.
    Err(Error::BadRequest(format!(
        "the API version in the data ({data_api_version}) does not match the expected API version ({})",
        api_version_of(group, version)
    )))
}

/// The scheme an endpoint's serializer decodes with.
#[derive(Clone, Copy)]
enum DecodeScheme {
    /// `legacyscheme.Scheme`.
    Legacy,
    /// apiextensions-apiserver/pkg/apiserver/apiserver.go:55.
    ApiExtensions,
    /// kube-aggregator/pkg/apiserver/scheme/scheme.go:28.
    Aggregator,
}

impl DecodeScheme {
    fn of(group: &str) -> Self {
        match group {
            "apiextensions.k8s.io" => Self::ApiExtensions,
            "apiregistration.k8s.io" => Self::Aggregator,
            _ => Self::Legacy,
        }
    }

    /// The name `runtime.NewScheme` takes from its caller.
    fn name(self) -> &'static str {
        match self {
            Self::Legacy => "pkg/api/legacyscheme/scheme.go:30",
            Self::ApiExtensions => "pkg/apiserver/apiserver.go:55",
            Self::Aggregator => "pkg/apiserver/scheme/scheme.go:28",
        }
    }

    /// The Go type of what `Scheme.New` returns; `None` if not registered.
    fn go_type(self, group: &str, version: &str, kind: &str) -> Option<String> {
        let (own_group, kinds): (&str, &[&str]) = match self {
            Self::Legacy => return Scheme::legacy().new_type_name(group, version, kind),
            Self::ApiExtensions => (
                "apiextensions.k8s.io",
                &[
                    "CustomResourceDefinition",
                    "CustomResourceDefinitionList",
                    "ConversionReview",
                ],
            ),
            Self::Aggregator => ("apiregistration.k8s.io", &["APIService", "APIServiceList"]),
        };
        if group == own_group && matches!(version, "v1" | "v1beta1") && kinds.contains(&kind) {
            return Some(format!("{version}.{kind}"));
        }
        // `metav1.AddToGroupVersion`'s unversioned types, which `Scheme.New`
        // creates by kind alone.
        matches!(
            kind,
            "Status" | "APIVersions" | "APIGroupList" | "APIGroup" | "APIResourceList"
        )
        .then(|| format!("v1.{kind}"))
    }
}

/// The Go package of a group's internal types (`pkg/apis/<package>`).
fn internal_package(group: &str) -> &str {
    match group {
        // `events.k8s.io` shares the core `Event`.
        "" | "events.k8s.io" => "core",
        "internal.apiserver.k8s.io" => "apiserverinternal",
        _ => group.split('.').next().unwrap_or(group),
    }
}

/// The JSON half of `decoder.Decode` (create.go:~140): `body` (already
/// [`go_decodable_text`]) as a `T`, merging the occurrences of a duplicated
/// key as Go decodes them. `check` judges the parsed document before the typed
/// decode. The second value is the merged document, when a key was duplicated.
pub fn decode_versioned<T: serde::de::DeserializeOwned>(
    api_version: &str,
    kind: &str,
    text: &str,
    check: impl FnOnce(&serde_json::Value) -> Result<()>,
) -> Result<(T, Option<String>)> {
    let body = text.as_bytes();
    // A generic JSON parse keeps the last of a duplicated key, where a typed
    // parse refuses the document. Upstream's strict decoder reports the
    // duplicate as a strict error, which Warn only warns about, so parse
    // generically first and let `validate_strict_fields` judge duplicates
    // from the raw bytes.
    let value: serde_json::Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            return Err(decode_request_body::<T>(body)
                .err()
                .unwrap_or_else(|| Error::BadRequest(e.to_string())))
        }
    };

    check(&value)?;

    // With a duplicated key the last-wins `value` neither holds every member
    // upstream decodes, merges repeated ones, nor keeps their order.
    let duplicated = !find_all_duplicate_json_keys(text).is_empty();
    let value = if duplicated {
        merged_document(api_version, kind, body)?
    } else {
        value
    };
    let typed = serde_json::from_value::<T>(value.clone());
    if duplicated {
        decode_in_document_order::<T>(api_version, kind, body, &value, typed.is_err())?;
    }
    let obj = match typed {
        Ok(obj) => obj,
        // The typed decode of the original bytes fails the same way, and its
        // error quotes the body as the client sent it.
        Err(e) => {
            return Err(decode_request_body::<T>(body)
                .err()
                .filter(|raw| !duplicated || !raw.to_string().contains("duplicate field"))
                .unwrap_or_else(|| Error::BadRequest(e.to_string())));
        }
    };
    Ok((obj, duplicated.then(|| value.to_string())))
}

/// Decode a create/update body the way `createHandler` and `UpdateResource`
/// do (create.go:116-148, update.go:104-136): into the typed object, with
/// unknown and duplicate fields rejected, warned about or ignored per
/// `fieldValidation` (`validate_strict_fields` implements that directive,
/// defaulting to Warn as `fieldValidation("")` does, rest.go:409-413), and
/// with a body naming another API version rejected.
///
/// Returns the object and the strict-decoding warnings.
pub(super) fn decode<T: Object>(
    scope: &RequestScope<T>,
    params: &HashMap<String, String>,
    body: &[u8],
) -> Result<(T, Vec<String>)> {
    // Go's decoder replaces invalid UTF-8 and unpaired surrogates inside
    // strings with U+FFFD rather than rejecting the body; serde_json refuses
    // both, so decode the replaced text.
    let text = go_decodable_text(body);
    let body = text.as_bytes();
    let (mut obj, merged) = decode_versioned::<T>(
        &scope.api_version(),
        &scope.kind.kind,
        &text,
        |value| {
            let gvk = &scope.kind;
            check_group_version_kind(value, &gvk.group, &gvk.version, &gvk.kind, body)?;
            // A custom resource's version is all that is left to refuse.
            if let Some(api_version) = value
                .get("apiVersion")
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
            {
                let expected = scope.api_version();
                if api_version != expected {
                    return Err(Error::BadRequest(format!(
                        "the API version in the data ({api_version}) does not match the expected API version ({expected})"
                    )));
                }
            }
            Ok(())
        },
    )?;

    // Strictness judges the body against the served version's fields, so it
    // runs before conversion drops any of them.
    // Unknown fields are those of the merged document: every occurrence's.
    let mut warnings = kubernetes_rs_apiserver_defaults::validation::validate_strict_fields_of(
        params,
        body,
        merged.as_ref().map_or(body, |m| m.as_bytes()),
        &obj,
    )?;
    scope.store.decode_strict(&obj)?;
    // Warn: the codec's StrictDecodingError is only warned about
    // (rest.go:439-446 addStrictDecodingWarnings).
    if kubernetes_rs_apiserver_defaults::validation::FieldValidationMode::from_query(params)
        == kubernetes_rs_apiserver_defaults::validation::FieldValidationMode::Warn
    {
        warnings.extend(
            scope
                .store
                .decode_unknown_fields(&obj)
                .into_iter()
                .map(|field| format!("unknown field \"{field}\"")),
        );
    }
    scope.convert(&mut obj)?;
    Ok((obj, warnings))
}

/// `DuplicateOwnerReferencesWarningFormat` (rest.go:55-57).
const DUPLICATE_OWNER_REFERENCES_WARNING: &str = ".metadata.ownerReferences contains duplicate entries; API server dedups owner references in 1.20+, and may reject such requests as early as 1.24; please fix your requests; duplicate UID(s) observed: ";
/// `DuplicateOwnerReferencesAfterMutatingAdmissionWarningFormat`
/// (rest.go:58-62).
const DUPLICATE_OWNER_REFERENCES_AFTER_ADMISSION_WARNING: &str = ".metadata.ownerReferences contains duplicate entries after mutating admission happens; API server dedups owner references in 1.20+, and may reject such requests as early as 1.24; please fix your requests; duplicate UID(s) observed: ";

/// `dedupOwnerReferences` (rest.go:293-313): drops an entry only when it is
/// wholly equal to one already kept (the UID set is a short-circuit, as
/// upstream), and reports the UID of each dropped entry.
pub fn dedup_owner_references(refs: &[OwnerReference]) -> (Vec<OwnerReference>, Vec<String>) {
    let mut result: Vec<OwnerReference> = Vec::new();
    let mut duplicates = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for r in refs {
        // `hasOwnerReference` (rest.go:323-330) compares whole entries.
        if !seen.contains(r.uid.as_str()) || !result.contains(r) {
            seen.insert(r.uid.as_str());
            result.push(r.clone());
        } else {
            duplicates.push(r.uid.clone());
        }
    }
    (result, duplicates)
}

/// `dedupOwnerReferencesAndAddWarning` (rest.go:334-353). Called before and
/// after mutating admission on create and update, and only after it on patch.
pub fn dedup_owner_references_and_add_warning<T: Object>(
    obj: &mut T,
    ctx: &RequestContext,
    after_mutating_admission: bool,
) {
    let Some(refs) = obj.metadata().owner_references.as_deref() else {
        return;
    };
    let (deduped, duplicates) = dedup_owner_references(refs);
    if duplicates.is_empty() {
        return;
    }
    let prefix = if after_mutating_admission {
        DUPLICATE_OWNER_REFERENCES_AFTER_ADMISSION_WARNING
    } else {
        DUPLICATE_OWNER_REFERENCES_WARNING
    };
    ctx.add_warning(format!("{prefix}{}", duplicates.join(", ")));
    obj.metadata_mut().owner_references = Some(deduped);
}

/// `checkName` (rest.go:272-290).
/// The `FinishRequest` closure shared by create.go:211-218, update.go:226-240
/// and patch.go:710-726:
///
/// ```text
/// result, err := requestFunc()
/// // If the object wasn't committed to storage because it's serialized size was too large,
/// // it is safe to remove managedFields (which can be large) and try again.
/// if isTooLargeError(err) { ...SetManagedFields(nil)...; result, err = requestFunc() }
/// ```
///
/// `request(strip_managed_fields)` runs one attempt; the second attempt is
/// made at most once, and only for a too-large error.
pub async fn retry_without_managed_fields_if_too_large<R, Fut>(
    mut request: impl FnMut(bool) -> Fut,
) -> Result<R>
where
    Fut: std::future::Future<Output = Result<R>>,
{
    match request(false).await {
        Err(e) if e.is_too_large_error() => request(true).await,
        other => other,
    }
}

pub fn check_name<T: Object>(obj: &T, name: &str, namespace: Option<&str>) -> Result<()> {
    let meta = obj.metadata();
    if meta.name.is_empty() {
        // `ObjectName` refuses an empty name with `errEmptyName`
        // (namer.go:74-85).
        return Err(Error::BadRequest(format!(
            "the name of the object ({name} based on URL) was undeterminable: name must be provided"
        )));
    }
    if meta.name != name {
        return Err(Error::BadRequest(format!(
            "the name of the object ({}) does not match the name on the URL ({name})",
            meta.name
        )));
    }
    if let Some(namespace) = namespace.filter(|ns| !ns.is_empty()) {
        let obj_namespace = meta.namespace.as_deref().unwrap_or("");
        if !obj_namespace.is_empty() && obj_namespace != namespace {
            return Err(Error::BadRequest(format!(
                "the namespace of the object ({obj_namespace}) does not match the namespace on the request ({namespace})"
            )));
        }
    }
    Ok(())
}

/// `transformResponseObject` for a JSON client, with the request's warnings
/// as `Warning: 299` headers (endpoints/filters/warning.go).
pub fn respond<B: Serialize>(status: StatusCode, body: &B, ctx: &RequestContext) -> Response {
    let mut headers = HeaderMap::new();
    for value in ctx.warning_headers() {
        if let Ok(v) = HeaderValue::from_bytes(value.as_bytes()) {
            headers.append(header::WARNING, v);
        }
    }
    // `WriteObjectNegotiated` -> `audit.LogResponseObject`
    // (responsewriters/writers.go:346): the object is recorded where it is
    // serialized, not read back from the body by the audit filter.
    kubernetes_rs_apiserver_core::audit::log_response_object(body);
    // `TrackSerializeResponseObjectLatency` (responsewriters/writers.go:354)
    // times the serializer call.
    let mut response =
        kubernetes_rs_common::latency_trackers::track_serialize_response_object_latency_sync(
            || (status, headers, Json(body)).into_response(),
        );
    if status.is_success() {
        // The serializer is chosen from the request's `Accept` for every
        // resource, not per kind (`transformResponseObject`,
        // staging/src/k8s.io/apiserver/pkg/endpoints/handlers/response.go
        // `WriteObjectNegotiated` -> `negotiation.NegotiateOutputMediaType`).
        // The response middleware re-encodes when the client asked for
        // protobuf and a schema is registered for the body's GVK.
        response
            .extensions_mut()
            .insert(kubernetes_rs_apiserver_core::response::NativeProtoOptIn::from_body());
    }
    response
}

/// [`respond`] for a typed object served by `scope`: the body names the
/// scope's kind and apiVersion even when the stored object carries none.
///
/// Upstream's encoder stamps the GVK from the scheme on every encode
/// (staging/src/k8s.io/apimachinery/pkg/runtime/serializer/versioning/versioning.go
/// `codec.doEncode`: `objectKind.SetGroupVersionKind(gvk)`), so a typed
/// client's `UpdateStatus` (empty TypeMeta on the wire) still gets
/// `kind`/`apiVersion` back. #2450.
pub(crate) fn respond_object<T: Object>(
    scope: &RequestScope<T>,
    status: StatusCode,
    obj: &T,
    ctx: &RequestContext,
) -> Response {
    let Ok(mut value) = serde_json::to_value(obj) else {
        return respond(status, obj, ctx);
    };
    if let Some(map) = value.as_object_mut() {
        for (key, want) in [
            ("apiVersion", scope.api_version()),
            ("kind", scope.kind.kind.clone()),
        ] {
            let missing = map
                .get(key)
                .and_then(|v| v.as_str())
                .is_none_or(str::is_empty);
            if missing {
                map.insert(key.to_string(), serde_json::Value::String(want));
            }
        }
    }
    respond(status, &value, ctx)
}

/// The serializer choice of `transformResponseObject`
/// (endpoints/handlers/response.go): a client that negotiates
/// `application/vnd.kubernetes.protobuf` gets the object in the protobuf
/// envelope instead of JSON. Only successful responses are re-encoded; an
/// error Status stays JSON, as every kubernetes-rs error does today.
pub async fn negotiate(headers: &HeaderMap, response: Response) -> Response {
    use kubernetes_rs_apiserver_core::response::{negotiate_content_type, ContentType};

    if negotiate_content_type(headers) != ContentType::Protobuf {
        return response;
    }
    encode_protobuf(response).await
}

/// The protobuf half of [`negotiate`]: the caller has already decided the
/// client is served protobuf. Only successful responses are re-encoded.
pub async fn encode_protobuf(response: Response) -> Response {
    use kubernetes_rs_apiserver_core::response::{encode_native, ContentType};

    if !response.status().is_success() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let Ok(json) = axum::body::to_bytes(body, usize::MAX).await else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to read the response",
        )
            .into_response();
    };
    let type_meta: serde_json::Value = serde_json::from_slice(&json).unwrap_or_default();
    let api_version = type_meta["apiVersion"].as_str().unwrap_or_default();
    let kind = type_meta["kind"].as_str().unwrap_or_default();
    let bytes =
        kubernetes_rs_common::latency_trackers::track_serialize_response_object_latency_sync(
            || encode_native(&json, api_version, kind),
        );
    // A kind with no registered protobuf schema is not marshalable
    // (protobuf.go:50-62 `errNotMarshalable`); such a kind is never offered
    // protobuf (handlers/rest.go:126-156 `AllowsMediaTypeTransform`), so the
    // client gets JSON under a JSON Content-Type. JSON is never sent under a
    // protobuf Content-Type: client-go proto-decodes `Unknown.raw` directly.
    let Some(bytes) = bytes else {
        return Response::from_parts(parts, axum::body::Body::from(json));
    };
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(ContentType::Protobuf.mime_type()),
    );
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, axum::body::Body::from(bytes))
}
/// The namespace `admission.NewAttributesRecord` is given. A request on a
/// Namespace object carries the object's own name: `/namespaces/{name}` sets
/// `RequestInfo.Namespace` (endpoints/request/requestinfo.go:194-197) and a
/// create sets `namespace = name` (endpoints/handlers/create.go:153-155).
pub(crate) fn admission_namespace<'a>(
    resource: &GroupVersionResource,
    namespace: Option<&'a str>,
    name: &'a str,
) -> Option<&'a str> {
    if resource.group.is_empty() && resource.resource == "namespaces" && !name.is_empty() {
        return Some(name);
    }
    namespace
}
