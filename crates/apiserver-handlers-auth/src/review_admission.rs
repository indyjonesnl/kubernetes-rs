//! `createHandler` (apiserver/pkg/endpoints/handlers/create.go) for the review
//! creates, which store nothing: decode, the system metadata, the field
//! manager, then the mutating chain ahead of each review's `REST.Create`, which
//! calls `createValidation`. Admission policies never see these resources
//! (pkg/kubeapiserver/admission/exclusion/resources.go); webhooks do.

use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{
    admission::{Admission, OperationOptions},
    create::checked_create_options,
    rest::{
        check_body_limit, dedup_owner_references_and_add_warning, is_dry_run,
        MAX_REQUEST_BODY_BYTES,
    },
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::fieldmanager::{
    manager_or_user_agent, schemas, FieldManager, ResetFields,
};
use kubernetes_rs_apiserver_registry::rest::{
    ensure_object_namespace_matches_request_namespace, wipe_object_meta_system_fields, Object,
    RequestContext,
};
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::dump::{decode_request_body, go_decodable_text, summarize_data};
use kubernetes_rs_common::fieldmanager::versionconverter::parse_group_version;
use kubernetes_rs_common::resource_encoding::Scheme;
use kubernetes_rs_common::{Error, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::collections::HashMap;

/// `decoder.Decode(body, &scope.Kind, r.New())` and the group version check
/// after it (create.go:128-148), as far as the body's `apiVersion` and `kind`
/// decide them. The JSON serializer fills what they omit (`gvkWithDefaults`,
/// runtime/serializer/json/json.go:116-128) and builds whatever type they then
/// name (`UseOrCreateObject`, runtime/codec.go:84-97), which must be in the
/// scheme and convert into the review (conversion/converter.go:216-224).
/// `transformDecodeError` (handlers/rest.go:245-256) words both failures.
/// Whether a type is in the scheme is what `legacyscheme.Scheme` can create,
/// not what is served.
pub(crate) fn check_group_version_kind(
    value: &serde_json::Value,
    group: &str,
    kind: &str,
    body: &[u8],
) -> Result<()> {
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
        data_version = "v1".to_string();
    }
    if (data_group.as_str(), data_version.as_str(), data_kind) == (group, "v1", kind) {
        return Ok(());
    }
    let data_api_version = if data_group.is_empty() {
        data_version.clone()
    } else {
        format!("{data_group}/{data_version}")
    };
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
    let Some(go_type) = Scheme::legacy().new_type_name(&data_group, &data_version, data_kind)
    else {
        return Err(cannot_be_handled(format!(
            "no kind {data_kind:?} is registered for version {data_api_version:?} in scheme \"pkg/api/legacyscheme/scheme.go:30\""
        )));
    };
    if (data_group.as_str(), data_kind) != (group, kind) {
        // The internal type's Go package is the group's first label.
        let package = group.split('.').next().unwrap_or(group);
        return Err(cannot_be_handled(format!(
            "converting ({go_type}) to ({package}.{kind}): unknown conversion"
        )));
    }
    // Another served version of this review converts, and is then refused.
    Err(Error::BadRequest(format!(
        "the API version in the data ({data_api_version}) does not match the expected API version ({group}/v1)"
    )))
}

/// The static parts of one review create's admission attributes.
pub(crate) struct ReviewCreate {
    kind: GroupVersionKind,
    resource: GroupVersionResource,
    /// `scope.Namer.ObjectName(obj)` of the decoded object (create.go:151-154):
    /// a POST names none in its URL, and a mutating webhook's rename does not
    /// change what the validating chain is told.
    name: String,
    dry_run: bool,
    field_manager: Option<String>,
    options: OperationOptions,
}

impl ReviewCreate {
    /// `createHandler` up to the decoded object (create.go:95-161): the body
    /// limit, `CreateOptions`, the decode with its `fieldValidation`, and the
    /// audit record of the request object.
    pub(crate) fn decode<T: Object + DeserializeOwned + Serialize>(
        group: &str,
        kind: &str,
        resource: &str,
        params: &HashMap<String, String>,
        body: &[u8],
    ) -> Result<(Self, T)> {
        check_body_limit(body, MAX_REQUEST_BODY_BYTES)?;
        let options = checked_create_options(params)?;

        // A generic parse first: a typed one refuses a duplicated key, which
        // upstream's strict decoder only reports under `fieldValidation`.
        let text = go_decodable_text(body);
        let mut value: serde_json::Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(e) => {
                return Err(decode_request_body::<serde_json::Value>(body)
                    .err()
                    .unwrap_or_else(|| Error::BadRequest(e.to_string())))
            }
        };
        check_group_version_kind(&value, group, kind, body)?;
        // The decode fills an omitted or empty `apiVersion`/`kind` from
        // `defaultGVK`, and admission is shown both.
        if let Some(object) = value.as_object_mut() {
            object.insert("apiVersion".into(), format!("{group}/v1").into());
            object.insert("kind".into(), kind.into());
        }
        let obj: T = match serde_json::from_value(value) {
            Ok(obj) => obj,
            Err(e) => {
                return Err(decode_request_body::<T>(body)
                    .err()
                    .unwrap_or_else(|| Error::BadRequest(e.to_string())))
            }
        };
        let warnings = kubernetes_rs_apiserver_defaults::validation::validate_strict_fields(
            params, body, &obj,
        )?;
        // `addStrictDecodingWarnings`: `add_warning` records on the request's
        // recorder, which outlives this context.
        let ctx = RequestContext::new(None);
        for warning in warnings {
            ctx.add_warning(warning);
        }
        kubernetes_rs_apiserver_core::audit::log_request_object(
            &obj,
            (group, "v1", resource),
            None,
        );

        let review = Self {
            name: obj.metadata().name.clone(),
            kind: GroupVersionKind {
                group: group.to_string(),
                version: "v1".to_string(),
                kind: kind.to_string(),
            },
            resource: GroupVersionResource {
                group: group.to_string(),
                version: "v1".to_string(),
                resource: resource.to_string(),
            },
            dry_run: is_dry_run(options.dry_run.as_deref()),
            field_manager: options.field_manager.clone(),
            options: OperationOptions::write(
                options.dry_run,
                options.field_manager,
                options.field_validation,
            ),
        };
        Ok((review, obj))
    }

    fn admission<'a>(
        &'a self,
        state: &'a ApiServerState,
        namespace: Option<&'a str>,
        user: &'a UserInfo,
    ) -> Admission<'a> {
        Admission {
            state,
            kind: &self.kind,
            resource: &self.resource,
            subresource: None,
            namespace,
            name: &self.name,
            user,
            dry_run: self.dry_run,
            forbid_create: false,
            options: self.options.clone(),
        }
    }

    /// Everything between the decode and `REST.Create` (create.go:165-208).
    pub(crate) async fn admit<T: Object>(
        &self,
        state: &ApiServerState,
        namespace: Option<&str>,
        user: &UserInfo,
        mut obj: T,
    ) -> Result<T> {
        wipe_object_meta_system_fields(obj.metadata_mut());
        ensure_object_namespace_matches_request_namespace(namespace, obj.metadata_mut())?;
        let ctx = RequestContext::new(namespace).with_user(user);
        dedup_owner_references_and_add_warning(&mut obj, &ctx, false);
        // `scope.FieldManager.UpdateNoErrors` against an empty live object
        // (create.go:199); no review strategy resets fields.
        let api_version = format!("{}/{}", self.kind.group, self.kind.version);
        let obj = FieldManager::new(&api_version, None, ResetFields::default())
            .with_schema(schemas::builtin(&api_version, &self.kind.kind))
            .update_no_errors(
                None,
                obj,
                &manager_or_user_agent(self.field_manager.as_deref()),
            );
        let mut obj = self
            .admission(state, namespace, user)
            .admit(Operation::Create, obj, None)
            .await?;
        dedup_owner_references_and_add_warning(&mut obj, &ctx, true);
        Ok(obj)
    }

    /// `createValidation`, which `REST.Create` calls after its own checks.
    pub(crate) async fn validate<T: Object>(
        &self,
        state: &ApiServerState,
        namespace: Option<&str>,
        user: &UserInfo,
        obj: &T,
    ) -> Result<()> {
        let ctx = RequestContext::new(namespace).with_user(user);
        self.admission(state, namespace, user)
            .validate(&ctx, Operation::Create, Some(obj), None)
            .await
    }
}
