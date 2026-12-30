//! Port of `endpoints/handlers/delete.go` (`DeleteResource`, :57-197;
//! `DeleteCollection`, :199-340).

use std::collections::HashMap;

use axum::http::StatusCode;
use axum::response::Response;
use kubernetes_rs_common::admission::GroupVersionResource;
use kubernetes_rs_common::api_errors::{new_forbidden, new_internal_error};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{Decision, RequestAttributes};
use kubernetes_rs_common::deletion::DeleteOptions;
use kubernetes_rs_common::{Error, List, Result, Status};
use kubernetes_rs_storage::corrupt_obj::unsafe_deletion_enabled;
use kubernetes_rs_storage::Storage;
use kubernetes_rs_validation::metav1::validate_delete_options;
use kubernetes_rs_validation_base::field::{Error as FieldError, Path};

use super::admission::{Admission, DeleteValidation, OperationOptions};
use super::rest::{
    admission_namespace, dry_run_param, is_dry_run, respond, respond_object, RequestScope,
};
use crate::state::ApiServerState;
use kubernetes_rs_apiserver_core::list_options::{prepare_list, validate_list_options};
use kubernetes_rs_apiserver_registry::generic::store::{
    matches_single, too_large_resource_version,
};
use kubernetes_rs_apiserver_registry::generic::Deleted;
use kubernetes_rs_apiserver_registry::rest::{zero_delete_options, Object, RequestContext};

const UNSAFE_DELETE_VERB: &str = "unsafe-delete-ignore-read-errors";

/// `DeleteOptions` from the request (delete.go:86-126): a non-empty body is
/// decoded as `DeleteOptions` and the query string ignored; an empty body
/// takes the options from the query. Then `ValidateDeleteOptions`.
pub fn decode_delete_options(
    params: &HashMap<String, String>,
    body: &[u8],
) -> Result<DeleteOptions> {
    let mut options = if !body.is_empty() {
        serde_json::from_slice::<DeleteOptions>(body)
            .map_err(|e| Error::BadRequest(e.to_string()))?
    } else {
        let bad_request = |e: &dyn std::fmt::Display| Error::BadRequest(e.to_string());
        DeleteOptions {
            grace_period_seconds: params
                .get("gracePeriodSeconds")
                .map(|v| v.parse::<i64>())
                .transpose()
                .map_err(|e| bad_request(&e))?,
            propagation_policy: params.get("propagationPolicy").cloned().map(Into::into),
            orphan_dependents: params
                .get("orphanDependents")
                .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
            dry_run: dry_run_param(params),
            ignore_store_read_error_with_cluster_breaking_potential: params
                .get("ignoreStoreReadErrorWithClusterBreakingPotential")
                .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
            ..zero_delete_options()
        }
    };
    // delete.go:128-130: without the gate the option is dropped.
    if !unsafe_deletion_enabled() {
        options.ignore_store_read_error_with_cluster_breaking_potential = None;
    }

    let errs = validate_delete_options(&options);
    if !errs.is_empty() {
        // delete.go:132 / :307.
        return Err(Error::new_invalid("meta.k8s.io", "DeleteOptions", "", errs));
    }
    Ok(options)
}

/// delete.go:118 and :294: with a body, the decoded `DeleteOptions` are the
/// audit event's request object (`audit.LogRequestObject`). The options carry
/// no TypeMeta here, so the `v1` `DeleteOptions` identity the decoder would
/// have set is added.
fn log_delete_options<T: Object>(scope: &RequestScope<T>, options: &DeleteOptions, body: &[u8]) {
    if body.is_empty() {
        return;
    }
    if let Ok(mut v) = serde_json::to_value(options) {
        if let Some(m) = v.as_object_mut() {
            m.entry("kind").or_insert_with(|| "DeleteOptions".into());
            m.entry("apiVersion").or_insert_with(|| "v1".into());
        }
        kubernetes_rs_apiserver_core::audit::log_request_object(
            &v,
            (
                &scope.resource.group,
                &scope.resource.version,
                &scope.resource.resource,
            ),
            scope.subresource,
        );
    }
}

/// Whether the request asks for the unsafe delete of a corrupt object. The
/// option is only kept with the gate on.
fn unsafe_delete_requested(options: &DeleteOptions) -> bool {
    options.ignore_store_read_error_with_cluster_breaking_potential == Some(true)
}

/// `authorizeUnsafeDelete` (delete.go:352-425): on top of `delete`, the user
/// needs `unsafe-delete-ignore-read-errors` on the object.
async fn authorize_unsafe_delete<T: Object>(
    state: &ApiServerState,
    scope: &RequestScope<T>,
    user: &UserInfo,
    namespace: Option<&str>,
    name: &str,
) -> Result<()> {
    let resource = &scope.resource;
    let forbidden = |err: &str| new_forbidden(&resource.group, &resource.resource, name, err);
    if scope.subresource.is_some() {
        return Err(forbidden(
            "ignoreStoreReadErrorWithClusterBreakingPotential delete option is not allowed \
             on a subresource or non-resource request",
        ));
    }
    let mut attrs = RequestAttributes::new(user.clone(), UNSAFE_DELETE_VERB, &resource.resource)
        .with_api_group(resource.group.clone())
        .with_api_version(resource.version.clone())
        .with_name(name);
    if let Some(ns) = namespace {
        attrs = attrs.with_namespace(ns);
    }
    match state.authorizer.authorize(&attrs).await {
        Ok(Decision::Allow) => Ok(()),
        Ok(Decision::Deny(reason)) => Err(forbidden(&format!(
            "not permitted to do \"{UNSAFE_DELETE_VERB}\", reason: {reason}"
        ))),
        Err(e) => Err(forbidden(&format!(
            "error while checking permission for \"{UNSAFE_DELETE_VERB}\", {e}"
        ))),
    }
}

/// DELETE of a named object.
#[allow(clippy::too_many_arguments)]
pub async fn delete_resource<T: Object>(
    state: &ApiServerState,
    scope: &RequestScope<T>,
    user: &UserInfo,
    namespace: Option<&str>,
    name: &str,
    params: &HashMap<String, String>,
    body: &[u8],
) -> Result<Response> {
    // delete.go:88, :265 `limitedReadBody`.
    super::rest::check_body_limit(body, super::rest::MAX_REQUEST_BODY_BYTES)?;
    let options = decode_delete_options(params, body)?;
    log_delete_options(scope, &options, body);
    let ctx =
        RequestContext::new(namespace).with_group_version(&scope.kind.group, &scope.kind.version);
    let admission = Admission {
        state,
        kind: &scope.kind,
        resource: &scope.resource,
        subresource: scope.subresource,
        namespace: admission_namespace(&scope.resource, namespace, name),
        name,
        user,
        dry_run: is_dry_run(options.dry_run.as_deref()),
        forbid_create: false,
        options: OperationOptions::delete(&options),
    };
    let validation = DeleteValidation {
        admission: &admission,
    };
    let orphan_dependents = options.orphan_dependents;
    let (result, deleted) = if unsafe_delete_requested(&options) {
        // delete.go:140-163. The audit event shows the attempt, allowed or
        // not.
        kubernetes_rs_apiserver_core::audit::add_audit_annotation(
            "apiserver.k8s.io/unsafe-delete-ignore-read-error",
            "",
        );
        if !scope.store.has_corrupt_object_deleter() {
            return Err(new_internal_error(
                "no unsafe deleter provided, can not honor \
                 ignoreStoreReadErrorWithClusterBreakingPotential",
            ));
        }
        authorize_unsafe_delete(state, scope, user, namespace, name).await?;
        scope
            .store
            .delete_corrupt_object(&ctx, name, Some(&validation), options)
            .await?
    } else {
        scope
            .store
            .delete(&ctx, name, Some(&validation), options)
            .await?
    };

    // delete.go:170-179: 202 only for a cascading delete that did not
    // complete.
    let status = if !deleted && orphan_dependents == Some(false) {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok(match result {
        Deleted::Object(obj) => respond_object(scope, status, &obj, &ctx),
        Deleted::Status(mut details) => {
            // delete.go:183-193: a deleter with no object to return gets the
            // request's name and kind.
            if details.name.is_none() && details.kind.is_none() {
                details.name = Some(name.to_string());
                details.kind = Some(scope.kind.kind.clone());
            }
            let mut body = Status::success();
            body.details = Some(details);
            respond(status, &body, &ctx)
        }
    })
}

/// A `resourceVersion` not yet reached, on a list the watch cache does not
/// serve: `ErrFutureRev` / `validateMinimumResourceVersion`
/// (storage/etcd3/store.go `GetList`) fail at once. That is every list of
/// events, which have no watch cache (`DefaultWatchCacheSizes`,
/// pkg/kubeapiserver/default_storage_factory_builder.go), and an exact or
/// legacy read of a single key, which `ShouldDelegateExactRV`
/// (storage/cacher/cacher.go) delegates because it is not recursive.
async fn reject_future_etcd_read<S: Storage + ?Sized>(
    storage: &S,
    resource: &GroupVersionResource,
    params: &HashMap<String, String>,
) -> Result<()> {
    let Some(want) = params
        .get("resourceVersion")
        .and_then(|rv| rv.parse::<u64>().ok())
        .filter(|rv| *rv > 0)
    else {
        return Ok(());
    };
    let uncached =
        resource.resource == "events" && matches!(resource.group.as_str(), "" | "events.k8s.io");
    let exact = matches!(
        params.get("resourceVersionMatch").map(String::as_str),
        None | Some("" | "Exact")
    );
    if !(uncached || (exact && matches_single(params))) {
        return Ok(());
    }
    let current = storage.current_revision().await?.max(0) as u64;
    if want > current {
        return Err(too_large_resource_version(want, current, 0));
    }
    Ok(())
}

/// DELETE of a collection: every object the selectors match.
pub async fn delete_collection<T: Object>(
    state: &ApiServerState,
    scope: &RequestScope<T>,
    user: &UserInfo,
    namespace: Option<&str>,
    params: &HashMap<String, String>,
    body: &[u8],
) -> Result<Response> {
    // delete.go:242-247: `ValidateListOptions` precedes decoding the body;
    // a failure is `NewInvalid(meta.k8s.io ListOptions, "", errs)`.
    let list_errs = validate_list_options(params);
    if !list_errs.is_empty() {
        return Err(Error::new_invalid(
            "meta.k8s.io",
            "ListOptions",
            "",
            list_errs,
        ));
    }

    // delete.go:88, :265 `limitedReadBody`.
    super::rest::check_body_limit(body, super::rest::MAX_REQUEST_BODY_BYTES)?;
    let options = decode_delete_options(params, body)?;
    log_delete_options(scope, &options, body);
    // delete.go:312-320.
    if unsafe_delete_requested(&options) {
        let errs = vec![FieldError::invalid(
            &Path::new("ignoreStoreReadErrorWithClusterBreakingPotential"),
            true,
            "is not allowed with DELETECOLLECTION, try again after removing the option",
        )];
        return Err(Error::new_invalid("meta.k8s.io", "DeleteOptions", "", errs));
    }
    let ctx =
        RequestContext::new(namespace).with_group_version(&scope.kind.group, &scope.kind.version);

    let admission = Admission {
        state,
        kind: &scope.kind,
        resource: &scope.resource,
        subresource: scope.subresource,
        namespace,
        name: "",
        user,
        dry_run: is_dry_run(options.dry_run.as_deref()),
        forbid_create: false,
        options: OperationOptions::delete(&options),
    };
    let validation = DeleteValidation {
        admission: &admission,
    };
    // The list `Store.DeleteCollection` runs checks and waits for the
    // requested `resourceVersion`, as every LIST does. The watch cache waits
    // for an exact read too (`waitAndListExactRV`,
    // storage/cacher/watch_cache.go); a list etcd answers does not.
    reject_future_etcd_read(&*state.storage, &scope.resource, params).await?;
    prepare_list(&*state.storage, params).await?;
    let deleted = scope
        .store
        .delete_collection(&ctx, Some(&validation), &options, params)
        .await?;

    let mut list = List::new(
        format!("{}List", scope.kind.kind),
        scope.api_version(),
        deleted.items,
    );
    // The response is the listed page (`listObj`, store.go:1366), so its
    // ListMeta carries `continue` and `remainingItemCount`.
    list.metadata.continue_token = deleted.continue_token;
    list.metadata.remaining_item_count = deleted.remaining_item_count;
    Ok(respond(StatusCode::OK, &list, &ctx))
}
