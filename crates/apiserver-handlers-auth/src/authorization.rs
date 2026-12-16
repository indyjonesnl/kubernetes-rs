use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::dump::DumpingJson;
use kubernetes_rs_common::{
    authz::{Decision, RequestAttributes},
    resources::{
        LocalSubjectAccessReview, SelfSubjectAccessReview, SelfSubjectRulesReview,
        SubjectAccessReview, SubjectRulesReviewStatus,
    },
    Result,
};
use kubernetes_rs_middleware::AuthContext;
use std::sync::Arc;
use tracing::info;

/// Create a SubjectAccessReview (authorization.k8s.io/v1)
/// SubjectAccessReview checks whether or not a user or group can perform an action.
pub async fn create_subject_access_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    DumpingJson(mut sar): DumpingJson<SubjectAccessReview>,
) -> Result<(StatusCode, Json<SubjectAccessReview>)> {
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &sar,
        ("authorization.k8s.io", "v1", "subjectaccessreviews"),
        None,
    );
    info!("Creating subject access review");

    // Check authorization - creating a SubjectAccessReview requires impersonation privileges
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "subjectaccessreviews")
        .with_api_group("authorization.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // `create.go:165-178`: wipe the system-managed metadata and make the
    // object's namespace match the request's (cleared: this review is
    // cluster-scoped) before the registry sees it.
    kubernetes_rs_apiserver_registry::rest::wipe_object_meta_system_fields(&mut sar.metadata);
    kubernetes_rs_apiserver_registry::rest::ensure_object_namespace_matches_request_namespace(
        None,
        &mut sar.metadata,
    )?;

    // `subjectaccessreview.REST.Create` (rest.go:63-100): validate, build the
    // attributes, authorize, map decision/reason/error to the status.
    sar.status = Some(
        crate::authorization_review::subject_access_review_status(
            state.unfiltered_authorizer.as_ref(),
            &sar,
        )
        .await?,
    );

    Ok((
        StatusCode::CREATED,
        kubernetes_rs_apiserver_core::audit::json_response(sar),
    ))
}

/// Create a SelfSubjectAccessReview (authorization.k8s.io/v1)
/// SelfSubjectAccessReview checks whether the current user can perform an action.
pub async fn create_self_subject_access_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    headers: axum::http::HeaderMap,
    DumpingJson(mut ssar): DumpingJson<SelfSubjectAccessReview>,
) -> Result<(StatusCode, Json<SelfSubjectAccessReview>)> {
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &ssar,
        ("authorization.k8s.io", "v1", "selfsubjectaccessreviews"),
        None,
    );
    info!(
        "Creating self subject access review for user: {}",
        auth_ctx.user.username
    );

    // SelfSubjectAccessReview does not support Table/PartialObjectMetadata format.
    // Return 406 Not Acceptable when client requests it.
    if let Some(accept) = headers
        .get(axum::http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
    {
        if accept.contains("as=Table") || accept.contains("as=PartialObjectMetadata") {
            return Err(kubernetes_rs_common::Error::NotAcceptable(
                "the resource does not support the requested content type".to_string(),
            ));
        }
    }

    // Creating a SelfSubjectAccessReview is always allowed
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "selfsubjectaccessreviews")
        .with_api_group("authorization.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // `create.go:165-178`: see `create_subject_access_review`.
    kubernetes_rs_apiserver_registry::rest::wipe_object_meta_system_fields(&mut ssar.metadata);
    kubernetes_rs_apiserver_registry::rest::ensure_object_namespace_matches_request_namespace(
        None,
        &mut ssar.metadata,
    )?;

    // `selfsubjectaccessreview.REST.Create` (rest.go:62-105): the user to
    // check is the authenticated caller (#1938: no subject in the spec).
    ssar.status = Some(
        crate::authorization_review::self_subject_access_review_status(
            state.unfiltered_authorizer.as_ref(),
            &auth_ctx.user,
            &ssar,
        )
        .await?,
    );

    Ok((
        StatusCode::CREATED,
        kubernetes_rs_apiserver_core::audit::json_response(ssar),
    ))
}

/// Create a LocalSubjectAccessReview (authorization.k8s.io/v1)
/// LocalSubjectAccessReview checks whether or not a user or group can perform an action in a given namespace.
pub async fn create_local_subject_access_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    DumpingJson(mut lsar): DumpingJson<LocalSubjectAccessReview>,
) -> Result<(StatusCode, Json<LocalSubjectAccessReview>)> {
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &lsar,
        ("authorization.k8s.io", "v1", "localsubjectaccessreviews"),
        None,
    );
    info!(
        "Creating local subject access review in namespace: {}",
        namespace
    );

    // Check authorization
    let attrs =
        RequestAttributes::new(auth_ctx.user.clone(), "create", "localsubjectaccessreviews")
            .with_api_group("authorization.k8s.io")
            .with_namespace(&namespace);

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // Build the authorization request from the spec
    // LocalSubjectAccessReview is namespace-scoped
    // `ValidateLocalSubjectAccessReview` (`validation.go:88-106`) adds two rules
    // to the shared spec ones: `spec.resourceAttributes.namespace` must match
    // the namespace the review was posted to, and `nonResourceAttributes` is
    // disallowed outright. The namespace rule is what keeps a local review
    // scoped: without it this handler answered a question about a *different*
    // namespace than the path, silently rewriting it to the path namespace and
    // reporting `allowed` for a check the client never asked for (#1938).
    // Upstream's create handler runs
    // `EnsureObjectNamespaceMatchesRequestNamespace`
    // (`staging/src/k8s.io/apiserver/pkg/registry/rest/meta.go:47-68`, called
    // from `endpoints/handlers/create.go:175`) before the registry sees the
    // object: an absent `metadata.namespace` is defaulted from the path, and
    // one that contradicts the path is a 400. The validator's `must be empty
    // except for namespace` rule reads the result, so this has to run first.
    kubernetes_rs_apiserver_registry::rest::wipe_object_meta_system_fields(&mut lsar.metadata);
    kubernetes_rs_apiserver_registry::rest::ensure_object_namespace_matches_request_namespace(
        Some(&namespace),
        &mut lsar.metadata,
    )?;

    // `localsubjectaccessreview.REST.Create` (rest.go:63-105): validation
    // (`ValidateLocalSubjectAccessReview`, validation.go:88-106), the
    // request-namespace checks, then the authorizer.
    lsar.status = Some(
        crate::authorization_review::local_subject_access_review_status(
            state.unfiltered_authorizer.as_ref(),
            &namespace,
            &lsar,
        )
        .await?,
    );

    Ok((
        StatusCode::CREATED,
        kubernetes_rs_apiserver_core::audit::json_response(lsar),
    ))
}

/// Create a SelfSubjectRulesReview (authorization.k8s.io/v1)
/// SelfSubjectRulesReview enumerates the set of actions the current user can perform within a namespace.
pub async fn create_self_subject_rules_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    DumpingJson(mut ssrr): DumpingJson<SelfSubjectRulesReview>,
) -> Result<(StatusCode, Json<SelfSubjectRulesReview>)> {
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &ssrr,
        ("authorization.k8s.io", "v1", "selfsubjectrulesreviews"),
        None,
    );
    info!(
        "Creating self subject rules review for user: {} in namespace: {}",
        auth_ctx.user.username, ssrr.spec.namespace
    );

    // Upstream's registry rejects an empty namespace before it authorizes
    // anything, with a 400 and this exact sentence
    // (`pkg/registry/authorization/selfsubjectrulesreview/rest.go:70-73`) —
    // not a 422, because there is no validator on this path. Without the check
    // an absent `spec.namespace` would enumerate cluster-scoped rules under a
    // namespace named "".
    if ssrr.spec.namespace.is_empty() {
        return Err(kubernetes_rs_common::Error::BadRequest(
            "no namespace on request".to_string(),
        ));
    }

    // Creating a SelfSubjectRulesReview is always allowed
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "selfsubjectrulesreviews")
        .with_api_group("authorization.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // Get all rules that apply to the current user in the specified namespace
    // `RulesFor` returns rules, `incomplete` and an error together; the error is
    // reported in the status, never as a failed request
    // (selfsubjectrulesreview/rest.go:84-98: `EvaluationError = err.Error()`).
    let rules = state
        .authorizer
        .get_user_rules_outcome(&auth_ctx.user, &ssrr.spec.namespace)
        .await?;

    ssrr.status = Some(SubjectRulesReviewStatus {
        resource_rules: rules.resource_rules,
        non_resource_rules: rules.non_resource_rules,
        incomplete: rules.incomplete,
        evaluation_error: rules.error,
    });

    Ok((
        StatusCode::CREATED,
        kubernetes_rs_apiserver_core::audit::json_response(ssrr),
    ))
}
