use crate::review_admission::ReviewCreate;
use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::{
    authz::{Decision, RequestAttributes},
    resources::{
        LocalSubjectAccessReview, SelfSubjectAccessReview, SelfSubjectRulesReview,
        SubjectAccessReview, SubjectRulesReviewStatus,
    },
    Result,
};
use kubernetes_rs_middleware::AuthContext;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::info;

/// Create a SubjectAccessReview (authorization.k8s.io/v1)
/// SubjectAccessReview checks whether or not a user or group can perform an action.
pub async fn create_subject_access_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(StatusCode, Json<SubjectAccessReview>)> {
    info!("Creating subject access review");

    // Check authorization - creating a SubjectAccessReview requires impersonation privileges
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "subjectaccessreviews")
        .with_api_group("authorization.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    let (review, sar): (_, SubjectAccessReview) = ReviewCreate::decode(
        "authorization.k8s.io",
        "SubjectAccessReview",
        "subjectaccessreviews",
        &params,
        &body,
    )?;
    let mut sar = review.admit(&state, None, &auth_ctx.user, sar).await?;

    // `subjectaccessreview.REST.Create` (rest.go:63-100): validate,
    // `createValidation`, build the attributes, authorize, map
    // decision/reason/error to the status.
    crate::authorization_review::check_subject_access_review(&sar)?;
    review.validate(&state, None, &auth_ctx.user, &sar).await?;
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
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(StatusCode, Json<SelfSubjectAccessReview>)> {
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

    let (review, ssar): (_, SelfSubjectAccessReview) = ReviewCreate::decode(
        "authorization.k8s.io",
        "SelfSubjectAccessReview",
        "selfsubjectaccessreviews",
        &params,
        &body,
    )?;
    let mut ssar = review.admit(&state, None, &auth_ctx.user, ssar).await?;

    // `selfsubjectaccessreview.REST.Create` (rest.go:62-105): the user to
    // check is the authenticated caller (#1938: no subject in the spec).
    crate::authorization_review::check_self_subject_access_review(&ssar)?;
    review.validate(&state, None, &auth_ctx.user, &ssar).await?;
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
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(StatusCode, Json<LocalSubjectAccessReview>)> {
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

    // `ValidateLocalSubjectAccessReview` (`validation.go:88-106`) adds two rules
    // to the shared spec ones: `spec.resourceAttributes.namespace` must match
    // the namespace the review was posted to, and `nonResourceAttributes` is
    // disallowed outright. The namespace rule is what keeps a local review
    // scoped: without it this handler answered a question about a *different*
    // namespace than the path, silently rewriting it to the path namespace and
    // reporting `allowed` for a check the client never asked for (#1938).
    let (review, lsar): (_, LocalSubjectAccessReview) = ReviewCreate::decode(
        "authorization.k8s.io",
        "LocalSubjectAccessReview",
        "localsubjectaccessreviews",
        &params,
        &body,
    )?;
    let mut lsar = review
        .admit(&state, Some(&namespace), &auth_ctx.user, lsar)
        .await?;

    // `localsubjectaccessreview.REST.Create` (rest.go:63-105): validation
    // (`ValidateLocalSubjectAccessReview`, validation.go:88-106), the
    // request-namespace checks, `createValidation`, then the authorizer.
    crate::authorization_review::check_local_subject_access_review(&namespace, &lsar)?;
    review
        .validate(&state, Some(&namespace), &auth_ctx.user, &lsar)
        .await?;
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
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(StatusCode, Json<SelfSubjectRulesReview>)> {
    let (review, ssrr): (_, SelfSubjectRulesReview) = ReviewCreate::decode(
        "authorization.k8s.io",
        "SelfSubjectRulesReview",
        "selfsubjectrulesreviews",
        &params,
        &body,
    )?;
    info!(
        "Creating self subject rules review for user: {} in namespace: {}",
        auth_ctx.user.username, ssrr.spec.namespace
    );
    let mut ssrr = review.admit(&state, None, &auth_ctx.user, ssrr).await?;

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

    review.validate(&state, None, &auth_ctx.user, &ssrr).await?;

    // Get all rules that apply to the current user in the specified namespace
    // `RulesFor` returns rules, `incomplete` and an error together; the error is
    // reported in the status, never as a failed request
    // (selfsubjectrulesreview/rest.go:84-98: `EvaluationError = err.Error()`).
    let rules = state
        .authorizer
        .get_user_rules_outcome(&auth_ctx.user, &ssrr.spec.namespace)
        .await?;

    // `REST.Create` answers with a new object holding only the status.
    ssrr.metadata = Default::default();
    ssrr.spec = Default::default();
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
