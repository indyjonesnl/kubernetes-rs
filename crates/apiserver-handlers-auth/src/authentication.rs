use crate::review_admission::ReviewCreate;
use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    Extension, Json,
};
use kubernetes_rs_apiserver_defaults::validation::validate_strict_fields_of;
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{
    admission::{Admission, OperationOptions},
    create::checked_create_options,
    rest::{check_group_version_kind, decode_versioned},
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::fieldmanager::{
    manager_or_user_agent, schemas, FieldManager,
};
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::dump::go_decodable_text;
use kubernetes_rs_common::{
    authz::{Decision, RequestAttributes},
    resources::{
        SelfSubjectReview, SelfSubjectReviewStatus, TokenRequest, TokenRequestStatus, TokenReview,
        TokenReviewStatus, UserInfo,
    },
    Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::Storage;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{info, warn};

/// Create a TokenReview (authentication.k8s.io/v1)
/// TokenReview attempts to authenticate a token to a known user.
pub async fn create_token_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(
    axum::http::StatusCode,
    axum::http::HeaderMap,
    Json<TokenReview>,
)> {
    info!("Creating token review");

    // Check authorization - creating a TokenReview requires impersonation privileges
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "tokenreviews")
        .with_api_group("authentication.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    let (review, token_review): (_, TokenReview) = ReviewCreate::decode(
        "authentication.k8s.io",
        "TokenReview",
        "tokenreviews",
        &params,
        &body,
    )?;
    let mut token_review = review
        .admit(&state, None, &auth_ctx.user, token_review)
        .await?;

    // A TokenReview with no token is a 400 from the registry, not a 422 from a
    // validator: `TokenREST.Create` checks it before touching the
    // authenticator (`pkg/registry/authentication/tokenreview/storage.go:79-81`).
    if token_review.spec.token.is_empty() {
        return Err(kubernetes_rs_common::Error::BadRequest(
            "token is required for TokenReview in authentication".to_string(),
        ));
    }

    review
        .validate(&state, None, &auth_ctx.user, &token_review)
        .await?;

    // `TokenREST.Create` past `createValidation` (storage.go:83-124).
    let (status, observations) = token_review_status(
        &state.token_manager,
        &state.storage,
        Some(state.token_cache.as_ref()),
        &token_review.spec.token,
        token_review.spec.audiences.as_deref().unwrap_or_default(),
    )
    .await?;

    token_review.status = Some(status);
    // The authenticator's audit annotations and warnings land on this
    // request's audit event and response, like upstream's request context.
    kubernetes_rs_apiserver_core::audit::add_audit_annotations(&observations.audit_annotations);
    let mut headers = axum::http::HeaderMap::new();
    observations.append_warning_headers(&mut headers);
    Ok((
        axum::http::StatusCode::CREATED,
        headers,
        kubernetes_rs_apiserver_core::audit::json_response(token_review),
    ))
}

/// Create a TokenRequest (authentication.k8s.io/v1)
/// TokenRequest requests a token for a given service account.
pub async fn create_token_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, service_account_name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(axum::http::StatusCode, Json<TokenRequest>)> {
    // `createHandler` (endpoints/handlers/create.go): the options, then the
    // decode, with `fieldValidation`'s strictness and `AcceptsGroupVersion`
    // (only `authentication.k8s.io/v1`; `TokenREST` accepts no other).
    let options = checked_create_options(&params)?;
    // A protobuf body is already JSON here (`normalize_content_type_middleware`,
    // `NegotiateInputSerializer`).
    const API_VERSION: &str = "authentication.k8s.io/v1";
    let text = go_decodable_text(&body);
    // A body that is not JSON is left to the decode.
    if let Ok(value) = serde_json::from_str(&text) {
        check_group_version_kind(&value, "authentication.k8s.io", "v1", "TokenRequest", &body)?;
    }
    let (mut token_request, merged) =
        decode_versioned::<TokenRequest>(API_VERSION, "TokenRequest", &text, |_| Ok(()))
            .inspect_err(|e| {
                warn!(
                    "Failed to decode TokenRequest body ({} bytes): {}",
                    body.len(),
                    e
                );
            })?;
    let merged = merged.as_deref().map_or(&body[..], str::as_bytes);
    for warning in validate_strict_fields_of(&params, &body, merged, &token_request)? {
        kubernetes_rs_middleware::warning::add_warning_to_current_request("", &warning);
    }
    // `gvkWithDefaults`: an omitted TypeMeta is the scope's.
    token_request.api_version = API_VERSION.to_string();
    token_request.kind = "TokenRequest".to_string();
    // SetDefaults_TokenRequestSpec (authentication/v1/defaults.go:28): scheme
    // defaulting runs inside the decoder (create.go:~150), i.e. before
    // `audit.LogRequestObject` (create.go:161), so the audited and echoed
    // spec both carry `expirationSeconds: 3600`.
    kubernetes_rs_common::defaults::default_token_request_spec(&mut token_request.spec);
    // create.go:161: `audit.LogRequestObject`, once the body is decoded; the
    // TokenRequest is the `serviceaccounts/token` subresource's object.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &token_request,
        ("", "v1", "serviceaccounts"),
        Some("token"),
    );
    info!(
        "Creating token request for service account {}/{}",
        namespace, service_account_name
    );

    // Check authorization - requires permission to create token requests for the service account
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "serviceaccounts")
        .with_api_group("")
        .with_subresource("token")
        .with_namespace(&namespace)
        .with_name(&service_account_name);

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // The create handler rejects a body namespace that is not the request's,
    // and fills an unset one, before `TokenREST.Create` (create.go:~180,
    // `EnsureObjectNamespaceMatchesRequestNamespace`, rest/meta.go:47-67).
    kubernetes_rs_apiserver_registry::rest::ensure_object_namespace_matches_request_namespace(
        Some(&namespace),
        &mut token_request.metadata,
    )?;

    // `createHandler` (endpoints/handlers/create.go) runs mutating admission
    // ahead of `TokenREST.Create`, and hands it validating admission as
    // `createValidation`.
    let kind = GroupVersionKind {
        group: "authentication.k8s.io".to_string(),
        version: "v1".to_string(),
        kind: "TokenRequest".to_string(),
    };
    let resource = GroupVersionResource {
        group: String::new(),
        version: "v1".to_string(),
        resource: "serviceaccounts".to_string(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource: Some("token"),
        namespace: Some(&namespace),
        name: &service_account_name,
        user: &auth_ctx.user,
        dry_run: kubernetes_rs_apiserver_endpoints::endpoints::handlers::rest::is_dry_run(
            options.dry_run.as_deref(),
        ),
        forbid_create: false,
        options: OperationOptions::write(
            options.dry_run.clone(),
            options.field_manager.clone(),
            options.field_validation.clone(),
        ),
    };
    // create.go: the request's fields are recorded as the caller's before
    // mutating admission, against an empty live object.
    let token_request = FieldManager::new(API_VERSION, Some("token"), Default::default())
        .with_schema(schemas::builtin(API_VERSION, "TokenRequest"))
        .update_no_errors(
            None,
            token_request,
            &manager_or_user_agent(options.field_manager.as_deref()),
        );
    let mut token_request = admission
        .admit(Operation::Create, token_request, None)
        .await?;
    // A webhook's patched object is defaulted again (mutating/dispatcher.go:390).
    kubernetes_rs_common::defaults::default_token_request_spec(&mut token_request.spec);

    // "require name/namespace in the body to match URL if specified"
    // (token.go `TokenREST.Create`). Checked again here: a mutating webhook
    // may have patched either since the handler's check.
    let body_name = &token_request.metadata.name;
    if !body_name.is_empty() && *body_name != service_account_name {
        return Err(kubernetes_rs_common::Error::new_invalid(
            "authentication.k8s.io",
            "TokenRequest",
            &service_account_name,
            vec![kubernetes_rs_validation_base::field::Error::invalid(
                &kubernetes_rs_validation_base::field::Path::new("metadata").child("name"),
                body_name.as_str(),
                "must match the service account name if specified",
            )],
        ));
    }
    let body_namespace = token_request
        .metadata
        .namespace
        .as_deref()
        .unwrap_or_default();
    if !body_namespace.is_empty() && body_namespace != namespace {
        return Err(kubernetes_rs_common::Error::new_invalid(
            "authentication.k8s.io",
            "TokenRequest",
            &service_account_name,
            vec![kubernetes_rs_validation_base::field::Error::invalid(
                &kubernetes_rs_validation_base::field::Path::new("metadata").child("namespace"),
                body_namespace,
                "must match the service account namespace if specified",
            )],
        ));
    }

    // Verify the service account exists
    let sa_key = kubernetes_rs_storage::build_key(
        "serviceaccounts",
        Some(&namespace),
        &service_account_name,
    );
    let sa: kubernetes_rs_common::resources::ServiceAccount = state.storage.get(&sa_key).await?;

    // A request UID that is not the ServiceAccount's
    // (`pkg/registry/core/serviceaccount/storage/token.go:108-114`): a Conflict
    // while `TokenRequestServiceAccountUIDValidation` is on (Beta, default on),
    // otherwise only the audit annotation, plus the response warning at
    // `:127-131`. An unset UID is not a mismatch, and is defaulted below.
    let request_uid = token_request.metadata.uid.clone();
    if !request_uid.is_empty() && request_uid != sa.metadata.uid {
        let mismatch = format!(
            "the UID in the token request ({request_uid}) does not match the UID of the service account ({})",
            sa.metadata.uid
        );
        if kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::TokenRequestServiceAccountUIDValidation,
        ) {
            // `NewConflict(GroupResource{Group: gvk.Group, Resource: gvk.Kind}, name, err)`.
            return Err(kubernetes_rs_common::api_errors::new_conflict(
                "authentication.k8s.io",
                "TokenRequest",
                &service_account_name,
                &mismatch,
            ));
        }
        kubernetes_rs_apiserver_core::audit::add_audit_annotation(
            "authentication.k8s.io/token-request-uid-mismatch",
            &mismatch,
        );
        kubernetes_rs_middleware::warning::add_warning_to_current_request(
            "",
            &format!(
                "{mismatch} but TokenRequestServiceAccountUIDValidation is not enabled. In the future, this will return a conflict error"
            ),
        );
    }
    // `if len(req.UID) == 0 { req.UID = svcacct.UID }` (token.go:127-128).
    if request_uid.is_empty() {
        token_request.metadata.uid = sa.metadata.uid.clone();
    }

    // "Populate metadata fields if not set".
    token_request.metadata.name = service_account_name.clone();
    token_request.metadata.namespace = Some(namespace.clone());

    // The rest of what `TokenREST.Create` writes into the request ahead of
    // validation (token.go:116-141): the audiences default to the API
    // server's, the creation timestamp is set (and read back below for the
    // token's expiry) and a client-sent status is cleared. The response is a
    // copy of this same object.
    if token_request.spec.audiences.is_empty() {
        token_request.spec.audiences = state.token_manager.api_audiences().to_vec();
    }
    let now = chrono::Utc::now();
    token_request.metadata.creation_timestamp = Some(now);
    token_request.status = None;

    // Calculate expiration time
    let expiration_seconds = token_request.spec.expiration_seconds.unwrap_or(3600);

    // "call static validation, then validating admission" (token.go:143-152).
    let errs = kubernetes_rs_validation::token_request::validate_token_request(expiration_seconds);
    if !errs.is_empty() {
        return Err(kubernetes_rs_common::Error::new_invalid(
            "authentication.k8s.io",
            "TokenRequest",
            "",
            errs,
        ));
    }
    let ctx = RequestContext::new(Some(&namespace))
        .with_user(&auth_ctx.user)
        .with_name(&service_account_name);
    admission
        .validate(&ctx, Operation::Create, Some(&token_request), None)
        .await?;

    // Generate a proper JWT service account token using direct seconds for precision
    let mut claims = kubernetes_rs_common::auth::ServiceAccountClaims {
        sub: format!(
            "system:serviceaccount:{}:{}",
            namespace, service_account_name
        ),
        namespace: namespace.clone(),
        uid: sa.metadata.uid.clone(),
        iat: now.timestamp(),
        // Set below, once the requested expiration is shortened.
        exp: 0,
        iss: "https://kubernetes.default.svc.cluster.local".to_string(),
        aud: vec!["kubernetes-rs".to_string()],
        kubernetes: Some(kubernetes_rs_common::auth::KubernetesClaims {
            namespace: namespace.clone(),
            svcacct: kubernetes_rs_common::auth::KubeRef {
                name: service_account_name.clone(),
                uid: sa.metadata.uid.clone(),
            },
            pod: None,
            node: None,
            secret: None,
            warnafter: None,
        }),
        pod_name: None,
        pod_uid: None,
        node_name: None,
        node_uid: None,
        // `token.Claims` (claims.go:79-81): sc.ID = newUUID().
        jti: uuid::Uuid::new_v4().to_string(),
    };

    // Set audience from the request, defaulted above.
    if !token_request.spec.audiences.is_empty() {
        claims.aud = token_request.spec.audiences.clone();
    }

    // Bound object reference. Port of `TokenREST.Create`
    // (pkg/registry/core/serviceaccount/storage/token.go:171-224) and
    // `token.Claims` (pkg/serviceaccount/claims.go:84-123): the referent must
    // exist and its UID must match, and the claims record it so that deleting
    // the object invalidates the token (see `validate_service_account_claims`).
    if let Some(ref bound_ref) = token_request.spec.bound_object_ref {
        let api_version = bound_ref.api_version.clone().unwrap_or_default();
        let kind = bound_ref.kind.clone().unwrap_or_default();
        let ref_name = bound_ref.name.clone().unwrap_or_default();
        let ref_uid = bound_ref.uid.clone().unwrap_or_default();
        // `schema.FromAPIVersionAndKind`: an unparsable apiVersion leaves the
        // group and version empty (`ParseGroupVersion`).
        let (group, version) = match api_version.split('/').collect::<Vec<_>>()[..] {
            [version] => (String::new(), version.to_string()),
            [group, version] => (group.to_string(), version.to_string()),
            _ => (String::new(), String::new()),
        };
        // `genericregistry.Store.Get`: `KeyFunc` refuses an empty name, and one
        // that is not a path segment (`NoNamespaceKeyFunc`, store.go).
        let require_name = || {
            if ref_name.is_empty() {
                return Err(kubernetes_rs_common::Error::BadRequest(
                    "Name parameter required.".to_string(),
                ));
            }
            let msgs = kubernetes_rs_validation::objectmeta::is_valid_path_segment_name(&ref_name);
            if !msgs.is_empty() {
                return Err(kubernetes_rs_common::Error::BadRequest(format!(
                    "Name parameter invalid: {ref_name:?}: {}",
                    msgs.join(";")
                )));
            }
            Ok(())
        };
        let uid: String;
        match (group.is_empty(), kind.as_str()) {
            (true, "Pod") => {
                require_name()?;
                let pod_key = kubernetes_rs_storage::build_key("pods", Some(&namespace), &ref_name);
                let pod: kubernetes_rs_common::resources::Pod = state.storage.get(&pod_key).await?;
                let pod_sa = pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.service_account_name.clone())
                    .unwrap_or_default();
                if pod_sa != service_account_name {
                    return Err(kubernetes_rs_common::Error::BadRequest(format!(
                        "cannot bind token for serviceaccount {:?} to pod running with different serviceaccount name.",
                        service_account_name
                    )));
                }
                uid = pod.metadata.uid.clone();
                claims.pod_name = Some(ref_name.clone());
                claims.pod_uid = Some(uid.clone());
                let mut node_ref = None;
                let node_name = pod.spec.as_ref().and_then(|s| s.node_name.clone());
                if let Some(node_name) = node_name.filter(|n| !n.is_empty()) {
                    // token.go `TokenREST.Create`: a first Get at resourceVersion
                    // "0", "fallback to a live lookup on any error". Our storage
                    // has no cached read, so both are live. A Node missing on
                    // the second still records its name; any other error
                    // fails the request.
                    let node_key =
                        kubernetes_rs_storage::build_key("nodes", None::<&str>, &node_name);
                    let get_node = || {
                        state
                            .storage
                            .get::<kubernetes_rs_common::resources::Node>(&node_key)
                    };
                    let node = match get_node().await {
                        Err(_) => get_node().await,
                        found => found,
                    };
                    let node_uid = match node {
                        Ok(node) => node.metadata.uid,
                        Err(e) if e.is_not_found() => String::new(),
                        Err(e) => return Err(kubernetes_rs_common::Error::Internal(e.to_string())),
                    };
                    claims.node_name = Some(node_name.clone());
                    if !node_uid.is_empty() {
                        claims.node_uid = Some(node_uid.clone());
                    }
                    node_ref = Some(kubernetes_rs_common::auth::KubeRef {
                        name: node_name,
                        uid: node_uid,
                    });
                }
                if let Some(k) = claims.kubernetes.as_mut() {
                    k.pod = Some(kubernetes_rs_common::auth::KubeRef {
                        name: ref_name.clone(),
                        uid: uid.clone(),
                    });
                    k.node = node_ref;
                }
            }
            (true, "Node") => {
                require_name()?;
                let node_key = kubernetes_rs_storage::build_key("nodes", None::<&str>, &ref_name);
                let node: kubernetes_rs_common::resources::Node =
                    state.storage.get(&node_key).await?;
                uid = node.metadata.uid.clone();
                claims.node_name = Some(ref_name.clone());
                claims.node_uid = Some(uid.clone());
                if let Some(k) = claims.kubernetes.as_mut() {
                    k.node = Some(kubernetes_rs_common::auth::KubeRef {
                        name: ref_name.clone(),
                        uid: uid.clone(),
                    });
                }
            }
            (true, "Secret") => {
                require_name()?;
                let key = kubernetes_rs_storage::build_key("secrets", Some(&namespace), &ref_name);
                let secret: kubernetes_rs_common::resources::Secret =
                    state.storage.get(&key).await?;
                uid = secret.metadata.uid.clone();
                if let Some(k) = claims.kubernetes.as_mut() {
                    k.secret = Some(kubernetes_rs_common::auth::KubeRef {
                        name: ref_name.clone(),
                        uid: uid.clone(),
                    });
                }
            }
            _ => {
                return Err(kubernetes_rs_common::Error::BadRequest(format!(
                    "cannot bind token to object of type {group}/{version}, Kind={kind}"
                )));
            }
        }
        if !ref_uid.is_empty() && uid != ref_uid {
            // `NewConflict(GroupResource{Group: gvk.Group, Resource: gvk.Kind}, ref.Name, err)`,
            // `gvk` being the referent's.
            return Err(kubernetes_rs_common::api_errors::new_conflict(
                &group,
                &kind,
                &ref_name,
                &format!("the UID in the bound object reference ({ref_uid}) does not match the UID in record. The object might have been deleted and then recreated"),
            ));
        }
    }

    // `--service-account-max-token-expiration`: shorten a longer request to the
    // maximum (token.go `TokenREST.Create`), after the bound object lookups.
    let requested_seconds = expiration_seconds;
    let expiration_seconds = state
        .token_manager
        .clamp_expiration_seconds(requested_seconds);
    if expiration_seconds != requested_seconds {
        kubernetes_rs_middleware::warning::add_warning_to_current_request(
            "",
            &format!(
                "requested expiration of {requested_seconds} seconds shortened to {expiration_seconds} seconds"
            ),
        );
    }

    let expiration_timestamp = now
        .checked_add_signed(chrono::Duration::seconds(expiration_seconds))
        .ok_or_else(|| {
            kubernetes_rs_common::Error::Internal("Failed to calculate expiration time".to_string())
        })?;

    claims.exp = expiration_timestamp.timestamp();

    // Tweak expiration for safe transition of projected service account token
    // (token.go:228-237): warn (instead of fail) after the requested
    // expiration, fail after the extended one; only for pod-bound tokens.
    let (exp_seconds, warn_after) = state.token_manager.tweak_expiration(
        expiration_seconds,
        claims.pod_name.is_some(),
        &claims.aud,
    );
    // `token.Claims` (claims.go:125-127): warnafter = now + requested expiry.
    // Only the JWT `exp` is extended.
    if warn_after != 0 {
        claims.exp = now
            .checked_add_signed(chrono::Duration::seconds(exp_seconds))
            .ok_or_else(|| {
                kubernetes_rs_common::Error::Internal(
                    "Failed to calculate expiration time".to_string(),
                )
            })?
            .timestamp();
        if let Some(k) = claims.kubernetes.as_mut() {
            k.warnafter = Some(now.timestamp() + warn_after);
        }
    }

    // token.go:254-256: audit the identifier of the credential just issued.
    if !claims.jti.is_empty() {
        kubernetes_rs_apiserver_core::audit::add_audit_annotation(
            kubernetes_rs_common::auth::ISSUED_CREDENTIAL_ID_AUDIT_ANNOTATION_KEY,
            &kubernetes_rs_common::auth::credential_id_for_jti(&claims.jti),
        );
    }

    let token = state.token_manager.generate_token(claims).map_err(|e| {
        kubernetes_rs_common::Error::Internal(format!("failed to generate token: {e}"))
    })?;

    // Ensure apiVersion and kind are set
    token_request.api_version = "authentication.k8s.io/v1".to_string();
    token_request.kind = "TokenRequest".to_string();

    // The response is `req.DeepCopy()` (token.go): the spec with its audiences
    // defaulted to the API server's and its expiration shortened to the
    // maximum. `status.expirationTimestamp` is `nowTime` plus that
    // expiration, not the extended one: the kubelet schedules rotation from it
    // (`pkg/kubelet/token/token_manager.go` `requiresRefresh`).
    token_request.spec.expiration_seconds = Some(expiration_seconds);

    token_request.status = Some(TokenRequestStatus {
        token,
        // `TokenRequestStatus.expirationTimestamp` is a `metav1.Time` upstream,
        // so it goes on the wire as RFC3339 at second precision with a `Z`
        // suffix. kubernetes-rs carries it as a `String` with no normalising
        // serializer, so the format has to be chosen here — chrono's plain
        // `to_rfc3339()` would emit `…:00.123456789+00:00`.
        expiration_timestamp: expiration_timestamp
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    });

    // Upstream's generic create handler answers 201:
    // staging/src/k8s.io/apiserver/pkg/endpoints/handlers/create.go:227
    //   code := http.StatusCreated
    Ok((
        axum::http::StatusCode::CREATED,
        kubernetes_rs_apiserver_core::audit::json_response(token_request),
    ))
}

/// Create a SelfSubjectReview (authentication.k8s.io/v1)
/// SelfSubjectReview contains the user information that the kube-apiserver has about the user making this request.
pub async fn create_self_subject_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(axum::http::StatusCode, Json<SelfSubjectReview>)> {
    info!("Creating self subject review for user: {:?}", auth_ctx.user);

    // Check authorization - creating a SelfSubjectReview is always allowed
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "selfsubjectreviews")
        .with_api_group("authentication.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    let (review, self_subject_review): (_, SelfSubjectReview) = ReviewCreate::decode(
        "authentication.k8s.io",
        "SelfSubjectReview",
        "selfsubjectreviews",
        &params,
        &body,
    )?;
    let self_subject_review = review
        .admit(&state, None, &auth_ctx.user, self_subject_review)
        .await?;
    review
        .validate(&state, None, &auth_ctx.user, &self_subject_review)
        .await?;

    // `REST.Create` (selfsubjectreview/rest.go) answers with a new object, so
    // nothing of the request (or of a webhook's patch) is echoed.
    let mut self_subject_review = SelfSubjectReview {
        metadata: kubernetes_rs_common::types::ObjectMeta {
            creation_timestamp: Some(chrono::Utc::now()),
            ..Default::default()
        },
        ..self_subject_review
    };
    self_subject_review.status = Some(SelfSubjectReviewStatus {
        user_info: Some(UserInfo {
            username: Some(auth_ctx.user.username.clone()),
            uid: Some(auth_ctx.user.uid.clone()),
            groups: Some(auth_ctx.user.groups.clone()),
            extra: Some(auth_ctx.user.extra.clone()),
        }),
    });

    Ok((
        axum::http::StatusCode::CREATED,
        kubernetes_rs_apiserver_core::audit::json_response(self_subject_review),
    ))
}

/// storage.go:111-114: the authenticator's audiences must intersect the
/// requested ones, else `badAuthenticatorAuds`.
fn check_audiences(requested: &[String], matched: &[String]) -> Result<()> {
    if !requested.is_empty() && !requested.iter().any(|a| matched.contains(a)) {
        return Err(kubernetes_rs_common::Error::Internal(
            // `apierrors.NewInternalError(errors.New("error validating audiences"))`
            "Internal error occurred: error validating audiences".to_string(),
        ));
    }
    Ok(())
}

/// The status of an authenticated response (storage.go:116-124).
fn reviewed(
    (user, audiences): (kubernetes_rs_common::auth::UserInfo, Vec<String>),
    requested: &[String],
) -> Result<TokenReviewStatus> {
    check_audiences(requested, &audiences)?;
    Ok(TokenReviewStatus {
        authenticated: Some(true),
        user: Some(UserInfo {
            username: Some(user.username).filter(|s| !s.is_empty()),
            uid: Some(user.uid).filter(|s| !s.is_empty()),
            groups: Some(user.groups).filter(|g| !g.is_empty()),
            extra: Some(user.extra).filter(|e| !e.is_empty()),
        }),
        audiences: Some(audiences).filter(|a| !a.is_empty()),
        error: None,
    })
}

/// What `tokenreview.REST.Create` does once it has a token
/// (`pkg/registry/authentication/tokenreview/storage.go:83-124`): the
/// requested audiences (else the API audiences) go in the request context,
/// the authenticator -- the API server's whole one, so the bearer-token request
/// authenticator (`bearertoken.go:36-75`) over the union of every token
/// authenticator (`pkg/kubeapiserver/authenticator/config.go:134-200`) -- runs, and the
/// status is `Authenticated = ok`, `Error = err.Error()`, and, when the
/// authenticator produced a user, its name/uid/groups/extra and the audiences
/// the authenticator chose (`resp.Audiences`).
pub async fn token_review_status(
    tm: &Arc<kubernetes_rs_common::auth::TokenManager>,
    storage: &Arc<kubernetes_rs_storage::StorageBackend>,
    cache: Option<&kubernetes_rs_middleware::token_union::TokenUnionCache>,
    token: &str,
    spec_audiences: &[String],
) -> Result<(
    TokenReviewStatus,
    kubernetes_rs_middleware::AuthObservations,
)> {
    // The token travels as `Authorization: Bearer <token>`; the bearer-token
    // authenticator trims it, splits on the first spaces and takes the second
    // part (`bearertoken.go:43-56`). An empty one is not claimed and is not an
    // error either: `authenticated: false` with no `error`.
    let header = format!("Bearer {token}");
    let token = header.trim().split(' ').nth(1).unwrap_or("");
    if token.is_empty() {
        return Ok((
            TokenReviewStatus {
                authenticated: Some(false),
                user: None,
                audiences: None,
                error: None,
            },
            kubernetes_rs_middleware::AuthObservations::default(),
        ));
    }
    // `auds := Spec.Audiences; if len(auds) == 0 { auds = r.apiAudiences }`;
    // only a non-empty list is put in the context
    // (`authenticator.WithAudiences`). With none, the JWT authenticator
    // defaults to its implicit (API) audiences itself (`jwt.go:393-396`).
    let requested: Vec<String> = if spec_audiences.is_empty() {
        tm.api_audiences().to_vec()
    } else {
        spec_audiences.to_vec()
    };
    let record = kubernetes_rs_middleware::token_union::authenticate_token_union(
        tm, storage, cache, token, &requested,
    )
    .await;
    let status = match &record.result {
        Ok(found) => reviewed(found.clone(), &requested)?,
        // `Status.Error = err.Error()` (storage.go:88-93).
        Err(errors) => TokenReviewStatus {
            authenticated: Some(false),
            user: None,
            audiences: None,
            error: Some(kubernetes_rs_middleware::token_union_error(errors)),
        },
    };
    Ok((status, record.observations.clone()))
}
