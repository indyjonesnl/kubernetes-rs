use axum::{
    body::Bytes,
    extract::{Path, State},
    Extension, Json,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::dump::DumpingJson;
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
use std::sync::Arc;
use tracing::{info, warn};

/// Create a TokenReview (authentication.k8s.io/v1)
/// TokenReview attempts to authenticate a token to a known user.
pub async fn create_token_review(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    DumpingJson(mut token_review): DumpingJson<TokenReview>,
) -> Result<(
    axum::http::StatusCode,
    axum::http::HeaderMap,
    Json<TokenReview>,
)> {
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &token_review,
        ("authentication.k8s.io", "v1", "tokenreviews"),
        None,
    );
    info!("Creating token review");

    // Check authorization - creating a TokenReview requires impersonation privileges
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "tokenreviews")
        .with_api_group("authentication.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // A TokenReview with no token is a 400 from the registry, not a 422 from a
    // validator: `TokenREST.Create` checks it before touching the
    // authenticator (`pkg/registry/authentication/tokenreview/storage.go:79-81`).
    if token_review.spec.token.is_empty() {
        return Err(kubernetes_rs_common::Error::BadRequest(
            "token is required for TokenReview in authentication".to_string(),
        ));
    }

    // `TokenREST.Create` past the empty-token check (storage.go:83-124).
    let (status, observations) = token_review_status(
        &state.token_manager,
        &state.storage,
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
    body: Bytes,
) -> Result<(axum::http::StatusCode, Json<TokenRequest>)> {
    // Parse the body manually — the K8s client may send protobuf or JSON with extra
    // fields that Axum's Json<T> extractor rejects with a 422, which is not a proper
    // Kubernetes Status error.  Manual parsing gives us control over the error response.
    let mut token_request: TokenRequest = serde_json::from_slice(&body).map_err(|e| {
        warn!(
            "Failed to decode TokenRequest body ({} bytes): {}",
            body.len(),
            e
        );
        kubernetes_rs_common::Error::InvalidResource(format!("failed to decode: {}", e))
    })?;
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

    // "require name/namespace in the body to match URL if specified"
    // (token.go:90-99). The namespace half is covered above.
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
    token_request.metadata.name = service_account_name.clone();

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

    // Calculate expiration time
    let expiration_seconds = token_request.spec.expiration_seconds.unwrap_or(3600);

    // TokenRequest.spec.expirationSeconds bounds (upstream ValidateTokenRequest):
    // >= 10 minutes and <= 2^32 seconds.
    if expiration_seconds < 600 {
        return Err(kubernetes_rs_common::Error::new_invalid(
            "authentication.k8s.io",
            "TokenRequest",
            "",
            vec![kubernetes_rs_validation_base::field::Error::invalid(
                &kubernetes_rs_validation_base::field::Path::new("spec").child("expirationSeconds"),
                expiration_seconds,
                "may not specify a duration less than 10 minutes",
            )],
        ));
    }
    if expiration_seconds > (1_i64 << 32) {
        return Err(kubernetes_rs_common::Error::new_invalid(
            "authentication.k8s.io",
            "TokenRequest",
            "",
            vec![kubernetes_rs_validation_base::field::Error::invalid(
                &kubernetes_rs_validation_base::field::Path::new("spec").child("expirationSeconds"),
                expiration_seconds,
                "may not specify a duration larger than 2^32 seconds",
            )],
        ));
    }

    // NodeRestriction.Admit for `serviceaccounts/token` (admission.go:224-225);
    // upstream runs `createValidation` after ValidateTokenRequest (token.go:145).
    if kubernetes_rs_apiserver_admission::plugins::enabled("NodeRestriction") {
        kubernetes_rs_apiserver_core::node_restriction::admit_service_account_token(
            &*state.storage,
            &*state.authorizer,
            &auth_ctx,
            &namespace,
            &service_account_name,
            &token_request,
            kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::ServiceAccountNodeAudienceRestriction,
            ),
        )
        .await
        .map_err(|e| match e {
            // `admission.NewForbidden(a, err)` (attributes.go): `<resource> "<name>" is forbidden: <err>`.
            kubernetes_rs_common::Error::Forbidden(m) => kubernetes_rs_common::Error::Forbidden(
                format!("serviceaccounts \"{service_account_name}\" is forbidden: {m}"),
            ),
            other => other,
        })?;
    }

    // `--service-account-max-token-expiration`: shorten a longer request to the
    // maximum (token.go:222-226), after validation.
    let expiration_seconds = state
        .token_manager
        .clamp_expiration_seconds(expiration_seconds);

    let now = chrono::Utc::now();
    let expiration_timestamp = now
        .checked_add_signed(chrono::Duration::seconds(expiration_seconds))
        .ok_or_else(|| {
            kubernetes_rs_common::Error::Internal("Failed to calculate expiration time".to_string())
        })?;

    // Generate a proper JWT service account token using direct seconds for precision
    let mut claims = kubernetes_rs_common::auth::ServiceAccountClaims {
        sub: format!(
            "system:serviceaccount:{}:{}",
            namespace, service_account_name
        ),
        namespace: namespace.clone(),
        uid: sa.metadata.uid.clone(),
        iat: now.timestamp(),
        exp: expiration_timestamp.timestamp(),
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

    // Set audience from the request (TokenRequestSpec.audiences is Vec<String>, not Option)
    if !token_request.spec.audiences.is_empty() {
        claims.aud = token_request.spec.audiences.clone();
    } else if !state.token_manager.api_audiences().is_empty() {
        // Default unset spec audiences to the API server audiences
        // (pkg/registry/core/serviceaccount/storage/token.go:116-119).
        claims.aud = state.token_manager.api_audiences().to_vec();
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
        let core_group = !api_version.contains('/');
        let uid: String;
        match (core_group, kind.as_str()) {
            (true, "Pod") => {
                let pod_key = kubernetes_rs_storage::build_key("pods", Some(&namespace), &ref_name);
                let pod: kubernetes_rs_common::resources::Pod = state.storage.get(&pod_key).await?;
                let pod_sa = pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.service_account_name.clone())
                    .unwrap_or_else(|| "default".to_string());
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
                if let Some(node_name) = pod.spec.as_ref().and_then(|s| s.node_name.clone()) {
                    // A missing Node still records its name (token.go:196-202).
                    let node_key =
                        kubernetes_rs_storage::build_key("nodes", None::<&str>, &node_name);
                    let node_uid = state
                        .storage
                        .get::<kubernetes_rs_common::resources::Node>(&node_key)
                        .await
                        .map(|n| n.metadata.uid)
                        .unwrap_or_default();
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
                    "cannot bind token to object of type {}, Kind={}",
                    api_version, kind
                )));
            }
        }
        if !ref_uid.is_empty() && uid != ref_uid {
            return Err(kubernetes_rs_common::Error::Conflict(format!(
                "the UID in the bound object reference ({}) does not match the UID in record. The object might have been deleted and then recreated",
                ref_uid
            )));
        }
    }

    // Tweak expiration for safe transition of projected service account token
    // (token.go:228-237): warn (instead of fail) after the requested
    // expiration, fail after the extended one; only for pod-bound tokens.
    let (exp_seconds, warn_after) = state.token_manager.tweak_expiration(
        expiration_seconds,
        claims.pod_name.is_some(),
        &claims.aud,
    );
    // `token.Claims` (claims.go:125-127): warnafter = now + requested expiry.
    let expiration_timestamp = if warn_after != 0 {
        let ext = now
            .checked_add_signed(chrono::Duration::seconds(exp_seconds))
            .ok_or_else(|| {
                kubernetes_rs_common::Error::Internal(
                    "Failed to calculate expiration time".to_string(),
                )
            })?;
        claims.exp = ext.timestamp();
        if let Some(k) = claims.kubernetes.as_mut() {
            k.warnafter = Some(now.timestamp() + warn_after);
        }
        ext
    } else {
        expiration_timestamp
    };

    // token.go:254-256: audit the identifier of the credential just issued.
    if !claims.jti.is_empty() {
        kubernetes_rs_apiserver_core::audit::add_audit_annotation(
            kubernetes_rs_common::auth::ISSUED_CREDENTIAL_ID_AUDIT_ANNOTATION_KEY,
            &kubernetes_rs_common::auth::credential_id_for_jti(&claims.jti),
        );
    }

    let token = state.token_manager.generate_token(claims)?;

    // Ensure apiVersion and kind are set
    token_request.api_version = "authentication.k8s.io/v1".to_string();
    token_request.kind = "TokenRequest".to_string();
    token_request.metadata.ensure_creation_timestamp();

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
    DumpingJson(mut self_subject_review): DumpingJson<SelfSubjectReview>,
) -> Result<(axum::http::StatusCode, Json<SelfSubjectReview>)> {
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &self_subject_review,
        ("authentication.k8s.io", "v1", "selfsubjectreviews"),
        None,
    );
    info!("Creating self subject review for user: {:?}", auth_ctx.user);

    // Check authorization - creating a SelfSubjectReview is always allowed
    let attrs = RequestAttributes::new(auth_ctx.user.clone(), "create", "selfsubjectreviews")
        .with_api_group("authentication.k8s.io");

    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // Return the current user's information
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
    tm: &kubernetes_rs_common::auth::TokenManager,
    storage: &kubernetes_rs_storage::StorageBackend,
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
    let mut observations = kubernetes_rs_middleware::AuthObservations::default();
    let api_audiences = tm.api_audiences();
    // The token file is the first authenticator of the union (config.go:134).
    if let Some(found) =
        kubernetes_rs_middleware::authenticate_static_token(token, api_audiences, &requested)
    {
        return Ok((reviewed(found, &requested)?, observations));
    }
    // jwt.go:383-387 observes a legacy token before the audience check, so
    // one rejected for its audience is still annotated and counted.
    let authenticated = tm.authenticate_token_observed(
        token,
        Some(requested.as_slice()).filter(|r| !r.is_empty()),
        &mut |claims| observations.observe_legacy_token(&claims.sub),
    );
    let authn = match authenticated {
        Ok((claims, matched)) => {
            match kubernetes_rs_middleware::validate_service_account_token(
                storage,
                token,
                &claims,
                tm.service_account_lookup(),
                &mut observations,
            )
            .await
            {
                Ok(()) => Ok((claims, matched)),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e.to_string()),
    };
    let (claims, matched_audiences) = match authn {
        Ok(ok) => ok,
        Err(failure) => {
            // The rest of the union; the ServiceAccount authenticator's error
            // (empty when it did not claim the token) is aggregated with theirs.
            let mut errors = vec![tm.authenticator_error_text(token, &failure)];
            errors.retain(|e| !e.is_empty());
            let found = kubernetes_rs_middleware::authenticate_non_service_account_token(
                storage,
                token,
                api_audiences,
                &requested,
                &mut errors,
            )
            .await;
            let status = match found {
                Some(found) => reviewed(found, &requested)?,
                // `Status.Error = err.Error()` (storage.go:88-93).
                None => TokenReviewStatus {
                    authenticated: Some(false),
                    user: None,
                    audiences: None,
                    error: Some(kubernetes_rs_middleware::token_union_error(&errors)),
                },
            };
            return Ok((status, observations));
        }
    };

    check_audiences(&requested, &matched_audiences)?;

    let mut extra = std::collections::HashMap::new();
    // `ServiceAccountInfo.UserInfo` (util.go:147-151): only when the token
    // carries a `jti` (claims.go:279-290).
    let credential_id = kubernetes_rs_common::auth::credential_id_for_jti(&claims.jti);
    if !credential_id.is_empty() {
        extra.insert(
            "authentication.kubernetes.io/credential-id".to_string(),
            vec![credential_id],
        );
    }
    for (key, value) in [
        ("authentication.kubernetes.io/pod-name", &claims.pod_name),
        ("authentication.kubernetes.io/pod-uid", &claims.pod_uid),
        ("authentication.kubernetes.io/node-name", &claims.node_name),
        ("authentication.kubernetes.io/node-uid", &claims.node_uid),
    ] {
        if let Some(v) = value {
            extra.insert(key.to_string(), vec![v.clone()]);
        }
    }
    Ok((
        TokenReviewStatus {
            authenticated: Some(true),
            user: Some(UserInfo {
                username: Some(claims.sub.clone()),
                uid: Some(claims.uid),
                groups: Some(vec![
                    "system:serviceaccounts".to_string(),
                    format!("system:serviceaccounts:{}", claims.namespace),
                    "system:authenticated".to_string(),
                ]),
                extra: Some(extra),
            }),
            audiences: Some(matched_audiences).filter(|a| !a.is_empty()),
            error: None,
        },
        observations,
    ))
}
