//! The registry half of the three `*SubjectAccessReview` creates, ported from
//! `pkg/registry/authorization/{subjectaccessreview,localsubjectaccessreview,
//! selfsubjectaccessreview}/rest.go` and `pkg/registry/authorization/util/
//! helpers.go`. The HTTP handlers (`authorization.rs`) do what the endpoint
//! filter chain and `create.go` do (authorize the caller, wipe system fields,
//! match the namespace) and call these for what `REST.Create` does:
//! validate, build the authorizer attributes (with selector parsing), ask
//! the authorizer, map decision/reason/error to the status.

use kubernetes_rs_common::{
    auth::UserInfo,
    authz::{Authorizer, Opinion, RequestAttributes},
    field_selector::{FieldOperator, FieldRequirement, FieldSelector},
    label_selector::{LabelOperator, LabelRequirement, LabelSelector},
    resources::{
        LocalSubjectAccessReview, NonResourceAttributes, ResourceAttributes,
        SelfSubjectAccessReview, SubjectAccessReview, SubjectAccessReviewSpec,
        SubjectAccessReviewStatus,
    },
    Error, Result,
};

/// `matchAllVersionIfEmpty` (helpers.go): an unspecified version matches all.
fn match_all_version_if_empty(version: &str) -> String {
    if version.is_empty() {
        "*".to_string()
    } else {
        version.to_string()
    }
}

/// `labelSelectorAsSelector` (helpers.go): the requirements that parsed, plus
/// the aggregated error for those that did not. Invalid requirements are
/// dropped (they are ANDed, so dropping widens the check -- upstream's own
/// comment) and reported through the status' `evaluationError`.
fn label_selector_as_selector(
    requirements: &[kubernetes_rs_common::resources::AuthzLabelSelectorRequirement],
) -> (Vec<LabelRequirement>, Option<String>) {
    let mut reqs = Vec::new();
    let mut errs: Vec<String> = Vec::new();
    for expr in requirements {
        let op = match expr.operator.as_str() {
            "In" => LabelOperator::In,
            "NotIn" => LabelOperator::NotIn,
            "Exists" => LabelOperator::Exists,
            "DoesNotExist" => LabelOperator::DoesNotExist,
            other => {
                errs.push(format!("{other:?} is not a valid label selector operator"));
                continue;
            }
        };
        let values = expr.values.clone().unwrap_or_default();
        match LabelRequirement::new(&expr.key, op, values) {
            Ok(r) => reqs.push(r),
            Err(e) => errs.push(e),
        }
    }
    (reqs, aggregate(errs))
}

/// `fieldSelectorAsSelector` (helpers.go).
fn field_selector_as_selector(
    requirements: &[kubernetes_rs_common::resources::FieldSelectorRequirement],
) -> (Vec<FieldRequirement>, Option<String>) {
    let mut reqs = Vec::new();
    let mut errs: Vec<String> = Vec::new();
    for expr in requirements {
        let values = expr.values.clone().unwrap_or_default();
        if values.len() > 1 {
            errs.push("fieldSelectors do not yet support multiple values".to_string());
            continue;
        }
        let operator = match expr.operator.as_str() {
            "In" => {
                if values.len() != 1 {
                    errs.push("fieldSelectors in must have one value".to_string());
                    continue;
                }
                // Equals, "to match how parsed field selectors behave".
                FieldOperator::Equals
            }
            "NotIn" => {
                if values.len() != 1 {
                    errs.push("fieldSelectors not in must have one value".to_string());
                    continue;
                }
                FieldOperator::NotEquals
            }
            "Exists" | "DoesNotExist" => {
                errs.push(format!(
                    "fieldSelectors do not yet support {}",
                    expr.operator
                ));
                continue;
            }
            other => {
                errs.push(format!("{other:?} is not a valid field selector operator"));
                continue;
            }
        };
        reqs.push(FieldRequirement {
            field: expr.key.clone(),
            operator,
            value: values[0].clone(),
        });
    }
    (reqs, aggregate(errs))
}

/// `utilerrors.NewAggregate`: nothing for no errors, the message for one,
/// `[a, b]` for several (identical messages collapse).
fn aggregate(errs: Vec<String>) -> Option<String> {
    let mut uniq: Vec<String> = Vec::new();
    for e in errs {
        if !uniq.contains(&e) {
            uniq.push(e);
        }
    }
    match uniq.len() {
        0 => None,
        1 => uniq.pop(),
        _ => Some(format!("[{}]", uniq.join(", "))),
    }
}

/// `ResourceAttributesFrom` (helpers.go:36-79). `AuthorizeWithSelectors` is GA
/// and locked on in 1.34, so the selectors are always honoured.
pub fn resource_attributes_from(user: UserInfo, input: &ResourceAttributes) -> RequestAttributes {
    let mut attrs = RequestAttributes::new(
        user,
        input.verb.clone().unwrap_or_default(),
        input.resource.clone().unwrap_or_default(),
    );
    attrs.namespace = input.namespace.clone().filter(|n| !n.is_empty());
    attrs.api_group = input.group.clone().unwrap_or_default();
    attrs.api_version = match_all_version_if_empty(input.version.as_deref().unwrap_or(""));
    attrs.subresource = input.subresource.clone().filter(|s| !s.is_empty());
    attrs.name = input.name.clone().filter(|n| !n.is_empty());

    if let Some(ls) = &input.label_selector {
        if let Some(raw) = ls.raw_selector.as_deref().filter(|r| !r.is_empty()) {
            match LabelSelector::parse(raw) {
                Ok(sel) => {
                    attrs.label_selector_requirements = sel.requirements().to_vec();
                    attrs.label_selector_parsing_err = None;
                }
                Err(e) => {
                    attrs.label_selector_requirements = Vec::new();
                    attrs.label_selector_parsing_err = Some(e.to_string());
                }
            }
        }
        if let Some(reqs) = ls.requirements.as_deref().filter(|r| !r.is_empty()) {
            let (r, e) = label_selector_as_selector(reqs);
            attrs.label_selector_requirements = r;
            attrs.label_selector_parsing_err = e;
        }
    }
    if let Some(fs) = &input.field_selector {
        if let Some(raw) = fs.raw_selector.as_deref().filter(|r| !r.is_empty()) {
            match FieldSelector::parse(raw) {
                Ok(sel) => {
                    attrs.field_selector_requirements = sel.requirements().to_vec();
                    attrs.field_selector_parsing_err = None;
                }
                Err(e) => {
                    attrs.field_selector_requirements = Vec::new();
                    attrs.field_selector_parsing_err = Some(e.to_string());
                }
            }
        }
        if let Some(reqs) = fs.requirements.as_deref().filter(|r| !r.is_empty()) {
            let (r, e) = field_selector_as_selector(reqs);
            attrs.field_selector_requirements = r;
            attrs.field_selector_parsing_err = e;
        }
    }
    attrs
}

/// `NonResourceAttributesFrom` (helpers.go).
pub fn non_resource_attributes_from(
    user: UserInfo,
    input: &NonResourceAttributes,
) -> RequestAttributes {
    RequestAttributes::new_non_resource(
        user,
        input.verb.clone().unwrap_or_default(),
        input.path.clone().unwrap_or_default(),
    )
}

/// `AuthorizationAttributesFrom` (helpers.go:193-210): the user to check is
/// the spec's `user`/`uid`/`groups`/`extra`.
pub fn authorization_attributes_from(spec: &SubjectAccessReviewSpec) -> RequestAttributes {
    let user = UserInfo {
        username: spec.user.clone().unwrap_or_default(),
        uid: spec.uid.clone().unwrap_or_default(),
        groups: spec.groups.clone().unwrap_or_default(),
        extra: spec.extra.clone().unwrap_or_default(),
    };
    if let Some(resource) = &spec.resource_attributes {
        resource_attributes_from(user, resource)
    } else {
        non_resource_attributes_from(
            user,
            spec.non_resource_attributes
                .as_ref()
                .expect("validation rejects a spec with neither attribute set"),
        )
    }
}

/// `BuildEvaluationError` (helpers.go:225-250).
pub fn build_evaluation_error(evaluation_error: Option<&str>, attrs: &RequestAttributes) -> String {
    let mut errs: Vec<String> = Vec::new();
    if let Some(e) = evaluation_error {
        errs.push(e.to_string());
    }
    if attrs.field_selector_parsing_err.is_some() {
        errs.push(if attrs.field_selector_requirements.is_empty() {
            "spec.resourceAttributes.fieldSelector ignored due to parse error".to_string()
        } else {
            "spec.resourceAttributes.fieldSelector partially ignored due to parse error".to_string()
        });
    }
    if attrs.label_selector_parsing_err.is_some() {
        errs.push(if attrs.label_selector_requirements.is_empty() {
            "spec.resourceAttributes.labelSelector ignored due to parse error".to_string()
        } else {
            "spec.resourceAttributes.labelSelector partially ignored due to parse error".to_string()
        });
    }
    errs.join("; ")
}

/// The tail of every `REST.Create`: ask the authorizer, then
/// `Allowed: decision == Allow`, `Denied: decision == Deny`, `Reason`, and the
/// built `EvaluationError`. `Denied` / `Reason` / `EvaluationError` are
/// `omitempty` in v1.
async fn review_status(
    authorizer: &dyn Authorizer,
    attrs: &RequestAttributes,
) -> Result<SubjectAccessReviewStatus> {
    let outcome = authorizer.authorize_outcome(attrs).await?;
    let (allowed, denied, reason) = match outcome.opinion {
        Opinion::Allow(r) => (true, false, r),
        Opinion::Deny(r) => (false, true, r),
        Opinion::NoOpinion { reason, .. } => (false, false, reason),
    };
    let evaluation_error = build_evaluation_error(outcome.error.as_deref(), attrs);
    Ok(SubjectAccessReviewStatus {
        allowed,
        denied: denied.then_some(true),
        evaluation_error: Some(evaluation_error).filter(|e| !e.is_empty()),
        reason: Some(reason).filter(|r| !r.is_empty()),
    })
}

/// `subjectaccessreview.REST.Create` (rest.go:63-100).
pub async fn subject_access_review_status(
    authorizer: &dyn Authorizer,
    sar: &SubjectAccessReview,
) -> Result<SubjectAccessReviewStatus> {
    check_subject_access_review(sar)?;
    review_status(authorizer, &authorization_attributes_from(&sar.spec)).await
}

/// `subjectaccessreview.REST.Create`'s checks ahead of `createValidation`.
pub fn check_subject_access_review(sar: &SubjectAccessReview) -> Result<()> {
    let errs = kubernetes_rs_validation::authorization::validate_subject_access_review(sar);
    if !errs.is_empty() {
        // `NewInvalid(Kind(sar.Kind), ...)`: the decoded internal object has
        // no kind (WithoutVersionDecoder / setTargetKind clear it), so the
        // qualified kind is `.authorization.k8s.io`.
        return Err(Error::new_invalid("authorization.k8s.io", "", "", errs));
    }
    Ok(())
}

/// `localsubjectaccessreview.REST.Create` (rest.go:63-105). `namespace` is
/// the request namespace.
pub async fn local_subject_access_review_status(
    authorizer: &dyn Authorizer,
    namespace: &str,
    lsar: &LocalSubjectAccessReview,
) -> Result<SubjectAccessReviewStatus> {
    check_local_subject_access_review(namespace, lsar)?;
    review_status(authorizer, &authorization_attributes_from(&lsar.spec)).await
}

/// `localsubjectaccessreview.REST.Create`'s checks ahead of
/// `createValidation`.
pub fn check_local_subject_access_review(
    namespace: &str,
    lsar: &LocalSubjectAccessReview,
) -> Result<()> {
    let errs = kubernetes_rs_validation::authorization::validate_local_subject_access_review(
        lsar, namespace,
    );
    if !errs.is_empty() {
        return Err(Error::new_invalid("authorization.k8s.io", "", "", errs));
    }
    if namespace.is_empty() {
        return Err(Error::BadRequest(format!(
            "namespace is required on this type: {namespace}"
        )));
    }
    if lsar.metadata.namespace.as_deref().unwrap_or("") != namespace {
        return Err(Error::BadRequest(format!(
            "spec.resourceAttributes.namespace must match namespace: {namespace}"
        )));
    }
    Ok(())
}

/// `selfsubjectaccessreview.REST.Create`'s checks ahead of `createValidation`.
pub fn check_self_subject_access_review(ssar: &SelfSubjectAccessReview) -> Result<()> {
    let errs = kubernetes_rs_validation::authorization::validate_self_subject_access_review(ssar);
    if !errs.is_empty() {
        return Err(Error::new_invalid("authorization.k8s.io", "", "", errs));
    }
    Ok(())
}

/// `selfsubjectaccessreview.REST.Create` (rest.go:62-105): the user to check
/// is the authenticated caller, never anything in the spec.
pub async fn self_subject_access_review_status(
    authorizer: &dyn Authorizer,
    user: &UserInfo,
    ssar: &SelfSubjectAccessReview,
) -> Result<SubjectAccessReviewStatus> {
    check_self_subject_access_review(ssar)?;
    let attrs = if let Some(resource) = &ssar.spec.resource_attributes {
        resource_attributes_from(user.clone(), resource)
    } else {
        non_resource_attributes_from(
            user.clone(),
            ssar.spec
                .non_resource_attributes
                .as_ref()
                .expect("validation rejects a spec with neither attribute set"),
        )
    };
    review_status(authorizer, &attrs).await
}
