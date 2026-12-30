//! Webhook `matchConditions` evaluation with upstream's metrics and
//! failurePolicy handling.
//!
//! Port of `Match` in
//! `staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/matchconditions/matcher.go:84-143`
//! (release-1.35), with its caller in
//! `.../plugin/webhook/generic/webhook.go:224-240` (`ShouldCallHook`):
//!
//! * every condition is evaluated in order; a condition error is counted
//!   (`ObserveMatchConditionEvalError`) and evaluation CONTINUES;
//! * the first `false` stops evaluation, observes the evaluation time and
//!   skips the webhook whatever the failurePolicy;
//! * otherwise, with errors collected: observe the time, then
//!   `failurePolicy: Fail` fails the request closed (`Forbidden`) and
//!   `Ignore` skips the webhook;
//! * a skipped webhook observes `ObserveMatchConditionExclusion`; the
//!   all-`true` path observes nothing.

use std::sync::Arc;
use std::time::Instant;

use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};
use kubernetes_rs_cel::cel_cost::{
    charge_budget, CostOptions, RUNTIME_CEL_COST_BUDGET_MATCH_CONDITIONS,
};
use kubernetes_rs_common::admission::AdmissionReviewRequest;
use kubernetes_rs_common::authz::Authorizer;
use kubernetes_rs_common::resources::admission_webhook::MatchCondition;
use kubernetes_rs_common::resources::FailurePolicy;

use crate::admission_metrics::{
    observe_match_condition_eval_error, observe_match_condition_evaluation_time,
    observe_match_condition_exclusion, operation_label, KIND_WEBHOOK,
};
use crate::cel_evaluators::{bind_authorizer, VapAuthorizer};

/// `matching.Matcher.MatchObjectSelector`
/// (`staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/object/matcher.go:46-59`,
/// `matchObject` :61-72): an empty selector matches; otherwise the selector
/// is tried against the NEW object's labels and then the OLD object's
/// (`LabelSelectorAsSelector`, so `matchExpressions` count); a nil object
/// never matches. A selector that does not parse is an `InternalError` for
/// the request (`apierrors.NewInternalError`), never a silent skip.
pub fn match_object_selector(
    selector: Option<&serde_json::Value>,
    object: Option<&serde_json::Value>,
    old_object: Option<&serde_json::Value>,
) -> Result<bool, String> {
    let Some(sel) = selector else {
        return Ok(true);
    };
    // The webhook configuration and the shared types carry distinct
    // `LabelSelector` structs with the same wire form.
    let sel: kubernetes_rs_common::types::LabelSelector =
        serde_json::from_value(sel.clone()).map_err(|e| e.to_string())?;
    let sel = &sel;
    let parsed = kubernetes_rs_common::types::label_selector_as_selector(Some(sel))
        .map_err(|e| e.to_string())?;
    if parsed.is_everything() {
        return Ok(true);
    }
    let matches_object = |obj: Option<&serde_json::Value>| -> bool {
        let Some(obj) = obj else { return false };
        let labels: std::collections::HashMap<String, String> = obj
            .pointer("/metadata/labels")
            .and_then(|l| l.as_object())
            .map(|l| {
                l.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        parsed.matches(Some(&labels))
    };
    Ok(matches_object(object) || matches_object(old_object))
}

/// What `ShouldCallHook` does with the webhook after its match conditions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebhookMatch {
    /// Call the webhook.
    Matches,
    /// Skip the webhook (`return nil, nil`, webhook.go:235-238).
    Excluded,
    /// Fail the request closed with a `Forbidden` carrying this message
    /// (webhook.go:231-234).
    Forbidden(String),
}

/// `matcher.Match` + the `ShouldCallHook` branch on its result. `step_type`
/// is the accessor's `GetType()`: `"admit"` for mutating, `"validate"` for
/// validating webhooks (webhook/accessors.go:129, :296).
pub fn match_webhook_conditions(
    name: &str,
    step_type: &str,
    conditions: &[MatchCondition],
    failure_policy: Option<&FailurePolicy>,
    request: &AdmissionReviewRequest,
    authorizer: Option<&Arc<dyn Authorizer>>,
) -> WebhookMatch {
    if conditions.is_empty() {
        return WebhookMatch::Matches;
    }
    // NewMatcher: a nil failurePolicy is Fail (matcher.go:65-69).
    let policy = failure_policy.unwrap_or(&FailurePolicy::Fail);
    let op = operation_label(&request.operation);
    let observe_time = |t: Instant| {
        observe_match_condition_evaluation_time(t.elapsed(), name, KIND_WEBHOOK, step_type, op)
    };
    let t = Instant::now();

    let result = match_inner(
        name,
        step_type,
        conditions,
        policy,
        request,
        authorizer,
        &observe_time,
        t,
    );
    match result {
        Inner::Matches => WebhookMatch::Matches,
        Inner::Excluded => {
            observe_match_condition_exclusion(name, KIND_WEBHOOK, step_type, op);
            WebhookMatch::Excluded
        }
        Inner::Error(msg) => WebhookMatch::Forbidden(msg),
    }
}

/// Port of the message of `ToStatusErr`
/// (staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/errors/statuserror.go:28-56):
/// `admission webhook "<name>" denied the request` followed by `: <message>`,
/// else `: <reason>`, else ` without explanation`. The code, reason and
/// details travel in [`webhook_denial_status`].
pub fn webhook_denial_message(
    webhook_name: &str,
    result: Option<&kubernetes_rs_common::admission::AdmissionStatus>,
) -> String {
    let denied_by = format!("admission webhook \"{webhook_name}\" denied the request");
    if let Some(m) = result
        .and_then(|r| r.message.as_deref())
        .filter(|m| !m.is_empty())
    {
        return format!("{denied_by}: {m}");
    }
    if let Some(r) = result
        .and_then(|r| r.reason.as_deref())
        .filter(|r| !r.is_empty())
    {
        return format!("{denied_by}: {r}");
    }
    format!("{denied_by} without explanation")
}

/// The resources the CEL admission policies never see, whatever their rules:
/// the admission configuration itself (`admissionResources`,
/// apiserver/pkg/admission/plugin/policy/generic/plugin.go) and the review
/// resources kube-apiserver adds (`exclusion.Excluded()`,
/// pkg/kubeapiserver/admission/exclusion/resources.go). Every version of the
/// group resource.
pub fn is_excluded_from_admission_policies(group: &str, resource: &str) -> bool {
    matches!(
        (group, resource),
        (
            "admissionregistration.k8s.io",
            "validatingadmissionpolicies"
                | "validatingadmissionpolicybindings"
                | "mutatingadmissionpolicies"
                | "mutatingadmissionpolicybindings"
        ) | (
            "authentication.k8s.io",
            "selfsubjectreviews" | "tokenreviews"
        ) | (
            "authorization.k8s.io",
            "localsubjectaccessreviews"
                | "selfsubjectaccessreviews"
                | "selfsubjectrulesreviews"
                | "subjectaccessreviews"
        )
    )
}

/// Port of `IsExemptAdmissionConfigurationResource`
/// (staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/rules/rules.go:119):
/// admission of the webhook/policy configuration kinds in group
/// `admissionregistration.k8s.io` is never sent to webhooks. The match is on
/// the request's group AND kind, not the resource name alone.
pub fn is_exempt_admission_configuration_resource(
    gvk: &kubernetes_rs_common::admission::GroupVersionKind,
) -> bool {
    gvk.group == "admissionregistration.k8s.io"
        && matches!(
            gvk.kind.as_str(),
            "ValidatingWebhookConfiguration"
                | "MutatingWebhookConfiguration"
                | "ValidatingAdmissionPolicy"
                | "ValidatingAdmissionPolicyBinding"
                | "MutatingAdmissionPolicy"
                | "MutatingAdmissionPolicyBinding"
        )
}

/// `ToStatusErr` (webhook/errors/statuserror.go:28-56) as a `metav1.Status`:
/// the denial message of [`webhook_denial_message`], `code` raised to at least
/// 400 (default 400), `status` Failure, and the webhook's `reason` and
/// `details` preserved. The API server returns it as is
/// (`return rejectionErr.Status`, dispatcher.go).
pub fn webhook_denial_status(
    webhook_name: &str,
    result: Option<&kubernetes_rs_common::admission::AdmissionStatus>,
) -> kubernetes_rs_common::types::Status {
    let mut status = kubernetes_rs_common::types::Status::failure(
        webhook_denial_message(webhook_name, result),
        "",
        400,
    );
    // statuserror.go:40-43: only "" and "Success" become Failure; any other
    // non-empty status the webhook sent is kept.
    if let Some(s) = result
        .map(|r| r.status.as_str())
        .filter(|s| !s.is_empty() && *s != "Success")
    {
        status.status = Some(s.to_string());
    }
    // statuserror.go:54-56 returns the webhook's Status as is, including its
    // ListMeta (metav1/types.go:761-766).
    status.metadata = result
        .and_then(|r| r.metadata.clone())
        .and_then(|m| serde_json::from_value(m).ok());
    status.reason = result
        .and_then(|r| r.reason.clone())
        .filter(|r| !r.is_empty());
    status.details = result
        .and_then(|r| r.details.clone())
        .and_then(|d| serde_json::from_value(d).ok());
    status.code = Some(
        result
            .and_then(|r| r.code)
            .filter(|c| *c >= 400)
            .map_or(400, |c| c as u16),
    );
    status
}

/// `apierrors.NewForbidden(qualifiedResource, name, err)` message
/// (staging/src/k8s.io/apimachinery/pkg/api/errors/errors.go:209-217), as
/// `ShouldCallHook` builds it from `attr.GetResource().GroupResource()` and
/// `attr.GetName()` (webhook.go:231-234).
pub fn forbidden_message(group: &str, resource: &str, name: &str, err: &str) -> String {
    // GroupResource.String() (runtime/schema/group_version.go:62).
    let qualified = if group.is_empty() {
        resource.to_string()
    } else {
        format!("{resource}.{group}")
    };
    if qualified.is_empty() {
        format!("forbidden: {err}")
    } else if name.is_empty() {
        format!("{qualified} is forbidden: {err}")
    } else {
        format!("{qualified} \"{name}\" is forbidden: {err}")
    }
}

/// `utilerrors.NewAggregate(errs).Error()`
/// (apimachinery/pkg/util/errors/errors.go:70-96): one error is its message;
/// several are their distinct messages joined by ", " inside brackets.
fn aggregate(errors: &[String]) -> String {
    if let [one] = errors {
        return one.clone();
    }
    let mut seen: Vec<&str> = Vec::new();
    for e in errors {
        if !seen.contains(&e.as_str()) {
            seen.push(e);
        }
    }
    if seen.len() == 1 {
        seen[0].to_string()
    } else {
        format!("[{}]", seen.join(", "))
    }
}

/// The activation of `matcher.Match` (matchconditions/matcher.go:86):
/// `object`, `oldObject` and the whole `CreateAdmissionRequest`.
/// `matcher.Match`'s `authz` becomes `OptionalVariableBindings.Authorizer`
/// (matchconditions/matcher.go:86-89); `activation.go:52-55` binds `authorizer`
/// and `authorizer.requestResource` from the request's user and attributes.
fn match_context(
    request: &AdmissionReviewRequest,
    authorizer: Option<&Arc<dyn Authorizer>>,
) -> Result<CELContext, anyhow::Error> {
    let mut context = CELContext::new();
    for (name, value) in [
        ("object", &request.object),
        ("oldObject", &request.old_object),
    ] {
        context.add_json_variable(name, value.as_ref().unwrap_or(&serde_json::Value::Null))?;
    }
    context.add_json_variable("request", &request.cel_request())?;
    context.add_json_variable("params", &serde_json::Value::Null)?;
    if let Some(authorizer) = authorizer {
        // The attributes are those of the original request, not of the
        // equivalent resource the webhook is sent.
        let resource = request
            .request_resource
            .as_ref()
            .unwrap_or(&request.resource);
        let user = &request.user_info;
        let authz = VapAuthorizer {
            user: kubernetes_rs_common::auth::UserInfo {
                username: user.username.clone(),
                uid: user.uid.clone(),
                groups: user.groups.clone(),
                extra: user.extra.clone(),
            },
            authorizer: authorizer.clone(),
            subresource: request
                .request_sub_resource
                .clone()
                .or_else(|| request.sub_resource.clone())
                .unwrap_or_default(),
            resource: resource.clone(),
            dry_run: request.dry_run.unwrap_or(false),
        };
        bind_authorizer(
            &mut context,
            &authz,
            &resource.group,
            &resource.resource,
            request.namespace.as_deref().unwrap_or(""),
            &request.name,
        );
    }
    Ok(context)
}

enum Inner {
    Matches,
    Excluded,
    Error(String),
}

#[allow(clippy::too_many_arguments)]
fn match_inner(
    name: &str,
    step_type: &str,
    conditions: &[MatchCondition],
    policy: &FailurePolicy,
    request: &AdmissionReviewRequest,
    authorizer: Option<&Arc<dyn Authorizer>>,
    observe_time: &dyn Fn(Instant),
    t: Instant,
) -> Inner {
    let op = operation_label(&request.operation);
    let context = match match_context(request, authorizer) {
        Ok(c) => c,
        Err(e) => {
            // matcher.go:88-103: the filter itself failing is not an
            // evaluation error, so no error metric.
            observe_time(t);
            return match policy {
                FailurePolicy::Fail => Inner::Error(e.to_string()),
                FailurePolicy::Ignore => Inner::Excluded,
                // No default branch upstream: falls through with no results.
                FailurePolicy::Unknown(_) => Inner::Matches,
            };
        }
    };

    // condition.go:90-111 `ForInput`: EVERY condition is evaluated first,
    // each charged against `RuntimeCELCostBudgetMatchConditions`; running out
    // returns `nil, -1, err` (no results), which `Match` treats as the filter
    // failing (matcher.go:86-103).
    let mut evaluator = CELEvaluator::new();
    let mut remaining = RUNTIME_CEL_COST_BUDGET_MATCH_CONDITIONS;
    let mut results: Vec<(&MatchCondition, Result<bool, String>)> = Vec::new();
    for cond in conditions {
        if cond.expression.trim().is_empty() {
            continue;
        }
        // Each expression runs under the per-call limit
        // (`environment/base.go:83`, `CostOptions::default`).
        let (value, cost) =
            evaluator.evaluate_with_cost(&cond.expression, &context, CostOptions::default());
        remaining = match charge_budget(None, cost, remaining) {
            Ok(r) => r,
            Err(e) => {
                observe_time(t);
                return match policy {
                    FailurePolicy::Fail => Inner::Error(e.detail),
                    FailurePolicy::Ignore => Inner::Excluded,
                    FailurePolicy::Unknown(_) => Inner::Matches,
                };
            }
        };
        results.push((
            cond,
            match value {
                Ok(cel::Value::Bool(b)) => Ok(b),
                Ok(other) => Err(format!(
                    "matchCondition '{}' (expression: {}) failed: expression resulted in non-bool value: {other:?}",
                    cond.name, cond.expression
                )),
                Err(e) => Err(format!(
                    "matchCondition '{}' (expression: {}) failed: {}",
                    cond.name, cond.expression, e
                )),
            },
        ));
    }

    let mut errors: Vec<String> = Vec::new();
    for (_, result) in results {
        match result {
            Err(e) => {
                errors.push(e);
                observe_match_condition_eval_error(name, KIND_WEBHOOK, step_type, op);
            }
            // matcher.go:111-117: any false skips the webhook always.
            Ok(false) => {
                observe_time(t);
                return Inner::Excluded;
            }
            Ok(true) => {}
        }
    }
    if !errors.is_empty() {
        // matcher.go:118-135: a mix of true and errors resorts to failurePolicy.
        observe_time(t);
        return match policy {
            FailurePolicy::Fail => Inner::Error(aggregate(&errors)),
            FailurePolicy::Ignore => Inner::Excluded,
            FailurePolicy::Unknown(_) => Inner::Matches,
        };
    }
    Inner::Matches
}

#[cfg(test)]
mod tests {
    use super::*;

    // Ports of predicates/object/matcher_test.go TestMatcher: new object,
    // old object, matchExpressions, nil objects and an empty selector.
    fn sel(v: serde_json::Value) -> serde_json::Value {
        v
    }
    fn obj(labels: serde_json::Value) -> serde_json::Value {
        serde_json::json!({"metadata": {"labels": labels}})
    }

    #[test]
    fn object_selector_empty_matches_everything_even_nil_objects() {
        assert_eq!(match_object_selector(None, None, None), Ok(true));
        assert_eq!(
            match_object_selector(Some(&sel(serde_json::json!({}))), None, None),
            Ok(true)
        );
    }

    #[test]
    fn object_selector_nil_objects_never_match_a_non_empty_selector() {
        let s = sel(serde_json::json!({"matchLabels": {"a": "b"}}));
        assert_eq!(match_object_selector(Some(&s), None, None), Ok(false));
    }

    #[test]
    fn object_selector_new_or_old_object_labels() {
        let s = sel(serde_json::json!({"matchLabels": {"a": "b"}}));
        let with = obj(serde_json::json!({"a": "b"}));
        let without = obj(serde_json::json!({"a": "other"}));
        assert_eq!(match_object_selector(Some(&s), Some(&with), None), Ok(true));
        // label removed by the update: the old object still selects it
        assert_eq!(
            match_object_selector(Some(&s), Some(&without), Some(&with)),
            Ok(true)
        );
        // DELETE: object nil, old object carries the labels
        assert_eq!(match_object_selector(Some(&s), None, Some(&with)), Ok(true));
        assert_eq!(
            match_object_selector(Some(&s), Some(&without), Some(&without)),
            Ok(false)
        );
    }

    #[test]
    fn object_selector_match_expressions_are_honoured() {
        let s = sel(serde_json::json!({"matchExpressions": [
            {"key": "tier", "operator": "In", "values": ["web", "api"]},
            {"key": "skip", "operator": "DoesNotExist"}
        ]}));
        assert_eq!(
            match_object_selector(
                Some(&s),
                Some(&obj(serde_json::json!({"tier": "web"}))),
                None
            ),
            Ok(true)
        );
        assert_eq!(
            match_object_selector(
                Some(&s),
                Some(&obj(serde_json::json!({"tier": "web", "skip": "1"}))),
                None
            ),
            Ok(false)
        );
        assert_eq!(
            match_object_selector(
                Some(&s),
                Some(&obj(serde_json::json!({"tier": "db"}))),
                None
            ),
            Ok(false)
        );
    }

    // Security: an unparsable selector is an error (InternalError upstream),
    // never a silent non-match.
    #[test]
    fn object_selector_invalid_selector_is_an_error() {
        let s = sel(serde_json::json!({"matchExpressions": [
            {"key": "k", "operator": "Bogus"}
        ]}));
        assert!(match_object_selector(Some(&s), Some(&obj(serde_json::json!({}))), None).is_err());
    }

    #[test]
    fn forbidden_message_matches_new_forbidden() {
        // errors.go:216: `<group-resource> "<name>" is forbidden: <err>`,
        // GroupResource.String() being `resource.group` outside core.
        assert_eq!(
            forbidden_message("apps", "deployments", "d", "boom"),
            "deployments.apps \"d\" is forbidden: boom"
        );
        assert_eq!(
            forbidden_message("", "configmaps", "c", "boom"),
            "configmaps \"c\" is forbidden: boom"
        );
        // errors.go:213-214: no name, no quoted name.
        assert_eq!(
            forbidden_message("apps", "deployments", "", "boom"),
            "deployments.apps is forbidden: boom"
        );
    }

    fn request() -> AdmissionReviewRequest {
        serde_json::from_value(serde_json::json!({
            "uid": "", "name": "c", "namespace": "default", "operation": "CREATE",
            "kind": {"group": "", "version": "v1", "kind": "ConfigMap"},
            "resource": {"group": "", "version": "v1", "resource": "configmaps"},
            "userInfo": {"username": "u", "uid": "1"},
            "object": {"metadata": {"name": "c"}},
        }))
        .unwrap()
    }

    fn cond(name: &str, expr: &str) -> MatchCondition {
        MatchCondition {
            name: name.into(),
            expression: expr.into(),
        }
    }

    /// `utilerrors.NewAggregate(...).Error()` (util/errors/errors.go:70-96):
    /// several distinct errors are `[a, b]`; a single one is bare.
    #[test]
    fn several_errors_are_an_aggregate_in_brackets() {
        let conds = [
            cond("a", "object.metadata.nosuch1 == 'x'"),
            cond("b", "object.metadata.nosuch2 == 'x'"),
        ];
        let r = match_webhook_conditions(
            "agg-test",
            "validate",
            &conds,
            Some(&FailurePolicy::Fail),
            &request(),
            None,
        );
        let WebhookMatch::Forbidden(msg) = r else {
            panic!("expected Forbidden, got {r:?}")
        };
        assert!(msg.starts_with('[') && msg.ends_with(']'), "got {msg}");
        let one = match_webhook_conditions(
            "agg-test-one",
            "validate",
            &conds[..1],
            Some(&FailurePolicy::Fail),
            &request(),
            None,
        );
        let WebhookMatch::Forbidden(msg) = one else {
            panic!("expected Forbidden")
        };
        assert!(!msg.starts_with('['), "got {msg}");
    }

    // errors/statuserror_test.go: message, else reason, else "without explanation".
    #[test]
    fn denial_message_follows_to_status_err() {
        use kubernetes_rs_common::admission::AdmissionStatus;
        let st = |m: Option<&str>, r: Option<&str>| AdmissionStatus {
            details: None,
            status: "Failure".into(),
            message: m.map(Into::into),
            reason: r.map(Into::into),
            code: None,
            metadata: None,
        };
        assert_eq!(
            webhook_denial_message("w", Some(&st(Some("no"), Some("Why")))),
            "admission webhook \"w\" denied the request: no"
        );
        assert_eq!(
            webhook_denial_message("w", Some(&st(None, Some("Why")))),
            "admission webhook \"w\" denied the request: Why"
        );
        assert_eq!(
            webhook_denial_message("w", Some(&st(Some(""), None))),
            "admission webhook \"w\" denied the request without explanation"
        );
        assert_eq!(
            webhook_denial_message("w", None),
            "admission webhook \"w\" denied the request without explanation"
        );
    }

    #[test]
    fn exemption_is_group_and_kind_scoped() {
        use kubernetes_rs_common::admission::GroupVersionKind;
        let gvk = |g: &str, k: &str| GroupVersionKind {
            group: g.into(),
            version: "v1".into(),
            kind: k.into(),
        };
        // rules_test.go TestIsExemptAdmissionConfigurationResource
        assert!(is_exempt_admission_configuration_resource(&gvk(
            "admissionregistration.k8s.io",
            "ValidatingWebhookConfiguration"
        )));
        assert!(is_exempt_admission_configuration_resource(&gvk(
            "admissionregistration.k8s.io",
            "MutatingWebhookConfiguration"
        )));
        // Same kind in another group (e.g. a CRD) is not exempt.
        assert!(!is_exempt_admission_configuration_resource(&gvk(
            "example.com",
            "ValidatingWebhookConfiguration"
        )));
        assert!(!is_exempt_admission_configuration_resource(&gvk(
            "admissionregistration.k8s.io",
            "Pod"
        )));
    }

    /// statuserror_test.go `TestToStatusErr`: code raised to >= 400, Failure
    /// status, reason and details preserved.
    #[test]
    fn denial_status_follows_to_status_err() {
        let st = |code: Option<i32>, reason: Option<&str>| {
            kubernetes_rs_common::admission::AdmissionStatus {
                details: Some(serde_json::json!({"name": "x", "kind": "pods"})),
                status: "Success".into(),
                message: None,
                reason: reason.map(String::from),
                code,
                metadata: None,
            }
        };
        // statuserror.go:40-43: "" / "Success" -> Failure; others kept.
        let with_status = |s: &str| {
            let mut a = st(None, None);
            a.status = s.into();
            webhook_denial_status("w", Some(&a)).status
        };
        assert_eq!(with_status("").as_deref(), Some("Failure"));
        assert_eq!(with_status("Success").as_deref(), Some("Failure"));
        assert_eq!(with_status("Custom").as_deref(), Some("Custom"));
        // ListMeta survives (statuserror.go:54-56).
        let mut a = st(None, None);
        a.metadata = Some(serde_json::json!({"resourceVersion": "7", "continue": "tok"}));
        let m = webhook_denial_status("w", Some(&a))
            .metadata
            .expect("metadata kept");
        assert_eq!(m.resource_version.as_deref(), Some("7"));
        assert_eq!(m.continue_token.as_deref(), Some("tok"));
        let nil = webhook_denial_status("w", None);
        assert_eq!(nil.code, Some(400));
        assert_eq!(nil.status.as_deref(), Some("Failure"));
        assert_eq!(
            nil.message.as_deref(),
            Some("admission webhook \"w\" denied the request without explanation")
        );
        for (code, want) in [
            (None, 400),
            (Some(200), 400),
            (Some(301), 400),
            (Some(401), 401),
            (Some(500), 500),
        ] {
            assert_eq!(
                webhook_denial_status("w", Some(&st(code, None))).code,
                Some(want)
            );
        }
        let s = webhook_denial_status("w", Some(&st(Some(422), Some("Forbidden"))));
        assert_eq!(s.reason.as_deref(), Some("Forbidden"));
        assert_eq!(
            s.message.as_deref(),
            Some("admission webhook \"w\" denied the request: Forbidden")
        );
        let d = s.details.expect("details kept");
        assert_eq!(d.name.as_deref(), Some("x"));
        assert_eq!(d.kind.as_deref(), Some("pods"));
    }
}
