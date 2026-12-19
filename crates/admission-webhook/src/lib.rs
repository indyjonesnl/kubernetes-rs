// Admission webhook client for calling external webhooks
//
// This module implements the client for calling external admission webhooks
// and processing their responses.

pub mod admission_metrics;
pub mod auth_info;
pub use kubernetes_rs_common::cancellation;
pub mod cel_evaluators;
pub mod equivalent;
pub mod exec_credential;
pub mod operation_options;
pub mod post_patch_defaulting;
pub mod rules_matcher;
pub mod service_resolver;
pub mod side_effects;
pub mod transport;
pub mod webhook_match;

#[cfg(test)]
mod equivalent_pipeline_tests;
#[cfg(test)]
mod match_conditions_budget_tests;
#[cfg(test)]
mod vap_authorizer_tests;
#[cfg(test)]
mod vap_cost_budget_tests;

use cancellation::{current_request_cancellation, RequestCancellation};
use kubernetes_rs_common::latency_trackers::latency_trackers_from_context;
use kubernetes_rs_common::{
    admission::{
        AdmissionResponse, AdmissionReview, AdmissionReviewRequest, AdmissionReviewResponse,
        GroupVersionKind, GroupVersionResource, Operation, PatchOperation, UserInfo,
    },
    resources::{
        FailurePolicy, MutatingWebhook, MutatingWebhookConfiguration, ReinvocationPolicy,
        SideEffectClass, ValidatingWebhook, ValidatingWebhookConfiguration, WebhookClientConfig,
    },
    Result,
};
use kubernetes_rs_storage::Storage;
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};
use transport::{Dial, ServiceRef, WebhookTarget};

/// `webhookAnnotator.addMutationAnnotation` (mutating/dispatcher.go:424-436,
/// `mutationAnnotationValue` :476-483): recorded by the `defer` of
/// `callAttrMutatingHook` for every call, `mutated` being its `changed`.
fn record_mutation_annotation(
    round: u8,
    idx: usize,
    configuration: &str,
    webhook: &str,
    mutated: bool,
) {
    side_effects::add_raw_audit_annotation(
        format!("mutation.webhook.admission.k8s.io/round_{round}_index_{idx}"),
        serde_json::to_string(&MutationAuditAnnotation {
            configuration,
            webhook,
            mutated,
        })
        .unwrap_or_default(),
    );
}

/// `MutationAuditAnnotation` (mutating/dispatcher.go:463-467): fields marshal
/// in declaration order, not sorted.
#[derive(Serialize)]
struct MutationAuditAnnotation<'a> {
    configuration: &'a str,
    webhook: &'a str,
    mutated: bool,
}

/// `PatchAuditAnnotation` (mutating/dispatcher.go:470-475): declaration order;
/// `patch` is an `interface{}` holding a non-nil slice, so `omitempty` keeps `[]`.
#[derive(Serialize)]
struct PatchAuditAnnotation<'a> {
    configuration: &'a str,
    webhook: &'a str,
    patch: Vec<PatchOpAnnotation>,
    #[serde(rename = "patchType")]
    patch_type: &'static str,
}

/// One operation of the decoded patch, as upstream marshals it:
/// `jsonpatch.DecodePatch` (dispatcher.go:336) yields `[]Operation` with
/// `Operation = map[string]*json.RawMessage`, so keys marshal sorted
/// (`encoding/json` sorts map keys: `from`, `op`, `path`, `value`), values
/// are the raw JSON as received compacted (`RawMessage` output is compacted),
/// and an explicit `"value":null` is kept.
type PatchOpAnnotation = std::collections::BTreeMap<String, Box<serde_json::value::RawValue>>;

/// `json.Compact` with `escape=true`, which `Marshal` applies to a
/// `RawMessage` (encoding/json/indent.go `appendCompact`): insignificant
/// whitespace is dropped, and `<`, `>`, `&` become `\u003c`, `\u003e`,
/// `\u0026` and U+2028/U+2029 become `\u2028`/`\u2029`. Only string contents
/// can hold those characters in valid JSON; numbers pass through untouched.
fn compact_json(s: &str) -> String {
    let (mut out, mut in_str, mut esc) = (String::with_capacity(s.len()), false, false);
    for c in s.chars() {
        if in_str {
            match c {
                '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                }
                _ => out.push(c),
            }
            match (esc, c) {
                (true, _) => esc = false,
                (false, '\\') => esc = true,
                (false, '"') => in_str = false,
                _ => {}
            }
        } else if c == '"' {
            in_str = true;
            out.push(c);
        } else if !c.is_whitespace() {
            out.push(c);
        }
    }
    out
}

/// Decode the webhook's patch text the way `jsonpatch.DecodePatch` does for
/// the annotation: sorted keys, raw compact values.
fn decode_patch_for_annotation(patch_text: &str) -> Vec<PatchOpAnnotation> {
    let ops: Vec<std::collections::BTreeMap<String, &serde_json::value::RawValue>> =
        serde_json::from_str(patch_text).unwrap_or_default();
    ops.into_iter()
        .map(|op| {
            op.into_iter()
                .filter_map(|(k, v)| {
                    serde_json::value::RawValue::from_string(compact_json(v.get()))
                        .ok()
                        .map(|v| (k, v))
                })
                .collect()
        })
        .collect()
}

/// `webhookAnnotator.addPatchAnnotation` (dispatcher.go:438-459,
/// `jsonPatchAnnotationValue` :485-494): the applied JSON patch, kept only at
/// audit level Request (`AddAnnotationWithLevel(.., LevelRequest)`).
fn record_patch_annotation(
    round: u8,
    idx: usize,
    configuration: &str,
    webhook: &str,
    patch_text: &str,
) {
    side_effects::add_request_level_annotation(
        format!("patch.webhook.admission.k8s.io/round_{round}_index_{idx}"),
        serde_json::to_string(&PatchAuditAnnotation {
            configuration,
            webhook,
            patch: decode_patch_for_annotation(patch_text),
            patch_type: "JSONPatch",
        })
        .unwrap_or_default(),
    );
}

/// `webhookReinvokeContext`, this plugin's value in the request's shared
/// `ReinvocationContext` (webhook/mutating/reinvocationcontext.go:28-79).
#[derive(Debug, Default, Clone)]
pub struct WebhookReinvokeContext {
    /// `lastWebhookOutput`: the result of the last webhook plugin call.
    last_webhook_output: Option<Value>,
    /// `previouslyInvokedReinvocableWebhooks`: invoked webhooks that should be
    /// reinvoked if a later mutation occurs.
    previously_invoked_reinvocable_webhooks: std::collections::HashSet<String>,
    /// `reinvokeWebhooks`: webhooks that should be reinvoked.
    reinvoke_webhooks: std::collections::HashSet<String>,
}

impl WebhookReinvokeContext {
    /// reinvocationcontext.go:36-38.
    pub fn should_reinvoke_webhook(&self, webhook: &str) -> bool {
        self.reinvoke_webhooks.contains(webhook)
    }

    /// reinvocationcontext.go:40-42: `!DeepEqual(lastWebhookOutput, object)`,
    /// where a nil object only equals a nil last output.
    pub fn is_output_changed_since_last_webhook_invocation(&self, object: &Option<Value>) -> bool {
        self.last_webhook_output != *object
    }

    /// reinvocationcontext.go:44-50 (a deep copy, as upstream).
    pub fn set_last_webhook_invocation_output(&mut self, object: Option<Value>) {
        self.last_webhook_output = object;
    }

    /// reinvocationcontext.go:52-57.
    pub fn add_reinvocable_webhook_to_previously_invoked(&mut self, webhook: String) {
        self.previously_invoked_reinvocable_webhooks.insert(webhook);
    }

    /// reinvocationcontext.go:59-69: everything invoked so far becomes due
    /// for reinvocation, and the invoked set starts over.
    pub fn require_reinvoking_previously_invoked_plugins(&mut self) {
        self.reinvoke_webhooks
            .extend(self.previously_invoked_reinvocable_webhooks.drain());
    }
}

/// Joins the two passes' responses: the patches of both, a denial wins.
fn merge_responses(first: AdmissionResponse, second: AdmissionResponse) -> AdmissionResponse {
    match (first, second) {
        (AdmissionResponse::AllowWithPatch(mut a), AdmissionResponse::AllowWithPatch(b)) => {
            a.extend(b);
            AdmissionResponse::AllowWithPatch(a)
        }
        (AdmissionResponse::Allow, other) | (other, AdmissionResponse::Allow) => other,
        (_, other) => other,
    }
}

/// K8s v1.35 admission webhook timeout bounds.
/// admissionregistration.k8s.io/v1: timeoutSeconds must be 1-30, default 10.
/// K8s ref: staging/src/k8s.io/api/admissionregistration/v1/types.go
const WEBHOOK_DEFAULT_TIMEOUT_SECS: u64 = 10;
const WEBHOOK_MAX_TIMEOUT_SECS: u64 = 30;
const WEBHOOK_MIN_TIMEOUT_SECS: u64 = 1;

/// Resolve a webhook's `timeoutSeconds` to a [`Duration`], honoring K8s v1.35 bounds.
/// `None` → 10s default. Values < 1 → 1s. Values > 30 → 30s.
pub(crate) fn resolve_webhook_timeout(timeout_seconds: Option<i32>) -> Duration {
    let secs = timeout_seconds
        .map(|t| {
            (t as i64).clamp(
                WEBHOOK_MIN_TIMEOUT_SECS as i64,
                WEBHOOK_MAX_TIMEOUT_SECS as i64,
            ) as u64
        })
        .unwrap_or(WEBHOOK_DEFAULT_TIMEOUT_SECS);
    Duration::from_secs(secs)
}

/// An `ErrCallingWebhook` (webhook/util/error.go): the call itself failed,
/// with the HTTP status upstream's `ErrCallingWebhook.Status` carries. A
/// transport, timeout, decode or verification failure is not a `StatusError`
/// to client-go, so the dispatcher builds `NewServiceUnavailable` (503)
/// (validating/dispatcher.go:281-290, mutating/dispatcher.go:303-317).
/// `CreateAdmissionObjects` (request/admissionreview.go:134-152): the first of
/// the webhook's `admissionReviewVersions` that is a known version (`v1`,
/// `v1beta1`) is the version the review is sent and decoded in.
fn select_review_version(versions: &[String]) -> std::result::Result<&'static str, String> {
    for v in versions {
        match v.as_str() {
            "v1" => return Ok("v1"),
            "v1beta1" => return Ok("v1beta1"),
            _ => {}
        }
    }
    Err("could not create admission objects: webhook does not accept known AdmissionReview versions (v1, v1beta1)".to_string())
}

/// The review of `request` in the negotiated version, or the
/// `ErrCallingWebhook` (400, `NewBadRequest("error creating admission
/// objects")`) of validating/dispatcher.go:258-261.
fn versioned_review(
    versions: &[String],
    request: &AdmissionReviewRequest,
) -> std::result::Result<AdmissionReview, String> {
    let version = select_review_version(versions)?;
    let mut review = AdmissionReview::new_request(request.clone());
    review.api_version = format!("admission.k8s.io/{version}");
    Ok(review)
}

/// The GVK check of `VerifyAdmissionResponse` (admissionreview.go:58-62):
/// `Some(message)` when the response is not `admission.k8s.io/v1, Kind=AdmissionReview`.
/// `GroupVersionKind.String()` is `<group>/<version>, Kind=<kind>`.
fn response_gvk_mismatch(api_version: &str, kind: &str) -> Option<String> {
    if api_version == "admission.k8s.io/v1" && kind == "AdmissionReview" {
        return None;
    }
    // `schema.FromAPIVersionAndKind` ignores an apiVersion that
    // `ParseGroupVersion` rejects (more than one `/`): an empty group/version.
    let (group, version) = match api_version.matches('/').count() {
        0 => ("", api_version),
        1 => api_version.split_once('/').unwrap_or_default(),
        _ => ("", ""),
    };
    Some(format!(
        "expected webhook response of admission.k8s.io/v1, Kind=AdmissionReview, got {group}/{version}, Kind={kind}"
    ))
}

/// Port of `VerifyAdmissionResponse` for a v1 review
/// (staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/request/admissionreview.go:56-100)
/// (the `PatchType` switch of `callAttrMutatingHook`, mutating/dispatcher.go:
/// 352-365, runs later: see [`check_patch_type`]). A failed check is an `ErrCallingWebhook`
/// (`failed calling webhook "<name>": ...`), so the failure policy applies.
fn verify_admission_response(
    webhook_name: &str,
    request_uid: &str,
    mutating: bool,
    resp: &AdmissionReviewResponse,
) -> std::result::Result<(), String> {
    let calling = |reason: String| format!("failed calling webhook \"{webhook_name}\": {reason}");
    if resp.uid != request_uid {
        return Err(calling(format!(
            "expected response.uid={request_uid:?}, got {:?}",
            resp.uid
        )));
    }
    let has_patch = resp.patch.as_deref().is_some_and(|p| !p.is_empty());
    if mutating {
        if has_patch && resp.patch_type.is_none() {
            return Err(calling(
                "webhook returned response.patch but not response.patchType".into(),
            ));
        }
        if !has_patch && resp.patch_type.is_some() {
            return Err(calling(
                "webhook returned response.patchType but not response.patch".into(),
            ));
        }
        if let Some(pt) = resp.patch_type.as_deref() {
            if pt.is_empty() {
                return Err(calling(format!(
                    "webhook returned invalid response.patchType of {pt:?}"
                )));
            }
        }
    } else {
        if has_patch {
            return Err(calling(
                "validating webhook may not return response.patch".into(),
            ));
        }
        if resp.patch_type.is_some() {
            return Err(calling(
                "validating webhook may not return response.patchType".into(),
            ));
        }
    }
    Ok(())
}

/// The `PatchType` switch of `callAttrMutatingHook`
/// (mutating/dispatcher.go:352-365): only reached for an allowed response
/// whose patch decoded to at least one operation (:331-350), so a denied
/// response or an empty patch never fails on its patch type.
fn check_patch_type(
    webhook_name: &str,
    patch_type: Option<&str>,
) -> std::result::Result<(), String> {
    match patch_type {
        Some("JSONPatch") => Ok(()),
        other => Err(format!(
            "failed calling webhook \"{webhook_name}\": unsupported patch type {:?}",
            other.unwrap_or_default()
        )),
    }
}

/// Whether the review sent to the webhook was negotiated as v1beta1
/// (`CreateAdmissionObjects`, admissionreview.go:134-152).
fn is_v1beta1(review: &std::result::Result<AdmissionReview, String>) -> bool {
    review
        .as_ref()
        .is_ok_and(|r| r.api_version == "admission.k8s.io/v1beta1")
}

/// The `CallFailure` of a response that fails [`verify_admission_response`].
///
/// A v1beta1 response takes the `*admissionv1beta1.AdmissionReview` case of
/// `VerifyAdmissionResponse` (admissionreview.go:99-125): the response GVK,
/// `response.uid` and the patch/patchType pairing are not verified; a
/// mutating webhook's patch is taken as is and, when present, its type is
/// pinned to `JSONPatch`; a validating webhook's patch is dropped.
fn verify_call_result(
    webhook_name: &str,
    request_uid: &str,
    mutating: bool,
    v1beta1: bool,
    result: std::result::Result<AdmissionReviewResponse, CallFailure>,
) -> std::result::Result<AdmissionReviewResponse, CallFailure> {
    let mut resp = result?;
    if v1beta1 {
        if mutating && resp.patch.as_deref().is_some_and(|p| !p.is_empty()) {
            resp.patch_type = Some("JSONPatch".to_string());
        } else {
            resp.patch_type = None;
            if !mutating {
                resp.patch = None;
            }
        }
        return Ok(resp);
    }
    verify_admission_response(webhook_name, request_uid, mutating, &resp)
        .map_err(|e| CallFailure::from(kubernetes_rs_common::Error::Internal(e)))?;
    Ok(resp)
}

#[derive(Debug)]
struct CallFailure {
    error: kubernetes_rs_common::Error,
    /// `int(err.Status.ErrStatus.Code)`, for the metrics.
    code: i32,
    /// `errors.Is(err.Reason, context.Canceled)`: the request, not the
    /// webhook, ended the call.
    canceled: bool,
}

impl From<kubernetes_rs_common::Error> for CallFailure {
    fn from(error: kubernetes_rs_common::Error) -> Self {
        Self {
            error,
            code: 503,
            canceled: false,
        }
    }
}

/// The metrics one webhook call reports, as the dispatchers' `switch err.(type)`
/// does (validating/dispatcher.go:176-196, mutating/dispatcher.go:170-191,
/// :203-215): an `ErrCallingWebhook` is rejected unless the policy is Ignore
/// (which fails open instead), an `ErrWebhookRejection` is a `no_error`
/// rejection with the webhook's status code (`ToStatusErr` makes it at least
/// 400, errors/statuserror.go:31-34), and success is a 200.
fn observe_webhook_call(
    name: &str,
    operation: &Operation,
    step_type: &str,
    elapsed: Duration,
    result: &std::result::Result<AdmissionReviewResponse, CallFailure>,
    ignore_client_call_failures: bool,
) {
    use admission_metrics::{
        observe_webhook, observe_webhook_fail_open, observe_webhook_rejection,
        WebhookRejectionErrorType,
    };
    let op = admission_metrics::operation_label(operation);
    match result {
        Err(f) => {
            let rejected = !ignore_client_call_failures;
            // "Ignore context cancelled from webhook metrics"
            // (validating/dispatcher.go:179-182, mutating/dispatcher.go:174-177).
            if rejected && !f.canceled {
                observe_webhook_rejection(
                    name,
                    step_type,
                    op,
                    WebhookRejectionErrorType::CallingWebhookError,
                    f.code,
                );
            }
            observe_webhook(name, elapsed, rejected, operation, step_type, f.code);
            // A cancelled call is not a fail-open
            // (validating/dispatcher.go:201-204, mutating/dispatcher.go:206-209).
            if ignore_client_call_failures && !f.canceled {
                observe_webhook_fail_open(name, step_type);
            }
        }
        Ok(response) if !response.allowed => {
            let code = response
                .status
                .as_ref()
                .and_then(|s| s.code)
                .unwrap_or(0)
                .max(400);
            observe_webhook_rejection(
                name,
                step_type,
                op,
                WebhookRejectionErrorType::NoError,
                code,
            );
            observe_webhook(name, elapsed, true, operation, step_type, code);
        }
        Ok(_) => observe_webhook(name, elapsed, false, operation, step_type, 200),
    }
}

/// The metrics of a mutating webhook whose response patch failed
/// (mutating/dispatcher.go:327-358): an undecodable patch is an
/// `ErrCallingWebhook` with `NewServiceUnavailable` (503), one that does not
/// apply a `NewInternalError`, which the dispatcher's `default` arm counts as
/// an `apiserver_internal_error` with code 0.
fn observe_webhook_patch_failure(
    name: &str,
    operation: &Operation,
    elapsed: Duration,
    calling_webhook_code: Option<i32>,
    ignore_client_call_failures: bool,
) {
    use admission_metrics::{
        observe_webhook, observe_webhook_rejection, WebhookRejectionErrorType, STEP_ADMIT,
    };
    let op = admission_metrics::operation_label(operation);
    if let Some(code) = calling_webhook_code {
        let rejected = !ignore_client_call_failures;
        if rejected {
            observe_webhook_rejection(
                name,
                STEP_ADMIT,
                op,
                WebhookRejectionErrorType::CallingWebhookError,
                code,
            );
        }
        observe_webhook(name, elapsed, rejected, operation, STEP_ADMIT, code);
    } else {
        observe_webhook_internal_error(name, operation, STEP_ADMIT, elapsed);
    }
}

/// The dispatchers' `default` arm (validating/dispatcher.go:189-193,
/// mutating/dispatcher.go:184-188): any error that is neither
/// `ErrCallingWebhook` nor `ErrWebhookRejection` -- among them the
/// `NewDryRunUnsupportedErr` a webhook with side effects raises for a dry-run
/// request (errors/statuserror.go:62-65) -- is rejected as an
/// `apiserver_internal_error` with code 0.
fn observe_webhook_internal_error(
    name: &str,
    operation: &Operation,
    step_type: &str,
    elapsed: Duration,
) {
    admission_metrics::observe_webhook_rejection(
        name,
        step_type,
        admission_metrics::operation_label(operation),
        admission_metrics::WebhookRejectionErrorType::ApiServerInternalError,
        0,
    );
    admission_metrics::observe_webhook(name, elapsed, true, operation, step_type, 0);
}

/// A validating webhook call that panicked: `HandleCrash`'s handler
/// (validating/dispatcher.go:142-163) fails open under `failurePolicy: Ignore`
/// and counts `ObserveWebhookFailOpen`; otherwise the request fails with
/// `NewInternalError("ValidatingAdmissionWebhook/<name> has panicked: <r>")`.
fn validating_task_panic(name: &str, policy: &FailurePolicy, idx: usize, r: &str) -> Result<()> {
    if matches!(policy, FailurePolicy::Ignore) {
        warn!("Panic calling webhook, failing open {}: {}", name, r);
        admission_metrics::observe_webhook_fail_open(
            name,
            admission_metrics::STEP_VALIDATING_WEBHOOK,
        );
        // validating/dispatcher.go:152-155
        side_effects::add_raw_audit_annotation(
            format!("failed-open.validating.webhook.admission.k8s.io/round_0_index_{idx}"),
            name.to_string(),
        );
        return Ok(());
    }
    Err(kubernetes_rs_common::Error::Internal(format!(
        "ValidatingAdmissionWebhook/{name} has panicked: {r}"
    )))
}

/// `apierrors.NewTimeoutError("request did not complete within requested
/// timeout", 0)` (validating/dispatcher.go:122, mutating/dispatcher.go:219):
/// the request context is done, so there is no point in calling on.
fn request_timeout_error() -> kubernetes_rs_common::Error {
    kubernetes_rs_common::Error::Status(Box::new(kubernetes_rs_common::types::Status::failure(
        "Timeout: request did not complete within requested timeout",
        "Timeout",
        504,
    )))
}

/// Admission webhook client for calling external webhooks
pub struct AdmissionWebhookClient {}

impl AdmissionWebhookClient {
    /// Create a new admission webhook client
    pub fn new() -> Self {
        Self {}
    }

    /// Call a validating webhook
    pub async fn call_validating_webhook(
        &self,
        webhook: &ValidatingWebhook,
        request: &AdmissionReviewRequest,
    ) -> Result<AdmissionReviewResponse> {
        let url = self.build_webhook_target(&webhook.client_config)?;
        let url = WebhookTarget {
            plugin: transport::Plugin::Validating,
            ..url
        };
        let timeout = resolve_webhook_timeout(webhook.timeout_seconds);

        info!("Calling validating webhook {} at {}", webhook.name, url);

        let review = AdmissionReview::new_request(request.clone());

        match self.call_webhook(&url, &review, timeout).await {
            Ok(response) => Ok(response),
            Err(e) => {
                let failure_policy = webhook
                    .failure_policy
                    .as_ref()
                    .unwrap_or(&FailurePolicy::Fail);

                match failure_policy {
                    FailurePolicy::Ignore => {
                        warn!(
                            "Webhook {} failed but FailurePolicy is Ignore: {}",
                            webhook.name, e
                        );
                        // Allow the request despite the error
                        Ok(AdmissionReviewResponse::allow(request.uid.clone()))
                    }
                    // Upstream treats anything but `Ignore` as Fail (mutating/dispatcher.go:167).
                    FailurePolicy::Fail | FailurePolicy::Unknown(_) => {
                        error!(
                            "Webhook {} failed with FailurePolicy Fail: {}",
                            webhook.name, e
                        );
                        Err(e)
                    }
                }
            }
        }
    }

    /// Call a mutating webhook
    pub async fn call_mutating_webhook(
        &self,
        webhook: &MutatingWebhook,
        request: &AdmissionReviewRequest,
    ) -> Result<AdmissionReviewResponse> {
        let url = self.build_webhook_target(&webhook.client_config)?;
        let url = WebhookTarget {
            plugin: transport::Plugin::Mutating,
            ..url
        };
        let timeout = resolve_webhook_timeout(webhook.timeout_seconds);

        info!("Calling mutating webhook {} at {}", webhook.name, url);

        let review = AdmissionReview::new_request(request.clone());

        match self.call_webhook(&url, &review, timeout).await {
            Ok(response) => Ok(response),
            Err(e) => {
                let failure_policy = webhook
                    .failure_policy
                    .as_ref()
                    .unwrap_or(&FailurePolicy::Fail);

                match failure_policy {
                    FailurePolicy::Ignore => {
                        warn!(
                            "Webhook {} failed but FailurePolicy is Ignore: {}",
                            webhook.name, e
                        );
                        // Allow the request despite the error
                        Ok(AdmissionReviewResponse::allow(request.uid.clone()))
                    }
                    // Upstream treats anything but `Ignore` as Fail (mutating/dispatcher.go:167).
                    FailurePolicy::Fail | FailurePolicy::Unknown(_) => {
                        error!(
                            "Webhook {} failed with FailurePolicy Fail: {}",
                            webhook.name, e
                        );
                        Err(e)
                    }
                }
            }
        }
    }

    /// Internal method to call a webhook
    async fn call_webhook(
        &self,
        target: &WebhookTarget,
        review: &AdmissionReview,
        timeout: Duration,
    ) -> Result<AdmissionReviewResponse> {
        self.call_webhook_with_ca(target, review, timeout, None)
            .await
    }

    /// Call a webhook with optional CA bundle for TLS verification.
    ///
    /// The request is bounded by a tokio task-level deadline matching the webhook's
    /// `spec.timeoutSeconds` (default 10s, clamped to 1-30s per K8s v1.35). The
    /// reqwest client also enforces the same timeout internally; the tokio wrapper
    /// guards the full async call (DNS + connect + TLS + send + parse) so the
    /// request is aborted at the deadline regardless of which phase is blocking.
    async fn call_webhook_with_ca(
        &self,
        target: &WebhookTarget,
        review: &AdmissionReview,
        timeout: Duration,
        ca_bundle: Option<&[u8]>,
    ) -> Result<AdmissionReviewResponse> {
        self.call_webhook_coded(target, review, timeout, ca_bundle)
            .await
            .map_err(|f| f.error)
    }

    /// [`Self::call_webhook_with_ca`] keeping the status code upstream's
    /// `ErrCallingWebhook.Status` carries (see [`CallFailure`]).
    async fn call_webhook_coded(
        &self,
        target: &WebhookTarget,
        review: &AdmissionReview,
        timeout: Duration,
        ca_bundle: Option<&[u8]>,
    ) -> std::result::Result<AdmissionReviewResponse, CallFailure> {
        self.call_webhook_cancellable(target, review, timeout, ca_bundle, None)
            .await
    }

    /// [`Self::call_webhook_coded`] that ends with a `context.Canceled`
    /// [`CallFailure`] when `cancellation` trips first.
    async fn call_webhook_cancellable(
        &self,
        target: &WebhookTarget,
        review: &AdmissionReview,
        timeout: Duration,
        ca_bundle: Option<&[u8]>,
        cancellation: Option<RequestCancellation>,
    ) -> std::result::Result<AdmissionReviewResponse, CallFailure> {
        let Some(cancellation) = cancellation else {
            return self
                .call_webhook_coded_uncancellable(target, review, timeout, ca_bundle)
                .await;
        };
        tokio::select! {
            result = self.call_webhook_coded_uncancellable(target, review, timeout, ca_bundle) => result,
            // `<-ctx.Done()`: a cancel or the request deadline. Only
            // `context.Canceled` is kept out of the metrics.
            reason = cancellation.done() => Err(CallFailure {
                error: kubernetes_rs_common::Error::Internal(format!(
                    "failed to call webhook: {} querying {}?timeout={}s",
                    reason,
                    target.url,
                    timeout.as_secs()
                )),
                code: 503,
                canceled: reason == cancellation::ContextError::Canceled,
            }),
        }
    }

    async fn call_webhook_coded_uncancellable(
        &self,
        target: &WebhookTarget,
        review: &AdmissionReview,
        timeout: Duration,
        ca_bundle: Option<&[u8]>,
    ) -> std::result::Result<AdmissionReviewResponse, CallFailure> {
        // Outer tokio deadline mirrors K8s admissionContext.WithTimeout — if the
        // entire call exceeds the budget, the future is dropped/aborted.
        // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/generic/webhook.go
        match tokio::time::timeout(
            timeout,
            self.call_webhook_inner(target, review, timeout, ca_bundle),
        )
        .await
        {
            Ok(result) => result,
            // What upstream's "should honor timeout" test actually checks
            // (`test/e2e/apimachinery/webhook.go:2480-2494`,
            // `testSlowWebhookTimeoutFailEarly`):
            //
            //     isTimeoutError := strings.Contains(err.Error(), `context deadline exceeded`) ||
            //                       strings.Contains(err.Error(), `timeout`)
            //     isErrorQueryingWebhook := strings.Contains(err.Error(), `/always-allow-delay-5s?timeout=1s`)
            //
            // — a timeout phrase, plus the queried endpoint including its
            // `?timeout={n}s` query. The string "HTTP/dial timeout" appears in
            // that function only inside `framework.Failf`, the message printed
            // when the assertion *fails*; upstream never emits it and never
            // matches on it. It used to be spliced into this error on the
            // strength of that misreading.
            Err(_elapsed) => Err(kubernetes_rs_common::Error::Internal(format!(
                "failed to call webhook: context deadline exceeded querying {}?timeout={}s",
                target.url,
                timeout.as_secs()
            ))
            .into()),
        }
    }

    async fn call_webhook_inner(
        &self,
        target: &WebhookTarget,
        review: &AdmissionReview,
        timeout: Duration,
        ca_bundle: Option<&[u8]>,
    ) -> std::result::Result<AdmissionReviewResponse, CallFailure> {
        // K8s appends ?timeout={seconds}s to the webhook URL so the backend
        // knows how long it has. Tests check for this in error messages.
        // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/request/admissionreview.go
        let url_with_timeout = format!("{}?timeout={}s", target.url, timeout.as_secs());
        let url = &url_with_timeout;
        let request_target = WebhookTarget {
            url: url_with_timeout.clone(),
            ..target.clone()
        };
        let body = serde_json::to_vec(review).map_err(|e| {
            kubernetes_rs_common::Error::Internal(format!("failed to encode webhook request: {e}"))
        })?;

        // `AuthenticationInfoResolver.ClientConfigFor(Service)`
        // (util/webhook/client.go `HookClient` -> `hookClientConfig`).
        // A resolver error is `ErrCallingWebhook` "could not get REST client"
        // (a 500), so failurePolicy applies; it never degrades to anonymous.
        let credentials = auth_info::credentials_for_cluster(
            target.plugin,
            &target.credentials_key(),
            &target.exec_cluster(ca_bundle),
        )
        .map_err(|e| CallFailure {
            error: kubernetes_rs_common::Error::Internal(format!("could not get REST client: {e}")),
            code: 500,
            canceled: false,
        })?;
        let response = transport::transport()
            .post_json(transport::WebhookHttpRequest {
                target: &request_target,
                body,
                timeout,
                ca_bundle,
                credentials: &credentials,
            })
            .await
            .map_err(|e| {
                let cause_str = e.causes.join(": ");
                let detail = if e.connect {
                    "connection refused/failed"
                } else if e.timeout {
                    "timeout"
                } else {
                    "unknown"
                };
                let cause_chain = if e.causes.is_empty() {
                    String::new()
                } else {
                    format!(" causes=[{}]", e.causes.join(" -> "))
                };
                error!(
                    "Webhook call to {} failed: {} ({}){}",
                    url, e.message, detail, cause_chain
                );
                // Go's context timeout produces "context deadline exceeded", which is one of the
                // two phrases upstream's timeout test accepts
                // (`webhook.go:2488`). Reqwest produces "operation timed out" for
                // read timeouts and "deadline has elapsed" for connect timeouts, so
                // normalize to carry "context deadline exceeded".
                let normalized_causes = if e.timeout || cause_str.contains("timed out") {
                    if cause_str.contains("deadline") {
                        cause_str
                    } else {
                        format!("{}: context deadline exceeded", cause_str)
                    }
                } else {
                    cause_str
                };
                // `url` here is url_with_timeout (carries `?timeout={n}s`). Naming it
                // in the error is what upstream's timeout test matches on — the
                // queried endpoint, e.g. `/always-allow-delay-5s?timeout=1s`
                // (`webhook.go:2489`).
                let full_error = if e.causes.is_empty() && !e.timeout {
                    format!("failed to call webhook: {} querying {}", e.message, url)
                } else if e.causes.is_empty() {
                    format!(
                        "failed to call webhook: {}: context deadline exceeded querying {}",
                        e.message, url
                    )
                } else {
                    format!(
                        "failed to call webhook: {} ({}) querying {}",
                        e.message, normalized_causes, url
                    )
                };
                kubernetes_rs_common::Error::Internal(full_error)
            })?;

        credentials.on_unauthorized(response.status);
        if !(200..300).contains(&response.status) {
            // client-go turns a non-2xx response into a `StatusError` with the
            // HTTP code, which `ErrCallingWebhook.Status` keeps
            // (validating/dispatcher.go:281-285).
            return Err(CallFailure {
                code: i32::from(response.status),
                error: kubernetes_rs_common::Error::Network(format!(
                    "Webhook returned status: {}",
                    response.status
                )),
                canceled: false,
            });
        }

        let body_bytes = response.body;

        // Log raw response for diagnostics
        tracing::info!(
            "Webhook raw response ({} bytes): {}",
            body_bytes.len(),
            String::from_utf8_lossy(&body_bytes[..body_bytes.len().min(300)])
        );

        // Reject empty responses — the webhook pod may have terminated mid-response
        if body_bytes.is_empty() {
            return Err(kubernetes_rs_common::Error::Network(
                "Webhook returned empty response body".to_string(),
            )
            .into());
        }

        // Try parsing as AdmissionReview first, fall back to parsing as raw Value
        // to extract the response even if there are unknown fields
        let review_response: AdmissionReview = match serde_json::from_slice(&body_bytes) {
            Ok(r) => r,
            Err(e) => {
                // Try parsing as raw JSON and extract the response field
                tracing::warn!(
                    "Webhook response strict parse failed ({}), trying lenient parse. Body: {}",
                    e,
                    String::from_utf8_lossy(&body_bytes[..body_bytes.len().min(500)])
                );
                let value: serde_json::Value =
                    serde_json::from_slice(&body_bytes).map_err(|e2| {
                        kubernetes_rs_common::Error::Network(format!(
                            "Failed to parse webhook response as JSON: {}",
                            e2
                        ))
                    })?;
                // Build AdmissionReview from raw value
                let api_version = value
                    .get("apiVersion")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let kind = value
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let response_val = value.get("response");
                let resp = response_val
                    .map(|v| serde_json::from_value::<AdmissionReviewResponse>(v.clone()))
                    .transpose()
                    .map_err(|e| {
                        kubernetes_rs_common::Error::Network(format!(
                            "Failed to parse webhook response.response: {}",
                            e
                        ))
                    })?;
                AdmissionReview {
                    api_version,
                    kind,
                    request: None,
                    response: resp,
                }
            }
        };

        // request/admissionreview.go:46-62 `VerifyAdmissionResponse`: a v1
        // response must be an admission.k8s.io/v1 AdmissionReview. The GVK
        // was not verified in v1beta1 handling (:99), so a webhook negotiated
        // as v1beta1 may answer with any.
        if review.api_version == "admission.k8s.io/v1" {
            if let Some(got) =
                response_gvk_mismatch(&review_response.api_version, &review_response.kind)
            {
                return Err(kubernetes_rs_common::Error::Network(got).into());
            }
        }

        review_response.response.ok_or_else(|| {
            kubernetes_rs_common::Error::Network(
                "Webhook response missing response field".to_string(),
            )
            .into()
        })
    }

    /// `hookClientConfig` (staging/src/k8s.io/apiserver/pkg/util/webhook/client.go):
    /// a `service` is checked first and reached at
    /// `https://<name>.<namespace>.svc:<port><path>` (port 443 when unset or 0);
    /// otherwise the `url` is used as given.
    pub fn build_webhook_target(&self, config: &WebhookClientConfig) -> Result<WebhookTarget> {
        if let Some(ref service) = config.service {
            let port = match service.port {
                None | Some(0) => 443,
                Some(p) => p,
            };
            let service = ServiceRef {
                namespace: service.namespace.clone(),
                name: service.name.clone(),
                port,
            };
            let path = config
                .service
                .as_ref()
                .and_then(|s| s.path.as_deref())
                .unwrap_or("/");
            return Ok(WebhookTarget {
                url: format!("https://{}{}", service.host_port(), path),
                service: Some(service),
                dial: Dial::Default,
                plugin: transport::Plugin::None,
            });
        }

        if let Some(ref url) = config.url {
            return Ok(WebhookTarget::from_url(url.clone()));
        }

        Err(kubernetes_rs_common::Error::InvalidResource(
            "Webhook client config must specify either url or service".to_string(),
        ))
    }

    /// The `rest.Config.Dial` of a service webhook (client.go:196-212): the
    /// service address is swapped for what `ServiceResolver.ResolveEndpoint`
    /// returns, and its error is the dial error.
    pub async fn resolve_webhook_target<S2: Storage>(
        mut target: WebhookTarget,
        storage: &Arc<S2>,
    ) -> WebhookTarget {
        if let Some(svc) = &target.service {
            target.dial = match service_resolver::service_resolver()
                .resolve_endpoint(storage, &svc.namespace, &svc.name, svc.port)
                .await
            {
                Ok((host, port)) => Dial::Resolved(if host.contains(':') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                }),
                Err(e) => Dial::Failed(e),
            };
        }
        target
    }
}

impl Default for AdmissionWebhookClient {
    fn default() -> Self {
        Self::new()
    }
}

/// Admission webhook manager that maintains webhook configurations and calls them
pub struct AdmissionWebhookManager<S: Storage> {
    storage: Arc<S>,
    client: AdmissionWebhookClient,
    /// Overrides the process-wide [`equivalent::equivalence_provider`]
    /// (test isolation).
    equivalence: Option<Arc<dyn equivalent::EquivalenceProvider>>,
    config_cache: Arc<ConfigCache>,
    /// `GetObjectDefaulter()` for the built-in kinds, run on the object after
    /// each applied patch (dispatcher.go:390).
    post_patch_defaulter: Option<post_patch_defaulting::SharedPostPatchDefaulter>,
}

/// Watch-backed cache of the raw webhook configurations, per storage prefix.
///
/// Upstream reads configurations from an informer
/// (`configuration/validating_webhook_manager.go`,
/// `mutating_webhook_manager.go`: `NewValidatingWebhookConfigurationManager`
/// over `generic.NewConfigurationManager`); a request never lists the store.
/// A watch started before the list invalidates the entry on every event; a
/// generation counter drops a list that raced with an event, and a dead
/// watch drops the entry so the next request re-lists and restarts it.
#[derive(Default)]
struct ConfigCache {
    entries: std::sync::Mutex<std::collections::HashMap<String, CacheEntry>>,
    /// Per-prefix watch-start reservation: held across `storage.watch().await`
    /// so concurrent cold-cache requests share one startup (an informer is
    /// likewise started once and shared by every reader).
    start_locks: std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Watches successfully established (test observability).
    #[cfg(test)]
    watches_started: std::sync::atomic::AtomicUsize,
    /// Make the next `storage.watch` attempt fail (test only).
    #[cfg(test)]
    fail_next_watch: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct CacheEntry {
    generation: u64,
    watching: bool,
    items: Option<Arc<Vec<Value>>>,
}

impl ConfigCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, CacheEntry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn is_watching(&self, prefix: &str) -> bool {
        self.lock().get(prefix).is_some_and(|e| e.watching)
    }

    fn start_lock(&self, prefix: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.start_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(prefix.to_string())
            .or_default()
            .clone()
    }

    /// An event (or the end of the watch) was seen for `prefix`.
    fn invalidate(&self, prefix: &str, watch_ended: bool) {
        let mut g = self.lock();
        let e = g.entry(prefix.to_string()).or_default();
        e.generation += 1;
        e.items = None;
        if watch_ended {
            e.watching = false;
        }
    }
}

impl<S: Storage> AdmissionWebhookManager<S> {
    /// Use this equivalence provider instead of the process-wide one.
    pub fn with_equivalence_provider(
        mut self,
        p: Arc<dyn equivalent::EquivalenceProvider>,
    ) -> Self {
        self.equivalence = Some(p);
        self
    }

    /// Default a patched built-in object with `d` (dispatcher.go:390).
    pub fn with_post_patch_defaulter(
        mut self,
        d: post_patch_defaulting::SharedPostPatchDefaulter,
    ) -> Self {
        self.post_patch_defaulter = Some(d);
        self
    }

    fn equivalence(&self) -> Option<Arc<dyn equivalent::EquivalenceProvider>> {
        self.equivalence
            .clone()
            .or_else(|| equivalent::equivalence_provider().cloned())
    }

    /// Create a new admission webhook manager
    pub fn new(storage: Arc<S>) -> Self {
        // metrics.go:260-268 registers the families at package init.
        admission_metrics::register_all();
        Self {
            storage,
            client: AdmissionWebhookClient::new(),
            equivalence: None,
            config_cache: Arc::new(ConfigCache::default()),
            post_patch_defaulter: None,
        }
    }

    /// Run validating webhooks for an admission request.
    ///
    /// K8s calls all matching validating webhooks in parallel (goroutines) and
    /// collects errors. This matches that architecture using tokio::spawn.
    /// See: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go
    #[allow(clippy::too_many_arguments)]
    pub async fn run_validating_webhooks(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
        name: &str,
        object: Option<Value>,
        old_object: Option<Value>,
        user_info: &UserInfo,
    ) -> Result<AdmissionResponse> {
        self.run_validating_webhooks_with_dryrun(
            operation, gvk, gvr, namespace, name, object, old_object, user_info, false,
        )
        .await
    }

    /// The ValidatingAdmissionWebhook plugin's `Validate`, timed as
    /// `WithControllerMetrics(plugin, "ValidatingAdmissionWebhook")`
    /// (admission/metrics/metrics.go:63-66, :102-113): `rejected` is
    /// `err != nil`, a denial being the error the plugin returns.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_validating_webhooks_with_dryrun(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
        name: &str,
        object: Option<Value>,
        old_object: Option<Value>,
        user_info: &UserInfo,
        dry_run: bool,
    ) -> Result<AdmissionResponse> {
        let start = std::time::Instant::now();
        let result = self
            .validate_webhooks_dryrun(
                operation, gvk, gvr, namespace, name, object, old_object, user_info, dry_run,
            )
            .await;
        admission_metrics::observe_admission_controller(
            start.elapsed(),
            matches!(result, Err(_) | Ok(AdmissionResponse::Deny(_))),
            operation,
            admission_metrics::STEP_VALIDATE,
            "ValidatingAdmissionWebhook",
        );
        result
    }

    /// Run validating webhooks honoring the request's dry-run state.
    ///
    /// When `dry_run=true`:
    /// - Webhooks with `sideEffects` of `Some` or `Unknown` are rejected: K8s
    ///   refuses to admit dry-run requests through webhooks that may have side
    ///   effects (apiserver returns an error, fail-closed).
    ///   K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go
    /// - The `dryRun: true` field is set on the `AdmissionReviewRequest` so the
    ///   webhook can short-circuit side-effects on its end.
    #[allow(clippy::too_many_arguments)]
    async fn validate_webhooks_dryrun(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
        name: &str,
        object: Option<Value>,
        old_object: Option<Value>,
        user_info: &UserInfo,
        dry_run: bool,
    ) -> Result<AdmissionResponse> {
        // K8s exempts webhook configuration objects from admission webhooks.
        // Webhooks must not be able to mutate or prevent deletion of webhook
        // configuration objects, otherwise a broken webhook could lock the cluster.
        // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/rules/rules.go
        if crate::webhook_match::is_exempt_admission_configuration_resource(gvk) {
            return Ok(AdmissionResponse::Allow);
        }

        // Load all ValidatingWebhookConfigurations
        let configs: Vec<ValidatingWebhookConfiguration> = self
            .list_webhook_configurations("/registry/validatingwebhookconfigurations/", |v| {
                serde_json::from_value::<ValidatingWebhookConfiguration>(v)
            })
            .await?;

        // Phase 1: Collect all matching webhooks with their resolved URLs and configs.
        // This is the "ShouldCallHook" phase in K8s.
        struct WebhookInvocation {
            webhook_name: String,
            resolved_url: WebhookTarget,
            timeout: Duration,
            ca_bundle: Option<String>,
            failure_policy: FailurePolicy,
            request: AdmissionReviewRequest,
            /// Position in `relevantHooks` (validating/dispatcher.go:96-106,
            /// the `idx` of :112): a hook failing open on its REST client
            /// still holds its slot.
            index: usize,
            review_versions: Vec<String>,
        }

        let mut invocations = Vec::new();
        let mut relevant_hooks = 0usize;
        // `EquivalentResourcesFor` for this request, resolved once, and the
        // `VersionedAttribute` conversions per matched kind.
        let mut equivalents_cache: Option<Vec<(GroupVersionResource, GroupVersionKind)>> = None;
        let mut converted_cache: std::collections::HashMap<String, (Option<Value>, Option<Value>)> =
            std::collections::HashMap::new();

        for config in configs {
            if let Some(webhooks) = &config.webhooks {
                for webhook in webhooks {
                    // Check if this webhook applies to this request.
                    // `ShouldCallHook` (generic/webhook.go:156): exact match,
                    // else matchPolicy Equivalent through the other served
                    // versions. The equivalents are resolved below, after the
                    // namespace/object selectors, as upstream orders them.
                    let mut needs_equivalent = false;
                    if !self.webhook_matches(&webhook.rules, operation, gvk, gvr, namespace) {
                        if self.equivalence().is_none()
                            || !equivalent::policy_is_equivalent(webhook.match_policy.as_ref())
                        {
                            continue;
                        }
                        needs_equivalent = true;
                    }

                    // `ShouldCallHook` (generic/webhook.go:157-167): a selector
                    // that does not match skips the webhook; a selector ERROR is
                    // retained (`matchNsErr`, then `matchObjErr`) and only returned
                    // once a rule (exact or equivalent) has matched (:213-221).
                    let mut selector_err: Option<kubernetes_rs_common::Error> = None;

                    // Check namespaceSelector
                    if let Some(ref ns_selector) = webhook.namespace_selector {
                        if let Some(ns_name) =
                            namespace_selector_target(ns_selector, namespace, name, gvr)
                        {
                            // namespace/matcher.go `MatchNamespaceSelector`: a lookup error is
                            // an error (404 / internal), never swallowed into "no labels".
                            let ns_labels = match self
                                .namespace_selector_labels(operation, gvr, ns_name, object.as_ref())
                                .await
                            {
                                Ok(l) => Some(l),
                                Err(e) => {
                                    selector_err = Some(e);
                                    None
                                }
                            };
                            if let Some(ns_labels) = ns_labels {
                                let matches =
                                    if let Some(ref match_labels) = ns_selector.match_labels {
                                        match_labels
                                            .iter()
                                            .all(|(k, v)| ns_labels.get(k) == Some(v))
                                    } else {
                                        true
                                    };
                                let expr_matches = ns_selector
                                .match_expressions
                                .as_ref()
                                .map(|exprs| {
                                    exprs.iter().all(|expr| {
                                        let val = ns_labels.get(&expr.key);
                                        {
                                            use kubernetes_rs_common::resources::admission_webhook::LabelSelectorOperator;
                                            match &expr.operator {
                                                LabelSelectorOperator::In => expr
                                                    .values
                                                    .as_ref()
                                                    .map(|vs| {
                                                        val.map(|v| vs.contains(v)).unwrap_or(false)
                                                    })
                                                    .unwrap_or(false),
                                                LabelSelectorOperator::NotIn => expr
                                                    .values
                                                    .as_ref()
                                                    .map(|vs| {
                                                        val.map(|v| !vs.contains(v)).unwrap_or(true)
                                                    })
                                                    .unwrap_or(true),
                                                LabelSelectorOperator::Exists => val.is_some(),
                                                LabelSelectorOperator::DoesNotExist => val.is_none(),
                                                // An absent `operator`.
                                                // `LabelSelectorAsSelector`
                                                // fails on it upstream
                                                // ("%q is not a valid label
                                                // selector operator",
                                                // apimachinery/pkg/apis/meta/v1/helpers.go:63),
                                                // so the selector matches
                                                // nothing rather than
                                                // everything. Validation
                                                // rejects such a webhook at
                                                // create, so this is
                                                // unreachable for an object
                                                // written through the API.
                                                LabelSelectorOperator::Unspecified => false,
                                            }
                                        }
                                    })
                                })
                                .unwrap_or(true);

                                if !matches || !expr_matches {
                                    debug!(
                                    "Skipping webhook {} — namespace {} doesn't match namespaceSelector",
                                    webhook.name, ns_name
                                );
                                    continue;
                                }
                            }
                        }
                    }

                    // Check objectSelector
                    if webhook.object_selector.is_some() {
                        // predicates/object/matcher.go `MatchObjectSelector`:
                        // new OR old object, full LabelSelectorAsSelector.
                        let selector_json = webhook
                            .object_selector
                            .as_ref()
                            .and_then(|s| serde_json::to_value(s).ok());
                        match crate::webhook_match::match_object_selector(
                            selector_json.as_ref(),
                            object.as_ref(),
                            old_object.as_ref(),
                        ) {
                            Ok(true) => {}
                            Ok(false) => {
                                debug!(
                                    "Skipping webhook {} — object labels don't match objectSelector",
                                    webhook.name
                                );
                                continue;
                            }
                            Err(e) => {
                                // `matchObjErr`: after `matchNsErr`, which wins.
                                if selector_err.is_none() {
                                    selector_err =
                                        Some(kubernetes_rs_common::Error::Internal(format!(
                                            "webhook {} has an invalid objectSelector: {e}",
                                            webhook.name
                                        )));
                                }
                            }
                        }
                    }

                    // The exact rule match was found before the selectors ran
                    // (generic/webhook.go:213-221): return the retained error.
                    if !needs_equivalent {
                        if let Some(e) = selector_err.take() {
                            return Err(e);
                        }
                    }

                    // generic/webhook.go:182-211: with no exact rule match and
                    // matchPolicy Equivalent, try the equivalent resources. A
                    // failed lookup is an internal error, not "no match".
                    let mut equivalent_match: Option<equivalent::EquivalentMatch> = None;
                    if needs_equivalent {
                        let Some(provider) = self.equivalence() else {
                            continue;
                        };
                        if equivalents_cache.is_none() {
                            let found = provider
                                .equivalents(
                                    &equivalent::base_resource(gvr),
                                    gvr.resource.split_once('/').map_or("", |(_, s)| s),
                                )
                                .await
                                .map_err(|e| {
                                    kubernetes_rs_common::Error::Internal(format!(
                                        "unable to determine equivalent resources of {}: {e}",
                                        gvr.resource
                                    ))
                                })?;
                            equivalents_cache = Some(found);
                        }
                        equivalent_match = equivalent::match_equivalent(
                            equivalents_cache.as_deref().unwrap_or_default(),
                            &webhook.rules,
                            webhook.match_policy.as_ref(),
                            operation,
                            gvr,
                            namespace,
                        );
                        if equivalent_match.is_none() {
                            // No rule matched: the retained selector error is
                            // dropped (webhook.go:213-215).
                            continue;
                        }
                        if let Some(e) = selector_err.take() {
                            return Err(e);
                        }
                    }

                    // `VersionedAttribute(invocation.Kind)` (generic/webhook.go:224,
                    // validating/dispatcher.go:104-108): the objects are converted
                    // to the matched version BEFORE matchConditions run, and a
                    // conversion failure is `NewInternalError` returned from the
                    // dispatch, whatever the webhook's failurePolicy. Cached per
                    // kind (`versionedAttributeAccessor.versionedAttrs`).
                    let (eff_gvk, eff_object, eff_old_object) = match &equivalent_match {
                        None => (gvk.clone(), object.clone(), old_object.clone()),
                        Some(eq) => {
                            let key =
                                format!("{}/{}/{}", eq.gvk.group, eq.gvk.version, eq.gvk.kind);
                            if !converted_cache.contains_key(&key) {
                                let Some(p) = self.equivalence() else {
                                    continue;
                                };
                                let mut out = Vec::new();
                                for o in [object.as_ref(), old_object.as_ref()] {
                                    out.push(match o {
                                        None => None,
                                        Some(v) => Some(
                                            p.convert(v.clone(), &eq.gvk).await.map_err(|e| {
                                                kubernetes_rs_common::Error::Internal(format!(
                                                    "unable to convert to {}/{}, Kind={}: {e}",
                                                    eq.gvk.group, eq.gvk.version, eq.gvk.kind
                                                ))
                                            })?,
                                        ),
                                    });
                                }
                                let old = out.pop().flatten();
                                let new = out.pop().flatten();
                                converted_cache.insert(key.clone(), (new, old));
                            }
                            let (n, o) = converted_cache[&key].clone();
                            (eq.gvk.clone(), n, o)
                        }
                    };

                    // Evaluate matchConditions (CEL expressions) for validating webhooks.
                    // Source of truth: `crate::cel_evaluators::MatchConditionEvaluator`.
                    if let Some(ref conditions) = webhook.match_conditions {
                        if !conditions.is_empty() {
                            let request = build_admission_request_for_match(
                                operation,
                                &eff_gvk,
                                namespace,
                                name,
                                eff_object.as_ref(),
                                eff_old_object.as_ref(),
                                Some(user_info),
                            );
                            // webhook/generic/webhook.go:224-240 `ShouldCallHook` over
                            // matchconditions/matcher.go `Match`.
                            match crate::webhook_match::match_webhook_conditions(
                                &webhook.name,
                                crate::admission_metrics::STEP_VALIDATE,
                                conditions,
                                webhook.failure_policy.as_ref(),
                                &request,
                            ) {
                                crate::webhook_match::WebhookMatch::Matches => {}
                                crate::webhook_match::WebhookMatch::Excluded => {
                                    debug!(
                                        "Skipping validating webhook {} — matchConditions not met for {}/{}",
                                        webhook.name,
                                        namespace.unwrap_or(""),
                                        name
                                    );
                                    continue;
                                }
                                crate::webhook_match::WebhookMatch::Forbidden(msg) => {
                                    warn!(
                                        "Failed evaluating match conditions, failing closed {}: {}",
                                        webhook.name, msg
                                    );
                                    return Err(kubernetes_rs_common::Error::Forbidden(
                                        crate::webhook_match::forbidden_message(
                                            &gvr.group,
                                            &gvr.resource,
                                            name,
                                            &msg,
                                        ),
                                    ));
                                }
                            }
                        }
                    }

                    // Enforce SideEffects policy for dry-run requests.
                    // K8s rejects dry-run requests through webhooks with sideEffects=Some or Unknown.
                    // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go
                    if dry_run
                        && matches!(
                            webhook.side_effects,
                            SideEffectClass::Some | SideEffectClass::Unknown
                        )
                    {
                        observe_webhook_internal_error(
                            &webhook.name,
                            operation,
                            admission_metrics::STEP_VALIDATING_WEBHOOK,
                            Duration::ZERO,
                        );
                        return Ok(AdmissionResponse::Deny(format!(
                            "admission webhook {:?} does not support dry run",
                            webhook.name
                        )));
                    }

                    // Resolve webhook URL and build invocation
                    // `GetRESTClient` failing is an `ErrCallingWebhook` carrying
                    // `NewInternalError` (500), so failurePolicy applies
                    // (validating/dispatcher.go:263-266,
                    // mutating/dispatcher.go:262-265).
                    let raw_url = match self
                        .client
                        .build_webhook_target(&webhook.client_config)
                        .map(|t| WebhookTarget {
                            plugin: transport::Plugin::Validating,
                            ..t
                        }) {
                        Ok(u) => u,
                        Err(e) => {
                            let ignore =
                                matches!(webhook.failure_policy, Some(FailurePolicy::Ignore));
                            observe_webhook_call(
                                &webhook.name,
                                operation,
                                admission_metrics::STEP_VALIDATING_WEBHOOK,
                                Duration::ZERO,
                                &Err(CallFailure {
                                    error: e,
                                    code: 500,
                                    canceled: false,
                                }),
                                ignore,
                            );
                            if ignore {
                                warn!(
                                    "Failed calling webhook, failing open {}: could not get REST client",
                                    webhook.name
                                );
                                // dispatcher.go:152,207 / :396.
                                side_effects::add_raw_audit_annotation(
                                    format!(
                                        "failed-open.validating.webhook.admission.k8s.io/round_0_index_{relevant_hooks}"
                                    ),
                                    webhook.name.clone(),
                                );
                                relevant_hooks += 1;
                                continue;
                            }
                            return Err(kubernetes_rs_common::Error::Internal(format!(
                                "failed calling webhook \"{}\": could not get REST client",
                                webhook.name
                            )));
                        }
                    };
                    let resolved_url =
                        AdmissionWebhookClient::resolve_webhook_target(raw_url, &self.storage)
                            .await;
                    let timeout = resolve_webhook_timeout(webhook.timeout_seconds);
                    let failure_policy = webhook
                        .failure_policy
                        .clone()
                        .unwrap_or(FailurePolicy::Fail);
                    let ca_bundle = webhook.client_config.ca_bundle.clone();

                    // K8s splits resource/subresource in the admission review request.
                    // e.g. GVR "pods/attach" becomes resource="pods", subResource="attach".
                    // The webhook server expects this split format.
                    let (wire_gvr, sub_resource) = if let Some(idx) = gvr.resource.find('/') {
                        (
                            GroupVersionResource {
                                group: gvr.group.clone(),
                                version: gvr.version.clone(),
                                resource: gvr.resource[..idx].to_string(),
                            },
                            Some(gvr.resource[idx + 1..].to_string()),
                        )
                    } else {
                        (gvr.clone(), None)
                    };

                    // `CreateAdmissionObjects` (request/admissionreview.go): kind /
                    // resource / objects are those of the matched (equivalent)
                    // version; requestKind / requestResource stay the original.
                    let (kind, resource) = match equivalent_match {
                        None => (gvk.clone(), wire_gvr.clone()),
                        Some(eq) => (
                            eq.gvk,
                            GroupVersionResource {
                                group: eq.gvr.group,
                                version: eq.gvr.version,
                                resource: eq
                                    .gvr
                                    .resource
                                    .split_once('/')
                                    .map_or(eq.gvr.resource.clone(), |(r, _)| r.to_string()),
                            },
                        ),
                    };
                    let (object, old_object) = (eff_object, eff_old_object);

                    let request = AdmissionReviewRequest {
                        uid: uuid::Uuid::new_v4().to_string(),
                        kind,
                        resource,
                        sub_resource: sub_resource.clone(),
                        request_kind: Some(gvk.clone()),
                        request_resource: Some(wire_gvr),
                        request_sub_resource: sub_resource,
                        name: name.to_string(),
                        namespace: namespace.map(|s| s.to_string()),
                        operation: operation.clone(),
                        user_info: user_info.clone(),
                        object,
                        old_object,
                        dry_run: if dry_run { Some(true) } else { None },
                        options: operation_options::current(),
                    };

                    info!(
                        "Queuing validating webhook {} for {}/{} at {}",
                        webhook.name, gvk.kind, name, resolved_url
                    );

                    invocations.push(WebhookInvocation {
                        webhook_name: webhook.name.clone(),
                        resolved_url,
                        timeout,
                        ca_bundle,
                        failure_policy,
                        request,
                        index: relevant_hooks,
                        review_versions: webhook.admission_review_versions.clone(),
                    });
                    relevant_hooks += 1;
                }
            }
        }

        if invocations.is_empty() {
            return Ok(AdmissionResponse::Allow);
        }

        // Check if the request has already been cancelled before spawning
        // remote calls (validating/dispatcher.go:118-124).
        let cancellation = current_request_cancellation();
        if cancellation.as_ref().is_some_and(|c| c.is_done()) {
            return Err(request_timeout_error());
        }

        // Phase 2: Call all matching webhooks in parallel.
        // K8s dispatches all validating webhooks concurrently via goroutines.
        // See: dispatcher.go lines 126-131
        let mut handles = Vec::new();
        // (name, failurePolicy) per task, for the panic handler below.
        let mut handle_meta: Vec<(String, FailurePolicy, usize)> = Vec::new();
        for inv in invocations {
            handle_meta.push((
                inv.webhook_name.clone(),
                inv.failure_policy.clone(),
                inv.index,
            ));
            let review = versioned_review(&inv.review_versions, &inv.request);
            // K8s caBundle is []byte in Go, which JSON-serializes as base64.
            // Try base64 decode first; if that fails, use raw bytes (might already be PEM).
            let ca_data = inv.ca_bundle.as_ref().map(|s| {
                use base64::Engine;
                base64::engine::general_purpose::STANDARD
                    .decode(s)
                    .unwrap_or_else(|_| s.as_bytes().to_vec())
            });
            let url = inv.resolved_url.clone();
            let timeout = inv.timeout;
            let webhook_name = inv.webhook_name.clone();
            let failure_policy = inv.failure_policy.clone();
            let uid = inv.request.uid.clone();
            let operation = operation.clone();

            // Task-locals do not cross `spawn`: carry the trackers in.
            let trackers = latency_trackers_from_context();
            let cancellation = cancellation.clone();
            handles.push(tokio::spawn(async move {
                let client = AdmissionWebhookClient::new();
                let ca_ref = ca_data.as_deref();
                let t = std::time::Instant::now();
                let v1beta1 = is_v1beta1(&review);
                let result = match &review {
                    Ok(review) => {
                        let call = client.call_webhook_cancellable(
                            &url,
                            review,
                            timeout,
                            ca_ref,
                            cancellation,
                        );
                        // `wd.ValidatingWebhookTracker.Track(do)`
                        // (validating/dispatcher.go:298-301): only the call, not the
                        // `VerifyAdmissionResponse` that follows it (:303).
                        match &trackers {
                            Some(wd) => wd.validating_webhook.track(call).await,
                            None => call.await,
                        }
                    }
                    // `CreateAdmissionObjects` failing returns the
                    // `ErrCallingWebhook` before the request is built or
                    // tracked (validating/dispatcher.go:258-261). Its
                    // `Status` is the 400 `NewBadRequest`, which only the
                    // metrics see (`code`); failing closed returns
                    // `apierrors.NewInternalError(err)` (:205-206), a 500.
                    Err(msg) => Err(CallFailure {
                        error: kubernetes_rs_common::Error::Internal(format!(
                            "failed calling webhook \"{webhook_name}\": {msg}"
                        )),
                        code: 400,
                        canceled: false,
                    }),
                };
                let result = verify_call_result(&webhook_name, &uid, false, v1beta1, result);
                // The metrics are observed in the per-webhook goroutine
                // (validating/dispatcher.go:174-209), so every webhook of the
                // request is counted, not only those before the first denial.
                observe_webhook_call(
                    &webhook_name,
                    &operation,
                    admission_metrics::STEP_VALIDATING_WEBHOOK,
                    t.elapsed(),
                    &result,
                    matches!(failure_policy, FailurePolicy::Ignore),
                );
                let canceled = result.as_ref().err().is_some_and(|f| f.canceled);
                (
                    webhook_name,
                    failure_policy,
                    uid,
                    result.map_err(|f| f.error),
                    canceled,
                )
            }));
        }

        // Phase 3: Collect results. Any denial or Fail-policy error rejects the request.
        let results = futures::future::join_all(handles).await;
        let mut all_warnings = Vec::new();
        // Upstream waits for every webhook goroutine, and each `callHook`
        // records its warnings and audit annotations before returning
        // (validating/dispatcher.go:233-244), so a denial or a Fail-policy
        // error must not stop the side effects of the later results. Keep the
        // first one and return it after all results are processed.
        let mut first_outcome: Option<Result<AdmissionResponse>> = None;

        for (result, (meta_name, meta_policy, hook_index)) in results.into_iter().zip(handle_meta) {
            let (webhook_name, failure_policy, _uid, call_result, canceled) = match result {
                Ok(r) => r,
                Err(e) => {
                    error!("Webhook task panicked: {}", e);
                    if let Err(err) =
                        validating_task_panic(&meta_name, &meta_policy, hook_index, &e.to_string())
                    {
                        first_outcome.get_or_insert(Err(err));
                    }
                    continue;
                }
            };

            match call_result {
                Ok(response) => {
                    info!(
                        "Webhook {} response: allowed={}",
                        webhook_name, response.allowed
                    );
                    if let Some(warnings) = &response.warnings {
                        all_warnings.extend(warnings.clone());
                        // validating/dispatcher.go:233-236
                        for w in warnings {
                            side_effects::add_warning(w);
                        }
                    }
                    // validating/dispatcher.go:238-244
                    if let Some(a) = &response.audit_annotations {
                        side_effects::add_audit_annotations(&webhook_name, a);
                    }
                    if !response.allowed {
                        // `return rejectionErr.Status` (validating/dispatcher.go): the
                        // `ToStatusErr` Status with the webhook's code/reason/details.
                        first_outcome.get_or_insert(Err(kubernetes_rs_common::Error::Status(
                            Box::new(webhook_match::webhook_denial_status(
                                &webhook_name,
                                response.status.as_ref(),
                            )),
                        )));
                    }
                }
                Err(e) => match failure_policy {
                    FailurePolicy::Ignore => {
                        warn!(
                            "Webhook {} failed, failing open (Ignore): {}",
                            webhook_name, e
                        );
                        // validating/dispatcher.go:202-211: a call ended by the
                        // request's own cancellation (`context.Canceled`, not a
                        // webhook timeout) is only logged, no failed-open
                        // annotation. The Rust analogue of `context.Canceled`
                        // is the request cancellation token firing
                        // (`CallFailure::canceled`); the webhook's own timeout
                        // is `DeadlineExceeded` upstream and still annotates.
                        if !canceled {
                            // :207 (ValidatingAuditAnnotationFailedOpenKeyPrefix +
                            // "round_0_index_<idx>").
                            side_effects::add_raw_audit_annotation(
                                format!(
                                    "failed-open.validating.webhook.admission.k8s.io/round_0_index_{hook_index}"
                                ),
                                webhook_name.clone(),
                            );
                        }
                    }
                    _ => {
                        warn!(
                            "Webhook {} failed, failing closed (Fail): {}",
                            webhook_name, e
                        );
                        first_outcome.get_or_insert(Err(e));
                    }
                },
            }
        }

        if !all_warnings.is_empty() {
            info!("Validating webhooks returned warnings: {:?}", all_warnings);
        }

        first_outcome.unwrap_or(Ok(AdmissionResponse::Allow))
    }

    /// Run mutating webhooks for an admission request
    #[allow(clippy::too_many_arguments)]
    pub async fn run_mutating_webhooks(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
        name: &str,
        object: Option<Value>,
        old_object: Option<Value>,
        user_info: &UserInfo,
    ) -> Result<(AdmissionResponse, Option<Value>)> {
        self.run_mutating_webhooks_with_dryrun(
            operation, gvk, gvr, namespace, name, object, old_object, user_info, false,
        )
        .await
    }

    /// Run mutating webhooks honoring the request's dry-run state.
    ///
    /// This is the whole reinvoker for a caller that has no other mutating
    /// plugins (`reinvoker.Admit`,
    /// staging/src/k8s.io/apiserver/pkg/admission/reinvocation.go:34-50): the
    /// pass runs once and, when a webhook changed the object, runs again with
    /// the reinvocation context. Callers with other mutating plugins in the
    /// chain use [`Self::run_mutating_webhooks_pass`] with the request's
    /// shared context instead.
    ///
    /// When `dry_run=true`:
    /// - Webhooks with `sideEffects` of `Some` or `Unknown` are rejected.
    /// - The `dryRun: true` field is set on the `AdmissionReviewRequest`.
    ///
    /// K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/mutating/dispatcher.go
    #[allow(clippy::too_many_arguments)]
    pub async fn run_mutating_webhooks_with_dryrun(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
        name: &str,
        object: Option<Value>,
        old_object: Option<Value>,
        user_info: &UserInfo,
        dry_run: bool,
    ) -> Result<(AdmissionResponse, Option<Value>)> {
        let mut ctx = WebhookReinvokeContext::default();
        let (first, object, should_reinvoke) = self
            .run_mutating_webhooks_pass(
                operation,
                gvk,
                gvr,
                namespace,
                name,
                object,
                old_object.clone(),
                user_info,
                dry_run,
                false,
                &mut ctx,
            )
            .await?;
        if !should_reinvoke || matches!(first, AdmissionResponse::Deny(_)) {
            return Ok((first, object));
        }
        let (second, object, _) = self
            .run_mutating_webhooks_pass(
                operation, gvk, gvr, namespace, name, object, old_object, user_info, dry_run, true,
                &mut ctx,
            )
            .await?;
        Ok((merge_responses(first, second), object))
    }

    /// One pass of the mutating webhook dispatcher
    /// (`mutatingDispatcher.Dispatch`, dispatcher.go:106-121 and the
    /// deferred `SetLastWebhookInvocationOutput`): `reinvoke_ctx` is this
    /// plugin's `webhookReinvokeContext` from the request's shared
    /// `ReinvocationContext`, `is_reinvoke` is its `IsReinvoke()`. Returns
    /// the response, the object, and whether a webhook changed the object
    /// (`reinvokeCtx.SetShouldReinvoke()`).
    #[allow(clippy::too_many_arguments)]
    pub async fn run_mutating_webhooks_pass(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
        name: &str,
        object: Option<Value>,
        old_object: Option<Value>,
        user_info: &UserInfo,
        dry_run: bool,
        is_reinvoke: bool,
        reinvoke_ctx: &mut WebhookReinvokeContext,
    ) -> Result<(AdmissionResponse, Option<Value>, bool)> {
        if is_reinvoke && reinvoke_ctx.is_output_changed_since_last_webhook_invocation(&object) {
            // dispatcher.go:115-119: the in-tree plugin / policy reinvocations
            // mutated the object, so every eligible webhook is reinvoked.
            reinvoke_ctx.require_reinvoking_previously_invoked_plugins();
        }
        // The MutatingAdmissionWebhook plugin's `Admit`, timed as
        // `WithControllerMetrics(plugin, "MutatingAdmissionWebhook")`
        // (admission/metrics/metrics.go:63-66, :89-100). Each reinvoker pass
        // is one `Admit` call.
        let start = std::time::Instant::now();
        let result = self
            .dispatch_mutating_webhooks(
                operation,
                gvk,
                gvr,
                namespace,
                name,
                object,
                old_object,
                user_info,
                dry_run,
                is_reinvoke,
                reinvoke_ctx,
            )
            .await;
        admission_metrics::observe_admission_controller(
            start.elapsed(),
            matches!(&result, Err(_) | Ok((AdmissionResponse::Deny(_), _, _))),
            operation,
            admission_metrics::STEP_ADMIT,
            "MutatingAdmissionWebhook",
        );
        if let Ok((_, object, _)) = &result {
            // dispatcher.go:120-122 (`defer`).
            reinvoke_ctx.set_last_webhook_invocation_output(object.clone());
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_mutating_webhooks(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
        name: &str,
        mut object: Option<Value>,
        old_object: Option<Value>,
        user_info: &UserInfo,
        dry_run: bool,
        is_reinvoke: bool,
        reinvoke_ctx: &mut WebhookReinvokeContext,
    ) -> Result<(AdmissionResponse, Option<Value>, bool)> {
        // K8s exempts webhook configuration objects from admission webhooks.
        // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/rules/rules.go
        if crate::webhook_match::is_exempt_admission_configuration_resource(gvk) {
            return Ok((AdmissionResponse::Allow, object, false));
        }

        // Load all MutatingWebhookConfigurations
        let configs: Vec<MutatingWebhookConfiguration> = self
            .list_webhook_configurations("/registry/mutatingwebhookconfigurations/", |v| {
                serde_json::from_value::<MutatingWebhookConfiguration>(v)
            })
            .await?;

        // `EquivalentResourcesFor` for this request, resolved once.
        let mut equivalents_cache: Option<Vec<(GroupVersionResource, GroupVersionKind)>> = None;
        let mut all_patches = Vec::new();
        let mut all_warnings = Vec::new();
        let mut should_reinvoke = false;
        // `for i, hook := range hooks` (mutating/dispatcher.go:127):
        // `hooks` is `hookSource.Webhooks()` (generic/webhook.go:260), every
        // webhook of every configuration, matched or not; `i` is its position
        // there and is the annotation index.
        let mut hook_idx = 0usize;

        for config in configs {
            if let Some(webhooks) = &config.webhooks {
                for (index, webhook) in webhooks.iter().enumerate() {
                    let this_hook_idx = hook_idx;
                    hook_idx += 1;
                    // The accessor UID, configuration/mutating_webhook_manager.go
                    // :140-143: "<configuration>/<webhook>/<n>" where n counts
                    // earlier webhooks of the same name (names are not unique).
                    let duplicates = webhooks[..index]
                        .iter()
                        .filter(|w| w.name == webhook.name)
                        .count();
                    let webhook_uid =
                        format!("{}/{}/{}", config.metadata.name, webhook.name, duplicates);
                    // `ShouldCallHook` (generic/webhook.go:156): exact match,
                    // else matchPolicy Equivalent through the other served
                    // versions, resolved below after the selectors.
                    let mut needs_equivalent = false;
                    if !self.webhook_matches(&webhook.rules, operation, gvk, gvr, namespace) {
                        if self.equivalence().is_none()
                            || !equivalent::policy_is_equivalent(webhook.match_policy.as_ref())
                        {
                            continue;
                        }
                        needs_equivalent = true;
                    }

                    // Check namespaceSelector for mutating webhooks
                    if let Some(ref ns_selector) = webhook.namespace_selector {
                        if let Some(ns_name) =
                            namespace_selector_target(ns_selector, namespace, name, gvr)
                        {
                            // namespace/matcher.go `MatchNamespaceSelector`: a lookup error is returned
                            // (404 / internal error), never swallowed into "no labels".
                            let ns_labels = self
                                .namespace_selector_labels(operation, gvr, ns_name, object.as_ref())
                                .await?;
                            let matches = ns_selector
                                .match_labels
                                .as_ref()
                                .map(|ml| ml.iter().all(|(k, v)| ns_labels.get(k) == Some(v)))
                                .unwrap_or(true);
                            let expr_matches = ns_selector
                                .match_expressions
                                .as_ref()
                                .map(|exprs| {
                                    exprs.iter().all(|expr| {
                                        let val = ns_labels.get(&expr.key);
                                        {
                                            use kubernetes_rs_common::resources::admission_webhook::LabelSelectorOperator;
                                            match &expr.operator {
                                                LabelSelectorOperator::In => expr.values.as_ref().map(|vs| val.map(|v| vs.contains(v)).unwrap_or(false)).unwrap_or(false),
                                                LabelSelectorOperator::NotIn => expr.values.as_ref().map(|vs| val.map(|v| !vs.contains(v)).unwrap_or(true)).unwrap_or(true),
                                                LabelSelectorOperator::Exists => val.is_some(),
                                                LabelSelectorOperator::DoesNotExist => val.is_none(),
                                                // An absent `operator`.
                                                // `LabelSelectorAsSelector`
                                                // fails on it upstream
                                                // ("%q is not a valid label
                                                // selector operator",
                                                // apimachinery/pkg/apis/meta/v1/helpers.go:63),
                                                // so the selector matches
                                                // nothing rather than
                                                // everything. Validation
                                                // rejects such a webhook at
                                                // create, so this is
                                                // unreachable for an object
                                                // written through the API.
                                                LabelSelectorOperator::Unspecified => false,
                                            }
                                        }
                                    })
                                })
                                .unwrap_or(true);
                            if !matches || !expr_matches {
                                debug!("Skipping mutating webhook {} — namespace {} doesn't match namespaceSelector", webhook.name, ns_name);
                                continue;
                            }
                        }
                    }

                    // Check objectSelector for mutating webhooks
                    // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/object/matcher.go
                    if webhook.object_selector.is_some() {
                        // predicates/object/matcher.go `MatchObjectSelector`:
                        // new OR old object, full LabelSelectorAsSelector.
                        let selector_json = webhook
                            .object_selector
                            .as_ref()
                            .and_then(|s| serde_json::to_value(s).ok());
                        match crate::webhook_match::match_object_selector(
                            selector_json.as_ref(),
                            object.as_ref(),
                            old_object.as_ref(),
                        ) {
                            Ok(true) => {}
                            Ok(false) => {
                                debug!(
                                    "Skipping mutating webhook {} — object labels don't match objectSelector",
                                    webhook.name
                                );
                                continue;
                            }
                            Err(e) => {
                                return Err(kubernetes_rs_common::Error::Internal(format!(
                                    "webhook {} has an invalid objectSelector: {e}",
                                    webhook.name
                                )));
                            }
                        }
                    }

                    // generic/webhook.go:182-211: with no exact rule match and
                    // matchPolicy Equivalent, try the equivalent resources. A
                    // failed lookup is an internal error, not "no match".
                    let mut equivalent_match: Option<equivalent::EquivalentMatch> = None;
                    if needs_equivalent {
                        let Some(provider) = self.equivalence() else {
                            continue;
                        };
                        if equivalents_cache.is_none() {
                            let found = provider
                                .equivalents(
                                    &equivalent::base_resource(gvr),
                                    gvr.resource.split_once('/').map_or("", |(_, s)| s),
                                )
                                .await
                                .map_err(|e| {
                                    kubernetes_rs_common::Error::Internal(format!(
                                        "unable to determine equivalent resources of {}: {e}",
                                        gvr.resource
                                    ))
                                })?;
                            equivalents_cache = Some(found);
                        }
                        equivalent_match = equivalent::match_equivalent(
                            equivalents_cache.as_deref().unwrap_or_default(),
                            &webhook.rules,
                            webhook.match_policy.as_ref(),
                            operation,
                            gvr,
                            namespace,
                        );
                        if equivalent_match.is_none() {
                            continue;
                        }
                    }

                    // `VersionedAttribute(invocation.Kind)` (generic/webhook.go:224,
                    // mutating/dispatcher.go): the objects are converted to the
                    // matched version BEFORE matchConditions run; a conversion
                    // failure is `NewInternalError`, whatever the failurePolicy.
                    // Converted afresh per webhook: earlier webhooks may have
                    // patched the object.
                    let (eff_gvk, eff_object, eff_old_object) = match &equivalent_match {
                        None => (gvk.clone(), object.clone(), old_object.clone()),
                        Some(eq) => {
                            let Some(p) = self.equivalence() else {
                                continue;
                            };
                            let mut out = Vec::new();
                            for o in [object.as_ref(), old_object.as_ref()] {
                                out.push(match o {
                                    None => None,
                                    Some(v) => {
                                        Some(p.convert(v.clone(), &eq.gvk).await.map_err(|e| {
                                            kubernetes_rs_common::Error::Internal(format!(
                                                "unable to convert to {}/{}, Kind={}: {e}",
                                                eq.gvk.group, eq.gvk.version, eq.gvk.kind
                                            ))
                                        })?)
                                    }
                                });
                            }
                            let old = out.pop().flatten();
                            let new = out.pop().flatten();
                            (eq.gvk.clone(), new, old)
                        }
                    };
                    let mut eq_object = if equivalent_match.is_some() {
                        eff_object.clone()
                    } else {
                        None
                    };

                    // Evaluate matchConditions (CEL expressions) for mutating webhooks.
                    // Source of truth: `crate::cel_evaluators::MatchConditionEvaluator`.
                    // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/rules/rules.go
                    if let Some(ref conditions) = webhook.match_conditions {
                        if !conditions.is_empty() {
                            let request = build_admission_request_for_match(
                                operation,
                                &eff_gvk,
                                namespace,
                                name,
                                eff_object.as_ref(),
                                eff_old_object.as_ref(),
                                Some(user_info),
                            );
                            // webhook/generic/webhook.go:224-240 `ShouldCallHook` over
                            // matchconditions/matcher.go `Match`.
                            match crate::webhook_match::match_webhook_conditions(
                                &webhook.name,
                                crate::admission_metrics::STEP_ADMIT,
                                conditions,
                                webhook.failure_policy.as_ref(),
                                &request,
                            ) {
                                crate::webhook_match::WebhookMatch::Matches => {}
                                crate::webhook_match::WebhookMatch::Excluded => {
                                    debug!(
                                        "Skipping mutating webhook {} — matchConditions not met for {}/{}",
                                        webhook.name,
                                        namespace.unwrap_or(""),
                                        name
                                    );
                                    continue;
                                }
                                crate::webhook_match::WebhookMatch::Forbidden(msg) => {
                                    warn!(
                                        "Failed evaluating match conditions, failing closed {}: {}",
                                        webhook.name, msg
                                    );
                                    return Err(kubernetes_rs_common::Error::Forbidden(
                                        crate::webhook_match::forbidden_message(
                                            &gvr.group,
                                            &gvr.resource,
                                            name,
                                            &msg,
                                        ),
                                    ));
                                }
                            }
                        }
                    }

                    // dispatcher.go:127,164-166: the round is 1 during
                    // reinvocation; the index is the accessor-list position.
                    let hook_idx = this_hook_idx;
                    let round = u8::from(is_reinvoke);
                    // dispatcher.go:150-153: during reinvocation a webhook is not
                    // called for the first time; only those the context marked.
                    if is_reinvoke && !reinvoke_ctx.should_reinvoke_webhook(&webhook_uid) {
                        continue;
                    }

                    // Enforce SideEffects policy for dry-run requests.
                    // K8s rejects dry-run requests through webhooks with sideEffects=Some or Unknown.
                    // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/mutating/dispatcher.go
                    if dry_run
                        && matches!(
                            webhook.side_effects,
                            SideEffectClass::Some | SideEffectClass::Unknown
                        )
                    {
                        observe_webhook_internal_error(
                            &webhook.name,
                            operation,
                            admission_metrics::STEP_ADMIT,
                            Duration::ZERO,
                        );
                        return Ok((
                            AdmissionResponse::Deny(format!(
                                "admission webhook {:?} does not support dry run",
                                webhook.name
                            )),
                            object,
                            should_reinvoke,
                        ));
                    }

                    info!(
                        "Running mutating webhook {} for {}/{}",
                        webhook.name, gvk.kind, name
                    );
                    let object_before_call = object.clone();

                    // Build admission request with potentially mutated object.
                    // K8s splits resource/subresource in the admission review request.
                    let (wire_gvr, sub_resource) = if let Some(idx) = gvr.resource.find('/') {
                        (
                            GroupVersionResource {
                                group: gvr.group.clone(),
                                version: gvr.version.clone(),
                                resource: gvr.resource[..idx].to_string(),
                            },
                            Some(gvr.resource[idx + 1..].to_string()),
                        )
                    } else {
                        (gvr.clone(), None)
                    };

                    // `CreateAdmissionObjects` (request/admissionreview.go): kind /
                    // resource / objects are those of the matched (equivalent)
                    // version; requestKind / requestResource stay the original.
                    let (req_kind, req_resource) = match &equivalent_match {
                        None => (gvk.clone(), wire_gvr.clone()),
                        Some(eq) => (
                            eq.gvk.clone(),
                            GroupVersionResource {
                                group: eq.gvr.group.clone(),
                                version: eq.gvr.version.clone(),
                                resource: eq
                                    .gvr
                                    .resource
                                    .split_once('/')
                                    .map_or(eq.gvr.resource.clone(), |(r, _)| r.to_string()),
                            },
                        ),
                    };
                    let request = AdmissionReviewRequest {
                        uid: uuid::Uuid::new_v4().to_string(),
                        kind: req_kind,
                        resource: req_resource,
                        sub_resource: sub_resource.clone(),
                        request_kind: Some(gvk.clone()),
                        request_resource: Some(wire_gvr),
                        request_sub_resource: sub_resource,
                        name: name.to_string(),
                        namespace: namespace.map(|s| s.to_string()),
                        operation: operation.clone(),
                        user_info: user_info.clone(),
                        object: eff_object,
                        old_object: eff_old_object,
                        dry_run: if dry_run { Some(true) } else { None },
                        options: operation_options::current(),
                    };

                    // Resolve webhook URL — K8s service names need endpoint IP lookup
                    // `GetRESTClient` failing is an `ErrCallingWebhook` carrying
                    // `NewInternalError` (500), so failurePolicy applies
                    // (validating/dispatcher.go:263-266,
                    // mutating/dispatcher.go:262-265).
                    let raw_url = match self
                        .client
                        .build_webhook_target(&webhook.client_config)
                        .map(|t| WebhookTarget {
                            plugin: transport::Plugin::Mutating,
                            ..t
                        }) {
                        Ok(u) => u,
                        Err(e) => {
                            let ignore =
                                matches!(webhook.failure_policy, Some(FailurePolicy::Ignore));
                            observe_webhook_call(
                                &webhook.name,
                                operation,
                                admission_metrics::STEP_ADMIT,
                                Duration::ZERO,
                                &Err(CallFailure {
                                    error: e,
                                    code: 500,
                                    canceled: false,
                                }),
                                ignore,
                            );
                            if ignore {
                                warn!(
                                    "Failed calling webhook, failing open {}: could not get REST client",
                                    webhook.name
                                );
                                // dispatcher.go:200-203 runs before the
                                // fail-open `continue`: an IfNeeded webhook is
                                // reinvocable although its call failed.
                                if matches!(
                                    webhook.reinvocation_policy,
                                    Some(ReinvocationPolicy::IfNeeded)
                                ) {
                                    reinvoke_ctx
                                        .add_reinvocable_webhook_to_previously_invoked(webhook_uid);
                                }
                                // dispatcher.go:247 (deferred) and :396.
                                record_mutation_annotation(
                                    round,
                                    hook_idx,
                                    &config.metadata.name,
                                    &webhook.name,
                                    false,
                                );
                                side_effects::add_raw_audit_annotation(
                                    format!(
                                        "failed-open.mutating.webhook.admission.k8s.io/round_{round}_index_{hook_idx}"
                                    ),
                                    webhook.name.clone(),
                                );
                                // `select { case <-ctx.Done(): return
                                // NewTimeoutError(...); default: continue }`
                                // (mutating/dispatcher.go:216-223) applies to
                                // every fail-open ErrCallingWebhook, including
                                // the REST-client one (:264).
                                if current_request_cancellation().is_some_and(|c| c.is_done()) {
                                    return Err(request_timeout_error());
                                }
                                continue;
                            }
                            return Err(kubernetes_rs_common::Error::Internal(format!(
                                "failed calling webhook \"{}\": could not get REST client",
                                webhook.name
                            )));
                        }
                    };
                    let resolved_url =
                        AdmissionWebhookClient::resolve_webhook_target(raw_url, &self.storage)
                            .await;
                    let timeout = resolve_webhook_timeout(webhook.timeout_seconds);
                    let review = versioned_review(&webhook.admission_review_versions, &request);
                    // K8s caBundle is []byte → JSON base64. Decode to get PEM.
                    let ca_decoded = webhook.client_config.ca_bundle.as_ref().map(|s| {
                        use base64::Engine;
                        base64::engine::general_purpose::STANDARD
                            .decode(s)
                            .unwrap_or_else(|_| s.as_bytes().to_vec())
                    });
                    let ca_bundle = ca_decoded.as_deref();
                    // `wd.MutatingWebhookTracker.Track(do)`
                    // (mutating/dispatcher.go:298-301).
                    let started = std::time::Instant::now();
                    let request_uid = request.uid.clone();
                    let v1beta1 = is_v1beta1(&review);
                    let call_result = match &review {
                        Ok(review) => {
                            let call = self.client.call_webhook_cancellable(
                                &resolved_url,
                                review,
                                timeout,
                                ca_bundle,
                                current_request_cancellation(),
                            );
                            // Only the call is tracked; `VerifyAdmissionResponse` runs
                            // after `Track` returns (mutating/dispatcher.go:298-314).
                            match latency_trackers_from_context() {
                                Some(wd) => wd.mutating_webhook.track(call).await,
                                None => call.await,
                            }
                        }
                        // `CreateAdmissionObjects` failing returns the
                        // `ErrCallingWebhook` before the request is built or
                        // tracked (mutating/dispatcher.go). Its 400 `Status`
                        // is only seen by the metrics (`code`); failing
                        // closed returns `apierrors.NewInternalError(err)`,
                        // a 500.
                        Err(msg) => Err(CallFailure {
                            error: kubernetes_rs_common::Error::Internal(format!(
                                "failed calling webhook \"{}\": {msg}",
                                webhook.name
                            )),
                            code: 400,
                            canceled: false,
                        }),
                    };
                    let call_result =
                        verify_call_result(&webhook.name, &request_uid, true, v1beta1, call_result);
                    let ignore_client_call_failures =
                        matches!(webhook.failure_policy, Some(FailurePolicy::Ignore));
                    // dispatcher.go:169-191: a failed or denied call is
                    // observed here; a successful one once its patch has been
                    // applied (the timer in upstream spans
                    // `callAttrMutatingHook`, which applies it).
                    let observed_success_later = matches!(&call_result, Ok(r) if r.allowed);
                    if !observed_success_later {
                        observe_webhook_call(
                            &webhook.name,
                            operation,
                            admission_metrics::STEP_ADMIT,
                            started.elapsed(),
                            &call_result,
                            ignore_client_call_failures,
                        );
                    }
                    let call_canceled = call_result.as_ref().err().is_some_and(|f| f.canceled);
                    let mut call_failed = false;
                    let response = match call_result.map_err(|f| f.error) {
                        Ok(resp) => {
                            info!(
                                "Webhook {} response: allowed={}, url={}",
                                webhook.name, resp.allowed, resolved_url
                            );
                            resp
                        }
                        Err(e) => {
                            // The deferred `addMutationAnnotation(false)` of the failing
                            // call (dispatcher.go:247), before any early return below.
                            record_mutation_annotation(
                                round,
                                hook_idx,
                                &config.metadata.name,
                                &webhook.name,
                                false,
                            );
                            call_failed = true;
                            let fp = webhook
                                .failure_policy
                                .as_ref()
                                .unwrap_or(&FailurePolicy::Fail);
                            match fp {
                                FailurePolicy::Ignore => {
                                    warn!(
                                        "Mutating webhook {} failed (Ignore): {}",
                                        webhook.name, e
                                    );
                                    // mutating/dispatcher.go:207-213: `context.Canceled`
                                    // (the request's cancellation token firing,
                                    // `CallFailure::canceled`) is only logged; the
                                    // webhook's own timeout (`DeadlineExceeded`) still
                                    // annotates (:396 failedOpenAnnotationKey).
                                    if !call_canceled {
                                        side_effects::add_raw_audit_annotation(
                                            format!(
                                                "failed-open.mutating.webhook.admission.k8s.io/round_{round}_index_{hook_idx}"
                                            ),
                                            webhook.name.clone(),
                                        );
                                    }
                                    // `select { case <-ctx.Done(): return
                                    // NewTimeoutError(...)` after a fail-open
                                    // (mutating/dispatcher.go:216-223).
                                    if current_request_cancellation().is_some_and(|c| c.is_done()) {
                                        return Err(request_timeout_error());
                                    }
                                    AdmissionReviewResponse {
                                        uid: request.uid.clone(),
                                        allowed: true,
                                        status: None,
                                        patch: None,
                                        patch_type: None,
                                        audit_annotations: None,
                                        warnings: None,
                                    }
                                }
                                _ => return Err(e),
                            }
                        }
                    };

                    // Collect warnings
                    if let Some(warnings) = &response.warnings {
                        all_warnings.extend(warnings.clone());
                        // mutating/dispatcher.go:333-336
                        for w in warnings {
                            side_effects::add_warning(w);
                        }
                    }
                    // mutating/dispatcher.go:338-345
                    if let Some(a) = &response.audit_annotations {
                        side_effects::add_audit_annotations(&webhook.name, a);
                    }

                    // Check if request was denied
                    if !response.allowed {
                        record_mutation_annotation(
                            round,
                            hook_idx,
                            &config.metadata.name,
                            &webhook.name,
                            false,
                        );
                        // `ToStatusErr` (webhook/errors/statuserror.go:28-56).
                        return Err(kubernetes_rs_common::Error::Status(Box::new(
                            webhook_match::webhook_denial_status(
                                &webhook.name,
                                response.status.as_ref(),
                            ),
                        )));
                    }

                    // Apply patches. The call is observed once this is done
                    // (see above); a patch that cannot be decoded is an
                    // `ErrCallingWebhook` (503), one that cannot be applied an
                    // internal error (mutating/dispatcher.go:327-358).
                    let mut patch_text = String::new();
                    let patch_outcome: std::result::Result<
                        Vec<PatchOperation>,
                        (kubernetes_rs_common::Error, Option<i32>),
                    > = (|| {
                        let Some(patch_base64) = &response.patch else {
                            return Ok(Vec::new());
                        };
                        // Decode base64 patch
                        use base64::Engine;
                        let patch_bytes = base64::engine::general_purpose::STANDARD
                            .decode(patch_base64)
                            .map_err(|e| {
                                (
                                    kubernetes_rs_common::Error::InvalidResource(format!(
                                        "Failed to decode webhook patch: {}",
                                        e
                                    )),
                                    Some(503),
                                )
                            })?;

                        let patch_str = String::from_utf8(patch_bytes).map_err(|e| {
                            (
                                kubernetes_rs_common::Error::InvalidResource(format!(
                                    "Failed to parse webhook patch as UTF-8: {}",
                                    e
                                )),
                                Some(503),
                            )
                        })?;

                        patch_text = patch_str.clone();
                        let patches: Vec<PatchOperation> = serde_json::from_str(&patch_str)
                            .map_err(|e| {
                                (
                                    kubernetes_rs_common::Error::InvalidResource(format!(
                                        "Failed to parse webhook patch as JSON: {}",
                                        e
                                    )),
                                    Some(503),
                                )
                            })?;

                        // `len(patchObj) == 0` returns before the patch type is
                        // looked at (dispatcher.go:346-348).
                        if patches.is_empty() {
                            return Ok(patches);
                        }
                        // dispatcher.go:350-353: a non-empty patch with no object to
                        // apply it to (e.g. DELETE) is an internal error, judged
                        // before the patch type and not a calling-webhook failure.
                        if object.is_none() {
                            return Err((
                                kubernetes_rs_common::Error::Internal(format!(
                                    "admission webhook {:?} attempted to modify the object, \
                                     which is not supported for this operation",
                                    webhook.name
                                )),
                                None,
                            ));
                        }
                        // `ToStatusErr(h.Name, result.Result)` (dispatcher.go:364):
                        // the webhook's own code, at least 400, is what the metrics
                        // report; the fail-closed request error is `NewInternalError`.
                        let unsupported_code = response
                            .status
                            .as_ref()
                            .and_then(|s| s.code)
                            .unwrap_or(0)
                            .max(400);
                        check_patch_type(&webhook.name, response.patch_type.as_deref()).map_err(
                            |e| {
                                (
                                    kubernetes_rs_common::Error::Internal(e),
                                    Some(unsupported_code),
                                )
                            },
                        )?;

                        // Apply patches to the matched version's object (the
                        // converted copy for an equivalent match).
                        let target = if equivalent_match.is_some() {
                            &mut eq_object
                        } else {
                            &mut object
                        };
                        if let Some(obj) = target.as_mut() {
                            for patch in &patches {
                                apply_json_patch(obj, patch).map_err(|e| (e, None))?;
                            }
                        }
                        Ok(patches)
                    })();
                    // Back to the request's version (`ConvertVersionedAttributes`
                    // to the request GVK, mutating/dispatcher.go).
                    if let (Some(_), Ok(p), Some(eqo)) =
                        (&equivalent_match, &patch_outcome, eq_object.take())
                    {
                        if !p.is_empty() {
                            let back = match self.equivalence() {
                                Some(provider) => provider.convert(eqo, gvk).await,
                                None => Err("no equivalence provider".to_string()),
                            };
                            match back {
                                Ok(b) => object = Some(b),
                                Err(e) => {
                                    return Err(kubernetes_rs_common::Error::Internal(format!(
                                        "unable to convert to {}/{}, Kind={}: {e}",
                                        gvk.group, gvk.version, gvk.kind
                                    )));
                                }
                            }
                        }
                    }
                    let patches = match patch_outcome {
                        Ok(p) => p,
                        Err((e, calling_webhook_code)) => {
                            record_mutation_annotation(
                                round,
                                hook_idx,
                                &config.metadata.name,
                                &webhook.name,
                                false,
                            );
                            observe_webhook_patch_failure(
                                &webhook.name,
                                operation,
                                started.elapsed(),
                                calling_webhook_code,
                                ignore_client_call_failures,
                            );
                            // An undecodable patch is an `ErrCallingWebhook`
                            // (mutating/dispatcher.go:336-339), so Ignore fails
                            // open (:207-212); the reinvocation bookkeeping
                            // (:200-203) still runs.
                            if calling_webhook_code.is_some() && ignore_client_call_failures {
                                warn!(
                                    "Failed calling webhook, failing open {}: {}",
                                    webhook.name, e
                                );
                                admission_metrics::observe_webhook_fail_open(
                                    &webhook.name,
                                    admission_metrics::STEP_ADMIT,
                                );
                                // :212 `annotator.addFailedOpenAnnotation()`; the
                                // call completed, so it was not `context.Canceled`.
                                side_effects::add_raw_audit_annotation(
                                    format!(
                                        "failed-open.mutating.webhook.admission.k8s.io/round_{round}_index_{hook_idx}"
                                    ),
                                    webhook.name.clone(),
                                );
                                if matches!(
                                    webhook.reinvocation_policy,
                                    Some(ReinvocationPolicy::IfNeeded)
                                ) {
                                    reinvoke_ctx
                                        .add_reinvocable_webhook_to_previously_invoked(webhook_uid);
                                }
                                continue;
                            }
                            return Err(e);
                        }
                    };
                    if observed_success_later {
                        observe_webhook_call(
                            &webhook.name,
                            operation,
                            admission_metrics::STEP_ADMIT,
                            started.elapsed(),
                            &Ok(response.clone()),
                            ignore_client_call_failures,
                        );
                    }
                    // `changed` is judged on the patched object before it is
                    // defaulted (dispatcher.go:385 precedes :390).
                    let changed = object != object_before_call;
                    // dispatcher.go:247 (deferred) and :387.
                    if !call_failed {
                        record_mutation_annotation(
                            round,
                            hook_idx,
                            &config.metadata.name,
                            &webhook.name,
                            changed,
                        );
                    }
                    if !patches.is_empty() && object.is_some() {
                        record_patch_annotation(
                            round,
                            hook_idx,
                            &config.metadata.name,
                            &webhook.name,
                            &patch_text,
                        );
                    }
                    // dispatcher.go:390 `GetObjectDefaulter().Default(
                    // attr.VersionedObject)`, run when a non-empty patch was
                    // applied (:340-342): a custom resource is defaulted by
                    // `unstructuredDefaulter` (customresource_handler.go:1240),
                    // so the next webhook sees the defaults a patch removed.
                    if !patches.is_empty() {
                        if let Some(ref mut obj) = object {
                            self.default_post_patch(gvr, obj).await;
                        }
                    }
                    all_patches.extend(patches);

                    // dispatcher.go:192-198: a webhook whose patch changed the
                    // object requires every previously invoked IfNeeded webhook
                    // to be reinvoked and asks the reinvoker for a second pass;
                    // an IfNeeded webhook is then remembered as reinvocable.
                    if changed {
                        reinvoke_ctx.require_reinvoking_previously_invoked_plugins();
                        should_reinvoke = true;
                    }
                    if matches!(
                        webhook.reinvocation_policy,
                        Some(ReinvocationPolicy::IfNeeded)
                    ) {
                        reinvoke_ctx.add_reinvocable_webhook_to_previously_invoked(webhook_uid);
                    }
                }
            }
        }

        // All mutating webhooks passed
        if !all_warnings.is_empty() {
            info!("Mutating webhooks returned warnings: {:?}", all_warnings);
        }

        // No pruning here: upstream's dispatcher only defaults a patched
        // object (dispatcher.go:390). The prune happens when the admitted
        // object is converted back, by schemaCoercingConverter
        // (customresource_handler.go:1348-1384), which the api-server runs as
        // `RestStorage::convert_coerce` after mutating admission.

        let response = if all_patches.is_empty() {
            AdmissionResponse::Allow
        } else {
            AdmissionResponse::AllowWithPatch(all_patches)
        };

        Ok((response, object, should_reinvoke))
    }

    /// `o.GetObjectDefaulter().Default(attr.VersionedObject)` for a custom
    /// resource (see the call site), and the registered defaulting funcs for a
    /// built-in kind (`post_patch_defaulter`). Nothing more when the GVR has no
    /// CRD.
    async fn default_post_patch(&self, gvr: &GroupVersionResource, object: &mut Value) {
        if let Some(defaulter) = &self.post_patch_defaulter {
            defaulter.default_object(gvr, object).await;
        }
        if gvr.group.is_empty() {
            return;
        }
        let crd_name = format!("{}.{}", gvr.resource, gvr.group);
        let key = kubernetes_rs_storage::build_key("customresourcedefinitions", None, &crd_name);
        if let Ok(crd) = self
            .storage
            .get::<kubernetes_rs_common::resources::CustomResourceDefinition>(&key)
            .await
        {
            kubernetes_rs_validation_meta::structural::defaulting::default_custom_resource_value(
                &crd,
                &gvr.version,
                object,
            );
        }
    }

    /// Lists webhook configurations, decoding each item on its own: one
    /// configuration that fails to decode is logged and skipped instead of
    /// failing every admission request (the configuration manager
    /// `configuration/validating_webhook_manager.go` `getConfiguration`
    /// converts per object from the informer cache, which holds only
    /// objects that decoded).
    /// Drop every cached configuration (a write to a webhook configuration
    /// was just made); the next request re-lists.
    pub fn invalidate_configurations(&self) {
        let mut g = self.config_cache.lock();
        for e in g.values_mut() {
            e.generation += 1;
            e.items = None;
        }
    }

    async fn cached_configurations(&self, prefix: &str) -> Result<Arc<Vec<Value>>> {
        use futures::StreamExt;
        let generation = {
            let g = self.config_cache.lock();
            if let Some(items) = g.get(prefix).and_then(|e| e.items.clone()) {
                return Ok(items);
            }
            g.get(prefix).map_or(0, |e| e.generation)
        };
        // Start the watch before listing so no write is missed. The startup
        // is reserved per prefix: only one caller awaits `storage.watch`;
        // the others wait on the reservation and then see `watching`. A
        // failed startup releases the reservation so the next request retries.
        let mut watch_started = false;
        if !self.config_cache.is_watching(prefix) {
            let start_lock = self.config_cache.start_lock(prefix);
            let _reservation = start_lock.lock().await;
            if !self.config_cache.is_watching(prefix) {
                #[cfg(test)]
                let forced_failure = self
                    .config_cache
                    .fail_next_watch
                    .swap(false, std::sync::atomic::Ordering::SeqCst);
                #[cfg(not(test))]
                let forced_failure = false;
                let started = if forced_failure {
                    None
                } else {
                    self.storage.watch(prefix).await.ok()
                };
                if let Some(mut stream) = started {
                    watch_started = true;
                    #[cfg(test)]
                    self.config_cache
                        .watches_started
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let cache = self.config_cache.clone();
                    let key = prefix.to_string();
                    cache.lock().entry(key.clone()).or_default().watching = true;
                    tokio::spawn(async move {
                        while stream.next().await.is_some() {
                            cache.invalidate(&key, false);
                        }
                        cache.invalidate(&key, true);
                    });
                }
            }
        }
        // Without a live watch there is nothing to invalidate the entry:
        // list every time (the pre-cache behaviour).
        let raw: Arc<Vec<Value>> = Arc::new(self.storage.list(prefix).await?);
        if watch_started
            || self
                .config_cache
                .lock()
                .get(prefix)
                .is_some_and(|e| e.watching)
        {
            let mut g = self.config_cache.lock();
            let e = g.entry(prefix.to_string()).or_default();
            // No event raced with the list.
            if e.generation == generation {
                e.items = Some(raw.clone());
            }
        }
        Ok(raw)
    }

    async fn list_webhook_configurations<T>(
        &self,
        prefix: &str,
        decode: impl Fn(Value) -> serde_json::Result<T>,
    ) -> Result<Vec<T>> {
        let raw = self.cached_configurations(prefix).await?;
        let mut out = Vec::with_capacity(raw.len());
        for item in raw.iter() {
            match decode(item.clone()) {
                Ok(c) => out.push(c),
                Err(e) => warn!(
                    "Skipping undecodable webhook configuration {}: {e}",
                    item.pointer("/metadata/name")
                        .and_then(|n| n.as_str())
                        .unwrap_or("<unnamed>")
                ),
            }
        }
        Ok(out)
    }

    /// `GetNamespaceLabels` (predicates/namespace/matcher.go:62-93). A
    /// Namespace create/update takes the labels from the request object;
    /// anything else reads the stored namespace. NotFound is returned as
    /// NotFound (404, matcher.go:116-124) and any other storage error as an
    /// internal error (matcher.go:125-127); the caller returns it, so the
    /// request fails closed.
    async fn namespace_selector_labels(
        &self,
        operation: &Operation,
        gvr: &GroupVersionResource,
        ns_name: &str,
        object: Option<&Value>,
    ) -> Result<std::collections::HashMap<String, String>> {
        let labels_of = |v: &Value| -> std::collections::HashMap<String, String> {
            v.pointer("/metadata/labels")
                .and_then(|l| l.as_object())
                .map(|l| {
                    l.iter()
                        .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                        .collect()
                })
                .unwrap_or_default()
        };
        if gvr.resource == "namespaces"
            && matches!(operation, Operation::Create | Operation::Update)
        {
            return Ok(object.map(labels_of).unwrap_or_default());
        }
        let key = kubernetes_rs_storage::build_key("namespaces", None, ns_name);
        match self.storage.get::<Value>(&key).await {
            Ok(ns) => Ok(labels_of(&ns)),
            Err(e @ kubernetes_rs_common::Error::NotFound(_)) => Err(e),
            Err(e) => Err(kubernetes_rs_common::Error::Internal(e.to_string())),
        }
    }

    /// Check if a webhook matches the given request
    /// The `namespaceSelector` and `objectSelector` halves of
    /// `matching.Matcher.Matches` (admission/plugin/policy/matching/matching.go:76-110,
    /// `MatchNamespaceSelector` :96-130 via namespace/matcher.go:62-130,
    /// `MatchObjectSelector` object/matcher.go:46-59), applied to each of the
    /// policy's `matchConstraints` and the binding's `matchResources`.
    ///
    /// An absent selector is `{}` (apiserver defaulting), which selects
    /// everything. A cluster-scoped resource other than a Namespace is never
    /// excluded by the namespace selector; a Namespace create/update reads the
    /// labels from the object (the stored namespace does not have them yet).
    #[allow(clippy::too_many_arguments)]
    async fn vap_selectors_match(
        &self,
        constraints: Option<&Value>,
        match_resources: Option<&Value>,
        operation: &Operation,
        resource: &str,
        namespace: Option<&str>,
        object: Option<&Value>,
        old_object: Option<&Value>,
    ) -> bool {
        use kubernetes_rs_common::types::LabelSelector;
        let selector_of = |c: Option<&Value>, key: &str| -> Option<LabelSelector> {
            c.and_then(|c| c.get(key))
                .and_then(|v| serde_json::from_value(v.clone()).ok())
        };
        let labels_of = |v: Option<&Value>| -> std::collections::HashMap<String, String> {
            v.and_then(|o| o.pointer("/metadata/labels"))
                .and_then(|l| l.as_object())
                .map(|l| {
                    l.iter()
                        .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                        .collect()
                })
                .unwrap_or_default()
        };
        let ns_name = namespace.unwrap_or("");
        let is_namespace = resource == "namespaces";
        let mut ns_labels: Option<std::collections::HashMap<String, String>> = None;
        for c in [constraints, match_resources] {
            if let Some(sel) = selector_of(c, "namespaceSelector") {
                let everything =
                    kubernetes_rs_common::types::label_selector_as_selector(Some(&sel))
                        .is_ok_and(|s| s.is_everything());
                if (!ns_name.is_empty() || is_namespace) && !everything {
                    if ns_labels.is_none() {
                        let labels = if is_namespace
                            && matches!(operation, Operation::Create | Operation::Update)
                        {
                            labels_of(object)
                        } else {
                            let key = kubernetes_rs_storage::build_key("namespaces", None, ns_name);
                            labels_of(self.storage.get::<Value>(&key).await.ok().as_ref())
                        };
                        ns_labels = Some(labels);
                    }
                    if let Some(labels) = &ns_labels {
                        if !sel.matches_labels(labels) {
                            return false;
                        }
                    }
                }
            }
            if let Some(sel) = selector_of(c, "objectSelector") {
                // object/matcher.go:46-59: new OR old object. An unparsable
                // selector is an InternalError upstream; fail closed: the
                // policy is not skipped (unwrap_or(true)).
                let sel_json = serde_json::to_value(&sel).ok();
                if !crate::webhook_match::match_object_selector(
                    sel_json.as_ref(),
                    object,
                    old_object,
                )
                .unwrap_or(true)
                {
                    return false;
                }
            }
        }
        true
    }

    /// Whether any rule of the webhook matches the request: the `rules.Matcher`
    /// (predicates/rules/rules.go `Matcher.Matches`, ported in
    /// [`rules_matcher`]) over the request's group/version/resource, its
    /// subresource, namespace and operation.
    fn webhook_matches(
        &self,
        rules: &[kubernetes_rs_common::resources::RuleWithOperations],
        operation: &Operation,
        _gvk: &GroupVersionKind,
        gvr: &GroupVersionResource,
        namespace: Option<&str>,
    ) -> bool {
        // The request's resource may carry the subresource ("pods/attach").
        let (resource, subresource) = gvr.resource.split_once('/').unwrap_or((&gvr.resource, ""));
        let attr = rules_matcher::RuleAttributes {
            group: gvr.group.clone(),
            version: gvr.version.clone(),
            resource: resource.to_string(),
            subresource: subresource.to_string(),
            namespace: namespace.unwrap_or("").to_string(),
            operation: operation.clone(),
        };
        rules.iter().any(|rule| rules_matcher::matches(rule, &attr))
    }
}

/// Apply a single RFC 6902 operation to an object.
///
/// Delegates to `kubernetes_rs_common::patch` (the same applier the PATCH
/// handler uses) so array indexes, `-` append, `~0`/`~1` escapes and
/// move/copy/test behave as in evanphx/json-patch, which upstream's
/// mutating dispatcher uses: `DecodePatch` / `Apply` at
/// staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/mutating/dispatcher.go:336,359.
fn apply_json_patch(object: &mut Value, patch: &PatchOperation) -> Result<()> {
    use kubernetes_rs_common::patch::{apply_patch, PatchType};

    let doc = Value::Array(vec![serde_json::to_value(patch)?]);
    *object = apply_patch(object, &doc, PatchType::JsonPatch).map_err(|e| {
        kubernetes_rs_common::Error::InvalidResource(format!(
            "JSON patch {:?} {} failed: {}",
            patch.op, patch.path, e
        ))
    })?;
    Ok(())
}

impl<S: Storage> AdmissionWebhookManager<S> {
    /// Run ValidatingAdmissionPolicy checks for an admission request.
    /// Evaluates CEL expressions from matching policies and rejects if any Deny action matches.
    ///
    /// `resource` is the plural resource name (e.g. "configmaps", "pods", "deployments").
    /// If provided, it is used for more accurate resource rule matching.
    /// `namespace` is the namespace of the object (for namespaced resources).
    /// `old_object` is the previous version (for UPDATE operations).
    pub async fn run_validating_admission_policies(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        object: Option<&Value>,
    ) -> Result<()> {
        self.run_validating_admission_policies_ext(operation, gvk, object, None, None, None)
            .await
    }

    /// Extended VAP evaluation with resource name and namespace for precise matching.
    ///
    /// Delegates to `run_validating_admission_policies_authz` with no
    /// authorizer; that entry carries the controller metrics.
    pub async fn run_validating_admission_policies_ext(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        object: Option<&Value>,
        old_object: Option<&Value>,
        resource: Option<&str>,
        namespace: Option<&str>,
    ) -> Result<()> {
        self.run_validating_admission_policies_authz(
            operation, gvk, object, old_object, resource, namespace, None,
        )
        .await
    }

    /// VAP evaluation with the request authorizer bound to the CEL
    /// `authorizer` / `authorizer.requestResource` variables
    /// (`Validate`'s `authz`, validator.go:77, 85, 104). `None` is
    /// `inputs.Authorizer == nil` (activation.go:52): neither is bound.
    ///
    /// Timed as `WithControllerMetrics(plugin, "ValidatingAdmissionPolicy")`
    /// (admission/metrics/metrics.go:63-66, :102-113); the metrics wrap this
    /// single entry so `_ext` (authz `None`) is not counted twice.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_validating_admission_policies_authz(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        object: Option<&Value>,
        old_object: Option<&Value>,
        resource: Option<&str>,
        namespace: Option<&str>,
        authz: Option<&crate::cel_evaluators::VapAuthorizer>,
    ) -> Result<()> {
        admission_metrics::with_controller_metrics(
            "ValidatingAdmissionPolicy",
            operation,
            admission_metrics::STEP_VALIDATE,
            self.evaluate_validating_admission_policies(
                operation, gvk, object, old_object, resource, namespace, authz,
            ),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_validating_admission_policies(
        &self,
        operation: &Operation,
        gvk: &GroupVersionKind,
        object: Option<&Value>,
        old_object: Option<&Value>,
        resource: Option<&str>,
        namespace: Option<&str>,
        authz: Option<&crate::cel_evaluators::VapAuthorizer>,
    ) -> Result<()> {
        use kubernetes_rs_cel::CELEvaluator;

        // Load all ValidatingAdmissionPolicies
        let policies: Vec<Value> = self
            .storage
            .list("/registry/validatingadmissionpolicies/")
            .await
            .unwrap_or_default();

        if policies.is_empty() {
            return Ok(());
        }

        // Load all ValidatingAdmissionPolicyBindings
        let bindings: Vec<Value> = self
            .storage
            .list("/registry/validatingadmissionpolicybindings/")
            .await
            .unwrap_or_default();

        let mut evaluator = CELEvaluator::new();

        // Derive resource name from kind if not provided
        let derived_resource = resource
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("{}s", gvk.kind.to_lowercase()));

        let op_str = match operation {
            Operation::Create => "CREATE",
            Operation::Update => "UPDATE",
            Operation::Delete => "DELETE",
            _ => "",
        };

        // `Dispatch` runs every binding of a policy (`for _, binding := range
        // hook.Bindings`, policy_dispatcher.go:Dispatch), each with its own
        // `BindingMatches`, `CollectParams` and `parameterNotFoundAction`.
        let policy_binding_pairs: Vec<(&Value, &Value)> = policies
            .iter()
            .flat_map(|policy| {
                let policy_name = policy
                    .get("metadata")
                    .and_then(|m| m.get("name"))
                    .and_then(|n| n.as_str())
                    .unwrap_or("");
                bindings
                    .iter()
                    .filter(move |b| {
                        b.get("spec")
                            .and_then(|s| s.get("policyName"))
                            .and_then(|n| n.as_str())
                            == Some(policy_name)
                    })
                    .map(move |b| (policy, b))
            })
            .collect();
        // `DefinitionMatches` (generic/policy_matcher.go:62-65) runs for every
        // policy before its bindings (policy_dispatcher.go:137): no matchConstraints
        // is a configuration error, applied per failurePolicy
        // (validating/dispatcher.go `addConfigError`: Ignore skips, Fail denies).
        let mut skipped_policies: std::collections::HashSet<&str> =
            std::collections::HashSet::new();
        for policy in policies.iter() {
            // `GetMatchConstraints() == nil`: absent or JSON null.
            if policy
                .pointer("/spec/matchConstraints")
                .is_some_and(|v| !v.is_null())
            {
                continue;
            }
            let policy_name = policy
                .pointer("/metadata/name")
                .and_then(|n| n.as_str())
                .unwrap_or("");
            if policy
                .pointer("/spec/failurePolicy")
                .and_then(|f| f.as_str())
                == Some("Ignore")
            {
                skipped_policies.insert(policy_name);
                continue;
            }
            return Err(kubernetes_rs_common::Error::InvalidResource(format!(
                "ValidatingAdmissionPolicy '{policy_name}' denied request: failed to configure policy: policy contained no match constraints, a required field"
            )));
        }
        for (policy, binding) in policy_binding_pairs {
            let policy_name = policy
                .get("metadata")
                .and_then(|m| m.get("name"))
                .and_then(|n| n.as_str())
                .unwrap_or("");
            if skipped_policies.contains(policy_name) {
                continue;
            }

            let mut vap_equivalent: Option<equivalent::EquivalentMatch> = None;
            // `matching.Matcher.Matches` (matching.go:73-110): excludeResourceRules,
            // resourceRules (apiVersions, scope, subresource, resourceNames,
            // matchPolicy) for the policy's `matchConstraints` and the
            // binding's `matchResources` (policy_matcher.go DefinitionMatches /
            // BindingMatches).
            {
                let rule_gvr = GroupVersionResource {
                    group: gvk.group.clone(),
                    version: gvk.version.clone(),
                    resource: derived_resource.clone(),
                };
                let rule_name = object
                    .and_then(|o| o.pointer("/metadata/name"))
                    .and_then(|n| n.as_str())
                    .filter(|n| !n.is_empty())
                    .or_else(|| {
                        old_object
                            .and_then(|o| o.pointer("/metadata/name"))
                            .and_then(|n| n.as_str())
                    })
                    .unwrap_or("");
                let internal = |e: String| {
                    kubernetes_rs_common::Error::Internal(format!(
                        "unable to determine equivalent resources of {}: {e}",
                        rule_gvr.resource
                    ))
                };
                // `DefinitionMatches` returns the matched resource and kind
                // (policy_matcher.go:67-81); `BindingMatches` only a bool.
                let provider = self.equivalence();
                let defn = equivalent::criteria_resources_match(
                    provider.as_ref(),
                    policy.pointer("/spec/matchConstraints"),
                    operation,
                    &rule_gvr,
                    namespace,
                    rule_name,
                )
                .await
                .map_err(internal)?;
                if !defn.matched()
                    || !equivalent::criteria_resources_match(
                        provider.as_ref(),
                        binding.pointer("/spec/matchResources"),
                        operation,
                        &rule_gvr,
                        namespace,
                        rule_name,
                    )
                    .await
                    .map_err(internal)?
                    .matched()
                {
                    continue;
                }
                if let equivalent::RuleMatch::Equivalent(eq) = defn {
                    vap_equivalent = Some(eq);
                }
            }

            // `matching.Matcher.Matches` (matching.go:76-110) selects on the
            // namespace and object labels for the policy's `matchConstraints`
            // (`DefinitionMatches`, policy_matcher.go:57-72) and for the
            // binding's `matchResources` (`BindingMatches`, :74-88).
            if !self
                .vap_selectors_match(
                    policy.pointer("/spec/matchConstraints"),
                    binding.pointer("/spec/matchResources"),
                    operation,
                    &derived_resource,
                    namespace,
                    object,
                    old_object,
                )
                .await
            {
                continue;
            }

            // `admission.NewVersionedAttributes(a, matchKind, o)`
            // (validating/dispatcher.go:166-173): CEL sees the object converted
            // to the matched kind; a conversion failure is a configuration
            // error (`addConfigError`: Ignore skips, Fail denies).
            let (eff_gvk, eff_object, eff_old_object, eff_resource);
            let (gvk, object, old_object, derived_resource) = match &vap_equivalent {
                None => (gvk, object, old_object, derived_resource.clone()),
                Some(eq) => {
                    let converted = async {
                        let Some(p) = self.equivalence() else {
                            return Err("no equivalence provider".to_string());
                        };
                        let mut out = Vec::new();
                        for o in [object, old_object] {
                            out.push(match o {
                                None => None,
                                Some(v) => Some(p.convert(v.clone(), &eq.gvk).await?),
                            });
                        }
                        let old = out.pop().flatten();
                        let new = out.pop().flatten();
                        Ok((new, old))
                    }
                    .await;
                    match converted {
                        Ok((n, o)) => {
                            eff_gvk = eq.gvk.clone();
                            eff_object = n;
                            eff_old_object = o;
                            eff_resource = eq.gvr.resource.clone();
                            (
                                &eff_gvk,
                                eff_object.as_ref(),
                                eff_old_object.as_ref(),
                                eff_resource.clone(),
                            )
                        }
                        Err(e) => {
                            if policy
                                .pointer("/spec/failurePolicy")
                                .and_then(|f| f.as_str())
                                == Some("Ignore")
                            {
                                continue;
                            }
                            return Err(kubernetes_rs_common::Error::InvalidResource(format!(
                                "ValidatingAdmissionPolicy '{policy_name}' denied request: failed to configure policy: failed to convert object version: {e}"
                            )));
                        }
                    }
                }
            };

            // Check matchConditions from the policy spec.
            // Source of truth: `crate::cel_evaluators::MatchConditionEvaluator`.
            let obj_name = object
                .and_then(|o| o.pointer("/metadata/name"))
                .and_then(|n| n.as_str())
                .unwrap_or("");
            // The request's name (`attr.GetName()`): the object's, else the
            // old object's on DELETE.
            let request_name = if obj_name.is_empty() {
                old_object
                    .and_then(|o| o.pointer("/metadata/name"))
                    .and_then(|n| n.as_str())
                    .unwrap_or("")
            } else {
                obj_name
            };
            let authz_user = authz.map(|a| UserInfo {
                username: a.user.username.clone(),
                uid: a.user.uid.clone(),
                groups: a.user.groups.clone(),
            });
            let match_outcome = self.evaluate_match_conditions(
                policy,
                object,
                old_object,
                operation,
                gvk,
                namespace,
                obj_name,
                authz_user.as_ref(),
                authz.map(|a| (a, derived_resource.as_str(), request_name)),
            );
            match match_outcome {
                crate::cel_evaluators::MatchOutcome::Matched => {}
                crate::cel_evaluators::MatchOutcome::NotMatched => continue,
                // validator.go:85-97: a matchConditions error is a decision
                // with `policyDecisionActionForError(failurePolicy)` (:60-65),
                // `Fail` (the default, :77-79) denying and `Ignore` admitting.
                crate::cel_evaluators::MatchOutcome::Error(message) => {
                    let ignore = policy
                        .get("spec")
                        .and_then(|s| s.get("failurePolicy"))
                        .and_then(|f| f.as_str())
                        == Some("Ignore");
                    tracing::warn!(
                        "CEL matchCondition error for policy {}: {}",
                        policy_name,
                        message
                    );
                    if !ignore {
                        return Err(kubernetes_rs_common::Error::InvalidResource(format!(
                            "ValidatingAdmissionPolicy {} evaluation error: {}",
                            policy_name, message
                        )));
                    }
                    continue;
                }
            }

            // Build CEL context with object variable
            let mut context = kubernetes_rs_cel::CELContext::new();
            if let Some(obj) = object {
                let _ = context.add_json_variable("object", obj);
            }

            // Add oldObject for UPDATE operations
            if let Some(old) = old_object {
                let _ = context.add_json_variable("oldObject", old);
            } else {
                // For non-update ops, oldObject is null
                let _ = context.add_json_variable("oldObject", &serde_json::Value::Null);
            }

            // Add request context (K8s conformance tests access request.operation, etc.)
            let request_val = serde_json::json!({
                "operation": op_str,
                "kind": {
                    "group": gvk.group,
                    "version": gvk.version,
                    "kind": gvk.kind,
                },
                "resource": {
                    "group": gvk.group,
                    "version": gvk.version,
                    "resource": derived_resource,
                },
                "namespace": namespace.unwrap_or(""),
                "name": object.and_then(|o| o.get("metadata")).and_then(|m| m.get("name")).and_then(|n| n.as_str()).unwrap_or(""),
                "userInfo": match &authz_user {
                    Some(u) => serde_json::json!({
                        "username": u.username,
                        "uid": u.uid,
                        "groups": u.groups,
                    }),
                    None => serde_json::json!({
                        "username": "system:admin",
                        "groups": ["system:masters", "system:authenticated"],
                    }),
                },
            });
            let _ = context.add_json_variable("request", &request_val);

            // `CollectParams` (policy/generic/policy_dispatcher.go:267-380): the
            // params this binding evaluates with; an error is a config error
            // that `failurePolicy` decides on (:127-139, :222-238).
            let param_values = match self.collect_vap_params(policy, binding, namespace).await {
                Ok(v) => v,
                Err(message) => {
                    let ignore = policy
                        .get("spec")
                        .and_then(|s| s.get("failurePolicy"))
                        .and_then(|f| f.as_str())
                        == Some("Ignore");
                    tracing::warn!("VAP {} param error: {}", policy_name, message);
                    if !ignore {
                        return Err(kubernetes_rs_common::Error::InvalidResource(format!(
                            "ValidatingAdmissionPolicy {} param error: {}",
                            policy_name, message
                        )));
                    }
                    continue;
                }
            };
            // Each param is evaluated separately (:187-196); none (a
            // `parameterNotFoundAction: Allow` miss) evaluates nothing.
            for param_val in param_values {
                let mut context = context.clone();
                let _ = context.add_json_variable("params", &param_val);

                // Add namespaceObject — the Namespace object for the request's namespace.
                // K8s conformance tests use expressions like `namespaceObject.metadata.name`.
                if let Some(ns) = namespace {
                    if !ns.is_empty() {
                        let ns_key = format!("/registry/namespaces/{}", ns);
                        if let Ok(ns_val) = self.storage.get::<serde_json::Value>(&ns_key).await {
                            let _ = context.add_json_variable(
                                "namespaceObject",
                                &serde_json::to_value(&ns_val).unwrap_or(serde_json::Value::Null),
                            );
                        } else {
                            // If namespace not found in storage, provide a minimal object
                            // so that expressions like namespaceObject.metadata.name don't error.
                            let minimal_ns = serde_json::json!({
                                "apiVersion": "v1",
                                "kind": "Namespace",
                                "metadata": {
                                    "name": ns,
                                }
                            });
                            let _ = context.add_json_variable("namespaceObject", &minimal_ns);
                        }
                    }
                }

                // activation.go:52-55: `authorizer` and `authorizer.requestResource`
                // exist only when `inputs.Authorizer != nil`; plugin.go:118 and
                // validator.go:85, 104 give them to the variables, matchConditions,
                // validations and auditAnnotations.
                if let Some(a) = authz {
                    crate::cel_evaluators::bind_authorizer(
                        &mut context,
                        a,
                        &gvk.group,
                        &derived_resource,
                        namespace.unwrap_or(""),
                        request_name,
                    );
                }

                // `spec.variables` are composited lazily per activation
                // (`cel/composition.go`, `cel_evaluators::validate_budgeted`):
                // each is evaluated the first time an expression reads it.
                let variable_defs: Vec<(String, String)> = policy
                    .get("spec")
                    .and_then(|s| s.get("variables"))
                    .and_then(|v| v.as_array())
                    .map(|vars| {
                        vars.iter()
                            .filter_map(|v| {
                                let name = v.get("name").and_then(|n| n.as_str()).unwrap_or("");
                                let expr =
                                    v.get("expression").and_then(|e| e.as_str()).unwrap_or("");
                                (!name.is_empty() && !expr.is_empty())
                                    .then(|| (name.to_string(), expr.to_string()))
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                // `messageExpression` is compiled with `HasAuthorizer: false`
                // (plugin.go:119) and bound without it (validator.go:105, 122).
                let mut message_context = context.clone();
                message_context
                    .variables
                    .remove(kubernetes_rs_cel::cel_authz_library::AUTHORIZER_VAR);
                message_context
                    .variables
                    .remove(kubernetes_rs_cel::cel_authz_library::REQUEST_RESOURCE_AUTHORIZER_VAR);

                // Check failure policy
                let failure_policy = policy
                    .get("spec")
                    .and_then(|s| s.get("failurePolicy"))
                    .and_then(|f| f.as_str())
                    .unwrap_or("Fail");

                // Evaluate validations, then auditAnnotations, under the shared
                // RuntimeCELCostBudget. Source of truth: `validating/validator.go`
                // `Validate`, see `crate::cel_evaluators::validate_budgeted`.
                let validation_nodes: Vec<&serde_json::Value> = policy
                    .get("spec")
                    .and_then(|s| s.get("validations"))
                    .and_then(|v| v.as_array())
                    .map(|v| {
                        v.iter()
                            .filter(|x| {
                                !x.get("expression")
                                    .and_then(|e| e.as_str())
                                    .unwrap_or("")
                                    .is_empty()
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let validation_items: Vec<crate::cel_evaluators::ValidationItem<'_>> =
                    validation_nodes
                        .iter()
                        .map(|v| crate::cel_evaluators::ValidationItem {
                            expression: v.get("expression").and_then(|e| e.as_str()).unwrap_or(""),
                            message_expression: v.get("messageExpression").and_then(|m| m.as_str()),
                            message: v.get("message").and_then(|m| m.as_str()),
                        })
                        .collect();
                let audit_items: Vec<(&str, &str)> = policy
                    .get("spec")
                    .and_then(|s| s.get("auditAnnotations"))
                    .and_then(|a| a.as_array())
                    .map(|a| {
                        a.iter()
                            .map(|x| {
                                (
                                    x.get("key").and_then(|k| k.as_str()).unwrap_or(""),
                                    x.get("valueExpression")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or(""),
                                )
                            })
                            .filter(|(k, v)| !k.is_empty() && !v.is_empty())
                            .collect()
                    })
                    .unwrap_or_default();

                // validator.go:108-119, 185-195: running out of budget is the one
                // decision, an error handled by `failurePolicy`
                // (`policyDecisionActionForError`); it replaces every other decision.
                let evaluated = crate::cel_evaluators::validate_budgeted(
                    &validation_items,
                    &mut evaluator,
                    &context,
                    &message_context,
                    &variable_defs,
                )
                .and_then(|outcomes| {
                    crate::cel_evaluators::audit_annotations_budgeted(
                        &audit_items,
                        &mut evaluator,
                        &context,
                        &variable_defs,
                    )
                    .map(|audits| (outcomes, audits))
                });
                let (validation_outcomes, audit_outcomes) = match evaluated {
                    Ok(r) => r,
                    Err(message) => {
                        tracing::warn!(
                            "CEL evaluation error for policy {}: {}",
                            policy_name,
                            message
                        );
                        if failure_policy == "Fail" {
                            return Err(kubernetes_rs_common::Error::InvalidResource(format!(
                                "ValidatingAdmissionPolicy {} evaluation error: {}",
                                policy_name, message
                            )));
                        }
                        continue;
                    }
                };

                {
                    for (validation, outcome) in
                        validation_nodes.into_iter().zip(validation_outcomes)
                    {
                        let expression = validation
                            .get("expression")
                            .and_then(|e| e.as_str())
                            .unwrap_or("");
                        match outcome {
                            crate::cel_evaluators::ValidationOutcome::Pass => {
                                tracing::debug!(
                                    "VAP {} expression '{}' passed",
                                    policy_name,
                                    expression
                                );
                            }
                            crate::cel_evaluators::ValidationOutcome::Fail { message } => {
                                tracing::info!(
                                    "VAP {} expression '{}' DENIED for {} in ns {:?}",
                                    policy_name,
                                    expression,
                                    derived_resource,
                                    namespace
                                );
                                // Check validation actions: first from the binding, then from
                                // the validation rule itself, defaulting to Deny if neither set.
                                let actions = binding
                                    .get("spec")
                                    .and_then(|s| s.get("validationActions"))
                                    .and_then(|a| a.as_array())
                                    .or_else(|| {
                                        validation
                                            .get("validationActions")
                                            .and_then(|a| a.as_array())
                                    });
                                let has_deny = actions.is_none_or(|acts| {
                                    acts.iter().any(|a| a.as_str() == Some("Deny"))
                                });
                                if has_deny {
                                    return Err(kubernetes_rs_common::Error::InvalidResource(
                                        format!(
                                            "ValidatingAdmissionPolicy {} denied: {}",
                                            policy_name, message
                                        ),
                                    ));
                                }
                            }
                            crate::cel_evaluators::ValidationOutcome::Error { message } => {
                                tracing::warn!(
                                    "CEL evaluation error for policy {}: {}",
                                    policy_name,
                                    message
                                );
                                // On error, honour the policy's failure policy.
                                if failure_policy == "Fail" {
                                    return Err(kubernetes_rs_common::Error::InvalidResource(
                                        format!(
                                            "ValidatingAdmissionPolicy {} evaluation error: {}",
                                            policy_name, message
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                }

                // Report auditAnnotations (evaluated above).
                //
                // Upstream emits resolved annotations on the audit event under
                // `<policy-name>/<key>` once we have an audit sink, we will plumb
                // these through; for now they're logged at info level so the
                // expression is exercised (catching regressions) without being
                // silently dropped. A `valueExpression` returning `null` skips the
                // annotation per upstream `validator.go`.
                {
                    for outcome in audit_outcomes {
                        match outcome {
                            crate::cel_evaluators::AuditAnnotationOutcome::Emit { key, value } => {
                                tracing::info!(
                                    "VAP {} audit annotation {}/{} = {}",
                                    policy_name,
                                    policy_name,
                                    key,
                                    value
                                );
                            }
                            crate::cel_evaluators::AuditAnnotationOutcome::Skip => {
                                tracing::debug!(
                                "VAP {} audit annotation skipped (valueExpression returned null)",
                                policy_name
                            );
                            }
                            crate::cel_evaluators::AuditAnnotationOutcome::Error { message } => {
                                tracing::warn!(
                                    "VAP {} audit annotation error: {}",
                                    policy_name,
                                    message
                                );
                                if failure_policy == "Fail" {
                                    return Err(kubernetes_rs_common::Error::InvalidResource(
                                        format!(
                                    "ValidatingAdmissionPolicy {} auditAnnotation error: {}",
                                    policy_name, message
                                ),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Port of `CollectParams` (policy/generic/policy_dispatcher.go:267-380)
    /// over the stored params. `Value::Null` is the nil param.
    async fn collect_vap_params(
        &self,
        policy: &Value,
        binding: &Value,
        request_namespace: Option<&str>,
    ) -> std::result::Result<Vec<Value>, String> {
        let (Some(param_kind), Some(param_ref)) = (
            policy.pointer("/spec/paramKind").filter(|v| !v.is_null()),
            binding.pointer("/spec/paramRef").filter(|v| !v.is_null()),
        ) else {
            // ParamKind unset, or the binding does not use it: nil params.
            return Ok(vec![Value::Null]);
        };
        let api_version = param_kind
            .get("apiVersion")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let kind = param_kind
            .get("kind")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
        let Some((resource_prefix, namespaced)) = self
            .resolve_param_resource(group, version, kind)
            .await
            .map_err(|e| {
                format!("unable to resolve paramKind `{api_version}, Kind={kind}`: {e}")
            })?
        else {
            return Err(format!(
                "paramKind kind `{api_version}, Kind={kind}` not known"
            ));
        };
        let ref_ns = param_ref
            .get("namespace")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty());
        let ref_name = param_ref
            .get("name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty());
        let selector = param_ref.get("selector").filter(|v| !v.is_null());
        let base = if namespaced {
            let ns = ref_ns
                .or(request_namespace.filter(|s| !s.is_empty()))
                .ok_or_else(|| {
                    "cannot use namespaced paramRef in policy binding that matches cluster-scoped resources"
                        .to_string()
                })?;
            format!("/registry/{resource_prefix}/{ns}")
        } else {
            if ref_ns.is_some() {
                return Err(
                    "paramRef.namespace must not be provided for a cluster-scoped `paramKind`"
                        .to_string(),
                );
            }
            format!("/registry/{resource_prefix}")
        };
        let params: Vec<Value> = if let Some(name) = ref_name {
            if selector.is_some() {
                return Err("paramRef.name and paramRef.selector are mutually exclusive".into());
            }
            match self.storage.get::<Value>(&format!("{base}/{name}")).await {
                Ok(v) => vec![v],
                Err(kubernetes_rs_common::Error::NotFound(_)) => Vec::new(),
                Err(e) => return Err(e.to_string()),
            }
        } else if let Some(sel) = selector {
            let sel: kubernetes_rs_common::types::LabelSelector =
                serde_json::from_value(sel.clone()).map_err(|e| e.to_string())?;
            let parsed = kubernetes_rs_common::types::label_selector_as_selector(Some(&sel))
                .map_err(|e| e.to_string())?;
            let all: Vec<Value> = self
                .storage
                .list(&format!("{base}/"))
                .await
                .map_err(|e| e.to_string())?;
            all.into_iter()
                .filter(|o| {
                    let labels: std::collections::HashMap<String, String> = o
                        .pointer("/metadata/labels")
                        .and_then(|l| serde_json::from_value(l.clone()).ok())
                        .unwrap_or_default();
                    parsed.matches(Some(&labels))
                })
                .collect()
        } else {
            return Err("one of name or selector must be provided".into());
        };
        if params.is_empty()
            && param_ref
                .get("parameterNotFoundAction")
                .and_then(|v| v.as_str())
                == Some("Deny")
        {
            return Err(
                "no params found for policy binding with `Deny` parameterNotFoundAction".into(),
            );
        }
        Ok(params)
    }

    /// The storage key segment and scope of the resource a `paramKind` names:
    /// a built-in via discovery (`discoveryResourceResolver`,
    /// pkg/registry/admissionregistration/resolver/resolver.go:36-60), else a
    /// served CRD.
    async fn resolve_param_resource(
        &self,
        group: &str,
        version: &str,
        kind: &str,
    ) -> std::result::Result<Option<(String, bool)>, String> {
        if let Some(r) =
            kubernetes_rs_discovery::resolve_kind_to_resource_scoped(group, version, kind)
        {
            return Ok(Some(r));
        }
        // A failed lookup is an error (the discovery resolver's lookup error),
        // not "kind not known".
        let crds: Vec<Value> = self
            .storage
            .list("/registry/customresourcedefinitions/")
            .await
            .map_err(|e| e.to_string())?;
        // Only an Established CRD is in discovery, under its acceptedNames
        // (customresource_discovery_controller.go sync: skips CRDs that are
        // not Established and uses `Status.AcceptedNames`).
        Ok(crds.iter().find_map(|crd| {
            if !kubernetes_rs_discovery::crd_established(crd) {
                return None;
            }
            let accepted = |k: &str| crd.pointer(&format!("/status/acceptedNames/{k}"));
            if crd.pointer("/spec/group").and_then(|v| v.as_str()) != Some(group)
                || accepted("kind").and_then(|v| v.as_str()) != Some(kind)
            {
                return None;
            }
            let served = crd
                .pointer("/spec/versions")
                .and_then(|v| v.as_array())
                .is_some_and(|vs| {
                    // Only a served version is discoverable.
                    vs.iter().any(|v| {
                        v.get("name").and_then(|n| n.as_str()) == Some(version)
                            && v.get("served").and_then(|s| s.as_bool()).unwrap_or(false)
                    })
                });
            if !served {
                return None;
            }
            let plural = accepted("plural")?.as_str()?;
            let namespaced = crd.pointer("/spec/scope").and_then(|v| v.as_str()) != Some("Cluster");
            Some((
                format!("{}_{}", group.replace('.', "_"), plural),
                namespaced,
            ))
        }))
    }

    /// Evaluate matchConditions for a VAP. `Matched` if all conditions pass
    /// (or none exist), `NotMatched` if one is false, `Error` if evaluation
    /// failed (the caller applies the policy's failurePolicy).
    ///
    /// Thin wrapper around [`crate::cel_evaluators::MatchConditionEvaluator`] — the source
    /// of truth for the CEL semantics. The VAP-specific concern handled here
    /// is the JSON shape of `spec.matchConditions[]`: each entry has a `name`
    /// and `expression` field, which we deserialize into the typed
    /// `MatchCondition` struct before evaluating.
    #[allow(clippy::too_many_arguments)]
    fn evaluate_match_conditions(
        &self,
        policy: &Value,
        object: Option<&Value>,
        old_object: Option<&Value>,
        operation: &Operation,
        gvk: &GroupVersionKind,
        namespace: Option<&str>,
        name: &str,
        user_info: Option<&UserInfo>,
        authz: Option<(&crate::cel_evaluators::VapAuthorizer, &str, &str)>,
    ) -> crate::cel_evaluators::MatchOutcome {
        let raw_conditions = match policy
            .get("spec")
            .and_then(|s| s.get("matchConditions"))
            .and_then(|c| c.as_array())
        {
            Some(c) if !c.is_empty() => c,
            _ => return crate::cel_evaluators::MatchOutcome::Matched, // No conditions = always match (upstream)
        };

        let conditions: Vec<kubernetes_rs_common::resources::MatchCondition> = raw_conditions
            .iter()
            .filter_map(|v| serde_json::from_value(v.clone()).ok())
            .collect();
        if conditions.is_empty() {
            return crate::cel_evaluators::MatchOutcome::Matched;
        }

        let request = build_admission_request_for_match(
            operation, gvk, namespace, name, object, old_object, user_info,
        );

        let mut evaluator = crate::cel_evaluators::MatchConditionEvaluator::new();
        let mut context = match crate::cel_evaluators::build_context(&request, None) {
            Ok(ctx) => ctx,
            Err(e) => {
                return crate::cel_evaluators::MatchOutcome::Error(format!(
                    "failed to build CEL context: {e}"
                ))
            }
        };
        // matcher.go:80-86: `Match`'s `authz` becomes
        // `OptionalVariableBindings.Authorizer`.
        if let Some((a, resource, request_name)) = authz {
            crate::cel_evaluators::bind_authorizer(
                &mut context,
                a,
                &gvk.group,
                resource,
                namespace.unwrap_or(""),
                request_name,
            );
        }
        evaluator.evaluate_with_context(&conditions, &context)
    }
}

/// Build a typed `AdmissionRequest` from the loose params used inside the
/// admission_webhook dispatcher. Used by all three match-condition call sites
/// (VAP, validating webhook, mutating webhook) to feed
/// [`crate::cel_evaluators::MatchConditionEvaluator`].
///
/// `user_info` is optional because VAP runs in-server (no remote webhook) and
/// the original `run_validating_admission_policies_ext` does not propagate the
/// caller's identity yet — upstream's policy plugin synthesises a system-admin
/// identity in the same situation. The dummy here matches what the inline VAP
/// code was already publishing into the `request.userInfo` activation variable.
fn build_admission_request_for_match(
    operation: &Operation,
    gvk: &GroupVersionKind,
    namespace: Option<&str>,
    name: &str,
    object: Option<&Value>,
    old_object: Option<&Value>,
    user_info: Option<&UserInfo>,
) -> kubernetes_rs_common::admission::AdmissionRequest {
    let resolved_user_info = user_info.cloned().unwrap_or_else(|| UserInfo {
        username: "system:admin".to_string(),
        uid: String::new(),
        groups: vec![
            "system:masters".to_string(),
            "system:authenticated".to_string(),
        ],
    });

    kubernetes_rs_common::admission::AdmissionRequest {
        operation: operation.clone(),
        group: gvk.group.clone(),
        version: gvk.version.clone(),
        kind: gvk.kind.clone(),
        namespace: namespace.map(|s| s.to_string()),
        name: name.to_string(),
        object: object.cloned().unwrap_or(Value::Null),
        old_object: old_object.cloned(),
        user_info: resolved_user_info,
    }
}

#[cfg(test)]
mod tests {
    /// A webhook denial is `ToStatusErr`'s Status returned as an error
    /// (`return rejectionErr.Status`); the tests that assert its message read
    /// it back as a `Deny`.
    fn denial_response(e: kubernetes_rs_common::Error) -> AdmissionResponse {
        match e {
            kubernetes_rs_common::Error::Status(s) => {
                assert!(s.code.is_some_and(|c| c >= 400));
                AdmissionResponse::Deny(s.message.clone().unwrap_or_default())
            }
            other => panic!("expected a denial Status, got {other:?}"),
        }
    }

    use super::*;
    use kubernetes_rs_common::resources::RuleWithOperations;
    use kubernetes_rs_storage::memory::MemoryStorage;
    use serde_json::json;

    // webhook/testing/testcase.go "match & reinvoke if needed policy" /
    // "match & never reinvoke policy": an IfNeeded webhook is remembered, a
    // later mutation makes it due, and a Never webhook is never added.
    #[test]
    fn reinvoke_context_if_needed_webhook_is_due_after_a_later_mutation() {
        let mut rc = WebhookReinvokeContext::default();
        rc.add_reinvocable_webhook_to_previously_invoked("cfg/addLabel/0".into());
        assert!(!rc.should_reinvoke_webhook("cfg/addLabel/0"));
        rc.require_reinvoking_previously_invoked_plugins();
        assert!(rc.should_reinvoke_webhook("cfg/addLabel/0"));
        assert!(!rc.should_reinvoke_webhook("cfg/removeLabel/0"));
        // reinvocationcontext.go:59-69: the invoked set starts over.
        rc.require_reinvoking_previously_invoked_plugins();
        assert!(rc.should_reinvoke_webhook("cfg/addLabel/0"));
    }

    // reinvocationcontext.go:40-50: the last output is a snapshot; a nil
    // object only equals a nil last output.
    #[test]
    fn reinvoke_context_detects_output_changes_since_last_invocation() {
        let mut rc = WebhookReinvokeContext::default();
        assert!(!rc.is_output_changed_since_last_webhook_invocation(&None));
        let mut obj = Some(json!({"metadata": {"labels": {"a": "1"}}}));
        assert!(rc.is_output_changed_since_last_webhook_invocation(&obj));
        rc.set_last_webhook_invocation_output(obj.clone());
        assert!(!rc.is_output_changed_since_last_webhook_invocation(&obj));
        obj.as_mut().unwrap()["metadata"]["labels"]["b"] = json!("2");
        assert!(rc.is_output_changed_since_last_webhook_invocation(&obj));
        rc.set_last_webhook_invocation_output(None);
        assert!(rc.is_output_changed_since_last_webhook_invocation(&obj));
    }

    // ===== Timeout Resolution Tests =====

    #[test]
    fn test_resolve_webhook_timeout_default() {
        assert_eq!(resolve_webhook_timeout(None), Duration::from_secs(10));
    }

    #[test]
    fn test_resolve_webhook_timeout_explicit() {
        assert_eq!(resolve_webhook_timeout(Some(5)), Duration::from_secs(5));
        assert_eq!(resolve_webhook_timeout(Some(1)), Duration::from_secs(1));
        assert_eq!(resolve_webhook_timeout(Some(30)), Duration::from_secs(30));
    }

    #[test]
    fn test_resolve_webhook_timeout_clamped_to_max() {
        // K8s v1.35 caps timeoutSeconds at 30.
        assert_eq!(resolve_webhook_timeout(Some(60)), Duration::from_secs(30));
        assert_eq!(resolve_webhook_timeout(Some(120)), Duration::from_secs(30));
    }

    #[test]
    fn test_resolve_webhook_timeout_clamped_to_min() {
        // Negative and zero values clamp to 1 second.
        assert_eq!(resolve_webhook_timeout(Some(0)), Duration::from_secs(1));
        assert_eq!(resolve_webhook_timeout(Some(-5)), Duration::from_secs(1));
    }

    // ===== JSON Patch Tests =====

    fn op(
        op: kubernetes_rs_common::admission::PatchOp,
        path: &str,
        value: Option<Value>,
        from: Option<&str>,
    ) -> PatchOperation {
        PatchOperation {
            op,
            path: path.to_string(),
            value,
            from: from.map(String::from),
        }
    }

    // #2967: RFC 6902 array indexes, "-" append, move/copy/test and
    // ~0/~1 escapes (evanphx/json-patch, used by upstream
    // plugin/webhook/mutating/dispatcher.go).
    #[test]
    fn test_apply_json_patch_array_index_and_append() {
        use kubernetes_rs_common::admission::PatchOp;
        let mut obj = json!({"spec": {"containers": [{"command": ["a", "b"]}]}});
        apply_json_patch(
            &mut obj,
            &op(
                PatchOp::Replace,
                "/spec/containers/0/command/0",
                Some(json!("z")),
                None,
            ),
        )
        .unwrap();
        assert_eq!(obj["spec"]["containers"][0]["command"], json!(["z", "b"]));
        apply_json_patch(
            &mut obj,
            &op(
                PatchOp::Add,
                "/spec/containers/0/command/-",
                Some(json!("c")),
                None,
            ),
        )
        .unwrap();
        apply_json_patch(
            &mut obj,
            &op(
                PatchOp::Add,
                "/spec/containers/0/command/0",
                Some(json!("y")),
                None,
            ),
        )
        .unwrap();
        assert_eq!(
            obj["spec"]["containers"][0]["command"],
            json!(["y", "z", "b", "c"])
        );
        apply_json_patch(
            &mut obj,
            &op(PatchOp::Remove, "/spec/containers/0/command/1", None, None),
        )
        .unwrap();
        assert_eq!(
            obj["spec"]["containers"][0]["command"],
            json!(["y", "b", "c"])
        );
        assert!(apply_json_patch(
            &mut obj,
            &op(
                PatchOp::Replace,
                "/spec/containers/0/command/9",
                Some(json!("q")),
                None
            )
        )
        .is_err());
    }

    #[test]
    fn test_apply_json_patch_move_copy_test_and_escapes() {
        use kubernetes_rs_common::admission::PatchOp;
        let mut obj = json!({"metadata": {"annotations": {"a/b": "1"}}, "x": 1});
        apply_json_patch(&mut obj, &op(PatchOp::Copy, "/y", None, Some("/x"))).unwrap();
        apply_json_patch(&mut obj, &op(PatchOp::Move, "/z", None, Some("/x"))).unwrap();
        assert_eq!(obj["y"], json!(1));
        assert_eq!(obj["z"], json!(1));
        assert!(obj.get("x").is_none());
        apply_json_patch(
            &mut obj,
            &op(
                PatchOp::Replace,
                "/metadata/annotations/a~1b",
                Some(json!("2")),
                None,
            ),
        )
        .unwrap();
        assert_eq!(obj["metadata"]["annotations"]["a/b"], json!("2"));
        apply_json_patch(&mut obj, &op(PatchOp::Test, "/y", Some(json!(1)), None)).unwrap();
        assert!(
            apply_json_patch(&mut obj, &op(PatchOp::Test, "/y", Some(json!(2)), None)).is_err()
        );
    }

    #[test]
    fn test_apply_json_patch_add() {
        let mut obj = json!({
            "metadata": {
                "name": "test"
            }
        });

        let patch = PatchOperation {
            op: kubernetes_rs_common::admission::PatchOp::Add,
            path: "/metadata/labels".to_string(),
            value: Some(json!({"app": "test"})),
            from: None,
        };

        apply_json_patch(&mut obj, &patch).unwrap();

        assert_eq!(obj["metadata"]["labels"], json!({"app": "test"}));
    }

    #[test]
    fn test_apply_json_patch_remove() {
        let mut obj = json!({
            "metadata": {
                "name": "test",
                "labels": {"app": "test"}
            }
        });

        let patch = PatchOperation {
            op: kubernetes_rs_common::admission::PatchOp::Remove,
            path: "/metadata/labels".to_string(),
            value: None,
            from: None,
        };

        apply_json_patch(&mut obj, &patch).unwrap();

        assert!(obj["metadata"]["labels"].is_null());
    }

    #[test]
    fn test_apply_json_patch_replace() {
        let mut obj = json!({
            "metadata": {
                "name": "test"
            }
        });

        let patch = PatchOperation {
            op: kubernetes_rs_common::admission::PatchOp::Replace,
            path: "/metadata/name".to_string(),
            value: Some(json!("new-name")),
            from: None,
        };

        apply_json_patch(&mut obj, &patch).unwrap();

        assert_eq!(obj["metadata"]["name"], json!("new-name"));
    }

    #[test]
    fn test_apply_json_patch_nested_add() {
        let mut obj = json!({
            "metadata": {
                "name": "test",
                "annotations": {}
            }
        });

        let patch = PatchOperation {
            op: kubernetes_rs_common::admission::PatchOp::Add,
            path: "/metadata/annotations/key".to_string(),
            value: Some(json!("value")),
            from: None,
        };

        apply_json_patch(&mut obj, &patch).unwrap();

        assert_eq!(obj["metadata"]["annotations"]["key"], json!("value"));
    }

    #[test]
    fn test_apply_json_patch_replace_root() {
        let mut obj = json!({
            "metadata": {
                "name": "test"
            }
        });

        let new_obj = json!({
            "metadata": {
                "name": "replaced"
            }
        });

        let patch = PatchOperation {
            op: kubernetes_rs_common::admission::PatchOp::Replace,
            // evanphx/json-patch v4 patch.go replace: only `""` names the root;
            // `"/"` is the empty-named key (RFC 6901).
            path: "".to_string(),
            value: Some(new_obj.clone()),
            from: None,
        };

        apply_json_patch(&mut obj, &patch).unwrap();

        assert_eq!(obj, new_obj);
    }

    #[test]
    fn test_apply_json_patch_remove_error_on_root() {
        let mut obj = json!({
            "metadata": {
                "name": "test"
            }
        });

        let patch = PatchOperation {
            op: kubernetes_rs_common::admission::PatchOp::Remove,
            path: "/".to_string(),
            value: None,
            from: None,
        };

        let result = apply_json_patch(&mut obj, &patch);
        // RFC 6902: "/" addresses the empty-string key, which is absent.
        assert!(result.is_err());
    }

    // ===== Webhook Matching Tests =====

    fn create_test_manager() -> AdmissionWebhookManager<MemoryStorage> {
        let storage = Arc::new(MemoryStorage::new());
        AdmissionWebhookManager::new(storage)
    }

    #[test]
    fn test_webhook_matches_full() {
        let manager = create_test_manager();

        let rules = vec![RuleWithOperations {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".to_string()],
                api_versions: vec!["v1".to_string()],
                resources: vec!["pods".to_string()],
                scope: Some("Namespaced".to_string()),
            },
        }];

        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "Pod".to_string(),
        };

        let gvr = GroupVersionResource {
            group: "".to_string(),
            version: "v1".to_string(),
            resource: "pods".to_string(),
        };

        assert!(manager.webhook_matches(&rules, &Operation::Create, &gvk, &gvr, Some("default")));
    }

    #[test]
    fn test_webhook_matches_scope_cluster() {
        let manager = create_test_manager();

        let rules = vec![RuleWithOperations {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".to_string()],
                api_versions: vec!["v1".to_string()],
                resources: vec!["nodes".to_string()],
                scope: Some("Cluster".to_string()),
            },
        }];

        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "Node".to_string(),
        };

        let gvr = GroupVersionResource {
            group: "".to_string(),
            version: "v1".to_string(),
            resource: "nodes".to_string(),
        };

        // Should match for cluster-scoped (no namespace)
        assert!(manager.webhook_matches(&rules, &Operation::Create, &gvk, &gvr, None));

        // Should NOT match for namespaced resources
        assert!(!manager.webhook_matches(&rules, &Operation::Create, &gvk, &gvr, Some("default")));
    }

    #[test]
    fn test_webhook_matches_operation_mismatch() {
        let manager = create_test_manager();

        let rules = vec![RuleWithOperations {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".to_string()],
                api_versions: vec!["v1".to_string()],
                resources: vec!["pods".to_string()],
                scope: None,
            },
        }];

        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "Pod".to_string(),
        };

        let gvr = GroupVersionResource {
            group: "".to_string(),
            version: "v1".to_string(),
            resource: "pods".to_string(),
        };

        // Should NOT match UPDATE operation
        assert!(!manager.webhook_matches(&rules, &Operation::Update, &gvk, &gvr, Some("default")));
    }

    #[test]
    fn test_webhook_matches_multiple_rules() {
        let manager = create_test_manager();

        let rules = vec![
            RuleWithOperations {
                operations: vec![OperationType::Create],
                rule: Rule {
                    api_groups: vec!["apps".to_string()],
                    api_versions: vec!["v1".to_string()],
                    resources: vec!["deployments".to_string()],
                    scope: None,
                },
            },
            RuleWithOperations {
                operations: vec![OperationType::Create],
                rule: Rule {
                    api_groups: vec!["".to_string()],
                    api_versions: vec!["v1".to_string()],
                    resources: vec!["pods".to_string()],
                    scope: None,
                },
            },
        ];

        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "Pod".to_string(),
        };

        let gvr = GroupVersionResource {
            group: "".to_string(),
            version: "v1".to_string(),
            resource: "pods".to_string(),
        };

        // Should match the second rule
        assert!(manager.webhook_matches(&rules, &Operation::Create, &gvk, &gvr, Some("default")));
    }

    // ===== Webhook Client Tests =====

    #[test]
    fn test_build_webhook_url_direct() {
        let client = AdmissionWebhookClient::new();
        let config = WebhookClientConfig {
            url: Some("https://example.com/webhook".to_string()),
            service: None,
            ca_bundle: None,
        };

        let url = client.build_webhook_target(&config).unwrap().url;
        assert_eq!(url, "https://example.com/webhook");
    }

    #[test]
    fn test_build_webhook_url_service() {
        let client = AdmissionWebhookClient::new();
        let config = WebhookClientConfig {
            url: None,
            service: Some(kubernetes_rs_common::resources::ServiceReference {
                namespace: "webhook-system".to_string(),
                name: "webhook-service".to_string(),
                path: Some("/validate".to_string()),
                port: Some(8443),
            }),
            ca_bundle: None,
        };

        let url = client.build_webhook_target(&config).unwrap().url;
        assert_eq!(
            url,
            "https://webhook-service.webhook-system.svc:8443/validate"
        );
    }

    #[test]
    fn test_build_webhook_url_service_defaults() {
        let client = AdmissionWebhookClient::new();
        let config = WebhookClientConfig {
            url: None,
            service: Some(kubernetes_rs_common::resources::ServiceReference {
                namespace: "default".to_string(),
                name: "my-webhook".to_string(),
                path: None,
                port: None,
            }),
            ca_bundle: None,
        };

        let url = client.build_webhook_target(&config).unwrap().url;
        assert_eq!(url, "https://my-webhook.default.svc:443/");
    }

    #[test]
    fn test_build_webhook_url_missing_config() {
        let client = AdmissionWebhookClient::new();
        let config = WebhookClientConfig {
            url: None,
            service: None,
            ca_bundle: None,
        };

        let result = client.build_webhook_target(&config);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("must specify either url or service"));
    }

    // ===== ValidatingAdmissionPolicy Tests =====

    #[tokio::test]
    async fn test_vap_denies_configmap_creation() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());

        // Create a VAP that denies configmaps with name starting with "deny-"
        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {
                "name": "deny-configmaps",
                "creationTimestamp": chrono::Utc::now().to_rfc3339(),
            },
            "spec": {
                "matchConstraints": {
                    "resourceRules": [{
                        "apiGroups": [""],
                        "apiVersions": ["v1"],
                        "resources": ["configmaps"],
                        "operations": ["CREATE"],
                    }]
                },
                "validations": [{
                    "expression": "!object.metadata.name.startsWith('deny-')",
                    "message": "ConfigMap name cannot start with deny-",
                }]
            }
        });

        // Store the policy
        let policy_key = "/registry/validatingadmissionpolicies/deny-configmaps";
        storage
            .create::<serde_json::Value>(policy_key, &policy)
            .await
            .unwrap();

        // Create a binding for the policy (with old timestamp so it's "ready")
        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": {
                "name": "deny-configmaps-binding",
                "creationTimestamp": old_time,
            },
            "spec": {
                "policyName": "deny-configmaps",
                "validationActions": ["Deny"],
            }
        });

        let binding_key = "/registry/validatingadmissionpolicybindings/deny-configmaps-binding";
        storage
            .create::<serde_json::Value>(binding_key, &binding)
            .await
            .unwrap();

        // Test: Creating a configmap with name "deny-test" should be denied
        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };
        let deny_cm = json!({
            "metadata": {"name": "deny-test", "namespace": "default"},
            "data": {"key": "value"},
        });

        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&deny_cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;

        assert!(
            result.is_err(),
            "Should deny configmap with name starting with 'deny-'"
        );
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("ValidatingAdmissionPolicy"),
            "Error should mention VAP: {}",
            err_msg
        );

        // Test: Creating a configmap with a different name should be allowed
        let allow_cm = json!({
            "metadata": {"name": "allowed-cm", "namespace": "default"},
            "data": {"key": "value"},
        });

        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&allow_cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;

        assert!(
            result.is_ok(),
            "Should allow configmap with name 'allowed-cm'"
        );
    }

    /// `matching.Matcher.Matches` (admission/plugin/policy/matching/matching.go:76-110)
    /// applies the namespaceSelector of both the policy's `matchConstraints`
    /// and the binding's `matchResources`. Conformance runs specs in parallel
    /// namespaces: a policy scoped to one namespace must not deny a Deployment
    /// created in another (the `AdmissionWebhook` BeforeEach was denied by the
    /// ValidatingAdmissionPolicy of a concurrent spec).
    #[tokio::test]
    async fn test_vap_namespace_selector_scopes_policy_and_binding() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());
        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
        let selector = json!({"matchLabels": {"scoped-ns": "true"}});
        for (name, in_policy, in_binding) in [
            ("sel-in-binding", false, true),
            ("sel-in-policy", true, false),
        ] {
            let mut constraints = json!({
                "resourceRules": [{
                    "apiGroups": ["apps"], "apiVersions": ["v1"],
                    "resources": ["deployments"], "operations": ["CREATE"],
                }]
            });
            if in_policy {
                constraints["namespaceSelector"] = selector.clone();
            }
            let policy = json!({
                "metadata": {"name": name, "creationTimestamp": old_time},
                "spec": {
                    "matchConstraints": constraints,
                    "validations": [{"expression": "object.spec.replicas > 1"}],
                }
            });
            let mut match_resources = json!({});
            if in_binding {
                match_resources["namespaceSelector"] = selector.clone();
            }
            let binding = json!({
                "metadata": {"name": format!("{name}-b"), "creationTimestamp": old_time},
                "spec": {
                    "policyName": name,
                    "validationActions": ["Deny"],
                    "matchResources": match_resources,
                }
            });
            storage
                .create::<serde_json::Value>(
                    &format!("/registry/validatingadmissionpolicies/{name}"),
                    &policy,
                )
                .await
                .unwrap();
            storage
                .create::<serde_json::Value>(
                    &format!("/registry/validatingadmissionpolicybindings/{name}-b"),
                    &binding,
                )
                .await
                .unwrap();
        }
        for (ns, labels) in [
            ("scoped", json!({"scoped-ns": "true"})),
            ("other", json!({"kubernetes.io/metadata.name": "other"})),
        ] {
            storage
                .create::<serde_json::Value>(
                    &format!("/registry/namespaces/{ns}"),
                    &json!({"metadata": {"name": ns, "labels": labels}}),
                )
                .await
                .unwrap();
        }
        let gvk = GroupVersionKind {
            group: "apps".into(),
            version: "v1".into(),
            kind: "Deployment".into(),
        };
        let deployment = json!({"metadata": {"name": "d"}, "spec": {"replicas": 1}});
        let run = |ns: &'static str| {
            let manager = &manager;
            let gvk = &gvk;
            let deployment = &deployment;
            async move {
                manager
                    .run_validating_admission_policies_ext(
                        &Operation::Create,
                        gvk,
                        Some(deployment),
                        None,
                        Some("deployments"),
                        Some(ns),
                    )
                    .await
            }
        };
        assert!(run("scoped").await.is_err(), "selected namespace is denied");
        assert!(
            run("other").await.is_ok(),
            "a namespace the selectors do not select must not be denied"
        );
    }

    #[tokio::test]
    async fn test_vap_with_variables() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());

        // Create a VAP that uses variables
        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {
                "name": "var-policy",
                "creationTimestamp": chrono::Utc::now().to_rfc3339(),
            },
            "spec": {
                "matchConstraints": {
                    "resourceRules": [{
                        "apiGroups": [""], "apiVersions": ["v1"],
                        "resources": ["configmaps"],
                        "operations": ["CREATE"],
                    }]
                },
                "variables": [{
                    "name": "nameLen",
                    "expression": "size(object.metadata.name)",
                }],
                "validations": [{
                    "expression": "variables.nameLen <= 10",
                    "message": "Name too long",
                }]
            }
        });

        let policy_key = "/registry/validatingadmissionpolicies/var-policy";
        storage
            .create::<serde_json::Value>(policy_key, &policy)
            .await
            .unwrap();

        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": {
                "name": "var-policy-binding",
                "creationTimestamp": old_time,
            },
            "spec": {
                "policyName": "var-policy",
            }
        });

        let binding_key = "/registry/validatingadmissionpolicybindings/var-policy-binding";
        storage
            .create::<serde_json::Value>(binding_key, &binding)
            .await
            .unwrap();

        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };

        // Short name should pass
        let short_cm = json!({"metadata": {"name": "short"}});
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&short_cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;
        assert!(result.is_ok(), "Short name should be allowed");

        // Long name should be denied
        let long_cm = json!({"metadata": {"name": "this-name-is-way-too-long"}});
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&long_cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;
        assert!(result.is_err(), "Long name should be denied");
    }

    #[tokio::test]
    async fn test_vap_no_binding_skips_policy() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());

        // Create a VAP without a binding
        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {
                "name": "unbound-policy",
                "creationTimestamp": chrono::Utc::now().to_rfc3339(),
            },
            "spec": {
                "matchConstraints": {
                    "resourceRules": [{
                        "apiGroups": [""], "apiVersions": ["v1"],
                        "resources": ["configmaps"],
                        "operations": ["CREATE"],
                    }]
                },
                "validations": [{
                    "expression": "false",
                    "message": "Should never trigger",
                }]
            }
        });

        let policy_key = "/registry/validatingadmissionpolicies/unbound-policy";
        storage
            .create::<serde_json::Value>(policy_key, &policy)
            .await
            .unwrap();

        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };
        let cm = json!({"metadata": {"name": "test"}});

        // Should pass because there's no binding
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;
        assert!(result.is_ok(), "Should pass because no binding exists");
    }

    #[tokio::test]
    async fn test_vap_resource_mismatch_skips() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());

        // Create a VAP that only matches pods
        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {
                "name": "pod-only",
                "creationTimestamp": chrono::Utc::now().to_rfc3339(),
            },
            "spec": {
                "matchConstraints": {
                    "resourceRules": [{
                        "apiGroups": [""], "apiVersions": ["v1"],
                        "resources": ["pods"],
                        "operations": ["CREATE"],
                    }]
                },
                "validations": [{
                    "expression": "false",
                    "message": "Always deny",
                }]
            }
        });

        let policy_key = "/registry/validatingadmissionpolicies/pod-only";
        storage
            .create::<serde_json::Value>(policy_key, &policy)
            .await
            .unwrap();

        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": {
                "name": "pod-only-binding",
                "creationTimestamp": old_time,
            },
            "spec": {
                "policyName": "pod-only",
            }
        });

        let binding_key = "/registry/validatingadmissionpolicybindings/pod-only-binding";
        storage
            .create::<serde_json::Value>(binding_key, &binding)
            .await
            .unwrap();

        // Creating a configmap should NOT be denied (resource mismatch)
        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };
        let cm = json!({"metadata": {"name": "test"}});

        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;
        assert!(
            result.is_ok(),
            "Should pass because resource type doesn't match"
        );
    }

    /// Runs a CREATE of a ConfigMap `test` in `default` against a VAP whose
    /// `paramKind` is ConfigMap, with the given `paramRef`, over `params`
    /// stored as ConfigMaps in `default` (policy/generic/policy_dispatcher.go
    /// `CollectParams`).
    async fn run_param_vap(
        param_ref: serde_json::Value,
        params: &[(&str, serde_json::Value)],
    ) -> Result<()> {
        run_param_vap_with(
            json!({"apiVersion": "v1", "kind": "ConfigMap"}),
            None,
            param_ref,
            params,
        )
        .await
    }

    async fn run_param_vap_with(
        param_kind: serde_json::Value,
        failure_policy: Option<&str>,
        param_ref: serde_json::Value,
        params: &[(&str, serde_json::Value)],
    ) -> Result<()> {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());
        storage
            .create::<serde_json::Value>(
                "/registry/validatingadmissionpolicies/p",
                &json!({
                    "apiVersion": "admissionregistration.k8s.io/v1",
                    "kind": "ValidatingAdmissionPolicy",
                    "metadata": {"name": "p", "creationTimestamp": chrono::Utc::now().to_rfc3339()},
                    "spec": {
                        "paramKind": param_kind,
                        "failurePolicy": failure_policy,
                        "matchConstraints": {"resourceRules": [{
                            "apiGroups": [""], "apiVersions": ["v1"], "resources": ["configmaps"], "operations": ["CREATE"]}]},
                        "validations": [{"expression": "object.metadata.name == params.data.allowed", "message": "bad name"}]
                    }
                }),
            )
            .await
            .unwrap();
        storage
            .create::<serde_json::Value>(
                "/registry/validatingadmissionpolicybindings/b",
                &json!({
                    "apiVersion": "admissionregistration.k8s.io/v1",
                    "kind": "ValidatingAdmissionPolicyBinding",
                    "metadata": {"name": "b", "creationTimestamp": (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339()},
                    "spec": {"policyName": "p", "paramRef": param_ref, "validationActions": ["Deny"]}
                }),
            )
            .await
            .unwrap();
        for (name, cm) in params {
            storage
                .create::<serde_json::Value>(&format!("/registry/configmaps/default/{name}"), cm)
                .await
                .unwrap();
        }
        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };
        manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&json!({"metadata": {"name": "test"}})),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await
    }

    fn param_cm(name: &str, allowed: &str, labels: serde_json::Value) -> serde_json::Value {
        json!({"apiVersion": "v1", "kind": "ConfigMap",
               "metadata": {"name": name, "namespace": "default", "labels": labels},
               "data": {"allowed": allowed}})
    }

    #[tokio::test]
    async fn vap_param_by_name_uses_the_paramkind_resource() {
        let ok = [("pc", param_cm("pc", "test", json!({})))];
        assert!(run_param_vap(
            json!({"name": "pc", "parameterNotFoundAction": "Deny"}),
            &ok
        )
        .await
        .is_ok());
        let no = [("pc", param_cm("pc", "other", json!({})))];
        assert!(run_param_vap(
            json!({"name": "pc", "parameterNotFoundAction": "Deny"}),
            &no
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn vap_param_not_found_action_deny_and_allow() {
        let deny = run_param_vap(
            json!({"name": "missing", "parameterNotFoundAction": "Deny"}),
            &[],
        )
        .await;
        let msg = deny.unwrap_err().to_string();
        assert!(
            msg.contains("no params found for policy binding with `Deny` parameterNotFoundAction"),
            "{msg}"
        );
        // Allow: nothing to evaluate, the request is admitted.
        assert!(run_param_vap(
            json!({"name": "missing", "parameterNotFoundAction": "Allow"}),
            &[]
        )
        .await
        .is_ok());
    }

    #[tokio::test]
    async fn vap_param_selector_evaluates_every_match() {
        let both = [
            ("a", param_cm("a", "test", json!({"env": "x"}))),
            ("b", param_cm("b", "test", json!({"env": "x"}))),
            ("c", param_cm("c", "nope", json!({"env": "y"}))),
        ];
        let sel =
            json!({"selector": {"matchLabels": {"env": "x"}}, "parameterNotFoundAction": "Deny"});
        assert!(run_param_vap(sel.clone(), &both).await.is_ok());
        // One matching param rejects the request: each is evaluated.
        let one_bad = [
            ("a", param_cm("a", "test", json!({"env": "x"}))),
            ("b", param_cm("b", "nope", json!({"env": "x"}))),
        ];
        assert!(run_param_vap(sel, &one_bad).await.is_err());
    }

    #[tokio::test]
    async fn test_vap_failure_policy_ignore() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());

        // Create a VAP with Ignore failure policy and an expression that will error
        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {
                "name": "ignore-errors",
                "creationTimestamp": chrono::Utc::now().to_rfc3339(),
            },
            "spec": {
                "failurePolicy": "Ignore",
                "matchConstraints": {
                    "resourceRules": [{
                        "apiGroups": [""], "apiVersions": ["v1"],
                        "resources": ["configmaps"],
                        "operations": ["CREATE"],
                    }]
                },
                "validations": [{
                    "expression": "object.nonexistent.field > 0",
                    "message": "Should not see this",
                }]
            }
        });

        let policy_key = "/registry/validatingadmissionpolicies/ignore-errors";
        storage
            .create::<serde_json::Value>(policy_key, &policy)
            .await
            .unwrap();

        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": {
                "name": "ignore-errors-binding",
                "creationTimestamp": old_time,
            },
            "spec": {
                "policyName": "ignore-errors",
            }
        });

        let binding_key = "/registry/validatingadmissionpolicybindings/ignore-errors-binding";
        storage
            .create::<serde_json::Value>(binding_key, &binding)
            .await
            .unwrap();

        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };
        let cm = json!({"metadata": {"name": "test"}});

        // Should pass because failurePolicy is Ignore
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;
        assert!(
            result.is_ok(),
            "Should pass with Ignore failure policy on CEL error"
        );
    }

    /// `validator.go:85-97`: a matchConditions error becomes a decision whose
    /// action is `policyDecisionActionForError(failurePolicy)` (:60-65) —
    /// `Fail` (the default) denies, `Ignore` admits.
    async fn run_match_error_policy(failure_policy: Option<&str>) -> Result<()> {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());
        let mut spec = json!({
            "matchConstraints": {"resourceRules": [{
                "apiGroups": [""], "apiVersions": ["v1"], "resources": ["configmaps"], "operations": ["CREATE"],
            }]},
            "matchConditions": [{"name": "boom", "expression": "object.nonexistent.field > 0"}],
            "validations": [{"expression": "false", "message": "denied"}]
        });
        if let Some(f) = failure_policy {
            spec["failurePolicy"] = json!(f);
        }
        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {"name": "mc-err", "creationTimestamp": chrono::Utc::now().to_rfc3339()},
            "spec": spec
        });
        storage
            .create::<serde_json::Value>("/registry/validatingadmissionpolicies/mc-err", &policy)
            .await
            .unwrap();
        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": {"name": "mc-err-b", "creationTimestamp": old_time},
            "spec": {"policyName": "mc-err"}
        });
        storage
            .create::<serde_json::Value>(
                "/registry/validatingadmissionpolicybindings/mc-err-b",
                &binding,
            )
            .await
            .unwrap();
        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };
        let cm = json!({"metadata": {"name": "test"}});
        manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&cm),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await
    }

    /// `DefinitionMatches` (policy_matcher.go:62-65): no matchConstraints is a
    /// configuration error; Fail denies, Ignore skips.
    #[tokio::test]
    async fn test_vap_missing_match_constraints_is_a_config_error() {
        for (fp, denied, null) in [
            (None, true, false),
            (Some("Fail"), true, false),
            (Some("Ignore"), false, false),
            // `GetMatchConstraints()` is nil for an explicit JSON null too.
            (Some("Fail"), true, true),
            (Some("Ignore"), false, true),
        ] {
            let storage = Arc::new(MemoryStorage::new());
            let manager = AdmissionWebhookManager::new(storage.clone());
            let mut spec = json!({"validations": [{"expression": "true"}]});
            if null {
                spec["matchConstraints"] = Value::Null;
            }
            if let Some(f) = fp {
                spec["failurePolicy"] = json!(f);
            }
            storage
                .create::<Value>(
                    "/registry/validatingadmissionpolicies/nc",
                    &json!({"metadata": {"name": "nc"}, "spec": spec}),
                )
                .await
                .unwrap();
            let gvk = GroupVersionKind {
                group: "".into(),
                version: "v1".into(),
                kind: "ConfigMap".into(),
            };
            let cm = json!({"metadata": {"name": "t"}});
            let r = manager
                .run_validating_admission_policies_ext(
                    &Operation::Create,
                    &gvk,
                    Some(&cm),
                    None,
                    Some("configmaps"),
                    Some("default"),
                )
                .await;
            assert_eq!(r.is_err(), denied, "failurePolicy {fp:?}: {r:?}");
            if denied {
                assert!(r.unwrap_err().to_string().contains("no match constraints"));
            }
        }
    }

    #[tokio::test]
    async fn test_vap_match_condition_error_fail_policy_denies() {
        for fp in [None, Some("Fail")] {
            let err = run_match_error_policy(fp)
                .await
                .expect_err("a matchConditions error under Fail must deny");
            assert!(
                err.to_string().contains("mc-err"),
                "denial should name the policy: {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_vap_match_condition_error_ignore_policy_skips() {
        // matchConditions error + Ignore: admitted, and the validations (which
        // would deny) never run.
        run_match_error_policy(Some("Ignore")).await.unwrap();
    }

    /// Reproduces the K8s conformance test "should allow expressions to refer variables".
    /// The policy defines:
    ///   variables: [{name: "replicas", expression: "object.spec.replicas"},
    ///               {name: "oddReplicas", expression: "variables.replicas % 2 == 1"}]
    ///   validations: [{expression: "variables.replicas > 1"},
    ///                 {expression: "variables.oddReplicas"}]
    #[tokio::test]
    async fn test_vap_variables_refer_conformance() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());

        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {"name": "var-refer-policy"},
            "spec": {
                "matchConstraints": {
                    "resourceRules": [{
                        "apiGroups": ["apps"],
                        "apiVersions": ["v1"],
                        "resources": ["deployments"],
                        "operations": ["CREATE"],
                    }]
                },
                "variables": [
                    {"name": "replicas", "expression": "object.spec.replicas"},
                    {"name": "oddReplicas", "expression": "variables.replicas % 2 == 1"},
                ],
                "validations": [
                    {"expression": "variables.replicas > 1"},
                    {"expression": "variables.oddReplicas"},
                ]
            }
        });

        let policy_key = "/registry/validatingadmissionpolicies/var-refer-policy";
        storage
            .create::<serde_json::Value>(policy_key, &policy)
            .await
            .unwrap();

        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": {"name": "var-refer-binding"},
            "spec": {
                "policyName": "var-refer-policy",
                "validationActions": ["Deny"],
            }
        });
        let binding_key = "/registry/validatingadmissionpolicybindings/var-refer-binding";
        storage
            .create::<serde_json::Value>(binding_key, &binding)
            .await
            .unwrap();

        let gvk = GroupVersionKind {
            group: "apps".to_string(),
            version: "v1".to_string(),
            kind: "Deployment".to_string(),
        };

        // 1-replica deployment should be denied (replicas > 1 fails)
        let deploy_1 = json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "marker", "namespace": "default"},
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": "test"}},
                "template": {
                    "metadata": {"labels": {"app": "test"}},
                    "spec": {"containers": [{"name": "c", "image": "nginx"}]}
                }
            }
        });
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&deploy_1),
                None,
                Some("deployments"),
                Some("default"),
            )
            .await;
        assert!(result.is_err(), "1-replica deployment should be denied");

        // 3-replica deployment should be allowed (replicas > 1 AND oddReplicas both true)
        let deploy_3 = json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "replicated", "namespace": "default"},
            "spec": {
                "replicas": 3,
                "selector": {"matchLabels": {"app": "test"}},
                "template": {
                    "metadata": {"labels": {"app": "test"}},
                    "spec": {"containers": [{"name": "c", "image": "nginx"}]}
                }
            }
        });
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&deploy_3),
                None,
                Some("deployments"),
                Some("default"),
            )
            .await;
        assert!(
            result.is_ok(),
            "3-replica deployment should be allowed: {:?}",
            result.err()
        );

        // ReplicaSet should NOT be matched (policy targets deployments only)
        let rs_gvk = GroupVersionKind {
            group: "apps".to_string(),
            version: "v1".to_string(),
            kind: "ReplicaSet".to_string(),
        };
        let rs = json!({
            "apiVersion": "apps/v1",
            "kind": "ReplicaSet",
            "metadata": {"name": "test-rs", "namespace": "default"},
            "spec": {"replicas": 1}
        });
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &rs_gvk,
                Some(&rs),
                None,
                Some("replicasets"),
                Some("default"),
            )
            .await;
        assert!(
            result.is_ok(),
            "ReplicaSet should not be matched by deployment policy"
        );
    }

    /// Reproduces the K8s conformance test "should validate against a Deployment".
    /// The policy uses namespaceObject.metadata.name in a validation expression.
    #[tokio::test]
    async fn test_vap_validate_deployment_with_namespace_object() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());

        let ns_name = "test-ns-unique";

        // Create the namespace in storage so namespaceObject can be loaded
        let namespace_obj = json!({
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {
                "name": ns_name,
                "labels": {ns_name: "true"},
            }
        });
        let ns_key = format!("/registry/namespaces/{}", ns_name);
        storage
            .create::<serde_json::Value>(&ns_key, &namespace_obj)
            .await
            .unwrap();

        let policy = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": {"name": "deploy-ns-policy"},
            "spec": {
                "matchConstraints": {
                    "resourceRules": [{
                        "apiGroups": ["apps"],
                        "apiVersions": ["v1"],
                        "resources": ["deployments"],
                        "operations": ["CREATE"],
                    }]
                },
                "validations": [
                    {"expression": "object.spec.replicas > 1", "messageExpression": "'wants replicas > 1, got ' + string(object.spec.replicas)"},
                    {"expression": format!("namespaceObject.metadata.name == '{}'", ns_name), "message": "Wrong namespace"},
                ]
            }
        });

        let policy_key = "/registry/validatingadmissionpolicies/deploy-ns-policy";
        storage
            .create::<serde_json::Value>(policy_key, &policy)
            .await
            .unwrap();

        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": {"name": "deploy-ns-binding"},
            "spec": {
                "policyName": "deploy-ns-policy",
                "validationActions": ["Deny"],
            }
        });
        let binding_key = "/registry/validatingadmissionpolicybindings/deploy-ns-binding";
        storage
            .create::<serde_json::Value>(binding_key, &binding)
            .await
            .unwrap();

        let gvk = GroupVersionKind {
            group: "apps".to_string(),
            version: "v1".to_string(),
            kind: "Deployment".to_string(),
        };

        // 1-replica deployment: denied (fails replicas > 1)
        let deploy_1 = json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "marker", "namespace": ns_name},
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": "test"}},
                "template": {
                    "metadata": {"labels": {"app": "test"}},
                    "spec": {"containers": [{"name": "c", "image": "nginx"}]}
                }
            }
        });
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&deploy_1),
                None,
                Some("deployments"),
                Some(ns_name),
            )
            .await;
        assert!(result.is_err(), "1-replica deployment should be denied");

        // 2-replica deployment in correct namespace: allowed
        let deploy_2 = json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "replicated", "namespace": ns_name},
            "spec": {
                "replicas": 2,
                "selector": {"matchLabels": {"app": "test"}},
                "template": {
                    "metadata": {"labels": {"app": "test"}},
                    "spec": {"containers": [{"name": "c", "image": "nginx"}]}
                }
            }
        });
        let result = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&deploy_2),
                None,
                Some("deployments"),
                Some(ns_name),
            )
            .await;
        assert!(
            result.is_ok(),
            "2-replica deployment in correct namespace should be allowed: {:?}",
            result.err()
        );
    }

    // ===== Webhook deny / mutate / dry-run / pruning tests =====
    //
    // These tests cover the K8s v1.35 admission webhook conformance gap:
    //   - deny path for pod/configmap/CR + subresource (attach)
    //   - mutate path producing JSON patches
    //   - SideEffects gating for dry-run
    //   - status.message propagation

    use kubernetes_rs_common::admission::AdmissionStatus;
    use kubernetes_rs_common::resources::{
        FailurePolicy, MutatingWebhook, MutatingWebhookConfiguration, OperationType, Rule,
        RuleWithOperations as Rwo, SideEffectClass, ValidatingWebhook,
        ValidatingWebhookConfiguration, WebhookClientConfig,
    };

    /// Spin up a tiny axum HTTP server that returns the canned AdmissionReview
    /// response for every POST. Returns the base URL so the webhook config can
    /// point at it.
    async fn spawn_webhook_server(
        response: AdmissionReviewResponse,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{routing::post, Json, Router};
        let resp = Arc::new(response);
        let resp_clone = resp.clone();
        let app = Router::new().route(
            "/admit",
            post(move |Json(review): Json<AdmissionReview>| {
                let response = resp_clone.clone();
                async move {
                    let mut out = (*response).clone();
                    if let Some(req) = review.request.as_ref() {
                        out.uid = req.uid.clone();
                    }
                    Json(AdmissionReview::new_response(out))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        (format!("http://{}/admit", addr), handle)
    }

    fn pods_rule() -> Rwo {
        Rwo {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".to_string()],
                api_versions: vec!["v1".to_string()],
                resources: vec!["pods".to_string()],
                scope: None,
            },
        }
    }

    fn configmaps_rule() -> Rwo {
        Rwo {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".to_string()],
                api_versions: vec!["v1".to_string()],
                resources: vec!["configmaps".to_string()],
                scope: None,
            },
        }
    }

    fn attach_rule() -> Rwo {
        // K8s admission rules match subresources via "<resource>/<sub>" syntax.
        // pods/attach is a Connect operation in K8s.
        Rwo {
            operations: vec![OperationType::Connect],
            rule: Rule {
                api_groups: vec!["".to_string()],
                api_versions: vec!["v1".to_string()],
                resources: vec!["pods/attach".to_string()],
                scope: None,
            },
        }
    }

    fn cr_rule() -> Rwo {
        Rwo {
            operations: vec![OperationType::All],
            rule: Rule {
                api_groups: vec!["example.com".to_string()],
                api_versions: vec!["v1".to_string()],
                resources: vec!["foos".to_string()],
                scope: None,
            },
        }
    }

    fn make_validating_config(name: &str, url: &str, rule: Rwo) -> ValidatingWebhookConfiguration {
        ValidatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".to_string(),
            kind: "ValidatingWebhookConfiguration".to_string(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(vec![ValidatingWebhook {
                name: format!("{}.example.com", name),
                client_config: WebhookClientConfig {
                    url: Some(url.to_string()),
                    service: None,
                    ca_bundle: None,
                },
                rules: vec![rule],
                failure_policy: Some(FailurePolicy::Fail),
                match_policy: None,
                namespace_selector: None,
                object_selector: None,
                side_effects: SideEffectClass::None,
                timeout_seconds: Some(5),
                admission_review_versions: vec!["v1".to_string()],
                match_conditions: None,
            }]),
        }
    }

    fn make_mutating_config(name: &str, url: &str, rule: Rwo) -> MutatingWebhookConfiguration {
        MutatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".to_string(),
            kind: "MutatingWebhookConfiguration".to_string(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(vec![MutatingWebhook {
                name: format!("{}.example.com", name),
                client_config: WebhookClientConfig {
                    url: Some(url.to_string()),
                    service: None,
                    ca_bundle: None,
                },
                rules: vec![rule],
                failure_policy: Some(FailurePolicy::Fail),
                match_policy: None,
                namespace_selector: None,
                object_selector: None,
                side_effects: SideEffectClass::None,
                timeout_seconds: Some(5),
                admission_review_versions: vec!["v1".to_string()],
                match_conditions: None,
                reinvocation_policy: None,
            }]),
        }
    }

    /// `ValidatingWebhookTracker.Track` (validating/dispatcher.go:298-301):
    /// the webhook call is attributed to the request's latency trackers even
    /// though it runs on a spawned task.
    #[tokio::test]
    async fn test_validating_webhook_call_is_tracked() {
        use kubernetes_rs_common::latency_trackers::{with_latency_trackers, LatencyTrackers};
        let allow = AdmissionReviewResponse {
            uid: String::new(),
            allowed: true,
            status: None,
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(allow).await;
        let storage = Arc::new(MemoryStorage::new());
        let config = make_validating_config("allow-pods", &url, pods_rule());
        storage
            .create(
                "/registry/validatingwebhookconfigurations/allow-pods",
                &config,
            )
            .await
            .unwrap();
        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let trackers = Arc::new(LatencyTrackers::new());
        with_latency_trackers(trackers.clone(), async {
            manager
                .run_validating_webhooks(
                    &Operation::Create,
                    &gvk,
                    &gvr,
                    Some("default"),
                    "p",
                    Some(json!({"metadata": {"name": "p", "namespace": "default"}})),
                    None,
                    &user,
                )
                .await
                .unwrap();
        })
        .await;
        handle.abort();
        assert!(!trackers.validating_webhook.get_latency().is_zero());
    }

    /// `CreateAdmissionObjects` failing (a webhook with no known
    /// `admissionReviewVersions`) returns the `ErrCallingWebhook` before the
    /// request is built, so `ValidatingWebhookTracker.Track` never runs
    /// (validating/dispatcher.go:258-261, :298-301), and the failure policy
    /// applies (:258-261 -> :281-290).
    #[tokio::test]
    async fn test_unknown_review_versions_follow_failure_policy_untracked() {
        use kubernetes_rs_common::latency_trackers::{with_latency_trackers, LatencyTrackers};
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        for (policy, denied) in [(FailurePolicy::Fail, true), (FailurePolicy::Ignore, false)] {
            let storage = Arc::new(MemoryStorage::new());
            let mut config =
                make_validating_config("v2-only", "http://127.0.0.1:9/admit", pods_rule());
            let hook = &mut config.webhooks.as_mut().unwrap()[0];
            hook.admission_review_versions = vec!["v2".to_string()];
            hook.failure_policy = Some(policy);
            storage
                .create("/registry/validatingwebhookconfigurations/v2-only", &config)
                .await
                .unwrap();
            let manager = AdmissionWebhookManager::new(storage);
            let trackers = Arc::new(LatencyTrackers::new());
            let result = with_latency_trackers(trackers.clone(), async {
                manager
                    .run_validating_webhooks(
                        &Operation::Create,
                        &gvk,
                        &gvr,
                        Some("default"),
                        "p",
                        Some(json!({"metadata": {"name": "p", "namespace": "default"}})),
                        None,
                        &user,
                    )
                    .await
            })
            .await;
            assert_eq!(result.is_err(), denied, "{result:?}");
            // Failing closed is `apierrors.NewInternalError(err)`
            // (validating/dispatcher.go:205-206): a 500, not the 400 of the
            // `ErrCallingWebhook`'s own Status.
            if let Err(e) = &result {
                assert_eq!(e.status_code(), 500, "{e}");
                assert!(
                    e.to_string().contains(
                        "could not create admission objects: webhook does not accept known AdmissionReview versions (v1, v1beta1)"
                    ),
                    "{e}"
                );
            }
            assert!(trackers.validating_webhook.get_latency().is_zero());
        }
    }

    /// The mutating dispatcher's twin of the test above
    /// (mutating/dispatcher.go: `CreateAdmissionObjects` runs before
    /// `MutatingWebhookTracker.Track`).
    #[tokio::test]
    async fn test_mutating_unknown_review_versions_follow_failure_policy_untracked() {
        use kubernetes_rs_common::latency_trackers::{with_latency_trackers, LatencyTrackers};
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        for (policy, denied) in [(FailurePolicy::Fail, true), (FailurePolicy::Ignore, false)] {
            let storage = Arc::new(MemoryStorage::new());
            let mut config =
                make_mutating_config("v2-only", "http://127.0.0.1:9/admit", pods_rule());
            let hook = &mut config.webhooks.as_mut().unwrap()[0];
            hook.admission_review_versions = vec!["v2".to_string()];
            hook.failure_policy = Some(policy);
            storage
                .create("/registry/mutatingwebhookconfigurations/v2-only", &config)
                .await
                .unwrap();
            let manager = AdmissionWebhookManager::new(storage);
            let trackers = Arc::new(LatencyTrackers::new());
            let result = with_latency_trackers(trackers.clone(), async {
                manager
                    .run_mutating_webhooks(
                        &Operation::Create,
                        &gvk,
                        &gvr,
                        Some("default"),
                        "p",
                        Some(json!({"metadata": {"name": "p", "namespace": "default"}})),
                        None,
                        &user,
                    )
                    .await
            })
            .await;
            assert_eq!(result.is_err(), denied, "{result:?}");
            if let Err(e) = &result {
                assert_eq!(e.status_code(), 500, "{e}");
                assert!(
                    e.to_string().contains(
                        "could not create admission objects: webhook does not accept known AdmissionReview versions (v1, v1beta1)"
                    ),
                    "{e}"
                );
            }
            assert!(trackers.mutating_webhook.get_latency().is_zero());
        }
    }

    #[tokio::test]
    async fn test_validating_webhook_denies_pod_create_with_status_message() {
        let deny_resp = AdmissionReviewResponse {
            uid: String::new(),
            allowed: false,
            status: Some(AdmissionStatus {
                details: None,
                status: "Failure".to_string(),
                message: Some("this webhook denies all pods".to_string()),
                reason: Some("Forbidden".to_string()),
                code: Some(403),
                metadata: None,
            }),
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(deny_resp).await;

        let storage = Arc::new(MemoryStorage::new());
        let config = make_validating_config("deny-pods", &url, pods_rule());
        storage
            .create(
                "/registry/validatingwebhookconfigurations/deny-pods",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let pod = json!({"metadata": {"name": "p", "namespace": "default"}});

        let resp = manager
            .run_validating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "p",
                Some(pod),
                None,
                &user,
            )
            .await
            .unwrap_or_else(denial_response);
        handle.abort();

        match resp {
            AdmissionResponse::Deny(reason) => {
                assert!(
                    reason.contains("\" denied the request: this webhook denies all pods"),
                    "got {reason}"
                )
            }
            other => panic!("expected Deny, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_validating_webhook_denies_configmap_create() {
        let deny_resp = AdmissionReviewResponse {
            uid: String::new(),
            allowed: false,
            status: Some(AdmissionStatus {
                details: None,
                status: "Failure".into(),
                message: Some("no configmaps for you".into()),
                reason: None,
                code: Some(403),
                metadata: None,
            }),
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(deny_resp).await;

        let storage = Arc::new(MemoryStorage::new());
        let config = make_validating_config("deny-cms", &url, configmaps_rule());
        storage
            .create(
                "/registry/validatingwebhookconfigurations/deny-cms",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "ConfigMap".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "configmaps".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let resp = manager
            .run_validating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "cm",
                Some(json!({"metadata": {"name": "cm"}})),
                None,
                &user,
            )
            .await
            .unwrap_or_else(denial_response);
        handle.abort();

        assert!(
            matches!(resp, AdmissionResponse::Deny(ref r) if r.starts_with("admission webhook \"") && r.ends_with(": no configmaps for you"))
        );
    }

    /// Reproduces the conformance "waiting for webhook configuration to be
    /// ready" hang (the dominant time-sink in a macOS Hydrophone run).
    ///
    /// The e2e framework's `waitWebhookConfigurationReady` registers a webhook
    /// scoped by `namespaceSelector`, then repeatedly creates a marker
    /// ConfigMap in a namespace carrying the matching label until the webhook
    /// denies it. The webhook must therefore fire for a marker object whose
    /// namespace matches the selector — the manager has to read that
    /// namespace's labels from storage to evaluate it. If it doesn't, the
    /// marker is never denied and the readiness poll burns its full timeout.
    #[tokio::test]
    async fn test_validating_webhook_namespace_selector_fires_for_labeled_ns() {
        let deny_resp = AdmissionReviewResponse {
            uid: String::new(),
            allowed: false,
            status: Some(AdmissionStatus {
                details: None,
                status: "Failure".into(),
                message: Some("marker denied".into()),
                reason: None,
                code: Some(403),
                metadata: None,
            }),
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(deny_resp).await;

        let storage = Arc::new(MemoryStorage::new());

        // Webhook for configmaps, scoped to namespaces labeled webhook-e2e=true.
        let mut config = make_validating_config("deny-marker-cms", &url, configmaps_rule());
        config.webhooks.as_mut().unwrap()[0].namespace_selector = Some(
            kubernetes_rs_common::resources::admission_webhook::LabelSelector {
                match_labels: Some(std::collections::HashMap::from([(
                    "webhook-e2e".to_string(),
                    "true".to_string(),
                )])),
                match_expressions: None,
            },
        );
        storage
            .create(
                "/registry/validatingwebhookconfigurations/deny-marker-cms",
                &config,
            )
            .await
            .unwrap();

        // The marker namespace must exist in storage with the matching label so
        // the manager can evaluate the namespaceSelector against it.
        let ns_key = kubernetes_rs_storage::build_key("namespaces", None, "webhook-markers");
        storage
            .create(
                &ns_key,
                &json!({
                    "apiVersion": "v1",
                    "kind": "Namespace",
                    "metadata": {"name": "webhook-markers", "labels": {"webhook-e2e": "true"}}
                }),
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "ConfigMap".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "configmaps".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let resp = manager
            .run_validating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("webhook-markers"),
                "marker",
                Some(json!({"metadata": {"name": "marker", "namespace": "webhook-markers"}})),
                None,
                &user,
            )
            .await
            .unwrap_or_else(denial_response);
        handle.abort();

        assert!(
            matches!(resp, AdmissionResponse::Deny(ref r) if r.starts_with("admission webhook \"") && r.ends_with(": marker denied")),
            "webhook with namespaceSelector should fire for a marker in a label-matching namespace, got {:?}",
            resp
        );
    }

    fn namespace_matcher_deny() -> AdmissionReviewResponse {
        AdmissionReviewResponse {
            uid: String::new(),
            allowed: false,
            status: Some(AdmissionStatus {
                details: None,
                status: "Failure".into(),
                message: Some("selector denied".into()),
                reason: None,
                code: Some(403),
                metadata: None,
            }),
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        }
    }

    fn namespace_matcher_selector(
    ) -> kubernetes_rs_common::resources::admission_webhook::LabelSelector {
        kubernetes_rs_common::resources::admission_webhook::LabelSelector {
            match_labels: Some(std::collections::HashMap::from([(
                "env".to_string(),
                "e2e".to_string(),
            )])),
            match_expressions: None,
        }
    }

    async fn namespace_matcher_run(
        manager: &AdmissionWebhookManager<MemoryStorage>,
        gvr_resource: &str,
        op: Operation,
        namespace: Option<&str>,
        name: &str,
        object: Value,
    ) -> Result<AdmissionResponse> {
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "ConfigMap".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: gvr_resource.into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        manager
            .run_validating_webhooks(&op, &gvk, &gvr, namespace, name, Some(object), None, &user)
            .await
    }

    /// predicates/namespace/matcher.go:116-124: a missing namespace is a 404
    /// from MatchNamespaceSelector, which the dispatcher returns (the request
    /// is rejected, not silently let past the webhook).
    #[tokio::test]
    async fn namespace_matcher_missing_namespace_is_not_found() {
        let (url, handle) = spawn_webhook_server(namespace_matcher_deny()).await;
        let storage = Arc::new(MemoryStorage::new());
        let mut config = make_validating_config("sel", &url, configmaps_rule());
        config.webhooks.as_mut().unwrap()[0].namespace_selector =
            Some(namespace_matcher_selector());
        storage
            .create("/registry/validatingwebhookconfigurations/sel", &config)
            .await
            .unwrap();
        let manager = AdmissionWebhookManager::new(storage);
        let r = namespace_matcher_run(
            &manager,
            "configmaps",
            Operation::Create,
            Some("ghost"),
            "cm",
            json!({"metadata": {"name": "cm", "namespace": "ghost"}}),
        )
        .await;
        handle.abort();
        assert!(
            matches!(r, Err(kubernetes_rs_common::Error::NotFound(_))),
            "got {r:?}"
        );
    }

    /// An empty selector matches without any namespace lookup
    /// (matcher.go:106-108), so a missing namespace is not an error.
    #[tokio::test]
    async fn namespace_matcher_empty_selector_skips_lookup() {
        let (url, handle) = spawn_webhook_server(namespace_matcher_deny()).await;
        let storage = Arc::new(MemoryStorage::new());
        let mut config = make_validating_config("sel", &url, configmaps_rule());
        config.webhooks.as_mut().unwrap()[0].namespace_selector = Some(
            kubernetes_rs_common::resources::admission_webhook::LabelSelector {
                match_labels: None,
                match_expressions: None,
            },
        );
        storage
            .create("/registry/validatingwebhookconfigurations/sel", &config)
            .await
            .unwrap();
        let manager = AdmissionWebhookManager::new(storage);
        let r = namespace_matcher_run(
            &manager,
            "configmaps",
            Operation::Create,
            Some("ghost"),
            "cm",
            json!({"metadata": {"name": "cm", "namespace": "ghost"}}),
        )
        .await;
        handle.abort();
        assert!(
            matches!(r, Err(kubernetes_rs_common::Error::Status(_))),
            "got {r:?}"
        );
    }

    /// matcher.go:70-79: a Namespace create reads the labels from the
    /// request object, the stored namespace does not exist yet.
    #[tokio::test]
    async fn namespace_matcher_namespace_create_uses_object_labels() {
        let (url, handle) = spawn_webhook_server(namespace_matcher_deny()).await;
        let storage = Arc::new(MemoryStorage::new());
        let mut config = make_validating_config(
            "sel",
            &url,
            Rwo {
                operations: vec![OperationType::Create],
                rule: Rule {
                    api_groups: vec!["".to_string()],
                    api_versions: vec!["v1".to_string()],
                    resources: vec!["namespaces".to_string()],
                    scope: None,
                },
            },
        );
        config.webhooks.as_mut().unwrap()[0].namespace_selector =
            Some(namespace_matcher_selector());
        storage
            .create("/registry/validatingwebhookconfigurations/sel", &config)
            .await
            .unwrap();
        let manager = AdmissionWebhookManager::new(storage);
        let hit = namespace_matcher_run(
            &manager,
            "namespaces",
            Operation::Create,
            None,
            "new-ns",
            json!({"metadata": {"name": "new-ns", "labels": {"env": "e2e"}}}),
        )
        .await;
        let miss = namespace_matcher_run(
            &manager,
            "namespaces",
            Operation::Create,
            None,
            "other-ns",
            json!({"metadata": {"name": "other-ns", "labels": {"env": "prod"}}}),
        )
        .await;
        handle.abort();
        assert!(
            matches!(hit, Err(kubernetes_rs_common::Error::Status(_))),
            "got {hit:?}"
        );
        assert!(matches!(miss, Ok(AdmissionResponse::Allow)), "got {miss:?}");
    }

    /// One configuration that does not decode must not break admission for
    /// every other webhook.
    #[tokio::test]
    async fn namespace_matcher_undecodable_sibling_config_is_skipped() {
        let (url, handle) = spawn_webhook_server(namespace_matcher_deny()).await;
        let storage = Arc::new(MemoryStorage::new());
        let config = make_validating_config("good", &url, configmaps_rule());
        storage
            .create("/registry/validatingwebhookconfigurations/good", &config)
            .await
            .unwrap();
        storage
            .create(
                "/registry/validatingwebhookconfigurations/bad",
                &json!({"metadata": {"name": "bad"}, "webhooks": "not-a-list"}),
            )
            .await
            .unwrap();
        let manager = AdmissionWebhookManager::new(storage);
        let r = namespace_matcher_run(
            &manager,
            "configmaps",
            Operation::Create,
            Some("default"),
            "cm",
            json!({"metadata": {"name": "cm", "namespace": "default"}}),
        )
        .await;
        handle.abort();
        assert!(
            matches!(r, Err(kubernetes_rs_common::Error::Status(_))),
            "got {r:?}"
        );
    }

    #[tokio::test]
    async fn test_validating_webhook_denies_pod_attach_subresource() {
        let deny_resp = AdmissionReviewResponse {
            uid: String::new(),
            allowed: false,
            status: Some(AdmissionStatus {
                details: None,
                status: "Failure".into(),
                message: Some("attach not allowed".into()),
                reason: None,
                code: Some(403),
                metadata: None,
            }),
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(deny_resp).await;

        let storage = Arc::new(MemoryStorage::new());
        let config = make_validating_config("deny-attach", &url, attach_rule());
        storage
            .create(
                "/registry/validatingwebhookconfigurations/deny-attach",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        // GVR resource "pods/attach" carries the subresource separator that the
        // matcher splits before comparing against rule entries.
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "PodAttachOptions".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods/attach".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let resp = manager
            .run_validating_webhooks(
                &Operation::Connect,
                &gvk,
                &gvr,
                Some("default"),
                "p",
                Some(json!({"container": "main"})),
                None,
                &user,
            )
            .await
            .unwrap_or_else(denial_response);
        handle.abort();

        assert!(
            matches!(resp, AdmissionResponse::Deny(ref r) if r.starts_with("admission webhook \"") && r.ends_with(": attach not allowed"))
        );
    }

    #[tokio::test]
    async fn test_validating_webhook_denies_custom_resource_crud() {
        let deny_resp = AdmissionReviewResponse {
            uid: String::new(),
            allowed: false,
            status: Some(AdmissionStatus {
                details: None,
                status: "Failure".into(),
                message: Some("CR rejected".into()),
                reason: None,
                code: Some(403),
                metadata: None,
            }),
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(deny_resp).await;

        let storage = Arc::new(MemoryStorage::new());
        let config = make_validating_config("deny-foos", &url, cr_rule());
        storage
            .create(
                "/registry/validatingwebhookconfigurations/deny-foos",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "example.com".into(),
            version: "v1".into(),
            kind: "Foo".into(),
        };
        let gvr = GroupVersionResource {
            group: "example.com".into(),
            version: "v1".into(),
            resource: "foos".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let cr_obj = json!({"apiVersion": "example.com/v1", "kind": "Foo",
                            "metadata": {"name": "f1", "namespace": "default"}});

        // CREATE
        let create_resp = manager
            .run_validating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "f1",
                Some(cr_obj.clone()),
                None,
                &user,
            )
            .await
            .unwrap_or_else(denial_response);
        assert!(
            matches!(create_resp, AdmissionResponse::Deny(ref r) if r.starts_with("admission webhook \"") && r.ends_with(": CR rejected"))
        );

        // UPDATE
        let update_resp = manager
            .run_validating_webhooks(
                &Operation::Update,
                &gvk,
                &gvr,
                Some("default"),
                "f1",
                Some(cr_obj.clone()),
                Some(cr_obj.clone()),
                &user,
            )
            .await
            .unwrap_or_else(denial_response);
        assert!(matches!(update_resp, AdmissionResponse::Deny(_)));

        // DELETE: object is None, oldObject carries the resource
        let delete_resp = manager
            .run_validating_webhooks(
                &Operation::Delete,
                &gvk,
                &gvr,
                Some("default"),
                "f1",
                None,
                Some(cr_obj),
                &user,
            )
            .await
            .unwrap_or_else(denial_response);
        assert!(matches!(delete_resp, AdmissionResponse::Deny(_)));

        handle.abort();
    }

    /// `paramKind` of a CRD resolves only through a served version, and a
    /// storage failure is an error, not "kind not known".
    #[tokio::test]
    async fn param_kind_crd_resolution() {
        let storage = Arc::new(MemoryStorage::new());
        let crd = |versions: Value| {
            json!({"metadata": {"name": "widgets.example.com"},
                   "spec": {"group": "example.com", "scope": "Namespaced",
                            "names": {"kind": "Widget", "plural": "widgets"},
                            "versions": versions},
                   "status": {"acceptedNames": {"kind": "Widget", "plural": "widgets"},
                              "conditions": [{"type": "Established", "status": "True"}]}})
        };
        storage
            .create(
                "/registry/customresourcedefinitions/widgets.example.com",
                &crd(json!([
                    {"name": "v1", "served": true},
                    {"name": "v0", "served": false},
                    {"name": "v2"}
                ])),
            )
            .await
            .unwrap();
        let m = AdmissionWebhookManager::new(storage);
        let r = |v: &'static str| {
            let m = &m;
            async move { m.resolve_param_resource("example.com", v, "Widget").await }
        };
        assert_eq!(
            r("v1").await.unwrap(),
            Some(("example_com_widgets".to_string(), true))
        );
        // `if !v.Served` (customresource_discovery_controller.go:116): an
        // absent `served` is false.
        assert_eq!(r("v2").await.unwrap(), None);
        // served: false is not discoverable.
        assert_eq!(r("v0").await.unwrap(), None);
        assert_eq!(r("v9").await.unwrap(), None);
    }

    fn crd_fixture(scope: &str, established: bool, spec_plural: &str) -> Value {
        json!({"metadata": {"name": "gadgets.example.com"},
               "spec": {"group": "example.com", "scope": scope,
                        "names": {"kind": "Gadget", "plural": spec_plural},
                        "versions": [{"name": "v1", "served": true}]},
               "status": {"acceptedNames": {"kind": "Gadget", "plural": "gadgets"},
                          "conditions": if established {
                              json!([{"type": "Established", "status": "True"}])
                          } else { json!([]) }}})
    }

    /// Discovery lists only Established CRDs, under `status.acceptedNames`
    /// (customresource_discovery_controller.go sync).
    #[tokio::test]
    async fn param_kind_crd_needs_established_and_uses_accepted_names() {
        for (scope, established, spec_plural, want) in [
            ("Namespaced", true, "gadgets", Some(true)),
            ("Cluster", true, "gadgets", Some(false)),
            // spec.names differs from the accepted names: acceptedNames wins.
            ("Namespaced", true, "gadgetz", Some(true)),
            ("Namespaced", false, "gadgets", None),
        ] {
            let storage = Arc::new(MemoryStorage::new());
            storage
                .create(
                    "/registry/customresourcedefinitions/gadgets.example.com",
                    &crd_fixture(scope, established, spec_plural),
                )
                .await
                .unwrap();
            let m = AdmissionWebhookManager::new(storage);
            let got = m
                .resolve_param_resource("example.com", "v1", "Gadget")
                .await
                .unwrap();
            assert_eq!(
                got,
                want.map(|ns| ("example_com_gadgets".to_string(), ns)),
                "{scope} established={established} specPlural={spec_plural}"
            );
        }
    }

    #[tokio::test]
    async fn param_kind_builtin_scope_is_the_discovery_scope() {
        let m = AdmissionWebhookManager::new(Arc::new(MemoryStorage::new()));
        let ns = m
            .resolve_param_resource("", "v1", "Namespace")
            .await
            .unwrap();
        assert_eq!(ns.map(|r| r.1), Some(false));
        let cm = m
            .resolve_param_resource("", "v1", "ConfigMap")
            .await
            .unwrap();
        assert_eq!(cm.map(|r| r.1), Some(true));
    }

    /// Every binding of a policy is dispatched: the second one rejecting
    /// rejects the request even though the first allows it
    /// (policy_dispatcher.go `Dispatch`).
    #[tokio::test]
    async fn vap_every_binding_of_a_policy_is_evaluated() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());
        storage
            .create::<serde_json::Value>(
                "/registry/validatingadmissionpolicies/p",
                &json!({
                    "apiVersion": "admissionregistration.k8s.io/v1",
                    "kind": "ValidatingAdmissionPolicy",
                    "metadata": {"name": "p", "creationTimestamp": chrono::Utc::now().to_rfc3339()},
                    "spec": {
                        "paramKind": {"apiVersion": "v1", "kind": "ConfigMap"},
                        "matchConstraints": {"resourceRules": [{
                            "apiGroups": [""], "apiVersions": ["v1"], "resources": ["configmaps"], "operations": ["CREATE"]}]},
                        "validations": [{"expression": "object.metadata.name == params.data.allowed", "message": "bad name"}]
                    }
                }),
            )
            .await
            .unwrap();
        for (b, param) in [("b1", "param-a"), ("b2", "param-b")] {
            storage
                .create::<serde_json::Value>(
                    &format!("/registry/validatingadmissionpolicybindings/{b}"),
                    &json!({
                        "apiVersion": "admissionregistration.k8s.io/v1",
                        "kind": "ValidatingAdmissionPolicyBinding",
                        "metadata": {"name": b, "creationTimestamp": (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339()},
                        "spec": {"policyName": "p", "validationActions": ["Deny"],
                                 "paramRef": {"name": param, "namespace": "default", "parameterNotFoundAction": "Deny"}}
                    }),
                )
                .await
                .unwrap();
        }
        for (name, allowed) in [("param-a", "test"), ("param-b", "other")] {
            storage
                .create::<serde_json::Value>(
                    &format!("/registry/configmaps/default/{name}"),
                    &param_cm(name, allowed, json!({})),
                )
                .await
                .unwrap();
        }
        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "ConfigMap".to_string(),
        };
        let r = manager
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk,
                Some(&json!({"metadata": {"name": "test"}})),
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await;
        assert!(r.is_err(), "the second binding must reject: {r:?}");
    }

    #[tokio::test]
    async fn vap_param_ref_explicit_namespace_overrides_request_namespace() {
        let storage_param = [("pc", param_cm("pc", "test", json!({})))];
        // Params live in `default`; an explicit paramRef.namespace selects it.
        assert!(run_param_vap(
            json!({"name": "pc", "namespace": "default", "parameterNotFoundAction": "Deny"}),
            &storage_param
        )
        .await
        .is_ok());
        // An explicit other namespace finds nothing: Deny.
        assert!(run_param_vap(
            json!({"name": "pc", "namespace": "other", "parameterNotFoundAction": "Deny"}),
            &storage_param
        )
        .await
        .is_err());
    }

    /// An unresolvable `paramKind` is a policy error, which `failurePolicy`
    /// decides: Fail rejects, Ignore admits.
    #[tokio::test]
    async fn vap_unresolved_param_kind_follows_failure_policy() {
        let kind = json!({"apiVersion": "example.com/v1", "kind": "Nope"});
        let r = json!({"name": "x", "parameterNotFoundAction": "Deny"});
        assert!(
            run_param_vap_with(kind.clone(), Some("Fail"), r.clone(), &[])
                .await
                .is_err()
        );
        assert!(run_param_vap_with(kind, Some("Ignore"), r, &[])
            .await
            .is_ok());
    }

    /// Test provider: `example.com/foos` is served as v1 and v2; conversion
    /// rewrites `apiVersion`.
    struct FoosV1V2;
    impl equivalent::EquivalenceProvider for FoosV1V2 {
        fn equivalents<'a>(
            &'a self,
            r: &'a GroupVersionResource,
            _: &'a str,
        ) -> equivalent::EquivFuture<
            'a,
            std::result::Result<Vec<(GroupVersionResource, GroupVersionKind)>, String>,
        > {
            let out = ["v1", "v2"]
                .iter()
                .filter(|v| **v != r.version)
                .map(|v| {
                    (
                        GroupVersionResource {
                            group: r.group.clone(),
                            version: v.to_string(),
                            resource: r.resource.clone(),
                        },
                        GroupVersionKind {
                            group: r.group.clone(),
                            version: v.to_string(),
                            kind: "Foo".into(),
                        },
                    )
                })
                .collect();
            Box::pin(async move { Ok(out) })
        }
        fn convert<'a>(
            &'a self,
            mut o: Value,
            to: &'a GroupVersionKind,
        ) -> equivalent::EquivFuture<'a, std::result::Result<Value, String>> {
            o["apiVersion"] = json!(format!("{}/{}", to.group, to.version));
            Box::pin(async move { Ok(o) })
        }
    }

    /// matchPolicy Equivalent (generic/webhook.go ShouldCallHook): a v1 request
    /// reaches a mutating webhook registered for v2; the patch is applied to the
    /// v2 object and the result is converted back to v1.
    #[tokio::test]
    async fn test_mutating_webhook_matches_equivalent_version_and_converts_back() {
        use base64::Engine;
        let patch = json!([{"op": "add", "path": "/metadata/labels", "value": {"m": "1"}}]);
        let resp = AdmissionReviewResponse {
            uid: String::new(),
            allowed: true,
            status: None,
            patch: Some(
                base64::engine::general_purpose::STANDARD.encode(patch.to_string().as_bytes()),
            ),
            patch_type: Some("JSONPatch".to_string()),
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(resp).await;
        let storage = Arc::new(MemoryStorage::new());
        let mut rule = cr_rule();
        rule.rule.api_versions = vec!["v2".into()];
        storage
            .create(
                "/registry/mutatingwebhookconfigurations/eq",
                &make_mutating_config("eq", &url, rule),
            )
            .await
            .unwrap();
        let manager =
            AdmissionWebhookManager::new(storage).with_equivalence_provider(Arc::new(FoosV1V2));
        let gvk = GroupVersionKind {
            group: "example.com".into(),
            version: "v1".into(),
            kind: "Foo".into(),
        };
        let gvr = GroupVersionResource {
            group: "example.com".into(),
            version: "v1".into(),
            resource: "foos".into(),
        };
        let user = UserInfo {
            username: "a".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let obj = json!({"apiVersion": "example.com/v1", "kind": "Foo", "metadata": {"name": "f"}});
        let (r, mutated) = manager
            .run_mutating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "f",
                Some(obj),
                None,
                &user,
            )
            .await
            .unwrap();
        handle.abort();
        assert!(r.is_allowed());
        let m = mutated.expect("mutated");
        assert_eq!(m["metadata"]["labels"]["m"], "1");
        assert_eq!(m["apiVersion"], "example.com/v1");
    }

    async fn count_validating_configs(m: &AdmissionWebhookManager<MemoryStorage>) -> usize {
        m.list_webhook_configurations("/registry/validatingwebhookconfigurations/", |v| {
            serde_json::from_value::<ValidatingWebhookConfiguration>(v)
        })
        .await
        .unwrap()
        .len()
    }

    /// Configurations come from a watch-backed cache (informer, upstream
    /// `configuration/*_webhook_manager.go`): a write is seen through the
    /// watch event, or at once through `invalidate_configurations`.
    #[tokio::test]
    async fn test_webhook_configuration_cache_follows_writes() {
        let storage = Arc::new(MemoryStorage::new());
        let manager = AdmissionWebhookManager::new(storage.clone());
        let prefix = "/registry/validatingwebhookconfigurations/";
        let cfg = |n: &str| make_validating_config(n, "https://127.0.0.1:1/x", cr_rule());
        storage
            .create(&format!("{prefix}a"), &cfg("a"))
            .await
            .unwrap();
        assert_eq!(count_validating_configs(&manager).await, 1);
        // Served from the cache: a write the watch has not reported is not
        // visible until the event (or an explicit invalidation).
        storage
            .create(&format!("{prefix}b"), &cfg("b"))
            .await
            .unwrap();
        let mut seen = 0;
        for _ in 0..100 {
            seen = count_validating_configs(&manager).await;
            if seen == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(seen, 2, "the watch event invalidates the cache");
        storage.delete(&format!("{prefix}a")).await.unwrap();
        manager.invalidate_configurations();
        assert_eq!(count_validating_configs(&manager).await, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_webhook_configuration_cache_single_watch_and_retry() {
        use std::sync::atomic::Ordering::SeqCst;
        let storage = Arc::new(MemoryStorage::new());
        let manager = Arc::new(AdmissionWebhookManager::new(storage.clone()));
        let prefix = "/registry/validatingwebhookconfigurations/";
        // A failed startup releases the reservation; the next request retries.
        manager.config_cache.fail_next_watch.store(true, SeqCst);
        manager.cached_configurations(prefix).await.unwrap();
        assert_eq!(manager.config_cache.watches_started.load(SeqCst), 0);
        // Concurrent cold-cache requests start exactly one watch.
        let mut tasks = Vec::new();
        for _ in 0..32 {
            let m = manager.clone();
            tasks.push(tokio::spawn(async move {
                m.cached_configurations(prefix).await.unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(manager.config_cache.watches_started.load(SeqCst), 1);
    }

    #[tokio::test]
    async fn test_mutating_webhook_applies_json_patch_to_custom_resource() {
        use base64::Engine;
        // Patch: add a label, then add an unknown field to spec
        let patch = serde_json::json!([
            {"op": "add", "path": "/metadata/labels", "value": {"mutated": "true"}},
            {"op": "add", "path": "/spec/extraField", "value": "leak"},
        ]);
        let patch_b64 =
            base64::engine::general_purpose::STANDARD.encode(patch.to_string().as_bytes());

        let mutate_resp = AdmissionReviewResponse {
            uid: String::new(),
            allowed: true,
            status: None,
            patch: Some(patch_b64),
            patch_type: Some("JSONPatch".to_string()),
            audit_annotations: None,
            warnings: None,
        };
        let (url, handle) = spawn_webhook_server(mutate_resp).await;

        let storage = Arc::new(MemoryStorage::new());
        let config = make_mutating_config("mutate-foos", &url, cr_rule());
        storage
            .create(
                "/registry/mutatingwebhookconfigurations/mutate-foos",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "example.com".into(),
            version: "v1".into(),
            kind: "Foo".into(),
        };
        let gvr = GroupVersionResource {
            group: "example.com".into(),
            version: "v1".into(),
            resource: "foos".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let cr_obj = json!({
            "apiVersion": "example.com/v1",
            "kind": "Foo",
            "metadata": {"name": "f1", "labels": {}},
            "spec": {"replicas": 1}
        });

        let (resp, mutated) = manager
            .run_mutating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "f1",
                Some(cr_obj),
                None,
                &user,
            )
            .await
            .unwrap();
        handle.abort();

        assert!(resp.is_allowed());
        let mutated = mutated.expect("mutated object");
        assert_eq!(
            mutated.pointer("/metadata/labels/mutated"),
            Some(&json!("true"))
        );
        // The webhook injected an unknown field — pruning must remove it next.
        assert_eq!(mutated.pointer("/spec/extraField"), Some(&json!("leak")));
    }

    #[tokio::test]
    async fn test_mutating_webhook_dryrun_rejected_when_side_effects_some() {
        // K8s rejects dry-run requests if the webhook declares Side Effects.
        let (url, handle) = spawn_webhook_server(AdmissionReviewResponse {
            uid: String::new(),
            allowed: true,
            status: None,
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        })
        .await;

        let storage = Arc::new(MemoryStorage::new());
        let mut config = make_mutating_config("mutate-pods", &url, pods_rule());
        // Mark this webhook as having Some side effects so dry-run must be refused.
        if let Some(ws) = config.webhooks.as_mut() {
            ws[0].side_effects = SideEffectClass::Some;
        }
        storage
            .create(
                "/registry/mutatingwebhookconfigurations/mutate-pods",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };

        let (resp, _obj) = manager
            .run_mutating_webhooks_with_dryrun(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "p",
                Some(json!({"metadata": {"name": "p"}})),
                None,
                &user,
                true, // dry-run
            )
            .await
            .unwrap();
        handle.abort();

        match resp {
            AdmissionResponse::Deny(reason) => assert!(
                reason.contains("does not support dry run"),
                "got reason: {}",
                reason
            ),
            other => panic!(
                "expected Deny for dry-run with side effects, got {:?}",
                other
            ),
        }
    }

    #[tokio::test]
    async fn test_mutating_webhook_dryrun_allowed_for_none_on_dryrun() {
        // sideEffects=NoneOnDryRun means: the webhook has side effects in
        // normal operation but knows to skip them when dryRun=true. The
        // apiserver should still call the webhook.
        let (url, handle) = spawn_webhook_server(AdmissionReviewResponse {
            uid: String::new(),
            allowed: true,
            status: None,
            patch: None,
            patch_type: None,
            audit_annotations: None,
            warnings: None,
        })
        .await;

        let storage = Arc::new(MemoryStorage::new());
        let mut config = make_mutating_config("mutate-pods-noneondryrun", &url, pods_rule());
        if let Some(ws) = config.webhooks.as_mut() {
            ws[0].side_effects = SideEffectClass::NoneOnDryRun;
        }
        storage
            .create(
                "/registry/mutatingwebhookconfigurations/mutate-pods-noneondryrun",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };

        let (resp, _obj) = manager
            .run_mutating_webhooks_with_dryrun(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "p",
                Some(json!({"metadata": {"name": "p"}})),
                None,
                &user,
                true,
            )
            .await
            .unwrap();
        handle.abort();
        assert!(
            resp.is_allowed(),
            "NoneOnDryRun should be allowed under dry-run, got {:?}",
            resp
        );
    }

    #[tokio::test]
    async fn test_validating_webhook_failure_policy_fail_blocks() {
        // Point at an unreachable URL with FailurePolicy=Fail so the
        // request is rejected.
        let storage = Arc::new(MemoryStorage::new());
        let mut config = make_validating_config(
            "fail-closed",
            "http://127.0.0.1:1/admit", // unreachable port
            pods_rule(),
        );
        if let Some(ws) = config.webhooks.as_mut() {
            ws[0].failure_policy = Some(FailurePolicy::Fail);
            ws[0].timeout_seconds = Some(1);
        }
        storage
            .create(
                "/registry/validatingwebhookconfigurations/fail-closed",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let result = manager
            .run_validating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "p",
                Some(json!({"metadata": {"name": "p"}})),
                None,
                &user,
            )
            .await;
        assert!(
            result.is_err(),
            "Fail policy should reject when webhook is unreachable"
        );
    }

    #[tokio::test]
    async fn test_validating_webhook_failure_policy_ignore_allows() {
        // Same setup but with FailurePolicy=Ignore — request must be allowed.
        let storage = Arc::new(MemoryStorage::new());
        let mut config =
            make_validating_config("fail-open", "http://127.0.0.1:1/admit", pods_rule());
        if let Some(ws) = config.webhooks.as_mut() {
            ws[0].failure_policy = Some(FailurePolicy::Ignore);
            ws[0].timeout_seconds = Some(1);
        }
        storage
            .create(
                "/registry/validatingwebhookconfigurations/fail-open",
                &config,
            )
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage);
        let gvk = GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        let gvr = GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        let user = UserInfo {
            username: "alice".into(),
            uid: "1".into(),
            groups: vec![],
        };
        let resp = manager
            .run_validating_webhooks(
                &Operation::Create,
                &gvk,
                &gvr,
                Some("default"),
                "p",
                Some(json!({"metadata": {"name": "p"}})),
                None,
                &user,
            )
            .await
            .unwrap();
        assert!(resp.is_allowed(), "Ignore policy must fail-open");
    }

    // ===== CR pruning after mutating webhook =====

    /// Smoke-test the structural pruning function used by the CR create handler.
    /// The CR handler calls `prune_custom_resource` AFTER applying webhook
    /// mutations so any fields injected by a mutator that are absent from the
    /// CRD's structural schema must be stripped before storage.
    #[test]
    fn test_prune_unknown_fields_after_webhook_mutation() {
        use kubernetes_rs_common::resources::{CustomResource, CustomResourceDefinition};

        // Build the CRD from JSON to avoid spelling out every field of the
        // structured types — the structural schema declares only `spec.replicas`.
        let crd_json = json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {"name": "foos.example.com"},
            "spec": {
                "group": "example.com",
                "names": {"plural": "foos", "singular": "foo", "kind": "Foo", "listKind": "FooList"},
                "scope": "Namespaced",
                "versions": [{
                    "name": "v1",
                    "served": true,
                    "storage": true,
                    "schema": {
                        "openAPIV3Schema": {
                            "type": "object",
                            "properties": {
                                "spec": {
                                    "type": "object",
                                    "properties": {
                                        "replicas": {"type": "integer"}
                                    }
                                }
                            }
                        }
                    }
                }]
            }
        });
        let crd: CustomResourceDefinition = serde_json::from_value(crd_json).unwrap();

        // CR with a webhook-injected unknown field in spec.
        let cr_json = json!({
            "apiVersion": "example.com/v1",
            "kind": "Foo",
            "metadata": {"name": "f1"},
            "spec": {"replicas": 3, "extraField": "leak"}
        });
        let mut cr: CustomResource = serde_json::from_value(cr_json).unwrap();

        // Reuse the same pruning function the create handler calls.
        kubernetes_rs_common::resources::crd::prune_custom_resource(&crd, "v1", &mut cr);

        let pruned_spec = cr.spec.expect("spec preserved");
        assert_eq!(pruned_spec.get("replicas"), Some(&json!(3)));
        assert!(
            pruned_spec.get("extraField").is_none(),
            "extraField must be pruned: {:?}",
            pruned_spec
        );
    }
}

/// Dispatcher call sites of `admission/metrics/metrics.go`
/// (validating/dispatcher.go:141-209, mutating/dispatcher.go:169-215).
#[cfg(test)]
mod dispatcher_metrics_tests {
    use super::*;
    use crate::admission_metrics::tests::{counter_or_zero, hist_count, hist_count_or_zero};
    use kubernetes_rs_common::admission::AdmissionStatus;
    use kubernetes_rs_common::resources::{
        MutatingWebhook, OperationType, Rule, RuleWithOperations, SideEffectClass,
        ValidatingWebhook, WebhookClientConfig,
    };
    use kubernetes_rs_storage::memory::MemoryStorage;
    use serde_json::json;

    /// A webhook server answering every POST with `status` and the canned
    /// review (`allowed`, optional denial `code`).
    async fn serve(status: u16, allowed: bool, code: Option<i32>) -> String {
        serve_with(status, allowed, code, None, None).await
    }

    async fn serve_with(
        status: u16,
        allowed: bool,
        code: Option<i32>,
        warnings: Option<Vec<String>>,
        audit_annotations: Option<std::collections::HashMap<String, String>>,
    ) -> String {
        use axum::{http::StatusCode, routing::post, Json, Router};
        let app = Router::new().route(
            "/admit",
            post(move |Json(review): Json<AdmissionReview>| async move {
                let (warnings, audit_annotations) = (warnings.clone(), audit_annotations.clone());
                let uid = review.request.map(|r| r.uid).unwrap_or_default();
                let resp = AdmissionReviewResponse {
                    uid,
                    allowed,
                    status: code.map(|c| AdmissionStatus {
                        details: None,
                        status: "Failure".into(),
                        message: Some("nope".into()),
                        reason: None,
                        code: Some(c),
                        metadata: None,
                    }),
                    patch: None,
                    patch_type: None,
                    audit_annotations,
                    warnings,
                };
                (
                    StatusCode::from_u16(status).unwrap(),
                    Json(AdmissionReview::new_response(resp)),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        format!("http://{addr}/admit")
    }

    fn rule() -> RuleWithOperations {
        RuleWithOperations {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".into()],
                api_versions: vec!["v1".into()],
                resources: vec!["configmaps".into()],
                scope: None,
            },
        }
    }

    fn gvk() -> GroupVersionKind {
        GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "ConfigMap".into(),
        }
    }

    fn gvr() -> GroupVersionResource {
        GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "configmaps".into(),
        }
    }

    fn user() -> UserInfo {
        UserInfo {
            username: "u".into(),
            uid: "1".into(),
            groups: vec![],
        }
    }

    async fn run_validating(
        name: &str,
        url: &str,
        policy: FailurePolicy,
    ) -> Result<AdmissionResponse> {
        run_validating_many(&[(name, url, policy)]).await
    }

    async fn run_validating_many(
        hooks: &[(&str, &str, FailurePolicy)],
    ) -> Result<AdmissionResponse> {
        let name = hooks[0].0;
        let storage = Arc::new(MemoryStorage::new());
        let cfg = ValidatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".into(),
            kind: "ValidatingWebhookConfiguration".into(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(
                hooks
                    .iter()
                    .map(|(hname, url, policy)| ValidatingWebhook {
                        name: (*hname).into(),
                        client_config: WebhookClientConfig {
                            url: Some((*url).into()),
                            service: None,
                            ca_bundle: None,
                        },
                        rules: vec![rule()],
                        failure_policy: Some(policy.clone()),
                        match_policy: None,
                        namespace_selector: None,
                        object_selector: None,
                        side_effects: SideEffectClass::None,
                        timeout_seconds: Some(2),
                        admission_review_versions: vec!["v1".into()],
                        match_conditions: None,
                    })
                    .collect(),
            ),
        };
        storage
            .create(
                &format!("/registry/validatingwebhookconfigurations/{name}"),
                &cfg,
            )
            .await
            .unwrap();
        AdmissionWebhookManager::new(storage)
            .run_validating_webhooks(
                &Operation::Create,
                &gvk(),
                &gvr(),
                Some("default"),
                "c",
                Some(json!({"metadata": {"name": "c"}})),
                None,
                &user(),
            )
            .await
    }

    /// validating/dispatcher.go:233-244: warnings and `<webhook>/<key>` audit
    /// annotations of the response reach the request, allowed or denied.
    #[tokio::test]
    async fn validating_webhook_warnings_and_audit_annotations_are_reported() {
        let ann = std::collections::HashMap::from([("k".to_string(), "v".to_string())]);
        let url = serve_with(200, true, None, Some(vec!["watch out".into()]), Some(ann)).await;
        let (res, fx) =
            side_effects::collect(run_validating("fx.example.com", &url, FailurePolicy::Fail))
                .await;
        assert!(matches!(res.unwrap(), AdmissionResponse::Allow));
        assert_eq!(fx.warnings, ["watch out"]);
        assert_eq!(
            fx.audit_annotations,
            [("fx.example.com/k".to_string(), "v".to_string())]
        );
    }

    /// validating/dispatcher.go:233-244 runs in every webhook goroutine, so a
    /// denial (or Fail-policy error) must not drop the warnings and audit
    /// annotations of the other completed webhooks.
    #[tokio::test]
    async fn validating_side_effects_survive_a_denial_and_an_error() {
        let ann = |v: &str| std::collections::HashMap::from([("k".to_string(), v.to_string())]);
        let deny = serve_with(
            200,
            false,
            None,
            Some(vec!["denier".into()]),
            Some(ann("d")),
        )
        .await;
        let ok = serve_with(200, true, None, Some(vec!["later".into()]), Some(ann("o"))).await;
        let (res, fx) = side_effects::collect(run_validating_many(&[
            ("a.example.com", &deny, FailurePolicy::Fail),
            ("b.example.com", &ok, FailurePolicy::Fail),
        ]))
        .await;
        // `return rejectionErr.Status`: a denial is a typed Status error.
        assert!(matches!(res, Err(kubernetes_rs_common::Error::Status(_))));
        assert!(fx.warnings.contains(&"denier".to_string()));
        assert!(fx.warnings.contains(&"later".to_string()));
        assert_eq!(fx.audit_annotations.len(), 2);

        // A failing (Fail policy) webhook first: the next one still reports.
        let bad = serve_with(500, true, None, None, None).await;
        let (res, fx) = side_effects::collect(run_validating_many(&[
            ("a.example.com", &bad, FailurePolicy::Fail),
            ("b.example.com", &ok, FailurePolicy::Fail),
        ]))
        .await;
        assert!(res.is_err());
        assert_eq!(fx.warnings, ["later"]);
    }

    /// mutating/dispatcher.go:247,387,403-408,424-459: every call leaves a
    /// `mutation.*` annotation; an applied patch leaves a Request-level `patch.*`.
    #[tokio::test]
    async fn mutating_webhook_records_mutation_and_patch_annotations() {
        let url = serve_with(200, true, None, None, None).await;
        let (res, fx) =
            side_effects::collect(run_mutating("mut.example.com", &url, FailurePolicy::Fail)).await;
        assert!(res.is_ok());
        assert_eq!(
            fx.audit_annotations,
            [(
                "mutation.webhook.admission.k8s.io/round_0_index_0".to_string(),
                r#"{"configuration":"mut.example.com","webhook":"mut.example.com","mutated":false}"#
                    .to_string()
            )]
        );
        let ((), fx) = side_effects::collect(async {
            record_patch_annotation(
                1,
                2,
                "cfg",
                "hook",
                r#"[{"op":"add","path":"/a","value":1}]"#,
            )
        })
        .await;
        let (k, v) = &fx.request_level_annotations[0];
        assert_eq!(k, "patch.webhook.admission.k8s.io/round_1_index_2");
        let v: Value = serde_json::from_str(v).unwrap();
        assert_eq!(v["patchType"], "JSONPatch");
        assert_eq!(v["patch"][0]["path"], "/a");
    }

    /// A webhook server answering the n-th POST with `steps[n]` (the last one
    /// repeats): `(http status, JSON patch)`; a patch is returned allowed.
    async fn serve_seq(steps: Vec<(u16, Option<&'static str>)>) -> String {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let n = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            "/admit",
            post(move |Json(review): Json<AdmissionReview>| {
                let i = n.fetch_add(1, Ordering::SeqCst).min(steps.len() - 1);
                let (status, patch) = steps[i];
                async move {
                    use base64::Engine;
                    let uid = review.request.map(|r| r.uid).unwrap_or_default();
                    let resp = AdmissionReviewResponse {
                        uid,
                        allowed: true,
                        status: None,
                        patch: patch.map(|p| base64::engine::general_purpose::STANDARD.encode(p)),
                        patch_type: patch.map(|_| "JSONPatch".to_string()),
                        audit_annotations: None,
                        warnings: None,
                    };
                    (
                        StatusCode::from_u16(status).unwrap(),
                        Json(AdmissionReview::new_response(resp)),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        format!("http://{addr}/admit")
    }

    /// A webhook allowing every request with `patch` of `patch_type`.
    async fn serve_patch(patch: &'static str, patch_type: &'static str) -> String {
        use axum::{routing::post, Json, Router};
        let app = Router::new().route(
            "/admit",
            post(move |Json(review): Json<AdmissionReview>| async move {
                use base64::Engine;
                let uid = review.request.map(|r| r.uid).unwrap_or_default();
                Json(AdmissionReview::new_response(AdmissionReviewResponse {
                    uid,
                    allowed: true,
                    status: None,
                    patch: Some(base64::engine::general_purpose::STANDARD.encode(patch)),
                    patch_type: Some(patch_type.to_string()),
                    audit_annotations: None,
                    warnings: None,
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        format!("http://{addr}/admit")
    }

    const ADD_X: &str = r#"[{"op":"add","path":"/data","value":{"x":"1"}}]"#;

    /// One mutating webhook of a multi-webhook configuration: (name, url,
    /// resource it matches, failurePolicy, reinvocationPolicy).
    type Hook<'a> = (&'a str, &'a str, &'a str, FailurePolicy, ReinvocationPolicy);

    /// Run the full mutating pass (with reinvocation) over one configuration
    /// `cfg` holding `hooks` in order, collecting the audit annotations as
    /// `(key, value)` sorted by key.
    async fn run_mutating_multi(
        cfg: &str,
        hooks: Vec<Hook<'_>>,
    ) -> (Result<AdmissionResponse>, Vec<(String, String)>) {
        let storage = Arc::new(MemoryStorage::new());
        let webhooks = hooks
            .into_iter()
            .map(|(name, url, resource, policy, reinvocation)| {
                let mut r = rule();
                r.rule.resources = vec![resource.into()];
                MutatingWebhook {
                    name: name.into(),
                    client_config: WebhookClientConfig {
                        url: Some(url.into()),
                        service: None,
                        ca_bundle: None,
                    },
                    rules: vec![r],
                    failure_policy: Some(policy),
                    match_policy: None,
                    namespace_selector: None,
                    object_selector: None,
                    side_effects: SideEffectClass::None,
                    timeout_seconds: Some(2),
                    admission_review_versions: vec!["v1".into()],
                    match_conditions: None,
                    reinvocation_policy: Some(reinvocation),
                }
            })
            .collect();
        let c = MutatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".into(),
            kind: "MutatingWebhookConfiguration".into(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(cfg),
            webhooks: Some(webhooks),
        };
        storage
            .create(
                &format!("/registry/mutatingwebhookconfigurations/{cfg}"),
                &c,
            )
            .await
            .unwrap();
        let (res, fx) =
            side_effects::collect(AdmissionWebhookManager::new(storage).run_mutating_webhooks(
                &Operation::Create,
                &gvk(),
                &gvr(),
                Some("default"),
                "c",
                Some(json!({"metadata": {"name": "c"}})),
                None,
                &user(),
            ))
            .await;
        let mut ann = fx.audit_annotations;
        ann.extend(fx.request_level_annotations);
        ann.sort();
        (res.map(|(r, _)| r), ann)
    }

    fn keys(ann: &[(String, String)], kind: &str) -> Vec<String> {
        ann.iter()
            .filter(|(k, _)| k.starts_with(&format!("{kind}.webhook.admission.k8s.io/")))
            .map(|(k, _)| {
                k.trim_start_matches(&format!("{kind}.webhook.admission.k8s.io/"))
                    .to_string()
            })
            .collect()
    }

    use FailurePolicy::{Fail, Ignore};
    use ReinvocationPolicy::{IfNeeded, Never};

    /// mutating/dispatcher.go:127,164-166: `i` is the position in the whole
    /// accessor list (`hookSource.Webhooks()`, generic/webhook.go:260), so a
    /// non-matching first webhook still occupies index 0.
    #[tokio::test]
    async fn mutating_index_counts_unmatched_hooks() {
        let b = serve_seq(vec![(200, None)]).await;
        let (r, ann) = run_mutating_multi(
            "idx-unmatched",
            vec![
                ("a", &b, "secrets", Fail, Never),
                ("b", &b, "configmaps", Fail, Never),
            ],
        )
        .await;
        assert!(r.is_ok());
        assert_eq!(keys(&ann, "mutation"), ["round_0_index_1"]);
    }

    /// Several matching webhooks get sequential indices.
    #[tokio::test]
    async fn mutating_matching_hooks_get_sequential_indices() {
        let b = serve_seq(vec![(200, None)]).await;
        let (r, ann) = run_mutating_multi(
            "idx-seq",
            vec![
                ("a", &b, "configmaps", Fail, Never),
                ("b", &b, "configmaps", Fail, Never),
                ("c", &b, "configmaps", Fail, Never),
            ],
        )
        .await;
        assert!(r.is_ok());
        assert_eq!(
            keys(&ann, "mutation"),
            ["round_0_index_0", "round_0_index_1", "round_0_index_2"]
        );
    }

    /// A webhook skipped during reinvocation (never reinvocable) keeps its
    /// original index for the ones that are reinvoked (round 1).
    #[tokio::test]
    async fn mutating_reinvocation_skipped_hook_keeps_index() {
        let quiet = serve_seq(vec![(200, None)]).await;
        let patching = serve_seq(vec![(200, Some(ADD_X))]).await;
        // a: Never (skipped in round 1), b: IfNeeded, c patches in round 0.
        let (r, ann) = run_mutating_multi(
            "idx-reinvoke",
            vec![
                ("a", &quiet, "configmaps", Fail, Never),
                ("b", &quiet, "configmaps", Fail, IfNeeded),
                ("c", &patching, "configmaps", Fail, Never),
            ],
        )
        .await;
        assert!(r.is_ok());
        assert_eq!(
            keys(&ann, "mutation"),
            [
                "round_0_index_0",
                "round_0_index_1",
                "round_0_index_2",
                "round_1_index_1"
            ]
        );
        assert_eq!(keys(&ann, "patch"), ["round_0_index_2"]);
    }

    /// A webhook failing open during reinvocation is annotated with round 1
    /// (`failedOpenAnnotationKey`, mutating/dispatcher.go:396).
    #[tokio::test]
    async fn mutating_fail_open_during_reinvocation_uses_round_1() {
        let flaky = serve_seq(vec![(200, None), (500, None)]).await;
        let patching = serve_seq(vec![(200, Some(ADD_X))]).await;
        let (r, ann) = run_mutating_multi(
            "idx-fo-reinvoke",
            vec![
                ("a", &flaky, "configmaps", Ignore, IfNeeded),
                ("b", &patching, "configmaps", Fail, Never),
            ],
        )
        .await;
        assert!(r.is_ok());
        assert_eq!(keys(&ann, "failed-open.mutating"), ["round_1_index_0"]);
        assert_eq!(
            ann.iter()
                .find(|(k, _)| k.starts_with("failed-open.mutating"))
                .unwrap()
                .1,
            "a"
        );
    }

    /// mutating/dispatcher.go:336-339 (undecodable patch) and :378-379
    /// (unsupported patch type) are `ErrCallingWebhook`s: on Ignore the webhook
    /// fails open and `addFailedOpenAnnotation()` runs (:212).
    #[tokio::test]
    async fn mutating_bad_patch_fails_open_with_annotation() {
        for (case, patch, ty) in [
            ("bad-json", "not json", "JSONPatch"),
            (
                "bad-type",
                r#"[{"op":"add","path":"/data","value":{}}]"#,
                "Other",
            ),
        ] {
            let url = serve_patch(patch, ty).await;
            let (r, ann) = run_mutating_multi(
                &format!("bad-patch-{case}"),
                vec![
                    ("a", &url, "secrets", Fail, Never),
                    ("b", &url, "configmaps", Ignore, Never),
                ],
            )
            .await;
            assert!(r.is_ok(), "{case}: {r:?}");
            assert_eq!(
                keys(&ann, "failed-open.mutating"),
                ["round_0_index_1"],
                "{case}"
            );
            assert_eq!(keys(&ann, "mutation"), ["round_0_index_1"], "{case}");
            assert!(keys(&ann, "patch").is_empty(), "{case}: {ann:?}");
        }
    }

    /// A rest-client failure (unbuildable target) fails open at the webhook's
    /// accessor index, after an unmatched one, with a `mutated:false`
    /// annotation from the deferred `addMutationAnnotation`.
    #[tokio::test]
    async fn mutating_fail_open_index_after_unmatched() {
        let b = serve_seq(vec![(200, None)]).await;
        let (r, ann) = run_mutating_multi(
            "idx-fo",
            vec![
                ("a", &b, "secrets", Fail, Never),
                ("b", "http://127.0.0.1:1/admit", "configmaps", Ignore, Never),
            ],
        )
        .await;
        assert!(r.is_ok());
        assert_eq!(keys(&ann, "failed-open.mutating"), ["round_0_index_1"]);
        assert_eq!(keys(&ann, "mutation"), ["round_0_index_1"]);
    }

    /// mutating/dispatcher.go:207-213: `context.Canceled` on Ignore leaves no
    /// failed-open annotation (the deferred mutation annotation is still
    /// written, `mutated:false`).
    #[tokio::test]
    async fn mutating_cancelled_ignore_has_no_failed_open_annotation() {
        let url = serve_hanging().await;
        let ((r, ann), ()) = (
            cancelled_after_call_starts(run_mutating_multi(
                "idx-cancel",
                vec![("a", &url, "configmaps", Ignore, Never)],
            ))
            .await,
            (),
        );
        assert!(r.is_err());
        assert!(keys(&ann, "failed-open.mutating").is_empty(), "{ann:?}");
        assert_eq!(keys(&ann, "mutation"), ["round_0_index_0"]);
    }

    /// validating/dispatcher.go:202-211: `context.Canceled` on Ignore leaves
    /// no failed-open annotation.
    #[tokio::test]
    async fn validating_cancelled_ignore_has_no_failed_open_annotation() {
        let url = serve_hanging().await;
        let (r, fx) = side_effects::collect(cancelled_after_call_starts(run_validating(
            "idx-v-cancel",
            &url,
            FailurePolicy::Ignore,
        )))
        .await;
        assert!(r.is_ok());
        assert!(
            fx.audit_annotations.is_empty(),
            "{:?}",
            fx.audit_annotations
        );
    }

    /// A denying webhook still leaves its `mutation.*` annotation, with
    /// `mutated:false` (the `defer` of callAttrMutatingHook).
    #[tokio::test]
    async fn mutating_denial_records_mutated_false() {
        let url = serve(200, false, Some(403)).await;
        let (r, fx) =
            side_effects::collect(run_mutating("deny-ann", &url, FailurePolicy::Fail)).await;
        assert!(matches!(r, Err(kubernetes_rs_common::Error::Status(_))));
        assert_eq!(
            fx.audit_annotations,
            [(
                "mutation.webhook.admission.k8s.io/round_0_index_0".to_string(),
                r#"{"configuration":"deny-ann","webhook":"deny-ann","mutated":false}"#.to_string()
            )]
        );
    }

    /// jsonpatch.DecodePatch ops are maps: keys sorted, raw values compacted,
    /// explicit null kept (mutating/dispatcher.go:336,387; dispatcher_test.go:58+).
    #[test]
    fn patch_annotation_ops_are_sorted_maps_with_raw_values() {
        let value = |patch: &str| {
            let (_, fx) = futures::executor::block_on(side_effects::collect(async {
                record_patch_annotation(0, 0, "c", "w", patch);
            }));
            fx.request_level_annotations[0].1.clone()
        };
        let wrap = |p: &str| {
            format!(r#"{{"configuration":"c","webhook":"w","patch":{p},"patchType":"JSONPatch"}}"#)
        };
        assert_eq!(
            value(r#"[{"op":"move","path":"/b","from":"/a"}]"#),
            wrap(r#"[{"from":"/a","op":"move","path":"/b"}]"#)
        );
        assert_eq!(
            value(r#"[{"op":"copy","from":"/a","path":"/b"}]"#),
            wrap(r#"[{"from":"/a","op":"copy","path":"/b"}]"#)
        );
        assert_eq!(
            value(r#"[{"op":"replace","path":"/a","value":null}]"#),
            wrap(r#"[{"op":"replace","path":"/a","value":null}]"#)
        );
        assert_eq!(
            value(r#"[ { "path" : "/a/b", "value" : { "z": 1, "y": [ 1, 2 ] }, "op" : "add" } ]"#),
            wrap(r#"[{"op":"add","path":"/a/b","value":{"z":1,"y":[1,2]}}]"#)
        );
        assert_eq!(
            value(
                "[{\"op\":\"add\",\"path\":\"/a\",\"value\":\"<a>&b\u{2028}\u{2029}\",\"x\":1.50}]"
            ),
            wrap(
                r#"[{"op":"add","path":"/a","value":"\u003ca\u003e\u0026b\u2028\u2029","x":1.50}]"#
            )
        );
        assert_eq!(value("[]"), wrap("[]"));
    }

    /// `MutationAuditAnnotation` / `PatchAuditAnnotation` marshal in
    /// declaration order (mutating/dispatcher_test.go:28-120), keeping `[]`.
    #[test]
    fn annotation_values_follow_go_field_order() {
        let (_, fx) = futures::executor::block_on(side_effects::collect(async {
            record_mutation_annotation(0, 0, "test-config", "test-webhook", true);
            record_patch_annotation(0, 0, "test-config", "test-webhook", "[]");
        }));
        assert_eq!(
            fx.audit_annotations[0].1,
            r#"{"configuration":"test-config","webhook":"test-webhook","mutated":true}"#
        );
        assert_eq!(
            fx.request_level_annotations[0].1,
            r#"{"configuration":"test-config","webhook":"test-webhook","patch":[],"patchType":"JSONPatch"}"#
        );
    }

    async fn run_mutating(
        name: &str,
        url: &str,
        policy: FailurePolicy,
    ) -> Result<AdmissionResponse> {
        let storage = Arc::new(MemoryStorage::new());
        let cfg = MutatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".into(),
            kind: "MutatingWebhookConfiguration".into(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(vec![MutatingWebhook {
                name: name.into(),
                client_config: WebhookClientConfig {
                    url: Some(url.into()),
                    service: None,
                    ca_bundle: None,
                },
                rules: vec![rule()],
                failure_policy: Some(policy),
                match_policy: None,
                namespace_selector: None,
                object_selector: None,
                side_effects: SideEffectClass::None,
                timeout_seconds: Some(2),
                admission_review_versions: vec!["v1".into()],
                match_conditions: None,
                reinvocation_policy: None,
            }]),
        };
        storage
            .create(
                &format!("/registry/mutatingwebhookconfigurations/{name}"),
                &cfg,
            )
            .await
            .unwrap();
        AdmissionWebhookManager::new(storage)
            .run_mutating_webhooks(
                &Operation::Create,
                &gvk(),
                &gvr(),
                Some("default"),
                "c",
                Some(json!({"metadata": {"name": "c"}})),
                None,
                &user(),
            )
            .await
            .map(|(r, _)| r)
    }

    fn request_total(name: &str, ty: &str, code: &str, rejected: &str) -> u64 {
        counter_or_zero(
            "apiserver_admission_webhook_request_total",
            &[
                ("name", name),
                ("type", ty),
                ("operation", "CREATE"),
                ("code", code),
                ("rejected", rejected),
            ],
        )
    }

    fn rejection(name: &str, ty: &str, error_type: &str, code: &str) -> u64 {
        counter_or_zero(
            "apiserver_admission_webhook_rejection_count",
            &[
                ("name", name),
                ("type", ty),
                ("operation", "CREATE"),
                ("error_type", error_type),
                ("rejection_code", code),
            ],
        )
    }

    fn latency(name: &str, ty: &str, rejected: &str) -> u64 {
        hist_count(
            "apiserver_admission_webhook_admission_duration_seconds",
            &[
                ("name", name),
                ("type", ty),
                ("operation", "CREATE"),
                ("rejected", rejected),
            ],
        )
    }

    fn fail_open(name: &str, ty: &str) -> u64 {
        counter_or_zero(
            "apiserver_admission_webhook_fail_open_count",
            &[("name", name), ("type", ty)],
        )
    }

    /// dispatcher.go:195: success is `ObserveWebhook(..., false, "validating", 200)`
    /// (the validating dispatcher labels its type `validating`, not `validate`).
    #[tokio::test]
    async fn validating_allow_observes_200() {
        let url = serve(200, true, None).await;
        run_validating("m-v-allow", &url, FailurePolicy::Fail)
            .await
            .unwrap();
        assert_eq!(request_total("m-v-allow", "validating", "200", "false"), 1);
        assert_eq!(latency("m-v-allow", "validating", "false"), 1);
    }

    /// dispatcher.go:185-188: `ErrWebhookRejection` observes `no_error` with
    /// the (>=400) status code.
    #[tokio::test]
    async fn validating_denial_observes_rejection_no_error() {
        let url = serve(200, false, Some(403)).await;
        let r = run_validating("m-v-deny", &url, FailurePolicy::Fail)
            .await
            .unwrap_err();
        assert!(matches!(r, kubernetes_rs_common::Error::Status(_)), "{r:?}");
        assert_eq!(rejection("m-v-deny", "validating", "no_error", "403"), 1);
        assert_eq!(request_total("m-v-deny", "validating", "403", "true"), 1);
        assert_eq!(latency("m-v-deny", "validating", "true"), 1);
    }

    /// `ToStatusErr` (errors/statuserror.go:31-34): a denial without a code
    /// is reported as 400.
    #[tokio::test]
    async fn validating_denial_without_code_is_400() {
        let url = serve(200, false, None).await;
        let e = run_validating("m-v-deny400", &url, FailurePolicy::Fail)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, kubernetes_rs_common::Error::Status(s) if s.code == Some(400)),
            "{e:?}"
        );
        assert_eq!(rejection("m-v-deny400", "validating", "no_error", "400"), 1);
    }

    /// dispatcher.go:179-184: `ErrCallingWebhook` on Fail is rejected with
    /// `calling_webhook_error`; a transport failure is a 503
    /// (`NewServiceUnavailable`, :287-289).
    #[tokio::test]
    async fn validating_unreachable_fail_observes_calling_webhook_error() {
        let r = run_validating("m-v-down", "http://127.0.0.1:1/admit", FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(
            rejection("m-v-down", "validating", "calling_webhook_error", "503"),
            1
        );
        assert_eq!(request_total("m-v-down", "validating", "503", "true"), 1);
    }

    /// dispatcher.go:201-209: on Ignore the call is not rejected and the
    /// fail-open counter ticks.
    #[tokio::test]
    async fn validating_unreachable_ignore_observes_fail_open() {
        run_validating(
            "m-v-open",
            "http://127.0.0.1:1/admit",
            FailurePolicy::Ignore,
        )
        .await
        .unwrap();
        assert_eq!(fail_open("m-v-open", "validating"), 1);
        assert_eq!(request_total("m-v-open", "validating", "503", "false"), 1);
    }

    /// A webhook that never answers within the test.
    async fn serve_hanging() -> String {
        let app = axum::Router::new().route(
            "/admit",
            axum::routing::post(|| async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                axum::http::StatusCode::OK
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        format!("http://{addr}/admit")
    }

    /// Run `f` as a request that is cancelled 200ms in.
    async fn cancelled_after_call_starts<F: std::future::Future>(f: F) -> F::Output {
        let (canceller, ctx) = cancellation::request_cancellation();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            canceller.cancel();
        });
        cancellation::with_request_cancellation(ctx, f).await
    }

    /// validating/dispatcher.go:179-184: a call ended by `context.Canceled`
    /// on a Fail webhook is rejected and timed, but `ObserveWebhookRejection`
    /// is skipped.
    #[tokio::test]
    async fn validating_cancelled_fail_skips_rejection_metric() {
        let url = serve_hanging().await;
        let r = cancelled_after_call_starts(run_validating(
            "m-v-cancel-fail",
            &url,
            FailurePolicy::Fail,
        ))
        .await;
        assert!(r.is_err());
        assert_eq!(
            rejection(
                "m-v-cancel-fail",
                "validating",
                "calling_webhook_error",
                "503"
            ),
            0
        );
        assert_eq!(
            request_total("m-v-cancel-fail", "validating", "503", "true"),
            1
        );
    }

    /// validating/dispatcher.go:201-204: on Ignore a cancelled call logs
    /// "Context canceled when calling webhook" instead of `ObserveWebhookFailOpen`.
    #[tokio::test]
    async fn validating_cancelled_ignore_is_not_fail_open() {
        let url = serve_hanging().await;
        cancelled_after_call_starts(run_validating(
            "m-v-cancel-open",
            &url,
            FailurePolicy::Ignore,
        ))
        .await
        .unwrap();
        assert_eq!(fail_open("m-v-cancel-open", "validating"), 0);
        assert_eq!(
            request_total("m-v-cancel-open", "validating", "503", "false"),
            1
        );
    }

    /// A call ended by `context.DeadlineExceeded` (not `Canceled`) ends the
    /// call too, but is NOT kept out of the rejection metric
    /// (`errors.Is(err.Reason, context.Canceled)`, validating/dispatcher.go:180).
    #[tokio::test]
    async fn validating_deadline_exceeded_counts_rejection_metric() {
        let url = serve_hanging().await;
        let (_c, ctx) = cancellation::request_cancellation_with_deadline(Some(
            tokio::time::Instant::now() + Duration::from_millis(200),
        ));
        let r = cancellation::with_request_cancellation(
            ctx,
            run_validating("m-v-deadline-fail", &url, FailurePolicy::Fail),
        )
        .await;
        assert!(r.is_err());
        assert_eq!(
            rejection(
                "m-v-deadline-fail",
                "validating",
                "calling_webhook_error",
                "503"
            ),
            1
        );
    }

    /// validating/dispatcher.go:118-124: an already cancelled request makes no
    /// remote call and fails with a 504 Timeout.
    #[tokio::test]
    async fn validating_precancelled_request_makes_no_call() {
        let (canceller, ctx) = cancellation::request_cancellation();
        canceller.cancel();
        let r = cancellation::with_request_cancellation(
            ctx,
            run_validating(
                "m-v-precancel",
                "http://127.0.0.1:1/admit",
                FailurePolicy::Fail,
            ),
        )
        .await;
        match r {
            Err(kubernetes_rs_common::Error::Status(s)) => assert_eq!(s.code, Some(504)),
            other => panic!("expected a 504 Timeout status, got {other:?}"),
        }
        assert_eq!(
            request_total("m-v-precancel", "validating", "503", "true"),
            0
        );
    }

    /// mutating/dispatcher.go:174-177, :206-223: cancelled on Ignore is
    /// neither a rejection nor a fail-open, and the dispatcher stops with a
    /// 504 Timeout because the parent context is done.
    #[tokio::test]
    async fn mutating_cancelled_ignore_stops_with_timeout() {
        let url = serve_hanging().await;
        let r = cancelled_after_call_starts(run_mutating(
            "m-m-cancel-open",
            &url,
            FailurePolicy::Ignore,
        ))
        .await;
        match r {
            Err(kubernetes_rs_common::Error::Status(s)) => assert_eq!(s.code, Some(504)),
            other => panic!("expected a 504 Timeout status, got {other:?}"),
        }
        assert_eq!(fail_open("m-m-cancel-open", "admit"), 0);
        assert_eq!(
            rejection("m-m-cancel-open", "admit", "calling_webhook_error", "503"),
            0
        );
    }

    /// mutating/dispatcher.go:174-177: cancelled on Fail skips only the
    /// rejection counter.
    #[tokio::test]
    async fn mutating_cancelled_fail_skips_rejection_metric() {
        let url = serve_hanging().await;
        let r =
            cancelled_after_call_starts(run_mutating("m-m-cancel-fail", &url, FailurePolicy::Fail))
                .await;
        assert!(r.is_err());
        assert_eq!(
            rejection("m-m-cancel-fail", "admit", "calling_webhook_error", "503"),
            0
        );
        assert_eq!(request_total("m-m-cancel-fail", "admit", "503", "true"), 1);
    }

    /// client-go turns a non-2xx response into a `StatusError` carrying the
    /// HTTP code, which `ErrCallingWebhook.Status` keeps (:281-285).
    #[tokio::test]
    async fn validating_http_500_observes_its_code() {
        let url = serve(500, true, None).await;
        let r = run_validating("m-v-500", &url, FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(
            rejection("m-v-500", "validating", "calling_webhook_error", "500"),
            1
        );
    }

    /// mutating/dispatcher.go:190: success observes `"admit"`, 200.
    #[tokio::test]
    async fn mutating_allow_observes_200() {
        let url = serve(200, true, None).await;
        run_mutating("m-m-allow", &url, FailurePolicy::Fail)
            .await
            .unwrap();
        assert_eq!(request_total("m-m-allow", "admit", "200", "false"), 1);
        assert_eq!(latency("m-m-allow", "admit", "false"), 1);
    }

    /// mutating/dispatcher.go:181-184.
    #[tokio::test]
    async fn mutating_denial_observes_rejection_no_error() {
        let url = serve(200, false, Some(422)).await;
        let e = run_mutating("m-m-deny", &url, FailurePolicy::Fail)
            .await
            .unwrap_err();
        // The webhook's own code is preserved (>= 400).
        assert!(
            matches!(&e, kubernetes_rs_common::Error::Status(s) if s.code == Some(422)),
            "{e:?}"
        );
        assert_eq!(rejection("m-m-deny", "admit", "no_error", "422"), 1);
        assert_eq!(request_total("m-m-deny", "admit", "422", "true"), 1);
    }

    /// mutating/dispatcher.go:174-179 and :207-212.
    #[tokio::test]
    async fn mutating_unreachable_observes_rejection_or_fail_open() {
        let r = run_mutating("m-m-down", "http://127.0.0.1:1/admit", FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(
            rejection("m-m-down", "admit", "calling_webhook_error", "503"),
            1
        );
        run_mutating(
            "m-m-open",
            "http://127.0.0.1:1/admit",
            FailurePolicy::Ignore,
        )
        .await
        .unwrap();
        assert_eq!(fail_open("m-m-open", "admit"), 1);
        assert_eq!(request_total("m-m-open", "admit", "503", "false"), 1);
    }

    fn plugin_count(plugin: &str, ty: &str, rejected: &str) -> u64 {
        hist_count_or_zero(
            "apiserver_admission_controller_admission_duration_seconds",
            &[
                ("name", plugin),
                ("type", ty),
                ("operation", "CREATE"),
                ("rejected", rejected),
            ],
        )
    }

    /// `WithControllerMetrics` decorates every plugin
    /// (server/options/admission.go:90, admission/plugins.go:142-144): the
    /// ValidatingAdmissionWebhook plugin's `Validate` is timed under its
    /// `PluginName`, `rejected` being `err != nil`. Other tests share the
    /// series, hence the strict increase rather than an exact count.
    #[tokio::test]
    async fn validating_webhook_plugin_is_observed_as_controller() {
        let (ok0, bad0) = (
            plugin_count("ValidatingAdmissionWebhook", "validate", "false"),
            plugin_count("ValidatingAdmissionWebhook", "validate", "true"),
        );
        let allow = serve(200, true, None).await;
        run_validating("m-c-v-allow", &allow, FailurePolicy::Fail)
            .await
            .unwrap();
        let deny = serve(200, false, Some(403)).await;
        run_validating("m-c-v-deny", &deny, FailurePolicy::Fail)
            .await
            .unwrap_err();
        assert!(plugin_count("ValidatingAdmissionWebhook", "validate", "false") > ok0);
        assert!(plugin_count("ValidatingAdmissionWebhook", "validate", "true") > bad0);
    }

    /// The MutatingAdmissionWebhook plugin's `Admit`, `admit` step.
    #[tokio::test]
    async fn mutating_webhook_plugin_is_observed_as_controller() {
        let (ok0, bad0) = (
            plugin_count("MutatingAdmissionWebhook", "admit", "false"),
            plugin_count("MutatingAdmissionWebhook", "admit", "true"),
        );
        let allow = serve(200, true, None).await;
        run_mutating("m-c-m-allow", &allow, FailurePolicy::Fail)
            .await
            .unwrap();
        let deny = serve(200, false, Some(403)).await;
        run_mutating("m-c-m-deny", &deny, FailurePolicy::Fail)
            .await
            .unwrap_err();
        assert!(plugin_count("MutatingAdmissionWebhook", "admit", "false") > ok0);
        assert!(plugin_count("MutatingAdmissionWebhook", "admit", "true") > bad0);
    }

    /// The ValidatingAdmissionPolicy plugin's `Validate`, even with no policy
    /// to evaluate.
    #[tokio::test]
    async fn validating_admission_policy_plugin_is_observed_as_controller() {
        let before = plugin_count("ValidatingAdmissionPolicy", "validate", "false");
        AdmissionWebhookManager::new(Arc::new(MemoryStorage::new()))
            .run_validating_admission_policies_ext(
                &Operation::Create,
                &gvk(),
                None,
                None,
                Some("configmaps"),
                Some("default"),
            )
            .await
            .unwrap();
        assert!(plugin_count("ValidatingAdmissionPolicy", "validate", "false") > before);
    }
}

/// Webhook-kind `apiserver_admission_match_condition_*` metrics
/// (webhook/generic/webhook.go:236, webhook/matchconditions/matcher.go:84-143).
#[cfg(test)]
mod webhook_match_condition_metrics_tests {
    use super::*;
    use kubernetes_rs_common::resources::admission_webhook::MatchCondition;
    use kubernetes_rs_common::resources::{
        MutatingWebhook, OperationType, Rule, RuleWithOperations, SideEffectClass,
        ValidatingWebhook, WebhookClientConfig,
    };
    use kubernetes_rs_storage::memory::MemoryStorage;
    use serde_json::json;

    /// An address nothing listens on: any call to it fails, so an `Ok` result
    /// proves the webhook was never called.
    const DEAD: &str = "http://127.0.0.1:1/admit";

    fn rule() -> RuleWithOperations {
        RuleWithOperations {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".into()],
                api_versions: vec!["v1".into()],
                resources: vec!["configmaps".into()],
                scope: None,
            },
        }
    }

    fn gvk() -> GroupVersionKind {
        GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "ConfigMap".into(),
        }
    }

    fn gvr() -> GroupVersionResource {
        GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "configmaps".into(),
        }
    }

    fn user() -> UserInfo {
        UserInfo {
            username: "u".into(),
            uid: "1".into(),
            groups: vec![],
        }
    }

    fn conds(exprs: &[&str]) -> Option<Vec<MatchCondition>> {
        Some(
            exprs
                .iter()
                .enumerate()
                .map(|(i, e)| MatchCondition {
                    name: format!("c{i}"),
                    expression: (*e).to_string(),
                })
                .collect(),
        )
    }

    const FALSE: &str = "false";
    const TRUE: &str = "true";
    /// Runtime error: the key does not exist.
    const ERR: &str = "object.metadata.nosuchfield == 'x'";

    async fn run_validating(
        name: &str,
        policy: FailurePolicy,
        exprs: &[&str],
    ) -> Result<AdmissionResponse> {
        let storage = Arc::new(MemoryStorage::new());
        let cfg = ValidatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".into(),
            kind: "ValidatingWebhookConfiguration".into(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(vec![ValidatingWebhook {
                name: name.into(),
                client_config: WebhookClientConfig {
                    url: Some(DEAD.into()),
                    service: None,
                    ca_bundle: None,
                },
                rules: vec![rule()],
                failure_policy: Some(policy),
                match_policy: None,
                namespace_selector: None,
                object_selector: None,
                side_effects: SideEffectClass::None,
                timeout_seconds: Some(2),
                admission_review_versions: vec!["v1".into()],
                match_conditions: conds(exprs),
            }]),
        };
        storage
            .create(
                &format!("/registry/validatingwebhookconfigurations/{name}"),
                &cfg,
            )
            .await
            .unwrap();
        AdmissionWebhookManager::new(storage)
            .run_validating_webhooks(
                &Operation::Create,
                &gvk(),
                &gvr(),
                Some("default"),
                "c",
                Some(json!({"metadata": {"name": "c"}})),
                None,
                &user(),
            )
            .await
    }

    async fn run_mutating(
        name: &str,
        policy: FailurePolicy,
        exprs: &[&str],
    ) -> Result<AdmissionResponse> {
        let storage = Arc::new(MemoryStorage::new());
        let cfg = MutatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".into(),
            kind: "MutatingWebhookConfiguration".into(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(vec![MutatingWebhook {
                name: name.into(),
                client_config: WebhookClientConfig {
                    url: Some(DEAD.into()),
                    service: None,
                    ca_bundle: None,
                },
                rules: vec![rule()],
                failure_policy: Some(policy),
                match_policy: None,
                namespace_selector: None,
                object_selector: None,
                side_effects: SideEffectClass::None,
                timeout_seconds: Some(2),
                admission_review_versions: vec!["v1".into()],
                match_conditions: conds(exprs),
                reinvocation_policy: None,
            }]),
        };
        storage
            .create(
                &format!("/registry/mutatingwebhookconfigurations/{name}"),
                &cfg,
            )
            .await
            .unwrap();
        AdmissionWebhookManager::new(storage)
            .run_mutating_webhooks(
                &Operation::Create,
                &gvk(),
                &gvr(),
                Some("default"),
                "c",
                Some(json!({"metadata": {"name": "c"}})),
                None,
                &user(),
            )
            .await
            .map(|(r, _)| r)
    }

    /// Value of the series of `family` carrying `name`/`webhook`/`ty`/CREATE;
    /// 0 when it was never observed.
    fn count(family: &str, name: &str, ty: &str) -> u64 {
        let l = [
            ("name", name),
            ("kind", "webhook"),
            ("type", ty),
            ("operation", "CREATE"),
        ];
        prometheus::gather()
            .iter()
            .filter(|f| f.name() == family)
            .flat_map(|f| f.get_metric().iter())
            .find(|m| {
                l.iter().all(|(k, v)| {
                    m.get_label()
                        .iter()
                        .any(|p| p.name() == *k && p.value() == *v)
                })
            })
            .map(|m| {
                if family.ends_with("_total") {
                    m.get_counter().value() as u64
                } else {
                    m.get_histogram().get_sample_count()
                }
            })
            .unwrap_or(0)
    }

    fn excl(name: &str, ty: &str) -> u64 {
        count(
            "apiserver_admission_match_condition_exclusions_total",
            name,
            ty,
        )
    }
    fn errs(name: &str, ty: &str) -> u64 {
        count(
            "apiserver_admission_match_condition_evaluation_errors_total",
            name,
            ty,
        )
    }
    fn secs(name: &str, ty: &str) -> u64 {
        count(
            "apiserver_admission_match_condition_evaluation_seconds",
            name,
            ty,
        )
    }

    /// matcher.go:109-116: a `false` condition observes the evaluation time;
    /// webhook.go:236 observes the exclusion; the webhook is never called.
    #[tokio::test]
    async fn validating_false_condition_observes_exclusion_and_time() {
        let r = run_validating("mc-v-false", FailurePolicy::Fail, &[TRUE, FALSE]).await;
        assert!(r.is_ok(), "excluded webhook must not be called: {r:?}");
        assert_eq!(excl("mc-v-false", "validate"), 1);
        assert_eq!(secs("mc-v-false", "validate"), 1);
        assert_eq!(errs("mc-v-false", "validate"), 0);
    }

    /// Mutating webhooks are labelled `admit` (accessors.go:129, :148).
    #[tokio::test]
    async fn mutating_false_condition_observes_exclusion_and_time() {
        let r = run_mutating("mc-m-false", FailurePolicy::Fail, &[FALSE]).await;
        assert!(r.is_ok(), "excluded webhook must not be called: {r:?}");
        assert_eq!(excl("mc-m-false", "admit"), 1);
        assert_eq!(secs("mc-m-false", "admit"), 1);
    }

    /// matcher.go:105-107, :118-120: every erroring condition counts, then
    /// failurePolicy Ignore skips the webhook (`Matches: false`), which is an
    /// exclusion (webhook.go:235-238).
    #[tokio::test]
    async fn validating_eval_error_ignore_counts_each_error_and_excludes() {
        let r = run_validating("mc-v-ign", FailurePolicy::Ignore, &[ERR, TRUE, ERR]).await;
        assert!(r.is_ok());
        assert_eq!(errs("mc-v-ign", "validate"), 2);
        assert_eq!(secs("mc-v-ign", "validate"), 1);
        assert_eq!(excl("mc-v-ign", "validate"), 1);
    }

    /// matcher.go:123-131 + webhook.go:231-234: failurePolicy Fail turns the
    /// errors into a Forbidden for the request (no exclusion, no call).
    #[tokio::test]
    async fn validating_eval_error_fail_is_forbidden_not_excluded() {
        let r = run_validating("mc-v-fail", FailurePolicy::Fail, &[ERR]).await;
        let e = r.expect_err("fail policy must reject on match-condition error");
        assert!(
            e.to_string().to_lowercase().contains("forbidden"),
            "got {e}"
        );
        assert_eq!(errs("mc-v-fail", "validate"), 1);
        assert_eq!(secs("mc-v-fail", "validate"), 1);
        assert_eq!(excl("mc-v-fail", "validate"), 0);
    }

    #[tokio::test]
    async fn mutating_eval_error_fail_is_forbidden_ignore_excludes() {
        let r = run_mutating("mc-m-fail", FailurePolicy::Fail, &[ERR]).await;
        assert!(r.is_err());
        assert_eq!(errs("mc-m-fail", "admit"), 1);
        assert_eq!(excl("mc-m-fail", "admit"), 0);
        let r = run_mutating("mc-m-ign", FailurePolicy::Ignore, &[ERR]).await;
        assert!(r.is_ok());
        assert_eq!(errs("mc-m-ign", "admit"), 1);
        assert_eq!(excl("mc-m-ign", "admit"), 1);
    }

    /// A `false` after an error: the false short-circuits and the webhook is
    /// skipped even under Fail (matcher.go:111-121 "skip calling webhook
    /// always"); the earlier error was still counted.
    #[tokio::test]
    async fn false_after_error_excludes_even_under_fail() {
        let r = run_validating("mc-v-mix", FailurePolicy::Fail, &[ERR, FALSE]).await;
        assert!(r.is_ok());
        assert_eq!(errs("mc-v-mix", "validate"), 1);
        assert_eq!(excl("mc-v-mix", "validate"), 1);
    }

    /// All conditions true: no exclusion, no evaluation-time observation
    /// (matcher.go:140-143 returns without observing); the webhook IS called.
    #[tokio::test]
    async fn all_true_conditions_observe_nothing() {
        let r = run_validating("mc-v-true", FailurePolicy::Fail, &[TRUE]).await;
        assert!(r.is_err(), "matching webhook is called (dead url)");
        assert_eq!(excl("mc-v-true", "validate"), 0);
        assert_eq!(secs("mc-v-true", "validate"), 0);
        assert_eq!(errs("mc-v-true", "validate"), 0);
    }
}

/// failurePolicy handling gaps found while wiring the webhook metrics (#3522):
/// mutating/dispatcher.go:262-265 and :336-339, validating/dispatcher.go:142-152
/// and :263-266.
#[cfg(test)]
mod dispatcher_failure_policy_tests {
    use super::*;
    use crate::admission_metrics::tests::counter;
    use kubernetes_rs_common::admission::AdmissionStatus;
    use kubernetes_rs_common::resources::{
        MutatingWebhook, OperationType, Rule, RuleWithOperations, SideEffectClass,
        ValidatingWebhook, WebhookClientConfig,
    };
    use kubernetes_rs_storage::memory::MemoryStorage;
    use serde_json::json;

    fn rule() -> RuleWithOperations {
        RuleWithOperations {
            operations: vec![OperationType::Create],
            rule: Rule {
                api_groups: vec!["".into()],
                api_versions: vec!["v1".into()],
                resources: vec!["configmaps".into()],
                scope: None,
            },
        }
    }

    fn gvk() -> GroupVersionKind {
        GroupVersionKind {
            group: "".into(),
            version: "v1".into(),
            kind: "ConfigMap".into(),
        }
    }

    fn gvr() -> GroupVersionResource {
        GroupVersionResource {
            group: "".into(),
            version: "v1".into(),
            resource: "configmaps".into(),
        }
    }

    fn user() -> UserInfo {
        UserInfo {
            username: "u".into(),
            uid: "1".into(),
            groups: vec![],
        }
    }

    /// A webhook server that allows and answers with `patch` (as sent).
    async fn serve_patch(patch: &'static str) -> String {
        serve_patch_with(patch, "JSONPatch", None).await
    }

    async fn serve_patch_with(
        patch: &'static str,
        patch_type: &'static str,
        code: Option<i32>,
    ) -> String {
        use axum::{routing::post, Json, Router};
        let app = Router::new().route(
            "/admit",
            post(move |Json(review): Json<AdmissionReview>| async move {
                let uid = review.request.map(|r| r.uid).unwrap_or_default();
                let status = code.map(|c| AdmissionStatus {
                    code: Some(c),
                    ..Default::default()
                });
                Json(AdmissionReview::new_response(AdmissionReviewResponse {
                    uid,
                    allowed: true,
                    status,
                    patch: Some(patch.to_string()),
                    patch_type: Some(patch_type.into()),
                    audit_annotations: None,
                    warnings: None,
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        format!("http://{addr}/admit")
    }

    /// Serve `body` with `UID` replaced by the request's uid, so only the
    /// envelope under test is wrong.
    async fn serve_raw(body: &'static str) -> String {
        use axum::{routing::post, Json, Router};
        let app = Router::new().route(
            "/admit",
            post(move |Json(review): Json<AdmissionReview>| async move {
                let uid = review.request.map(|r| r.uid).unwrap_or_default();
                (
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body.replace("UID", &uid),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        format!("http://{addr}/admit")
    }

    fn cfg(url: Option<&str>) -> WebhookClientConfig {
        WebhookClientConfig {
            url: url.map(String::from),
            service: None,
            ca_bundle: None,
        }
    }

    async fn run_validating(
        name: &str,
        url: Option<&str>,
        policy: FailurePolicy,
    ) -> Result<AdmissionResponse> {
        let storage = Arc::new(MemoryStorage::new());
        let c = ValidatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".into(),
            kind: "ValidatingWebhookConfiguration".into(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(vec![ValidatingWebhook {
                name: name.into(),
                client_config: cfg(url),
                rules: vec![rule()],
                failure_policy: Some(policy),
                match_policy: None,
                namespace_selector: None,
                object_selector: None,
                side_effects: SideEffectClass::None,
                timeout_seconds: Some(2),
                admission_review_versions: vec!["v1".into()],
                match_conditions: None,
            }]),
        };
        storage
            .create(
                &format!("/registry/validatingwebhookconfigurations/{name}"),
                &c,
            )
            .await
            .unwrap();
        AdmissionWebhookManager::new(storage)
            .run_validating_webhooks(
                &Operation::Create,
                &gvk(),
                &gvr(),
                Some("default"),
                "c",
                Some(json!({"metadata": {"name": "c"}})),
                None,
                &user(),
            )
            .await
    }

    async fn run_mutating(
        name: &str,
        url: Option<&str>,
        policy: FailurePolicy,
    ) -> Result<AdmissionResponse> {
        let storage = Arc::new(MemoryStorage::new());
        let c = MutatingWebhookConfiguration {
            api_version: "admissionregistration.k8s.io/v1".into(),
            kind: "MutatingWebhookConfiguration".into(),
            metadata: kubernetes_rs_common::types::ObjectMeta::new(name),
            webhooks: Some(vec![MutatingWebhook {
                name: name.into(),
                client_config: cfg(url),
                rules: vec![rule()],
                failure_policy: Some(policy),
                match_policy: None,
                namespace_selector: None,
                object_selector: None,
                side_effects: SideEffectClass::None,
                timeout_seconds: Some(2),
                admission_review_versions: vec!["v1".into()],
                match_conditions: None,
                reinvocation_policy: None,
            }]),
        };
        storage
            .create(
                &format!("/registry/mutatingwebhookconfigurations/{name}"),
                &c,
            )
            .await
            .unwrap();
        AdmissionWebhookManager::new(storage)
            .run_mutating_webhooks(
                &Operation::Create,
                &gvk(),
                &gvr(),
                Some("default"),
                "c",
                Some(json!({"metadata": {"name": "c"}})),
                None,
                &user(),
            )
            .await
            .map(|(r, _)| r)
    }

    fn fail_open(name: &str, ty: &str) -> u64 {
        prometheus::gather()
            .iter()
            .filter(|f| f.name() == "apiserver_admission_webhook_fail_open_count")
            .flat_map(|f| f.get_metric().iter())
            .find(|m| {
                [("name", name), ("type", ty)].iter().all(|(k, v)| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == *k && l.value() == *v)
                })
            })
            .map(|m| m.get_counter().value() as u64)
            .unwrap_or(0)
    }

    fn rejection(name: &str, ty: &str, error_type: &str, code: &str) -> u64 {
        counter(
            "apiserver_admission_webhook_rejection_count",
            &[
                ("name", name),
                ("type", ty),
                ("operation", "CREATE"),
                ("error_type", error_type),
                ("rejection_code", code),
            ],
        )
    }

    /// mutating/dispatcher.go:336-339: an undecodable patch is an
    /// `ErrCallingWebhook`, so Ignore fails open.
    #[tokio::test]
    async fn mutating_undecodable_patch_fails_open_under_ignore() {
        let url = serve_patch("%%%not-base64%%%").await;
        let r = run_mutating("fp-m-patch-ign", Some(&url), FailurePolicy::Ignore).await;
        assert!(
            r.is_ok(),
            "Ignore must fail open on an undecodable patch: {r:?}"
        );
        assert_eq!(fail_open("fp-m-patch-ign", "admit"), 1);
    }

    #[tokio::test]
    async fn mutating_undecodable_patch_fails_closed_under_fail() {
        let url = serve_patch("%%%not-base64%%%").await;
        let r = run_mutating("fp-m-patch-fail", Some(&url), FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(fail_open("fp-m-patch-fail", "admit"), 0);
        assert_eq!(
            rejection("fp-m-patch-fail", "admit", "calling_webhook_error", "503"),
            1
        );
    }

    /// mutating/dispatcher.go:364: an unsupported patch type is an
    /// `ErrCallingWebhook` whose status is `ToStatusErr(h.Name, result.Result)`:
    /// the webhook's own code, at least 400 and 400 when none (not the 503 of an
    /// undecodable patch). Fail closes the request; Ignore fails open.
    #[tokio::test]
    async fn mutating_unsupported_patch_type_reports_to_status_err_code() {
        let url = serve_patch_with(
            "W3sib3AiOiJhZGQiLCJwYXRoIjoiL21ldGFkYXRhL2xhYmVscyIsInZhbHVlIjp7fX1d",
            "MergePatch",
            None,
        )
        .await;
        let r = run_mutating("fp-m-pt-fail", Some(&url), FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(
            rejection("fp-m-pt-fail", "admit", "calling_webhook_error", "400"),
            1
        );
        let url = serve_patch_with(
            "W3sib3AiOiJhZGQiLCJwYXRoIjoiL21ldGFkYXRhL2xhYmVscyIsInZhbHVlIjp7fX1d",
            "MergePatch",
            Some(422),
        )
        .await;
        let r = run_mutating("fp-m-pt-422", Some(&url), FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(
            rejection("fp-m-pt-422", "admit", "calling_webhook_error", "422"),
            1
        );
        let url = serve_patch_with(
            "W3sib3AiOiJhZGQiLCJwYXRoIjoiL21ldGFkYXRhL2xhYmVscyIsInZhbHVlIjp7fX1d",
            "MergePatch",
            None,
        )
        .await;
        let r = run_mutating("fp-m-pt-ign", Some(&url), FailurePolicy::Ignore).await;
        assert!(r.is_ok(), "Ignore must fail open: {r:?}");
        assert_eq!(fail_open("fp-m-pt-ign", "admit"), 1);
    }

    /// admissionreview.go:58-62: a response that is not an
    /// admission.k8s.io/v1 AdmissionReview (wrong or MISSING apiVersion/kind)
    /// is an invalid response, so failurePolicy applies; nothing is defaulted.
    #[tokio::test]
    async fn response_gvk_is_verified_under_failure_policy() {
        let bodies: [&'static str; 4] = [
            r#"{"apiVersion":"admission.k8s.io/v1beta1","kind":"AdmissionReview","response":{"uid":"UID","allowed":true}}"#,
            r#"{"apiVersion":"admission.k8s.io/v1","kind":"Other","response":{"uid":"UID","allowed":true}}"#,
            r#"{"kind":"AdmissionReview","response":{"uid":"UID","allowed":true}}"#,
            r#"{"apiVersion":"admission.k8s.io/v1","response":{"uid":"UID","allowed":true}}"#,
        ];
        let ok = serve_raw(
            r#"{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","response":{"uid":"UID","allowed":true}}"#,
        )
        .await;
        let r = run_mutating("fp-gvk-ok", Some(&ok), FailurePolicy::Fail).await;
        assert!(r.is_ok(), "a correct envelope must be accepted: {r:?}");
        for (i, body) in bodies.into_iter().enumerate() {
            let url = serve_raw(body).await;
            let name = format!("fp-gvk-{i}");
            let r = run_mutating(&name, Some(&url), FailurePolicy::Fail).await;
            assert!(r.is_err(), "case {i} must fail closed: {r:?}");
            let ign = format!("fp-gvk-ign-{i}");
            let r = run_mutating(&ign, Some(&url), FailurePolicy::Ignore).await;
            assert!(r.is_ok(), "case {i} must fail open: {r:?}");
            assert_eq!(fail_open(&ign, "admit"), 1);
        }
    }

    /// validating/dispatcher.go:263-266, mutating/dispatcher.go:262-265: an
    /// unbuildable client is an `ErrCallingWebhook` with
    /// `NewInternalError` (500), so it honours failurePolicy.
    #[tokio::test]
    async fn validating_unbuildable_client_honours_failure_policy() {
        let r = run_validating("fp-v-url-ign", None, FailurePolicy::Ignore).await;
        assert!(r.is_ok(), "Ignore must fail open: {r:?}");
        assert_eq!(fail_open("fp-v-url-ign", "validating"), 1);
        let r = run_validating("fp-v-url-fail", None, FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(
            rejection(
                "fp-v-url-fail",
                "validating",
                "calling_webhook_error",
                "500"
            ),
            1
        );
    }

    /// mutating/dispatcher.go:216-223 applies to the REST-client failure
    /// (:264) too: once the parent context is done, a fail-open webhook stops
    /// the dispatcher with a 504 Timeout instead of continuing.
    #[tokio::test]
    async fn mutating_unbuildable_client_ignore_stops_when_cancelled() {
        let (canceller, ctx) = cancellation::request_cancellation();
        canceller.cancel();
        let r = cancellation::with_request_cancellation(
            ctx,
            run_mutating("fp-m-url-cancel", None, FailurePolicy::Ignore),
        )
        .await;
        match r {
            Err(kubernetes_rs_common::Error::Status(s)) => assert_eq!(s.code, Some(504)),
            other => panic!("expected a 504 Timeout status, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn mutating_unbuildable_client_honours_failure_policy() {
        let r = run_mutating("fp-m-url-ign", None, FailurePolicy::Ignore).await;
        assert!(r.is_ok(), "Ignore must fail open: {r:?}");
        assert_eq!(fail_open("fp-m-url-ign", "admit"), 1);
        let r = run_mutating("fp-m-url-fail", None, FailurePolicy::Fail).await;
        assert!(r.is_err());
        assert_eq!(
            rejection("fp-m-url-fail", "admit", "calling_webhook_error", "500"),
            1
        );
    }

    /// validating/dispatcher.go:152,207 and mutating/dispatcher.go:396: a
    /// failed-open webhook leaves a `failed-open.*` audit annotation naming it.
    #[tokio::test]
    async fn failed_open_webhooks_leave_audit_annotations() {
        let (r, fx) =
            side_effects::collect(run_validating("fo-v-ann", None, FailurePolicy::Ignore)).await;
        assert!(r.is_ok());
        assert!(
            fx.audit_annotations.iter().any(|(k, _)| {
                k == "failed-open.validating.webhook.admission.k8s.io/round_0_index_0"
            }),
            "{:?}",
            fx.audit_annotations
        );
        let (r, fx) =
            side_effects::collect(run_mutating("fo-m-ann", None, FailurePolicy::Ignore)).await;
        assert!(r.is_ok());
        assert!(
            fx.audit_annotations.iter().any(|(k, _)| {
                k == "failed-open.mutating.webhook.admission.k8s.io/round_0_index_0"
            }),
            "{:?}",
            fx.audit_annotations
        );
    }

    /// validating/dispatcher.go:142-152: a panic in the call fails open under
    /// Ignore (`ObserveWebhookFailOpen`), otherwise the request fails with
    /// `ValidatingAdmissionWebhook/<name> has panicked: <r>`.
    #[test]
    fn validating_task_panic_follows_failure_policy() {
        assert!(validating_task_panic("fp-panic-ign", &FailurePolicy::Ignore, 0, "boom").is_ok());
        assert_eq!(fail_open("fp-panic-ign", "validating"), 1);
        let e = validating_task_panic("fp-panic-fail", &FailurePolicy::Fail, 0, "boom")
            .expect_err("Fail policy must reject");
        assert!(
            e.to_string()
                .contains("ValidatingAdmissionWebhook/fp-panic-fail has panicked: boom"),
            "got {e}"
        );
        assert_eq!(fail_open("fp-panic-fail", "validating"), 0);
    }
}

/// The namespace a webhook's `namespaceSelector` is evaluated against, or
/// None when the selector does not apply (matcher.go:100-115): an empty
/// selector matches everything without a lookup, and a cluster-scoped
/// request other than a Namespace is never exempted.
fn namespace_selector_target<'a>(
    selector: &kubernetes_rs_common::resources::admission_webhook::LabelSelector,
    namespace: Option<&'a str>,
    name: &'a str,
    gvr: &GroupVersionResource,
) -> Option<&'a str> {
    let empty = selector.match_labels.as_ref().is_none_or(|m| m.is_empty())
        && selector
            .match_expressions
            .as_ref()
            .is_none_or(|e| e.is_empty());
    if empty {
        return None;
    }
    match namespace.filter(|n| !n.is_empty()) {
        Some(n) => Some(n),
        None if gvr.resource == "namespaces" => Some(name),
        None => None,
    }
}

#[cfg(test)]
mod verify_response_tests {
    use super::*;

    fn resp(uid: &str, patch: Option<&str>, pt: Option<&str>) -> AdmissionReviewResponse {
        AdmissionReviewResponse {
            uid: uid.into(),
            allowed: true,
            status: None,
            patch: patch.map(Into::into),
            patch_type: pt.map(Into::into),
            audit_annotations: None,
            warnings: None,
        }
    }

    // request/admissionreview.go:99-125 (the v1beta1 case of
    // VerifyAdmissionResponse): uid, GVK and patch/patchType pairing are not
    // verified; a mutating patch is pinned to JSONPatch; a validating
    // webhook's patch is dropped.
    #[test]
    fn v1beta1_response_is_not_verified_like_v1() {
        let ok = |m, r| verify_call_result("w", "u1", m, true, Ok(r)).unwrap();
        // A different uid is accepted.
        assert_eq!(ok(true, resp("other", None, None)).uid, "other");
        // A patch without a patchType is accepted and typed JSONPatch.
        let r = ok(true, resp("u1", Some("e30="), None));
        assert_eq!(r.patch_type.as_deref(), Some("JSONPatch"));
        // Whatever patchType the webhook sent, a patch is pinned to JSONPatch.
        let r = ok(true, resp("u1", Some("e30="), Some("MergePatch")));
        assert_eq!(r.patch_type.as_deref(), Some("JSONPatch"));
        // No patch: no patchType (even a lone patchType is not an error).
        assert_eq!(
            ok(true, resp("u1", None, Some("JSONPatch"))).patch_type,
            None
        );
        // A validating webhook's patch is ignored.
        let r = ok(false, resp("u1", Some("e30="), Some("JSONPatch")));
        assert_eq!((r.patch, r.patch_type), (None, None));
        // The v1 case still verifies.
        assert!(verify_call_result("w", "u1", true, false, Ok(resp("other", None, None))).is_err());
    }

    // request/admissionreview_test.go TestVerifyAdmissionResponse (v1 cases).
    #[test]
    fn verifies_uid_and_patch_fields() {
        let v = |m, r: AdmissionReviewResponse| verify_admission_response("w", "u1", m, &r);
        assert_eq!(
            response_gvk_mismatch("admission.k8s.io/v1", "AdmissionReview"),
            None
        );
        assert_eq!(
            response_gvk_mismatch("admission.k8s.io/v1beta1", "AdmissionReview").as_deref(),
            Some("expected webhook response of admission.k8s.io/v1, Kind=AdmissionReview, got admission.k8s.io/v1beta1, Kind=AdmissionReview")
        );
        assert_eq!(
            response_gvk_mismatch("admission.k8s.io/v1/extra", "AdmissionReview").as_deref(),
            Some("expected webhook response of admission.k8s.io/v1, Kind=AdmissionReview, got /, Kind=AdmissionReview")
        );
        assert_eq!(
            response_gvk_mismatch("", "").as_deref(),
            Some("expected webhook response of admission.k8s.io/v1, Kind=AdmissionReview, got /, Kind=")
        );
        // CreateAdmissionObjects (admissionreview.go:134-152).
        assert_eq!(
            select_review_version(&["v2".into(), "v1beta1".into(), "v1".into()]),
            Ok("v1beta1")
        );
        assert!(select_review_version(&["v2".into()])
            .unwrap_err()
            .contains("does not accept known AdmissionReview versions (v1, v1beta1)"));
        assert!(v(true, resp("u1", None, None)).is_ok());
        assert!(v(true, resp("u1", Some("e30="), Some("JSONPatch"))).is_ok());
        assert!(v(false, resp("u1", None, None)).is_ok());
        let e = v(true, resp("u2", None, None)).unwrap_err();
        assert!(
            e.contains("expected response.uid=\"u1\", got \"u2\""),
            "{e}"
        );
        assert!(v(true, resp("u1", Some("e30="), None))
            .unwrap_err()
            .contains("response.patch but not response.patchType"));
        assert!(v(true, resp("u1", None, Some("JSONPatch")))
            .unwrap_err()
            .contains("response.patchType but not response.patch"));
        assert!(v(true, resp("u1", Some("e30="), Some("")))
            .unwrap_err()
            .contains("invalid response.patchType"));
        // The patch type itself is only judged by the dispatcher, after the
        // patch decoded to a non-empty operation list.
        assert!(v(true, resp("u1", Some("e30="), Some("MergePatch"))).is_ok());
        assert!(check_patch_type("w", Some("JSONPatch")).is_ok());
        assert!(check_patch_type("w", Some("MergePatch"))
            .unwrap_err()
            .contains("unsupported patch type \"MergePatch\""));
        assert!(v(false, resp("u1", Some("e30="), None))
            .unwrap_err()
            .contains("validating webhook may not return response.patch"));
        assert!(v(false, resp("u1", None, Some("JSONPatch")))
            .unwrap_err()
            .contains("validating webhook may not return response.patchType"));
    }
}
