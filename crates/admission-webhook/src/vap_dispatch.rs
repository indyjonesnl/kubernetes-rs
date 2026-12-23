//! What `validating/dispatcher.go:Dispatch` does with the policy decisions:
//! the binding's `validationActions`, the `validation_failure` and
//! `<policy>/<key>` audit annotations, and the denial `Status`.
//! Source: staging/src/k8s.io/apiserver/pkg/admission/plugin/policy/validating/.

use std::collections::BTreeMap;
use std::time::Duration;

use kubernetes_rs_common::types::{Status, StatusCause, StatusDetails};
use serde::Serialize;
use serde_json::Value;

use crate::side_effects;
use crate::vap_metrics::{observe, Enforcement};

/// `publishValidationFailureAnnotation` (dispatcher.go:311-330).
const VALIDATION_FAILURE_KEY: &str = "validation.policy.admission.k8s.io/validation_failure";

/// `maxAuditAnnotationValueLength` (dispatcher.go:333).
const MAX_AUDIT_ANNOTATION_VALUE_LENGTH: usize = 10 * 1024;

/// `ValidationFailureValue` (dispatcher.go:337-343), in upstream field order.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ValidationFailureValue<'a> {
    message: &'a str,
    policy: &'a str,
    binding: &'a str,
    expression_index: usize,
    validation_actions: &'a [&'a str],
}

struct Denied {
    message: String,
    reason: Option<String>,
}

/// The state `Dispatch` carries across policies and bindings. Every binding is
/// evaluated before the first denial is returned, so later warnings and audit
/// annotations are still published.
#[derive(Default)]
pub(crate) struct Dispatch {
    denied: Vec<Denied>,
    /// `auditAnnotationCollector`, keyed `<policy>/<key>`.
    annotations: BTreeMap<String, Vec<String>>,
}

fn denied_message(policy: &str, binding: Option<&str>, message: &str) -> String {
    match binding {
        Some(b) => format!(
            "ValidatingAdmissionPolicy '{policy}' with binding '{b}' denied request: {message}"
        ),
        None => format!("ValidatingAdmissionPolicy '{policy}' denied request: {message}"),
    }
}

impl Dispatch {
    fn deny(&mut self, policy: &str, binding: Option<&str>, message: &str, reason: Option<&str>) {
        self.denied.push(Denied {
            message: denied_message(policy, binding, message),
            reason: reason.filter(|r| !r.is_empty()).map(str::to_string),
        });
    }

    /// `addConfigError` (dispatcher.go:81-121). `failurePolicy` decides;
    /// `validationActions` do not apply.
    pub(crate) fn config_error(
        &mut self,
        policy: &Value,
        policy_name: &str,
        binding: Option<&str>,
        error: &str,
    ) {
        if policy
            .pointer("/spec/failurePolicy")
            .and_then(Value::as_str)
            == Some("Ignore")
        {
            return;
        }
        let what = if binding.is_none() {
            "policy"
        } else {
            "binding"
        };
        self.deny(
            policy_name,
            binding,
            &format!("failed to configure {what}: {error}"),
            None,
        );
    }

    /// An `ActionDeny` decision: what happens is up to the binding's
    /// `validationActions` (dispatcher.go:228-247). The API requires the list;
    /// a binding stored without it denies.
    pub(crate) fn decision(
        &mut self,
        policy_name: &str,
        binding: &Value,
        expression_index: usize,
        message: &str,
        reason: Option<&str>,
        elapsed: Duration,
    ) {
        let binding_name = binding
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or("");
        let actions: Vec<&str> = binding
            .pointer("/spec/validationActions")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_else(|| vec!["Deny"]);
        for action in &actions {
            let enforcement = match *action {
                "Deny" => Enforcement::Deny,
                "Audit" => Enforcement::Audit,
                "Warn" => Enforcement::Warn,
                _ => continue,
            };
            observe(enforcement, elapsed, policy_name, binding_name, message);
            match *action {
                "Deny" => self.deny(policy_name, Some(binding_name), message, reason),
                "Audit" => {
                    let value = [ValidationFailureValue {
                        message,
                        policy: policy_name,
                        binding: binding_name,
                        expression_index,
                        validation_actions: &actions,
                    }];
                    if let Ok(json) = serde_json::to_string(&value) {
                        // Go's `json.Marshal` escapes these; they only occur
                        // inside strings here.
                        let json = json
                            .replace('<', "\\u003c")
                            .replace('>', "\\u003e")
                            .replace('&', "\\u0026");
                        side_effects::add_raw_audit_annotation(
                            VALIDATION_FAILURE_KEY.to_string(),
                            json,
                        );
                    }
                }
                "Warn" => side_effects::add_warning(&format!(
                    "Validation failed for ValidatingAdmissionPolicy '{policy_name}' with binding '{binding_name}': {message}"
                )),
                _ => {}
            }
        }
    }

    /// An `ActionAdmit` decision is only observed when its evaluation errored,
    /// which `failurePolicy: Ignore` admits (dispatcher.go:229-232).
    pub(crate) fn ignored_error(
        &mut self,
        policy_name: &str,
        binding: &str,
        message: &str,
        elapsed: Duration,
    ) {
        observe(Enforcement::Allow, elapsed, policy_name, binding, message);
    }

    /// `AuditAnnotationActionError` (dispatcher.go:265-279): a denial whatever
    /// the binding's `validationActions` say.
    pub(crate) fn audit_annotation_error(
        &mut self,
        policy_name: &str,
        binding: &str,
        error: &str,
        elapsed: Duration,
    ) {
        observe(Enforcement::Deny, elapsed, policy_name, binding, error);
        self.deny(policy_name, Some(binding), error, None);
    }

    /// `AuditAnnotationActionPublish` and `auditAnnotationCollector.add`
    /// (dispatcher.go:258-264, 354-363).
    pub(crate) fn audit_annotation(&mut self, policy_name: &str, key: &str, value: &str) {
        let mut end = value.len().min(MAX_AUDIT_ANNOTATION_VALUE_LENGTH);
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        let value = &value[..end];
        let values = self
            .annotations
            .entry(format!("{policy_name}/{key}"))
            .or_default();
        if !values.iter().any(|v| v == value) {
            values.push(value.to_string());
        }
    }

    /// Publishes the collected annotations and returns the first denial as
    /// `admission.NewForbidden` with the decision's reason and code
    /// (dispatcher.go:291-308, `reasonToCode` policy_decision.go).
    pub(crate) fn finish(
        self,
        group: &str,
        resource: &str,
        name: &str,
    ) -> kubernetes_rs_common::Result<()> {
        for (key, values) in self.annotations {
            side_effects::add_raw_audit_annotation(key, values.join(", "));
        }
        let Some(denied) = self.denied.into_iter().next() else {
            return Ok(());
        };
        let reason = denied.reason.as_deref().unwrap_or("Invalid");
        let code = match reason {
            "Forbidden" => 403,
            "Unauthorized" => 401,
            "RequestEntityTooLarge" => 413,
            _ => 422,
        };
        let qualified = if group.is_empty() {
            resource.to_string()
        } else {
            format!("{resource}.{group}")
        };
        let details = StatusDetails {
            name: Some(name.to_string()),
            group: Some(group.to_string()).filter(|g| !g.is_empty()),
            kind: Some(resource.to_string()),
            uid: None,
            causes: Some(vec![StatusCause {
                reason: None,
                message: Some(denied.message.clone()),
                field: None,
            }]),
            retry_after_seconds: None,
        };
        Err(kubernetes_rs_common::Error::Status(Box::new(
            Status::failure_with_details(
                format!("{qualified} \"{name}\" is forbidden: {}", denied.message),
                reason,
                code,
                details,
            ),
        )))
    }
}
