//! What a webhook dispatch reports to the request besides allow/deny:
//! `Warnings` and `AuditAnnotations` of an `AdmissionReview` response.
//!
//! Upstream's dispatchers write them straight onto the request context:
//! `warning.AddWarning(ctx, "", w)` for every `response.Warnings` entry and
//! `attr.AddAnnotation("<webhook>/<key>", v)` for every
//! `response.AuditAnnotations` entry
//! (staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go:233-244,
//! mutating/dispatcher.go:333-345). This crate has no request context, so the
//! caller (api-server) scopes a collector around the dispatch with
//! [`collect`] and forwards what was recorded. Outside a scope the recorders
//! are no-ops.

use std::cell::RefCell;
use std::future::Future;

/// What one dispatch recorded.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SideEffects {
    /// `response.Warnings`, in call order.
    pub warnings: Vec<String>,
    /// `(<webhook name>/<key>, value)` from `response.AuditAnnotations`.
    pub audit_annotations: Vec<(String, String)>,
    /// Annotations that are only kept at audit level Request or above
    /// (`AddAnnotationWithLevel(key, value, auditinternal.LevelRequest)`, the
    /// mutating `patch.webhook.admission.k8s.io/...` annotation).
    pub request_level_annotations: Vec<(String, String)>,
}

tokio::task_local! {
    static COLLECTOR: RefCell<SideEffects>;
}

/// Runs `fut` with a collector attached and returns its output together with
/// everything the dispatchers recorded.
pub async fn collect<F: Future>(fut: F) -> (F::Output, SideEffects) {
    COLLECTOR
        .scope(RefCell::new(SideEffects::default()), async {
            let out = fut.await;
            let recorded = COLLECTOR.with(|c| c.take());
            (out, recorded)
        })
        .await
}

/// `warning.AddWarning(ctx, "", w)`.
pub(crate) fn add_warning(warning: &str) {
    let _ = COLLECTOR.try_with(|c| c.borrow_mut().warnings.push(warning.to_string()));
}

/// `attr.AddAnnotationWithLevel(key, value, LevelRequest)`.
pub(crate) fn add_request_level_annotation(key: String, value: String) {
    let _ = COLLECTOR.try_with(|c| c.borrow_mut().request_level_annotations.push((key, value)));
}

/// `attr.AddAnnotation(key, value)` with a key built by the dispatcher
/// (the `failed-open.*` annotations).
pub(crate) fn add_raw_audit_annotation(key: String, value: String) {
    let _ = COLLECTOR.try_with(|c| c.borrow_mut().audit_annotations.push((key, value)));
}

/// `attr.AddAnnotation(webhookName + "/" + key, value)`.
pub(crate) fn add_audit_annotations(
    webhook_name: &str,
    annotations: &std::collections::HashMap<String, String>,
) {
    let _ = COLLECTOR.try_with(|c| {
        let mut c = c.borrow_mut();
        // Deterministic order for audit events.
        let mut keys: Vec<&String> = annotations.keys().collect();
        keys.sort();
        for k in keys {
            c.audit_annotations
                .push((format!("{webhook_name}/{k}"), annotations[k].clone()));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn collects_inside_scope_and_ignores_outside() {
        add_warning("dropped");
        let (out, fx) = collect(async {
            add_warning("w1");
            add_warning("w2");
            let mut a = std::collections::HashMap::new();
            a.insert("b".to_string(), "2".to_string());
            a.insert("a".to_string(), "1".to_string());
            add_audit_annotations("hook.example.com", &a);
            7
        })
        .await;
        assert_eq!(out, 7);
        assert_eq!(fx.warnings, ["w1", "w2"]);
        assert_eq!(
            fx.audit_annotations,
            [
                ("hook.example.com/a".into(), "1".into()),
                ("hook.example.com/b".into(), "2".into())
            ]
        );
    }
}
