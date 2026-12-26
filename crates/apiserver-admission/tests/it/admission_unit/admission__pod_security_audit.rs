//! The audit annotations of a denied pod: the PodSecurity plugin adds the
//! response's `AuditAnnotations` before it looks at `Allowed`
//! (plugin/pkg/admission/security/podsecurity/admission.go:203-211), and
//! `EvaluatePod` sets them on a denial too
//! (pod-security-admission/admission/admission.go:527).

use chrono::Utc;
use kubernetes_rs_apiserver_admission::PodSecurityAdmission;
use kubernetes_rs_apiserver_core::audit::{
    AuditContext, AuditInner, RequestAuditConfig, AUDIT_CONTEXT,
};
use kubernetes_rs_common::audit::{AuditBackend, AuditEvent, AuditLevel, AuditStage, UserInfo};
use kubernetes_rs_common::resources::{Namespace, Pod};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::json;
use std::sync::{Arc, Mutex};

struct Discard;

#[async_trait::async_trait]
impl AuditBackend for Discard {
    async fn log(&self, _: AuditEvent) -> Result<(), String> {
        Ok(())
    }
    async fn flush(&self) -> Result<(), String> {
        Ok(())
    }
}

/// The context of a request audited at Metadata level.
fn audit_context() -> Arc<AuditContext> {
    Arc::new(AuditContext {
        inner: Mutex::new(AuditInner {
            event: AuditEvent {
                api_version: "audit.k8s.io/v1".into(),
                kind: "Event".into(),
                level: AuditLevel::Metadata,
                audit_id: "id".into(),
                stage: AuditStage::RequestReceived,
                request_uri: "/api/v1/namespaces/ns/pods".into(),
                verb: "create".into(),
                user: UserInfo {
                    username: "u".into(),
                    uid: String::new(),
                    groups: vec![],
                    extra: None,
                },
                user_agent: None,
                source_ips: vec![],
                object_ref: None,
                response_status: None,
                response_object: None,
                request_object: None,
                impersonated_user: None,
                authentication_metadata: None,
                request_received_timestamp: Utc::now(),
                stage_timestamp: Utc::now(),
                annotations: None,
            },
            config: RequestAuditConfig {
                level: AuditLevel::Metadata,
                omit_stages: vec![],
                omit_managed_fields: false,
            },
        }),
        sink: Arc::new(Discard),
    })
}

#[tokio::test]
async fn a_denied_pod_carries_the_pod_security_audit_annotations() {
    let storage = Arc::new(MemoryStorage::new());
    let ns: Namespace = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Namespace",
        "metadata": {"name": "ns", "labels": {
            "pod-security.kubernetes.io/enforce": "baseline",
            "pod-security.kubernetes.io/audit": "restricted",
        }}
    }))
    .unwrap();
    storage
        .create("/registry/namespaces/ns", &ns)
        .await
        .unwrap();
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "ns"},
        "spec": {"containers": [{"name": "c", "image": "i",
                 "securityContext": {"privileged": true}}]}
    }))
    .unwrap();

    let audit = audit_context();
    let admission = PodSecurityAdmission::new();
    let result = AUDIT_CONTEXT
        .scope(
            audit.clone(),
            admission.admit_outcome(&storage, "ns", &pod, "u"),
        )
        .await;
    assert!(result.is_err());

    let inner = audit.inner.lock().unwrap();
    let annotations = inner.event.annotations.clone().unwrap_or_default();
    assert_eq!(
        annotations
            .get("pod-security.kubernetes.io/enforce-policy")
            .map(String::as_str),
        Some("baseline:latest")
    );
    assert!(annotations
        .get("pod-security.kubernetes.io/audit-violations")
        .is_some_and(|v| v.starts_with("would violate PodSecurity \"restricted:latest\": ")));
    assert_eq!(annotations.len(), 2);
}
