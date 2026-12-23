//! `WithAudit` emits the Panic stage when the handler panics
//! (endpoints/filters/audit.go:68-78; audit_test.go "read-only panic").

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::Request;
use axum::routing::any;
use axum::Router;
use futures::FutureExt;
use tower::ServiceExt;

use crate::audit::{with_audit, AuditConfig, Policy};
use kubernetes_rs_common::audit::{AuditBackend, AuditEvent, AuditStage};

struct Capture(Mutex<Vec<AuditEvent>>);

#[async_trait::async_trait]
impl AuditBackend for Capture {
    async fn log(&self, event: AuditEvent) -> Result<(), String> {
        self.0.lock().unwrap().push(event);
        Ok(())
    }
    async fn flush(&self) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
async fn a_panicking_handler_is_audited_at_stage_panic() {
    let sink = Arc::new(Capture(Mutex::new(Vec::new())));
    let cfg = Arc::new(AuditConfig {
        policy: Policy::from_yaml(
            "apiVersion: audit.k8s.io/v1\nkind: Policy\nrules:\n- level: Metadata\n",
        )
        .unwrap(),
        sink: sink.clone(),
    });
    let app = Router::new()
        .fallback(any(|| async {
            if true {
                panic!("kaboom");
            }
        }))
        .layer(axum::middleware::from_fn(move |req, next| {
            with_audit(cfg.clone(), req, next)
        }));

    let request = Request::builder()
        .uri("/api/v1/namespaces/default/pods")
        .body(Body::empty())
        .unwrap();
    // The panic goes on to the recovery filter outside this one.
    let outcome = std::panic::AssertUnwindSafe(app.oneshot(request))
        .catch_unwind()
        .await;
    assert!(outcome.is_err());

    let events = sink.0.lock().unwrap();
    let stages: Vec<&AuditStage> = events.iter().map(|e| &e.stage).collect();
    assert_eq!(stages, [&AuditStage::RequestReceived, &AuditStage::Panic]);
    let status = events[1].response_status.as_ref().unwrap();
    assert_eq!(status.code, 500);
    assert_eq!(status.status.as_deref(), Some("Failure"));
    assert_eq!(status.reason.as_deref(), Some("InternalError"));
    assert_eq!(status.message.as_deref(), Some("APIServer panic'd: kaboom"));
}
