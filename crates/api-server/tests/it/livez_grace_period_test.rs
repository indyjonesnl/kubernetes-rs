//! `--livez-grace-period`: `AddBootSequenceHealthChecks` wraps post-start
//! hook checks in `delayedHealthCheck` on livez only
//! (staging/src/k8s.io/apiserver/pkg/server/healthz.go `addHealthChecks`,
//! `delayedLivezCheck.Check`), so an unfinished boot sequence does not get the
//! server restarted. readyz and healthz have no grace period.

use std::sync::Arc;

use axum::{body::Body, http::Request, http::StatusCode};
use clap::Parser;
use kubernetes_rs_api_server::{cli::Args, router::build_router, state::ApiServerState};
use kubernetes_rs_apiserver_core::post_start_hooks;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

async fn status(path: &str) -> StatusCode {
    let state = ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    build_router(Arc::new(state))
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}

fn apply(period: &str) -> anyhow::Result<()> {
    let args = Args::try_parse_from(["api-server", &format!("--livez-grace-period={period}")])?;
    args.upstream.apply_livez_grace_period()
}

#[tokio::test]
#[serial_test::serial]
async fn unfinished_hook_passes_livez_only_during_the_grace_period() {
    apply("1h").unwrap();
    post_start_hooks::global().register("never-finishes");
    assert_eq!(status("/livez").await, StatusCode::OK);
    assert_eq!(
        status("/livez/poststarthook/never-finishes").await,
        StatusCode::OK
    );
    assert_eq!(status("/readyz").await, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(status("/healthz").await, StatusCode::INTERNAL_SERVER_ERROR);

    apply("0s").unwrap();
    post_start_hooks::global().register("never-finishes");
    assert_eq!(status("/livez").await, StatusCode::INTERNAL_SERVER_ERROR);
}

/// `delayedHealthCheck` starts the clock when the check is added, not when the
/// flag is applied, so a slow start-up does not eat the period.
#[tokio::test]
#[serial_test::serial]
async fn grace_period_runs_from_hook_registration() {
    apply("1s").unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    post_start_hooks::global().register("never-finishes");
    assert_eq!(status("/livez").await, StatusCode::OK);
    assert_eq!(status("/readyz").await, StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
#[serial_test::serial]
fn negative_grace_period_is_refused() {
    let err = apply("-1s").unwrap_err();
    assert_eq!(
        err.to_string(),
        "--livez-grace-period can not be a negative value"
    );
}
