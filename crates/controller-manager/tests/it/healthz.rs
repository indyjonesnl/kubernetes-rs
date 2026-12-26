// `/healthz` on the controller-manager secure port: the leader-election
// watchdog (healthz.rs).
//
// Upstream references:
// * `staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor.go`
// * `staging/src/k8s.io/client-go/tools/leaderelection/leaderelection.go:506-521`
// * `cmd/kube-controller-manager/app/controllermanager.go:204-213`

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use kubernetes_rs_common::leaderelection::HealthzAdaptor;
use kubernetes_rs_common::leaderelection::{
    ElectionConfig, LeaderCallbacks, LeaderElectionRecord, LeaderElector, Observed, ResourceLock,
};
use kubernetes_rs_common::Error;
use kubernetes_rs_common::Result;
use kubernetes_rs_controller_manager::healthz::HEALTHZ_WATCHDOG_TIMEOUT;
use std::sync::Arc;
use std::time::Duration;

// A lock whose identity is handed out, nothing else: the watchdog only ever
// asks the lock for its identity and the elector for its observed record.
struct FakeLock {
    identity: String,
}

#[async_trait]
impl ResourceLock for FakeLock {
    async fn get(&self) -> Result<LeaderElectionRecord> {
        Err(Error::NotFound("lease".into()))
    }
    async fn create(&self, _ler: &LeaderElectionRecord) -> Result<()> {
        Ok(())
    }
    async fn update(&self, _ler: &LeaderElectionRecord) -> Result<()> {
        Ok(())
    }
    fn describe(&self) -> String {
        "test/lease".into()
    }
    fn identity(&self) -> String {
        self.identity.clone()
    }
}

fn test_callbacks() -> LeaderCallbacks {
    LeaderCallbacks {
        on_started_leading: Arc::new(|_| {}),
        on_stopped_leading: Arc::new(|| {}),
        on_new_leader: None,
    }
}

fn config(identity: &str) -> ElectionConfig {
    ElectionConfig {
        lock: Arc::new(FakeLock {
            identity: identity.to_string(),
        }),
        lease_duration: Duration::from_secs(15),
        renew_deadline: Duration::from_secs(2),
        retry_period: Duration::from_secs(1),
        release_on_cancel: false,
        name: "test".into(),
        callbacks: test_callbacks(),
        watch_dog: None,
        coordinated: false,
    }
}

/// An elector whose clock is frozen at `now` and whose observed record is
/// `observed.time` old.
fn elector_at(identity: &str, now: DateTime<Utc>, observed: DateTime<Utc>) -> LeaderElector {
    let mut elector = LeaderElector::new(config(identity)).unwrap();
    let clock_now = now;
    elector.clock = Arc::new(move || clock_now);
    *elector.observed.lock().unwrap() = Observed {
        record: LeaderElectionRecord {
            holder_identity: identity.to_string(),
            lease_duration_seconds: 15,
            acquire_time: observed,
            renew_time: observed,
            leader_transitions: 1,
            preferred_holder: String::new(),
            strategy: String::new(),
        },
        time: observed,
        reported_leader: String::new(),
    };
    elector
}

#[test]
fn watchdog_reports_leader_election_name() {
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    assert_eq!(watchdog.name(), "leaderElection");
}

#[test]
fn watchdog_with_no_elector_is_healthy() {
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_with_default_timeout_is_healthy() {
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    assert_eq!(watchdog.name(), "leaderElection");
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_healthy_when_not_leader() {
    // Not the lease holder: the hot-standby case, healthy regardless of age.
    let now = Utc::now();
    let elector = elector_at("test", now, now - chrono::Duration::seconds(3600));
    elector.observed.lock().unwrap().record.holder_identity = "someone-else".to_string();
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_healthy_for_fresh_record() {
    let now = Utc::now();
    let elector = elector_at("test", now, now - chrono::Duration::seconds(10));
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_fails_for_stale_record() {
    let now = Utc::now();
    // lease 15s + timeout 20s => anything older than 35s fails.
    let elector = elector_at("test", now, now - chrono::Duration::seconds(40));
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    let err = watchdog.check().unwrap_err().to_string();
    assert!(
        err.contains("failed election to renew leadership on lease"),
        "unexpected message: {err}"
    );
    assert!(
        err.contains("test"),
        "unexpected message naming the lease: {err}"
    );
}

#[test]
fn watchdog_boundary_at_lease_plus_timeout_is_healthy() {
    let now = Utc::now();
    // Exactly 35s old == lease(15) + timeout(20): not over the limit.
    let elector = elector_at("test", now, now - chrono::Duration::seconds(35));
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_overwritten_elector_is_used_last() {
    let now = Utc::now();
    let stale = Arc::new(elector_at(
        "test",
        now,
        now - chrono::Duration::seconds(120),
    ));
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    watchdog.set_leader_election(&stale);
    assert!(watchdog.check().is_err());
    let fresh = Arc::new(elector_at("test", now, now - chrono::Duration::seconds(10)));
    watchdog.set_leader_election(&fresh);
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_uses_frozen_clock_not_wall_clock() {
    // The elector's own clock drives `Check`, so a watchdog on a frozen
    // elector never depends on the real wall clock.
    let frozen = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let fresh_at_frozen = elector_at("test", frozen, frozen - chrono::Duration::seconds(5));
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let held = Arc::new(fresh_at_frozen);
    watchdog.set_leader_election(&held);
    assert!(watchdog.check().is_ok());
}

/// `BuildControllers` adds a `NamedPingChecker` per built controller to the
/// already installed `/healthz`.
#[tokio::test]
async fn built_controllers_add_named_ping_checks() {
    use axum::body::Body;
    use axum::http::Request;
    use kubernetes_rs_controller_manager::healthz::{built_controller_checks, BuildFacts};
    use kubernetes_rs_middleware::healthz::MutableHealthzHandler;
    use tower::ServiceExt;

    async fn get(app: &axum::Router, uri: &str) -> (u16, String) {
        let resp = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    let healthz = MutableHealthzHandler::new(Vec::new());
    let app = healthz.install(axum::Router::new());
    assert_eq!(get(&app, "/healthz/ping").await.0, 200);
    assert_eq!(get(&app, "/healthz/deployment-controller").await.0, 404);

    healthz.add_health_checkers(built_controller_checks(
        &[
            "Deployment",
            "CertificateSigningRequest",
            "DynamicProvisioner",
        ],
        &BuildFacts {
            csr_approving: true,
            ..Default::default()
        },
    ));
    assert_eq!(get(&app, "/healthz/deployment-controller").await.0, 200);
    let (status, body) = get(&app, "/healthz?verbose").await;
    assert_eq!(status, 200);
    // No signing files: the approving controller is built, the signer is not.
    assert!(body.contains("certificatesigningrequest-approving-controller"));
    assert!(!body.contains("certificatesigningrequest-signing-controller"));
    assert_eq!(body.matches("[+]").count(), 2, "{body}");
}

/// controllermanager.go:343-346: the candidate's informer is a `/healthz`
/// check, failing until it has synced.
#[tokio::test]
async fn lease_candidate_adds_an_informer_sync_check() {
    use kubernetes_rs_controller_manager::healthz::coordinated_lease_candidate;
    use kubernetes_rs_middleware::healthz::MutableHealthzHandler;
    use tower::ServiceExt;

    let version = kubernetes_rs_common::compatibility::default_build_effective_version();
    let healthz = MutableHealthzHandler::new(Vec::new());
    let (spec, synced) = coordinated_lease_candidate(&version, &healthz);
    assert_eq!(spec.lease_name, "kube-controller-manager");
    let status = || async {
        healthz
            .install(axum::Router::new())
            .oneshot(
                axum::http::Request::get("/healthz/informer-sync")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    };
    assert_eq!(status().await, 500);
    synced.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(status().await, 200);
}

/// The two ServiceAccount controllers are built separately, each with its own
/// check (service_accounts.go, core.go).
#[test]
fn each_serviceaccount_controller_has_its_own_check() {
    use kubernetes_rs_controller_manager::healthz::{built_controller_checks, BuildFacts};
    let facts = BuildFacts {
        service_account_key: true,
        ..Default::default()
    };
    let names = |client| {
        built_controller_checks(&[client], &facts)
            .iter()
            .map(|c| c.name().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(names("ServiceAccount"), ["serviceaccount-controller"]);
    assert_eq!(
        names("TokensController"),
        ["serviceaccount-token-controller"]
    );
}
