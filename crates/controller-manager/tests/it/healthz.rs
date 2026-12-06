// `/healthz` on the controller-manager secure port: the leader-election
// watchdog (healthz.rs).
//
// Upstream references:
// * `staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor.go`
// * `staging/src/k8s.io/client-go/tools/leaderelection/leaderelection.go:506-521`
// * `cmd/kube-controller-manager/app/controllermanager.go:204-213`

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use kubernetes_rs_common::leaderelection::{
    ElectionConfig, LeaderCallbacks, LeaderElectionRecord, LeaderElector, Observed, ResourceLock,
};
use kubernetes_rs_common::Error;
use kubernetes_rs_common::Result;
use kubernetes_rs_controller_manager::healthz::{LeaderElectionWatchdog, HEALTHZ_WATCHDOG_TIMEOUT};
use kubernetes_rs_middleware::healthz::HealthChecker;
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
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    assert_eq!(watchdog.name(), "leaderElection");
}

#[test]
fn watchdog_with_no_elector_is_healthy() {
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_with_default_timeout_is_healthy() {
    let watchdog = LeaderElectionWatchdog::default();
    assert_eq!(watchdog.name(), "leaderElection");
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_healthy_when_not_leader() {
    // Not the lease holder: the hot-standby case, healthy regardless of age.
    let now = Utc::now();
    let elector = elector_at("test", now, now - chrono::Duration::seconds(3600));
    elector.observed.lock().unwrap().record.holder_identity = "someone-else".to_string();
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    watchdog.set_elector(Arc::new(elector));
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_healthy_for_fresh_record() {
    let now = Utc::now();
    let elector = elector_at("test", now, now - chrono::Duration::seconds(10));
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    watchdog.set_elector(Arc::new(elector));
    assert!(watchdog.check().is_ok());
}

#[test]
fn watchdog_fails_for_stale_record() {
    let now = Utc::now();
    // lease 15s + timeout 20s => anything older than 35s fails.
    let elector = elector_at("test", now, now - chrono::Duration::seconds(40));
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    watchdog.set_elector(Arc::new(elector));
    let err = watchdog.check().unwrap_err();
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
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    watchdog.set_elector(Arc::new(elector));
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
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    watchdog.set_elector(stale);
    assert!(watchdog.check().is_err());
    let fresh = Arc::new(elector_at("test", now, now - chrono::Duration::seconds(10)));
    watchdog.set_elector(fresh);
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
    let watchdog = LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT);
    watchdog.set_elector(Arc::new(fresh_at_frozen));
    assert!(watchdog.check().is_ok());
}
