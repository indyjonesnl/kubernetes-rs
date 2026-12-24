//! Healthz wiring: `/healthz`, `/livez`, `/readyz` for the scheduler.
//!
//! Ports the upstream `TestLeaderElectionHealthChecker`
//! (staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor_test.go)
//! against the Rust `HealthzAdaptor` and the `sched-handler-sync` /
//! shutdown checks built by `healthz::build_healthz`, plus the tests for
//! `healthz_paths`. The middleware crate's tests cover the routing and the
//! ping fallback; this file covers the scheduler-specific logic.

#![allow(unused_imports, dead_code)]

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use kubernetes_rs_common::leaderelection::HealthzAdaptor;
use kubernetes_rs_common::leaderelection::{
    ElectionConfig, LeaderCallbacks, LeaderElectionRecord, LeaderElector, ResourceLock,
};
use kubernetes_rs_common::signal::ShutdownContext;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_middleware::healthz::HealthChecker;
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
use kubernetes_rs_scheduler::healthz::{build_healthz, healthz_paths, HEALTHZ_WATCHDOG_TIMEOUT};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Scripted in-memory lease lock (the fake clientset of leaderelection_test.go).
struct FakeLock {
    identity: String,
}

impl FakeLock {
    fn new(identity: &str) -> Arc<Self> {
        Arc::new(Self {
            identity: identity.to_string(),
        })
    }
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
        "foo/bar".into()
    }
    fn identity(&self) -> String {
        self.identity.clone()
    }
}

/// Build an elector whose clock reads `clock_now`, holding the lease with
/// the given record/observed_time. Validation mirrors the plugin-config test
/// in common's leaderelection tests: 60s lease, 1s renew, 100ms retry.
fn elector_at(
    holder: &str,
    observed_time: DateTime<Utc>,
    clock_now: DateTime<Utc>,
) -> LeaderElector {
    let lock = FakeLock::new("baz");
    let mut e = LeaderElector::new(ElectionConfig {
        lock: lock.clone(),
        lease_duration: Duration::from_secs(60),
        renew_deadline: Duration::from_secs(1),
        retry_period: Duration::from_millis(100),
        release_on_cancel: false,
        name: "kube-scheduler".into(),
        callbacks: LeaderCallbacks {
            on_started_leading: Arc::new(|_| {}),
            on_stopped_leading: Arc::new(|| {}),
            on_new_leader: None,
        },
        watch_dog: None,
        coordinated: false,
    })
    .unwrap();
    let mut observed = e.observed.lock().unwrap();
    observed.record = LeaderElectionRecord {
        holder_identity: holder.to_string(),
        lease_duration_seconds: 60,
        ..Default::default()
    };
    observed.time = observed_time;
    drop(observed);
    e.clock = Arc::new(move || clock_now);
    e
}

/// `HealthzAdaptor.Name()` (healthzadaptor.go:38-40).
#[test]
fn watchdog_name_is_leader_election() {
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    assert_eq!(watchdog.name(), "leaderElection");
}

/// `Check` with no elector set (healthzadaptor.go:45-47): the adaptor is
/// created before the elector exists, so it must not fail in that window.
#[test]
fn watchdog_without_elector_is_ok() {
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    assert!(watchdog.check().is_ok());
}

/// `TestLeaderElectionHealthChecker` case 2 (healthzadaptor_test.go:71-90):
/// we hold the lease and have not renewed it within the lease + timeout.
#[test]
fn watchdog_far_expired_is_error() {
    let now = Utc::now();
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let elector = elector_at("baz", now, now + chrono::Duration::hours(1));
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    let err = watchdog.check().unwrap_err().to_string();
    assert!(
        err.contains("failed election to renew leadership on lease kube-scheduler"),
        "unexpected error: {err}"
    );
}

/// `TestLeaderElectionHealthChecker` case 5 (healthzadaptor_test.go:133-143):
/// we hold the lease and renewed recently — always OK.
#[test]
fn watchdog_current_is_ok() {
    let now = Utc::now();
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let elector = elector_at("baz", now, now);
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    assert!(watchdog.check().is_ok());
}

/// `TestLeaderElectionHealthChecker` case 6: expired, but within the
/// max-tolerable-expired-lease window — still OK.
#[test]
fn watchdog_expired_within_timeout_is_ok() {
    let now = Utc::now();
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let elector = elector_at("baz", now, now + chrono::Duration::seconds(61));
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    assert!(watchdog.check().is_ok());
}

/// `TestLeaderElectionHealthChecker` case 3: the lease is held by another
/// server (hot standby) — not concerned.
#[test]
fn watchdog_other_server_holder_is_ok() {
    let now = Utc::now();
    let watchdog = HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT);
    let elector = elector_at("bing", now, now + chrono::Duration::hours(1));
    let held = Arc::new(elector);
    watchdog.set_leader_election(&held);
    assert!(watchdog.check().is_ok());
}

/// `build_healthz` without a watchdog: `/healthz` serves the ping fallback
/// (empty checks), `/readyz` carries only the shutdown + handler-sync checks.
#[test]
fn build_healthz_without_watchdog() {
    let material = build_healthz(
        None,
        LifecycleSignal::new("ShutdownInitiated"),
        Arc::new(AtomicBool::new(false)),
    );
    assert!(material.checks.is_empty());
    let names: Vec<&str> = material.readyz_checks.iter().map(|c| c.name()).collect();
    assert_eq!(names, vec!["shutdown", "sched-handler-sync"]);
}

/// `build_healthz` with a watchdog: `/healthz` carries it; `/readyz` carries
/// watchdog + shutdown + sched-handler-sync.
#[test]
fn build_healthz_with_watchdog() {
    let now = Utc::now();
    let watchdog = Arc::new(HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT));
    let held = Arc::new(elector_at("baz", now, now));
    watchdog.set_leader_election(&held);
    let material = build_healthz(
        Some(watchdog.clone()),
        LifecycleSignal::new("ShutdownInitiated"),
        Arc::new(AtomicBool::new(false)),
    );
    assert_eq!(material.checks.len(), 1);
    assert_eq!(material.checks[0].name(), "leaderElection");
    let names: Vec<&str> = material.readyz_checks.iter().map(|c| c.name()).collect();
    assert_eq!(
        names,
        vec!["leaderElection", "shutdown", "sched-handler-sync"]
    );
}

/// The wired watchdog inside the material reports the same failure as a
/// directly-wired one.
#[test]
fn build_healthz_watchdog_failure_propagates() {
    let now = Utc::now();
    let watchdog = Arc::new(HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT));
    let held = Arc::new(elector_at("baz", now, now + chrono::Duration::hours(1)));
    watchdog.set_leader_election(&held);
    let material = build_healthz(
        Some(watchdog),
        LifecycleSignal::new("ShutdownInitiated"),
        Arc::new(AtomicBool::new(false)),
    );
    let err = material.checks[0].check().unwrap_err();
    assert!(err.contains("failed election to renew leadership on lease kube-scheduler"));
}

/// `sched-handler-sync`: not synced → error; synced → ok.
#[test]
fn handlers_synced_check() {
    let synced = Arc::new(AtomicBool::new(false));
    let material = build_healthz(
        None,
        LifecycleSignal::new("ShutdownInitiated"),
        synced.clone(),
    );
    let check = material
        .readyz_checks
        .iter()
        .find(|c| c.name() == "sched-handler-sync")
        .cloned()
        .unwrap();
    let err = check.check().unwrap_err();
    assert!(
        err.contains("handlers are not fully synchronized"),
        "unexpected error: {err}"
    );
    synced.store(true, Ordering::SeqCst);
    assert!(check.check().is_ok());
}

/// `shutdown`: not signaled → ok; signaled → error.
#[test]
fn shutdown_check() {
    let signal = LifecycleSignal::new("ShutdownInitiated");
    let material = build_healthz(None, signal.clone(), Arc::new(AtomicBool::new(false)));
    let check = material
        .readyz_checks
        .iter()
        .find(|c| c.name() == "shutdown")
        .cloned()
        .unwrap();
    assert!(check.check().is_ok());
    signal.signal();
    let err = check.check().unwrap_err();
    assert!(
        err.contains("process is shutting down"),
        "unexpected error: {err}"
    );
}

/// `healthz_paths` — the paths `/statusz` should list.
#[test]
fn healthz_paths_returns_root_paths() {
    assert_eq!(
        healthz_paths(),
        vec![
            "/healthz".to_string(),
            "/livez".to_string(),
            "/readyz".to_string()
        ]
    );
}
