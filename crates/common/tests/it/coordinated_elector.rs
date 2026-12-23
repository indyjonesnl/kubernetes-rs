//! `tryCoordinatedRenew` (client-go tools/leaderelection/leaderelection.go).

use async_trait::async_trait;
use kubernetes_rs_common::leaderelection::{
    ElectionConfig, LeaderCallbacks, LeaderElectionRecord, LeaderElector, ResourceLock,
};
use kubernetes_rs_common::{Error, Result};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
struct Lock(Mutex<Option<LeaderElectionRecord>>);

#[async_trait]
impl ResourceLock for Lock {
    async fn get(&self) -> Result<LeaderElectionRecord> {
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::NotFound("lease".into()))
    }
    async fn create(&self, _ler: &LeaderElectionRecord) -> Result<()> {
        panic!("a coordinated elector never creates the lease");
    }
    async fn update(&self, ler: &LeaderElectionRecord) -> Result<()> {
        *self.0.lock().unwrap() = Some(ler.clone());
        Ok(())
    }
    fn describe(&self) -> String {
        "lock".into()
    }
    fn identity(&self) -> String {
        "me".into()
    }
}

#[tokio::test]
async fn only_renews_a_lease_it_was_given() {
    let lock = Arc::new(Lock::default());
    let elector = LeaderElector::new(ElectionConfig {
        lock: lock.clone(),
        lease_duration: Duration::from_secs(15),
        renew_deadline: Duration::from_secs(10),
        retry_period: Duration::from_secs(2),
        release_on_cancel: false,
        name: "t".into(),
        callbacks: LeaderCallbacks {
            on_started_leading: Arc::new(|_| {}),
            on_stopped_leading: Arc::new(|| {}),
            on_new_leader: None,
        },
        watch_dog: None,
        coordinated: true,
    })
    .unwrap();
    assert!(!elector.try_coordinated_renew().await, "no lease");

    let now = chrono::Utc::now();
    let given = LeaderElectionRecord {
        holder_identity: "other".into(),
        lease_duration_seconds: 15,
        acquire_time: now,
        renew_time: now,
        leader_transitions: 2,
        strategy: "OldestEmulationVersion".into(),
        ..Default::default()
    };
    *lock.0.lock().unwrap() = Some(given.clone());
    assert!(!elector.try_coordinated_renew().await, "held by another");

    *lock.0.lock().unwrap() = Some(LeaderElectionRecord {
        holder_identity: "me".into(),
        ..given.clone()
    });
    assert!(elector.try_coordinated_renew().await);
    let renewed = lock.0.lock().unwrap().clone().unwrap();
    assert_eq!(renewed.leader_transitions, 2);
    assert_eq!(renewed.strategy, "OldestEmulationVersion");

    // "end of term"
    *lock.0.lock().unwrap() = Some(LeaderElectionRecord {
        preferred_holder: "other".into(),
        ..renewed
    });
    assert!(!elector.try_coordinated_renew().await);
}
