//! `DelayCacheUntilActive` (cmd/kube-scheduler/app/server.go:292-294 and
//! :303-307): when the informers start relative to leader election.

use kubernetes_rs_scheduler::informer_startup::{start_if_due, starts_at, Phase};
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::memory::MemoryStorage;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn scheduler() -> (Arc<Scheduler<MemoryStorage>>, Arc<AtomicBool>) {
    let flag = Arc::new(AtomicBool::new(false));
    let s = Arc::new(
        Scheduler::new_with_name(
            Arc::new(MemoryStorage::new()),
            1,
            "default-scheduler".to_string(),
        )
        .with_handlers_synced(flag.clone()),
    );
    (s, flag)
}

async fn due(s: &Arc<Scheduler<MemoryStorage>>, phase: Phase, delay: bool, le: bool) -> bool {
    tokio::time::timeout(Duration::from_secs(10), start_if_due(s, phase, delay, le))
        .await
        .expect("informers start")
}

/// delay=false, leader election on: caches warm before the election, and
/// nothing is left to start on becoming leader.
#[tokio::test]
async fn false_with_leader_election_starts_before_election() {
    let (s, synced) = scheduler();
    assert!(due(&s, Phase::BeforeElection, false, true).await);
    assert!(synced.load(Ordering::SeqCst), "standby has a synced cache");
    assert!(!due(&s, Phase::OnStartedLeading, false, true).await);
}

/// delay=true, leader election on: nothing before the election; informers
/// start only in OnStartedLeading.
#[tokio::test]
async fn true_with_leader_election_starts_only_when_leading() {
    let (s, synced) = scheduler();
    assert!(!due(&s, Phase::BeforeElection, true, true).await);
    assert!(!synced.load(Ordering::SeqCst), "standby cache stays cold");
    assert!(due(&s, Phase::OnStartedLeading, true, true).await);
    assert!(synced.load(Ordering::SeqCst));
}

/// No leader election: informers start immediately whatever the flag says
/// (`|| cc.LeaderElection == nil`), and OnStartedLeading never fires.
#[tokio::test]
async fn no_leader_election_starts_immediately() {
    for delay in [false, true] {
        let (s, synced) = scheduler();
        assert!(due(&s, Phase::BeforeElection, delay, false).await);
        assert!(synced.load(Ordering::SeqCst));
        assert!(!starts_at(Phase::OnStartedLeading, delay, false));
    }
}
