//! `leasecandidate_test.go`: `TestLeaseCandidateCreation` and
//! `TestLeaseCandidateAck`.

use chrono::Utc;
use kubernetes_rs_common::resources::coordination::{LeaseCandidate, LeaseCandidateSpec};
use kubernetes_rs_common::signal::ShutdownContext;
use kubernetes_rs_storage::lease_candidate::LeaseCandidateController;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const KEY: &str = "/registry/leasecandidates/default/foo";

async fn poll(storage: &MemoryStorage, ok: impl Fn(&LeaseCandidate) -> bool) -> LeaseCandidate {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(candidate) = storage.get::<LeaseCandidate>(KEY).await {
                if ok(&candidate) {
                    return candidate;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("lease candidate")
}

#[tokio::test]
async fn the_candidate_is_created_and_renewed_when_pinged() {
    let storage = Arc::new(MemoryStorage::new());
    let synced = Arc::new(AtomicBool::new(false));
    let controller = LeaseCandidateController::new(
        Arc::clone(&storage),
        "default",
        "foo",
        LeaseCandidateSpec {
            lease_name: "lease".into(),
            binary_version: "1.30.0".into(),
            emulation_version: "1.30.0".into(),
            strategy: "OldestEmulationVersion".into(),
            ..Default::default()
        },
    )
    .with_synced_flag(Arc::clone(&synced));
    let ctx = ShutdownContext::new();
    let run = {
        let ctx = ctx.clone();
        tokio::spawn(async move { controller.run(ctx).await })
    };

    let mut candidate = poll(&storage, |c| c.spec.renew_time.is_some()).await;
    assert_eq!(candidate.spec.lease_name, "lease");
    assert_eq!(candidate.spec.binary_version, "1.30.0");
    assert_eq!(candidate.spec.emulation_version, "1.30.0");
    assert!(synced.load(Ordering::SeqCst));

    let pinged = Utc::now();
    candidate.spec.ping_time = Some(pinged);
    storage.update(KEY, &candidate).await.unwrap();
    poll(&storage, |c| c.spec.renew_time.is_some_and(|t| t >= pinged)).await;

    ctx.cancel();
    run.await.unwrap();
}

/// `HasSynced` stays false while the initial LIST fails.
#[tokio::test]
async fn a_failed_initial_list_does_not_sync_the_candidate() {
    let storage = Arc::new(MemoryStorage::new());
    storage.inject_list_errors(usize::MAX);
    let synced = Arc::new(AtomicBool::new(false));
    let controller = LeaseCandidateController::new(
        Arc::clone(&storage),
        "default",
        "foo",
        LeaseCandidateSpec::default(),
    )
    .with_synced_flag(Arc::clone(&synced));
    let ctx = ShutdownContext::new();
    let run = {
        let ctx = ctx.clone();
        tokio::spawn(async move { controller.run(ctx).await })
    };

    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!synced.load(Ordering::SeqCst));

    storage.inject_list_errors(0);
    poll(&storage, |_| true).await;
    assert!(synced.load(Ordering::SeqCst));

    ctx.cancel();
    run.await.unwrap();
}
