//! When the scheduler's informers start relative to leader election.
//!
//! Port of cmd/kube-scheduler/app/server.go `Run()`:
//!
//! ```go
//! if !cc.ComponentConfig.DelayCacheUntilActive || cc.LeaderElection == nil {
//!     startInformersAndWaitForSync(ctx)            // server.go:292-294
//! }
//! ...
//! OnStartedLeading: func(ctx context.Context) {    // server.go:299-308
//!     close(waitingForLeader)
//!     if cc.ComponentConfig.DelayCacheUntilActive {
//!         startInformersAndWaitForSync(ctx)
//!     }
//!     sched.Run(ctx)
//! }
//! ```
//!
//! `DelayCacheUntilActive` is documented at pkg/scheduler/apis/config/types.go:92-96.

use crate::scheduler::Scheduler;
use kubernetes_rs_storage::Storage;
use std::sync::Arc;

/// The two call sites of `startInformersAndWaitForSync` in `Run()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Before the leader elector starts (server.go:292-294).
    BeforeElection,
    /// Inside `OnStartedLeading` (server.go:303-307).
    OnStartedLeading,
}

/// Whether `startInformersAndWaitForSync` runs at `phase`.
pub fn starts_at(phase: Phase, delay_cache_until_active: bool, leader_election: bool) -> bool {
    match phase {
        // `!DelayCacheUntilActive || LeaderElection == nil`
        Phase::BeforeElection => !delay_cache_until_active || !leader_election,
        // `OnStartedLeading` only fires with leader election enabled.
        Phase::OnStartedLeading => leader_election && delay_cache_until_active,
    }
}

/// `startInformersAndWaitForSync` when `phase` calls for it. Returns whether
/// the informers were started here.
pub async fn start_if_due<S>(
    scheduler: &Arc<Scheduler<S>>,
    phase: Phase,
    delay_cache_until_active: bool,
    leader_election: bool,
) -> bool
where
    S: Storage + Send + Sync + 'static,
{
    if !starts_at(phase, delay_cache_until_active, leader_election) {
        return false;
    }
    scheduler.start_informers().await;
    true
}
