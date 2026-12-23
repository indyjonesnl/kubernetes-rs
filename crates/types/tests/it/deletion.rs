//! `BeforeDelete` (apiserver `pkg/registry/rest/delete.go`).

use chrono::{Duration, Utc};
use kubernetes_rs_types::deletion::{pending_graceful_deletion, DeleteOptions};
use kubernetes_rs_types::types::ObjectMeta;

/// A negative stored grace period counts as 1s (`delete.go:97-99`), so it can
/// still be shortened to 0.
#[test]
fn a_negative_stored_grace_period_can_be_shortened() {
    let timestamp = Utc::now() + Duration::seconds(60);
    let mut meta = ObjectMeta {
        deletion_timestamp: Some(timestamp),
        deletion_grace_period_seconds: Some(-1),
        ..Default::default()
    };
    let mut options = DeleteOptions {
        grace_period_seconds: Some(0),
        ..Default::default()
    };

    let decision = pending_graceful_deletion(&mut meta, timestamp, &mut options);

    assert!(decision.graceful);
    assert!(!decision.graceful_pending);
    assert_eq!(meta.deletion_grace_period_seconds, Some(0));
}
