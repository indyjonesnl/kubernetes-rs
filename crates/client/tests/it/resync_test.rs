//! `TestListenerResyncPeriods` and `TestResyncCheckPeriod`
//! (client-go tools/cache/shared_informer_test.go:210-373) against the resync
//! schedule, with an explicit clock instead of upstream's fake clock.

use kubernetes_rs_client::resync::*;
use std::time::{Duration, Instant};

const S: Duration = Duration::from_secs(1);

#[test]
fn determine_resync_period_cases() {
    assert_eq!(determine_resync_period(Duration::ZERO, S), Duration::ZERO);
    assert_eq!(determine_resync_period(S, Duration::ZERO), Duration::ZERO);
    assert_eq!(determine_resync_period(S, 5 * S), 5 * S);
    assert_eq!(determine_resync_period(7 * S, 5 * S), 7 * S);
}

#[test]
fn listener_resync_periods() {
    let t0 = Instant::now();
    let mut r = ResyncRegistry::new(S);
    r.add_handler("l1", Some(Duration::ZERO), t0); // never resync
    r.add_handler("l2", Some(2 * S), t0);
    r.add_handler("l3", Some(3 * S), t0);
    r.mark_started();

    assert!(r.should_resync(t0).is_empty());
    // t=2s: only listener2.
    assert_eq!(r.should_resync(t0 + 2 * S), vec!["l2"]);
    // t=3s: only listener3 (listener2's next is t=4s).
    assert_eq!(r.should_resync(t0 + 3 * S), vec!["l3"]);
    // t=4s: listener2 again.
    assert_eq!(r.should_resync(t0 + 4 * S), vec!["l2"]);
}

#[test]
fn resync_check_period_follows_the_shortest_handler() {
    let t0 = Instant::now();
    let mut r = ResyncRegistry::new(12 * 3600 * S);
    r.add_handler(1, Some(Duration::ZERO), t0);
    assert_eq!(r.resync_check_period(), 12 * 3600 * S);
    assert_eq!(r.listener(&1).unwrap().period(), Duration::ZERO);

    r.add_handler(2, Some(60 * S), t0);
    assert_eq!(r.resync_check_period(), 60 * S);
    assert_eq!(r.listener(&2).unwrap().period(), 60 * S);

    r.add_handler(3, Some(55 * S), t0);
    assert_eq!(r.resync_check_period(), 55 * S);
    assert_eq!(r.listener(&1).unwrap().period(), Duration::ZERO);
    assert_eq!(r.listener(&2).unwrap().period(), 60 * S);
    assert_eq!(r.listener(&3).unwrap().period(), 55 * S);

    r.add_handler(4, Some(5 * S), t0);
    assert_eq!(r.resync_check_period(), 5 * S);
    assert_eq!(r.listener(&4).unwrap().period(), 5 * S);
}

#[test]
fn too_small_period_is_raised_and_started_informer_clamps() {
    let t0 = Instant::now();
    let mut r = ResyncRegistry::new(10 * S);
    // Below the 1s minimum: raised to it (and it lowers the check period).
    assert_eq!(
        r.add_handler("fast", Some(Duration::from_millis(10)), t0),
        S
    );
    assert_eq!(r.resync_check_period(), S);

    let mut r = ResyncRegistry::new(10 * S);
    r.mark_started();
    // Started: a shorter request cannot lower the check period.
    assert_eq!(r.add_handler("h", Some(2 * S), t0), 10 * S);
    assert_eq!(r.resync_check_period(), 10 * S);
}

#[test]
fn default_period_applies_when_none_requested() {
    let t0 = Instant::now();
    let mut r = ResyncRegistry::new(30 * S);
    assert_eq!(r.add_handler("h", None, t0), 30 * S);
}
