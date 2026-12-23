//! Watch duration, ported from `ListResource`
//! (`staging/src/k8s.io/apiserver/pkg/endpoints/handlers/get.go:255-261`):
//! a client's `timeoutSeconds` is honoured as given; unset (or 0) picks a random
//! duration in `[min-request-timeout, 2 * min-request-timeout)`.

use kubernetes_rs_apiserver_handlers_core::watch::{set_min_request_timeout, watch_timeout};
use std::time::Duration;

#[test]
fn client_timeout_is_not_capped() {
    assert_eq!(watch_timeout(Some(3600)), Duration::from_secs(3600));
    assert_eq!(watch_timeout(Some(1)), Duration::from_secs(1));
}

// One test, so the process-wide `--min-request-timeout` has a single writer.
#[test]
fn unset_timeout_is_drawn_from_min_request_timeout() {
    let in_range = |min: u64| {
        for requested in [None, Some(0)] {
            for _ in 0..100 {
                let got = watch_timeout(requested);
                assert!(
                    got >= Duration::from_secs(min) && got < Duration::from_secs(2 * min),
                    "{got:?} outside [{min}s, {}s)",
                    2 * min
                );
            }
        }
    };
    // `NewConfig` (server/config.go:446).
    in_range(1800);
    set_min_request_timeout(Duration::from_secs(10));
    in_range(10);
    // `minRequestTimeout == 0` leaves the timeout at 0, and
    // `context.WithTimeout(ctx, 0)` is already done.
    set_min_request_timeout(Duration::ZERO);
    assert_eq!(watch_timeout(None), Duration::ZERO);
}
