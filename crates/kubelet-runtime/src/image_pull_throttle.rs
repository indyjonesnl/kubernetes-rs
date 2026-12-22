//! Port of `throttleImagePulling` / `throttledImageService`
//! (`pkg/kubelet/images/helpers.go:29-53`): a token-bucket limiter that
//! rejects (rather than delays) image pulls beyond `registryPullQPS` /
//! `registryBurst`.

use std::sync::Mutex;
use std::time::Instant;

/// `flowcontrol.NewTokenBucketRateLimiter(qps, burst)` (backed by
/// `golang.org/x/time/rate.Limiter`): starts full, refills at `qps` tokens per
/// second, holds at most `burst` tokens.
#[derive(Debug)]
pub struct PullThrottle {
    qps: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl PullThrottle {
    /// `throttleImagePulling`: `None` (no throttling) when `qps == 0`.
    pub fn new(qps: f32, burst: i32) -> Option<Self> {
        Self::new_at(qps, burst, Instant::now())
    }

    pub fn new_at(qps: f32, burst: i32, now: Instant) -> Option<Self> {
        if qps == 0.0 {
            return None;
        }
        let burst = f64::from(burst.max(0));
        Some(Self {
            qps: f64::from(qps),
            burst,
            state: Mutex::new((burst, now)),
        })
    }

    /// `RateLimiter.TryAccept`: take one token if available, never block.
    pub fn try_accept(&self) -> bool {
        self.try_accept_at(Instant::now())
    }

    pub fn try_accept_at(&self, now: Instant) -> bool {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (tokens, last) = *st;
        let elapsed = now.saturating_duration_since(last).as_secs_f64();
        let tokens = (tokens + elapsed * self.qps).min(self.burst);
        if tokens >= 1.0 {
            *st = (tokens - 1.0, now);
            true
        } else {
            *st = (tokens, now);
            false
        }
    }
}
