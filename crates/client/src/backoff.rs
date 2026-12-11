//! `wait.NewExponentialBackoffManager`.
//!
//! Port of `staging/src/k8s.io/apimachinery/pkg/util/wait/backoff.go`:
//! `exponentialBackoffManagerImpl.getNextBackoff` (resets to the initial
//! backoff once `backoffResetDuration` passed since the last backoff) and
//! `Backoff.Step` (grow by `Factor`, cap at `Cap`, add jitter), with `Jitter`
//! from `wait.go`. The reflector builds one with
//! `NewExponentialBackoffManager(800ms, 30s, 2m, 2.0, 1.0)`
//! (`tools/cache/reflector.go:282`).

use std::time::{Duration, Instant};

/// Reflector parameters (`reflector.go:282`).
pub const REFLECTOR_INITIAL_BACKOFF: Duration = Duration::from_millis(800);
pub const REFLECTOR_MAX_BACKOFF: Duration = Duration::from_secs(30);
pub const REFLECTOR_BACKOFF_RESET: Duration = Duration::from_secs(120);
pub const REFLECTOR_BACKOFF_FACTOR: f64 = 2.0;
pub const REFLECTOR_BACKOFF_JITTER: f64 = 1.0;

/// `wait.Jitter(duration, maxFactor)`: `duration + rand01 * maxFactor * duration`.
pub fn jitter(duration: Duration, max_factor: f64, rand01: f64) -> Duration {
    let max_factor = if max_factor <= 0.0 { 1.0 } else { max_factor };
    duration + duration.mul_f64(rand01 * max_factor)
}

/// A pseudo-random value in `[0, 1)`. No `rand` dependency: the sub-second
/// clock is adequate for spreading retries.
fn rand01() -> f64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    f64::from(nanos) / 1_000_000_000.0
}

/// `exponentialBackoffManagerImpl`.
pub struct ExponentialBackoffManager {
    initial: Duration,
    current: Duration,
    cap: Duration,
    factor: f64,
    jitter: f64,
    reset: Duration,
    last_backoff_start: Instant,
}

impl ExponentialBackoffManager {
    pub fn new(
        initial: Duration,
        cap: Duration,
        reset: Duration,
        factor: f64,
        jitter: f64,
    ) -> Self {
        Self {
            initial,
            current: initial,
            cap,
            factor,
            jitter,
            reset,
            last_backoff_start: Instant::now(),
        }
    }

    /// The reflector's manager (`reflector.go:282`).
    pub fn for_reflector() -> Self {
        Self::new(
            REFLECTOR_INITIAL_BACKOFF,
            REFLECTOR_MAX_BACKOFF,
            REFLECTOR_BACKOFF_RESET,
            REFLECTOR_BACKOFF_FACTOR,
            REFLECTOR_BACKOFF_JITTER,
        )
    }

    /// `getNextBackoff` at `now` with an explicit random draw.
    pub fn next_backoff_at(&mut self, now: Instant, rand01: f64) -> Duration {
        if now.saturating_duration_since(self.last_backoff_start) > self.reset {
            self.current = self.initial;
        }
        self.last_backoff_start = now;
        // `Backoff.Step`: return the current duration, then grow it.
        let step = self.current;
        if self.factor != 0.0 {
            self.current = self.current.mul_f64(self.factor);
            if !self.cap.is_zero() && self.current > self.cap {
                self.current = self.cap;
            }
        }
        if self.jitter > 0.0 {
            jitter(step, self.jitter, rand01)
        } else {
            step
        }
    }

    /// The next backoff to wait.
    pub fn next_backoff(&mut self) -> Duration {
        self.next_backoff_at(Instant::now(), rand01())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mgr() -> ExponentialBackoffManager {
        ExponentialBackoffManager::new(
            Duration::from_secs(1),
            Duration::from_secs(8),
            Duration::from_secs(60),
            2.0,
            0.0,
        )
    }

    #[test]
    fn doubles_until_the_cap() {
        let mut m = mgr();
        let t = Instant::now();
        let got: Vec<u64> = (0..6)
            .map(|_| m.next_backoff_at(t, 0.0).as_secs())
            .collect();
        assert_eq!(got, vec![1, 2, 4, 8, 8, 8]);
    }

    #[test]
    fn resets_after_the_reset_duration() {
        let mut m = mgr();
        let t = Instant::now();
        m.next_backoff_at(t, 0.0);
        m.next_backoff_at(t, 0.0);
        let later = t + Duration::from_secs(61);
        assert_eq!(m.next_backoff_at(later, 0.0), Duration::from_secs(1));
    }

    #[test]
    fn jitter_adds_up_to_max_factor_of_the_duration() {
        let d = Duration::from_secs(10);
        assert_eq!(jitter(d, 1.0, 0.0), d);
        assert_eq!(jitter(d, 1.0, 0.5), Duration::from_secs(15));
        assert_eq!(jitter(d, 0.5, 1.0), Duration::from_secs(15));
        // maxFactor <= 0 is treated as 1.0.
        assert_eq!(jitter(d, 0.0, 0.5), Duration::from_secs(15));
    }

    #[test]
    fn reflector_manager_first_step_is_jittered_800ms() {
        let mut m = ExponentialBackoffManager::for_reflector();
        let t = Instant::now();
        assert_eq!(m.next_backoff_at(t, 0.0), Duration::from_millis(800));
        // Second step: 1.6s base, jitter factor 1.0 at rand 1.0 doubles it.
        assert_eq!(m.next_backoff_at(t, 1.0), Duration::from_millis(3200));
    }
}
