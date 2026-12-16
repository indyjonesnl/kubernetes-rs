//! `k8s.io/client-go/util/workqueue` rate limiters (`default_rate_limiters.go`), shared by the CRD controllers
//! and the api-server's own controllers (autoregister, CRD registration, flow-control, legacy token tracking).
//! Split out of the CRD store so those callers do not depend on the apiextensions registry (#5497).

/// `workqueue.TypedItemExponentialFailureRateLimiter`
/// (client-go/util/workqueue/default_rate_limiters.go:100-141): a per-item
/// `base * 2^failures` backoff capped at `max`; `When` counts the failure,
/// `Forget` clears it.
pub struct ItemExponentialFailureRateLimiter {
    failures: std::collections::HashMap<String, u32>,
    base: std::time::Duration,
    max: std::time::Duration,
}

impl ItemExponentialFailureRateLimiter {
    pub fn new(base: std::time::Duration, max: std::time::Duration) -> Self {
        Self {
            failures: std::collections::HashMap::new(),
            base,
            max,
        }
    }

    /// `When` (:116-135). Overflow of the shift or the multiply returns `max`.
    pub fn when(&mut self, item: &str) -> std::time::Duration {
        let exp = self.failures.entry(item.to_string()).or_insert(0);
        let failures = *exp;
        *exp = exp.saturating_add(1);
        1u32.checked_shl(failures)
            .and_then(|m| self.base.checked_mul(m))
            .map_or(self.max, |d| d.min(self.max))
    }

    /// `NumRequeues` (:137-141).
    pub fn num_requeues(&self, item: &str) -> usize {
        self.failures.get(item).map_or(0, |n| *n as usize)
    }

    /// `Forget` (:143-148).
    pub fn forget(&mut self, item: &str) {
        self.failures.remove(item);
    }
}

/// `workqueue.TypedBucketRateLimiter` over `rate.NewLimiter(qps, burst)`
/// (default_rate_limiters.go:61-80; golang.org/x/time/rate `Reserve().Delay()`):
/// every call reserves one token, so tokens go negative once the burst is
/// spent and the delay is the time to refill the debt.
pub struct BucketRateLimiter {
    qps: f64,
    burst: f64,
    tokens: f64,
    last: Option<tokio::time::Instant>,
}

impl BucketRateLimiter {
    pub fn new(qps: f64, burst: u32) -> Self {
        Self {
            qps,
            burst: f64::from(burst),
            tokens: f64::from(burst),
            last: None,
        }
    }

    pub fn when_at(&mut self, now: tokio::time::Instant) -> std::time::Duration {
        if let Some(last) = self.last {
            let elapsed = now.saturating_duration_since(last).as_secs_f64();
            self.tokens = (self.tokens + elapsed * self.qps).min(self.burst);
        }
        self.last = Some(now);
        self.tokens -= 1.0;
        if self.tokens >= 0.0 {
            std::time::Duration::ZERO
        } else {
            std::time::Duration::from_secs_f64(-self.tokens / self.qps)
        }
    }
}

/// `workqueue.DefaultTypedControllerRateLimiter` (default_rate_limiters.go:50-56):
/// `NewTypedMaxOfRateLimiter` of the per-item exponential limiter
/// (5ms, 1000s) and the overall bucket limiter (10 qps, burst 100). Both are
/// consulted on every call, and the longer delay wins (`TypedMaxOfRateLimiter.When`).
pub struct ControllerRateLimiter {
    item: ItemExponentialFailureRateLimiter,
    bucket: BucketRateLimiter,
}

impl Default for ControllerRateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl ControllerRateLimiter {
    pub fn new() -> Self {
        Self {
            item: ItemExponentialFailureRateLimiter::new(
                std::time::Duration::from_millis(5),
                std::time::Duration::from_secs(1000),
            ),
            bucket: BucketRateLimiter::new(10.0, 100),
        }
    }

    pub fn when_at(&mut self, item: &str, now: tokio::time::Instant) -> std::time::Duration {
        let a = self.item.when(item);
        let b = self.bucket.when_at(now);
        a.max(b)
    }

    pub fn num_requeues(&self, item: &str) -> usize {
        self.item.num_requeues(item)
    }

    pub fn forget(&mut self, item: &str) {
        self.item.forget(item);
    }
}
