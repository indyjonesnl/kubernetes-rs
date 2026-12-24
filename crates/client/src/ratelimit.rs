//! Client-side request throttling.
//!
//! Re-landed from #1856 (reverted in #1862) with the topology fixed: a limiter
//! belongs to ONE controller's client, never to the whole controller-manager.
//! See [`crate::http::ApiClient::for_controller`].
//!
//! Ported from client-go, where every Kubernetes client is rate limited by
//! construction: `rest.Config` defaults to `DefaultQPS = 5.0` /
//! `DefaultBurst = 10` when unset
//! (`staging/src/k8s.io/client-go/rest/config.go:47-48, 374-378`), and each
//! component raises it — controller-manager 20/30, kubelet 50/100,
//! kube-proxy 5/10.
//!
//! This limiter is the governor that upstream's concurrent controller paths
//! are written against, not a standalone safety net. Two examples of the
//! pairing, both of which we port:
//!
//! - `slowStartBatch` with `burstReplicas = 500` (`replica_set.go`) means "at
//!   most 500 pods per sync". Without a limiter underneath, that becomes "up
//!   to 500 requests as fast as the runtime can issue them".
//! - `orphanDependents` (`garbagecollector.go:673-696`) starts **one goroutine
//!   per dependent**, unbounded, and `wg.Wait()`s. The e2e test that exercises
//!   it says so explicitly
//!   (`test/e2e/apimachinery/garbage_collector.go:410-416`):
//!
//! ```text
//! // Orphaning the 100 pods takes 100 PATCH operations. The default qps of
//! // a client is 5. If the qps is saturated, it will take 20s to orphan
//! // the pods.
//! ```
//!
//! That "20s" is the limiter doing its job: the fan-out is unbounded and the
//! limiter is the only thing metering it. Port one without the other and you
//! get either a serial controller that misses its deadline, or a burst that
//! buries the api-server.
//!
//! Watches are deliberately NOT throttled, matching client-go:
//!
//! ```text
//! // We specifically don't want to rate limit watches, so we
//! // don't use r.rateLimiter here.
//! ```
//!
//! (`client-go/rest/request.go:763-764`). A watch is one long-lived request;
//! throttling it would delay establishing the stream a controller depends on,
//! and it costs nothing per event afterwards.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// client-go's `DefaultQPS` for a client whose QPS is unset
/// (`rest/config.go:47`).
pub const DEFAULT_QPS: f64 = 5.0;

/// client-go's `DefaultBurst` (`rest/config.go:48`).
pub const DEFAULT_BURST: f64 = 10.0;

/// Upstream kube-controller-manager's `ClientConnection.QPS` / `.Burst`
/// (`pkg/controller/apis/config/v1alpha1/defaults.go:59, 62`).
pub const CONTROLLER_MANAGER_QPS: f64 = 20.0;
pub const CONTROLLER_MANAGER_BURST: f64 = 30.0;

/// Upstream kubelet's `KubeAPIQPS` / `KubeAPIBurst`
/// (`pkg/kubelet/apis/config/v1beta1/defaults.go:221, 224`).
pub const KUBELET_QPS: f64 = 50.0;
pub const KUBELET_BURST: f64 = 100.0;

/// Upstream kube-proxy's `ClientConnection.QPS` / `.Burst`
/// (`pkg/proxy/apis/config/v1alpha1/defaults.go:130, 133`).
pub const KUBE_PROXY_QPS: f64 = 5.0;
pub const KUBE_PROXY_BURST: f64 = 10.0;

struct Bucket {
    tokens: f64,
    last_refill: Instant,
    /// `lim.lastEvent`: when the latest reservation may act.
    last_event: Instant,
}

/// A token bucket: `qps` tokens accrue per second, capped at `burst`.
///
/// Same shape as client-go's `flowcontrol.NewTokenBucketRateLimiter`, which
/// wraps `golang.org/x/time/rate`. A burst of saved-up tokens is spent
/// immediately; past that, callers wait for the next token.
pub struct RateLimiter {
    qps: f64,
    burst: f64,
    bucket: Mutex<Bucket>,
}

impl RateLimiter {
    /// A limiter that never throttles (`qps <= 0`), the state of a client that
    /// has not opted in to [`crate::http::ApiClient::with_rate_limit`].
    pub fn unlimited() -> Self {
        Self::new(0.0, 0.0)
    }

    /// Sustained rate this limiter was built with.
    pub fn qps(&self) -> f64 {
        self.qps
    }

    /// Burst this limiter was built with.
    pub fn burst(&self) -> f64 {
        self.burst
    }

    /// A limiter allowing `qps` sustained requests per second with `burst`
    /// available immediately. A non-positive `qps` disables throttling.
    ///
    /// The burst is kept as given, like `flowcontrol.NewTokenBucketRateLimiter`
    /// (`rest/config.go:370-381` passes `config.Burst` through): a burst
    /// below one token can never satisfy a request, so [`Self::wait`] fails
    /// for it (`rate.Limiter.Wait`: "exceeds limiter's burst").
    pub fn new(qps: f64, burst: f64) -> Self {
        Self {
            qps,
            burst,
            bucket: Mutex::new(Bucket {
                // Start full, as a token bucket does: a client that has been
                // idle may spend its burst at once.
                tokens: burst,
                last_refill: Instant::now(),
                last_event: Instant::now(),
            }),
        }
    }

    /// Take one token, waiting if none is available; for a limiter whose burst
    /// cannot hold one token this returns immediately without waiting (use
    /// [`Self::wait`] to see that error).
    pub async fn acquire(&self) {
        let _ = self.wait().await;
    }

    /// `RateLimiter.Wait(ctx)` as client-go's `tryThrottle` calls it
    /// (`rest/request.go` `r.rateLimiter.Wait`), over
    /// `golang.org/x/time/rate.Limiter.WaitN(n=1)`: when `n` exceeds the burst
    /// and the limit is finite the wait fails at once with
    /// `rate: Wait(n=1) exceeds limiter's burst <b>` and the request is not
    /// sent. A non-positive QPS never throttles (there is no limiter at all).
    ///
    /// The wait is computed under the lock and slept outside it, so a queue of
    /// callers does not serialise on the mutex while sleeping.
    pub async fn wait(&self) -> Result<(), BurstExceeded> {
        if self.qps <= 0.0 {
            return Ok(());
        }
        if self.burst < 1.0 {
            return Err(BurstExceeded {
                burst: self.burst as i64,
            });
        }

        let (time_to_act, wait) = {
            let mut bucket = self.bucket.lock().unwrap();
            let now = Instant::now();
            self.advance(&mut bucket, now);

            // Reserve the token now and wait for it to accrue, so
            // concurrent callers queue in order instead of all sleeping
            // for the same slot and thundering.
            bucket.tokens -= 1.0;
            let wait = if bucket.tokens < 0.0 {
                Duration::from_secs_f64(-bucket.tokens / self.qps)
            } else {
                Duration::ZERO
            };
            bucket.last_event = now + wait;
            (bucket.last_event, wait)
        };

        if !wait.is_zero() {
            // Dropping the wait (the request's context cancelled) gives the
            // token back (`rate.Limiter.wait`: `r.Cancel()` on `ctx.Done()`).
            let reservation = Reservation {
                limiter: self,
                time_to_act,
            };
            tokio::time::sleep(wait).await;
            std::mem::forget(reservation);
        }
        Ok(())
    }

    fn advance(&self, bucket: &mut Bucket, now: Instant) {
        let elapsed = now.saturating_duration_since(bucket.last_refill);
        bucket.tokens = (bucket.tokens + elapsed.as_secs_f64() * self.qps).min(self.burst);
        bucket.last_refill = now;
    }
}

/// A token reserved by a caller that is still waiting for it. Holds only a
/// reference and an instant, so [`std::mem::forget`] leaks nothing.
struct Reservation<'a> {
    limiter: &'a RateLimiter,
    time_to_act: Instant,
}

/// `Reservation.CancelAt` (`x/time/rate/rate.go`).
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        let qps = self.limiter.qps;
        let mut bucket = self.limiter.bucket.lock().unwrap();
        let now = Instant::now();
        if self.time_to_act < now {
            return;
        }
        // Tokens reserved after this one are not restored.
        let later = bucket
            .last_event
            .saturating_duration_since(self.time_to_act);
        let restore = 1.0 - later.as_secs_f64() * qps;
        if restore <= 0.0 {
            return;
        }
        self.limiter.advance(&mut bucket, now);
        bucket.tokens = (bucket.tokens + restore).min(self.limiter.burst);
        if self.time_to_act == bucket.last_event {
            let previous = self
                .time_to_act
                .checked_sub(Duration::from_secs_f64(1.0 / qps));
            if let Some(previous) = previous.filter(|p| *p >= now) {
                bucket.last_event = previous;
            }
        }
    }
}

/// `rate: Wait(n=1) exceeds limiter's burst <b>` (`x/time/rate` `WaitN`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BurstExceeded {
    pub burst: i64,
}

impl std::fmt::Display for BurstExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "rate: Wait(n=1) exceeds limiter's burst {}", self.burst)
    }
}

impl std::error::Error for BurstExceeded {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Burst is spendable immediately — an idle client must not be punished
    /// for its first few requests.
    #[tokio::test(start_paused = true)]
    async fn burst_is_available_without_waiting() {
        let limiter = RateLimiter::new(10.0, 5.0);
        let start = Instant::now();

        for _ in 0..5 {
            limiter.acquire().await;
        }

        assert_eq!(
            start.elapsed(),
            Duration::ZERO,
            "the full burst must be spendable immediately"
        );
    }

    /// Past the burst, callers wait at the sustained rate.
    #[tokio::test(start_paused = true)]
    async fn requests_past_the_burst_wait_for_tokens() {
        let limiter = RateLimiter::new(10.0, 1.0);
        let start = Instant::now();

        // 1 from burst, then 4 at 10/s = 100ms each.
        for _ in 0..5 {
            limiter.acquire().await;
        }

        assert_eq!(
            start.elapsed(),
            Duration::from_millis(400),
            "four requests past a burst of 1 must take 4 x 100ms at 10 QPS"
        );
    }

    /// Tokens accrue while idle, back up to the burst ceiling and no further —
    /// otherwise a long-idle client could later flood.
    #[tokio::test(start_paused = true)]
    async fn tokens_refill_while_idle_but_are_capped_at_burst() {
        let limiter = RateLimiter::new(10.0, 3.0);

        // Spend the burst.
        for _ in 0..3 {
            limiter.acquire().await;
        }

        // Idle for far longer than it takes to refill 3 tokens.
        tokio::time::sleep(Duration::from_secs(10)).await;

        let start = Instant::now();
        for _ in 0..3 {
            limiter.acquire().await;
        }
        assert_eq!(
            start.elapsed(),
            Duration::ZERO,
            "an idle client should have refilled its burst"
        );

        // The fourth must wait: the bucket refilled to `burst`, not beyond.
        limiter.acquire().await;
        assert_eq!(
            start.elapsed(),
            Duration::from_millis(100),
            "refill must cap at burst rather than accumulating 10s of tokens"
        );
    }

    /// `NewTokenBucketRateLimiter(qps>0, burst<=0)`: `Wait` fails because one
    /// token exceeds the burst, instead of the burst being bumped to 1
    /// (`rest/config.go:370-381` passes the configured burst through).
    #[tokio::test(start_paused = true)]
    async fn negative_burst_with_positive_qps_fails_the_wait() {
        for burst in [-5.0, 0.0] {
            let limiter = RateLimiter::new(10.0, burst);
            let err = limiter.wait().await.unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("rate: Wait(n=1) exceeds limiter's burst {}", burst as i64)
            );
        }
        assert!(
            RateLimiter::new(-1.0, -5.0).wait().await.is_ok(),
            "negative QPS never throttles"
        );
    }

    /// A non-positive QPS disables throttling, so a caller can opt out
    /// explicitly rather than by passing an enormous number.
    #[tokio::test(start_paused = true)]
    async fn non_positive_qps_disables_throttling() {
        let limiter = RateLimiter::new(0.0, 0.0);
        let start = Instant::now();

        for _ in 0..1000 {
            limiter.acquire().await;
        }

        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    /// Concurrent callers must not all sleep for the same slot: 10 requests at
    /// 10 QPS with a burst of 1 take 900ms in total, not 100ms.
    #[tokio::test(start_paused = true)]
    async fn concurrent_callers_queue_rather_than_thunder() {
        let limiter = std::sync::Arc::new(RateLimiter::new(10.0, 1.0));
        let start = Instant::now();

        let mut handles = Vec::new();
        for _ in 0..10 {
            let limiter = std::sync::Arc::clone(&limiter);
            handles.push(tokio::spawn(async move { limiter.acquire().await }));
        }
        for handle in handles {
            handle.await.unwrap();
        }

        assert_eq!(
            start.elapsed(),
            Duration::from_millis(900),
            "9 requests past the burst must serialise at 10 QPS"
        );
    }

    /// `rate_test.go` `TestSimpleCancel`, through a dropped `Wait`: the
    /// cancelled caller's token goes to the next one.
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_wait_gives_its_token_back() {
        let limiter = RateLimiter::new(10.0, 1.0);
        let start = Instant::now();
        limiter.acquire().await;

        let cancelled = tokio::time::timeout(Duration::from_millis(50), limiter.acquire()).await;
        assert!(cancelled.is_err());

        limiter.acquire().await;
        assert_eq!(start.elapsed(), Duration::from_millis(100));
    }

    /// `rate_test.go` `TestCancel0Tokens`: a token reserved after the
    /// cancelled one keeps the cancelled one spent.
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_wait_with_later_waiters_restores_nothing() {
        let limiter = std::sync::Arc::new(RateLimiter::new(10.0, 1.0));
        let start = Instant::now();
        limiter.acquire().await;

        let spawn_waiter = || {
            let limiter = std::sync::Arc::clone(&limiter);
            tokio::spawn(async move { limiter.acquire().await })
        };
        let first = spawn_waiter();
        tokio::task::yield_now().await;
        let second = spawn_waiter();
        tokio::task::yield_now().await;
        first.abort();
        assert!(first.await.is_err());
        second.await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(200));

        limiter.acquire().await;
        assert_eq!(start.elapsed(), Duration::from_millis(300));
    }
}
