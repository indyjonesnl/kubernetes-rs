//! `RateLimitedSafeWaitGroup`, ported from
//! `staging/src/k8s.io/apimachinery/pkg/util/waitgroup/ratelimited_waitgroup.go`
//! (release-1.35), with the limiter / hard-deadline setup that
//! `GenericAPIServer.RunWithContext` hands it for `WatchRequestWaitGroup`
//! (`staging/src/k8s.io/apiserver/pkg/server/genericapiserver.go:677-693`,
//! see [`watch_drain_limiter_factory`]).
//!
//! DEVIATION: Go's `context.Context` + `CancelFunc` pair is [`StopContext`]
//! (a `watch` channel carrying the stop reason); Go's `Done` blocks in
//! `limiter.Wait`, which cannot happen in a `Drop`, so [`RequestWaitGroup::done`]
//! spawns a task that waits on the limiter and then releases the counter.
//! `rate.NewLimiter(qps, 1)` is [`TokenBucketLimiter`].

use crate::secure_serving::server_filters::RequestWaitGroup;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

/// `ctx.Err()`: why a [`StopContext`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopError {
    /// `context.DeadlineExceeded`.
    DeadlineExceeded,
    /// `context.Canceled`.
    Canceled,
}

/// The `context.Context` (+ `CancelFunc`) returned by a
/// [`RateLimiterFactoryFunc`].
#[derive(Clone)]
pub struct StopContext {
    tx: Arc<watch::Sender<Option<StopError>>>,
}

impl StopContext {
    fn new() -> Self {
        Self {
            tx: Arc::new(watch::channel(None).0),
        }
    }

    /// `context.Background()`: never done until [`Self::cancel`].
    pub fn background() -> Self {
        Self::new()
    }

    /// `context.WithTimeout(context.Background(), d)`. Needs a tokio runtime.
    pub fn with_timeout(d: Duration) -> Self {
        let ctx = Self::new();
        let timer = ctx.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep(d) => timer.stop(StopError::DeadlineExceeded),
                _ = timer.done() => {}
            }
        });
        ctx
    }

    fn stop(&self, why: StopError) {
        self.tx.send_if_modified(|cur| {
            if cur.is_none() {
                *cur = Some(why);
                true
            } else {
                false
            }
        });
    }

    /// `cancel()`: a no-op once the context is already done.
    pub fn cancel(&self) {
        self.stop(StopError::Canceled);
    }

    /// `ctx.Err()`.
    pub fn err(&self) -> Option<StopError> {
        *self.tx.borrow()
    }

    /// `<-ctx.Done()`.
    pub async fn done(&self) {
        let mut rx = self.tx.subscribe();
        let _ = rx.wait_for(|v| v.is_some()).await;
    }
}

/// `RateLimiter`: must be thread-safe.
pub trait RateLimiter: Send + Sync {
    /// `Wait(ctx)`: blocks until the next token, or until `ctx` is done.
    fn wait<'a>(
        &'a self,
        ctx: &'a StopContext,
    ) -> Pin<Box<dyn Future<Output = Result<(), StopError>> + Send + 'a>>;
}

/// `golang.org/x/time/rate.NewLimiter(qps, 1)`: a token bucket of burst one.
pub struct TokenBucketLimiter {
    interval: Duration,
    next: Mutex<Instant>,
}

impl TokenBucketLimiter {
    pub fn new(qps: f64) -> Self {
        Self {
            interval: Duration::from_secs_f64(1.0 / qps),
            next: Mutex::new(Instant::now()),
        }
    }
}

impl RateLimiter for TokenBucketLimiter {
    fn wait<'a>(
        &'a self,
        ctx: &'a StopContext,
    ) -> Pin<Box<dyn Future<Output = Result<(), StopError>> + Send + 'a>> {
        Box::pin(async move {
            let slot = {
                let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
                let slot = (*next).max(Instant::now());
                *next = slot + self.interval;
                slot
            };
            tokio::select! {
                _ = tokio::time::sleep_until(slot) => Ok(()),
                _ = ctx.done() => Err(ctx.err().unwrap_or(StopError::Canceled)),
            }
        })
    }
}

/// `CancelFunc`.
pub type CancelFunc = Box<dyn FnOnce() + Send>;

/// `RateLimiterFactoryFunc`: `count` is the number of requests in flight that
/// are expected to call `Done`. A `None` limiter means no rate limiting.
pub type RateLimiterFactoryFunc =
    Box<dyn FnOnce(usize) -> (Option<Arc<dyn RateLimiter>>, StopContext, CancelFunc) + Send>;

/// The factory `RunWithContext` passes for `WatchRequestWaitGroup`
/// (genericapiserver.go:677-690): `qps = max(count/grace, 200)` (the TODO
/// floor), a hard deadline of `grace`, burst one.
pub fn watch_drain_limiter_factory(grace: Duration) -> RateLimiterFactoryFunc {
    Box::new(move |count| {
        let mut qps = count as f64 / grace.as_secs_f64();
        if qps < 200.0 {
            qps = 200.0;
        }
        let ctx = StopContext::with_timeout(grace);
        let cancel_ctx = ctx.clone();
        (
            Some(Arc::new(TokenBucketLimiter::new(qps))),
            ctx,
            Box::new(move || cancel_ctx.cancel()),
        )
    })
}

/// What `Wait` returns: the active count when `Wait` was invoked, the count
/// when it returned, and the hard-stop error if the deadline hit first.
#[derive(Debug, PartialEq, Eq)]
pub struct WaitOutcome {
    pub active_before: usize,
    pub active_after: usize,
    pub err: Option<StopError>,
}

#[derive(Default)]
struct State {
    /// Whether `Wait` was called: any `Add` with positive delta then fails.
    wait: bool,
    /// Requests currently using the wait group.
    count: i64,
    limiter: Option<Arc<dyn RateLimiter>>,
    stop: Option<StopContext>,
}

#[derive(Default)]
struct Inner {
    mu: Mutex<State>,
    /// The embedded `sync.WaitGroup` counter.
    wg: AtomicI64,
    zero: Notify,
}

impl Inner {
    fn wg_add(&self, delta: i64) {
        if self.wg.fetch_add(delta, Ordering::SeqCst) + delta <= 0 {
            self.zero.notify_waiters();
        }
    }
}

/// `RateLimitedSafeWaitGroup`.
#[derive(Clone, Default)]
pub struct RateLimitedSafeWaitGroup {
    inner: Arc<Inner>,
}

impl RateLimitedSafeWaitGroup {
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests currently using the wait group (test/diagnostic).
    pub fn count(&self) -> i64 {
        self.lock().count
    }

    /// Whether `Wait` has been called.
    pub fn waiting(&self) -> bool {
        self.lock().wait
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner.mu.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `Wait`: blocks until the counter is zero or the hard limit of the
    /// factory's context elapsed.
    pub async fn wait(&self, limiter_factory: RateLimiterFactoryFunc) -> WaitOutcome {
        let (stop, cancel, active_before) = {
            let mut st = self.lock();
            let (limiter, stop, cancel) = limiter_factory(st.count.max(0) as usize);
            st.limiter = limiter;
            st.stop = Some(stop.clone());
            st.wait = true;
            (stop, cancel, st.count.max(0) as usize)
        };

        let mut err = None;
        loop {
            let notified = self.inner.zero.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.wg.load(Ordering::SeqCst) <= 0 {
                break;
            }
            tokio::select! {
                _ = notified => {}
                _ = stop.done() => {
                    err = stop.err();
                    break;
                }
            }
        }
        cancel();
        let active_after = self.lock().count.max(0) as usize;
        WaitOutcome {
            active_before,
            active_after,
            err,
        }
    }
}

impl RequestWaitGroup for RateLimitedSafeWaitGroup {
    /// `Add`: a positive delta after `Wait` is an error.
    fn add(&self, delta: i64) -> Result<(), String> {
        let mut st = self.lock();
        if st.wait && delta > 0 {
            return Err("add with positive delta after Wait is forbidden".to_string());
        }
        self.inner.wg_add(delta);
        st.count += delta;
        Ok(())
    }

    /// `Done`: rate limited only once the group is in waiting mode.
    fn done(&self) {
        let (limiter, stop) = {
            let mut st = self.lock();
            st.count -= 1;
            if st.wait {
                (st.limiter.clone(), st.stop.clone())
            } else {
                (None, None)
            }
        };
        let (Some(limiter), Some(stop)) = (limiter, stop) else {
            self.inner.wg_add(-1);
            return;
        };
        let inner = self.inner.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => {
                rt.spawn(async move {
                    let _ = limiter.wait(&stop).await;
                    inner.wg_add(-1);
                });
            }
            // No runtime to wait on (process teardown): release immediately.
            Err(_) => inner.wg_add(-1),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// `limiterWrapper`: counts `Wait` calls, delegating to an optional limiter.
    #[derive(Default)]
    struct CountingLimiter {
        invoked: AtomicUsize,
        delegate: Option<TokenBucketLimiter>,
    }

    impl RateLimiter for CountingLimiter {
        fn wait<'a>(
            &'a self,
            ctx: &'a StopContext,
        ) -> Pin<Box<dyn Future<Output = Result<(), StopError>> + Send + 'a>> {
            self.invoked.fetch_add(1, Ordering::SeqCst);
            match &self.delegate {
                Some(d) => d.wait(ctx),
                None => Box::pin(async { Ok(()) }),
            }
        }
    }

    /// `TestRateLimitedSafeWaitGroup`.
    #[tokio::test(flavor = "multi_thread")]
    async fn rate_limited_safe_wait_group() {
        let limiter = Arc::new(CountingLimiter::default());
        let wg = RateLimitedSafeWaitGroup::new();
        let (n1, n2) = (100usize, 101usize);

        // n1 finish before Wait: no limiter involvement.
        for _ in 0..n1 {
            wg.add(1).unwrap();
            wg.done();
        }
        assert_eq!(limiter.invoked.load(Ordering::SeqCst), 0);

        // n2 are in flight when Wait is invoked.
        for _ in 0..n2 {
            wg.add(1).unwrap();
        }
        assert_eq!(wg.count(), n2 as i64);

        let cancel_invoked = Arc::new(AtomicUsize::new(0));
        let count_got = Arc::new(AtomicUsize::new(0));
        let waiter = {
            let (wg, limiter) = (wg.clone(), limiter.clone());
            let (cancel_invoked, count_got) = (cancel_invoked.clone(), count_got.clone());
            tokio::spawn(async move {
                wg.wait(Box::new(move |count| {
                    count_got.store(count, Ordering::SeqCst);
                    (
                        Some(limiter as Arc<dyn RateLimiter>),
                        StopContext::background(),
                        Box::new(move || {
                            cancel_invoked.fetch_add(1, Ordering::SeqCst);
                        }),
                    )
                }))
                .await
            })
        };
        while !wg.waiting() {
            tokio::task::yield_now().await;
        }
        // No new request may join.
        assert!(wg
            .add(1)
            .unwrap_err()
            .contains("add with positive delta after Wait is forbidden"));
        // The factory is handed the in-flight count.
        assert_eq!(count_got.load(Ordering::SeqCst), n2);

        for _ in 0..n2 {
            wg.done();
        }
        let out = waiter.await.unwrap();
        assert_eq!(limiter.invoked.load(Ordering::SeqCst), n2);
        assert_eq!(wg.count(), 0);
        assert_eq!(out.active_before, n2);
        assert_eq!(out.active_after, 0);
        assert_eq!(out.err, None);
        assert_eq!(cancel_invoked.load(Ordering::SeqCst), 1);
    }

    /// `TestRateLimitedSafeWaitGroupWithHardTimeout`: a context that is
    /// already done makes `Wait` return its error with nothing drained.
    #[tokio::test]
    async fn hard_timeout() {
        let wg = RateLimitedSafeWaitGroup::new();
        let n = 10;
        for _ in 0..n {
            wg.add(1).unwrap();
        }
        assert_eq!(wg.count(), n);
        let ctx = StopContext::background();
        ctx.cancel();
        let out = wg
            .wait(Box::new(move |_| (None, ctx, Box::new(|| {}))))
            .await;
        assert_eq!(out.active_before, n as usize);
        assert_eq!(out.active_after, n as usize);
        assert_eq!(out.err, Some(StopError::Canceled));
    }

    /// `TestRateLimitedSafeWaitGroupWithBurstOfOne`: n requests drain through
    /// a `rate.NewLimiter(n/grace, 1)` in about `grace`.
    #[tokio::test(start_paused = true)]
    async fn burst_of_one_drains_in_about_the_grace_period() {
        let wg = RateLimitedSafeWaitGroup::new();
        let (n, grace) = (200usize, Duration::from_secs(5));
        for _ in 0..n {
            wg.add(1).unwrap();
        }
        let now = Instant::now();
        let finisher = {
            let wg = wg.clone();
            // Requests call Done once Wait has installed the limiter.
            tokio::spawn(async move {
                while !wg.waiting() {
                    tokio::task::yield_now().await;
                }
                for _ in 0..n {
                    wg.done();
                }
            })
        };
        let out = wg
            .wait(Box::new(move |_| {
                (
                    Some(
                        Arc::new(TokenBucketLimiter::new((n as f64) / grace.as_secs_f64()))
                            as Arc<dyn RateLimiter>,
                    ),
                    StopContext::background(),
                    Box::new(|| {}),
                )
            }))
            .await;
        finisher.await.unwrap();
        let took = now.elapsed();
        assert_eq!(out.active_after, 0);
        assert!(took <= 2 * grace, "took {took:?}");
        assert!(
            took >= grace / 2,
            "limiter did not pace the drain: {took:?}"
        );
    }

    /// genericapiserver.go:677-690: hard deadline of `grace`; a request that
    /// never calls `Done` makes `Wait` return `DeadlineExceeded`.
    #[tokio::test(start_paused = true)]
    async fn watch_drain_factory_respects_the_hard_deadline() {
        let wg = RateLimitedSafeWaitGroup::new();
        wg.add(1).unwrap();
        let out = wg
            .wait(watch_drain_limiter_factory(Duration::from_secs(3)))
            .await;
        assert_eq!(out.active_before, 1);
        assert_eq!(out.active_after, 1);
        assert_eq!(out.err, Some(StopError::DeadlineExceeded));
    }

    /// The factory's QPS floor is 200: 100 Done calls in a 100s grace period
    /// (qps would be 1) still drain in well under a second.
    #[tokio::test(start_paused = true)]
    async fn watch_drain_factory_has_a_qps_floor_of_200() {
        let wg = RateLimitedSafeWaitGroup::new();
        for _ in 0..100 {
            wg.add(1).unwrap();
        }
        let now = Instant::now();
        let finisher = {
            let wg = wg.clone();
            tokio::spawn(async move {
                while !wg.waiting() {
                    tokio::task::yield_now().await;
                }
                for _ in 0..100 {
                    wg.done();
                }
            })
        };
        let out = wg
            .wait(watch_drain_limiter_factory(Duration::from_secs(100)))
            .await;
        finisher.await.unwrap();
        assert_eq!(out.err, None);
        assert!(now.elapsed() < Duration::from_secs(1));
    }
}
