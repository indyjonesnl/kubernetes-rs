//! Per-connection bandwidth limit for upgraded streams.
//!
//! Port of the `MaxBytesPerSec` handling in apimachinery
//! `pkg/util/proxy/upgradeaware.go` (`tryUpgrade`, :418-440): when it is
//! positive the proxy wraps the backend connection with
//! `flowrate.NewWriter` (client -> backend) and `flowrate.NewReader`
//! (backend -> client), each limited to `MaxBytesPerSec`. The value comes from
//! `capabilities.Get().PerConnectionBandwidthLimitBytesPerSec`
//! (`pkg/registry/core/pod/rest/subresources.go:281-285`
//! `newThrottledUpgradeAwareProxyHandler`), which kube-apiserver sets from
//! `--max-connection-bytes-per-sec` (`pkg/capabilities/capabilities.go:33`).
//!
//! `flowrate` (mxk/go-flowrate) is a Go library with no Rust equivalent; its
//! `Monitor.Limit` sampling-window algorithm is ported in `Bucket`.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{ready, Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};

/// `capabilities.PerConnectionBandwidthLimitBytesPerSec` (0 = unlimited).
static MAX_BYTES_PER_SEC: AtomicI64 = AtomicI64::new(0);

/// Set the process-wide per-connection limit (`--max-connection-bytes-per-sec`,
/// an `int64` upstream; only a positive value throttles, `MaxBytesPerSec > 0`).
pub fn set_max_bytes_per_sec(limit: i64) {
    MAX_BYTES_PER_SEC.store(limit, Ordering::Relaxed);
}

/// The process-wide per-connection limit; 0 (or negative) means unlimited.
pub fn max_bytes_per_sec() -> i64 {
    MAX_BYTES_PER_SEC.load(Ordering::Relaxed)
}

/// `clockRate` (flowrate/util.go:14): resolution of `clock()`.
const CLOCK_RATE: Duration = Duration::from_millis(20);
/// Default sample rate of `flowrate.New(0, 0)`: `5 * clockRate` (flowrate.go:49-51).
const SAMPLE_RATE: Duration = Duration::from_millis(100);
/// `minWait` in `Monitor.waitNextSample` (flowrate.go:252).
const MIN_WAIT: Duration = Duration::from_millis(5);

/// Port of the limiting half of `flowrate.Monitor` (`Limit`, `update`,
/// `waitNextSample`, `reset`; mxk/go-flowrate flowrate.go:168-267): a fixed
/// 100ms sample window in which at most `round(rate * 0.1)` bytes (at least 1,
/// so the effective floor is 10 B/s) may transfer; the byte count resets when a
/// sample ends. The clock has `clockRate` (20ms) resolution as upstream.
struct Bucket {
    /// `limit` in `Monitor.Limit`: bytes allowed per sample.
    limit: u64,
    /// `m.sBytes`: bytes transferred in the current sample.
    s_bytes: u64,
    /// `m.sLast`: start of the current sample (`clock()` units).
    s_last: Duration,
    epoch: Instant,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl Bucket {
    fn new(rate: u64) -> Self {
        // `limit := round(float64(rate) * m.sRate.Seconds()); if limit <= 0 { limit = 1 }`
        let limit = ((rate as f64) * SAMPLE_RATE.as_secs_f64()).round() as u64;
        Bucket {
            limit: limit.max(1),
            s_bytes: 0,
            s_last: Duration::ZERO,
            epoch: Instant::now(),
            sleep: None,
        }
    }

    /// `clock()`: time since creation rounded down to `clockRate`.
    fn clock(&self) -> Duration {
        let ns = self.epoch.elapsed().as_nanos() / CLOCK_RATE.as_nanos() * CLOCK_RATE.as_nanos();
        Duration::from_nanos(ns as u64)
    }

    /// `m.update(0)`: end the sample once `sRate` has elapsed (`reset`).
    fn update(&mut self) -> Duration {
        let now = self.clock();
        if now - self.s_last >= SAMPLE_RATE {
            self.s_bytes = 0;
            self.s_last = now;
        }
        now
    }

    /// `Monitor.Limit(want, rate, block=true)`: wait until `sBytes < limit`,
    /// then grant `min(want, limit - sBytes)` bytes (always >= 1).
    fn poll_acquire(&mut self, cx: &mut Context<'_>, want: usize) -> Poll<usize> {
        loop {
            if let Some(s) = self.sleep.as_mut() {
                ready!(s.as_mut().poll(cx));
                self.sleep = None;
            }
            let now = self.update();
            if self.s_bytes < self.limit {
                let n = ((self.limit - self.s_bytes) as usize).min(want);
                self.s_bytes += n as u64;
                return Poll::Ready(n);
            }
            // `waitNextSample`: sleep the rest of the sample, at least minWait.
            let d = (self.s_last + SAMPLE_RATE)
                .saturating_sub(now)
                .max(MIN_WAIT);
            self.sleep = Some(Box::pin(tokio::time::sleep(d)));
        }
    }

    /// Bytes reserved by `poll_acquire` but not transferred (`m.IO(n, err)`
    /// only counts the `n` actually moved).
    fn refund(&mut self, n: usize) {
        self.s_bytes = self.s_bytes.saturating_sub(n as u64);
    }
}

/// `flowrate.NewReader` + `flowrate.NewWriter` over one connection: reads and
/// writes are limited independently, each to the same rate.
pub(crate) struct Throttled<T> {
    inner: T,
    read: Bucket,
    write: Bucket,
}

impl<T> Throttled<T> {
    pub(crate) fn new(inner: T, bytes_per_sec: u64) -> Self {
        Throttled {
            inner,
            read: Bucket::new(bytes_per_sec),
            write: Bucket::new(bytes_per_sec),
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Throttled<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        // `poll_acquire` always grants at least one byte, so an empty buffer
        // must not reach it (`initialize_unfilled_to(1)` would overrun it).
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let n = ready!(this.read.poll_acquire(cx, buf.remaining()));
        let mut sub = ReadBuf::new(buf.initialize_unfilled_to(n));
        let r = Pin::new(&mut this.inner).poll_read(cx, &mut sub);
        let filled = sub.filled().len();
        match r {
            Poll::Ready(Ok(())) => {
                buf.advance(filled);
                this.read.refund(n - filled);
                Poll::Ready(Ok(()))
            }
            other => {
                this.read.refund(n);
                other
            }
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Throttled<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if data.is_empty() {
            return Pin::new(&mut this.inner).poll_write(cx, data);
        }
        let n = ready!(this.write.poll_acquire(cx, data.len()));
        match Pin::new(&mut this.inner).poll_write(cx, &data[..n]) {
            Poll::Ready(Ok(w)) => {
                this.write.refund(n - w);
                Poll::Ready(Ok(w))
            }
            other => {
                this.write.refund(n);
                other
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn writer_is_limited_to_rate() {
        let (a, mut b) = tokio::io::duplex(64 * 1024);
        let mut w = Throttled::new(a, 10_000);
        let start = std::time::Instant::now();
        // 10 KB at 10 KB/s with a 1 KB burst: >= ~0.9s.
        w.write_all(&vec![7u8; 10_000]).await.unwrap();
        let took = start.elapsed();
        assert!(took >= Duration::from_millis(800), "too fast: {took:?}");
        drop(w);
        let mut got = Vec::new();
        b.read_to_end(&mut got).await.unwrap();
        assert_eq!(got.len(), 10_000);
    }

    #[tokio::test]
    async fn reader_is_limited_to_rate_and_preserves_data() {
        let (mut a, b) = tokio::io::duplex(64 * 1024);
        a.write_all(&(0..5000u32).map(|i| i as u8).collect::<Vec<_>>())
            .await
            .unwrap();
        drop(a);
        let mut r = Throttled::new(b, 10_000);
        let start = std::time::Instant::now();
        let mut got = Vec::new();
        r.read_to_end(&mut got).await.unwrap();
        assert!(start.elapsed() >= Duration::from_millis(350));
        assert_eq!(got.len(), 5000);
        assert!(got.iter().enumerate().all(|(i, &v)| v == i as u8));
    }

    #[tokio::test]
    async fn empty_read_buf_does_not_panic_or_consume_tokens() {
        let (mut a, b) = tokio::io::duplex(64);
        a.write_all(b"xyz").await.unwrap();
        let mut r = Throttled::new(b, 10_000);
        let mut empty = ReadBuf::new(&mut []);
        std::future::poll_fn(|cx| Pin::new(&mut r).poll_read(cx, &mut empty))
            .await
            .unwrap();
        assert!(empty.filled().is_empty());
        let mut got = [0u8; 3];
        r.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"xyz");
    }

    /// Time to write `n` bytes at `rate` under paused time.
    async fn write_time(rate: u64, n: usize) -> Duration {
        let (a, mut b) = tokio::io::duplex(64 * 1024);
        let mut w = Throttled::new(a, rate);
        let start = Instant::now();
        w.write_all(&vec![1u8; n]).await.unwrap();
        let took = start.elapsed();
        drop(w);
        let mut got = Vec::new();
        b.read_to_end(&mut got).await.unwrap();
        assert_eq!(got.len(), n);
        took
    }

    /// `Monitor.Limit`: `limit = round(rate * 0.1)`, at least 1 byte per 100ms
    /// sample, so any rate below 15 B/s behaves as 10 B/s (flowrate.go:175-178).
    #[tokio::test(start_paused = true)]
    async fn low_rates_floor_at_one_byte_per_sample() {
        let window = Duration::from_millis(100);
        // rate 1, 5, 9 -> round(0.1), round(0.5), round(0.9) -> 0/1/1 -> 1.
        for rate in [1, 5, 9, 10, 14] {
            assert_eq!(write_time(rate, 3).await, 2 * window, "rate {rate}");
        }
        // rate 15 -> round(1.5) = 2 bytes per sample: 4 bytes need 2 samples.
        assert_eq!(write_time(15, 4).await, window);
        assert_eq!(write_time(100, 25).await, 2 * window); // 10 per sample
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_read_waiting_for_tokens_cancels_cleanly() {
        let (mut a, b) = tokio::io::duplex(64);
        a.write_all(b"ab").await.unwrap();
        let mut r = Throttled::new(b, 1);
        let mut one = [0u8; 1];
        r.read_exact(&mut one).await.unwrap(); // first sample allowance
        let waited = tokio::time::timeout(Duration::from_millis(50), r.read_exact(&mut one)).await;
        assert!(
            waited.is_err(),
            "second read must be waiting for the next sample"
        );
        // The cancelled read lost nothing: the next read still gets byte 2.
        r.read_exact(&mut one).await.unwrap();
        assert_eq!(&one, b"b");
    }

    #[tokio::test(start_paused = true)]
    async fn eof_is_reported_after_waiting_for_tokens() {
        let (mut a, b) = tokio::io::duplex(64);
        a.write_all(b"a").await.unwrap();
        drop(a);
        let mut r = Throttled::new(b, 1);
        let mut got = Vec::new();
        r.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"a");
    }

    #[tokio::test(start_paused = true)]
    async fn read_and_write_are_limited_independently() {
        // Both directions saturated at once: each must take ~its own
        // size/rate, not the sum (flowrate Reader and Writer are separate).
        let (a, mut peer) = tokio::io::duplex(64 * 1024);
        let mut t = Throttled::new(a, 1000);
        peer.write_all(&[1u8; 2000]).await.unwrap();
        let start = Instant::now();
        let (mut rd, mut wr) = tokio::io::split(&mut t);
        let reader = async {
            let mut buf = vec![0u8; 2000];
            rd.read_exact(&mut buf).await.unwrap();
            start.elapsed()
        };
        let writer = async {
            wr.write_all(&[2u8; 2000]).await.unwrap();
            start.elapsed()
        };
        let (rt, wt) = tokio::join!(reader, writer);
        for d in [rt, wt] {
            assert!(d >= Duration::from_millis(1800), "too fast: {d:?}");
            assert!(
                d <= Duration::from_millis(2200),
                "summed, not independent: {d:?}"
            );
        }
    }
}
