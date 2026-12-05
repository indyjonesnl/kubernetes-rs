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
//! `flowrate.Monitor` (vendored `github.com/mxk/go-flowrate/flowrate`,
//! `flowrate.go` `Limit` :168, `update` :213, `reset` :241, `waitNextSample`
//! :253; `io.go` `Reader.Read` :44 and `Writer.Write` :96) is ported as
//! [`Monitor`]. It is a fixed-window limiter, not a token bucket: each 100 ms
//! sample (`New(0, 0)` defaults, `sRate = 100ms`) may carry
//! `round(rate * 0.1)` bytes, never fewer than one. So the lowest achievable
//! rate is 10 bytes/s even when a smaller limit is configured (the flowrate
//! doc: "At least one byte is always allowed to be transferred in any given
//! sampling period"). Like upstream, the window only rolls when the monitor is
//! next consulted, and the sleep is the remainder of the sample (at least 5 ms).

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{ready, Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};

/// `capabilities.PerConnectionBandwidthLimitBytesPerSec` (int64; throttling
/// applies only when > 0).
static MAX_BYTES_PER_SEC: AtomicI64 = AtomicI64::new(0);

/// Set the process-wide per-connection limit (`--max-connection-bytes-per-sec`).
pub fn set_max_bytes_per_sec(limit: i64) {
    MAX_BYTES_PER_SEC.store(limit, Ordering::Relaxed);
}

/// The process-wide per-connection limit; values `<= 0` mean unlimited.
pub fn max_bytes_per_sec() -> i64 {
    MAX_BYTES_PER_SEC.load(Ordering::Relaxed)
}

/// flowrate's default sampling rate (`New(0, 0)` -> `5 * clockRate` = 100ms).
const SAMPLE_RATE: Duration = Duration::from_millis(100);
/// `waitNextSample`'s `minWait`.
const MIN_WAIT: Duration = Duration::from_millis(5);

/// Port of `flowrate.Monitor`'s limiting half (blocking mode).
struct Monitor {
    /// Bytes allowed per sample: `round(rate * sRate)`, at least 1.
    limit: i64,
    /// `sBytes`: bytes transferred in the current sample.
    s_bytes: i64,
    /// `sLast`: start of the current sample.
    s_last: Instant,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl Monitor {
    fn new(rate: i64) -> Self {
        let limit = ((rate as f64) * SAMPLE_RATE.as_secs_f64()).round() as i64;
        Monitor {
            limit: limit.max(1),
            s_bytes: 0,
            s_last: Instant::now(),
            sleep: None,
        }
    }

    /// `Monitor.update`: add `n` to the sample, rolling it when `sRate` elapsed.
    fn update(&mut self, n: usize) -> Instant {
        let now = Instant::now();
        self.s_bytes += n as i64;
        if now.duration_since(self.s_last) >= SAMPLE_RATE {
            self.s_bytes = 0;
            self.s_last = now;
        }
        now
    }

    /// `Monitor.Limit(want, rate, block=true)`: wait while the sample is full,
    /// then allow up to the sample's remaining budget (at most `want`).
    fn poll_limit(&mut self, cx: &mut Context<'_>, want: usize) -> Poll<usize> {
        loop {
            if let Some(s) = self.sleep.as_mut() {
                ready!(s.as_mut().poll(cx));
                self.sleep = None;
            }
            let now = self.update(0);
            if self.s_bytes >= self.limit {
                let wait = (self.s_last + SAMPLE_RATE)
                    .saturating_duration_since(now)
                    .max(MIN_WAIT);
                self.sleep = Some(Box::pin(tokio::time::sleep(wait)));
                continue;
            }
            return Poll::Ready(((self.limit - self.s_bytes) as usize).min(want));
        }
    }
}

/// `flowrate.NewReader` + `flowrate.NewWriter` over one connection: reads and
/// writes are limited independently, each to the same rate.
pub(crate) struct Throttled<T> {
    inner: T,
    read: Monitor,
    write: Monitor,
}

impl<T> Throttled<T> {
    pub(crate) fn new(inner: T, bytes_per_sec: i64) -> Self {
        let bytes_per_sec = bytes_per_sec.max(1);
        Throttled {
            inner,
            read: Monitor::new(bytes_per_sec),
            write: Monitor::new(bytes_per_sec),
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
        // `poll_limit` always grants at least one byte, so an empty buffer
        // must not reach it (`initialize_unfilled_to(1)` would overrun it).
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let n = ready!(this.read.poll_limit(cx, buf.remaining()));
        let mut sub = ReadBuf::new(buf.initialize_unfilled_to(n));
        let r = Pin::new(&mut this.inner).poll_read(cx, &mut sub);
        let filled = sub.filled().len();
        if let Poll::Ready(Ok(())) = r {
            buf.advance(filled);
            // `r.IO(...)` -> `Monitor.Update(n)` after the read.
            this.read.update(filled);
        }
        r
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
        let n = ready!(this.write.poll_limit(cx, data.len()));
        let r = Pin::new(&mut this.inner).poll_write(cx, &data[..n]);
        if let Poll::Ready(Ok(w)) = r {
            // `w.IO(...)` -> `Monitor.Update(n)` after the write.
            this.write.update(w);
        }
        r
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

    #[tokio::test(start_paused = true)]
    async fn below_ten_bytes_per_sec_floors_at_one_byte_per_sample() {
        // `Monitor.Limit`: `round(1 * 0.1) = 0 -> 1` byte per 100ms sample, so
        // a configured 1 B/s behaves as 10 B/s.
        let (a, mut b) = tokio::io::duplex(64);
        let mut w = Throttled::new(a, 1);
        let start = Instant::now();
        w.write_all(b"abc").await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(200));
        drop(w);
        let mut got = Vec::new();
        b.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"abc");
    }

    #[tokio::test(start_paused = true)]
    async fn sample_budget_is_rate_times_100ms() {
        // 250 B/s -> round(25) = 25 bytes per sample: 100 bytes = 4 samples.
        let (a, _b) = tokio::io::duplex(1024);
        let mut w = Throttled::new(a, 250);
        let start = Instant::now();
        w.write_all(&[0u8; 100]).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(300));
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_read_waiting_for_tokens_cancels_cleanly() {
        let (mut a, b) = tokio::io::duplex(64);
        a.write_all(b"ab").await.unwrap();
        let mut r = Throttled::new(b, 1);
        let mut one = [0u8; 1];
        r.read_exact(&mut one).await.unwrap(); // burst token
        let waited = tokio::time::timeout(Duration::from_millis(50), r.read_exact(&mut one)).await;
        assert!(waited.is_err(), "second read must be waiting for a token");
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
