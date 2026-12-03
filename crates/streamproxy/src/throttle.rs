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
//! `flowrate` is a Go library with no Rust equivalent; this is a token bucket
//! with the same observable contract (steady-state rate = limit, short bursts
//! of up to 100 ms worth of bytes, the flowrate sample window).

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{ready, Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};

/// `capabilities.PerConnectionBandwidthLimitBytesPerSec` (0 = unlimited).
static MAX_BYTES_PER_SEC: AtomicU64 = AtomicU64::new(0);

/// Set the process-wide per-connection limit (`--max-connection-bytes-per-sec`).
pub fn set_max_bytes_per_sec(limit: u64) {
    MAX_BYTES_PER_SEC.store(limit, Ordering::Relaxed);
}

/// The process-wide per-connection limit; 0 means unlimited.
pub fn max_bytes_per_sec() -> u64 {
    MAX_BYTES_PER_SEC.load(Ordering::Relaxed)
}

struct Bucket {
    rate: f64,
    capacity: f64,
    tokens: f64,
    last: Instant,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl Bucket {
    fn new(rate: u64) -> Self {
        let rate = rate as f64;
        // flowrate's sample window is 100ms; never below one byte.
        let capacity = (rate / 10.0).max(1.0);
        Bucket {
            rate,
            capacity,
            tokens: capacity,
            last: Instant::now(),
            sleep: None,
        }
    }

    /// Grant between 1 and `want` bytes, or wait until at least one is available.
    fn poll_acquire(&mut self, cx: &mut Context<'_>, want: usize) -> Poll<usize> {
        loop {
            if let Some(s) = self.sleep.as_mut() {
                ready!(s.as_mut().poll(cx));
                self.sleep = None;
            }
            let now = Instant::now();
            self.tokens =
                (self.tokens + (now - self.last).as_secs_f64() * self.rate).min(self.capacity);
            self.last = now;
            if self.tokens >= 1.0 {
                let n = (self.tokens.floor() as usize).min(want).max(1);
                self.tokens -= n as f64;
                return Poll::Ready(n);
            }
            let wait = (1.0 - self.tokens) / self.rate;
            self.sleep = Some(Box::pin(tokio::time::sleep(Duration::from_secs_f64(wait))));
        }
    }

    fn refund(&mut self, n: usize) {
        self.tokens = (self.tokens + n as f64).min(self.capacity);
    }
}

/// `flowrate.NewReader` + `flowrate.NewWriter` over one connection: reads and
/// writes are limited independently, each to the same rate.
pub struct Throttled<T> {
    inner: T,
    read: Bucket,
    write: Bucket,
}

impl<T> Throttled<T> {
    pub fn new(inner: T, bytes_per_sec: u64) -> Self {
        let bytes_per_sec = bytes_per_sec.max(1);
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
}
