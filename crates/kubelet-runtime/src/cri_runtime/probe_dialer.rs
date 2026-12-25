//! `probe.ProbeDialer` (pkg/probe/dialer_others.go): every HTTP, TCP and gRPC
//! prober connection has `SO_LINGER` of 1 second, so that a probed port is not
//! left in TIME-WAIT for a minute (https://issues.k8s.io/89898). Not 0, which
//! would discard pending data and reset the connection.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpStream, ToSocketAddrs};

const LINGER: Duration = Duration::from_secs(1);

/// A prober's TCP connection. Linux's `close` waits out `SO_LINGER` even on a
/// non-blocking socket, so the socket is closed off the runtime's workers.
pub struct ProbeStream(Option<TcpStream>);

/// Dial `addr` as `ProbeDialer` does.
pub async fn dial(addr: impl ToSocketAddrs) -> io::Result<ProbeStream> {
    let stream = TcpStream::connect(addr).await?;
    // Go's dialer turns Nagle off on every TCP connection.
    let _ = stream.set_nodelay(true);
    // As upstream, a socket that refuses the option is still probed.
    let _ = socket2::SockRef::from(&stream).set_linger(Some(LINGER));
    Ok(ProbeStream(Some(stream)))
}

impl ProbeStream {
    /// The socket, for its options and addresses.
    pub fn socket(&self) -> socket2::SockRef<'_> {
        socket2::SockRef::from(self.stream())
    }

    fn stream(&self) -> &TcpStream {
        self.0.as_ref().expect("taken only in drop")
    }

    fn pin(&mut self) -> Pin<&mut TcpStream> {
        Pin::new(self.0.as_mut().expect("taken only in drop"))
    }
}

impl Drop for ProbeStream {
    fn drop(&mut self) {
        let Some(Ok(stream)) = self.0.take().map(TcpStream::into_std) else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || drop(stream))),
            Err(_) => drop(stream),
        }
    }
}

impl AsyncRead for ProbeStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.pin().poll_read(cx, buf)
    }
}

impl AsyncWrite for ProbeStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.pin().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.pin().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream().is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.pin().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.pin().poll_shutdown(cx)
    }
}
