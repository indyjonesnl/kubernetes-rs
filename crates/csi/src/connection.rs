//! Connection defaults of kubernetes-csi/csi-lib-utils `connection/connection.go`.
//!
//! Ported from `Connect`/`connect`:
//! - `WithTimeout(30s)` default: [`DEFAULT_CONNECT_TIMEOUT`];
//! - `backoff.DefaultConfig` with `MaxDelay = time.Second` ("Retry every second
//!   after failure"): [`backoff_delay`];
//! - the unix-socket `WithContextDialer` state machine (`haveConnected`,
//!   `lostConnection`, `reconnect`) and the `OnConnectionLoss` option:
//!   [`UnixDialer`] / [`ConnectOptions::on_connection_loss`];
//! - `ExitOnConnectionLoss`: [`exit_on_connection_loss`].
//!
//! Deviations: grpc-go's 20% backoff jitter is omitted (with base == max ==
//! 1s the delay is a constant 1s +/- 20%); a connect address that is not a
//! unix socket is not supported (the CSI client only dials unix sockets), so
//! the "OnConnectionLoss callback only supported for unix:// addresses" error
//! has no counterpart; gRPC message logging, metrics and OTel interceptors are
//! handled elsewhere (see [`crate::metrics`]).

use crate::normalize_endpoint;
use hyper_util::rt::TokioIo;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

/// `Connect` prepends `WithTimeout(time.Second * 30)`.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// `bc.MaxDelay = time.Second`.
pub const MAX_BACKOFF_DELAY: Duration = Duration::from_secs(1);

/// `terminationLogPath`.
pub const TERMINATION_LOG_PATH: &str = "/dev/termination-log";

/// Message `ExitOnConnectionLoss` writes (`terminationMsg`).
pub const TERMINATION_MESSAGE: &str = "Lost connection to CSI driver, exiting";

/// Callback of `OnConnectionLoss`: returns whether to reconnect.
pub type ConnectionLossCallback = Arc<dyn Fn() -> bool + Send + Sync>;

/// grpc-go `backoff.Config.Backoff(retries)` with `BaseDelay = 1s`,
/// `Multiplier = 1.6` (`backoff.DefaultConfig`) and `MaxDelay` as given, minus
/// jitter.
pub fn backoff_delay(retries: u32, max_delay: Duration) -> Duration {
    let base = Duration::from_secs(1).as_secs_f64();
    let max = max_delay.as_secs_f64();
    let mut backoff = base;
    let mut n = retries;
    while backoff < max && n > 0 {
        backoff *= 1.6;
        n -= 1;
    }
    Duration::from_secs_f64(backoff.min(max))
}

/// Options of `Connect` (`Option` funcs).
#[derive(Clone)]
pub struct ConnectOptions {
    /// `WithTimeout`; `None` (Go: `timeout <= 0`) waits without bound.
    pub timeout: Option<Duration>,
    /// `OnConnectionLoss`.
    pub on_connection_loss: Option<ConnectionLossCallback>,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            timeout: Some(DEFAULT_CONNECT_TIMEOUT),
            on_connection_loss: None,
        }
    }
}

impl ConnectOptions {
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// `OnConnectionLoss(reconnect)`.
    pub fn on_connection_loss(mut self, reconnect: ConnectionLossCallback) -> Self {
        self.on_connection_loss = Some(reconnect);
        self
    }
}

/// `ExitOnConnectionLoss`: a callback that writes [`TERMINATION_MESSAGE`] to
/// `termination_log` and exits with status 1.
pub fn exit_on_connection_loss() -> ConnectionLossCallback {
    exit_on_connection_loss_with(PathBuf::from(TERMINATION_LOG_PATH), || {
        std::process::exit(1)
    })
}

/// [`exit_on_connection_loss`] with the termination log path and the exit
/// function injectable. `exit` returning makes the callback answer `false`
/// ("Not reached" in Go).
pub fn exit_on_connection_loss_with(
    termination_log: PathBuf,
    exit: impl Fn() + Send + Sync + 'static,
) -> ConnectionLossCallback {
    Arc::new(move || {
        if let Err(e) = std::fs::write(&termination_log, TERMINATION_MESSAGE) {
            tracing::error!(
                error = %e,
                path = %termination_log.display(),
                "Failed to write a message to the termination logfile"
            );
        }
        tracing::error!("{TERMINATION_MESSAGE}");
        exit();
        false
    })
}

#[derive(Default)]
struct DialState {
    have_connected: bool,
    lost_connection: bool,
    /// Starts `true` (`reconnect := true`).
    reconnect: Option<bool>,
}

/// The unix-socket dialer of `connect` (`grpc.WithContextDialer`), holding the
/// `haveConnected` / `lostConnection` / `reconnect` state shared by every
/// (re)connection of one logical connection.
pub struct UnixDialer {
    path: PathBuf,
    on_connection_loss: Option<ConnectionLossCallback>,
    state: Mutex<DialState>,
}

impl UnixDialer {
    pub fn new(path: &Path, on_connection_loss: Option<ConnectionLossCallback>) -> Self {
        Self {
            path: normalize_endpoint(path),
            on_connection_loss,
            state: Mutex::new(DialState::default()),
        }
    }

    /// One dial attempt, as the Go dialer body.
    pub async fn dial(&self) -> std::io::Result<tokio::net::UnixStream> {
        // Decide under the lock, call the user callback outside of it.
        let first_loss = {
            let mut st = self.state.lock().unwrap();
            if st.have_connected && !st.lost_connection {
                st.lost_connection = true;
                true
            } else {
                false
            }
        };
        if first_loss {
            // "We have detected a loss of connection for the first time."
            tracing::error!(address = %self.path.display(), "Lost connection");
            if let Some(cb) = &self.on_connection_loss {
                let reconnect = cb();
                self.state.lock().unwrap().reconnect = Some(reconnect);
            }
        }
        if self.state.lock().unwrap().reconnect == Some(false) {
            return Err(std::io::Error::other(
                "connection lost, reconnecting disabled",
            ));
        }
        let stream = tokio::net::UnixStream::connect(&self.path).await?;
        // "Connection reestablished."
        let mut st = self.state.lock().unwrap();
        st.have_connected = true;
        st.lost_connection = false;
        Ok(stream)
    }

    /// A lazily-connecting channel whose every (re)connect goes through
    /// [`UnixDialer::dial`].
    pub fn lazy_channel(self: &Arc<Self>) -> Result<Channel, tonic::transport::Error> {
        Ok(Self::endpoint()?.connect_with_connector_lazy(self.connector()))
    }

    fn endpoint() -> Result<Endpoint, tonic::transport::Error> {
        Endpoint::try_from("http://[::]:50051")
    }

    fn connector(
        self: &Arc<Self>,
    ) -> impl tower::Service<
        Uri,
        Response = TokioIo<tokio::net::UnixStream>,
        Error = std::io::Error,
        Future = impl std::future::Future<Output = std::io::Result<TokioIo<tokio::net::UnixStream>>>
                     + Send,
    > + Clone {
        let this = self.clone();
        service_fn(move |_: Uri| {
            let this = this.clone();
            async move { Ok::<_, std::io::Error>(TokioIo::new(this.dial().await?)) }
        })
    }
}

/// Error of [`connect`].
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("invalid CSI endpoint: {0}")]
    InvalidEndpoint(String),
    #[error("timed out connecting to {path} after {timeout:?}: {last}")]
    Timeout {
        path: String,
        timeout: Duration,
        last: String,
    },
}

/// Port of `Connect`/`connect` for a unix socket: block until a connection to
/// `path` is established, retrying every [`MAX_BACKOFF_DELAY`] (`WithBlock` +
/// `WithConnectParams`), failing once `options.timeout` elapses. The returned
/// channel redials through the same [`UnixDialer`], so `OnConnectionLoss` fires
/// once on the first loss and a `false` answer fails every later call with
/// `Unavailable`.
pub async fn connect(path: &Path, options: ConnectOptions) -> Result<Channel, ConnectError> {
    let dialer = Arc::new(UnixDialer::new(path, options.on_connection_loss.clone()));
    let endpoint =
        UnixDialer::endpoint().map_err(|e| ConnectError::InvalidEndpoint(e.to_string()))?;
    let attempt = async {
        let mut retries = 0u32;
        loop {
            match endpoint.connect_with_connector(dialer.connector()).await {
                Ok(ch) => return Ok(ch),
                Err(e) => {
                    tracing::info!(address = %dialer.path.display(), error = %e, "Still connecting");
                    tokio::time::sleep(backoff_delay(retries, MAX_BACKOFF_DELAY)).await;
                    retries = retries.saturating_add(1);
                }
            }
        }
    };
    match options.timeout {
        None => attempt.await,
        Some(t) => tokio::time::timeout(t, attempt).await.unwrap_or_else(|_| {
            Err(ConnectError::Timeout {
                path: dialer.path.display().to_string(),
                timeout: t,
                last: "context deadline exceeded".into(),
            })
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::identity_client::IdentityClient;
    use crate::proto::identity_server::{Identity, IdentityServer};
    use crate::proto::{
        GetPluginCapabilitiesRequest, GetPluginCapabilitiesResponse, GetPluginInfoRequest,
        GetPluginInfoResponse, ProbeRequest, ProbeResponse,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::oneshot;

    struct Fake;

    #[tonic::async_trait]
    impl Identity for Fake {
        async fn get_plugin_info(
            &self,
            _: tonic::Request<GetPluginInfoRequest>,
        ) -> Result<tonic::Response<GetPluginInfoResponse>, tonic::Status> {
            Ok(tonic::Response::new(GetPluginInfoResponse::default()))
        }
        async fn get_plugin_capabilities(
            &self,
            _: tonic::Request<GetPluginCapabilitiesRequest>,
        ) -> Result<tonic::Response<GetPluginCapabilitiesResponse>, tonic::Status> {
            Ok(tonic::Response::new(
                GetPluginCapabilitiesResponse::default(),
            ))
        }
        async fn probe(
            &self,
            _: tonic::Request<ProbeRequest>,
        ) -> Result<tonic::Response<ProbeResponse>, tonic::Status> {
            Ok(tonic::Response::new(ProbeResponse::default()))
        }
    }

    /// `startServer`: serve on `sock` until the returned sender fires.
    fn start_server(sock: &Path) -> oneshot::Sender<()> {
        let listener = tokio::net::UnixListener::bind(sock).unwrap();
        let incoming = tokio_stream::wrappers::UnixListenerStream::new(listener);
        let (tx, rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(IdentityServer::new(Fake))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = rx.await;
                })
                .await;
        });
        tx
    }

    async fn probe(ch: &Channel) -> Result<(), tonic::Status> {
        IdentityClient::new(ch.clone())
            .probe(ProbeRequest {})
            .await
            .map(|_| ())
    }

    /// Stop the server and wait until its socket refuses connections.
    async fn stop(tx: oneshot::Sender<()>, sock: &Path) {
        let _ = tx.send(());
        for _ in 0..100 {
            if tokio::net::UnixStream::connect(sock).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("server did not stop");
    }

    #[test]
    fn defaults_match_connect() {
        assert_eq!(DEFAULT_CONNECT_TIMEOUT, Duration::from_secs(30));
        assert_eq!(
            ConnectOptions::default().timeout,
            Some(Duration::from_secs(30))
        );
        // base 1s, max 1s: every retry waits one second.
        for retries in 0..5 {
            assert_eq!(backoff_delay(retries, MAX_BACKOFF_DELAY), MAX_BACKOFF_DELAY);
        }
        // grpc-go default MaxDelay (120s) grows by 1.6x.
        assert_eq!(
            backoff_delay(1, Duration::from_secs(120)),
            Duration::from_secs_f64(1.6)
        );
    }

    /// TestConnectUnix: `unix://` and bare paths both connect.
    #[tokio::test]
    async fn connect_unix_scheme_and_path() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("csi.sock");
        let _srv = start_server(&sock);
        let ch = connect(&sock, ConnectOptions::default()).await.unwrap();
        probe(&ch).await.unwrap();
        let url = PathBuf::from(format!("unix://{}", sock.display()));
        let ch = connect(&url, ConnectOptions::default()).await.unwrap();
        probe(&ch).await.unwrap();
    }

    /// TestTimeout: no server -> error after the timeout.
    #[tokio::test(start_paused = true)]
    async fn connect_times_out_without_server() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("no-such.sock");
        let start = tokio::time::Instant::now();
        let err = connect(
            &sock,
            ConnectOptions::default().with_timeout(Some(Duration::from_secs(5))),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ConnectError::Timeout { .. }), "{err}");
        assert_eq!(start.elapsed(), Duration::from_secs(5));
    }

    /// TestWaitForServer: connect returns shortly after the server appears.
    #[tokio::test(start_paused = true)]
    async fn connect_waits_for_server() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("csi.sock");
        let s2 = sock.clone();
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let _ = tx.send(start_server(&s2));
        });
        let ch = connect(&sock, ConnectOptions::default()).await.unwrap();
        let _srv = rx.await.unwrap();
        probe(&ch).await.unwrap();
    }

    /// TestReconnect: default is to reconnect once the server returns.
    #[tokio::test]
    async fn reconnects_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("csi.sock");
        let srv = start_server(&sock);
        let ch = connect(&sock, ConnectOptions::default()).await.unwrap();
        probe(&ch).await.unwrap();

        stop(srv, &sock).await;
        let err = probe(&ch).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);

        std::fs::remove_file(&sock).ok();
        let _srv = start_server(&sock);
        let mut ok = false;
        for _ in 0..50 {
            if probe(&ch).await.is_ok() {
                ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(ok, "channel did not reconnect");
    }

    /// TestDisconnect: callback answers false -> Unavailable forever, called once.
    #[tokio::test]
    async fn disconnect_when_callback_declines() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("csi.sock");
        let srv = start_server(&sock);
        let count = Arc::new(AtomicUsize::new(0));
        let c = count.clone();
        let opts = ConnectOptions::default().on_connection_loss(Arc::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            false
        }));
        let ch = connect(&sock, opts).await.unwrap();
        probe(&ch).await.unwrap();

        stop(srv, &sock).await;
        assert_eq!(
            probe(&ch).await.unwrap_err().code(),
            tonic::Code::Unavailable
        );

        std::fs::remove_file(&sock).ok();
        let _srv = start_server(&sock);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            probe(&ch).await.unwrap_err().code(),
            tonic::Code::Unavailable,
            "connection still lost"
        );
        assert_eq!(count.load(Ordering::SeqCst), 1, "callback called once");
    }

    /// TestExplicitReconnect: callback answers true -> reconnects, called once.
    #[tokio::test]
    async fn explicit_reconnect_when_callback_agrees() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("csi.sock");
        let srv = start_server(&sock);
        let count = Arc::new(AtomicUsize::new(0));
        let c = count.clone();
        let opts = ConnectOptions::default().on_connection_loss(Arc::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            true
        }));
        let ch = connect(&sock, opts).await.unwrap();
        probe(&ch).await.unwrap();

        stop(srv, &sock).await;
        assert_eq!(
            probe(&ch).await.unwrap_err().code(),
            tonic::Code::Unavailable
        );

        std::fs::remove_file(&sock).ok();
        let _srv = start_server(&sock);
        let mut ok = false;
        for _ in 0..50 {
            if probe(&ch).await.is_ok() {
                ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(ok, "channel did not reconnect");
        assert_eq!(count.load(Ordering::SeqCst), 1, "callback called once");
    }

    #[test]
    fn exit_on_connection_loss_writes_termination_message_and_exits() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("termination-log");
        let exited = Arc::new(AtomicUsize::new(0));
        let e = exited.clone();
        let cb = exit_on_connection_loss_with(log.clone(), move || {
            e.fetch_add(1, Ordering::SeqCst);
        });
        assert!(!cb());
        assert_eq!(exited.load(Ordering::SeqCst), 1);
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "Lost connection to CSI driver, exiting"
        );
    }
}
