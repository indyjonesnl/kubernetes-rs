/// WebSocket streaming support for kubectl
///
/// Implements the Kubernetes streaming protocol for exec, attach, and port-forward
use crate::commands::port_forward::ListenAddress;
use crate::term;
use anyhow::{anyhow, Result};
use bytes::Bytes;
use futures::stream::FuturesUnordered;
use futures::{SinkExt, StreamExt};
use kubernetes_rs_client::http::ApiClient;
use socket2::{Domain, Protocol, Socket, Type};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::{tungstenite::Message, WebSocketStream};

/// `remotecommand.StreamProtocolV5Name`
/// (`apimachinery/pkg/util/remotecommand/constants.go`): `NewWebSocketExecutor`
/// requests only v5 (`client-go/tools/remotecommand/websocket.go`).
pub const STREAM_PROTOCOL_V5: &str = "v5.channel.k8s.io";
/// `remotecommand.StreamProtocolV4Name`: adds the error channel with exit codes.
pub const STREAM_PROTOCOL_V4: &str = "v4.channel.k8s.io";
/// `v4BinaryWebsocketProtocol` of the runtime's websocket port-forward
/// (kubelet/pkg/cri/streaming/portforward/websocket.go).
pub const PORT_FORWARD_PROTOCOL_V4: &str = "v4.channel.k8s.io";
/// `dataChannel` of the single requested port; `errorChannel` is 1.
const PORT_FORWARD_DATA: u8 = 0;
/// `remotecommand.StreamClose`: a frame `[255, stream id]` closes one stream (v5).
const STREAM_CLOSE: u8 = 255;

/// `pingPeriod` and `pingReadDeadline` (`remotecommand/websocket.go`): a ping
/// every 5s, and a read that sees nothing for 12 pings + 1s is a timeout.
/// `writeDeadline` (`remotecommand/websocket.go:41`): set before every stream
/// write (`stream.Write`, :379).
const WRITE_DEADLINE: Duration = Duration::from_secs(60);
const PING_PERIOD: Duration = Duration::from_secs(5);
const PING_READ_DEADLINE: Duration = Duration::from_secs(5 * 12 + 1);

/// The remote command ended with a non-zero exit status
/// (`exec.CodeExitError{Err: "command terminated with exit code N", Code: N}`,
/// `remotecommand/v4.go` `errorDecoderV4.decode`). `kubectl` prints the message
/// and exits with `0` (`cmdutil.checkErr`, `util/helpers.go:208`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteCommandExit(pub i32);

impl std::fmt::Display for RemoteCommandExit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "command terminated with exit code {}", self.0)
    }
}

impl std::error::Error for RemoteCommandExit {}

/// `httpstream.UpgradeFailureError` (`apimachinery/pkg/util/httpstream/httpstream.go`):
/// the server did not (or would not) switch to the websocket protocol. A
/// `FallbackExecutor` falls back to SPDY on it (`IsUpgradeFailure`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpgradeFailureError {
    pub cause: String,
}

impl std::fmt::Display for UpgradeFailureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unable to upgrade connection: {}", self.cause)
    }
}

impl std::error::Error for UpgradeFailureError {}

/// `httpstream.IsUpgradeFailure`.
pub fn is_upgrade_failure(err: &anyhow::Error) -> bool {
    err.downcast_ref::<UpgradeFailureError>().is_some()
}

/// `httpstream.IsHTTPSProxyError` (httpstream.go:121).
pub fn is_https_proxy_error(err: &anyhow::Error) -> bool {
    format!("{err:#}").contains("proxy: unknown scheme: https")
}

/// The `shouldFallback` of `kubectl`'s `createExecutor`
/// (`kubectl/pkg/cmd/exec/exec.go:158`, `attach/attach.go:188`). Nothing calls
/// it yet: the SPDY executor, `NewFallbackExecutor` and the
/// `KUBECTL_REMOTE_COMMAND_WEBSOCKETS` gate are #5774.
pub fn should_fall_back_to_spdy(err: &anyhow::Error) -> bool {
    is_upgrade_failure(err) || is_https_proxy_error(err)
}

/// A websocket carried over the REST client's own upgraded connection.
pub type ClientWebSocket = WebSocketStream<reqwest::Upgraded>;

/// Open a websocket to `path` (a path and query) through `client` and return it
/// with the subprotocol the server selected, which is always one of `protocols`.
///
/// `RoundTrip` (`client-go/transport/websocket/roundtripper.go`): the handshake
/// is checked (`101`, `Sec-WebSocket-Accept`), and any other answer becomes an
/// `UpgradeFailureError` ("unable to upgrade connection: ...") carrying the
/// server's `Status` message when the body is one.
pub async fn connect(
    client: &ApiClient,
    path: &str,
    protocols: &[&str],
) -> Result<(ClientWebSocket, String)> {
    let key = tokio_tungstenite::tungstenite::handshake::client::generate_key();
    let resp = client
        .websocket_upgrade_request(path, &key, protocols)
        .await?;
    if resp.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
        return Err(upgrade_failure(resp).await);
    }
    let accept = resp
        .headers()
        .get("Sec-WebSocket-Accept")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if accept != tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes()) {
        return Err(UpgradeFailureError {
            cause: "websocket: bad handshake: invalid Sec-WebSocket-Accept".into(),
        }
        .into());
    }
    let protocol = resp
        .headers()
        .get("Sec-WebSocket-Protocol")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    // "Ensure we got back a protocol we understand" (roundtripper.go): an empty
    // or unrequested selection closes the connection (dropping the response
    // closes it before the upgrade) and is an `UpgradeFailureError`.
    if !protocols.contains(&protocol.as_str()) {
        return Err(UpgradeFailureError {
            cause: format!("invalid protocol, expected one of {protocols:?}, got {protocol:?}"),
        }
        .into());
    }
    let upgraded = resp
        .upgrade()
        .await
        .map_err(|e| anyhow!("unable to upgrade connection: {e}"))?;
    let ws = WebSocketStream::from_raw_socket(upgraded, Role::Client, None).await;
    Ok((ws, protocol))
}

/// `RoundTrip`'s `ErrBadHandshake` branch: `websocket: bad handshake (<status>)`,
/// replaced by the `metav1.Status` message when the body decodes as one, else
/// followed by the trimmed body (at most 64 KiB read).
async fn upgrade_failure(resp: reqwest::Response) -> anyhow::Error {
    let mut cause = format!("websocket: bad handshake ({})", resp.status());
    match resp.bytes().await {
        Err(_) => cause.push_str(": unable to read error from server response"),
        Ok(body) => {
            let body = &body[..body.len().min(64 * 1024)];
            let text = String::from_utf8_lossy(body);
            let text = text.trim();
            if !text.is_empty() {
                match serde_json::from_str::<serde_json::Value>(text) {
                    Ok(v) if v.get("kind").and_then(|k| k.as_str()) == Some("Status") => {
                        cause = v
                            .get("message")
                            .and_then(|m| m.as_str())
                            .unwrap_or_default()
                            .to_string();
                    }
                    _ => cause = format!("{cause}: {text}"),
                }
            }
        }
    }
    UpgradeFailureError { cause }.into()
}

/// `errorDecoderV4.decode` (`remotecommand/v4.go`): the error channel carries a
/// `metav1.Status`. Success is `Ok`, a `NonZeroExitCode` failure becomes
/// [`RemoteCommandExit`], any other failure its message.
pub fn decode_error_stream(message: &[u8]) -> Result<()> {
    let status: serde_json::Value = serde_json::from_slice(message).map_err(|e| {
        anyhow!(
            "error stream protocol error: {e} in {:?}",
            String::from_utf8_lossy(message)
        )
    })?;
    let text = |v: &serde_json::Value, k: &str| {
        v.get(k)
            .and_then(|x| x.as_str())
            .unwrap_or_default()
            .to_string()
    };
    match text(&status, "status").as_str() {
        "Success" => return Ok(()),
        "Failure" => {
            if text(&status, "reason") == "NonZeroExitCode" {
                let Some(details) = status.get("details").filter(|d| !d.is_null()) else {
                    return Err(anyhow!("error stream protocol error: details must be set"));
                };
                let causes = details
                    .get("causes")
                    .and_then(|c| c.as_array())
                    .cloned()
                    .unwrap_or_default();
                for c in &causes {
                    if text(c, "reason") != "ExitCode" {
                        continue;
                    }
                    let value = text(c, "message");
                    // `strconv.ParseUint(c.Message, 10, 8)`
                    return match value.parse::<u8>() {
                        Ok(code) => Err(RemoteCommandExit(i32::from(code)).into()),
                        Err(_) => Err(anyhow!(
                            "error stream protocol error: invalid exit code value {value:?}"
                        )),
                    };
                }
                return Err(anyhow!(
                    "error stream protocol error: no ExitCode cause given"
                ));
            }
        }
        _ => return Err(anyhow!("error stream protocol error: unknown error")),
    }
    Err(anyhow!(text(&status, "message")))
}

/// Kubernetes streaming protocol channels
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamChannel {
    Stdin = 0,
    Stdout = 1,
    Stderr = 2,
    Error = 3,
    Resize = 4,
}

impl StreamChannel {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Stdin),
            1 => Some(Self::Stdout),
            2 => Some(Self::Stderr),
            3 => Some(Self::Error),
            4 => Some(Self::Resize),
            _ => None,
        }
    }
}

/// A message in the Kubernetes streaming protocol
#[derive(Debug, Clone)]
pub struct StreamMessage {
    pub channel: StreamChannel,
    pub data: Bytes,
}

impl StreamMessage {
    pub fn new(channel: StreamChannel, data: impl Into<Bytes>) -> Self {
        Self {
            channel,
            data: data.into(),
        }
    }

    pub fn stdin(data: impl Into<Bytes>) -> Self {
        Self::new(StreamChannel::Stdin, data)
    }

    pub fn decode(data: &[u8]) -> Result<Self> {
        if data.is_empty() {
            return Err(anyhow!("Empty message"));
        }

        let channel = StreamChannel::from_u8(data[0])
            .ok_or_else(|| anyhow!("Invalid channel: {}", data[0]))?;

        let payload = if data.len() > 1 {
            Bytes::copy_from_slice(&data[1..])
        } else {
            Bytes::new()
        };

        Ok(Self {
            channel,
            data: payload,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(1 + self.data.len());
        buf.push(self.channel as u8);
        buf.extend_from_slice(&self.data);
        buf
    }
}

/// Heartbeat timings (`heartbeatPeriod`, `heartbeatDeadline` of
/// `wsStreamExecutor`, `remotecommand/websocket.go`).
#[derive(Debug, Clone, Copy)]
pub struct Heartbeat {
    pub period: Duration,
    pub deadline: Duration,
    /// `writeDeadline`: a stream write that does not complete in this time is
    /// an i/o timeout.
    pub write_deadline: Duration,
}

impl Default for Heartbeat {
    fn default() -> Self {
        Self {
            period: PING_PERIOD,
            deadline: PING_READ_DEADLINE,
            write_deadline: WRITE_DEADLINE,
        }
    }
}

/// Aborts its tasks when dropped, so the heartbeat, stdin and writer tasks end
/// on every exit path (error, early return, cancellation).
struct AbortOnDrop(Vec<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for t in &self.0 {
            t.abort();
        }
    }
}

/// Execute a command in a pod with WebSocket streaming on the process's own
/// stdin, stdout and stderr. See [`exec_stream_io`].
///
/// Not done here: raw terminal mode and resize events for `-t`
/// (`_tty_enabled`), and the SPDY fallback (#5690).
pub async fn exec_stream(
    client: &ApiClient,
    path: &str,
    stdin_enabled: bool,
    tty_enabled: bool,
) -> Result<()> {
    terminal_stream(client, path, stdin_enabled, tty_enabled, false).await
}

/// As [`exec_stream`], for `attach`: with a TTY the size goes out one larger
/// first and then as it is, so the running program redraws
/// (`AttachOptions.Run`, attach.go).
pub async fn attach_stream(
    client: &ApiClient,
    path: &str,
    stdin_enabled: bool,
    tty_enabled: bool,
) -> Result<()> {
    terminal_stream(client, path, stdin_enabled, tty_enabled, true).await
}

/// `term.TTY.Safe` around the stream: with `-i -t` on a terminal it is raw for
/// the length of the session and its size changes go to the container.
async fn terminal_stream(
    client: &ApiClient,
    path: &str,
    stdin_enabled: bool,
    tty_enabled: bool,
    nudge_size: bool,
) -> Result<()> {
    let mut raw = if stdin_enabled && tty_enabled {
        term::Raw::enter(nudge_size)?
    } else {
        None
    };
    stream(
        client,
        path,
        stdin_enabled.then(term::stdin),
        tokio::io::stdout(),
        tokio::io::stderr(),
        Heartbeat::default(),
        raw.as_mut().and_then(|raw| raw.sizes.take()),
    )
    .await
}

/// Execute a command in a pod with WebSocket streaming.
///
/// `path` is the exec/attach path and query. Ported from
/// `wsStreamExecutor.StreamWithContext`, `readDemuxLoop`, `heartbeat` and
/// `streamProtocolV4.stream` (`client-go/tools/remotecommand/{websocket,v4}.go`):
/// the connection is opened through `client` (CA, client certificate and
/// `Authorization` header); a ping goes out every `period`; the read deadline
/// starts at `deadline` and only a pong pushes it forward (the pong handler,
/// `newHeartbeat`), data frames do not; stdin EOF sends the v5 CLOSE frame
/// instead of dropping the connection; and the error channel is read to the
/// end and decoded once (`watchErrorStream`), so a non-zero exit becomes
/// [`RemoteCommandExit`].
pub async fn exec_stream_io<I, O, E>(
    client: &ApiClient,
    path: &str,
    stdin: Option<I>,
    stdout: O,
    stderr: E,
    heartbeat: Heartbeat,
) -> Result<()>
where
    I: tokio::io::AsyncRead + Send + Unpin + 'static,
    O: tokio::io::AsyncWrite + Unpin,
    E: tokio::io::AsyncWrite + Unpin,
{
    stream(client, path, stdin, stdout, stderr, heartbeat, None).await
}

async fn stream<I, O, E>(
    client: &ApiClient,
    path: &str,
    stdin: Option<I>,
    mut stdout: O,
    mut stderr: E,
    heartbeat: Heartbeat,
    sizes: Option<tokio::sync::mpsc::Receiver<term::TerminalSize>>,
) -> Result<()>
where
    I: tokio::io::AsyncRead + Send + Unpin + 'static,
    O: tokio::io::AsyncWrite + Unpin,
    E: tokio::io::AsyncWrite + Unpin,
{
    let (ws_stream, protocol) = connect(client, path, &[STREAM_PROTOCOL_V5]).await?;
    let (mut write, mut read) = ws_stream.split();

    // One task owns the sink. Stream writes come through a bounded queue, so a
    // peer that stops reading stalls stdin (upstream's `io.Copy` into
    // `stream.Write` blocks the same way) instead of growing memory, and each
    // write has the `writeDeadline`. Pings have their own queue so queued stdin
    // data cannot sit in front of them. A timed-out write fails the session.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Message>(1);
    let (ping_tx, mut ping_rx) = tokio::sync::mpsc::channel::<Message>(1);
    let (fail_tx, mut fail_rx) = tokio::sync::oneshot::channel::<anyhow::Error>();
    let write_deadline = heartbeat.write_deadline;
    let writer = tokio::spawn(async move {
        // The writer runs until the pings stop (the session ended): stdin
        // finishing only closes the data queue, not the connection.
        let mut data_open = true;
        loop {
            let msg = tokio::select! {
                biased;
                m = ping_rx.recv() => match m {
                    Some(m) => m,
                    None => break,
                },
                m = rx.recv(), if data_open => match m {
                    Some(m) => m,
                    None => {
                        data_open = false;
                        continue;
                    }
                },
            };
            match tokio::time::timeout(write_deadline, write.send(msg)).await {
                Ok(Ok(())) => {}
                // The connection is gone: the read side reports how it ended.
                Ok(Err(_)) => break,
                Err(_) => {
                    let _ = fail_tx.send(anyhow!(
                        "write: i/o timeout (no write completed in {write_deadline:?})"
                    ));
                    return;
                }
            }
        }
        let _ = write.close().await;
    });
    let mut tasks = AbortOnDrop(vec![writer]);

    // `heartbeat.start()`: a ping every `period`.
    tasks.0.push(tokio::spawn(async move {
        let mut tick = tokio::time::interval(heartbeat.period);
        tick.tick().await;
        loop {
            tick.tick().await;
            if ping_tx.send(Message::Ping(Vec::new())).await.is_err() {
                break;
            }
        }
    }));

    // `handleResizes` (v3.go): one JSON `TerminalSize` per message.
    if let Some(mut sizes) = sizes {
        let tx = tx.clone();
        tasks.0.push(tokio::spawn(async move {
            while let Some(size) = sizes.recv().await {
                let mut frame = vec![StreamChannel::Resize as u8];
                if serde_json::to_writer(&mut frame, &size).is_err() {
                    break;
                }
                frame.push(b'\n');
                if tx.send(Message::Binary(frame)).await.is_err() {
                    break;
                }
            }
        }));
    }

    // `copyStdin`: stdin EOF closes only the stdin stream (v5 CLOSE signal) and
    // the command keeps running until the server ends the session.
    if let Some(mut stdin) = stdin {
        let tx = tx.clone();
        let v5 = protocol == STREAM_PROTOCOL_V5;
        tasks.0.push(tokio::spawn(async move {
            let mut buf = vec![0u8; 8192];
            loop {
                match stdin.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        let frame = StreamMessage::stdin(buf[..n].to_vec()).encode();
                        if tx.send(Message::Binary(frame)).await.is_err() {
                            return;
                        }
                    }
                    Err(e) => {
                        eprintln!("websocket stdin read error: {e}");
                        break;
                    }
                }
            }
            // `defer once.Do(func() { p.remoteStdin.Close() })`
            // (`remotecommand/v2.go:copyStdin`): the stdin stream is closed
            // whether the copy ended at EOF or on a read error.
            if v5 {
                let _ = tx
                    .send(Message::Binary(vec![
                        STREAM_CLOSE,
                        StreamChannel::Stdin as u8,
                    ]))
                    .await;
            }
        }));
    }
    drop(tx);

    // The error channel exists from v4 on; older protocols print it as before.
    let has_error_channel = protocol == STREAM_PROTOCOL_V5 || protocol == STREAM_PROTOCOL_V4;
    let mut error_stream: Vec<u8> = Vec::new();
    let mut read_err: Option<anyhow::Error> = None;
    // `SetReadDeadline(now + deadline)` before the demux loop starts.
    let mut read_deadline = tokio::time::Instant::now() + heartbeat.deadline;
    let mut fail_open = true;
    loop {
        let timed = tokio::select! {
            biased;
            failed = &mut fail_rx, if fail_open => {
                fail_open = false;
                if let Ok(e) = failed {
                    read_err = Some(e);
                    break;
                }
                continue;
            }
            r = tokio::time::timeout_at(read_deadline, read.next()) => r,
        };
        let next = match timed {
            Ok(next) => next,
            Err(_) => {
                read_err = Some(anyhow!(
                    "next reader: i/o timeout (no pong for {:?})",
                    heartbeat.deadline
                ));
                break;
            }
        };
        match next {
            None | Some(Ok(Message::Close(_))) => break,
            // The pong handler: "push the read deadline into the future".
            Some(Ok(Message::Pong(_))) => {
                read_deadline = tokio::time::Instant::now() + heartbeat.deadline;
            }
            Some(Ok(Message::Binary(data))) => {
                if let Ok(stream_msg) = StreamMessage::decode(&data) {
                    match stream_msg.channel {
                        StreamChannel::Stdout => {
                            if stdout.write_all(&stream_msg.data).await.is_err() {
                                break;
                            }
                            let _ = stdout.flush().await;
                        }
                        StreamChannel::Stderr => {
                            if stderr.write_all(&stream_msg.data).await.is_err() {
                                break;
                            }
                            let _ = stderr.flush().await;
                        }
                        StreamChannel::Error => {
                            if has_error_channel {
                                error_stream.extend_from_slice(&stream_msg.data);
                            } else {
                                eprintln!("Error: {}", String::from_utf8_lossy(&stream_msg.data));
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some(Ok(_)) => {}
            Some(Err(
                tokio_tungstenite::tungstenite::Error::ConnectionClosed
                | tokio_tungstenite::tungstenite::Error::AlreadyClosed,
            )) => break,
            Some(Err(e)) => {
                read_err = Some(anyhow!("next reader: {e}"));
                break;
            }
        }
    }
    drop(tasks);

    // `watchErrorStream`: an empty error stream is success.
    if has_error_channel && !error_stream.is_empty() {
        decode_error_stream(&error_stream)?;
    }
    read_err.map_or(Ok(()), Err)
}

/// Bind the local listener for one forwarded port and address (client-go
/// `getListener`, tools/portforward/portforward.go) and print the
/// `Forwarding from` line. Binding is separate from serving so that
/// `forward()` can try every port before any is served. `local_port` 0
/// (`:REMOTE`) binds an ephemeral port, reported in the line.
pub async fn bind_port_forward_listener(
    local_port: u16,
    remote_port: u16,
    address: &ListenAddress,
) -> Result<tokio::net::TcpListener> {
    let listener = listen(SocketAddr::new(address.ip, local_port))
        .map_err(|e| anyhow::anyhow!("unable to create listener: Error {}", e))?;
    let local_port = listener.local_addr()?.port();
    // `net.JoinHostPort`: brackets around a host with a colon.
    let host = &address.address;
    let (open, close) = if host.contains(':') {
        ("[", "]")
    } else {
        ("", "")
    };
    println!("Forwarding from {open}{host}{close}:{local_port} -> {remote_port}");
    Ok(listener)
}

/// `net.Listen("tcp4"|"tcp6", ...)`: a `tcp6` socket takes IPv6 only, so that
/// `::` and `0.0.0.0` can share a port.
fn listen(address: SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    if address.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(1024)?;
    tokio::net::TcpListener::from_std(socket.into())
}

/// Source of local connections for [`serve_port_forward_listener`]
/// (implemented for `TcpListener`; mockable in tests).
pub trait PortForwardAccept: Send {
    fn accept_conn(
        &mut self,
    ) -> impl std::future::Future<Output = std::io::Result<tokio::net::TcpStream>> + Send;
}

impl PortForwardAccept for tokio::net::TcpListener {
    async fn accept_conn(&mut self) -> std::io::Result<tokio::net::TcpStream> {
        self.accept().await.map(|(s, _)| s)
    }
}

/// Accept loop for one listener (client-go `waitForConnection`,
/// portforward.go:312). An accept error is reported and ends only THIS
/// listener's loop; the other listeners keep serving (upstream runs each loop
/// in its own goroutine and `runtime.HandleError`s the error). `path` is the
/// pod's `portforward` path, asking for `remote_port` alone.
///
/// Transport note: client-go multiplexes every port over ONE shared SPDY
/// connection (`pf.streamConn`). This repo's port-forward opens one websocket
/// per accepted local connection, so it carries a single port (#5360).
pub async fn serve_port_forward_listener<L: PortForwardAccept>(
    mut listener: L,
    client: &ApiClient,
    local_port: u16,
    path: &str,
    remote_port: u16,
) {
    // Connections are polled here rather than spawned: they borrow `client`.
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept_conn() => {
                let tcp_stream = match accepted {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("error accepting connection on port {local_port}: {e}");
                        break;
                    }
                };
                println!("Handling connection for {local_port}");
                connections.push(async move {
                    if let Err(e) =
                        forward_connection(client, tcp_stream, path, local_port, remote_port).await
                    {
                        eprintln!("Port-forward error: {e:#}");
                    }
                });
            }
            Some(()) = connections.next(), if !connections.is_empty() => {}
        }
    }
    while connections.next().await.is_some() {}
}

/// Forward one local connection over a websocket opened through `client` (CA,
/// client certificate, `Authorization` header; `RoundTripperFor`,
/// client-go/transport/websocket/roundtripper.go).
///
/// The frames are those of the runtime's websocket port-forward
/// (`handleWebSocketStreams`,
/// kubelet/pkg/cri/streaming/portforward/websocket.go): `[channel][data]`,
/// channel 0 the data and channel 1 the error of the one requested port, each
/// opening with that port as a little-endian u16.
pub async fn forward_connection(
    client: &ApiClient,
    tcp_stream: tokio::net::TcpStream,
    path: &str,
    local_port: u16,
    remote_port: u16,
) -> Result<()> {
    let (ws_stream, _) = connect(client, path, &[PORT_FORWARD_PROTOCOL_V4]).await?;
    let (mut ws_write, mut ws_read) = ws_stream.split();
    let (mut tcp_read, mut tcp_write) = tcp_stream.into_split();

    let local_to_remote = async {
        let mut buf = vec![0u8; 8192];
        loop {
            let n = tcp_read.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            let mut frame = Vec::with_capacity(n + 1);
            frame.push(PORT_FORWARD_DATA);
            frame.extend_from_slice(&buf[..n]);
            ws_write.send(Message::Binary(frame)).await?;
        }
        let _ = ws_write.close().await;
        Ok::<(), anyhow::Error>(())
    };
    let remote_to_local = async {
        let mut port_seen = [false; 2];
        while let Some(msg) = ws_read.next().await {
            let data = match msg? {
                Message::Binary(data) => data,
                Message::Close(_) => break,
                _ => continue,
            };
            let Some((&channel, payload)) = data.split_first() else {
                continue;
            };
            let Some(seen) = port_seen.get_mut(usize::from(channel)) else {
                continue;
            };
            if !std::mem::replace(seen, true) {
                continue;
            }
            if channel == PORT_FORWARD_DATA {
                tcp_write.write_all(payload).await?;
            } else if !payload.is_empty() {
                // portforward.go:handleConnection's error stream message.
                anyhow::bail!(
                    "an error occurred forwarding {local_port} -> {remote_port}: {}",
                    String::from_utf8_lossy(payload)
                );
            }
        }
        Ok(())
    };

    // Either direction ending ends the connection.
    tokio::select! {
        r = local_to_remote => r,
        r = remote_to_local => r,
    }
}
