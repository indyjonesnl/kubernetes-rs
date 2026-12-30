//! `kubectl exec` over a websocket: the connection is made through the REST
//! client (CA, `Authorization` header, no `?token=`), the subprotocol is
//! negotiated, and the error channel becomes the process exit status.
//!
//! Upstream: `client-go/transport/websocket/roundtripper.go`,
//! `client-go/tools/remotecommand/{websocket,v4}.go`.

use std::sync::{Arc, Mutex};

use futures::{SinkExt, StreamExt};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::websocket::{
    decode_error_stream, exec_stream, exec_stream_io, forward_connection, is_upgrade_failure,
    should_fall_back_to_spdy, Heartbeat, RemoteCommandExit, PORT_FORWARD_PROTOCOL_V4,
    STREAM_PROTOCOL_V5,
};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::{http, Message};

const EXEC_PATH: &str = "/api/v1/namespaces/ns/pods/p/exec?command=ls&stdout=true&stderr=true";

#[derive(Default, Debug)]
struct Seen {
    uri: String,
    authorization: Option<String>,
    protocols: Option<String>,
    alpn: Option<Vec<u8>>,
    /// Binary frames received after the handshake.
    frames: Vec<Vec<u8>>,
}

/// What the server does after the handshake.
#[derive(Clone)]
enum Script {
    /// Send stdout, then the given error-channel payload, then close.
    Frames(&'static str),
    /// Refuse the upgrade with this status and JSON body.
    Refuse(u16, &'static str),
    /// Accept, selecting this subprotocol (or none), then do nothing.
    Negotiate(Option<&'static str>),
    /// With `stdin=true`: record frames until the v5 stdin CLOSE, then send
    /// stdout and the status (a request without stdin is answered at once).
    AfterStdinClose(&'static str),
    /// Send data every 50ms for 2s and never read: no pong will ever come.
    NeverPongs,
    /// Accept, then never read nor write (a peer whose socket stops draining).
    Stalled,
    /// Read (so pings are answered) and send nothing for 800ms, then the status.
    PongsOnly(&'static str),
    /// Websocket port-forward of port 80: the port on both channels, then echo
    /// the data channel; `Some` sends that text on the error channel instead.
    PortForward(Option<&'static str>),
    /// Send an empty tar archive on stdout, then success.
    EmptyArchive,
}

const SUCCESS: &str = r#"{"metadata":{},"status":"Success"}"#;
const EXIT_3: &str = r#"{"metadata":{},"status":"Failure","message":"command terminated with non-zero exit code: Error executing in Docker Container: 3","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"3"}]}}"#;

// `ErrorResponse` is the callback type `accept_hdr_async` requires.
#[allow(clippy::result_large_err)]
async fn handshake<S>(stream: S, script: Script, seen: Arc<Mutex<Seen>>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let s2 = seen.clone();
    let refuse = script.clone();
    let selected = script.clone();
    let callback = move |req: &Request, mut resp: Response| -> Result<Response, ErrorResponse> {
        {
            let mut s = s2.lock().unwrap();
            s.uri = req.uri().to_string();
            let header = |n: &str| {
                req.headers()
                    .get(n)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
            };
            s.authorization = header("authorization");
            s.protocols = header("sec-websocket-protocol");
        }
        if let Script::Refuse(code, body) = refuse {
            let mut r = http::Response::new(Some(body.to_string()));
            *r.status_mut() = http::StatusCode::from_u16(code).unwrap();
            return Err(r);
        }
        let protocol = match &selected {
            Script::Negotiate(p) => *p,
            Script::PortForward(_) => Some(PORT_FORWARD_PROTOCOL_V4),
            _ => Some(STREAM_PROTOCOL_V5),
        };
        if let Some(p) = protocol {
            resp.headers_mut()
                .insert("sec-websocket-protocol", http::HeaderValue::from_static(p));
        }
        Ok(resp)
    };
    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await else {
        return;
    };
    let frame = |channel: u8, data: &str| {
        let mut f = vec![channel];
        f.extend_from_slice(data.as_bytes());
        Message::Binary(f)
    };
    match script {
        Script::Frames(status) => {
            ws.send(frame(1, "hello\n")).await.unwrap();
            ws.send(frame(3, status)).await.unwrap();
            ws.close(None).await.ok();
            while ws.next().await.is_some() {}
        }
        Script::AfterStdinClose(status) => {
            let stdin = seen.lock().unwrap().uri.contains("stdin=true");
            loop {
                if !stdin {
                    break;
                }
                let Some(Ok(msg)) = ws.next().await else {
                    return;
                };
                if let Message::Binary(b) = msg {
                    let closed = b == [255, 0];
                    seen.lock().unwrap().frames.push(b);
                    if closed {
                        break;
                    }
                }
            }
            ws.send(frame(1, "after\n")).await.unwrap();
            ws.send(frame(3, status)).await.unwrap();
            ws.close(None).await.ok();
            while ws.next().await.is_some() {}
        }
        Script::EmptyArchive => {
            let mut f = vec![0; 1025];
            f[0] = 1;
            ws.send(Message::Binary(f)).await.unwrap();
            ws.send(frame(3, SUCCESS)).await.unwrap();
            ws.close(None).await.ok();
            while ws.next().await.is_some() {}
        }
        Script::Stalled => tokio::time::sleep(std::time::Duration::from_secs(10)).await,
        Script::NeverPongs => {
            for _ in 0..40 {
                if ws.send(frame(1, "x")).await.is_err() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        Script::PongsOnly(status) => {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(800);
            loop {
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => break,
                    m = ws.next() => {
                        if m.is_none() { return; }
                        ws.flush().await.ok();
                    }
                }
            }
            ws.send(frame(3, status)).await.unwrap();
            ws.close(None).await.ok();
            while ws.next().await.is_some() {}
        }
        Script::Refuse(..) | Script::Negotiate(_) => while ws.next().await.is_some() {},
        Script::PortForward(error) => {
            // `binary.LittleEndian.PutUint16(portBytes, 80)` on both channels.
            ws.send(Message::Binary(vec![0, 80, 0])).await.unwrap();
            ws.send(Message::Binary(vec![1, 80, 0])).await.unwrap();
            if let Some(text) = error {
                ws.send(frame(1, text)).await.unwrap();
            }
            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Binary(b) = msg {
                    seen.lock().unwrap().frames.push(b.clone());
                    if ws.send(Message::Binary(b)).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

async fn serve_plain(script: Script) -> (String, Arc<Mutex<Seen>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Seen::default()));
    let s2 = seen.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            tokio::spawn(handshake(tcp, script.clone(), s2.clone()));
        }
    });
    (url, seen)
}

const ONE_CONTAINER: &str = r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p","namespace":"ns"},"spec":{"containers":[{"name":"c1"}]},"status":{"phase":"Running"}}"#;
const TWO_CONTAINERS: &str = r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p","namespace":"ns"},"spec":{"containers":[{"name":"c1"},{"name":"c2"}]},"status":{"phase":"Running"}}"#;
const COMPLETED: &str = r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p","namespace":"ns"},"spec":{"containers":[{"name":"c1"}]},"status":{"phase":"Succeeded"}}"#;

/// [`serve_plain`] that also answers the pod GET with `pod`, and records the
/// URI of every exec.
async fn serve_pod(script: Script, pod: &'static str) -> (String, Arc<Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let execs = Arc::new(Mutex::new(Vec::new()));
    let recorded = execs.clone();
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let (script, execs) = (script.clone(), recorded.clone());
            tokio::spawn(async move {
                let mut buf = [0; 4096];
                let head = loop {
                    let n = tcp.peek(&mut buf).await.unwrap();
                    let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                    if head.contains("\r\n\r\n") || n == 0 {
                        break head;
                    }
                    tokio::task::yield_now().await;
                };
                if head.to_lowercase().contains("upgrade: websocket") {
                    let seen = Arc::new(Mutex::new(Seen::default()));
                    execs
                        .lock()
                        .unwrap()
                        .push(head.lines().next().unwrap_or("").to_string());
                    handshake(tcp, script, seen).await;
                } else if head.starts_with("GET /api/v1/namespaces/ns/pods/p ") {
                    let _ = tcp.read(&mut buf).await;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{pod}",
                        pod.len()
                    );
                    let _ = tcp.write_all(response.as_bytes()).await;
                }
            });
        }
    });
    (url, execs)
}

/// `kubectl -n ns cp` against `url`.
fn cp(url: &str, args: &[&str]) -> std::process::Output {
    crate::kubectl()
        .args(["--server", url, "-n", "ns", "cp"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap()
}

/// A runtime, a fake server and a local file to upload.
fn cp_fixture(
    script: Script,
    pod: &'static str,
) -> (
    tokio::runtime::Runtime,
    String,
    Arc<Mutex<Vec<String>>>,
    tempfile::TempDir,
    String,
) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (url, execs) = rt.block_on(serve_pod(script, pod));
    let dir = tempfile::tempdir().unwrap();
    let local = dir.path().join("f.txt");
    std::fs::write(&local, "data").unwrap();
    let local = local.to_str().unwrap().to_string();
    (rt, url, execs, dir, local)
}

/// cp.go `execute` -> exec.go `Run`: every exec names the default container.
/// The probe's stderr is discarded, so only the extraction warns, and success
/// prints nothing of its own.
#[test]
fn cp_upload_defaults_the_container_and_is_silent() {
    let (_rt, url, execs, _dir, local) =
        cp_fixture(Script::AfterStdinClose(SUCCESS), TWO_CONTAINERS);
    let out = cp(&url, &[&local, "p:/dest"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(stderr, "Defaulted container \"c1\" out of: c1, c2\n");
    // The remote `tar`'s own stdout is passed through.
    assert_eq!(String::from_utf8_lossy(&out.stdout), "after\n");
    let execs = execs.lock().unwrap();
    assert_eq!(execs.len(), 2, "{execs:?}");
    assert!(
        execs.iter().all(|u| u.contains("container=c1&")),
        "{execs:?}"
    );
}

/// `TarPipe` runs with `ErrOut: o.Out`, so a download warns on stdout.
#[test]
fn cp_download_warns_on_stdout_and_is_silent() {
    let (_rt, url, execs, dir, _) = cp_fixture(Script::EmptyArchive, TWO_CONTAINERS);
    let out = cp(&url, &["p:/src", dir.path().join("out").to_str().unwrap()]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(stderr, "");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "Defaulted container \"c1\" out of: c1, c2\n"
    );
    assert!(execs.lock().unwrap()[0].contains("container=c1&"));
}

/// `-c` is passed on as given, without a notice.
#[test]
fn cp_keeps_the_named_container() {
    let (_rt, url, execs, dir, _) = cp_fixture(Script::EmptyArchive, TWO_CONTAINERS);
    let dest = dir.path().join("out");
    let out = cp(&url, &["-c", "c2", "p:/src", dest.to_str().unwrap()]);
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stdout), "");
    assert!(execs.lock().unwrap()[0].contains("container=c2&"));
}

#[test]
fn cp_refuses_a_completed_pod() {
    let (_rt, url, execs, dir, local) = cp_fixture(Script::EmptyArchive, COMPLETED);
    let dest = dir.path().join("out");
    for args in [
        [local.as_str(), "p:/dest"],
        ["p:/src", dest.to_str().unwrap()],
    ] {
        let out = cp(&url, &args);
        assert_eq!(out.status.code(), Some(1));
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            "error: cannot exec into a container in a completed pod; current phase is Succeeded\n"
        );
    }
    assert!(execs.lock().unwrap().is_empty());
}

/// TLS server with a leaf signed by a fresh CA that offers h2 and http/1.1.
/// Returns (base URL, CA PEM, what the server saw).
async fn serve_tls(script: Script) -> (String, Vec<u8>, Arc<Mutex<Seen>>) {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, SanType};
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let mut leaf_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    leaf_params.subject_alt_names = vec![SanType::IpAddress("127.0.0.1".parse().unwrap())];
    let leaf = leaf_params.signed_by(&leaf_key, &ca, &ca_key).unwrap();
    let mut cfg = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![leaf.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(leaf_key.serialize_der()).into(),
    )
    .unwrap();
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(cfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Seen::default()));
    let s2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let (acceptor, script, seen) = (acceptor.clone(), script.clone(), s2.clone());
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                seen.lock().unwrap().alpn = tls.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
                handshake(tls, script, seen).await;
            });
        }
    });
    (url, ca.pem().into_bytes(), seen)
}

fn client(url: &str, ca: Option<Vec<u8>>) -> ApiClient {
    ApiClient::with_tls(url, false, ca, None, None, Some("tok".into())).unwrap()
}

#[tokio::test]
async fn exit_code_comes_from_the_error_channel() {
    let (url, seen) = serve_plain(Script::Frames(EXIT_3)).await;
    let err = exec_stream(&client(&url, None), EXEC_PATH, false, false)
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3)),
        "{err:#}"
    );
    assert_eq!(err.to_string(), "command terminated with exit code 3");

    // The credentials travel in the header, never in the URL; v5 is requested.
    let seen = seen.lock().unwrap();
    assert_eq!(seen.authorization.as_deref(), Some("Bearer tok"));
    assert_eq!(seen.protocols.as_deref(), Some(STREAM_PROTOCOL_V5));
    assert_eq!(seen.uri, EXEC_PATH);
    assert!(!seen.uri.contains("token="), "{}", seen.uri);
}

#[tokio::test]
async fn a_success_status_is_not_an_error() {
    let (url, _) = serve_plain(Script::Frames(SUCCESS)).await;
    exec_stream(&client(&url, None), EXEC_PATH, false, false)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_refused_upgrade_reports_the_status_message() {
    let body = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"p\" is forbidden: nope","reason":"Forbidden","code":403}"#;
    let (url, _) = serve_plain(Script::Refuse(403, body)).await;
    let err = exec_stream(&client(&url, None), EXEC_PATH, false, false)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "unable to upgrade connection: pods \"p\" is forbidden: nope"
    );

    let (url, _) = serve_plain(Script::Refuse(404, "page not here\n")).await;
    let err = exec_stream(&client(&url, None), EXEC_PATH, false, false)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "unable to upgrade connection: websocket: bad handshake (404 Not Found): page not here"
    );
}

/// `wss://` was unusable: kubectl's websocket had no TLS support at all.
#[tokio::test]
async fn tls_is_verified_against_the_kubeconfig_ca_over_http1() {
    let (url, ca, seen) = serve_tls(Script::Frames(EXIT_3)).await;
    let err = exec_stream(&client(&url, Some(ca)), EXEC_PATH, false, false)
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3)),
        "{err:#}"
    );
    let seen = seen.lock().unwrap();
    assert_eq!(seen.authorization.as_deref(), Some("Bearer tok"));
    // The server offered h2; an upgrade must not ride on it.
    assert_ne!(seen.alpn.as_deref(), Some(&b"h2"[..]));
}

#[tokio::test]
async fn an_untrusted_server_certificate_is_rejected() {
    let (url, _ca, seen) = serve_tls(Script::Frames(SUCCESS)).await;
    let err = exec_stream(&client(&url, None), EXEC_PATH, false, false)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("websocket upgrade request"),
        "{err:#}"
    );
    assert!(seen.lock().unwrap().authorization.is_none());
}

#[test]
fn error_channel_decoding_follows_error_decoder_v4() {
    let msg = |s: &str| decode_error_stream(s.as_bytes()).unwrap_err().to_string();
    assert!(decode_error_stream(SUCCESS.as_bytes()).is_ok());
    assert_eq!(
        decode_error_stream(EXIT_3.as_bytes())
            .unwrap_err()
            .downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3))
    );
    // Other failures carry the status message.
    assert_eq!(
        msg(r#"{"status":"Failure","message":"container not found","reason":"InternalError"}"#),
        "container not found"
    );
    // NonZeroExitCode, but malformed.
    assert_eq!(
        msg(r#"{"status":"Failure","reason":"NonZeroExitCode"}"#),
        "error stream protocol error: details must be set"
    );
    assert_eq!(
        msg(r#"{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[]}}"#),
        "error stream protocol error: no ExitCode cause given"
    );
    assert_eq!(
        msg(
            r#"{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"256"}]}}"#
        ),
        "error stream protocol error: invalid exit code value \"256\""
    );
    assert_eq!(
        msg(r#"{"status":"Weird"}"#),
        "error stream protocol error: unknown error"
    );
    assert!(msg("not json").starts_with("error stream protocol error: "));
}

fn hb() -> Heartbeat {
    Heartbeat {
        period: std::time::Duration::from_millis(50),
        deadline: std::time::Duration::from_millis(300),
        write_deadline: std::time::Duration::from_secs(60),
    }
}

async fn run_io(
    url: &str,
    stdin: Option<tokio::io::DuplexStream>,
    hb: Heartbeat,
) -> (anyhow::Result<()>, Vec<u8>, Vec<u8>) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let path = if stdin.is_some() {
        format!("{EXEC_PATH}&stdin=true")
    } else {
        EXEC_PATH.to_string()
    };
    let r = exec_stream_io(&client(url, None), &path, stdin, &mut out, &mut err, hb).await;
    (r, out, err)
}

/// `copyStdin`: EOF closes only the stdin stream (`[255, 0]`); the connection
/// stays up, later output is delivered and the status still arrives.
#[tokio::test]
async fn stdin_eof_sends_the_v5_close_frame_and_keeps_reading() {
    use tokio::io::AsyncWriteExt;
    let (url, seen) = serve_plain(Script::AfterStdinClose(EXIT_3)).await;
    let (mut w, r) = tokio::io::duplex(64);
    w.write_all(b"input").await.unwrap();
    drop(w); // EOF
    let (res, out, _err) = run_io(&url, Some(r), Heartbeat::default()).await;
    assert_eq!(
        out, b"after\n",
        "output sent after the CLOSE frame is delivered"
    );
    let err = res.unwrap_err();
    assert_eq!(
        err.downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3)),
        "{err:#}"
    );
    let frames = seen.lock().unwrap().frames.clone();
    let stdin_frames: Vec<&Vec<u8>> = frames
        .iter()
        .filter(|f| f[0] != 255 || f.len() != 2)
        .collect();
    assert!(
        stdin_frames.iter().any(|f| f.as_slice() == b"\0input"),
        "{frames:?}"
    );
    assert_eq!(frames.last().unwrap(), &vec![255, 0]);
}

/// `RoundTrip`: "Ensure we got back a protocol we understand".
#[tokio::test]
async fn an_unrequested_or_missing_subprotocol_is_an_upgrade_failure() {
    for selected in [None, Some("v4.channel.k8s.io")] {
        let (url, _) = serve_plain(Script::Negotiate(selected)).await;
        let (res, _, _) = run_io(&url, None, Heartbeat::default()).await;
        let err = res.unwrap_err();
        assert!(is_upgrade_failure(&err), "{err:#}");
        assert!(should_fall_back_to_spdy(&err));
        assert_eq!(
            err.to_string(),
            format!(
                "unable to upgrade connection: invalid protocol, expected one of [\"v5.channel.k8s.io\"], got {:?}",
                selected.unwrap_or("")
            )
        );
    }
}

#[test]
fn only_upgrade_failures_and_https_proxy_errors_fall_back() {
    assert!(should_fall_back_to_spdy(&anyhow::anyhow!(
        "proxy: unknown scheme: https"
    )));
    assert!(!should_fall_back_to_spdy(&anyhow::anyhow!(
        "connection reset"
    )));
    assert!(!should_fall_back_to_spdy(&RemoteCommandExit(1).into()));
}

/// Data frames do not extend the read deadline, only pongs do.
#[tokio::test]
async fn data_frames_without_pongs_hit_the_read_deadline() {
    let (url, _) = serve_plain(Script::NeverPongs).await;
    let started = std::time::Instant::now();
    let (res, out, _) = run_io(&url, None, hb()).await;
    let err = res.unwrap_err();
    assert!(err.to_string().contains("i/o timeout"), "{err:#}");
    assert!(started.elapsed() < std::time::Duration::from_millis(1500));
    assert!(!out.is_empty(), "data was flowing");
}

/// A quiet connection that answers pings outlives the deadline.
#[tokio::test]
async fn pongs_keep_a_quiet_connection_alive() {
    let (url, _) = serve_plain(Script::PongsOnly(EXIT_3)).await;
    let (res, _, _) = run_io(&url, None, hb()).await;
    let err = res.unwrap_err();
    assert_eq!(
        err.downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3)),
        "{err:#}"
    );
}

/// `kubectl cp`: the remote command's exit status becomes kubectl's own.
#[test]
fn cp_exits_with_the_remote_status() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (url, _) = rt.block_on(serve_pod(Script::AfterStdinClose(EXIT_3), ONE_CONTAINER));
    let dir = std::env::temp_dir().join(format!("cp-exit-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let local = dir.join("f.txt");
    std::fs::write(&local, "data").unwrap();
    let kubectl = |args: &[&str]| {
        crate::kubectl()
            .args(["--server", &url, "-n", "ns", "cp"])
            .args(args)
            .env("KUBECONFIG", "/nonexistent")
            .output()
            .unwrap()
    };
    // copy_to_pod: the extraction (`tar`) fails remotely.
    let out = kubectl(&[local.to_str().unwrap(), "p:/dest/f.txt"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    assert!(
        stderr.contains("command terminated with exit code 3"),
        "{stderr}"
    );
    // copy_from_pod: the archive creation fails remotely.
    let out = kubectl(&["p:/src/f.txt", dir.join("out").to_str().unwrap()]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    assert!(
        stderr.contains("command terminated with exit code 3"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `copyStdin` defers `remoteStdin.Close()`: a reader that fails still closes the
/// remote stdin stream, so the command can finish.
struct FailingStdin(bool);

impl tokio::io::AsyncRead for FailingStdin {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if !self.0 {
            self.0 = true;
            buf.put_slice(b"abc");
            std::task::Poll::Ready(Ok(()))
        } else {
            std::task::Poll::Ready(Err(std::io::Error::other("boom")))
        }
    }
}

#[tokio::test]
async fn a_failing_stdin_reader_still_closes_the_remote_stdin() {
    let (url, seen) = serve_plain(Script::AfterStdinClose(EXIT_3)).await;
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let path = format!("{EXEC_PATH}&stdin=true");
    let res = exec_stream_io(
        &client(&url, None),
        &path,
        Some(FailingStdin(false)),
        &mut out,
        &mut err,
        Heartbeat::default(),
    )
    .await;
    assert_eq!(out, b"after\n");
    assert_eq!(
        res.unwrap_err().downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3))
    );
    let frames = seen.lock().unwrap().frames.clone();
    assert_eq!(frames.first().unwrap().as_slice(), b"\0abc");
    assert_eq!(frames.last().unwrap(), &vec![255, 0]);
}

/// `writeDeadline`: a peer that stops draining stalls stdin (bounded queue, no
/// unbounded buffering) and the stalled write fails the session at the deadline.
#[tokio::test]
async fn a_stalled_write_hits_the_write_deadline() {
    let (url, _) = serve_plain(Script::Stalled).await;
    let hb = Heartbeat {
        period: std::time::Duration::from_secs(30),
        deadline: std::time::Duration::from_secs(30),
        write_deadline: std::time::Duration::from_millis(300),
    };
    let path = format!("{EXEC_PATH}&stdin=true");
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let started = std::time::Instant::now();
    let res = exec_stream_io(
        &client(&url, None),
        &path,
        Some(tokio::io::repeat(7)),
        &mut out,
        &mut err,
        hb,
    )
    .await;
    let e = res.unwrap_err();
    assert!(e.to_string().contains("write: i/o timeout"), "{e:#}");
    assert!(started.elapsed() < std::time::Duration::from_secs(8));
}

/// `kubectl cp` goes through the shared session: pongs keep a quiet cp alive
/// past the read deadline, and its status still arrives.
#[tokio::test]
async fn cp_sessions_use_the_heartbeat() {
    use kubernetes_rs_kubectl::commands::cp::{exec_capture_output_hb, exec_with_stdin_hb};
    let cmd = vec!["tar".to_string()];
    let (url, _) = serve_plain(Script::PongsOnly(EXIT_3)).await;
    let err = exec_capture_output_hb(&client(&url, None), "ns", "p", None, &cmd, hb())
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3)),
        "{err:#}"
    );
    let (url, _) = serve_plain(Script::PongsOnly(EXIT_3)).await;
    let err = exec_with_stdin_hb(&client(&url, None), "ns", "p", None, &cmd, b"x", hb())
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<RemoteCommandExit>(),
        Some(&RemoteCommandExit(3)),
        "{err:#}"
    );
    // ... and without pongs the same session times out.
    let (url, _) = serve_plain(Script::NeverPongs).await;
    let err = exec_capture_output_hb(&client(&url, None), "ns", "p", None, &cmd, hb())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("i/o timeout"), "{err:#}");
}

const PORT_FORWARD_PATH: &str = "/api/v1/namespaces/ns/pods/p/portforward?ports=80";

/// A connected local socket pair: (the application's end, kubectl's end).
async fn local_pair() -> (tokio::net::TcpStream, tokio::net::TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = tokio::net::TcpStream::connect(addr).await.unwrap();
    (app, listener.accept().await.unwrap().0)
}

/// Port-forward used `connect_async`: no TLS, and the token in the URL.
#[tokio::test]
async fn port_forward_runs_over_the_rest_clients_tls_and_headers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (url, ca, seen) = serve_tls(Script::PortForward(None)).await;
    let client = client(&url, Some(ca));
    let (mut app, accepted) = local_pair().await;
    let forward = forward_connection(&client, accepted, PORT_FORWARD_PATH, 8080, 80);
    let exchange = async {
        app.write_all(b"ping").await.unwrap();
        let mut got = [0u8; 4];
        app.read_exact(&mut got).await.unwrap();
        // The port messages are not forwarded as data.
        assert_eq!(&got, b"ping");
        drop(app);
    };
    let (forwarded, ()) = tokio::join!(forward, exchange);
    forwarded.unwrap();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.uri, PORT_FORWARD_PATH);
    assert_eq!(seen.authorization.as_deref(), Some("Bearer tok"));
    assert_eq!(seen.protocols.as_deref(), Some(PORT_FORWARD_PROTOCOL_V4));
    assert_eq!(seen.frames[0], b"\0ping");
}

#[tokio::test]
async fn port_forward_reports_the_error_channel() {
    let (url, _) = serve_plain(Script::PortForward(Some("connection refused"))).await;
    let (_app, accepted) = local_pair().await;
    let err = forward_connection(&client(&url, None), accepted, PORT_FORWARD_PATH, 8080, 80)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "an error occurred forwarding 8080 -> 80: connection refused"
    );
}
