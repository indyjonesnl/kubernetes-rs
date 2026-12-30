//! `kubectl exec -it` on a real pseudo terminal: `StreamOptions.SetupTTY`
//! (`cmd/exec/exec.go`), `term.TTY.Safe` and `MonitorSize`
//! (`kubectl/pkg/util/term`), and the resize stream of
//! `client-go/tools/remotecommand` (v3.go `handleResizes`).

use std::fs::File;
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::Stdio;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

/// The container allocated a TTY: without one `attach` refuses `-t` (attach.go
/// `AttachOptions.Run`), and no size is sent.
const POD: &str = r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p","namespace":"default"},"spec":{"containers":[{"name":"c","tty":true}]},"status":{"phase":"Running"}}"#;

const DISCOVERY: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get"]}]}]}]}"#;

const NO_GROUPS: &str =
    r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#;

/// Master and slave of a new pseudo terminal of `columns` x `rows`.
fn pty(columns: u16, rows: u16) -> (File, OwnedFd) {
    let (mut master, mut slave) = (0, 0);
    let size = libc::winsize {
        ws_row: rows,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: openpty writes the two descriptors and reads `size`.
    let opened = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null(),
            &size,
        )
    };
    assert_eq!(opened, 0, "{}", std::io::Error::last_os_error());
    // SAFETY: both descriptors were just opened and are owned here.
    unsafe { (File::from_raw_fd(master), OwnedFd::from_raw_fd(slave)) }
}

fn local_flags(terminal: &OwnedFd) -> libc::tcflag_t {
    // SAFETY: an all-zero termios is a valid value for tcgetattr to fill.
    let mut state: libc::termios = unsafe { std::mem::zeroed() };
    // SAFETY: the descriptor is open and `state` is writable.
    assert_eq!(
        unsafe { libc::tcgetattr(terminal.as_raw_fd(), &mut state) },
        0
    );
    state.c_lflag
}

/// Answers the pod GET, then returns the websocket of the exec request and its
/// request target.
async fn accept_exec(listener: &TcpListener) -> (WebSocketStream<TcpStream>, String) {
    accept_exec_of(listener, POD).await
}

async fn accept_exec_of(listener: &TcpListener, pod: &str) -> (WebSocketStream<TcpStream>, String) {
    loop {
        let (mut stream, _) = tokio::time::timeout(Duration::from_secs(20), listener.accept())
            .await
            .expect("no request from kubectl")
            .unwrap();
        let mut head = [0u8; 4096];
        let text = loop {
            let n = stream.peek(&mut head).await.unwrap();
            let text = String::from_utf8_lossy(&head[..n]).to_ascii_lowercase();
            if text.contains("\r\n\r\n") {
                break text;
            }
        };
        if !text.contains("upgrade: websocket") {
            let n = stream.read(&mut head).await.unwrap();
            assert!(n > 0);
            // Aggregated discovery, then the pod.
            let (status, body) = if text.starts_with("get /api ") {
                ("200 OK", DISCOVERY)
            } else if text.starts_with("get /apis ") {
                ("200 OK", NO_GROUPS)
            } else if text.contains("/pods/p ") {
                ("200 OK", pod)
            } else {
                ("404 Not Found", "{}")
            };
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            continue;
        }
        let mut target = String::new();
        #[allow(clippy::result_large_err)]
        let callback = |request: &Request, mut response: Response| {
            target = request.uri().to_string();
            response.headers_mut().insert(
                "sec-websocket-protocol",
                tokio_tungstenite::tungstenite::http::HeaderValue::from_static("v5.channel.k8s.io"),
            );
            Ok(response)
        };
        let ws = tokio_tungstenite::accept_hdr_async(stream, callback)
            .await
            .unwrap();
        return (ws, target);
    }
}

/// The next data frame of the client. The deadline is for the frame, not for a
/// message: pings arrive all the time.
async fn frame(ws: &mut WebSocketStream<TcpStream>) -> Vec<u8> {
    let next = async {
        loop {
            let message = ws.next().await.expect("connection closed").unwrap();
            if let Message::Binary(data) = message {
                return data;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), next)
        .await
        .expect("no frame from kubectl")
}

fn resize(columns: u16, rows: u16) -> Vec<u8> {
    let mut frame = vec![4];
    frame.extend_from_slice(format!("{{\"Width\":{columns},\"Height\":{rows}}}\n").as_bytes());
    frame
}

async fn finish(mut ws: WebSocketStream<TcpStream>) {
    let mut success = vec![3];
    success.extend_from_slice(br#"{"status":"Success"}"#);
    ws.send(Message::Binary(success)).await.unwrap();
    ws.close(None).await.unwrap();
    while let Some(Ok(_)) = ws.next().await {}
}

fn kubectl(url: &str, args: &[&str]) -> tokio::process::Command {
    let mut command = tokio::process::Command::from(crate::kubectl());
    command
        .args(["--server", url, "exec", "p"])
        .args(args)
        .args(["--", "sh"])
        .env("KUBECONFIG", "/nonexistent")
        .kill_on_drop(true);
    command
}

#[tokio::test]
async fn exec_it_makes_the_terminal_raw_and_sends_its_size() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (mut master, slave) = pty(80, 24);
    let cooked = local_flags(&slave);
    assert_ne!(cooked & (libc::ICANON | libc::ECHO | libc::ISIG), 0);

    let mut child = kubectl(&url, &["-it"])
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (mut ws, target) = accept_exec(&listener).await;
    // `PodExecOptions`: a raw TTY has no stderr stream.
    assert!(target.contains("tty=true"), "{target}");
    assert!(!target.contains("stderr"), "{target}");

    assert_eq!(frame(&mut ws).await, resize(80, 24));
    assert_eq!(
        local_flags(&slave) & (libc::ICANON | libc::ECHO | libc::ISIG),
        0
    );

    // Ctrl-C is a byte for the container, not a signal for kubectl.
    master.write_all(&[3]).unwrap();
    assert_eq!(frame(&mut ws).await, [0, 3]);

    let size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: TIOCSWINSZ reads `size`; the pid is the running child.
    unsafe {
        assert_eq!(libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &size), 0);
        libc::kill(child.id().unwrap() as libc::pid_t, libc::SIGWINCH);
    }
    assert_eq!(frame(&mut ws).await, resize(100, 30));

    // The session ends while stdin is still open: kubectl must not wait for
    // another key, and leaves the terminal as it found it.
    finish(ws).await;
    let status = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .expect("kubectl did not exit")
        .unwrap();
    assert!(status.success());
    assert_eq!(local_flags(&slave), cooked);
}

/// `AttachOptions.Run` (attach.go): a size one larger, then the real one, so
/// the running program redraws.
#[tokio::test]
async fn attach_it_nudges_the_size() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (_master, slave) = pty(80, 24);
    let mut child = tokio::process::Command::from(crate::kubectl())
        .args(["--server", &url, "attach", "p", "-it"])
        .env("KUBECONFIG", "/nonexistent")
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let (mut ws, target) = accept_exec(&listener).await;
    assert!(target.contains("/attach?"), "{target}");
    assert_eq!(frame(&mut ws).await, resize(81, 25));
    assert_eq!(frame(&mut ws).await, resize(80, 24));
    finish(ws).await;
    let status = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .expect("kubectl did not exit")
        .unwrap();
    assert!(status.success());
}

/// `reattachMessage` is printed to stdout once an `-it` session ends.
#[tokio::test]
async fn attach_it_says_how_to_reattach() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (_master, slave) = pty(80, 24);
    let child = tokio::process::Command::from(crate::kubectl())
        .args(["--server", &url, "attach", "p", "-it"])
        .env("KUBECONFIG", "/nonexistent")
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pod = POD.replace(r#""spec":{"#, r#""spec":{"restartPolicy":"Always","#);
    let (ws, _) = accept_exec_of(&listener, &pod).await;
    finish(ws).await;
    let out = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
        .await
        .expect("kubectl did not exit")
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "Session ended, resume using 'kubectl attach p -c c -i -t' command when the pod is running\n"
    );
}

#[tokio::test]
async fn a_termination_signal_restores_the_terminal() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (_master, slave) = pty(80, 24);
    let cooked = local_flags(&slave);
    let mut child = kubectl(&url, &["-it"])
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .spawn()
        .unwrap();
    let (mut ws, _) = accept_exec(&listener).await;
    assert_eq!(frame(&mut ws).await, resize(80, 24));
    // SAFETY: the pid is the running child.
    unsafe { libc::kill(child.id().unwrap() as libc::pid_t, libc::SIGTERM) };
    let status = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .expect("kubectl did not exit")
        .unwrap();
    // `interrupt.Handler.Signal`: the default final handler is `os.Exit(1)`.
    assert_eq!(status.code(), Some(1));
    assert_eq!(local_flags(&slave), cooked);
}

#[tokio::test]
async fn a_tty_needs_a_terminal_on_stdin() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    for (flags, warns) in [("-it", true), ("-t", false)] {
        let child = kubectl(&url, &[flags])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let (ws, target) = accept_exec(&listener).await;
        assert!(!target.contains("tty=true"), "{flags}: {target}");
        assert!(target.contains("stderr=true"), "{flags}: {target}");
        finish(ws).await;
        let out = child.wait_with_output().await.unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{flags}: {err}");
        assert_eq!(
            err.contains("Unable to use a TTY - input is not a terminal or the right kind of file"),
            warns,
            "{flags}: {err}"
        );
    }
}

fn action(signal: libc::c_int) -> libc::sighandler_t {
    // SAFETY: an all-zero sigaction is valid for sigaction to fill, and a null
    // new action only reads the current one.
    let mut current: libc::sigaction = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::sigaction(signal, std::ptr::null(), &mut current) },
        0
    );
    current.sa_sigaction
}

/// `interrupt.Handler.Run` ends with `signal.Stop`: after the session a
/// termination signal does what it did before.
#[tokio::test]
async fn the_signal_handlers_leave_with_the_session() {
    let (_master, slave) = pty(80, 24);
    // SAFETY: each test runs in its own process under nextest; fd 0 is ours.
    assert_eq!(unsafe { libc::dup2(slave.as_raw_fd(), 0) }, 0);
    let signals = [libc::SIGHUP, libc::SIGINT, libc::SIGTERM, libc::SIGQUIT];
    let before = signals.map(action);
    let raw = kubernetes_rs_kubectl::term::Raw::enter(false)
        .unwrap()
        .expect("stdin is a terminal");
    for (signal, before) in signals.into_iter().zip(before) {
        assert_ne!(action(signal), before, "signal {signal}");
    }
    drop(raw);
    assert_eq!(signals.map(action), before);
}
