//! `kubectl run --expose` and the attach flag checks, through the binary.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

fn run(args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", "http://127.0.0.1:1", "run"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn a_dry_run_prints_the_service_before_the_pod() {
    let (ok, out, err) = run(&[
        "web",
        "--image=nginx",
        "--port=80",
        "--expose",
        "--dry-run=client",
    ]);
    assert!(ok, "{err}");
    let (service, pod) = out.split_once("---\n").unwrap();
    assert!(service.contains("kind: Service"), "{out}");
    assert!(pod.contains("kind: Pod"), "{out}");
}

#[test]
fn rm_needs_an_attached_container_and_attach_refuses_a_dry_run() {
    let (ok, _, err) = run(&["web", "--image=nginx", "--rm"]);
    assert!(!ok);
    assert!(
        err.contains("--rm should only be used for attached containers"),
        "{err}"
    );
    let (ok, _, err) = run(&["web", "--image=nginx", "-it", "--dry-run=client"]);
    assert!(!ok);
    assert!(
        err.contains("can't be used with attached containers options"),
        "{err}"
    );
}

/// run.go:264-266 and `GetPodRunningTimeoutFlag` (helpers.go:417-423).
#[test]
fn tty_needs_stdin_and_the_attach_timeout_must_be_positive() {
    let (ok, _, err) = run(&["web", "--image=nginx", "-t"]);
    assert!(!ok);
    assert!(
        err.contains("-i/--stdin is required for containers with -t/--tty=true"),
        "{err}"
    );
    let (ok, _, err) = run(&["web", "--image=nginx", "--pod-running-timeout=0s"]);
    assert!(!ok);
    assert!(
        err.contains("--pod-running-timeout must be higher than zero"),
        "{err}"
    );
}

/// run.go:287-288 (`TestRunValidations`).
#[test]
fn an_image_is_required_and_must_be_a_reference() {
    let (ok, _, err) = run(&["web"]);
    assert!(!ok);
    assert!(err.contains("--image is required"), "{err}");
    let (ok, _, err) = run(&["web", "--image=#"]);
    assert!(!ok);
    assert!(err.contains("Invalid image name"), "{err}");
    let digest = format!(
        "--image=registry.local:5000/a/b:v1@sha256:{}",
        "a".repeat(64)
    );
    let (ok, _, err) = run(&["web", &digest, "--dry-run=client"]);
    assert!(ok, "{err}");
}

/// `waitForPod` runs under `interrupt.New(nil, cancel)` (run.go:468): an
/// interrupt exits 1 at once, without the `--rm` cleanup.
#[test]
fn an_interrupt_while_waiting_exits_one() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (seen, requests) = mpsc::channel();
    std::thread::spawn(move || {
        let mut watches = Vec::new();
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            request.read_line(&mut first).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                request.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            request.read_exact(&mut vec![0; length]).unwrap();
            if first.contains("watch=true") {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n")
                    .unwrap();
                watches.push(stream);
            } else {
                let body = r#"{"metadata":{"resourceVersion":"1"},"items":[]}"#;
                let length = body.len();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
                )
                .unwrap();
            }
            seen.send(first).unwrap();
        }
    });

    let mut child = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "run", "web", "--image=nginx"])
        .args(["--attach", "--rm"])
        .env("KUBECONFIG", "/nonexistent")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let wait = Duration::from_secs(30);
    while !requests.recv_timeout(wait).unwrap().contains("watch=true") {}
    let pid = child.id().to_string();
    assert!(Command::new("kill")
        .args(["-INT", &pid])
        .status()
        .unwrap()
        .success());
    assert_eq!(child.wait().unwrap().code(), Some(1));
    assert!(requests.try_iter().all(|r| !r.starts_with("DELETE")));
}
