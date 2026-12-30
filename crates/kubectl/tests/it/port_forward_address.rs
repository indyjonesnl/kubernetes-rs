//! `kubectl port-forward --address` (client-go tools/portforward
//! `parseAddresses`, `listenOnPort`), run as the binary against a mock server.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::time::Duration;

/// Serve discovery of pods, and a running pod for every other request.
fn serve_pod() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            std::thread::spawn(move || {
                let mut buf = [0; 4096];
                while let Ok(n @ 1..) = stream.read(&mut buf) {
                    let pod = r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p","namespace":"default"},"spec":{"containers":[{"name":"c","image":"i"}]},"status":{"phase":"Running"}}"#;
                    let discovery = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","singularResource":"pod","responseKind":{"group":"","version":"v1","kind":"Pod"},"verbs":["get"]}]}]}]}"#;
                    let request = String::from_utf8_lossy(&buf[..n]);
                    let pod = match request.split_whitespace().nth(1) {
                        Some(p) if p.split('?').next() == Some("/api") => discovery,
                        Some(p) if p.split('?').next() == Some("/apis") => {
                            r#"{"kind":"APIGroupDiscoveryList","items":[]}"#
                        }
                        _ => pod,
                    };
                    write!(
                        stream,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\n\r\n{pod}",
                        pod.len()
                    )
                    .unwrap();
                }
            });
        }
    });
    url
}

/// The first `lines` lines of `port-forward pod/p :80 --address ...`.
fn forwarding(address: &str, lines: usize) -> Vec<String> {
    let cache = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &serve_pod(), "--cache-dir"])
        .arg(cache.path())
        .args(["port-forward", "p", ":80", "--address", address])
        .env("KUBECONFIG", "/nonexistent")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in stdout.lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let read = (0..lines)
        .map_while(|_| rx.recv_timeout(Duration::from_secs(20)).ok())
        .collect();
    child.kill().unwrap();
    child.wait().unwrap();
    read
}

fn port(line: &str) -> &str {
    line.trim_end_matches(" -> 80").rsplit(':').next().unwrap()
}

#[test]
fn a_list_of_addresses_shares_the_port() {
    let lines = forwarding("127.0.0.2,127.0.0.1", 2);
    let port = port(&lines[0]);
    assert_eq!(
        lines,
        [
            format!("Forwarding from 127.0.0.1:{port} -> 80"),
            format!("Forwarding from 127.0.0.2:{port} -> 80"),
        ]
    );
}

#[test]
fn localhost_is_both_loopback_addresses() {
    if TcpListener::bind("[::1]:0").is_err() {
        return;
    }
    let lines = forwarding("localhost", 2);
    let port = port(&lines[0]);
    assert_eq!(
        lines,
        [
            format!("Forwarding from 127.0.0.1:{port} -> 80"),
            format!("Forwarding from [::1]:{port} -> 80"),
        ]
    );
}
