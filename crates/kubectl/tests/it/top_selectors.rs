//! `kubectl top` selector parsing and the `verifyEmptyMetrics` pod list
//! (release-1.35 `pkg/cmd/top/{top_pod.go,top_node.go}`).

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

const APIS: &str = r#"{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"metrics.k8s.io","versions":[{"groupVersion":"metrics.k8s.io/v1beta1","version":"v1beta1"}],"preferredVersion":{"groupVersion":"metrics.k8s.io/v1beta1","version":"v1beta1"}}]}"#;
const EMPTY: &str = r#"{"kind":"List","apiVersion":"v1","metadata":{},"items":[]}"#;

/// Runs `kubectl top <args>` against a server with no metrics and no pods.
fn top(args: &[&str]) -> (bool, String, Vec<String>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let target = request.split_whitespace().nth(1).unwrap_or("/");
            record.lock().unwrap().push(target.to_string());
            let body = if target.starts_with("/apis?") || target == "/apis" {
                APIS
            } else {
                EMPTY
            };
            let _ = write!(
                sock,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    let cache = tempfile::tempdir().unwrap();
    let out = crate::kubectl()
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .arg("top")
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let requests = seen.lock().unwrap().clone();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        requests,
    )
}

#[test]
fn a_malformed_selector_fails_before_any_request() {
    for (args, message) in [
        (
            &["pod", "-l", "a=b=c"][..],
            "found '=', expected: ',' or 'end of string'",
        ),
        (
            &["node", "-l", "a=b=c"][..],
            "found '=', expected: ',' or 'end of string'",
        ),
        (
            &["pod", "--field-selector", "status.phase"][..],
            "invalid selector: 'status.phase'; can't understand 'status.phase'",
        ),
    ] {
        let (ok, stderr, requests) = top(args);
        assert!(!ok, "{args:?}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
        assert!(requests.is_empty(), "{args:?}: {requests:?}");
    }
}

/// `labelSelector.String()` is what goes on the wire: sorted requirements.
#[test]
fn selectors_are_sent_in_their_canonical_form() {
    let (_, stderr, requests) = top(&["pod", "-l", "b=2, a=1", "--field-selector", ""]);
    assert!(
        requests
            .iter()
            .any(|r| r
                == "/apis/metrics.k8s.io/v1beta1/namespaces/default/pods?labelSelector=a=1,b=2"),
        "{requests:?} {stderr}"
    );
}

/// `verifyEmptyMetrics` lists `o.PodClient.Pods(o.Namespace)` even under `-A`.
#[test]
fn all_namespaces_with_no_metrics_checks_the_current_namespaces_pods() {
    let (ok, stderr, requests) = top(&["pod", "-A"]);
    assert!(ok, "{stderr}");
    assert_eq!(stderr, "No resources found\n");
    assert!(
        requests
            .iter()
            .any(|r| r == "/api/v1/namespaces/default/pods"),
        "{requests:?}"
    );
    assert!(
        !requests.iter().any(|r| r == "/api/v1/pods"),
        "{requests:?}"
    );
}
