//! `kubectl auth can-i --list` and `kubectl auth whoami`
//! (`kubectl/pkg/cmd/auth/{cani,whoami}.go`).

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
const RULES: &str = r#"{"apiVersion":"authorization.k8s.io/v1","kind":"SelfSubjectRulesReview","status":{
 "incomplete":true,"evaluationError":"webhook down",
 "resourceRules":[
  {"verbs":["create"],"apiGroups":["authorization.k8s.io"],"resources":["selfsubjectaccessreviews","selfsubjectrulesreviews"]},
  {"verbs":["get"],"apiGroups":[""],"resources":["pods"]},
  {"verbs":["list","get"],"apiGroups":[""],"resources":["pods"]},
  {"verbs":["get"],"apiGroups":["apps"],"resources":["deployments/scale"],"resourceNames":["web"]}],
 "nonResourceRules":[{"verbs":["get"],"nonResourceURLs":["/healthz","/api"]}]}}"#;

const WHOAMI: &str = r#"{"apiVersion":"authentication.k8s.io/v1","kind":"SelfSubjectReview","status":{"userInfo":{
 "username":"system:admin","groups":["system:masters","system:authenticated"],"extra":{"b":["2"],"a":["1","x"]}}}}"#;

/// Answers every request with `code` and `body`, recording each request
/// (head and body).
fn serve(code: u16, body: &'static str) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            // The head, then as many body bytes as it announces.
            loop {
                let n = sock.read(&mut buf).unwrap_or(0);
                request.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&request);
                let Some((head, sent)) = text.split_once("\r\n\r\n") else {
                    if n == 0 {
                        break;
                    }
                    continue;
                };
                let length = head
                    .lines()
                    .filter_map(|l| l.split_once(':'))
                    .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if sent.len() >= length || n == 0 {
                    break;
                }
            }
            record
                .lock()
                .unwrap()
                .push(String::from_utf8_lossy(&request).into_owned());
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, seen)
}

/// Runs `kubectl auth <args>` against `url`.
fn auth(url: &str, args: &[&str]) -> (bool, String, String) {
    let out = crate::kubectl()
        .args(["--server", url, "--token", "t", "auth"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8(out.stderr).unwrap(),
    )
}

/// `printStatus`: the rules broken down, compacted and sorted by their
/// `String()`, non-resource URLs one per line.
#[test]
fn list_prints_the_compacted_rules() {
    let (url, seen) = serve(201, RULES);
    let (ok, stdout, stderr) = auth(&url, &["can-i", "--list", "-n", "team"]);
    assert!(ok, "{stderr}");
    assert_eq!(
        stdout,
        "\
Resources                                       Non-Resource URLs   Resource Names   Verbs
selfsubjectaccessreviews.authorization.k8s.io   []                  []               [create]
selfsubjectrulesreviews.authorization.k8s.io    []                  []               [create]
pods                                            []                  []               [get list]
                                                [/api]              []               [get]
                                                [/healthz]          []               [get]
deployments.apps/scale                          []                  [web]            [get]
"
    );
    assert_eq!(
        stderr,
        "Warning: the list may be incomplete: webhook down\n"
    );
    let seen = seen.lock().unwrap();
    assert!(
        seen[0].starts_with("POST /apis/authorization.k8s.io/v1/selfsubjectrulesreviews "),
        "{seen:?}"
    );
    assert!(
        seen[0].contains(r#""spec":{"namespace":"team"}"#),
        "{seen:?}"
    );
}

#[test]
fn list_without_headers() {
    let (url, _) = serve(201, RULES);
    let (ok, stdout, stderr) = auth(&url, &["can-i", "--list", "--no-headers"]);
    assert!(ok, "{stderr}");
    assert!(stdout.starts_with("selfsubjectaccessreviews."), "{stdout}");
    assert_eq!(stdout.lines().count(), 6, "{stdout}");
}

/// `printTableSelfSubjectAccessReview`.
#[test]
fn whoami_prints_the_attribute_table() {
    let (url, _) = serve(201, WHOAMI);
    let (ok, stdout, stderr) = auth(&url, &["whoami"]);
    assert!(ok, "{stderr}");
    assert_eq!(
        stdout,
        "\
ATTRIBUTE   VALUE
Username    system:admin
Groups      [system:masters system:authenticated]
Extra: a    [1 x]
Extra: b    [2]
"
    );
}

#[test]
fn whoami_explains_a_refusal() {
    let (url, _) = serve(403, "{}");
    let (ok, _, stderr) = auth(&url, &["whoami"]);
    assert!(!ok);
    assert!(
        stderr.contains(
            "the selfsubjectreviews API is not enabled in the cluster or you do not have permission to call it"
        ),
        "{stderr}"
    );
}

/// A 404 is retried on the beta and then the alpha API.
#[test]
fn whoami_falls_back_to_the_older_apis() {
    let (url, seen) = serve(404, "{}");
    let (ok, _, stderr) = auth(&url, &["whoami"]);
    assert!(!ok);
    assert!(
        stderr.contains("the selfsubjectreviews API is not enabled in the cluster"),
        "{stderr}"
    );
    let seen = seen.lock().unwrap();
    let paths: Vec<&str> = seen
        .iter()
        .filter_map(|r| r.split_whitespace().nth(1))
        .collect();
    assert_eq!(
        paths,
        ["v1", "v1beta1", "v1alpha1"]
            .map(|v| format!("/apis/authentication.k8s.io/{v}/selfsubjectreviews"))
    );
}

#[test]
fn whoami_refuses_an_unknown_output_format() {
    let (url, _) = serve(201, WHOAMI);
    let (ok, stdout, stderr) = auth(&url, &["whoami", "-o", "wide"]);
    assert!(!ok, "{stdout}");
    assert!(
        stderr.contains("unable to match a printer suitable for the output format \"wide\""),
        "{stderr}"
    );
}
