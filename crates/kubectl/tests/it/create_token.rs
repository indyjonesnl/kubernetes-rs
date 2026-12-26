//! `kubectl create token`
//! (staging/src/k8s.io/kubectl/pkg/cmd/create/create_token.go).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::create::{build_token_request, execute_subcommand};
use kubernetes_rs_kubectl::types::CreateCommands;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Output;
use std::sync::{Arc, Mutex};

/// `kubectl create token <args>` against a server that issues `tok` to every
/// request, and the request bodies it received.
fn token(args: &[&str]) -> (Output, Vec<Value>) {
    let (output, seen) = token_requests(args);
    (output, seen.into_iter().map(|(_, body)| body).collect())
}

/// [`token`], with each request's request line.
fn token_requests(args: &[&str]) -> (Output, Vec<(String, Value)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let bodies = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0; 4096];
            let body = loop {
                let n = stream.read(&mut chunk).unwrap();
                request.extend_from_slice(&chunk[..n]);
                let text = String::from_utf8_lossy(&request).into_owned();
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let length = head
                        .lines()
                        .filter_map(|l| l.split_once(':'))
                        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                        .map_or(0, |(_, v)| v.trim().parse::<usize>().unwrap());
                    if body.len() >= length {
                        break body.to_string();
                    }
                }
                if n == 0 {
                    break String::new();
                }
            };
            bodies.lock().unwrap().push((
                String::from_utf8_lossy(&request)
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .to_string(),
                serde_json::from_str(&body).unwrap_or(Value::Null),
            ));
            let response =
                json!({"metadata": {"name": "sa"}, "status": {"token": "tok"}}).to_string();
            write!(
                stream,
                "HTTP/1.1 201 Created\r\ncontent-type: application/json\r\n\
                 connection: close\r\ncontent-length: {}\r\n\r\n{response}",
                response.len()
            )
            .unwrap();
        }
    });
    let output = crate::kubectl()
        .args(["--server", &url, "create", "token"])
        .args(args)
        .output()
        .unwrap();
    let seen = seen.lock().unwrap().clone();
    (output, seen)
}

fn stdout(args: &[&str]) -> String {
    let (output, _) = token(args);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// `term.IsTerminal(o.Out)`: piped output is the bare token.
#[test]
fn a_piped_token_has_no_newline() {
    assert_eq!(stdout(&["sa"]), "tok");
}

/// `PrintFlags.OutputFlagSpecified`: the whole TokenRequest is printed.
#[test]
fn output_prints_the_token_request() {
    let printed: Value = serde_json::from_str(&stdout(&["sa", "-o", "json"])).unwrap();
    assert_eq!(printed["apiVersion"], "authentication.k8s.io/v1");
    assert_eq!(printed["kind"], "TokenRequest");
    assert_eq!(printed["status"]["token"], "tok");
    assert_eq!(
        stdout(&["sa", "--output=name"]),
        "tokenrequest.authentication.k8s.io/sa\n"
    );
    assert_eq!(stdout(&["sa", "-ojsonpath={.status.token}"]), "tok");
}

/// `Complete` builds the printer before anything is sent.
#[test]
fn an_unknown_output_format_sends_nothing() {
    let (output, seen) = token(&["sa", "-o", "bogus"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr)
        .contains("unable to match a printer suitable for the output format \"bogus\""));
    assert_eq!(seen, Vec::<Value>::new());
}

/// `TokenOptions.Validate`: the name is checked before anything is sent.
#[test]
fn an_empty_name_sends_nothing() {
    let (output, seen) = token(&[""]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("service account name is required"));
    assert_eq!(seen, Vec::<Value>::new());
}

/// `Namespace()` never returns an empty string for an empty `--namespace`.
#[test]
fn an_empty_namespace_flag_keeps_the_current_namespace() {
    let (_, current) = token_requests(&["sa"]);
    let (output, seen) = token_requests(&["sa", "--namespace="]);
    assert!(output.status.success());
    assert_eq!(seen[0].0, current[0].0);
    assert!(!seen[0].0.contains("/namespaces//"), "{}", seen[0].0);
}

/// `TokenOptions.Validate`, with no namespace at all to fall back to.
#[tokio::test]
async fn no_namespace_is_refused() {
    let cmd = CreateCommands::Token {
        name: "sa".to_string(),
        audience: Vec::new(),
        duration: None,
        bound_object_kind: None,
        bound_object_name: None,
        bound_object_uid: None,
        namespace: None,
        output: None,
    };
    // Nothing listens: reaching the server would be another error.
    let client = ApiClient::new("http://127.0.0.1:1", false, None).unwrap();
    let err = execute_subcommand(&client, &cmd, "", false)
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "--namespace is required");
}

#[test]
fn duration_is_a_go_duration_and_zero_is_left_to_the_server() {
    for (duration, seconds) in [("1h30m", json!(5400)), ("0", Value::Null)] {
        let (_, seen) = token(&["sa", "--duration", duration]);
        assert_eq!(seen[0]["spec"]["expirationSeconds"], seconds, "{duration}");
    }
}

/// `TokenOptions.Validate`, and pflag's refusal of a bad `--duration`.
#[test]
fn token_flags_are_validated() {
    type Case<'a> = (
        &'a [&'a str],
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
        &'a str,
    );
    let cases: &[Case] = &[
        (&[], Some("-1s"), None, None, None, "--duration must be greater than or equal to 0"),
        (&[], Some("1500ms"), None, None, None, "--duration cannot be expressed in units less than seconds"),
        (&[], Some("120"), None, None, None, "invalid argument \"120\" for \"--duration\" flag: time: missing unit in duration \"120\""),
        (&[""], None, None, None, None, "--audience must not be an empty string"),
        (&[], None, None, Some("a"), None, "--bound-object-name can only be set if --bound-object-kind is provided"),
        (&[], None, None, None, Some("u"), "--bound-object-uid can only be set if --bound-object-kind is provided"),
        (&[], None, Some("Foo"), Some("a"), None, "supported --bound-object-kind values are Node, Pod, Secret"),
        (&[], None, Some("Pod"), None, None, "--bound-object-name is required if --bound-object-kind is provided"),
    ];
    for (audiences, duration, kind, name, uid, want) in cases {
        let audiences: Vec<String> = audiences.iter().map(|a| a.to_string()).collect();
        let err = build_token_request(&audiences, *duration, *kind, *name, *uid).unwrap_err();
        assert_eq!(err.to_string(), *want);
    }
    // `len(..) == 0` and `UID` `omitempty`.
    let body = build_token_request(&[], None, Some(""), Some(""), Some("")).unwrap();
    assert_eq!(body["spec"], json!({}));
    let body = build_token_request(&[], None, Some("Node"), Some("n"), Some("")).unwrap();
    assert_eq!(
        body["spec"]["boundObjectRef"],
        json!({"kind": "Node", "apiVersion": "v1", "name": "n"})
    );
}
