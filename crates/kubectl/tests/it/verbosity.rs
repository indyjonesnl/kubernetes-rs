//! `-v/--v`: client-go's debugging round tripper
//! (`client-go/transport/round_trippers.go`) and the request/response body
//! logs of `rest/request.go` `logBody`.

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

const BODY: &str = "{\"major\":\"1\",\"minor\":\"35\",\"gitVersion\":\"v1.35.0\"}\n";

async fn start() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let svc = service_fn(|request: Request<Incoming>| async move {
                    let mut response = Response::new(Full::new(Bytes::from(BODY)));
                    if request.uri().path() == "/moved" {
                        *response.status_mut() = hyper::StatusCode::TEMPORARY_REDIRECT;
                        response
                            .headers_mut()
                            .insert("location", "/version".parse().unwrap());
                    }
                    Ok::<_, std::convert::Infallible>(response)
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    url
}

/// stderr of `kubectl <verbosity> get --raw /version`.
async fn stderr(verbosity: &[&str]) -> String {
    run(verbosity, &["get", "--raw", "/version"]).await.1
}

/// stdout and stderr of a successful `kubectl <verbosity> <command>`.
async fn run(verbosity: &[&str], command: &[&str]) -> (String, String) {
    let server = start().await;
    let cache = tempfile::tempdir().unwrap();
    let out = tokio::process::Command::from(crate::kubectl())
        .args(["--server", &server, "--token", "sekrit", "--cache-dir"])
        .arg(cache.path())
        .args(verbosity)
        .args(command)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stderr}");
    (String::from_utf8(out.stdout).unwrap(), stderr)
}

#[tokio::test]
async fn below_six_logs_nothing() {
    assert_eq!(stderr(&["-v=5"]).await, "");
}

/// `get --raw` is `Request.Stream`, which logs no response body.
#[tokio::test]
async fn streamed_responses_have_no_body_log() {
    let (stdout, log) = run(&["-v=8"], &["get", "--raw", "/version"]).await;
    assert_eq!(stdout, BODY);
    assert!(!log.contains("\"Response Body\""), "{log}");
}

/// `levelsV6`: one "Response" line with verb, url, status and duration.
#[tokio::test]
async fn six_logs_url_status_and_timing() {
    let log = stderr(&["--v=6"]).await;
    assert_eq!(log.lines().count(), 1, "{log}");
    assert!(log.starts_with('I'), "{log}");
    assert!(
        log.contains("] \"Response\" verb=\"GET\" url=\"http://"),
        "{log}"
    );
    assert!(
        log.contains("/version\" status=\"200 OK\" milliseconds="),
        "{log}"
    );
}

/// `levelsV7`: the request with masked headers; no response headers.
#[tokio::test]
async fn seven_logs_masked_request_headers() {
    let log = stderr(&["-v", "7"]).await;
    assert!(log.contains("] \"Request\" verb=\"GET\" url="), "{log}");
    assert!(log.contains("headers=<\n\t"), "{log}");
    assert!(log.contains("\tAuthorization: Bearer <masked>\n"), "{log}");
    assert!(log.contains("\tKubectl-Command: kubectl get\n"), "{log}");
    assert!(!log.contains("sekrit"), "{log}");
    assert!(
        log.contains("] \"Response\" status=\"200 OK\" milliseconds="),
        "{log}"
    );
    assert!(!log.contains("Content-Length"), "{log}");
}

/// `levelsV8` plus `logBody`.
#[tokio::test]
async fn eight_logs_response_headers_and_bodies() {
    // `version` reads its response through `Request.Do`.
    let (_, log) = run(&["-v=8"], &["version"]).await;
    assert!(log.contains("] \"Request Body\" body=\"\"\n"), "{log}");
    assert!(log.contains("\tContent-Length: "), "{log}");
    let body = format!("] \"Response Body\" body=<\n\t{BODY} >\n");
    assert!(log.contains(&body), "{log}");
}

/// `levelsV9`: the curl command replaces verb, URL and headers of the request.
#[tokio::test]
async fn nine_logs_a_curl_command() {
    let log = stderr(&["-v=9"]).await;
    assert!(
        log.contains("] \"Request\" curlCommand=<\n\tcurl -v -XGET "),
        "{log}"
    );
    assert!(
        log.contains(" -H \"Authorization: Bearer <masked>\""),
        "{log}"
    );
    assert!(!log.contains("sekrit"), "{log}");
    assert!(log.contains("] \"Response\" verb=\"GET\" url="), "{log}");
}

/// Every round trip of a redirect passes the round tripper: Go's `http.Client`
/// follows redirects above it.
#[tokio::test]
async fn each_redirect_hop_is_logged() {
    let (stdout, log) = run(&["-v=6"], &["get", "--raw", "/moved"]).await;
    assert_eq!(stdout, BODY);
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 2, "{log}");
    assert!(
        lines[0].contains("/moved\" status=\"307 Temporary Redirect\""),
        "{log}"
    );
    assert!(lines[1].contains("/version\" status=\"200 OK\""), "{log}");
}

/// klog's `-vmodule` (`parseModuleSpec`, klog.go): `V()` in a file is enabled
/// by the global `-v` or by the first pattern matching the file's name, so
/// `round_trippers` turns the request log on without `-v`.
#[tokio::test]
async fn vmodule_enables_the_round_tripper_alone() {
    let (_, log) = run(&["--vmodule=round_trippers=8"], &["version"]).await;
    assert!(log.contains("] \"Request\" verb=\"GET\""), "{log}");
    assert!(log.contains("] \"Response\" status=\"200 OK\""), "{log}");
    assert!(!log.contains("Body\" body="), "{log}");
}

/// `logBody` is in `rest/request.go`: the pattern `request` selects it, and
/// nothing of the round tripper.
#[tokio::test]
async fn vmodule_enables_the_body_log_alone() {
    let (_, log) = run(&["--vmodule", "requ*=8"], &["version"]).await;
    assert!(log.contains("] \"Response Body\" body="), "{log}");
    assert!(!log.contains("] \"Response\" "), "{log}");
    assert!(!log.contains("] \"Request\" "), "{log}");
}

/// A later `--vmodule` replaces the earlier one (`moduleSpec.Set`), and `-v`
/// still applies to the files no pattern raises.
#[tokio::test]
async fn the_last_vmodule_wins_and_adds_to_v() {
    let log = stderr(&["--vmodule=round_trippers=7", "--vmodule=other=9"]).await;
    assert_eq!(log, "");
    let log = stderr(&["-v=6", "--vmodule=round_trippers=1"]).await;
    assert_eq!(log.lines().count(), 1, "{log}");
}

#[tokio::test]
async fn log_flush_frequency_is_a_duration() {
    assert_eq!(stderr(&["--log-flush-frequency=1m30s"]).await, "");
}

/// The flag errors of klog's `parseModuleSpec` and of `DurationVar`.
#[tokio::test]
async fn bad_logging_flag_values_are_refused() {
    for (flag, want) in [
        (
            "--vmodule=round_trippers",
            "syntax error: expect comma-separated list of filename=N",
        ),
        (
            "--vmodule=a=x",
            "syntax error: expect comma-separated list of filename=N",
        ),
        ("--vmodule=a=-1", "negative value for vmodule level"),
        ("--log-flush-frequency=5", "missing unit in duration"),
    ] {
        let out = tokio::process::Command::from(crate::kubectl())
            .args([flag, "options"])
            .output()
            .await
            .unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success(), "{flag}");
        assert!(stderr.contains(want), "{flag}: {stderr}");
    }
}
