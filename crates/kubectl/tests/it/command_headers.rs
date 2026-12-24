//! The `Kubectl-Command` and `Kubectl-Session` request headers (KEP-859,
//! `cli-runtime/pkg/genericclioptions/command_headers.go`).

use std::sync::{Arc, Mutex};

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// (`Kubectl-Command`, `Kubectl-Session`) of each request.
type Seen = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;

async fn start() -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let seen = seen2.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let header = |name: &str| {
                        req.headers()
                            .get(name)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string)
                    };
                    seen.lock()
                        .unwrap()
                        .push((header("Kubectl-Command"), header("Kubectl-Session")));
                    async move {
                        Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from(
                            "ok",
                        ))))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (url, seen)
}

async fn kubectl(server: &str, args: &[&str]) {
    let cache = tempfile::tempdir().unwrap();
    tokio::process::Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server, "--cache-dir"])
        .arg(cache.path())
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .await
        .unwrap();
}

#[tokio::test]
async fn requests_carry_the_command_path_and_one_session_per_invocation() {
    let (url, seen) = start().await;
    kubectl(&url, &["get", "--raw", "/healthz"]).await;
    // The alias `cani` is reported under the command's name.
    kubectl(&url, &["auth", "can-i", "get", "pods"]).await;

    let seen = seen.lock().unwrap().clone();
    let commands: Vec<_> = seen.iter().filter_map(|r| r.0.clone()).collect();
    assert_eq!(commands.len(), seen.len(), "{seen:?}");
    assert_eq!(commands.first().unwrap(), "kubectl get");
    assert_eq!(commands.last().unwrap(), "kubectl auth can-i");

    let first = seen.first().unwrap().1.clone().unwrap();
    let last = seen.last().unwrap().1.clone().unwrap();
    assert_eq!(first.len(), 36, "{first}");
    assert_ne!(first, last);
}

#[tokio::test]
async fn proxy_sends_no_command_headers() {
    let (url, seen) = start().await;
    let mut proxy = tokio::process::Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "proxy", "--port=0"])
        .env("KUBECONFIG", "/nonexistent")
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    // `Starting to serve on 127.0.0.1:PORT`
    let mut line = String::new();
    let mut stdout = tokio::io::BufReader::new(proxy.stdout.take().unwrap());
    tokio::io::AsyncBufReadExt::read_line(&mut stdout, &mut line)
        .await
        .unwrap();
    let address = line.trim().rsplit(' ').next().unwrap();
    reqwest::get(format!("http://{address}/healthz"))
        .await
        .unwrap();
    assert_eq!(seen.lock().unwrap().as_slice(), [(None, None)]);
}
