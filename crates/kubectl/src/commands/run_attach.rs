//! The parts of `kubectl run` that outlive the create: `--expose`, `--attach`
//! (`-i`/`-t`), `--rm` and `--leave-stdin-open`. Ported from release-1.35
//! `staging/src/k8s.io/kubectl/pkg/cmd/run/run.go`.

use crate::commands::exec::{find_or_default_container, Target, DEFAULT_CONTAINER_ANNOTATION_NAME};
use crate::commands::logs::LogsArgs;
use crate::commands::run::{parse_labels, RunPodParams};
use anyhow::{bail, Result};
use futures::StreamExt;
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::{json, Value};
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Once;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};

/// The `RunOptions` fields the pod generator does not read.
#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    pub attach: bool,
    pub expose: bool,
    pub remove: bool,
    pub quiet: bool,
    /// `--pod-running-timeout`.
    pub timeout: Duration,
}

/// The flag checks of `RunOptions.Run` (run.go:246-289) that involve attach and
/// expose.
pub fn validate(p: &RunPodParams, o: &RunOptions, dry_run: bool) -> Result<()> {
    if o.expose && p.port.is_none() {
        bail!("--port must be set when exposing a service");
    }
    if !o.attach && o.remove {
        bail!("--rm should only be used for attached containers");
    }
    if o.attach && dry_run {
        bail!("--dry-run=[server|client] can't be used with attached containers options (--attach, --stdin, or --tty)");
    }
    Ok(())
}

/// `RunOptions.generateService` (run.go:575-622) through `ServiceGeneratorV2`
/// (`pkg/generate/versioned/service.go:80`): the selector is `--labels`, or
/// `run=NAME`.
pub fn generate_service(p: &RunPodParams, port: u16) -> Result<Value> {
    let labels = p.labels.as_deref().filter(|l| !l.is_empty());
    let selector = match labels {
        Some(l) => parse_labels(l)?,
        None => std::iter::once(("run".to_string(), p.name.clone())).collect(),
    };
    let mut metadata = json!({"name": p.name});
    if let Some(l) = labels {
        metadata["labels"] = json!(parse_labels(l)?);
    }
    Ok(json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": metadata,
        "spec": {
            "selector": selector,
            "ports": [{"port": port, "protocol": "TCP", "targetPort": port}],
        },
    }))
}

/// A pod that failed after attach (`uexec.CodeExitError`, run.go:398-413).
#[derive(Debug)]
pub struct PodExit {
    pub message: String,
    pub code: i32,
}

impl std::fmt::Display for PodExit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PodExit {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Condition {
    RunningAndReady,
    Completed,
    Succeeded,
}

/// `podRunningAndReady`, `podCompleted` and `podSucceeded` (run.go:680-760).
/// `Ok(true)` ends the wait; a finished pod also ends the wait for a running
/// one (`ErrPodCompleted`, which `handleAttachPod` tolerates).
pub fn condition_met(c: Condition, event: &str, pod: &Value) -> Result<bool> {
    if event == "DELETED" {
        bail!("pods \"\" not found");
    }
    let phase = pod["status"]["phase"].as_str().unwrap_or("");
    Ok(match c {
        Condition::Completed => matches!(phase, "Failed" | "Succeeded"),
        Condition::Succeeded => phase == "Succeeded",
        Condition::RunningAndReady => match phase {
            "Failed" | "Succeeded" => true,
            "Running" => pod["status"]["conditions"].as_array().is_some_and(|cs| {
                cs.iter()
                    .any(|c| c["type"] == "Ready" && c["status"] == "True")
            }),
            _ => false,
        },
    })
}

/// `waitForPod` (run.go:446-477): list the pod, then watch it until `c` holds.
///
/// `UntilWithSync` runs a reflector, which never hands an API error to the
/// condition: a failed list, a failed watch and every watch `ERROR` event are
/// logged and followed by a relist with backoff (`RunWithContext`,
/// `DefaultWatchErrorHandler`, client-go/tools/cache/reflector.go). Only the
/// condition's own error and the timeout end the wait.
pub async fn wait_for_pod(
    client: &ApiClient,
    namespace: &str,
    name: &str,
    timeout: Duration,
    c: Condition,
) -> Result<Value> {
    wait_for_pod_until(client, namespace, name, timeout, |event, pod| {
        condition_met(c, event, pod)
    })
    .await
}

/// [`wait_for_pod`] with the condition as a function of the event and the pod.
pub(crate) async fn wait_for_pod_until(
    client: &ApiClient,
    namespace: &str,
    name: &str,
    timeout: Duration,
    mut met: impl FnMut(&str, &Value) -> Result<bool>,
) -> Result<Value> {
    let path = format!("/api/v1/namespaces/{namespace}/pods?fieldSelector=metadata.name%3D{name}");
    let wait = async {
        // The reflector's backoff: 800ms, doubling up to 30s.
        let mut delay = Duration::from_millis(800);
        let mut seen = false;
        loop {
            'attempt: {
                let list: Value = match client.get(&path).await {
                    Ok(list) => list,
                    Err(e) => {
                        eprintln!("error: failed to list *v1.Pod: {}", get_error(e));
                        break 'attempt;
                    }
                };
                let items = list["items"].as_array().map_or(&[][..], Vec::as_slice);
                // The pod went away between two lists: the informer deletes it.
                if seen && items.is_empty() {
                    met("DELETED", &Value::Null)?;
                }
                for pod in items {
                    seen = true;
                    if met("ADDED", pod)? {
                        return Ok(pod.clone());
                    }
                }
                let rv = list["metadata"]["resourceVersion"].as_str().unwrap_or("");
                let watch = format!("{path}&watch=true&resourceVersion={rv}");
                let resp = match client.get_stream(&watch).await {
                    Ok(resp) => resp,
                    Err(e) => {
                        eprintln!("error: failed to watch *v1.Pod: {}", get_error(e));
                        break 'attempt;
                    }
                };
                let mut stream = resp.bytes_stream();
                let mut buf: Vec<u8> = Vec::new();
                while let Some(Ok(chunk)) = stream.next().await {
                    buf.extend_from_slice(&chunk);
                    while let Some(i) = buf.iter().position(|&b| b == b'\n') {
                        let line: Vec<u8> = buf.drain(..=i).collect();
                        let event: Value = serde_json::from_slice(&line)?;
                        let kind = event["type"].as_str().unwrap_or("");
                        if kind == "BOOKMARK" {
                            continue;
                        }
                        if kind == "ERROR" {
                            // An expired watch is routine (`isExpiredError`).
                            if event["object"]["code"] != 410 {
                                let message = event["object"]["message"].as_str();
                                eprintln!(
                                    "error: failed to watch *v1.Pod: {}",
                                    message.unwrap_or("unknown error")
                                );
                            }
                            break 'attempt;
                        }
                        seen = kind != "DELETED";
                        if met(kind, &event["object"])? {
                            return Ok(event["object"].clone());
                        }
                    }
                }
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    };
    // interrupt.New(nil, cancel).Run (run.go:468-474).
    exit_on_signal_while_waiting();
    WAITING.store(true, Ordering::SeqCst);
    let result = tokio::time::timeout(timeout, wait).await;
    WAITING.store(false, Ordering::SeqCst);
    match result {
        Ok(result) => result,
        Err(_) => bail!("timed out waiting for the condition"),
    }
}

static WAITING: AtomicBool = AtomicBool::new(false);

/// `interrupt.Handler` with no `final` (pkg/util/interrupt/interrupt.go): a
/// termination signal during the wait cancels it and exits 1 at once, so the
/// deferred `--rm` cleanup does not run. Tokio cannot give a signal back its
/// default action, so outside the wait this exits with the status a death by
/// that signal has.
fn exit_on_signal_while_waiting() {
    static LISTEN: Once = Once::new();
    LISTEN.call_once(|| {
        for (kind, number) in [
            (SignalKind::hangup(), 1),
            (SignalKind::interrupt(), 2),
            (SignalKind::quit(), 3),
            (SignalKind::terminate(), 15),
        ] {
            let Ok(mut signals) = signal(kind) else {
                continue;
            };
            tokio::spawn(async move {
                if signals.recv().await.is_some() {
                    let waiting = WAITING.load(Ordering::SeqCst);
                    std::process::exit(if waiting { 1 } else { 128 + number });
                }
            });
        }
    });
}

fn get_error(e: GetError) -> anyhow::Error {
    match e {
        GetError::NotFound(s) => anyhow::Error::from(s),
        GetError::Other(e) => e,
    }
}

/// `logOpts` (run.go:534-552, debug.go): the logs of `container`, or of the
/// default one when it is empty.
pub(crate) async fn print_logs(
    client: &ApiClient,
    namespace: &str,
    name: &str,
    pod: &Value,
    container: &str,
    timeout: Duration,
    quiet: bool,
) -> Result<()> {
    let container = find_or_default_container(pod, container, quiet, &mut std::io::stderr())?;
    let args = LogsArgs {
        resources: vec![name.to_string()],
        namespace: namespace.to_string(),
        selector: None,
        container: Some(container),
        all_containers: false,
        all_pods: false,
        prefix: false,
        follow: false,
        previous: false,
        timestamps: false,
        limit_bytes: 0,
        tail: None,
        since_time: None,
        since: None,
        ignore_errors: false,
        max_log_requests: 5,
        pod_running_timeout: timeout,
        insecure_skip_tls_verify_backend: false,
    };
    crate::commands::logs::print_pod_logs(client, pod, &args).await
}

/// `AttachOptions.reattachMessage` (attach.go:354-362). The message has no
/// namespace, and its command is "kubectl attach" for `run` too:
/// `CommandName: cmd.Parent().CommandPath() + " attach"` (run.go:339).
fn reattach_message(pod: &Value) -> Option<String> {
    if pod["spec"]["restartPolicy"] != "Always" {
        return None;
    }
    let name = pod["metadata"]["name"].as_str()?;
    let container = pod["metadata"]["annotations"][DEFAULT_CONTAINER_ANNOTATION_NAME]
        .as_str()
        .or_else(|| pod["spec"]["containers"][0]["name"].as_str())?;
    Some(format!(
        "Session ended, resume using 'kubectl attach {name} -c {container} -i -t' command when the pod is running"
    ))
}

/// The attach branch of `RunOptions.Run` (run.go:341-415) with
/// `handleAttachPod` (run.go:470-493). In release-1.35 it reads no logs before
/// attaching: `logOpts` runs only for a finished pod or a failed attach, and
/// without `sinceTime`.
pub async fn attach(
    client: &ApiClient,
    namespace: &str,
    p: &RunPodParams,
    o: &RunOptions,
) -> Result<()> {
    let pod = wait_for_pod(
        client,
        namespace,
        &p.name,
        o.timeout,
        Condition::RunningAndReady,
    )
    .await?;
    let phase = pod["status"]["phase"].as_str().unwrap_or("");
    if phase == "Succeeded" || phase == "Failed" {
        print_logs(client, namespace, &p.name, &pod, "", o.timeout, o.quiet).await?;
    } else {
        let target = Target {
            resource_name: Some(&p.name),
            filenames: &[],
            namespace,
            timeout: o.timeout,
            enforce_namespace: false,
        };
        match crate::commands::attach::execute(client, &target, None, p.tty, p.stdin, o.quiet).await
        {
            Ok(()) => {
                let raw = p.tty && std::io::stdin().is_terminal();
                if let Some(message) = reattach_message(&pod).filter(|_| !o.quiet && p.stdin && raw)
                {
                    println!("{message}");
                }
            }
            Err(e) => {
                eprintln!(
                    "warning: couldn't attach to pod/{}, falling back to streaming logs: {e}",
                    p.name
                );
                print_logs(client, namespace, &p.name, &pod, "", o.timeout, o.quiet).await?;
            }
        }
    }

    let condition = match p.restart.as_str() {
        "Never" => Condition::Completed,
        "OnFailure" => Condition::Succeeded,
        _ => return Ok(()),
    };
    if p.leave_stdin_open {
        return Ok(());
    }
    let pod = wait_for_pod(client, namespace, &p.name, o.timeout, condition).await?;
    exit_status(namespace, &p.name, &pod)
}

/// The phase switch that ends `RunOptions.Run` (run.go:392-415).
pub fn exit_status(namespace: &str, name: &str, pod: &Value) -> Result<()> {
    match pod["status"]["phase"].as_str().unwrap_or("") {
        "Succeeded" => Ok(()),
        "Failed" => {
            let state = &pod["status"]["containerStatuses"][0]["state"]["terminated"];
            match state["exitCode"].as_i64() {
                Some(code) if code != 0 => Err(PodExit {
                    message: format!(
                        "pod {namespace}/{name} terminated ({})\n{}",
                        state["reason"].as_str().unwrap_or(""),
                        state["message"].as_str().unwrap_or("")
                    ),
                    code: code as i32,
                }
                .into()),
                _ => bail!("pod {namespace}/{name} failed with unknown exit code"),
            }
        }
        phase => bail!("pod {namespace}/{name} left in phase {phase}"),
    }
}

/// `removeCreatedObjects` (run.go:420-443): delete without waiting, ignoring
/// what is already gone.
pub async fn remove(
    client: &ApiClient,
    namespace: &str,
    name: &str,
    service: bool,
    quiet: bool,
) -> Result<()> {
    let mut objects = vec![("pod", "pods")];
    if service {
        objects.push(("service", "services"));
    }
    for (kind, resource) in objects {
        let status = client
            .delete_with_options(
                &format!("/api/v1/namespaces/{namespace}/{resource}/{name}"),
                &[("propagationPolicy".to_string(), "Background".to_string())],
                None,
            )
            .await?;
        if !quiet && status.as_u16() != 404 {
            println!("{kind} \"{name}\" deleted from {namespace} namespace");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> RunPodParams {
        RunPodParams {
            name: "web".into(),
            ..Default::default()
        }
    }

    #[test]
    fn attach_flags_are_validated() {
        let check =
            |o: RunOptions, dry_run| validate(&params(), &o, dry_run).unwrap_err().to_string();
        let expose = RunOptions {
            expose: true,
            ..Default::default()
        };
        assert_eq!(
            check(expose, false),
            "--port must be set when exposing a service"
        );
        let rm = RunOptions {
            remove: true,
            ..Default::default()
        };
        assert_eq!(
            check(rm, false),
            "--rm should only be used for attached containers"
        );
        let attach = RunOptions {
            attach: true,
            ..Default::default()
        };
        assert!(check(attach, true).starts_with("--dry-run=[server|client]"));
    }

    #[test]
    fn the_service_selects_the_labels_or_the_run_label() {
        let service = generate_service(&params(), 80).unwrap();
        assert_eq!(service["spec"]["selector"], json!({"run": "web"}));
        assert!(service["metadata"].get("labels").is_none());
        let labelled = RunPodParams {
            labels: Some("app=x".into()),
            ..params()
        };
        let service = generate_service(&labelled, 80).unwrap();
        assert_eq!(service["spec"]["selector"], json!({"app": "x"}));
        assert_eq!(service["metadata"]["labels"], json!({"app": "x"}));
    }

    /// Answers the n-th connection with the n-th status and body.
    async fn serve(answers: Vec<(&'static str, Value)>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            for (status, body) in answers {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).await.unwrap();
                let body = format!("{body}\n");
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        url
    }

    /// An expired watch and a refused one both relist, as the reflector does.
    #[tokio::test]
    async fn watch_errors_relist() {
        for code in [410, 403] {
            let empty = json!({"metadata": {"resourceVersion": "1"}, "items": []});
            let error = json!({"type": "ERROR", "object": {"code": code, "message": "no"}});
            let done = json!({"metadata": {"resourceVersion": "2"},
                "items": [{"status": {"phase": "Succeeded"}}]});
            let url = serve(vec![("200 OK", empty), ("200 OK", error), ("200 OK", done)]).await;
            let client = ApiClient::new(&url, false, None).unwrap();
            let pod = wait_for_pod(
                &client,
                "default",
                "web",
                Duration::from_secs(20),
                Condition::Completed,
            )
            .await
            .unwrap();
            assert_eq!(pod["status"]["phase"], "Succeeded");
        }
    }

    #[test]
    fn conditions_and_exit_status() {
        let ready = json!({"status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}});
        assert!(condition_met(Condition::RunningAndReady, "ADDED", &ready).unwrap());
        assert!(!condition_met(Condition::Completed, "MODIFIED", &ready).unwrap());
        assert!(condition_met(Condition::Completed, "DELETED", &ready).is_err());
        let failed = json!({"status": {"phase": "Failed", "containerStatuses": [
            {"state": {"terminated": {"exitCode": 3, "reason": "Error"}}}]}});
        assert!(!condition_met(Condition::Succeeded, "MODIFIED", &failed).unwrap());
        let err = exit_status("default", "web", &failed).unwrap_err();
        assert_eq!(err.downcast_ref::<PodExit>().map(|e| e.code), Some(3));
        assert_eq!(err.to_string(), "pod default/web terminated (Error)\n");
    }
}
