//! `kubectl logs` (kubectl/pkg/cmd/logs/logs.go `LogsOptions`,
//! polymorphichelpers/logsforobject.go `logsForObjectWithClient`).

use crate::commands::exec::{
    after_or_zero, all_container_names, find_container_by_name, get_first_pod, is_ready,
    max_restarts, node_name, ready_time, selectors_for_object, ts,
    DEFAULT_CONTAINER_ANNOTATION_NAME,
};
use anyhow::{anyhow, bail, Result};
use futures::StreamExt;
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::Value;
use std::io::Write;
use std::time::Duration;

/// `selectorTail`: lines shown per pod when a selector is given and `--tail`
/// was not (logs.go:112).
const SELECTOR_TAIL: i64 = 10;

/// `LogsOptions` flags.
#[derive(Debug, Clone)]
pub struct LogsArgs {
    /// Positional args: `[POD | TYPE/NAME] [CONTAINER]`.
    pub resources: Vec<String>,
    pub namespace: String,
    pub selector: Option<String>,
    pub container: Option<String>,
    pub all_containers: bool,
    pub all_pods: bool,
    pub prefix: bool,
    pub follow: bool,
    pub previous: bool,
    pub timestamps: bool,
    pub limit_bytes: i64,
    /// `--tail`; `None` = not specified (`-1`).
    pub tail: Option<i64>,
    pub since_time: Option<String>,
    pub since: Option<String>,
    pub ignore_errors: bool,
    pub max_log_requests: usize,
    pub pod_running_timeout: Duration,
    pub insecure_skip_tls_verify_backend: bool,
}

/// `ToLogOptions` SinceSeconds (logs.go:234-238): a non-zero `--since` is
/// rounded to the nearest second (`Duration.Round`: halves away from zero) and
/// sent as a pointer, so a duration that rounds to 0 still sends `0`.
fn since_seconds(since: Option<&str>) -> Result<Option<i64>> {
    let Some(s) = since.filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let ns = kubernetes_rs_common::go_duration::parse_go_duration(s).map_err(|e| anyhow!("{e}"))?;
    if ns == 0 {
        return Ok(None);
    }
    const SEC: i64 = 1_000_000_000;
    let half = SEC / 2;
    let rounded = if ns >= 0 {
        (ns.saturating_add(half)) / SEC
    } else {
        -((ns.saturating_neg().saturating_add(half)) / SEC)
    };
    Ok(Some(rounded))
}

/// `Complete` + `Validate` (logs.go:Complete/Validate) on the parsed args.
pub fn validate(a: &mut LogsArgs) -> Result<()> {
    let usage = "expected 'logs [-f] [-p] (POD | TYPE/NAME) [-c CONTAINER]'.\nPOD or TYPE/NAME is a required argument for the logs command\nSee 'kubectl logs -h' for help and examples";
    let sel = a.selector.as_deref().is_some_and(|s| !s.is_empty());
    let container_flag = a.container.as_deref().is_some_and(|c| !c.is_empty());
    match a.resources.len() {
        0 => {
            if !sel {
                bail!("{usage}");
            }
        }
        1 => {
            if sel {
                bail!("only a selector (-l) or a POD name is allowed");
            }
        }
        2 => {
            if container_flag {
                bail!("only one of -c or an inline [CONTAINER] arg is allowed");
            }
            a.container = Some(a.resources[1].clone());
        }
        _ => bail!("{usage}"),
    }
    // The builder in `Complete` (logs.go:296-312) runs `visitBySelector`, which
    // refuses resource/name tuples (cli-runtime builder.go:911-913): this is the
    // two-argument `POD CONTAINER -l ...` form; the one-argument form was
    // rejected above.
    if a.selector.as_deref().is_some_and(|s| !s.is_empty()) && !a.resources.is_empty() {
        bail!("selectors and the all flag cannot be used when passing resource/name arguments");
    }
    if a.all_pods {
        a.prefix = true;
    }
    if a.since_time.as_deref().is_some_and(|s| !s.is_empty())
        && a.since.as_deref().is_some_and(|s| !s.is_empty())
    {
        bail!("at most one of `sinceTime` or `sinceSeconds` may be specified");
    }
    // `Validate` (logs.go:348-349): the rounded `SinceSeconds` must not be
    // negative; `-100ms` rounds to 0 and is accepted.
    if since_seconds(a.since.as_deref())?.is_some_and(|sec| sec < 0) {
        bail!("--since must be greater than 0");
    }
    if a.all_containers && a.container.as_deref().is_some_and(|c| !c.is_empty()) {
        bail!(
            "--all-containers=true should not be specified with container name {}",
            a.container.as_deref().unwrap_or("")
        );
    }
    if a.limit_bytes < 0 {
        bail!("--limit-bytes must be greater than 0");
    }
    if let Some(t) = a.tail {
        if t < -1 {
            bail!("--tail must be greater than or equal to -1");
        }
    }
    Ok(())
}

/// `ToLogOptions` rendered as a query string for one container.
pub fn log_query(a: &LogsArgs, container: &str) -> Result<String> {
    let mut p: Vec<String> = Vec::new();
    if !container.is_empty() {
        p.push(format!("container={container}"));
    }
    if a.follow {
        p.push("follow=true".into());
    }
    if a.previous {
        p.push("previous=true".into());
    }
    if a.timestamps {
        p.push("timestamps=true".into());
    }
    if a.insecure_skip_tls_verify_backend {
        p.push("insecureSkipTLSVerifyBackend=true".into());
    }
    if let Some(st) = a.since_time.as_deref().filter(|s| !s.is_empty()) {
        // util.ParseRFC3339
        let t = chrono::DateTime::parse_from_rfc3339(st)
            .map_err(|e| anyhow!("parsing time \"{st}\": {e}"))?;
        p.push(format!(
            "sinceTime={}",
            crate::commands::get::urlencoding::encode(
                &t.with_timezone(&chrono::Utc)
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            )
        ));
    }
    if a.limit_bytes != 0 {
        p.push(format!("limitBytes={}", a.limit_bytes));
    }
    if let Some(sec) = since_seconds(a.since.as_deref())? {
        p.push(format!("sinceSeconds={sec}"));
    }
    let selector = a.selector.as_deref().is_some_and(|s| !s.is_empty());
    match a.tail {
        None if selector => p.push(format!("tailLines={SELECTOR_TAIL}")),
        Some(t) if t != -1 => p.push(format!("tailLines={t}")),
        _ => {}
    }
    Ok(p.join("&"))
}

/// `ByLogging.Less` (kubectl/pkg/util/podutils/podutils.go:96).
pub fn by_logging_less(i: &Value, j: &Value) -> bool {
    // 1. assigned < unassigned
    if node_name(i) != node_name(j) && (node_name(i).is_empty() || node_name(j).is_empty()) {
        return !node_name(i).is_empty();
    }
    // 2. PodRunning < PodUnknown < PodPending
    let rank = |p: &Value| match p.pointer("/status/phase").and_then(Value::as_str) {
        Some("Running") => 0,
        Some("Unknown") => 1,
        Some("Pending") => 2,
        _ => 0, // Go map zero value for any other phase
    };
    if rank(i) != rank(j) {
        return rank(i) < rank(j);
    }
    // 3. ready < not ready
    if is_ready(i) != is_ready(j) {
        return is_ready(i);
    }
    // 4. been ready for more time < less time < empty time
    if is_ready(i) && is_ready(j) && ready_time(i) != ready_time(j) {
        return after_or_zero(ready_time(j), ready_time(i));
    }
    // 5. higher restart counts < lower restart counts
    let (ri, si) = max_restarts(i);
    let (rj, sj) = max_restarts(j);
    if ri != rj {
        return ri > rj;
    }
    if si != sj {
        return si > sj;
    }
    // 6. older pods < newer pods < empty timestamp pods
    let created = |p: &Value| ts(p.pointer("/metadata/creationTimestamp"));
    if created(i) != created(j) {
        return after_or_zero(created(j), created(i));
    }
    false
}

fn sort_by_logging(pods: &mut [Value]) {
    use std::cmp::Ordering;
    pods.sort_by(|a, b| {
        if by_logging_less(a, b) {
            Ordering::Less
        } else if by_logging_less(b, a) {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    });
}

/// One container's log request.
#[derive(Debug, Clone, PartialEq)]
pub struct LogRequest {
    pub namespace: String,
    pub pod: String,
    pub container: String,
}

fn container_names(pod: &Value, ptr: &str) -> Vec<String> {
    pod.pointer(ptr)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|c| c.get("name").and_then(Value::as_str).map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

/// The `*corev1.Pod` arm of `logsForObjectWithClient`.
pub fn requests_for_pod(
    pod: &Value,
    a: &LogsArgs,
    all_pods: bool,
    warn: &mut dyn Write,
) -> Result<Vec<LogRequest>> {
    let ns = pod
        .pointer("/metadata/namespace")
        .and_then(Value::as_str)
        .unwrap_or(&a.namespace)
        .to_string();
    let name = pod
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mk = |c: String| LogRequest {
        namespace: ns.clone(),
        pod: name.clone(),
        container: c,
    };
    if a.all_containers {
        let mut out = Vec::new();
        for ptr in [
            "/spec/initContainers",
            "/spec/containers",
            "/spec/ephemeralContainers",
        ] {
            out.extend(container_names(pod, ptr).into_iter().map(mk));
        }
        return Ok(out);
    }
    let mut container = a.container.clone().unwrap_or_default();
    // KEP-2227 default-container annotation.
    if container.is_empty() {
        if let Some(d) = pod
            .pointer("/metadata/annotations")
            .and_then(|m| m.get(DEFAULT_CONTAINER_ANNOTATION_NAME))
            .and_then(Value::as_str)
            .filter(|d| !d.is_empty())
        {
            if find_container_by_name(pod, d) {
                container = d.to_string();
            } else {
                let _ = writeln!(
                    warn,
                    "Default container name \"{d}\" not found in pod {name}"
                );
            }
        }
    }
    if container.is_empty() {
        let containers = container_names(pod, "/spec/containers");
        let Some(first) = containers.first() else {
            bail!("pod {name} does not have any containers");
        };
        container = first.clone();
        let has = |ptr: &str| !container_names(pod, ptr).is_empty();
        if (containers.len() > 1 || has("/spec/initContainers") || has("/spec/ephemeralContainers"))
            && !all_pods
        {
            let _ = writeln!(
                warn,
                "Defaulted container \"{container}\" out of: {}",
                all_container_names(pod)
            );
        }
    }
    if !find_container_by_name(pod, &container) {
        bail!("container {container} is not valid for pod {name}");
    }
    Ok(vec![mk(container)])
}

/// `Complete`'s builder + `logsForObject`: resolve the target objects to the
/// list of container log requests.
async fn resolve_requests(
    client: &ApiClient,
    a: &LogsArgs,
    warn: &mut dyn Write,
) -> Result<Vec<LogRequest>> {
    let mut pods: Vec<Value> = Vec::new();
    if let Some(sel) = a.selector.as_deref().filter(|s| !s.is_empty()) {
        let q = format!(
            "labelSelector={}",
            crate::commands::get::urlencoding::encode(sel)
        );
        let list: Value = client
            .get::<Value>(&format!("/api/v1/namespaces/{}/pods?{q}", a.namespace))
            .await
            .map_err(|e| anyhow!("{e}"))?;
        pods = list
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if pods.is_empty() {
            let _ = writeln!(warn, "No resources found in {} namespace.", a.namespace);
        }
    } else {
        let arg = &a.resources[0];
        let (rtype, name) = crate::commands::get::parse_resource_slash(arg);
        let (rtype, name) = match name {
            Some(n) => (rtype, n),
            None => ("pods", arg.as_str()),
        };
        let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
        let m = mapper
            .resolve_or_refresh(client, rtype)
            .await
            .ok_or_else(|| anyhow!("the server doesn't have a resource type \"{rtype}\""))?;
        let obj = crate::ops::get_value(client, m, Some(&a.namespace), name)
            .await
            .map_err(|e| {
                let s = e.to_string();
                if s.contains("not found") {
                    anyhow!(
                        "error from server (NotFound): {s} in namespace \"{}\"",
                        a.namespace
                    )
                } else {
                    e
                }
            })?;
        if obj.get("kind").and_then(Value::as_str) == Some("Pod") {
            pods.push(obj);
        } else {
            // SelectorsForObject -> GetFirstPod / GetPodList
            let (sel_ns, selector) = selectors_for_object(&obj)
                .map_err(|e| anyhow!("cannot get the logs from {}: {e}", kind(&obj)))?;
            let sel_ns = if sel_ns.is_empty() {
                a.namespace.clone()
            } else {
                sel_ns
            };
            let q = format!(
                "labelSelector={}",
                crate::commands::get::urlencoding::encode(&selector)
            );
            let list: Value = client
                .get::<Value>(&format!("/api/v1/namespaces/{sel_ns}/pods?{q}"))
                .await
                .map_err(|e| anyhow!("{e}"))?;
            let mut found: Vec<Value> = list
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if found.is_empty() {
                // GetFirstPod waits for a pod to appear.
                found.push(get_first_pod(client, &sel_ns, &selector, a.pod_running_timeout).await?);
            }
            sort_by_logging(&mut found);
            if found.len() > 1 && !a.all_pods {
                let _ = writeln!(
                    warn,
                    "Found {} pods, using pod/{}",
                    found.len(),
                    found[0]
                        .pointer("/metadata/name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                );
                found.truncate(1);
            }
            pods = found;
        }
    }
    let mut out = Vec::new();
    for p in &pods {
        out.extend(requests_for_pod(p, a, a.all_pods, warn)?);
    }
    Ok(out)
}

fn kind(obj: &Value) -> String {
    obj.get("kind")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

/// `prefixingWriter` source tag (`addPrefixIfNeeded`).
fn prefix_for(a: &LogsArgs, r: &LogRequest) -> String {
    if a.prefix && !r.container.is_empty() {
        format!("[pod/{}/{}] ", r.pod, r.container)
    } else {
        String::new()
    }
}

/// `DefaultConsumeRequest`: stream the response, writing whole lines (with
/// the prefix) so concurrent streams never interleave sub-line.
async fn consume(
    client: &ApiClient,
    a: &LogsArgs,
    r: &LogRequest,
    out: &tokio::sync::Mutex<()>,
) -> Result<()> {
    let path = format!(
        "/api/v1/namespaces/{}/pods/{}/log?{}",
        r.namespace,
        r.pod,
        log_query(a, &r.container)?
    );
    let resp = client.get_stream(&path).await.map_err(|e| match e {
        GetError::NotFound(s) => anyhow::Error::from(s),
        GetError::Other(e) => e,
    })?;
    let prefix = prefix_for(a, r);
    // `DefaultConsumeRequest` returns the `out.Write` error (logs.go:485-487).
    let emit = |bytes: &[u8]| -> std::io::Result<()> {
        let mut line = prefix.as_bytes().to_vec();
        line.extend_from_slice(bytes);
        let mut so = std::io::stdout().lock();
        so.write_all(&line)?;
        so.flush()
    };
    let mut stream = resp.bytes_stream();
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        buf.extend_from_slice(&chunk.map_err(|e| anyhow!("{e}"))?);
        while let Some(i) = buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = buf.drain(..=i).collect();
            let _g = out.lock().await;
            emit(&line)?;
        }
    }
    if !buf.is_empty() {
        let _g = out.lock().await;
        emit(&buf)?;
    }
    Ok(())
}

/// The logs of a pod already in hand (`LogsForObject` on a pod), as the
/// `logOpts` of `run` and `debug` print them.
pub(crate) async fn print_pod_logs(client: &ApiClient, pod: &Value, a: &LogsArgs) -> Result<()> {
    let out = tokio::sync::Mutex::new(());
    for request in requests_for_pod(pod, a, false, &mut std::io::stderr())? {
        consume(client, a, &request, &out).await?;
    }
    Ok(())
}

/// `RunLogsContext`.
pub async fn execute(client: &ApiClient, a: &mut LogsArgs) -> Result<()> {
    validate(a)?;
    let mut err = std::io::stderr();
    let requests = resolve_requests(client, a, &mut err).await?;

    if a.follow && requests.len() > 1 && requests.len() > a.max_log_requests {
        bail!(
            "you are attempting to follow {} log streams, but maximum allowed concurrency is {}, use --max-log-requests to increase the limit",
            requests.len(),
            a.max_log_requests
        );
    }
    let out = tokio::sync::Mutex::new(());
    if a.follow && requests.len() > 1 {
        // parallelConsumeRequest
        let a_ref: &LogsArgs = a;
        let futs = requests.iter().map(|r| {
            let out = &out;
            async move {
                match consume(client, a_ref, r, out).await {
                    Ok(()) => Ok(()),
                    Err(e) if a_ref.ignore_errors => {
                        let _g = out.lock().await;
                        println!("error: {e}");
                        Ok(())
                    }
                    Err(e) => Err(e),
                }
            }
        });
        futures::future::try_join_all(futs).await?;
        return Ok(());
    }
    // sequentialConsumeRequest
    for r in &requests {
        if let Err(e) = consume(client, a, r, &out).await {
            if !a.ignore_errors {
                return Err(e);
            }
            println!("error: {e}");
        }
    }
    Ok(())
}

pub fn parse_duration_to_seconds(duration: &str) -> Result<i64> {
    let duration = duration.trim();
    if duration.is_empty() {
        anyhow::bail!("Empty duration");
    }

    let (value_str, unit) = if let Some(stripped) = duration.strip_suffix("ms") {
        (stripped, "ms")
    } else {
        let last_char = duration.chars().last().unwrap();
        if last_char.is_alphabetic() {
            (
                &duration[..duration.len() - 1],
                &duration[duration.len() - 1..],
            )
        } else {
            (duration, "s") // Default to seconds
        }
    };

    let value: i64 = value_str
        .parse()
        .map_err(|_| anyhow::anyhow!("Invalid duration value: {}", value_str))?;

    let seconds = match unit {
        "s" => value,
        "m" => value * 60,
        "h" => value * 3600,
        "d" => value * 86400,
        "ms" => value / 1000, // Convert milliseconds to seconds
        _ => anyhow::bail!(
            "Unknown duration unit: {}. Supported units: s, m, h, d",
            unit
        ),
    };

    Ok(seconds)
}
