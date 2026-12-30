//! Read-only HTTP routes served by the kubelet on its API port.
//!
//! Mirrors upstream `pkg/kubelet/server/server.go`. Routes served here:
//!
//! | Route               | Purpose                                       |
//! |---------------------|-----------------------------------------------|
//! | `GET /pods`         | The pod manager's pods                        |
//! | `GET /runningpods/` | Pods the container runtime runs               |
//! | `GET /healthz`      | sync-loop liveness — 200 if recent, else 500  |
//! | `GET /stats/summary`| Minimal cAdvisor-shape node + per-pod summary |

use crate::pidlimit;
use axum::{
    extract::{Request, State},
    http::{header, Method, StatusCode},
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::List;
use kubernetes_rs_common::Result;
use kubernetes_rs_storage::{build_prefix, Storage, StorageBackend};
use serde_json::json;
use std::sync::Arc;

use crate::healthz::HealthChecker;
use crate::kubelet::Kubelet;

/// State injected into the kubelet's read-only HTTP routes.
#[derive(Clone)]
pub struct ServerState {
    pub node_name: String,
    pub storage: Arc<StorageBackend>,
    /// Optional handle on the live kubelet. Used by `/healthz` to read
    /// the last sync_loop timestamp. `None` in tests that don't spin a
    /// kubelet; in that mode `/healthz` short-circuits to 200 OK so
    /// router-shape tests stay green.
    pub kubelet: Option<Arc<Kubelet>>,
}

/// The stored pods bound to `node_name`, as a `PodList`. `/pods` does not use
/// it: that answers the pod manager's pods ([`managed_pods`]).
pub async fn pods_for_node(storage: &StorageBackend, node_name: &str) -> Result<List<Pod>> {
    let all: Vec<Pod> = storage.list(&build_prefix("pods", None)).await?;
    let items: Vec<Pod> = all
        .into_iter()
        .filter(|p| {
            p.spec
                .as_ref()
                .and_then(|s| s.node_name.as_deref())
                .map(|n| n == node_name)
                .unwrap_or(false)
        })
        .collect();
    Ok(List::new("PodList", "v1", items))
}

/// `(*Server).getPods` (server.go:858-867): `host.GetPods()`.
async fn handle_list_pods(State(state): State<ServerState>) -> impl IntoResponse {
    let pods = match &state.kubelet {
        Some(kubelet) => managed_pods(kubelet),
        None => Vec::new(),
    };
    Json(List::new("PodList", "v1", pods))
}

/// `(*Kubelet).GetPods` (kubelet_getters.go:226-242): the pod manager's pods,
/// a static one with the status manager's status for its UID.
fn managed_pods(kubelet: &Kubelet) -> Vec<Pod> {
    let mut pods = kubelet.pod_cache.get_pods_snapshot();
    for pod in &mut pods {
        if let Some(status) = kubelet.static_pod_status(&pod.metadata.uid) {
            pod.status = Some(status);
        }
    }
    pods
}

/// `(*Server).getRunningPods` (server.go): what the container runtime runs,
/// which can differ from the pods the API holds.
async fn handle_list_running_pods(State(state): State<ServerState>) -> impl IntoResponse {
    let pods = match &state.kubelet {
        Some(kubelet) => kubelet.runtime.get_running_pods().await,
        None => return (StatusCode::INTERNAL_SERVER_ERROR, "no container runtime").into_response(),
    };
    match pods {
        Ok(items) => Json(List::new("PodList", "v1", items)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// `s.host.SyncLoopHealthCheck` as a checker (`server.go:433`), fed by the
/// kubelet's last completed sync-loop timestamp ([`Kubelet::healthy`]).
/// No kubelet attached (router-shape tests / early startup): healthy.
fn syncloop_checker(kubelet: Option<Arc<Kubelet>>) -> HealthChecker {
    HealthChecker::named("syncloop", move || match &kubelet {
        Some(k) => k.sync_loop_health_check(),
        None => Ok(()),
    })
}

/// `healthz.InstallHandler(s.restfulCont, ping, log, syncloop)`
/// (`server.go:430-436`): `/healthz` and its `/healthz/<check>` sub-paths.
pub fn healthz_router(kubelet: Option<Arc<Kubelet>>) -> Router {
    crate::healthz::install_path_handler(
        "/healthz",
        vec![
            HealthChecker::ping(),
            HealthChecker::log(),
            syncloop_checker(kubelet),
        ],
    )
}

/// `url.ParseQuery` (`net/url/url.go:970`) as `Request.ParseForm` uses it:
/// `&`-separated pairs, a `;` in a pair is an error, `+` and `%XX` are decoded
/// and a malformed escape is an error. Returns the first error with the pairs
/// that did parse, like Go's `Values`/`err` pair.
pub(crate) fn parse_form_values(query: &str) -> (Vec<(String, String)>, Option<String>) {
    fn unescape(s: &str) -> std::result::Result<String, String> {
        let b = s.as_bytes();
        let mut out = Vec::with_capacity(b.len());
        let mut i = 0;
        while i < b.len() {
            match b[i] {
                b'%' => {
                    let hex = s
                        .get(i + 1..i + 3)
                        .filter(|h| h.bytes().all(|c| c.is_ascii_hexdigit()));
                    match hex {
                        Some(h) => out.push(u8::from_str_radix(h, 16).expect("validated hex")),
                        None => {
                            let end = (i + 3).min(s.len());
                            return Err(format!(
                                "invalid URL escape \"{}\"",
                                s.get(i..end).unwrap_or("%")
                            ));
                        }
                    }
                    i += 3;
                }
                b'+' => {
                    out.push(b' ');
                    i += 1;
                }
                c => {
                    out.push(c);
                    i += 1;
                }
            }
        }
        Ok(String::from_utf8_lossy(&out).into_owned())
    }

    let mut values = Vec::new();
    let mut err = None;
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        if pair.contains(';') {
            err.get_or_insert_with(|| "invalid semicolon separator in query".to_string());
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match (unescape(k), unescape(v)) {
            (Ok(k), Ok(v)) => values.push((k, v)),
            (Err(e), _) | (_, Err(e)) => {
                err.get_or_insert(e);
            }
        }
    }
    (values, err)
}

/// `mime.ParseMediaType` (`mime/mediatype.go`) as `parsePostForm`
/// (`net/http/request.go:1263-1297`) uses it: returns the lower-cased,
/// trimmed media type and the first error. Go's error paths are kept (an
/// invalid media type, an invalid or duplicate parameter, all of which make
/// `ParseForm` fail); the RFC 2231 value stitching is not needed because only
/// the media type is consumed. Works on raw header bytes, as Go does, so
/// parameter values are compared byte for byte.
fn parse_media_type(v: &[u8]) -> (String, Option<String>) {
    fn is_tspecial(c: u8) -> bool {
        b"()<>@,;:\\\"/[]?=".contains(&c)
    }
    fn is_token_char(c: u8) -> bool {
        c > b' ' && c < 0x7f && !is_tspecial(c)
    }
    fn consume_token(v: &[u8]) -> (&[u8], &[u8]) {
        let end = v.iter().position(|&c| !is_token_char(c)).unwrap_or(v.len());
        v.split_at(end)
    }
    // `unicode.IsSpace` over the UTF-8 rune at the start of `v`: byte length of
    // the leading space rune, 0 if none (an invalid byte is RuneError, not space).
    fn space_len(v: &[u8]) -> usize {
        let head = &v[..v.len().min(4)];
        let valid = match std::str::from_utf8(head) {
            Ok(s) => s,
            Err(e) => std::str::from_utf8(&head[..e.valid_up_to()]).unwrap_or(""),
        };
        match valid.chars().next() {
            Some(c) if c.is_whitespace() => c.len_utf8(),
            _ => 0,
        }
    }
    fn ltrim(mut v: &[u8]) -> &[u8] {
        loop {
            let n = space_len(v);
            if n == 0 {
                return v;
            }
            v = &v[n..];
        }
    }
    // `strings.TrimSpace(rest) == ";"`: only equality with ";" matters, so a lossy
    // decode is exact (an invalid byte is never space nor equal to ";").
    fn is_lone_semicolon(v: &[u8]) -> bool {
        String::from_utf8_lossy(v).trim() == ";"
    }
    // `consumeValue`: a token or a quoted-string.
    fn consume_value(v: &[u8]) -> (Vec<u8>, &[u8]) {
        if v.is_empty() {
            return (Vec::new(), v);
        }
        if v[0] != b'"' {
            let (t, r) = consume_token(v);
            return (t.to_vec(), r);
        }
        let mut out = Vec::new();
        let mut i = 1;
        while i < v.len() {
            let r = v[i];
            if r == b'"' {
                return (out, &v[i + 1..]);
            }
            if r == b'\\' && i + 1 < v.len() && is_tspecial(v[i + 1]) {
                out.push(v[i + 1]);
                i += 2;
                continue;
            }
            if r == b'\r' || r == b'\n' {
                return (Vec::new(), v);
            }
            out.push(r);
            i += 1;
        }
        (Vec::new(), v)
    }
    // `consumeMediaParam`.
    fn consume_param(v: &[u8]) -> (Vec<u8>, Vec<u8>, &[u8]) {
        let none = (Vec::new(), Vec::new(), v);
        let Some(rest) = ltrim(v).strip_prefix(b";") else {
            return none;
        };
        let (param, rest) = consume_token(ltrim(rest));
        if param.is_empty() {
            return none;
        }
        let Some(rest) = ltrim(rest).strip_prefix(b"=") else {
            return none;
        };
        let rest = ltrim(rest);
        let (value, rest2) = consume_value(rest);
        if value.is_empty() && rest2 == rest {
            return none;
        }
        (param.to_ascii_lowercase(), value, rest2)
    }

    let cut = v.iter().position(|&c| c == b';').unwrap_or(v.len());
    let base = &v[..cut];
    let media_type = String::from_utf8_lossy(base)
        .to_lowercase()
        .trim()
        .to_string();

    // `checkMediaTypeDisposition`.
    let (typ, rest) = consume_token(media_type.as_bytes());
    let check = if typ.is_empty() {
        Some("mime: no media type")
    } else if rest.is_empty() {
        None
    } else if rest[0] != b'/' {
        Some("mime: expected slash after first token")
    } else {
        let (sub, rest) = consume_token(&rest[1..]);
        if sub.is_empty() {
            Some("mime: expected token after slash")
        } else if !rest.is_empty() {
            Some("mime: unexpected content after media subtype")
        } else {
            None
        }
    };
    if let Some(e) = check {
        return (String::new(), Some(e.to_string()));
    }

    let mut params: std::collections::HashMap<Vec<u8>, Vec<u8>> = Default::default();
    let mut v = &v[cut..];
    while !v.is_empty() {
        v = ltrim(v);
        if v.is_empty() {
            break;
        }
        let (key, value, rest) = consume_param(v);
        if key.is_empty() {
            if is_lone_semicolon(rest) {
                break;
            }
            return (media_type, Some("mime: invalid media parameter".into()));
        }
        // Parameters with a '*' live in a per-base map upstream; the key
        // already identifies that map, so one map has the same duplicate check.
        if params.get(&key).is_some_and(|old| *old != value) {
            return (String::new(), Some("mime: duplicate parameter name".into()));
        }
        params.insert(key, value);
        v = rest;
    }
    (media_type, None)
}

/// The `only_cpu_and_memory` check of `(*handler).handleSummary`
/// (`pkg/kubelet/server/stats/handler.go:148-151`): true only when the form
/// carries the key exactly once and its value is `true`.
pub fn only_cpu_and_memory(form: &[(String, String)]) -> bool {
    let mut it = form.iter().filter(|(k, _)| k == "only_cpu_and_memory");
    matches!((it.next(), it.next()), (Some((_, v)), None) if v == "true")
}

/// `GET|POST /stats/summary` (`(*handler).handleSummary`,
/// `handler.go:140-166`; the `/summary` route is registered for both methods,
/// `handler.go:123-130`). `Request.ParseForm` reads the body of a POST with
/// `application/x-www-form-urlencoded` before the URL query, and a parse
/// failure answers 500 `Internal Error: parse form failed: ...` (`handleError`,
/// `handler.go:176-185`).
///
/// With `only_cpu_and_memory=true` upstream calls
/// `GetCPUAndMemoryStats` (CPU and memory only: no volume stats,
/// `summary.go:129-159`), otherwise `Get`.
async fn handle_stats_summary(State(state): State<ServerState>, req: Request) -> impl IntoResponse {
    let is_post = req.method() == Method::POST;
    // `parsePostForm`: an empty Content-Type is `application/octet-stream`;
    // a `mime.ParseMediaType` error is kept as the ParseForm error.
    let ct = req
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    let (media_type, media_err) = parse_media_type(if ct.is_empty() {
        b"application/octet-stream"
    } else {
        ct
    });
    let is_form_body = media_type == "application/x-www-form-urlencoded";
    let query = req.uri().query().unwrap_or("").to_string();
    let mut form = Vec::new();
    let mut parse_err = if is_post { media_err } else { None };
    if is_post && is_form_body {
        match axum::body::to_bytes(req.into_body(), 10 << 20).await {
            Ok(b) => {
                let (v, e) = parse_form_values(&String::from_utf8_lossy(&b));
                form = v;
                parse_err = parse_err.or(e);
            }
            Err(e) => parse_err = parse_err.or(Some(e.to_string())),
        }
    }
    let (qv, qe) = parse_form_values(&query);
    form.extend(qv);
    parse_err = parse_err.or(qe);
    if let Some(e) = parse_err {
        tracing::error!(error = %e, "HTTP InternalServerError serving /stats/summary");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Internal Error: parse form failed: {e}"),
        )
            .into_response();
    }
    let only_cpu_and_memory = only_cpu_and_memory(&form);

    // `criStatsProvider.listPodStats` (`cri_stats_provider.go:163-190`), with
    // the volume stats attached as `makePodStorageStats` does (not for
    // `only_cpu_and_memory`). `None` keeps the storage-derived zero counters
    // below.
    // A legitimate CRI failure (anything but `Unimplemented`) fails the request
    // (`summary.go:106-108`: "failed to list pod stats").
    let node = match node_summary(&state, only_cpu_and_memory).await {
        Ok(node) => node,
        Err(e) => {
            tracing::error!(error = %e, "HTTP InternalServerError serving /stats/summary");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Internal Error: {e}"),
            )
                .into_response();
        }
    };
    match cri_pod_summaries(&state, only_cpu_and_memory).await {
        Ok(Some(summary)) => {
            return Json(json!({ "node": node, "pods": summary })).into_response();
        }
        Ok(None) => {}
        Err(e) => {
            tracing::error!(error = %e, "HTTP InternalServerError serving /stats/summary");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Internal Error: failed to list pod stats: {e}"),
            )
                .into_response();
        }
    }

    let pods = match pods_for_node(&state.storage, &state.node_name).await {
        Ok(list) => list.items,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };

    let pod_summaries: Vec<_> = pods
        .iter()
        .map(|p| {
            // `makePodStorageStats` (`pkg/kubelet/stats/helper.go:494-499`):
            // `VolumeStats = append(ephemeral, persistent...)` when the
            // resource analyzer has stats for the pod.
            let volume = if only_cpu_and_memory {
                None
            } else {
                state
                    .kubelet
                    .as_ref()
                    .and_then(|k| k.resource_analyzer.get())
                    .and_then(|a| a.get_pod_volume_stats(&p.metadata.uid))
                    .map(|v| v.all())
            };
            let mut summary = json!({
                "podRef": {
                    "name": p.metadata.name,
                    "namespace": p.metadata.namespace.clone().unwrap_or_default(),
                    "uid": p.metadata.uid,
                },
                "cpu": { "usageNanoCores": 0u64 },
                "memory": { "workingSetBytes": 0u64 },
            });
            if let Some(volume) = volume {
                summary["volume"] = json!(volume);
            }
            summary
        })
        .collect();

    Json(json!({ "node": node, "pods": pod_summaries })).into_response()
}

/// The node object of `summaryProviderImpl.Get` / `GetCPUAndMemoryStats`
/// (`server/stats/summary.go`). Network and system containers are not ported
/// (#5539). The filesystems need a kubelet.
async fn node_summary(
    state: &ServerState,
    only_cpu_and_memory: bool,
) -> std::result::Result<serde_json::Value, String> {
    let proc = std::path::Path::new("/proc");
    let mut root = crate::node_stats::root_cgroup_stats(
        std::path::Path::new(crate::node_stats::CGROUP_ROOT),
        proc,
        crate::cri_stats_provider::psi_enabled(),
    )
    .map_err(|e| format!("failed to get root cgroup stats: {e}"))?;
    if let Some(rate) = state
        .kubelet
        .as_ref()
        .and_then(|k| k.root_cpu.usage_nano_cores())
    {
        root.cpu.usage_nano_cores = Some(rate);
    }
    let mut node = json!({
        "nodeName": state.node_name,
        "cpu": root.cpu,
        "memory": root.memory,
        "swap": root.swap,
    });
    // `GetCPUAndMemoryStats` takes the root cgroup's start time and stops here.
    if only_cpu_and_memory {
        if let Some(start) = root.start_time {
            node["startTime"] = json!(start.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        }
        return Ok(node);
    }
    if let Some(io) = root.io {
        node["io"] = json!(io);
    }
    if let Some(boot) = pidlimit::boot_time(proc) {
        node["startTime"] = json!(boot.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    }
    node["rlimit"] = json!(pidlimit::stats(proc));
    if let Some(kubelet) = state.kubelet.as_ref() {
        node["fs"] = json!(crate::host_stats_provider::root_fs_stats(
            &kubelet.eviction_root_dir.to_string_lossy(),
            root.time,
        )
        .map_err(|e| format!("failed to get rootFs stats: {e}"))?);
        let mut cri = kubelet.runtime.cri_client();
        let image_fs = crate::cri_stats_provider::image_fs_stats(&mut cri)
            .await
            .map_err(|e| format!("failed to get imageFs stats: {e}"))?;
        node["runtime"] = json!({ "imageFs": image_fs, "containerFs": image_fs });
    }
    Ok(node)
}

fn stats_from_cri() -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled("PodAndContainerStatsFromCRI")
        .unwrap_or(false)
}

/// The host side of the CRI stats provider.
fn host_stats(kubelet: &Kubelet) -> std::io::Result<crate::host_stats_provider::HostStats> {
    crate::host_stats_provider::HostStats::new(
        &kubelet.eviction_root_dir.to_string_lossy(),
        kubelet
            .runtime
            .volumes
            .as_ref()
            .map(|v| v.volumes_base_path.as_str()),
        &kubelet.runtime.log_root,
    )
}

/// Pod summaries from CRI stats. `None` without a kubelet, and for
/// `only_cpu_and_memory` when the stats are not available strictly from CRI
/// (that cAdvisor-merging fallback is not ported, #5539). Any CRI error other
/// than `Unimplemented` is returned (`listPodStats`,
/// `cri_stats_provider.go:175-181`).
async fn cri_pod_summaries(
    state: &ServerState,
    only_cpu_and_memory: bool,
) -> std::result::Result<Option<Vec<serde_json::Value>>, kubernetes_rs_cri::CriError> {
    let Some(kubelet) = state.kubelet.as_ref() else {
        return Ok(None);
    };
    let from_cri = stats_from_cri();
    let mut cri = kubelet.runtime.cri_client();
    let analyzer = kubelet.resource_analyzer.get();
    let volume_stats = |uid: &str| analyzer.and_then(|a| a.get_pod_volume_stats(uid));
    // `GetCPUAndMemoryStats` -> `ListPodCPUAndMemoryStats` (`summary.go:129-159`):
    // pod CPU and memory only, no volume stats.
    let pods = if only_cpu_and_memory {
        match crate::cri_stats_provider::list_pod_cpu_and_memory_stats(&mut cri, from_cri).await? {
            Some(pods) => pods,
            None => return Ok(None),
        }
    } else {
        let host =
            host_stats(kubelet).map_err(|e| kubernetes_rs_cri::CriError::Invalid(e.to_string()))?;
        crate::cri_stats_provider::list_pod_stats(&mut cri, from_cri, &host, &|uid| {
            volume_stats(uid).map_or_else(Vec::new, |v| v.ephemeral_volumes)
        })
        .await?
    };
    Ok(Some(
        pods.into_iter()
            .map(|p| {
                let volume = volume_stats(&p.pod_ref.uid)
                    .filter(|_| !only_cpu_and_memory)
                    .map(|v| v.all());
                let mut summary = json!(p);
                if let Some(volume) = volume {
                    summary["volume"] = json!(volume);
                }
                summary
            })
            .collect(),
    ))
}

/// Build the router fragment containing the read-only kubelet routes.
/// Callers (`main.rs`, `lib.rs::run`) `.merge()` it into their own
/// router so routes that need additional state (metrics, configz, exec)
/// can be wired alongside.
///
/// `/runningpods/` is an auth-required, debugging-gated route upstream
/// (`InstallAuthRequiredHandlers`, server.go:609-618); this fragment keeps it
/// for callers that do not gate (tests). The kubelet servers use
/// [`auth_not_required_router`] plus [`install_debugging_handlers`] instead.
pub fn read_only_router(state: ServerState) -> Router {
    auth_not_required_router(state.clone()).merge(running_pods_router(state))
}

/// The state-backed routes of `InstallAuthNotRequiredHandlers`
/// (server.go:427-510): `/healthz`, `/pods` and `/stats/`, which are served
/// whether or not `EnableDebuggingHandlers` is set.
pub fn auth_not_required_router(state: ServerState) -> Router {
    Router::new()
        .route("/pods", get(handle_list_pods))
        .route(
            "/stats/summary",
            get(handle_stats_summary).post(handle_stats_summary),
        )
        .with_state(state.clone())
        .merge(healthz_router(state.kubelet.clone()))
}

/// `/runningpods/` (server.go:609-618, "used for testing only").
pub fn running_pods_router(state: ServerState) -> Router {
    Router::new()
        .route("/runningpods/", get(handle_list_running_pods))
        .with_state(state)
}

/// `ComponentKubelet` (pkg/kubelet/server/server.go:116).
pub const COMPONENT_KUBELET: &str = "kubelet";

/// `(Server).installStatusZ` (pkg/kubelet/server/server.go:393-398): behind the
/// `ComponentStatusz` gate, install `/statusz` with a registry built from
/// `compatibility.DefaultBuildEffectiveVersion()` and the container's
/// `RegisteredHandlePaths()` (`registered_paths`). The registry is only built
/// when the gate is on, as upstream builds it inside the `if`.
///
/// `s.addMetricsBucketMatcher("statusz")` (server.go:395) is
/// [`MetricsBuckets::install_status_z`].
pub fn install_statusz(router: Router, registered_paths: Vec<String>) -> Router {
    kubernetes_rs_common::statusz::install_if_enabled(router, COMPONENT_KUBELET, || {
        kubernetes_rs_common::statusz::Registry::new(Some(
            kubernetes_rs_common::compatibility::default_build_effective_version(),
        ))
        .with_listed_paths(registered_paths)
    })
}

/// The `metricsBuckets` / `metricsMethodBuckets` sets of `Server`
/// (pkg/kubelet/server/server.go:125-126, initialised at :308-309) with
/// `addMetricsBucketMatcher` (:402), `getMetricBucket` (:407) and
/// `getMetricMethodBucket` (:415), plus the bucket registrations of
/// `NewServer`'s installers ([`MetricsBuckets::new_server`]). Read per request
/// by [`install_metrics_filter`] (`Server.ServeHTTP`, :1176-1200).
#[derive(Debug, Clone)]
pub struct MetricsBuckets {
    buckets: std::collections::HashSet<String>,
    method_buckets: std::collections::HashSet<&'static str>,
}

/// The inputs of `NewServer` that decide which bucket matchers are added.
#[derive(Debug, Clone, Copy, Default)]
pub struct ServerBucketOptions {
    /// `kubeCfg.EnableDebuggingHandlers`.
    pub enable_debugging_handlers: bool,
    /// `ComponentFlagz` gate and a non-nil flagz registry.
    pub flagz_enabled: bool,
    /// `ContainerCheckpoint` gate.
    pub checkpoint_enabled: bool,
    /// `ComponentStatusz` gate.
    pub statusz_enabled: bool,
}

impl MetricsBuckets {
    /// `sets.New[string]()` plus the method set
    /// `"OPTIONS", "GET", "HEAD", "POST", "PUT", "DELETE", "TRACE", "CONNECT"`.
    pub fn new() -> Self {
        Self {
            buckets: Default::default(),
            method_buckets: [
                "OPTIONS", "GET", "HEAD", "POST", "PUT", "DELETE", "TRACE", "CONNECT",
            ]
            .into_iter()
            .collect(),
        }
    }

    /// The bucket-registering sequence of `NewServer`
    /// (server.go:311-330): `InstallAuthNotRequiredHandlers`, then
    /// `InstallAuthRequiredHandlers` + `InstallSystemLogHandler` +
    /// `InstallProfilingHandler` when `EnableDebuggingHandlers`, else
    /// `InstallDebuggingDisabledHandlers`, then `installStatusZ`.
    /// `InstallDebugFlagsHandler` registers no bucket.
    pub fn new_server(opts: ServerBucketOptions) -> Self {
        let mut b = Self::new();
        b.install_auth_not_required_handlers();
        if opts.enable_debugging_handlers {
            b.install_auth_required_handlers(opts.flagz_enabled, opts.checkpoint_enabled);
            b.install_system_log_handler();
            b.install_profiling_handler();
        } else {
            b.install_debugging_disabled_handlers();
        }
        b.install_status_z(opts.statusz_enabled);
        b
    }

    /// The `addMetricsBucketMatcher` calls of `InstallAuthNotRequiredHandlers`
    /// (server.go:427-510), in upstream order. `metrics/resource` and
    /// `metrics/probes` are registered twice upstream (:457-458, :494, :503);
    /// the set makes that idempotent.
    pub fn install_auth_not_required_handlers(&mut self) {
        for bucket in [
            "healthz",
            "pods",
            "stats",
            "metrics",
            "metrics/cadvisor",
            "metrics/probes",
            "metrics/resource",
            "metrics/resource",
            "metrics/probes",
        ] {
            self.add_metrics_bucket_matcher(bucket);
        }
    }

    /// The `addMetricsBucketMatcher` calls of `InstallAuthRequiredHandlers`
    /// (server.go:519-629): `flagz` only when `ComponentFlagz` is on and a
    /// flagz registry is set (:602-607), `checkpoint` only when
    /// `ContainerCheckpoint` is on (:620-622).
    pub fn install_auth_required_handlers(
        &mut self,
        flagz_enabled: bool,
        checkpoint_enabled: bool,
    ) {
        for bucket in [
            "run",
            "exec",
            "attach",
            "portForward",
            "containerLogs",
            "configz",
        ] {
            self.add_metrics_bucket_matcher(bucket);
        }
        if flagz_enabled {
            self.add_metrics_bucket_matcher("flagz");
        }
        self.add_metrics_bucket_matcher("runningpods");
        if checkpoint_enabled {
            self.add_metrics_bucket_matcher("checkpoint");
        }
    }

    /// `InstallDebuggingDisabledHandlers` (server.go:633-651).
    pub fn install_debugging_disabled_handlers(&mut self) {
        for bucket in [
            "run",
            "exec",
            "attach",
            "portForward",
            "containerLogs",
            "runningpods",
            "pprof",
            "logs",
        ] {
            self.add_metrics_bucket_matcher(bucket);
        }
    }

    /// `InstallSystemLogHandler` (server.go:655-656).
    pub fn install_system_log_handler(&mut self) {
        self.add_metrics_bucket_matcher("logs");
    }

    /// `InstallProfilingHandler` (server.go:705-706).
    pub fn install_profiling_handler(&mut self) {
        self.add_metrics_bucket_matcher("debug");
    }

    /// `installStatusZ` (server.go:393-396): behind `ComponentStatusz`.
    pub fn install_status_z(&mut self, statusz_enabled: bool) {
        if statusz_enabled {
            self.add_metrics_bucket_matcher("statusz");
        }
    }

    /// `addMetricsBucketMatcher`: "not thread safe and should not be used
    /// dynamically" -- hence `&mut self`.
    pub fn add_metrics_bucket_matcher(&mut self, bucket: &str) {
        self.buckets.insert(bucket.to_string());
    }

    /// `getMetricBucket`.
    pub fn get_metric_bucket(&self, path: &str) -> String {
        let root = get_url_root_path(path);
        if self.buckets.contains(&root) {
            return root;
        }
        "other".to_string()
    }

    /// `getMetricMethodBucket`: unknown or invalid HTTP verbs are `other`.
    pub fn get_metric_method_bucket(&self, method: &str) -> String {
        if self.method_buckets.contains(method) {
            return method.to_string();
        }
        "other".to_string()
    }
}

impl Default for MetricsBuckets {
    fn default() -> Self {
        Self::new()
    }
}

/// `longRunningRequestPathMap` (server.go:1152-1157). Upstream keys it
/// `portforward` (lower case) while the bucket is `portForward`, so a
/// port-forward request is never reported long-running; replicated as-is
/// (#3250).
const LONG_RUNNING_REQUEST_PATHS: [&str; 4] = ["exec", "attach", "portforward", "debug"];

/// `isLongRunningRequest` (server.go:1160-1163): fed the bucketed path by
/// `ServeHTTP` (:1187-1189).
pub fn is_long_running_request(path: &str) -> bool {
    LONG_RUNNING_REQUEST_PATHS.contains(&path)
}

/// `getURLRootPath` (server.go:1139-1150): the first path segment, or
/// `metrics/<sub>` for a `/metrics/...` path.
pub fn get_url_root_path(path: &str) -> String {
    let trimmed = path.strip_prefix('/').unwrap_or(path);
    let mut parts = trimmed.splitn(3, '/');
    let first = parts.next().unwrap_or("");
    if first == "metrics" {
        if let Some(second) = parts.next() {
            return format!("{first}/{second}");
        }
    }
    first.to_string()
}

/// `Server.ServeHTTP`'s request instrumentation (server.go:1176-1200), as the
/// outermost layer of the kubelet API router: upstream's `ServeHTTP` wraps the
/// whole restful container, so requests the auth filter rejects are counted too.
#[derive(Debug)]
struct MetricsFilterState {
    buckets: MetricsBuckets,
    /// `"readonly"` when `s.auth == nil`, else `"readwrite"` (:1179-1185).
    server_type: &'static str,
}

/// `defer HTTPInflightRequests.WithLabelValues(...).Dec()` (:1194): a guard so
/// the decrement also runs when the request future is dropped (client gone).
struct InflightGuard(prometheus::Gauge);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.dec();
    }
}

async fn metrics_filter(
    axum::extract::State(state): axum::extract::State<std::sync::Arc<MetricsFilterState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use crate::server_metrics::{HTTP_INFLIGHT_REQUESTS, HTTP_REQUESTS, HTTP_REQUESTS_DURATION};
    let method = state
        .buckets
        .get_metric_method_bucket(req.method().as_str());
    let path = state.buckets.get_metric_bucket(req.uri().path());
    let long_running = is_long_running_request(&path).to_string();
    let labels = [
        method.as_str(),
        path.as_str(),
        state.server_type,
        long_running.as_str(),
    ];

    HTTP_REQUESTS.with_label_values(&labels).inc();

    let inflight = HTTP_INFLIGHT_REQUESTS.with_label_values(&labels);
    inflight.inc();
    let _inflight = InflightGuard(inflight);

    // server.go:1196-1197:
    //   startTime := time.Now()
    //   defer HTTPRequestsDuration.WithLabelValues(...).Observe(SinceInSeconds(startTime))
    // Go evaluates a deferred call's arguments at the `defer` statement, so
    // upstream observes the (near-zero) time elapsed since `startTime` right
    // here, not the request duration. Ported as-is rather than "fixed", so the
    // series matches upstream's.
    let start = std::time::Instant::now();
    HTTP_REQUESTS_DURATION
        .with_label_values(&labels)
        .observe(start.elapsed().as_secs_f64());

    next.run(req).await
}

/// Wrap `router` in `Server.ServeHTTP`'s HTTP request metrics (server.go:1176).
/// `auth_enabled` is `s.auth != nil` and picks the `server_type` label. Must be
/// applied last (outside [`crate::server_auth::install_auth_filter`]).
pub fn install_metrics_filter(
    router: Router,
    buckets: MetricsBuckets,
    auth_enabled: bool,
) -> Router {
    crate::server_metrics::register();
    let state = std::sync::Arc::new(MetricsFilterState {
        buckets,
        server_type: if auth_enabled {
            "readwrite"
        } else {
            "readonly"
        },
    });
    router.layer(axum::middleware::from_fn_with_state(state, metrics_filter))
}

static FLAGZ: std::sync::OnceLock<kubernetes_rs_common::flagz::NamedFlagSetsReader> =
    std::sync::OnceLock::new();

/// `kubeletDeps.Flagz = flagz.NamedFlagSetsReader{...}`
/// (cmd/kubelet/app/server.go:270-275): set once from the parsed command line,
/// and only when `ComponentFlagz` is enabled. Unset leaves `/flagz`
/// uninstalled (`s.flagz != nil`, server.go:603).
pub fn set_flagz_reader(reader: kubernetes_rs_common::flagz::NamedFlagSetsReader) {
    let _ = FLAGZ.set(reader);
}

/// `ComponentFlagz` is on and a flagz registry was set (server.go:602-603).
pub fn flagz_installed() -> bool {
    FLAGZ.get().is_some()
        && kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::ComponentFlagz,
        )
}

/// `flagz.Install(s.restfulCont, ComponentKubelet, s.flagz)` behind the
/// `ComponentFlagz` gate and `s.flagz != nil` (server.go:602-607, inside
/// `InstallAuthRequiredHandlers`).
pub fn install_flagz(router: Router) -> Router {
    kubernetes_rs_common::flagz::install_if_enabled(
        router,
        COMPONENT_KUBELET,
        FLAGZ
            .get()
            .cloned()
            .map(|r| Box::new(r) as Box<dyn kubernetes_rs_common::flagz::FlagReader>),
    )
}

/// The `ContainerCheckpoint` gate, read once when the handlers are installed
/// (server.go:620 reads it inside `InstallAuthRequiredHandlers`).
pub fn checkpoint_enabled() -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled("ContainerCheckpoint").unwrap_or(false)
}

/// The `NewServer` bucket inputs for this kubelet's installed handlers:
/// `enable_debugging_handlers` is `kubeCfg.EnableDebuggingHandlers`,
/// `ComponentStatusz` follows its gate, `checkpoint` follows
/// [`checkpoint_enabled`], and `flagz` follows [`flagz_installed`]
/// (server.go:602-607).
pub fn server_bucket_options(enable_debugging_handlers: bool) -> ServerBucketOptions {
    ServerBucketOptions {
        enable_debugging_handlers,
        flagz_enabled: flagz_installed(),
        checkpoint_enabled: checkpoint_enabled(),
        statusz_enabled: kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::ComponentStatusz,
        ),
    }
}

/// `authorizer.AttributesRecord` (as populated by `GetRequestAttributes`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RequestAttributes {
    pub user: String,
    pub verb: String,
    pub namespace: String,
    pub api_group: String,
    pub api_version: String,
    pub resource: String,
    pub subresource: String,
    pub name: String,
    pub resource_request: bool,
    pub path: String,
}

const STATS_PATH: &str = "/stats/";
const METRICS_PATH: &str = "/metrics";
const LOGS_PATH: &str = "/logs/";
const CHECKPOINT_PATH: &str = "/checkpoint/";
const PODS_PATH: &str = "/pods";
const RUNNING_PODS_PATH: &str = "/runningpods/";

/// `isSubpath` (pkg/kubelet/server/auth.go:56-59).
pub fn is_subpath(subpath: &str, path: &str) -> bool {
    let path = path.strip_suffix('/').unwrap_or(path);
    subpath == path || (subpath.starts_with(path) && subpath.as_bytes()[path.len()] == b'/')
}

/// `nodeAuthorizerAttributesGetter.GetRequestAttributes`
/// (pkg/kubelet/server/auth.go:77-148). `KubeletFineGrainedAuthz` is read by
/// name (it has no typed `Feature` variant); the `/flagz` -> `configz` case is
/// unconditional, as upstream.
pub fn get_request_attributes(
    node_name: &str,
    user: &str,
    method: &str,
    request_path: &str,
) -> Vec<RequestAttributes> {
    let api_verb = match method {
        "POST" => "create",
        "GET" => "get",
        "PUT" => "update",
        "PATCH" => "patch",
        "DELETE" => "delete",
        _ => "",
    };

    let mut subresources: Vec<&str> = Vec::new();
    if kubernetes_rs_common::feature_gates::gate_enabled("KubeletFineGrainedAuthz").unwrap_or(false)
    {
        if is_subpath(request_path, PODS_PATH) {
            subresources.push("pods");
        } else if is_subpath(request_path, "/healthz") {
            subresources.push("healthz");
        } else if is_subpath(request_path, "/configz") {
            subresources.push("configz");
        // upstream puts runningpods last (it allocates a new string on every
        // check); the case order is preserved.
        } else if is_subpath(request_path, RUNNING_PODS_PATH) {
            subresources.push("pods");
        }
    }

    if is_subpath(request_path, STATS_PATH) {
        subresources.push("stats");
    } else if is_subpath(request_path, METRICS_PATH) {
        subresources.push("metrics");
    } else if is_subpath(request_path, LOGS_PATH) {
        // "log" to match other log subresources (pods/log, etc)
        subresources.push("log");
    } else if is_subpath(request_path, CHECKPOINT_PATH) {
        subresources.push("checkpoint");
    } else if is_subpath(
        request_path,
        kubernetes_rs_common::statusz::DEFAULT_STATUSZ_PATH,
    ) {
        subresources.push("statusz");
    } else if is_subpath(request_path, "/flagz") {
        subresources.push("configz");
    } else {
        subresources.push("proxy");
    }

    subresources
        .into_iter()
        .map(|subresource| RequestAttributes {
            user: user.to_string(),
            verb: api_verb.to_string(),
            namespace: String::new(),
            api_group: String::new(),
            api_version: "v1".to_string(),
            resource: "nodes".to_string(),
            subresource: subresource.to_string(),
            name: node_name.to_string(),
            resource_request: true,
            path: request_path.to_string(),
        })
        .collect()
}

/// The path prefixes `InstallDebuggingDisabledHandlers` (server.go:633-651)
/// answers: `"/run/", "/exec/", "/attach/", "/portForward/", "/containerLogs/",
/// runningPodsPath, pprofBasePath, logsPath`. `/logs/` is registered by the
/// system-log handler install (`server_logs`), not here.
pub const DEBUGGING_DISABLED_PATHS: [&str; 7] = [
    "/run/",
    "/exec/",
    "/attach/",
    "/portForward/",
    "/containerLogs/",
    "/runningpods/",
    "/debug/pprof/",
];

/// `getHandlerForDisabledEndpoint` / the handler of
/// `InstallDebuggingDisabledHandlers`: `http.Error(w, msg, 405)`.
pub fn disabled_endpoint(msg: &'static str) -> axum::response::Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )],
        format!("{msg}\n"),
    )
        .into_response()
}

/// `(*Server).InstallDebuggingDisabledHandlers` (server.go:633-651): with
/// `EnableDebuggingHandlers` off, every method on the debugging prefixes
/// answers 405 "Debug endpoints are disabled.". A Go `ServeMux` pattern ending
/// in `/` also matches the subtree and redirects the bare path to it; here the
/// bare path, the prefix and the subtree answer directly.
pub fn install_debugging_disabled_handlers(router: Router) -> Router {
    use axum::routing::any;
    let mut router = router;
    for prefix in DEBUGGING_DISABLED_PATHS {
        let handler = any(|| async { disabled_endpoint("Debug endpoints are disabled.") });
        router = router
            .route(prefix.trim_end_matches('/'), handler.clone())
            .route(prefix, handler.clone())
            .route(&format!("{prefix}*rest"), handler);
    }
    router
}

/// `RegisteredHandlePaths()` (server.go:146-165) of this kubelet's router.
///
/// Upstream's `filteringContainer.Handle` records only the paths given to
/// `Container.Handle`; go-restful `WebService`s (`/pods`, `/stats/`, `/run`,
/// `/exec`, `/attach`, `/portForward`, `/containerLogs`, `/runningpods/`,
/// `/checkpoint/`, the enabled `/logs/` and `/debug/pprof/`) are not recorded
/// (server_test.go `TestStatusz` expects exactly `/configz /debug /healthz
/// /metrics`). `installStatusZ` (server.go:393-398) hands this list to
/// `statusz.WithListedPaths`. Only paths this kubelet really serves are listed
/// (so `/flagz` only when [`flagz_installed`]), in upstream's registration
/// order:
///
/// * `InstallAuthNotRequiredHandlers`: `/healthz` and its checks
///   (`healthz.InstallHandler`: `/healthz/ping`, `/healthz/log`,
///   `/healthz/syncloop`), `/metrics/slis`,
///   `/metrics`, `/metrics/cadvisor`, `/metrics/resource`, `/metrics/probes`.
/// * `enable_debugging_handlers`: `InstallAuthRequiredHandlers`' `/configz`
///   and, when `flagz_installed`, `/flagz`;
///   `InstallSystemLogHandler`'s `/logs/` only when
///   `enable_system_log_handler` is off; `InstallProfilingHandler`'s
///   `/debug/pprof/` only when `enable_profiling_handler` is off;
///   `InstallDebugFlagsHandler`'s `/debug/flags/v` (both branches).
/// * otherwise `InstallDebuggingDisabledHandlers` (server.go:633-651):
///   [`DEBUGGING_DISABLED_PATHS`] and `/logs/`.
pub fn registered_handle_paths(
    enable_debugging_handlers: bool,
    enable_system_log_handler: bool,
    enable_profiling_handler: bool,
    flagz_installed: bool,
) -> Vec<String> {
    let mut paths: Vec<&str> = vec![
        "/healthz",
        "/healthz/ping",
        "/healthz/log",
        "/healthz/syncloop",
        "/metrics/slis",
        "/metrics",
        "/metrics/cadvisor",
        "/metrics/resource",
        "/metrics/probes",
    ];
    if enable_debugging_handlers {
        paths.push("/configz");
        if flagz_installed {
            paths.push("/flagz");
        }
        if !enable_system_log_handler {
            paths.push("/logs/");
        }
        if !enable_profiling_handler {
            paths.push("/debug/pprof/");
        }
        paths.push("/debug/flags/v");
    } else {
        paths.extend(DEBUGGING_DISABLED_PATHS);
        paths.push("/logs/");
    }
    paths.into_iter().map(String::from).collect()
}

/// The switches of `NewServer` (pkg/kubelet/server/server.go:311-330) that
/// decide which handlers are installed.
#[derive(Debug, Clone)]
pub struct ServerRouterOptions {
    /// `kubeCfg.EnableDebuggingHandlers`.
    pub enable_debugging_handlers: bool,
    /// `kubeCfg.EnableSystemLogHandler`.
    pub enable_system_log_handler: bool,
    /// `NodeLogQuery` gate and `kubeCfg.EnableSystemLogQuery`.
    pub enable_system_log_query: bool,
    /// `kubeCfg.EnableProfilingHandler`.
    pub enable_profiling_handler: bool,
    /// `kubeCfg.EnableContentionProfiling`.
    pub enable_contention_profiling: bool,
    /// `kubeCfg.EnableDebugFlagsHandler`.
    pub enable_debug_flags_handler: bool,
    /// `getCheckpointsDir` (kubelet_getters.go:89).
    pub checkpoints_dir: std::path::PathBuf,
    /// Root of the `/logs/` handler (`/var/log`).
    pub logs_root: std::path::PathBuf,
}

/// `/metrics`: the component registry and the volume stats collector, which
/// reads the resource analyzer at scrape time.
async fn handle_metrics(
    metrics: Arc<kubernetes_rs_common::observability::MetricsRegistry>,
    state: ServerState,
) -> String {
    let mut body = metrics.gather();
    if let Some(kubelet) = state.kubelet.as_ref() {
        let mut cri = kubelet.runtime.cri_client();
        let analyzer = kubelet.resource_analyzer.get();
        match host_stats(kubelet) {
            Ok(host) => body.push_str(
                &crate::server_volume_stats_metrics::collect(
                    &mut cri,
                    stats_from_cri(),
                    &host,
                    &|uid| analyzer.and_then(|a| a.get_pod_volume_stats(uid)),
                )
                .await,
            ),
            Err(e) => tracing::debug!("volume stats metrics: {e}"),
        }
        match host_stats(kubelet) {
            Ok(host) => body.push_str(
                &crate::server_log_metrics::collect(&mut cri, stats_from_cri(), &host, &|uid| {
                    analyzer
                        .and_then(|a| a.get_pod_volume_stats(uid))
                        .map_or_else(Vec::new, |v| v.ephemeral_volumes)
                })
                .await,
            ),
            Err(e) => tracing::debug!("log metrics: {e}"),
        }
    }
    body
}

/// The handler installation of `NewServer` (server.go:311-328), up to and
/// including `installStatusZ`: `InstallAuthNotRequiredHandlers`, then
/// `InstallAuthRequiredHandlers` + `InstallSystemLogHandler` +
/// `InstallProfilingHandler` + `InstallDebugFlagsHandler` or
/// `InstallDebuggingDisabledHandlers`, then `installStatusZ`. The caller wraps
/// the result in the auth filter (`InstallAuthFilter`, server.go:312-314) and
/// the metrics filter (`ServeHTTP`, :1176).
pub fn build_server_router(
    state: ServerState,
    metrics: Arc<kubernetes_rs_common::observability::MetricsRegistry>,
    kubelet_config: Arc<crate::config::KubeletConfiguration>,
    opts: ServerRouterOptions,
) -> Router {
    let cri = state.kubelet.as_ref().map(|k| k.runtime.cri_client());
    // The `machine_*` metrics rendered on `/metrics/cadvisor` read the same
    // cached machine info node status uses (`GetCachedMachineInfo`).
    // Computed once at startup, like the CRI descriptors are cached: a
    // machine that is unreadable (broken `/proc` or `/sys`) falls back to
    // `machine_scrape_error 1` with no metric families.
    let machine_info = state
        .kubelet
        .as_ref()
        .and_then(|k| k.node_capacity_info.machine_info.clone());
    let volume_stats_state = state.clone();
    let app = Router::new()
        .route(
            "/metrics",
            get(move || handle_metrics(metrics.clone(), volume_stats_state.clone())),
        )
        .merge(crate::server_metrics_endpoints::router())
        .merge(crate::server_resource_metrics::router(cri.clone()))
        .merge(crate::server_cri_metrics::router(cri.clone(), machine_info))
        .merge(auth_not_required_router(state.clone()));
    // server.go:315-325 `InstallAuthRequiredHandlers` /
    // `InstallDebuggingDisabledHandlers`: the debugging handlers (and
    // /configz, /runningpods/) exist only when `EnableDebuggingHandlers`.
    let checkpoint_gate = checkpoint_enabled();
    let app = if opts.enable_debugging_handlers {
        let run_state = crate::streaming_server::RunState {
            server: state.clone(),
            checkpoints_dir: opts.checkpoints_dir.clone(),
        };
        let app = app
            .route(
                "/configz",
                get(|| async move { Json(kubelet_config.as_ref().clone()) }),
            )
            .merge(
                axum::Router::new()
                    // These look the pod up (`GetPodByName`) and translate
                    // UIDs through the kubelet's static-pod table
                    // (`TranslatePodUID`), so they need `RunState`.
                    .route(
                        "/exec/:namespace/:pod/:container",
                        get(crate::streaming_server::handle_exec)
                            .post(crate::streaming_server::handle_exec),
                    )
                    .route(
                        "/attach/:namespace/:pod/:container",
                        get(crate::streaming_server::handle_attach)
                            .post(crate::streaming_server::handle_attach),
                    )
                    .route(
                        "/portForward/:namespace/:pod",
                        get(crate::streaming_server::handle_portforward)
                            .post(crate::streaming_server::handle_portforward),
                    )
                    .route(
                        "/exec/:namespace/:pod/:uid/:container",
                        get(crate::streaming_server::handle_exec_uid)
                            .post(crate::streaming_server::handle_exec_uid),
                    )
                    .route(
                        "/attach/:namespace/:pod/:uid/:container",
                        get(crate::streaming_server::handle_attach_uid)
                            .post(crate::streaming_server::handle_attach_uid),
                    )
                    .route(
                        "/portForward/:namespace/:pod/:uid",
                        get(crate::streaming_server::handle_portforward_uid)
                            .post(crate::streaming_server::handle_portforward_uid),
                    )
                    .route(
                        "/containerLogs/:namespace/:pod/:container",
                        get(crate::streaming_server::handle_container_logs),
                    )
                    .with_state(run_state.clone()),
            )
            .merge(running_pods_router(state))
            .merge(crate::streaming_server::run_router(
                run_state,
                checkpoint_gate,
            ));
        // server.go:602-607 `flagz.Install` (InstallAuthRequiredHandlers).
        let app = install_flagz(app);
        // server.go:322-323 `InstallProfilingHandler` / `InstallDebugFlagsHandler`.
        let app = crate::server_debug::install_profiling_handler(
            app,
            opts.enable_profiling_handler,
            opts.enable_contention_profiling,
        );
        crate::server_debug::install_debug_flags_handler(
            app,
            opts.enable_debug_flags_handler,
            std::sync::Arc::new(crate::server_debug::glog_setter),
        )
    } else {
        install_debugging_disabled_handlers(app)
    };
    // server.go:315-325 InstallSystemLogHandler / InstallDebuggingDisabledHandlers.
    let app = crate::server_logs::install_logs_handlers(
        app,
        opts.enable_debugging_handlers,
        opts.enable_system_log_handler,
        opts.enable_system_log_query,
        opts.logs_root.clone(),
    );
    // server.go:328 `installStatusZ()`: last, over the routes registered so far.
    let registered = registered_handle_paths(
        opts.enable_debugging_handlers,
        opts.enable_system_log_handler,
        opts.enable_profiling_handler,
        flagz_installed(),
    );
    install_statusz(app, registered)
}

#[cfg(test)]
mod media_type_tests {
    use super::parse_media_type;

    #[test]
    fn matches_go_parse_media_type() {
        let ok = |v: &str| parse_media_type(v.as_bytes());
        assert_eq!(
            ok("Application/X-WWW-Form-Urlencoded; charset=UTF-8"),
            ("application/x-www-form-urlencoded".into(), None)
        );
        assert_eq!(ok("text/plain; a=b;").1, None); // trailing semicolon
        assert_eq!(ok("text/plain; a=\"b c\"").1, None);
        assert!(ok("application/x-www-form-urlencoded; charset").1.is_some());
        assert!(ok("text/plain; a=b; a=c").1.is_some());
        assert!(ok("text/plain; a=b; a=b").1.is_none());
        assert!(ok("text").1.is_none());
        assert!(ok("text/").1.is_some());
        assert!(ok("/x").1.is_some());
        // Distinct invalid bytes stay distinct (Go compares raw bytes).
        assert!(parse_media_type(b"text/plain; x=\"\x80\"; x=\"\x81\"")
            .1
            .is_some());
        assert!(parse_media_type(b"text/plain; x=\"\x80\"; x=\"\x80\"")
            .1
            .is_none());
        // Invalid byte 0x80 vs the valid UTF-8 encoding of U+F780 (EF 9E 80).
        assert!(
            parse_media_type(b"text/plain; x=\"\x80\"; x=\"\xEF\x9E\x80\"")
                .1
                .is_some()
        );
        assert_ne!(
            ok("application/x-www-form-urlencoded-evil").0,
            "application/x-www-form-urlencoded"
        );
    }
}
