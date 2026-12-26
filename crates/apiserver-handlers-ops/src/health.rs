//! `/healthz`, `/livez`, `/readyz` and their per-check subpaths.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/server/healthz/healthz.go`
//! (`InstallPathHandlerWithHealthyFunc`, `handleRootHealth`,
//! `adaptCheckToHandler`, `getExcludedChecks`) and
//! `staging/src/k8s.io/apiserver/pkg/server/healthz.go`
//! (`AddHealthChecks` / `AddBootSequenceHealthChecks`: boot-sequence checks and
//! post-start-hook checks are on all three endpoints).

use axum::extract::State;
use axum::extract::{Path, RawQuery};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::slis::{observe_healthcheck, HealthcheckStatus};
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

type CheckFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// `healthz.HealthChecker`: a named check.
pub struct HealthChecker {
    pub name: String,
    /// `GroupedHealthChecker.GroupName`: `?exclude=<group>` excludes it too.
    group: Option<&'static str>,
    check: Box<dyn Fn() -> CheckFuture + Send + Sync>,
}

impl HealthChecker {
    pub fn new(
        name: impl Into<String>,
        check: impl Fn() -> CheckFuture + Send + Sync + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            group: None,
            check: Box::new(check),
        }
    }

    /// `healthz.NamedGroupedCheck`.
    pub fn grouped(mut self, group: &'static str) -> Self {
        self.group = Some(group);
        self
    }

    /// A check that is already evaluated (`NamedCheck` over a ready value).
    pub fn ready(name: impl Into<String>, result: Result<(), String>) -> Self {
        Self::new(name, move || {
            let result = result.clone();
            Box::pin(async move { result })
        })
    }

    async fn run(&self) -> Result<(), String> {
        (self.check)().await
    }
}

/// Which endpoint a check list is for (`healthzRegistry` / `livezRegistry` /
/// `readyzRegistry`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HealthEndpoint {
    Healthz,
    Livez,
    Readyz,
}

impl HealthEndpoint {
    /// `name` in `InstallPathHandlerWithHealthyFunc`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Healthz => "healthz",
            Self::Livez => "livez",
            Self::Readyz => "readyz",
        }
    }
}

/// The checks installed on `endpoint`: `PingHealthz`, `LogHealthz`, the storage
/// checks (`addEtcdHealthEndpoint`, server/options/etcd.go: `etcd` and any
/// `etcd-override-{i}` everywhere, the `*-readiness` ones on readyz only), then
/// the boot-sequence checks and every `poststarthook/<name>` check.
pub fn health_checks(state: &Arc<ApiServerState>, endpoint: HealthEndpoint) -> Vec<HealthChecker> {
    let mut checks = vec![
        // `PingHealthz`.
        HealthChecker::ready("ping", Ok(())),
        // `LogHealthz` fails when klog's flush is blocked; this server logs
        // through `tracing`, which has no such flush to block on.
        HealthChecker::ready("log", Ok(())),
    ];
    // `AddHealthChecks` puts a check on all three endpoints,
    // `AddReadyzChecks` on readyz alone.
    let ready = endpoint == HealthEndpoint::Readyz;
    checks.push(storage_check(state, "etcd", None, false));
    if ready {
        checks.push(storage_check(state, "etcd-readiness", None, true));
    }
    for i in 0..state.storage_override_checks.len() {
        let name = format!("etcd-override-{i}");
        checks.push(storage_check(state, name, Some(i), false));
        if ready {
            let name = format!("etcd-override-readiness-{i}");
            checks.push(storage_check(state, name, Some(i), true));
        }
    }
    // `addHealthChecksWithoutLivez` (server/options/etcd.go).
    if endpoint != HealthEndpoint::Livez {
        checks.extend(kms_checks());
    }
    if matches!(endpoint, HealthEndpoint::Readyz) {
        // `addReadyzShutdownCheck` (genericapiserver.go:459-462):
        // `healthz.NewShutdownHealthz(ShutdownInitiated.Signaled())`.
        let initiated = kubernetes_rs_apiserver_plumbing::lifecycle::lifecycle()
            .signals
            .shutdown_initiated
            .is_signaled();
        checks.push(HealthChecker::ready(
            "shutdown",
            if initiated {
                Err("process is shutting down".to_string())
            } else {
                Ok(())
            },
        ));
    }
    let hooks = kubernetes_rs_apiserver_core::post_start_hooks::global();
    // `addHealthChecks` (healthz.go): boot sequence checks are delayed on
    // livez only, by `--livez-grace-period`.
    let hook_checks = hooks
        .checks()
        .into_iter()
        .map(|(name, result)| (name, result.map_err(str::to_string)));
    for (name, result) in hooks.boot_checks().into_iter().chain(hook_checks) {
        let delayed = endpoint == HealthEndpoint::Livez && hooks.in_livez_grace_period(&name);
        let result = if delayed { Ok(()) } else { result };
        checks.push(HealthChecker::ready(name, result));
    }
    checks
}

/// The checks of the KMS plugins of `--encryption-provider-config`: one
/// `kms-providers`, or a `kms-provider-{i}` each (`LoadEncryptionConfig`,
/// encryptionconfig/config.go).
fn kms_checks() -> Vec<HealthChecker> {
    use kubernetes_rs_apiserver_plumbing::encryption_kms::{
        check_providers, health_check, KMS_PROVIDERS_CHECK,
    };
    let Some(installed) = health_check() else {
        return Vec::new();
    };
    if installed.combined {
        // A reload replaces the providers, so they are read when checking.
        return vec![kms_check(KMS_PROVIDERS_CHECK, || {
            health_check().map_or(Ok(()), |c| check_providers(&c.probes))
        })];
    }
    installed
        .probes
        .iter()
        .enumerate()
        .map(|(i, probe)| {
            let probe = probe.clone();
            kms_check(format!("kms-provider-{i}"), move || probe.check())
        })
        .collect()
}

fn kms_check(
    name: impl Into<String>,
    check: impl Fn() -> Result<(), String> + Clone + Send + Sync + 'static,
) -> HealthChecker {
    HealthChecker::new(name, move || {
        let check = check.clone();
        Box::pin(async move {
            // The KMS calls block.
            tokio::task::spawn_blocking(check)
                .await
                .unwrap_or_else(|e| Err(e.to_string()))
        })
    })
}

/// An `etcd` or `etcd-readiness` grouped check, of the default servers or of
/// the `target`th override server list.
fn storage_check(
    state: &Arc<ApiServerState>,
    name: impl Into<String>,
    target: Option<usize>,
    ready: bool,
) -> HealthChecker {
    let state = state.clone();
    HealthChecker::new(name, move || {
        let state = state.clone();
        Box::pin(async move { check_storage(&state, target, ready).await })
    })
    .grouped(if ready { "etcd-readiness" } else { "etcd" })
}

fn text_response(status: StatusCode, body: String) -> Response {
    let mut resp = (status, body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

/// `formatQuoted`: `"a","b"`.
fn format_quoted(names: &BTreeSet<String>) -> String {
    names
        .iter()
        .map(|n| format!("{n:?}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// `handleRootHealth`: serves `checks` for the endpoint called `name`.
/// `query` is the raw query string (`exclude=<check>` repeated, `verbose`).
pub async fn handle_root_health(
    name: &str,
    checks: &[HealthChecker],
    query: Option<&str>,
) -> Response {
    let params: Vec<(String, String)> = url::form_urlencoded::parse(query.unwrap_or("").as_bytes())
        .into_owned()
        .collect();
    let excluded: BTreeSet<String> = params
        .iter()
        .filter(|(k, _)| k == "exclude")
        .map(|(_, v)| v.clone())
        .collect();
    let mut unknown_excluded = excluded.clone();
    let mut failed_verbose_log = String::new();
    let mut failed_checks = Vec::new();
    let mut individual = String::new();
    for check in checks {
        if excluded.contains(&check.name) {
            unknown_excluded.remove(&check.name);
            individual.push_str(&format!("[+]{} excluded: ok\n", check.name));
            continue;
        }
        if let Some(group) = check.group.filter(|g| excluded.contains(*g)) {
            unknown_excluded.remove(group);
            individual.push_str(&format!("[+]{} excluded with {group}: ok\n", check.name));
            continue;
        }
        match check.run().await {
            Err(err) => {
                observe_healthcheck(&check.name, name, HealthcheckStatus::Error);
                // "don't include the error since this endpoint is public."
                individual.push_str(&format!("[-]{} failed: reason withheld\n", check.name));
                failed_verbose_log.push_str(&format!("[-]{} failed: {err}\n", check.name));
                failed_checks.push(check.name.clone());
            }
            Ok(()) => {
                observe_healthcheck(&check.name, name, HealthcheckStatus::Success);
                individual.push_str(&format!("[+]{} ok\n", check.name));
            }
        }
    }
    if !unknown_excluded.is_empty() {
        individual.push_str(&format!(
            "warn: some health checks cannot be excluded: no matches for {}\n",
            format_quoted(&unknown_excluded)
        ));
    }
    // "always be verbose on failure"
    if !failed_checks.is_empty() {
        tracing::info!(
            "{} check failed: {name}\n{failed_verbose_log}",
            failed_checks.join(",")
        );
        return text_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{individual}{name} check failed\n"),
        );
    }
    if !params.iter().any(|(k, _)| k == "verbose") {
        return text_response(StatusCode::OK, "ok".to_string());
    }
    text_response(StatusCode::OK, format!("{individual}{name} check passed\n"))
}

/// `adaptCheckToHandler`: `<endpoint>/<check name>`; `None` is a 404 (no such
/// check on the endpoint's mux).
pub async fn handle_single_check(checks: &[HealthChecker], name: &str) -> Response {
    let Some(check) = checks.iter().find(|c| c.name == name) else {
        return text_response(StatusCode::NOT_FOUND, "404 page not found\n".to_string());
    };
    match check.run().await {
        Err(e) => text_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("internal server error: {e}\n"),
        ),
        Ok(()) => text_response(StatusCode::OK, "ok".to_string()),
    }
}

/// [`handle_single_check`], where the 404 for an unknown check is the mux's
/// not-found: it is the `notfoundhandler` at the end of the delegation chain
/// upstream (not_found_handler.go:47-69), so a request made before the HTTP
/// paths were installed gets the negotiated 503 instead.
async fn handle_single_check_or_unavailable(
    checks: &[HealthChecker],
    name: &str,
    req: axum::extract::Request,
) -> Response {
    // Decided before awaiting: `Request` is not `Sync`.
    let unavailable = if checks.iter().any(|c| c.name == name) {
        None
    } else {
        kubernetes_rs_apiserver_plumbing::lifecycle::not_found_handler_unavailable(&req)
    };
    drop(req);
    match unavailable {
        Some(r) => r,
        None => handle_single_check(checks, name).await,
    }
}

pub async fn healthz(
    State(state): State<Arc<ApiServerState>>,
    RawQuery(query): RawQuery,
) -> Response {
    let checks = health_checks(&state, HealthEndpoint::Healthz);
    handle_root_health("healthz", &checks, query.as_deref()).await
}

pub async fn livez(
    State(state): State<Arc<ApiServerState>>,
    RawQuery(query): RawQuery,
) -> Response {
    let checks = health_checks(&state, HealthEndpoint::Livez);
    handle_root_health("livez", &checks, query.as_deref()).await
}

pub async fn readyz(
    State(state): State<Arc<ApiServerState>>,
    RawQuery(query): RawQuery,
) -> Response {
    let checks = health_checks(&state, HealthEndpoint::Readyz);
    handle_root_health("readyz", &checks, query.as_deref()).await
}

pub async fn healthz_check(
    State(state): State<Arc<ApiServerState>>,
    Path(name): Path<String>,
    req: axum::extract::Request,
) -> Response {
    let checks = health_checks(&state, HealthEndpoint::Healthz);
    handle_single_check_or_unavailable(&checks, &name, req).await
}

pub async fn livez_check(
    State(state): State<Arc<ApiServerState>>,
    Path(name): Path<String>,
    req: axum::extract::Request,
) -> Response {
    let checks = health_checks(&state, HealthEndpoint::Livez);
    handle_single_check_or_unavailable(&checks, &name, req).await
}

pub async fn readyz_check(
    State(state): State<Arc<ApiServerState>>,
    Path(name): Path<String>,
    req: axum::extract::Request,
) -> Response {
    let checks = health_checks(&state, HealthEndpoint::Readyz);
    handle_single_check_or_unavailable(&checks, &name, req).await
}

/// Storage connectivity check (the `etcd` / `etcd-readiness` checks): the
/// `newETCD3Check` closure of the matching endpoint (factory/etcd3.go:153-223),
/// a bounded `Get` of `/registry/health` behind a rate limiter, not a list of
/// every namespace.
async fn check_storage(
    state: &Arc<ApiServerState>,
    target: Option<usize>,
    ready: bool,
) -> Result<(), String> {
    let result = match target {
        None => {
            let check = if ready {
                &state.storage_ready_check
            } else {
                &state.storage_health_check
            };
            check.check(&*state.storage).await
        }
        Some(i) => {
            let checks = &state.storage_override_checks[i];
            let check = if ready { &checks.ready } else { &checks.health };
            check
                .check(state.storage.etcd_override_health_targets()[i])
                .await
        }
    };
    result.map_err(|e| format!("Storage check failed: {}", e))
}

/// Metrics endpoint - returns Prometheus metrics
pub async fn metrics(State(state): State<Arc<ApiServerState>>) -> String {
    // `apiserver_storage_size_bytes` is collected at scrape time.
    let collected =
        kubernetes_rs_storage::db_size_monitor::collect_storage_size(&state.storage).await;
    state.metrics.gather_with(collected)
}

/// `DELETE /metrics` (only routed with `--profiling`): upstream
/// `routes.MetricsWithReset` -> `metrics.HandlerWithReset`
/// (component-base/metrics/http.go:77-87) resets every resettable metric and
/// answers `metrics reset\n`.
pub async fn metrics_reset(State(state): State<Arc<ApiServerState>>) -> &'static str {
    state.metrics.reset();
    "metrics reset\n"
}

/// CPU profiling endpoint - returns pprof CPU profile
/// This endpoint captures CPU profiling data for performance analysis
#[cfg(feature = "pprof")]
pub async fn pprof_profile() -> Result<Vec<u8>, (StatusCode, String)> {
    use pprof::ProfilerGuard;
    use std::time::Duration;

    // Create a profiler guard
    let guard = ProfilerGuard::new(100).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to start profiler: {}", e),
        )
    })?;

    // Profile for 30 seconds
    tokio::time::sleep(Duration::from_secs(30)).await;

    // Build the report
    match guard.report().build() {
        Ok(report) => {
            let mut buffer = Vec::new();
            report.flamegraph(&mut buffer).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to generate flamegraph: {}", e),
                )
            })?;
            Ok(buffer)
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to build profile report: {}", e),
        )),
    }
}

/// Heap profiling endpoint - returns heap allocation profile
/// This endpoint provides information about memory allocations
#[cfg(feature = "pprof")]
pub async fn pprof_heap() -> Result<String, (StatusCode, String)> {
    // In Rust, we don't have runtime heap profiling like Go
    // This would require integration with jemalloc or another allocator
    // For now, return a stub response
    Ok("Heap profiling requires jemalloc or similar allocator integration".to_string())
}

/// Goroutine profiling endpoint (Rust equivalent: thread/task info)
/// This endpoint provides information about active threads and async tasks
pub async fn pprof_goroutine() -> Result<String, (StatusCode, String)> {
    // Collect thread information
    let thread_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    // Get Tokio runtime stats if available
    let runtime_info = format!(
        "Active threads: {}\nNote: Detailed async task profiling requires additional runtime instrumentation\n",
        thread_count
    );

    Ok(runtime_info)
}

/// Block profiling endpoint stub
/// Returns information about blocking operations
pub async fn pprof_block() -> Result<String, (StatusCode, String)> {
    Ok("Block profiling in Rust requires custom instrumentation\n\
        Consider using tokio-console for async task blocking analysis"
        .to_string())
}

/// Mutex profiling endpoint stub
/// Returns information about mutex contention
pub async fn pprof_mutex() -> Result<String, (StatusCode, String)> {
    Ok("Mutex profiling in Rust requires custom instrumentation\n\
        Consider using parking_lot with contention metrics"
        .to_string())
}

/// Symbol lookup endpoint
/// Returns symbol information for profiling
pub async fn pprof_symbol() -> String {
    "Symbol lookup not implemented\n\
     Rust binaries contain symbol information in debug builds"
        .to_string()
}

/// Trace endpoint - returns execution trace
/// This endpoint captures execution traces for analysis
pub async fn pprof_trace() -> Result<String, (StatusCode, String)> {
    Ok(
        "Execution tracing in Rust requires tokio-console or tracing subscriber integration"
            .to_string(),
    )
}

/// `Cache-Control` of both OIDC documents: `public, max-age=<maxAge>` with
/// `maxAge = GetCacheAgeMaxSeconds()`, hard-coded to 3600 upstream
/// (pkg/serviceaccount/jwt.go:304-307; pkg/routes/openidmetadata.go:39-41,
/// :97-109).
const OIDC_CACHE_CONTROL: &str = "public, max-age=3600";

/// `mimeJWKS`, the JWKS content type (RFC 7517 §8.5.1;
/// pkg/routes/openidmetadata.go:46).
const MIME_JWKS: &str = "application/jwk-set+json";

fn oidc_response(content_type: &'static str, doc: &serde_json::Value) -> Response {
    let body = serde_json::to_vec(doc).unwrap_or_default();
    (
        [
            (axum::http::header::CONTENT_TYPE, content_type),
            (axum::http::header::CACHE_CONTROL, OIDC_CACHE_CONTROL),
        ],
        body,
    )
        .into_response()
}

/// OpenID Connect discovery endpoint
/// (pkg/routes/openidmetadata.go `serveConfiguration`). Like upstream, the
/// route is only served when an issuer and verification keys are configured
/// (`NewOpenIDMetadataProvider`, controlplane/apiserver/server.go:104-125);
/// otherwise it is not installed and the path is a 404.
pub async fn openid_configuration(State(state): State<Arc<ApiServerState>>) -> Response {
    match state.token_manager.openid_config_json() {
        Ok(Some(cfg)) => oidc_response("application/json", &cfg),
        Ok(None) | Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

/// JSON Web Key Set endpoint (`serveKeys`): the public keys used to verify
/// service account tokens, as `application/jwk-set+json`. Installed or
/// skipped together with the configuration endpoint.
/// K8s ref: pkg/serviceaccount/openidmetadata.go — publicJWKSFromKeys
pub async fn openid_jwks(State(state): State<Arc<ApiServerState>>) -> Response {
    if !matches!(state.token_manager.openid_config_json(), Ok(Some(_))) {
        return StatusCode::NOT_FOUND.into_response();
    }
    match state.token_manager.openid_keyset_json() {
        Some(set) => oidc_response(MIME_JWKS, &set),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
