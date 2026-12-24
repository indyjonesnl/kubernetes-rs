//! kube-proxy's metrics/status HTTP server.
//!
//! Port of `serveMetrics` (cmd/kube-proxy/app/server.go:459-518) and the
//! `MetricsBindAddress` default (pkg/proxy/apis/config/v1alpha1/defaults.go:52-56).
//! Upstream `healthz.InstallHandler`, SLI reset, legacy metrics and configz
//! are installed before statusz captures ListedPaths. Flagz is tracked in
//! #3556.

mod configz;
mod exposition;
mod health;
use kubernetes_rs_common::debug_routes as profiling;

pub use configz::ConfigRegistry;
pub use exposition::{kube_proxy_metrics, register_metrics, set_to_current_time, KubeProxyMetrics};
pub use health::{ProxyHealth, ProxyHealthServer};

use axum::{
    extract::{RawQuery, State},
    http::{HeaderMap, Method, StatusCode},
    response::IntoResponse,
    routing::any,
    Router,
};
use std::sync::{Arc, OnceLock};

/// config.GroupName (pkg/proxy/apis/config/register.go:25).
pub const CONFIG_GROUP: &str = "kubeproxy.config.k8s.io";

/// Process-wide registrations, like configz.configs (configz.go:52-54).
pub fn config_registry() -> Arc<ConfigRegistry> {
    static REGISTRY: OnceLock<Arc<ConfigRegistry>> = OnceLock::new();
    Arc::clone(REGISTRY.get_or_init(|| Arc::new(ConfigRegistry::default())))
}

static FLAGZ: OnceLock<kubernetes_rs_common::flagz::NamedFlagSetsReader> = OnceLock::new();

/// `o.flagz = flagz.NamedFlagSetsReader{...}` (cmd/kube-proxy/app/options.go:244-251):
/// set once from the parsed command line, and only when `ComponentFlagz` is
/// enabled. Unset leaves `/flagz` uninstalled (`flagzReader != nil`,
/// server.go:483).
pub fn set_flagz_reader(reader: kubernetes_rs_common::flagz::NamedFlagSetsReader) {
    let _ = FLAGZ.set(reader);
}

/// `ports.ProxyStatusPort` (pkg/cluster/ports/ports.go).
pub const PROXY_STATUS_PORT: u16 = 10249;
/// `ports.ProxyHealthzPort`.
pub const PROXY_HEALTHZ_PORT: u16 = 10256;
/// `defaultMetricsAddress` (defaults.go).
pub const DEFAULT_METRICS_ADDRESS: &str = "127.0.0.1";
/// `kubeProxy` (server.go): the component name statusz is installed with.
pub const KUBE_PROXY: &str = "kube-proxy";

/// Whether Go's `net.SplitHostPort` succeeds (the only thing
/// `AppendPortIfNeeded` uses it for): `host:port` or `[host]:port` with no
/// stray colons or brackets.
fn split_host_port_ok(addr: &str) -> bool {
    let Some(i) = addr.rfind(':') else {
        return false; // missing port in address
    };
    if let Some(rest) = addr.strip_prefix('[') {
        // "[host]:port": the ']' must directly precede the last colon.
        let Some(end) = rest.find(']') else {
            return false; // missing ']' in address
        };
        if end + 1 != i {
            return false;
        }
        !rest[..end].contains(['[', ']']) && !addr[i + 1..].contains([':', '[', ']'])
    } else {
        // Unbracketed: any colon before the last one is a "too many colons".
        !addr[..i].contains([':', '[', ']']) && !addr[i + 1..].contains(['[', ']'])
    }
}

/// `proxyutil.AppendPortIfNeeded` (pkg/proxy/util/utils.go:157-176).
pub fn append_port_if_needed(addr: &str, port: u16) -> String {
    // Return if address is already in "ipv4:port" or "[ipv6]:port" format.
    if split_host_port_ok(addr) {
        return addr.to_string();
    }
    // Simply return for invalid case. This should be caught by validation instead.
    match addr.parse::<std::net::IpAddr>() {
        Err(_) => addr.to_string(),
        Ok(std::net::IpAddr::V4(_)) => format!("{addr}:{port}"),
        Ok(std::net::IpAddr::V6(_)) => format!("[{addr}]:{port}"),
    }
}

/// The `MetricsBindAddress` defaulting of defaults.go:52-56.
pub fn default_metrics_bind_address(addr: &str) -> String {
    if addr.is_empty() {
        format!("{DEFAULT_METRICS_ADDRESS}:{PROXY_STATUS_PORT}")
    } else {
        append_port_if_needed(addr, PROXY_STATUS_PORT)
    }
}

/// No explicit checks are passed to InstallHandler, so only ping is installed
/// (healthz.go:202-205). Verbose is controlled by parameter presence, not value;
/// excludes are repeated parameters, and unmatched names are sorted/quoted
/// (healthz.go:259-265,279-305,322-330).
async fn ping_health(RawQuery(query): RawQuery) -> impl IntoResponse {
    let params: Vec<_> =
        url::form_urlencoded::parse(query.as_deref().unwrap_or_default().as_bytes()).collect();
    let verbose = params.iter().any(|(key, _)| key == "verbose");
    let excluded: std::collections::BTreeSet<_> = params
        .iter()
        .filter(|(key, _)| key == "exclude")
        .map(|(_, value)| value.as_ref())
        .collect();
    let mut body = if excluded.contains("ping") {
        "[+]ping excluded: ok\n".to_owned()
    } else {
        exposition::observe_ping();
        "[+]ping ok\n".to_owned()
    };
    let unknown: Vec<_> = excluded
        .iter()
        .filter(|name| **name != "ping")
        .map(|name| format!("{name:?}"))
        .collect();
    if !unknown.is_empty() {
        body.push_str(&format!(
            "warn: some health checks cannot be excluded: no matches for {}\n",
            unknown.join(",")
        ));
    }
    if verbose {
        body.push_str("healthz check passed\n");
    } else {
        body = "ok".to_owned();
    }
    (
        [
            ("Content-Type", "text/plain; charset=utf-8"),
            ("X-Content-Type-Options", "nosniff"),
        ],
        body,
    )
}

/// The mux of serveMetrics (server.go:464-493), without its listener.
pub fn metrics_router(proxy_mode: &str) -> Router {
    metrics_router_with_config(proxy_mode, config_registry())
}

/// Install the metrics mux with a config registry (configz.go:65-66).
pub fn metrics_router_with_config(proxy_mode: &str, configs: Arc<ConfigRegistry>) -> Router {
    metrics_router_with_flagz(proxy_mode, configs, FLAGZ.get().cloned())
}

/// As [`metrics_router_with_config`] with an explicit `flagzReader`
/// (server.go:459 parameter).
pub fn metrics_router_with_flagz(
    proxy_mode: &str,
    configs: Arc<ConfigRegistry>,
    flagz_reader: Option<kubernetes_rs_common::flagz::NamedFlagSetsReader>,
) -> Router {
    metrics_router_with_profiling(proxy_mode, configs, flagz_reader, false)
}

/// As [`metrics_router_with_flagz`] with the `enableProfiling` gate in
/// serveMetrics (server.go:475-479): `/debug/pprof/` and `/debug/flags/v`
/// are installed only when the flag is set, and both are unlisted.
pub fn metrics_router_with_profiling(
    proxy_mode: &str,
    configs: Arc<ConfigRegistry>,
    flagz_reader: Option<kubernetes_rs_common::flagz::NamedFlagSetsReader>,
    enable_profiling: bool,
) -> Router {
    exposition::initialize();
    exposition::register_metrics(proxy_mode);
    let proxy_mode = proxy_mode.to_owned();
    let router = Router::new()
        .route("/healthz", any(ping_health))
        // Individual checks do not observe SLI metrics (healthz.go:335-343).
        .route(
            "/healthz/ping",
            any(|| async { ([("Content-Type", "text/plain; charset=utf-8")], "ok") }),
        )
        .route(
            "/metrics/slis",
            any(|headers: HeaderMap, method: Method| async move {
                exposition::render(headers, true, method)
            }),
        )
        .route(
            "/proxyMode",
            any(move || {
                let proxy_mode = proxy_mode.clone();
                async move {
                    (
                        [
                            ("Content-Type", "text/plain; charset=utf-8"),
                            ("X-Content-Type-Options", "nosniff"),
                        ],
                        proxy_mode,
                    )
                }
            }),
        )
        .route(
            "/metrics",
            any(|headers: HeaderMap, method: Method| async move {
                exposition::render(headers, false, method)
            }),
        )
        .route(
            "/configz",
            any(|State(configs): State<Arc<ConfigRegistry>>| async move {
                match configs.json() {
                    Ok(body) => (
                        [
                            ("Content-Type", "application/json"),
                            ("X-Content-Type-Options", "nosniff"),
                        ],
                        body,
                    )
                        .into_response(),
                    Err(error) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("error marshaling json: {error}\n"),
                    )
                        .into_response(),
                }
            }),
        )
        .with_state(configs);
    // server.go:475-479: profiling and debug flags, only when enableProfiling.
    // Installed before flagz and statusz, which capture ListedPaths (both are
    // unlisted, so neither /debug/* path appears in the statusz Paths line).
    let router = if enable_profiling {
        profiling::install_debug_handlers(router, std::sync::Arc::new(profiling::glog_setter))
    } else {
        router
    };
    // `if flagzReader != nil { flagz.Install(...) }` (server.go:483-485); the
    // ComponentFlagz gate lives where the reader is built (options.go:244).
    // Installed before statusz, so /flagz is in ListedPaths.
    let flagz_installed = flagz_reader.is_some();
    let router = match flagz_reader {
        Some(reader) => kubernetes_rs_common::flagz::install(router, KUBE_PROXY, Box::new(reader)),
        None => router,
    };
    // ListedPaths excludes neither healthz/ping nor metrics/slis and is sorted
    // (mux/pathrecorder.go:98-105). Read before statusz.Install (server.go:490).
    kubernetes_rs_common::statusz::install_if_enabled(router, KUBE_PROXY, || {
        kubernetes_rs_common::statusz::Registry::new(Some(
            kubernetes_rs_common::compatibility::default_build_effective_version(),
        ))
        .with_listed_paths({
            let mut paths: Vec<String> = [
                "/configz",
                "/healthz",
                "/healthz/ping",
                "/metrics",
                "/metrics/slis",
                "/proxyMode",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            if flagz_installed {
                paths.push(kubernetes_rs_common::flagz::DEFAULT_FLAGZ_PATH.to_owned());
            }
            paths.sort();
            paths
        })
    })
}

/// Listener settings kept separate from the existing KubeProxyConfig so callers
/// of the library retain their config shape while the standalone CLI can set
/// HealthzBindAddress and BindAddressHardFail (server.go:244-245,551-561).
#[derive(Clone, Debug)]
pub struct DiagnosticsOptions {
    pub healthz_bind_address: String,
    pub bind_address_hard_fail: bool,
}

impl Default for DiagnosticsOptions {
    fn default() -> Self {
        Self {
            healthz_bind_address: "0.0.0.0:10256".to_owned(),
            bind_address_hard_fail: false,
        }
    }
}

/// `serveMetrics` (server.go:459-521): empty disables, otherwise retry every 5s.
pub fn serve_metrics(bind_address: String, proxy_mode: &'static str, enable_profiling: bool) {
    serve_metrics_with_errors(bind_address, proxy_mode, None, enable_profiling);
}

pub(crate) fn serve_metrics_with_errors(
    bind_address: String,
    proxy_mode: &'static str,
    errors: Option<tokio::sync::mpsc::UnboundedSender<anyhow::Error>>,
    enable_profiling: bool,
) {
    if bind_address.is_empty() {
        return;
    }
    spawn_server(
        bind_address,
        metrics_router_with_profiling(
            proxy_mode,
            config_registry(),
            FLAGZ.get().cloned(),
            enable_profiling,
        ),
        "starting metrics server failed",
        // serveMetrics sends the listener error as it is (server.go:501).
        false,
        errors,
    );
}

/// server.go:442-456,495-521: retry listener errors every five seconds; hardfail
/// sends one error and never retries. The receiver is handled by run_proxy.
pub(crate) fn spawn_server(
    bind_address: String,
    router: Router,
    label: &'static str,
    wrap_with_label: bool,
    errors: Option<tokio::sync::mpsc::UnboundedSender<anyhow::Error>>,
) {
    tokio::spawn(async move {
        loop {
            let error = match tokio::net::TcpListener::bind(&bind_address).await {
                Ok(listener) => axum::serve(listener, router.clone())
                    .await
                    .err()
                    .map(anyhow::Error::from),
                Err(error) => Some(anyhow::Error::from(error)),
            };
            if let Some(error) = error {
                tracing::error!("{label}: {error}");
                if let Some(errors) = &errors {
                    // `fmt.Errorf("%s: %w")`: the message is the event note.
                    let error = if wrap_with_label {
                        anyhow::anyhow!("{label}: {error}")
                    } else {
                        error
                    };
                    let _ = errors.send(error);
                    return;
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use kubernetes_rs_common::feature_gates::{with_feature, Feature};
    use serial_test::serial;
    use tower::ServiceExt;

    async fn get(app: Router, path: &str, accept: &str) -> (u16, String) {
        let resp = app
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header("Accept", accept)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    // server_test.go:TestStatuszRegistryReceivesListedPaths: the Paths line
    // carries the mux's listed paths (read before /statusz is installed, as
    // `proxyMux.ListedPaths()` is evaluated before `statusz.Install`).
    #[tokio::test]
    #[serial]
    async fn statusz_installed_with_listed_paths() {
        let _g = with_feature(Feature::ComponentStatusz, true);
        let (status, body) = get(metrics_router("iptables"), "/statusz", "text/plain").await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("kube-proxy statusz"), "{body}");
        let line = body
            .lines()
            .map(str::trim)
            .find(|l| l.starts_with("Paths"))
            .unwrap_or_else(|| panic!("no Paths line: {body}"));
        let got: Vec<&str> = line.split_whitespace().skip(1).collect();
        // statusz/statusz.go:237-256 aggregates nested handlers to their
        // first path segment before rendering the Paths line.
        assert_eq!(
            got,
            vec!["/configz", "/healthz", "/metrics", "/proxyMode"],
            "{body}"
        );
    }

    fn flagz_reader() -> kubernetes_rs_common::flagz::NamedFlagSetsReader {
        kubernetes_rs_common::flagz::NamedFlagSetsReader {
            flags: vec![kubernetes_rs_common::flagz::Flag {
                name: "v".into(),
                value: "2".into(),
                classified: false,
            }],
        }
    }

    // server.go:483-485: nil reader => no /flagz.
    #[tokio::test]
    async fn flagz_absent_without_reader() {
        let app = metrics_router_with_flagz("iptables", config_registry(), None);
        let (status, _) = get(app, "/flagz", "text/plain").await;
        assert_eq!(status, 404);
    }

    // server.go:483-485 + statusz installed after flagz (server.go:487-492):
    // /flagz serves and is listed in statusz Paths.
    #[tokio::test]
    #[serial]
    async fn flagz_installed_with_reader_and_listed() {
        let _g = with_feature(Feature::ComponentStatusz, true);
        let app = metrics_router_with_flagz("iptables", config_registry(), Some(flagz_reader()));
        let (status, body) = get(app.clone(), "/flagz", "text/plain").await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("kube-proxy flagz"), "{body}");
        // Upstream randomises the key/value delimiter (flagz.go), so match the line.
        assert!(
            body.lines().any(|l| l.starts_with('v') && l.ends_with('2')),
            "{body}"
        );
        let (_, statusz) = get(app, "/statusz", "text/plain").await;
        let line = statusz
            .lines()
            .map(str::trim)
            .find(|l| l.starts_with("Paths"))
            .unwrap();
        assert!(line.split_whitespace().any(|p| p == "/flagz"), "{statusz}");
    }

    // server.go:487: gate off => no /statusz.
    #[tokio::test]
    #[serial]
    async fn statusz_absent_when_gate_off() {
        let _g = with_feature(Feature::ComponentStatusz, false);
        let (status, _) = get(metrics_router("iptables"), "/statusz", "text/plain").await;
        assert_eq!(status, 404);
    }

    // server.go:470-474
    #[tokio::test]
    async fn proxy_mode_handler() {
        let (status, body) = get(metrics_router("iptables"), "/proxyMode", "").await;
        assert_eq!(status, 200);
        assert_eq!(body, "iptables");
    }

    // utils_test.go:TestAppendPortIfNeeded
    #[test]
    fn append_port() {
        for (addr, port, want) in [
            ("0.0.0.0:12345", 23456, "0.0.0.0:12345"),
            ("9.8.7.6", 12345, "9.8.7.6:12345"),
            ("[::]:12345", 23456, "[::]:12345"),
            ("fd00:1::5", 23456, "[fd00:1::5]:23456"),
            ("[fd00:1::5]", 12345, "[fd00:1::5]"),
        ] {
            assert_eq!(append_port_if_needed(addr, port), want, "{addr}");
        }
    }

    // defaults.go:52-56
    #[test]
    fn metrics_bind_address_default() {
        assert_eq!(default_metrics_bind_address(""), "127.0.0.1:10249");
        assert_eq!(default_metrics_bind_address("0.0.0.0"), "0.0.0.0:10249");
        assert_eq!(default_metrics_bind_address("0.0.0.0:99"), "0.0.0.0:99");
    }

    async fn get_full(app: Router, path: &str) -> (u16, String, HeaderMap) {
        let resp = app
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap(), headers)
    }

    async fn put(app: Router, path: &str, body: &str) -> (u16, String) {
        let resp = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(path)
                    .header("Content-Type", "text/plain")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    fn profiling_router() -> Router {
        metrics_router_with_profiling("iptables", config_registry(), None, true)
    }

    // server.go:475-479: without the flag, all /debug/* paths answer 404.
    #[tokio::test]
    async fn profiling_absent_by_default() {
        for path in [
            "/debug/pprof/",
            "/debug/pprof",
            "/debug/pprof/cmdline",
            "/debug/flags/",
            "/debug/flags",
            "/debug/flags/v",
        ] {
            let (status, _) = get(metrics_router("iptables"), path, "text/plain").await;
            assert_eq!(status, 404, "{path}");
        }
    }

    // server.go:475-479 + profiling.go:25-38: index handler and 302 redirect.
    #[tokio::test]
    async fn profiling_pprof_index_and_redirect() {
        let (status, body, _) = get_full(profiling_router(), "/debug/pprof/").await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("cmdline"), "{body}");
        assert!(body.contains("symbol"), "{body}");

        let (status, body, headers) = get_full(profiling_router(), "/debug/pprof").await;
        assert_eq!(status, 302, "{status}");
        // http.Redirect: GET carries the short HTML body (+ Fprintln newline).
        assert_eq!(body, "<a href=\"/debug/pprof/\">Found</a>.\n\n");
        assert_eq!(
            headers.get(axum::http::header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        assert_eq!(
            headers.get(axum::http::header::LOCATION).unwrap(),
            "/debug/pprof/",
        );
    }

    // profiling.go:46, symbols + cmdline (pprof.Cmdline / pprof.Symbol).
    #[tokio::test]
    async fn profiling_cmdline_and_symbol() {
        let (status, body, headers) = get_full(profiling_router(), "/debug/pprof/cmdline").await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            headers.get(axum::http::header::CONTENT_TYPE).unwrap(),
            "text/plain; charset=utf-8"
        );
        let argv0 = std::env::args().next().unwrap();
        assert!(body.contains(&argv0), "{body}");
        // NUL-joined argv is single-line text.
        let args: Vec<&str> = body.split('\0').collect();
        assert_eq!(args.len(), std::env::args().count());

        let (status, body, _) = get_full(profiling_router(), "/debug/pprof/symbol").await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body, "num_symbols: 1\n");
    }

    // profiling.go:40-45: profile/trace are 501, unknown names are 404,
    // and pprof handlers ignore the method.
    #[tokio::test]
    async fn profiling_unavailable_and_wrong_methods() {
        let (status, _, headers) = get_full(profiling_router(), "/debug/pprof/profile").await;
        assert_eq!(status, 501);
        assert_eq!(
            headers
                .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
                .unwrap(),
            "nosniff"
        );
        let (status, _) = get(profiling_router(), "/debug/pprof/trace", "text/plain").await;
        assert_eq!(status, 501);

        let (status, body) = get(profiling_router(), "/debug/pprof/bogus", "text/plain").await;
        assert_eq!(status, 404, "{body}");
        assert_eq!(body, "Unknown profile\n");

        let resp = profiling_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/debug/pprof/cmdline")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
    }

    // flags.go:60-98: the index lists the single registered flag "v".
    #[tokio::test]
    async fn profiling_flags_index() {
        for path in ["/debug/flags/", "/debug/flags"] {
            let (status, body, headers) = get_full(profiling_router(), path).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(
                headers.get(axum::http::header::CONTENT_TYPE).unwrap(),
                "text/html; charset=utf-8"
            );
            assert!(body.contains("<title>/debug/flags/</title>"), "{body}");
            assert!(body.contains("<tr>v<br>"), "{body}");
        }
    }

    // server.go:490-492: the /debug/* handlers are unlisted, so they never
    // appear in the statusz Paths line (they are not installed into the mux
    // as static listed paths).
    #[tokio::test]
    #[serial]
    async fn profiling_not_in_statusz_paths() {
        let _g = with_feature(Feature::ComponentStatusz, true);
        let (status, body, _) = get_full(profiling_router(), "/statusz").await;
        assert_eq!(status, 200, "{body}");
        let line = body
            .lines()
            .map(str::trim)
            .find(|l| l.starts_with("Paths"))
            .unwrap_or_else(|| panic!("no Paths line: {body}"));
        assert!(!line.contains("/debug/"), "{body}");
        assert!(!line.contains("flags"), "{body}");
    }

    // flags.go:43-98 + logs.go:187-208: set the flag through an injected
    // setter (mirrors kubelet's root_unit/server_debug.rs echo-setter seam).
    #[tokio::test]
    async fn debug_flags_set_via_echo_setter() {
        let setter: super::profiling::StringFlagSetter = std::sync::Arc::new(|v: &[u8]| {
            super::profiling::parse_uint32(v)?;
            let v = String::from_utf8_lossy(v);
            Ok(format!("successfully set klog.logging.verbosity to {v}"))
        });
        let app = super::profiling::install_debug_handlers(Router::new(), setter);
        // non-PUT -> 406
        let (status, body) = get(app.clone(), "/debug/flags/v", "text/plain").await;
        assert_eq!(status, 406, "{body}");
        assert_eq!(body, "unsupported http method\n");
        // PUT "4" -> 200
        let (status, body) = put(app.clone(), "/debug/flags/v", "4").await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body, "successfully set klog.logging.verbosity to 4\n");
        // PUT "abc" -> 400 invalid syntax
        let (status, body) = put(app.clone(), "/debug/flags/v", "abc").await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(body, "strconv.ParseUint: parsing \"abc\": invalid syntax\n");
        // PUT "99999999999" -> 400 out of range (u32 max is 4294967295)
        let (status, body) = put(app, "/debug/flags/v", "99999999999").await;
        assert_eq!(status, 400, "{body}");
        assert!(body.contains("value out of range"), "{body}");
    }

    // flags.go:112-134: setter failure is 400 with the error text.
    #[tokio::test]
    async fn debug_flags_set_failure_is_400() {
        let setter: super::profiling::StringFlagSetter =
            std::sync::Arc::new(|_v: &[u8]| Err("logging is not initialised".to_string()));
        let app = super::profiling::install_debug_handlers(Router::new(), setter);
        let (status, body) = put(app, "/debug/flags/v", "3").await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(body, "logging is not initialised\n");
    }
}

#[cfg(test)]
mod listener_tests {
    use super::*;

    // serveMetrics/serveHealthz error channels send once and never retry in
    // hardfail mode (server.go:446-450,500-504).
    #[tokio::test]
    async fn hardfail_listener_sends_error_once() {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = occupied.local_addr().unwrap().to_string();
        let (errors, mut received) = tokio::sync::mpsc::unbounded_channel();
        spawn_server(
            address,
            Router::new(),
            "healthz server failed",
            true,
            Some(errors),
        );
        let error = tokio::time::timeout(std::time::Duration::from_secs(1), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(error.to_string().contains("healthz server failed"));
        assert!(received.recv().await.is_none());
    }
}
