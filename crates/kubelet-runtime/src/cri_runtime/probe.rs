//! Single-attempt container probing for the CRI runtime.
//!
//! The kubelet owns the probe *state machine* (initial delay, period, success/
//! failure thresholds) — that is runtime-agnostic. What is runtime-specific is
//! executing one probe attempt against a container, which is what
//! [`super::CriContainerRuntime::probe_container`] does: exec probes run via the
//! CRI `ExecSync`, while http/tcp probes are dialed from the node against the
//! pod IP. This module holds the pure helpers (port resolution).

use kubernetes_rs_common::resources::pod::Container;
use kubernetes_rs_common::resources::policy::IntOrString;

/// Resolve a probe port to a numeric container port. Integer ports pass through;
/// named ports are looked up in the container's declared `ports`. Returns `None`
/// if a named port is not declared.
pub fn resolve_port(container: &Container, port: &IntOrString) -> Option<i32> {
    match port {
        IntOrString::Int(n) => Some(*n),
        IntOrString::String(name) => container.ports.as_ref().and_then(|ports| {
            ports
                .iter()
                .find(|p| p.name.as_deref() == Some(name.as_str()))
                .map(|p| p.container_port)
        }),
    }
}

/// `ResolveContainerPort` (pkg/probe/util.go): the port of a probe action, by
/// number, declared name, or a number written as a string. An error is a prober
/// error.
pub fn resolve_container_port(container: &Container, port: &IntOrString) -> Result<i32, String> {
    let port = match port {
        IntOrString::Int(n) => *n,
        IntOrString::String(name) => match resolve_port(container, port) {
            Some(n) => n,
            None => name.parse().map_err(|_| format!("port {name} not found"))?,
        },
    };
    if port > 0 && port < 65536 {
        Ok(port)
    } else {
        Err(format!("invalid port number: {port}"))
    }
}

/// Go's `net.JoinHostPort`: an IPv6 host is bracketed.
pub fn join_host_port(host: &str, port: i32) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// `formatURL` (pkg/probe/http/request.go).
pub fn http_url(scheme: &str, host: &str, port: i32, path: &str) -> String {
    let slash = if path.is_empty() || path.starts_with('/') {
        ""
    } else {
        "/"
    };
    format!("{scheme}://{}{slash}{path}", join_host_port(host, port))
}

/// Kubernetes HTTP probes follow redirects only while the target hostname stays
/// local to the original request. Redirects to a different hostname terminate
/// the probe with a warning result, which still counts as success for liveness.
pub fn redirect_is_non_local(next: &url::Url, previous: &[url::Url]) -> bool {
    previous
        .first()
        .is_some_and(|first| next.host_str() != first.host_str())
}
