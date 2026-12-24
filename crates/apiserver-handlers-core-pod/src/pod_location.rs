//! Where the pods proxy subresource dials: a port of `ResourceLocation`,
//! pkg/registry/core/pod/strategy.go:559-603.

use kubernetes_rs_common::resources::{Pod, PodStatus};
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_middleware::secure_serving::sni::parse_ip_sloppy;
use kubernetes_rs_storage::{build_key, Storage};
use std::net::IpAddr;

use crate::proxy::split_scheme_name_port;

/// The `url.URL{Scheme, Host}` of a pod.
#[derive(Debug, PartialEq, Eq)]
pub struct PodLocation {
    scheme: String,
    ip: IpAddr,
    /// The port of the id as written, else the first declared container port,
    /// else empty.
    port: String,
}

impl PodLocation {
    /// The URL to dial. The port is not interpolated unless it is a number:
    /// upstream keeps it in `url.URL.Host`, where anything else fails to dial,
    /// but in a URL string `80@host` would name another host.
    pub fn url(&self) -> std::result::Result<String, String> {
        let scheme = if self.scheme.is_empty() {
            "http"
        } else {
            &self.scheme
        };
        let host = match self.ip {
            IpAddr::V4(ip) => ip.to_string(),
            IpAddr::V6(ip) => format!("[{ip}]"),
        };
        if self.port.is_empty() {
            return Ok(format!("{scheme}://{host}"));
        }
        if !self.port.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("invalid port {:?}", self.port));
        }
        Ok(format!("{scheme}://{host}:{}", self.port))
    }
}

/// The location of the pod id `pod`, `pod:port` or `scheme:pod:port`.
pub async fn pod_resource_location<S: Storage>(
    storage: &S,
    namespace: &str,
    id: &str,
) -> Result<PodLocation> {
    let (scheme, name, port) = split_scheme_name_port(id)
        .ok_or_else(|| Error::BadRequest(format!("invalid pod request \"{id}\"")))?;
    let pod: Pod = storage
        .get(&build_key("pods", Some(namespace), name))
        .await?;

    let mut port = port.to_string();
    if port.is_empty() {
        let first_declared = pod.spec.as_ref().and_then(|spec| {
            spec.containers
                .iter()
                .find_map(|c| c.ports.as_deref().and_then(|ports| ports.first()))
        });
        if let Some(declared) = first_declared {
            port = declared.container_port.to_string();
        }
    }

    let ip = pod
        .status
        .as_ref()
        .and_then(primary_pod_ip)
        .and_then(parse_ip_sloppy)
        .filter(is_global_unicast)
        .ok_or_else(|| Error::BadRequest("address not allowed".to_string()))?;

    Ok(PodLocation {
        scheme: scheme.to_string(),
        ip,
        port,
    })
}

/// `getPodIP` over `status.PodIPs` as the v1 conversion builds it
/// (pkg/apis/core/v1/conversion.go:261-279): `podIP` alone stands for the
/// list, and replaces one that disagrees with it.
fn primary_pod_ip(status: &PodStatus) -> Option<&str> {
    let first = status
        .pod_i_ps
        .as_deref()
        .and_then(<[_]>::first)
        .map(|p| p.ip.as_str());
    match status.pod_ip.as_deref() {
        Some(ip) if !ip.is_empty() && first != Some(ip) => Some(ip),
        _ => first,
    }
}

/// Go's `net.IP.IsGlobalUnicast`, which reads an IPv4-mapped address as IPv4.
fn is_global_unicast(ip: &IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            !(v4.is_broadcast()
                || v4.is_unspecified()
                || v4.is_loopback()
                || v4.is_multicast()
                || v4.is_link_local())
        }
        IpAddr::V6(v6) => {
            !(v6.is_unspecified()
                || v6.is_loopback()
                || v6.is_multicast()
                // fe80::/10, Go's IsLinkLocalUnicast.
                || (v6.segments()[0] & 0xffc0) == 0xfe80)
        }
    }
}
