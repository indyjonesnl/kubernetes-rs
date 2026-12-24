//! Where the services proxy subresource dials: a port of `ResourceLocation`,
//! pkg/registry/core/service/storage/storage.go:424-520.

use crate::proxy::split_scheme_name_port;
use kubernetes_rs_common::resources::{EndpointAddress, Endpoints, Pod, Service};
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_storage::{build_key, Storage};
use tracing::warn;

/// The URL (`scheme://host:port`) the proxy of the service id `svc`,
/// `svc:port` or `scheme:svc:port` dials.
pub async fn service_resource_location<S: Storage>(
    storage: &S,
    namespace: &str,
    id: &str,
) -> Result<String> {
    let (scheme, name, mut port_name) = split_scheme_name_port(id)
        .ok_or_else(|| Error::BadRequest(format!("invalid service request \"{id}\"")))?;
    // `NewServiceUnavailable`.
    let no_endpoints =
        |of: &str| Error::Network(format!("no endpoints available for service \"{of}\""));

    // A port number stands for the name of the service port declaring it.
    let service: Service;
    if let Ok(number) = port_name.parse::<i64>() {
        service = storage
            .get(&build_key("services", Some(namespace), name))
            .await?;
        let port = service
            .spec
            .ports
            .iter()
            .find(|p| i64::from(p.port) == number)
            .ok_or_else(|| {
                Error::Network(format!(
                    "no service port {number} found for service \"{name}\""
                ))
            })?;
        port_name = port.name.as_deref().unwrap_or("");
    }

    let endpoints: Endpoints = storage
        .get(&build_key("endpoints", Some(namespace), name))
        .await?;
    let subsets = &endpoints.subsets;
    if subsets.is_empty() {
        return Err(no_endpoints(name));
    }
    let first_subset = rand::random_range(0..subsets.len());
    for i in 0..subsets.len() {
        let subset = &subsets[(first_subset + i) % subsets.len()];
        let addresses = subset.addresses.as_deref().unwrap_or_default();
        if addresses.is_empty() {
            continue;
        }
        for port in subset.ports.iter().flatten() {
            if port.name.as_deref().unwrap_or("") != port_name {
                continue;
            }
            let first_address = rand::random_range(0..addresses.len());
            for n in 0..addresses.len() {
                let address = &addresses[(first_address + n) % addresses.len()];
                if let Err(e) = check_address(storage, namespace, address).await {
                    warn!("Address {} isn't valid: {e}", address.ip);
                    continue;
                }
                let scheme = if scheme.is_empty() { "http" } else { scheme };
                let host = if address.ip.contains(':') {
                    format!("[{}]", address.ip)
                } else {
                    address.ip.clone()
                };
                return Ok(format!("{scheme}://{host}:{}", port.port));
            }
            warn!("Failed to find a valid address, skipping subset of service {namespace}/{name}");
        }
    }
    Err(no_endpoints(id))
}

/// `isValidAddress`: the proxy only dials addresses that are pods of the
/// service's namespace.
async fn check_address<S: Storage>(
    storage: &S,
    namespace: &str,
    address: &EndpointAddress,
) -> std::result::Result<(), String> {
    let target = address.target_ref.as_ref().ok_or("it has no targetRef")?;
    if target.namespace.as_deref() != Some(namespace) {
        return Err("its namespace doesn't match the context namespace".to_string());
    }
    let pod_name = target.name.as_deref().unwrap_or("");
    let pod: Pod = storage
        .get(&build_key("pods", Some(namespace), pod_name))
        .await
        .map_err(|e| e.to_string())?;
    let is_pod_ip = pod.status.as_ref().is_some_and(|status| {
        let ips = status.pod_i_ps.as_deref().unwrap_or_default();
        // `status.PodIPs` as the v1 conversion builds it
        // (pkg/apis/core/v1/conversion.go:261-279): `podIP` alone stands for
        // the list, and replaces one that disagrees with it.
        match status.pod_ip.as_deref() {
            Some(ip) if !ip.is_empty() && ips.first().is_none_or(|p| p.ip != ip) => {
                ip == address.ip
            }
            _ => ips.iter().any(|p| p.ip == address.ip),
        }
    });
    if !is_pod_ip {
        return Err(format!("it is not an IP of pod {namespace}/{pod_name}"));
    }
    Ok(())
}
