//! Helpers shared by the endpoint controllers to turn a Pod into endpoints:
//! `FindPort` (`staging/src/k8s.io/endpointslice/utils.go:381-409`),
//! `ShouldPodBeInEndpoints` and `ShouldSetHostname`
//! (`staging/src/k8s.io/endpointslice/util/controller_utils.go:173-199`).

use kubernetes_rs_common::resources::{ContainerPort, IntOrString, Pod, Service, ServicePort};
use kubernetes_rs_common::types::Phase;

/// The container port a Service port targets on this pod: a numeric
/// `targetPort` as is, a named one looked up (with its protocol) in the
/// containers and then the sidecars. `None` if the pod has no such port.
pub fn find_port(pod: &Pod, service_port: &ServicePort) -> Option<i32> {
    let name = match &service_port.target_port {
        Some(IntOrString::Int(port)) => return Some(*port),
        // API defaulting sets `targetPort` to `port`.
        None => return Some(i32::from(service_port.port)),
        Some(IntOrString::String(name)) => name,
    };
    let spec = pod.spec.as_ref()?;
    let matching = |ports: &Option<Vec<ContainerPort>>| {
        ports.iter().flatten().find_map(|p| {
            (p.name.as_deref() == Some(name.as_str()) && p.protocol == service_port.protocol)
                .then_some(p.container_port)
        })
    };
    spec.containers
        .iter()
        .find_map(|c| matching(&c.ports))
        .or_else(|| {
            spec.init_containers
                .iter()
                .flatten()
                .filter(|c| c.restart_policy.as_deref() == Some("Always"))
                .find_map(|c| matching(&c.ports))
        })
}

/// `ShouldPodBeInEndpoints`: not terminal, has an IP, and not terminating
/// unless `include_terminating`.
pub fn should_pod_be_in_endpoints(pod: &Pod, include_terminating: bool) -> bool {
    let Some(status) = &pod.status else {
        return false;
    };
    if matches!(status.phase, Some(Phase::Succeeded) | Some(Phase::Failed)) {
        return false;
    }
    if status.pod_ip.as_deref().unwrap_or_default().is_empty()
        && status.pod_i_ps.as_ref().is_none_or(Vec::is_empty)
    {
        return false;
    }
    include_terminating || pod.metadata.deletion_timestamp.is_none()
}

/// `ShouldSetHostname`: the pod has a hostname and its subdomain is the
/// Service.
pub fn should_set_hostname(pod: &Pod, service: &Service) -> bool {
    let Some(spec) = &pod.spec else {
        return false;
    };
    spec.hostname.as_deref().is_some_and(|h| !h.is_empty())
        && spec.subdomain.as_deref() == Some(service.metadata.name.as_str())
        && service.metadata.namespace == pod.metadata.namespace
}
