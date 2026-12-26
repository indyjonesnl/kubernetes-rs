use crate::websocket;
use anyhow::Result;
use kubernetes_rs_client::http::ApiClient;

/// `kubectl port-forward TYPE/NAME PORTS`: resolve the target to a pod and
/// rewrite the ports as `Complete` does (portforward.go:
/// `AttachablePodForObjectFn`, `translateServicePortToTargetPort`,
/// `convertPodNamedPortToNumber`, `checkUDPPortIn{Service,Pod}`), then forward.
pub async fn execute_target(
    client: &ApiClient,
    target: &str,
    namespace: &str,
    ports: &[String],
    address: &[String],
    pod_running_timeout: std::time::Duration,
) -> Result<()> {
    let (pod, ports) =
        complete_target(client, target, namespace, ports, pod_running_timeout).await?;
    // RunPortForwardContext (portforward.go:422-430): GET the pod afresh,
    // then it must be running, before forwarding.
    let pod: Pod = client
        .get(&format!(
            "/api/v1/namespaces/{namespace}/pods/{}",
            pod_name(&pod)
        ))
        .await
        .map_err(crate::ops::map_get_error)?;
    check_pod_running_phase(&pod)?;
    execute(client, pod_name(&pod), namespace, &ports, address).await
}

/// The `pod.Status.Phase != corev1.PodRunning` check of
/// `RunPortForwardContext` (portforward.go:428-430).
pub fn check_pod_running_phase(pod: &Pod) -> Result<()> {
    let phase = pod
        .status
        .as_ref()
        .and_then(|s| s.phase.as_ref())
        .map(|p| format!("{p:?}"))
        .unwrap_or_default();
    if phase != "Running" {
        anyhow::bail!("unable to forward port because pod is not running. Current status={phase}");
    }
    Ok(())
}

/// `PortForwardOptions.Complete` target handling.
pub async fn complete_target(
    client: &ApiClient,
    target: &str,
    namespace: &str,
    ports: &[String],
    timeout: std::time::Duration,
) -> Result<(Pod, Vec<String>)> {
    use serde_json::Value;
    let (kind, name) = target.split_once('/').unwrap_or(("pod", target));
    let (group_path, plural) = match kind.to_lowercase().as_str() {
        "pod" | "pods" | "po" => ("/api/v1", "pods"),
        "service" | "services" | "svc" => ("/api/v1", "services"),
        "replicationcontroller" | "replicationcontrollers" | "rc" => {
            ("/api/v1", "replicationcontrollers")
        }
        "deployment" | "deployments" | "deploy" => ("/apis/apps/v1", "deployments"),
        "replicaset" | "replicasets" | "rs" => ("/apis/apps/v1", "replicasets"),
        "statefulset" | "statefulsets" | "sts" => ("/apis/apps/v1", "statefulsets"),
        "daemonset" | "daemonsets" | "ds" => ("/apis/apps/v1", "daemonsets"),
        "job" | "jobs" => ("/apis/batch/v1", "jobs"),
        other => anyhow::bail!("cannot attach to {other}: not supported"),
    };
    let obj: Value = client
        .get(&format!(
            "{group_path}/namespaces/{namespace}/{plural}/{name}"
        ))
        .await
        .map_err(crate::ops::map_get_error)?;
    if plural == "pods" {
        let pod: Pod = serde_json::from_value(obj)?;
        let converted = convert_pod_named_port_to_number(ports, &pod)?;
        check_udp_port_in_pod(&converted, &pod)?;
        return Ok((pod, converted));
    }
    let selector = selector_for_object(&obj, plural)?;
    let pod = first_pod(client, namespace, &selector, timeout).await?;
    if plural == "services" {
        let svc: Service = serde_json::from_value(obj)?;
        check_udp_port_in_service(ports, &svc)?;
        let translated = translate_service_port_to_target_port(ports, &svc, &pod)?;
        return Ok((pod, translated));
    }
    let converted = convert_pod_named_port_to_number(ports, &pod)?;
    check_udp_port_in_pod(&converted, &pod)?;
    Ok((pod, converted))
}

/// `SelectorsForObject` (polymorphichelpers/helpers.go:113-): a Service or
/// ReplicationController selector is a plain map, workloads use a
/// `LabelSelector`; returned in `labels.Selector.String()` form.
pub fn selector_for_object(obj: &serde_json::Value, plural: &str) -> Result<String> {
    use serde_json::Value;
    let spec = obj.get("spec").cloned().unwrap_or(Value::Null);
    let mut parts: Vec<String> = Vec::new();
    let map_pairs = |m: &Value, parts: &mut Vec<String>| {
        if let Some(o) = m.as_object() {
            for (k, v) in o {
                parts.push(format!("{k}={}", v.as_str().unwrap_or_default()));
            }
        }
    };
    if matches!(plural, "services" | "replicationcontrollers") {
        map_pairs(spec.get("selector").unwrap_or(&Value::Null), &mut parts);
    } else {
        let sel = spec.get("selector").cloned().unwrap_or(Value::Null);
        map_pairs(sel.get("matchLabels").unwrap_or(&Value::Null), &mut parts);
        for e in sel
            .get("matchExpressions")
            .and_then(|e| e.as_array())
            .into_iter()
            .flatten()
        {
            let key = e.get("key").and_then(|k| k.as_str()).unwrap_or_default();
            let vals: Vec<&str> = e
                .get("values")
                .and_then(|v| v.as_array())
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str())
                .collect();
            parts.push(
                match e
                    .get("operator")
                    .and_then(|o| o.as_str())
                    .unwrap_or_default()
                {
                    "In" => format!("{key} in ({})", vals.join(",")),
                    "NotIn" => format!("{key} notin ({})", vals.join(",")),
                    "Exists" => key.to_string(),
                    "DoesNotExist" => format!("!{key}"),
                    op => anyhow::bail!(
                        "invalid label selector: {op:?} is not a valid selector operator"
                    ),
                },
            );
        }
    }
    if parts.is_empty() {
        anyhow::bail!("invalid label selector: selector is empty");
    }
    parts.sort();
    Ok(parts.join(","))
}

/// `GetFirstPod` (polymorphichelpers/helpers.go `GetPodList`/`GetFirstPod`)
/// sorted by `sort.Reverse(podutils.ActivePods)` (attachablepodforobject.go:51):
/// one list, then a watch from the list's resourceVersion when empty. Shared
/// with exec/logs/attach, which port the whole `ActivePods.Less` comparator.
async fn first_pod(
    client: &ApiClient,
    namespace: &str,
    selector: &str,
    timeout: std::time::Duration,
) -> Result<Pod> {
    let pod = crate::commands::exec::get_first_pod(client, namespace, selector, timeout).await?;
    Ok(serde_json::from_value(pod)?)
}

/// Forward one or more local ports to a pod
pub async fn execute(
    client: &ApiClient,
    pod_name: &str,
    namespace: &str,
    ports: &[String],
    address: &[String],
) -> Result<()> {
    // `NewOnAddresses` parses the addresses before the ports.
    let addresses = parse_addresses(address)?;
    if ports.is_empty() {
        anyhow::bail!("At least one port must be specified");
    }

    // `parsePorts` (client-go tools/portforward/portforward.go:85): every
    // `PORT`, `LOCAL:REMOTE` and `:REMOTE` spec gets its own local listener,
    // as `ForwardPorts` listens on each pair (portforward.go:200-240).
    let forwards = parse_ports(ports)?;

    let mut errout = std::io::stderr();
    let bound = bind_forwards(&forwards, &addresses, &mut errout, bind_one).await?;

    // Every listener serves independently; the command runs until they all
    // end (an accept failure ends only its own listener, as upstream
    // `waitForConnection`).
    futures::future::join_all(bound.into_iter().map(
        |(local_port, remote_port, listener)| async move {
            let path = format!(
                "/api/v1/namespaces/{namespace}/pods/{pod_name}/portforward?ports={remote_port}"
            );
            websocket::serve_port_forward_listener(
                listener,
                client,
                local_port,
                &path,
                remote_port,
            )
            .await;
        },
    ))
    .await;
    Ok(())
}

async fn bind_one(
    local_port: u16,
    remote_port: u16,
    address: ListenAddress,
) -> Result<tokio::net::TcpListener> {
    websocket::bind_port_forward_listener(local_port, remote_port, &address).await
}

/// `listenAddress` (client-go tools/portforward/portforward.go).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenAddress {
    /// As given, or the loopback address `localhost` stands for.
    pub address: String,
    pub ip: IpAddr,
    /// `failureMode: "all"`: one of the `localhost` addresses, which only
    /// fail a port when none of them can be listened on. Every other address
    /// fails it on its own.
    pub loopback_default: bool,
}

/// `parseAddresses`: sorted by address, each once.
pub fn parse_addresses(addresses: &[String]) -> Result<Vec<ListenAddress>> {
    let mut parsed = BTreeMap::new();
    for address in addresses {
        if address == "localhost" {
            for (loopback, ip) in [
                ("127.0.0.1", IpAddr::from(Ipv4Addr::LOCALHOST)),
                ("::1", IpAddr::from(Ipv6Addr::LOCALHOST)),
            ] {
                parsed.entry(loopback.to_string()).or_insert(ListenAddress {
                    address: loopback.to_string(),
                    ip,
                    loopback_default: true,
                });
            }
        } else if let Some(ip) = parse_ip_sloppy(address) {
            parsed.insert(
                address.clone(),
                ListenAddress {
                    address: address.clone(),
                    // `To4()`: an IPv4-mapped address listens on `tcp4`.
                    ip: ip.to_canonical(),
                    loopback_default: false,
                },
            );
        } else {
            anyhow::bail!("{address} is not a valid IP");
        }
    }
    if parsed.is_empty() {
        anyhow::bail!("you must specify at least 1 address");
    }
    Ok(parsed.into_values().collect())
}

/// `forward()` and `listenOnPort` (client-go portforward.go): try every
/// requested port on every address, print `Unable to listen on port %d: %v`
/// for each port that failed and carry on; error only when no port could be
/// listened on. Returns `(bound local port, remote port, listener)` for every
/// listener, those of a failed port included, which keep serving.
pub async fn bind_forwards<L, F, Fut>(
    forwards: &[(u16, u16)],
    addresses: &[ListenAddress],
    errout: &mut impl std::io::Write,
    mut bind: F,
) -> Result<Vec<(u16, u16, L)>>
where
    F: FnMut(u16, u16, ListenAddress) -> Fut,
    Fut: std::future::Future<Output = Result<L>>,
    L: LocalPort,
{
    let mut bound = Vec::new();
    let mut ports = Vec::new();
    let mut success = false;
    for &(mut local, remote) in forwards {
        let mut errors = Vec::new();
        let (mut loopback_ok, mut loopback_failed, mut other_failed) = (false, false, false);
        for address in addresses {
            match bind(local, remote, address.clone()).await {
                Ok(l) => {
                    // `:REMOTE`: the other addresses take the port picked.
                    local = l.local_port();
                    loopback_ok |= address.loopback_default;
                    bound.push((local, remote, l));
                }
                Err(e) => {
                    loopback_failed |= address.loopback_default;
                    other_failed |= !address.loopback_default;
                    errors.push(e.to_string());
                }
            }
        }
        if (!loopback_ok && loopback_failed) || other_failed {
            let _ = writeln!(
                errout,
                "Unable to listen on port {local}: Listeners failed to create with the \
                 following errors: [{}]",
                errors.join(" ")
            );
        } else {
            success = true;
        }
        ports.push(format!("{{{local} {remote}}}"));
    }
    if !success {
        anyhow::bail!(
            "unable to listen on any of the requested ports: [{}]",
            ports.join(" ")
        );
    }
    Ok(bound)
}

/// The local port a bound listener ended up on (`:REMOTE` picks one).
pub trait LocalPort {
    fn local_port(&self) -> u16;
}

impl LocalPort for tokio::net::TcpListener {
    fn local_port(&self) -> u16 {
        self.local_addr().map(|a| a.port()).unwrap_or(0)
    }
}

pub fn parse_port_mapping(port_spec: &str) -> Result<(u16, u16)> {
    if let Some((local, remote)) = port_spec.split_once(':') {
        let local_port = local.parse::<u16>()?;
        let remote_port = remote.parse::<u16>()?;
        Ok((local_port, remote_port))
    } else {
        // If only one port specified, use same for both local and remote
        let port = port_spec.parse::<u16>()?;
        Ok((port, port))
    }
}

// ---------------------------------------------------------------------------
// Port-spec handling ported from kubectl (release-1.35). Pure functions; the
// streaming side (several pairs per connection) is a separate task.
// ---------------------------------------------------------------------------

use kubernetes_rs_common::resources::{IntOrString, Pod, Service};
use kubernetes_rs_validation_base::sloppy::parse_ip_sloppy;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// `splitPort` (kubectl/pkg/cmd/portforward/portforward.go:172).
pub fn split_port(port: &str) -> (String, String) {
    let parts: Vec<&str> = port.split(':').collect();
    if parts.len() == 2 {
        return (parts[0].to_string(), parts[1].to_string());
    }
    (parts[0].to_string(), parts[0].to_string())
}

/// `parsePorts` (client-go/tools/portforward/portforward.go:85): `PORT`,
/// `LOCAL:REMOTE` and `:REMOTE` (local port 0 = pick a random free one).
pub fn parse_ports(ports: &[String]) -> Result<Vec<(u16, u16)>> {
    let mut forwards = Vec::new();
    for port_string in ports {
        let parts: Vec<&str> = port_string.split(':').collect();
        let (local, remote) = match parts.len() {
            1 => (parts[0], parts[0]),
            2 => (if parts[0].is_empty() { "0" } else { parts[0] }, parts[1]),
            _ => anyhow::bail!("invalid port format '{}'", port_string),
        };
        let local_port: u16 = local
            .parse()
            .map_err(|e| anyhow::anyhow!("error parsing local port '{}': {}", local, e))?;
        let remote_port: u16 = remote
            .parse()
            .map_err(|e| anyhow::anyhow!("error parsing remote port '{}': {}", remote, e))?;
        if remote_port == 0 {
            anyhow::bail!("remote port must be > 0");
        }
        forwards.push((local_port, remote_port));
    }
    Ok(forwards)
}

fn pod_name(pod: &Pod) -> &str {
    &pod.metadata.name
}

/// `LookupContainerPortNumberByName` (kubectl/pkg/util/pod_port.go).
pub fn lookup_container_port_number_by_name(pod: &Pod, name: &str) -> Result<u16> {
    if let Some(spec) = &pod.spec {
        let init = spec.init_containers.iter().flatten();
        for ctr in spec.containers.iter().chain(init) {
            for p in ctr.ports.iter().flatten() {
                if p.name.as_deref() == Some(name) {
                    return u16::try_from(p.container_port).map_err(|_| {
                        anyhow::anyhow!(
                            "invalid container port {} for '{}'",
                            p.container_port,
                            name
                        )
                    });
                }
            }
        }
    }
    anyhow::bail!(
        "Pod '{}' does not have a named port '{}'",
        pod_name(pod),
        name
    )
}

/// `ServicePort.port` is `int32` on the wire; a port to dial is 16 bits.
fn service_port_number(port: i32) -> Result<u16> {
    u16::try_from(port).map_err(|_| anyhow::anyhow!("invalid service port {}", port))
}

/// `LookupServicePortNumberByName` (kubectl/pkg/util/service_port.go).
pub fn lookup_service_port_number_by_name(svc: &Service, name: &str) -> Result<u16> {
    for p in &svc.spec.ports {
        if p.name.as_deref() == Some(name) {
            return service_port_number(p.port);
        }
    }
    anyhow::bail!(
        "Service '{}' does not have a named port '{}'",
        svc.metadata.name,
        name
    )
}

/// `LookupContainerPortNumberByServicePort` (kubectl/pkg/util/service_port.go).
pub fn lookup_container_port_number_by_service_port(
    svc: &Service,
    pod: &Pod,
    port: i64,
) -> Result<u16> {
    for sp in &svc.spec.ports {
        if i64::from(sp.port) != port {
            continue;
        }
        if svc.spec.cluster_ip.as_deref() == Some("None") {
            return service_port_number(sp.port);
        }
        return match &sp.target_port {
            // targetPort omitted: IntValue() is zero, fall back to the port
            None | Some(IntOrString::Int(0)) => service_port_number(sp.port),
            Some(IntOrString::Int(n)) => u16::try_from(*n)
                .map_err(|_| anyhow::anyhow!("invalid target port {} for port {}", n, port)),
            Some(IntOrString::String(name)) => lookup_container_port_number_by_name(pod, name),
        };
    }
    anyhow::bail!(
        "Service {} does not have a service port {}",
        svc.metadata.name,
        port
    )
}

/// `convertPodNamedPortToNumber` (portforward.go:222).
pub fn convert_pod_named_port_to_number(ports: &[String], pod: &Pod) -> Result<Vec<String>> {
    let mut converted = Vec::new();
    for port in ports {
        let (local, remote) = split_port(port);
        if remote.is_empty() {
            anyhow::bail!("remote port cannot be empty");
        }
        let container_port = if remote.parse::<i64>().is_ok() {
            remote.clone()
        } else {
            lookup_container_port_number_by_name(pod, &remote)?.to_string()
        };
        if local != remote {
            converted.push(format!("{local}:{container_port}"));
        } else {
            converted.push(container_port);
        }
    }
    Ok(converted)
}

/// `translateServicePortToTargetPort` (portforward.go:185): rewrites service
/// ports to the pod's target ports, resolving named ports.
pub fn translate_service_port_to_target_port(
    ports: &[String],
    svc: &Service,
    pod: &Pod,
) -> Result<Vec<String>> {
    let mut translated = Vec::new();
    for port in ports {
        let (mut local, mut remote) = split_port(port);
        let portnum = match remote.parse::<i64>() {
            Ok(n) => n,
            Err(_) => {
                let n = i64::from(lookup_service_port_number_by_name(svc, &remote)?);
                if local == remote {
                    local = n.to_string();
                }
                n
            }
        };
        let container_port = lookup_container_port_number_by_service_port(svc, pod, portnum)?;
        remote = container_port.to_string();
        if local != remote {
            translated.push(format!("{local}:{remote}"));
        } else {
            translated.push(remote);
        }
    }
    Ok(translated)
}

fn check_udp_ports(
    udp_only: &BTreeSet<i64>,
    ports: &[String],
    resolve_named: &dyn Fn(&str) -> Result<u16>,
) -> Result<()> {
    for port in ports {
        let (_, remote) = split_port(port);
        let num = match remote.parse::<i64>() {
            Ok(n) => n,
            Err(_) => i64::from(resolve_named(&remote)?),
        };
        if udp_only.contains(&num) {
            anyhow::bail!("UDP protocol is not supported for {}", remote);
        }
    }
    Ok(())
}

/// `checkUDPPortInService` (portforward.go:283).
pub fn check_udp_port_in_service(ports: &[String], svc: &Service) -> Result<()> {
    let (mut udp, mut tcp) = (BTreeSet::new(), BTreeSet::new());
    for p in &svc.spec.ports {
        match p.protocol.as_str() {
            "UDP" => udp.insert(i64::from(p.port)),
            "TCP" => tcp.insert(i64::from(p.port)),
            _ => false,
        };
    }
    let udp_only: BTreeSet<i64> = udp.difference(&tcp).copied().collect();
    check_udp_ports(&udp_only, ports, &|n| {
        lookup_service_port_number_by_name(svc, n)
    })
}

/// `checkUDPPortInPod` (portforward.go:300).
pub fn check_udp_port_in_pod(ports: &[String], pod: &Pod) -> Result<()> {
    let (mut udp, mut tcp) = (BTreeSet::new(), BTreeSet::new());
    if let Some(spec) = &pod.spec {
        for ctr in &spec.containers {
            for p in ctr.ports.iter().flatten() {
                match p.protocol.as_str() {
                    "UDP" => udp.insert(i64::from(p.container_port)),
                    "TCP" => tcp.insert(i64::from(p.container_port)),
                    _ => false,
                };
            }
        }
    }
    let udp_only: BTreeSet<i64> = udp.difference(&tcp).copied().collect();
    check_udp_ports(&udp_only, ports, &|n| {
        lookup_container_port_number_by_name(pod, n)
    })
}
