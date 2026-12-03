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
    address: &str,
    pod_running_timeout: std::time::Duration,
) -> Result<()> {
    let (pod, ports) =
        complete_target(client, target, namespace, ports, pod_running_timeout).await?;
    // portforward.go RunPortForward: the pod must be running.
    let phase = pod
        .status
        .as_ref()
        .and_then(|s| s.phase.as_ref())
        .map(|p| format!("{p:?}"))
        .unwrap_or_default();
    if phase != "Running" {
        anyhow::bail!("unable to forward port because pod is not running. Current status={phase}");
    }
    execute(client, pod_name(&pod), namespace, &ports, address).await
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

/// `sort.Reverse(podutils.ActivePods)`: the most suitable pod first.
pub fn active_pod_rank(p: &Pod) -> (bool, u8, bool, i64) {
    let assigned = p
        .spec
        .as_ref()
        .and_then(|s| s.node_name.as_ref())
        .is_some_and(|n| !n.is_empty());
    let phase = match p
        .status
        .as_ref()
        .and_then(|s| s.phase.as_ref())
        .map(|p| format!("{p:?}"))
        .as_deref()
    {
        Some("Running") => 2,
        Some("Unknown") => 1,
        _ => 0,
    };
    let ready = p
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .is_some_and(|cs| {
            cs.iter()
                .any(|c| c.condition_type == "Ready" && c.status == "True")
        });
    (assigned, phase, ready, 0)
}

/// `GetFirstPod`: wait (up to `timeout`) until a pod matches the selector and
/// return the best one.
async fn first_pod(
    client: &ApiClient,
    namespace: &str,
    selector: &str,
    timeout: std::time::Duration,
) -> Result<Pod> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let list: serde_json::Value = client
            .get(&format!(
                "/api/v1/namespaces/{namespace}/pods?labelSelector={}",
                crate::commands::get::urlencoding::encode(selector)
            ))
            .await
            .map_err(crate::ops::map_get_error)?;
        let mut pods: Vec<Pod> = list
            .get("items")
            .and_then(|i| i.as_array())
            .into_iter()
            .flatten()
            .filter_map(|i| serde_json::from_value(i.clone()).ok())
            .collect();
        pods.sort_by_key(|p| std::cmp::Reverse(active_pod_rank(p)));
        if let Some(p) = pods.into_iter().next() {
            return Ok(p);
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for the condition");
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

/// Forward one or more local ports to a pod
pub async fn execute(
    client: &ApiClient,
    pod_name: &str,
    namespace: &str,
    ports: &[String],
    address: &str,
) -> Result<()> {
    if ports.is_empty() {
        anyhow::bail!("At least one port must be specified");
    }

    // `parsePorts` (client-go tools/portforward/portforward.go:85): every
    // `PORT`, `LOCAL:REMOTE` and `:REMOTE` spec gets its own local listener,
    // as `ForwardPorts` listens on each pair (portforward.go:200-240).
    let forwards = parse_ports(ports)?;

    let mut bound = Vec::new();
    let mut errout = std::io::stderr();
    for (local_port, remote_port, listener) in
        bind_forwards(&forwards, address, &mut errout, bind_one).await?
    {
        let url_path = format!(
            "/api/v1/namespaces/{}/pods/{}/portforward?ports={}",
            namespace, pod_name, remote_port
        );
        let ws_url = client.get_ws_url(&url_path)?;
        bound.push((listener, local_port, ws_url, remote_port));
    }

    // Every listener serves independently; the command runs until they all
    // end (an accept failure ends only its own listener, as upstream
    // `waitForConnection`).
    let mut set = tokio::task::JoinSet::new();
    for (listener, local_port, ws_url, remote_port) in bound {
        set.spawn(websocket::serve_port_forward_listener(
            listener,
            local_port,
            ws_url,
            remote_port,
        ));
    }
    while set.join_next().await.is_some() {}
    Ok(())
}

async fn bind_one(
    local_port: u16,
    remote_port: u16,
    address: String,
) -> Result<tokio::net::TcpListener> {
    websocket::bind_port_forward_listener(local_port, remote_port, &address).await
}

/// `forward()` (client-go portforward.go:216-240): try to listen on every
/// requested port, print `Unable to listen on port %d: %v` for each failure
/// and carry on; error only when no listener could be created. Returns
/// `(bound local port, remote port, listener)` for the successes.
pub async fn bind_forwards<L, F, Fut>(
    forwards: &[(u16, u16)],
    address: &str,
    errout: &mut impl std::io::Write,
    mut bind: F,
) -> Result<Vec<(u16, u16, L)>>
where
    F: FnMut(u16, u16, String) -> Fut,
    Fut: std::future::Future<Output = Result<L>>,
    L: LocalPort,
{
    let mut bound = Vec::new();
    for &(local, remote) in forwards {
        match bind(local, remote, address.to_string()).await {
            Ok(l) => bound.push((l.local_port(), remote, l)),
            Err(e) => {
                let _ = writeln!(errout, "Unable to listen on port {}: {}", local, e);
            }
        }
    }
    if bound.is_empty() {
        let list: Vec<String> = forwards
            .iter()
            .map(|(l, r)| format!("{{{} {}}}", l, r))
            .collect();
        anyhow::bail!(
            "unable to listen on any of the requested ports: [{}]",
            list.join(" ")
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
use std::collections::BTreeSet;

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
                    return Ok(p.container_port);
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

/// `LookupServicePortNumberByName` (kubectl/pkg/util/service_port.go).
pub fn lookup_service_port_number_by_name(svc: &Service, name: &str) -> Result<u16> {
    for p in &svc.spec.ports {
        if p.name.as_deref() == Some(name) {
            return Ok(p.port);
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
            return Ok(sp.port);
        }
        return match &sp.target_port {
            // targetPort omitted: IntValue() is zero, fall back to the port
            None | Some(IntOrString::Int(0)) => Ok(sp.port),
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
