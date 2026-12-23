use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// Build the API path to GET a resource by type and name.
pub fn resource_path(resource_type: &str, namespace: &str, name: &str) -> Result<String> {
    match resource_type {
        "pod" | "pods" | "po" => Ok(format!(
            "/api/v1/namespaces/{}/pods/{}",
            namespace, name
        )),
        "service" | "services" | "svc" => Ok(format!(
            "/api/v1/namespaces/{}/services/{}",
            namespace, name
        )),
        "replicationcontroller" | "replicationcontrollers" | "rc" => Ok(format!(
            "/api/v1/namespaces/{}/replicationcontrollers/{}",
            namespace, name
        )),
        "deployment" | "deployments" | "deploy" => Ok(format!(
            "/apis/apps/v1/namespaces/{}/deployments/{}",
            namespace, name
        )),
        "replicaset" | "replicasets" | "rs" => Ok(format!(
            "/apis/apps/v1/namespaces/{}/replicasets/{}",
            namespace, name
        )),
        _ => anyhow::bail!(
            "cannot expose a {}; supported resource types: pod, service, replicationcontroller, deployment, replicaset",
            resource_type
        ),
    }
}

/// Extract selector labels from a resource JSON object.
///
/// - For Pods: uses `.metadata.labels`
/// - For Services: uses `.spec.selector`
/// - For Deployments/ReplicaSets: uses `.spec.selector.matchLabels`
/// - For ReplicationControllers: uses `.spec.selector`
pub fn extract_selector(resource_type: &str, resource: &Value) -> Result<BTreeMap<String, String>> {
    let selector_value = match resource_type {
        "pod" | "pods" | "po" => resource
            .pointer("/metadata/labels")
            .ok_or_else(|| anyhow::anyhow!("pod has no labels to use as selector"))?,
        "service" | "services" | "svc" => resource
            .pointer("/spec/selector")
            .ok_or_else(|| anyhow::anyhow!("service has no selector"))?,
        "replicationcontroller" | "replicationcontrollers" | "rc" => resource
            .pointer("/spec/selector")
            .ok_or_else(|| anyhow::anyhow!("replication controller has no selector"))?,
        "deployment" | "deployments" | "deploy" | "replicaset" | "replicasets" | "rs" => resource
            .pointer("/spec/selector/matchLabels")
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "resource selector is not convertible to a map-based selector (matchLabels required)"
                )
            })?,
        _ => anyhow::bail!("unsupported resource type for expose: {}", resource_type),
    };

    let map = selector_value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("selector is not a JSON object"))?;

    let mut selector = BTreeMap::new();
    for (k, v) in map {
        if let Some(s) = v.as_str() {
            selector.insert(k.clone(), s.to_string());
        }
    }

    if selector.is_empty() {
        anyhow::bail!("couldn't retrieve selectors from the resource");
    }

    Ok(selector)
}

/// Pod spec of the exposed object (`getPorts`/`getMultiProtocols` take a PodSpec).
fn pod_containers(resource: &Value) -> Option<&Vec<Value>> {
    resource
        .pointer("/spec/containers")
        .or_else(|| resource.pointer("/spec/template/spec/containers"))
        .and_then(Value::as_array)
}

/// `(port, protocol)` pairs of the exposed object in declaration order:
/// container ports for pods/controllers, `spec.ports` for a Service
/// (polymorphichelpers/portsforobject.go, multiprotocolsforobject.go).
fn object_port_protocols(resource: &Value) -> Vec<(i32, String)> {
    let mut out = Vec::new();
    let mut push = |p: &Value, key: &str| {
        if let Some(port) = p.get(key).and_then(Value::as_i64) {
            // An empty protocol is defaulted to TCP
            let proto = p
                .get("protocol")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("TCP");
            out.push((port as i32, proto.to_string()));
        }
    };
    if resource.get("kind").and_then(Value::as_str) == Some("Service") {
        for p in resource
            .pointer("/spec/ports")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            push(p, "port");
        }
    } else if let Some(containers) = pod_containers(resource) {
        for c in containers {
            for p in c
                .get("ports")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                push(p, "containerPort");
            }
        }
    }
    out
}

/// Ports of a resource to auto-detect `--port`, duplicates removed
/// (`getPorts` / `getServicePorts`).
pub fn extract_ports(resource: &Value) -> Vec<i32> {
    let mut ports: Vec<i32> = Vec::new();
    for (p, _) in object_port_protocols(resource) {
        if !ports.contains(&p) {
            ports.push(p);
        }
    }
    ports
}

/// port -> protocols of the exposed object (`getMultiProtocols`).
pub fn extract_protocols(resource: &Value) -> BTreeMap<i32, Vec<String>> {
    let mut map: BTreeMap<i32, Vec<String>> = BTreeMap::new();
    for (p, proto) in object_port_protocols(resource) {
        map.entry(p).or_default().push(proto);
    }
    map
}

/// Port selection from `--port` or the introspected ports (expose.go:336-352).
/// A headless Service (`--cluster-ip=None`) may have no ports; otherwise all
/// introspected ports are reused.
pub fn resolve_ports(port: Option<i32>, detected: &[i32], headless: bool) -> Result<Vec<i32>> {
    if let Some(p) = port {
        return Ok(vec![p]);
    }
    if detected.is_empty() && !headless {
        anyhow::bail!("couldn't find port via --port flag or introspection");
    }
    Ok(detected.to_vec())
}

/// The `ports` loop of `createService` (expose.go:456-522). `protocol` empty
/// means `--protocol` was not given; `protocols` is the exposed object's
/// port -> protocols map.
pub fn build_service_ports(
    ports: &[i32],
    protocol: &str,
    protocols: &BTreeMap<i32, Vec<String>>,
    target_port: Option<i32>,
) -> Vec<Value> {
    let mut out = Vec::new();
    let mut push = |name: Option<String>, port: i32, protocol: &str| {
        let mut sp = json!({
            "protocol": protocol,
            "port": port,
            "targetPort": target_port.unwrap_or(port),
        });
        if let Some(n) = name {
            sp["name"] = json!(n);
        }
        out.push(sp);
    };
    for (i, &port) in ports.iter().enumerate() {
        // multiple ports each need a distinct generated name
        let name = (ports.len() > 1).then(|| format!("port-{}", i + 1));
        if protocol.is_empty() && !protocols.is_empty() {
            let mut proto = "TCP".to_string();
            if let Some(found) = protocols.get(&port) {
                if found.len() == 1 {
                    proto = found[0].clone();
                } else if !found.is_empty() {
                    for fp in found {
                        let n = format!("port-{}-{}", i + 1, fp.to_lowercase());
                        push(Some(n), port, fp);
                    }
                    continue;
                }
            }
            push(name, port, &proto);
        } else {
            let proto = if protocol.is_empty() { "TCP" } else { protocol };
            push(name, port, proto);
        }
    }
    out
}

/// Build a Service JSON object from the given parameters.
pub fn build_service(
    name: &str,
    namespace: &str,
    selector: &BTreeMap<String, String>,
    port: i32,
    target_port: Option<i32>,
    protocol: &str,
    service_type: Option<&str>,
) -> Value {
    let tp = target_port.unwrap_or(port);

    let mut service = json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": name,
            "namespace": namespace
        },
        "spec": {
            "selector": selector,
            "ports": [
                {
                    "protocol": protocol,
                    "port": port,
                    "targetPort": tp
                }
            ]
        }
    });

    if let Some(svc_type) = service_type {
        service["spec"]["type"] = json!(svc_type);
    }

    service
}

/// The `--selector`, `--labels`, `--external-ip`, `--load-balancer-ip`,
/// `--session-affinity` and `--cluster-ip` flags (expose.go:209-225).
#[derive(Debug, Clone, Default)]
pub struct ExposeExtras {
    pub selector: Option<String>,
    pub labels: Option<String>,
    pub external_ip: Option<String>,
    pub load_balancer_ip: Option<String>,
    pub session_affinity: Option<String>,
    pub cluster_ip: Option<String>,
    /// `--record`.
    pub recorder: crate::record::Recorder,
}

/// expose.go `parseLabels` (:581): `k=v,k2=v2`, exactly one `=` per spec and
/// a non-empty key.
pub fn parse_label_spec(spec: &str) -> Result<BTreeMap<String, String>, String> {
    if spec.is_empty() {
        return Err("no label spec passed".into());
    }
    let mut out = BTreeMap::new();
    for part in spec.split(',') {
        let kv: Vec<&str> = part.split('=').collect();
        if kv.len() != 2 {
            return Err(format!("unexpected label spec: {part}"));
        }
        if kv[0].is_empty() {
            return Err("unexpected empty label key".into());
        }
        out.insert(kv[0].to_string(), kv[1].to_string());
    }
    Ok(out)
}

/// The tail of `generateService` (generate/versioned/service.go:200-247):
/// labels, external IP, LoadBalancer IP (only for `type=LoadBalancer`),
/// session affinity (`None`/`ClientIP`) and cluster IP.
pub fn apply_extras(
    service: &mut Value,
    labels: Option<&BTreeMap<String, String>>,
    extras: &ExposeExtras,
) -> Result<(), String> {
    if let Some(l) = labels.filter(|l| !l.is_empty()) {
        service["metadata"]["labels"] = json!(l);
    }
    if let Some(ip) = extras.external_ip.as_deref().filter(|s| !s.is_empty()) {
        service["spec"]["externalIPs"] = json!([ip]);
    }
    if service["spec"]["type"] == "LoadBalancer" {
        if let Some(ip) = extras.load_balancer_ip.as_deref().filter(|s| !s.is_empty()) {
            service["spec"]["loadBalancerIP"] = json!(ip);
        }
    }
    if let Some(a) = extras.session_affinity.as_deref().filter(|s| !s.is_empty()) {
        match a {
            "None" | "ClientIP" => service["spec"]["sessionAffinity"] = json!(a),
            other => return Err(format!("unknown session affinity: {other}")),
        }
    }
    if let Some(ip) = extras.cluster_ip.as_deref().filter(|s| !s.is_empty()) {
        service["spec"]["clusterIP"] = json!(ip);
    }
    Ok(())
}

/// Execute the `kubectl expose` command.
#[allow(clippy::too_many_arguments)]
pub async fn execute(
    client: &ApiClient,
    resource_type: &str,
    resource_name: &str,
    namespace: &str,
    port: Option<i32>,
    target_port: Option<i32>,
    protocol: &str,
    name: Option<&str>,
    service_type: Option<&str>,
) -> Result<()> {
    execute_with(
        client,
        resource_type,
        resource_name,
        namespace,
        port,
        target_port,
        protocol,
        name,
        service_type,
        &ExposeExtras::default(),
    )
    .await
}

/// `kubectl expose` with the extra service flags.
#[allow(clippy::too_many_arguments)]
pub async fn execute_with(
    client: &ApiClient,
    resource_type: &str,
    resource_name: &str,
    namespace: &str,
    port: Option<i32>,
    target_port: Option<i32>,
    protocol: &str,
    name: Option<&str>,
    service_type: Option<&str>,
    extras: &ExposeExtras,
) -> Result<()> {
    // 1. GET the resource from the API server
    let path = resource_path(resource_type, namespace, resource_name)?;
    let resource: Value = client.get(&path).await.map_err(|e| {
        anyhow::anyhow!(
            "failed to get resource {}/{}: {}",
            resource_type,
            resource_name,
            e
        )
    })?;

    // 2. Extract selector labels (`--selector` wins, expose.go:328-335)
    let selector = match extras.selector.as_deref().filter(|s| !s.is_empty()) {
        Some(s) => parse_label_spec(s).map_err(anyhow::Error::msg)?,
        None => extract_selector(resource_type, &resource)?,
    };
    // `--labels`, else the exposed object's labels (expose.go:366-373)
    let labels = match extras.labels.as_deref().filter(|s| !s.is_empty()) {
        Some(l) => parse_label_spec(l).map_err(anyhow::Error::msg)?,
        None => resource
            .pointer("/metadata/labels")
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_string())))
                    .collect()
            })
            .unwrap_or_default(),
    };

    // 3. Determine the port (expose.go:336-352: zero introspected ports are
    // only an error when the Service is not headless, `--cluster-ip=None`)
    let headless = extras.cluster_ip.as_deref() == Some("None");
    let ports = resolve_ports(port, &extract_ports(&resource), headless)?;

    // 4. Service name defaults to the resource name
    let service_name = name.unwrap_or(resource_name);

    // 5. Build the Service; protocols are derived from the exposed object
    // unless --protocol is given (expose.go:357-365)
    let mut service = build_service(
        service_name,
        namespace,
        &selector,
        0,
        target_port,
        protocol,
        service_type,
    );
    service["spec"]["ports"] = json!(build_service_ports(
        &ports,
        protocol,
        &extract_protocols(&resource),
        target_port
    ));
    apply_extras(&mut service, Some(&labels), extras).map_err(anyhow::Error::msg)?;
    // expose.go:386
    extras.recorder.record(&mut service);

    // 6. POST the Service to the API server
    let svc_path = format!("/api/v1/namespaces/{}/services", namespace);
    let result: Value = client
        .post(&svc_path, &service)
        .await
        .context("Failed to create service")?;

    let created_name = result
        .pointer("/metadata/name")
        .and_then(|v| v.as_str())
        .unwrap_or(service_name);
    println!("service/{} exposed", created_name);

    Ok(())
}
