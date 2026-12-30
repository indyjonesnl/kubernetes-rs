pub mod cluster;
pub mod controllers;
pub mod core_a;
pub mod events;
pub mod network;
pub mod rbac_hpa;
pub mod storage;
pub mod typed;
pub mod workloads;

use crate::discovery::ResourceMapping;
use crate::ops::{get_value, list_value, value_name, value_namespace};
use crate::resource_builder::{aggregate, build_targets, Selection, Target};
use anyhow::Result;
use chrono::Utc;
use kubernetes_rs_client::api_status::is_not_found;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::resources::{Deployment, Namespace, Node, Pod, Service};
use std::fmt::Write as _;

/// `DescriberSettings` (describe.go): `--show-events` (default true) and
/// `--chunk-size` (`cmdutil.DefaultChunkSize` = 500).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DescriberSettings {
    pub show_events: bool,
    pub chunk_size: i64,
}

impl Default for DescriberSettings {
    fn default() -> Self {
        Self {
            show_events: true,
            chunk_size: 500,
        }
    }
}

/// `DescribeOptions` (describe.go:277-294).
#[derive(Debug, Default, Clone)]
pub struct DescribeOptions {
    /// `TYPE [NAME_PREFIX...]` or `TYPE/NAME...`.
    pub args: Vec<String>,
    pub namespace: String,
    pub enforce_namespace: bool,
    pub filenames: Vec<String>,
    pub recursive: bool,
    pub kustomize: Option<String>,
    pub selector: Option<String>,
    pub all_namespaces: bool,
    pub settings: DescriberSettings,
}

/// `DescribeOptions.Run` (describe.go:171-236).
pub async fn run(client: &ApiClient, opts: &DescribeOptions) -> Result<()> {
    // `ResourceTypeOrNameArgs(true, ..)`: types without names select all.
    let names_given = crate::resource_builder::resource_requests(&opts.args)?
        .iter()
        .any(|(_, name)| name.is_some());
    let selection = Selection {
        args: &opts.args,
        namespace: &opts.namespace,
        enforce_namespace: opts.enforce_namespace,
        filenames: &opts.filenames,
        recursive: opts.recursive,
        kustomize: opts.kustomize.as_deref(),
        selector: opts.selector.as_deref(),
        all: !names_given && opts.selector.as_deref().is_none_or(|s| s.trim().is_empty()),
        all_namespaces: opts.all_namespaces,
        chunk_size: opts.settings.chunk_size,
        ..Selection::default()
    };
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    let (targets, mut errs) = build_targets(client, &selection, &mut mapper).await?;

    // `Infos()` fetches the named objects (`RetrieveLazy`); only its NotFound
    // makes a name a prefix (`len(BuilderArgs) == 2`), never a describer's.
    let mut infos: Vec<&Target> = Vec::with_capacity(targets.len());
    for target in &targets {
        if target.object.is_some() {
            infos.push(target);
            continue;
        }
        let namespace = Some(target.namespace.as_str());
        match get_value(client, &target.mapping, namespace, &target.name).await {
            Ok(_) => infos.push(target),
            Err(e) if opts.args.len() == 2 && is_not_found(&e) => {
                return describe_matching(client, &target.mapping, opts, e).await;
            }
            Err(e) => errs.push(e),
        }
    }

    let mut first = true;
    let mut describe_errs: Vec<anyhow::Error> = Vec::new();
    for target in infos {
        match describe_target(client, target, opts.settings).await {
            Ok(out) => {
                if first {
                    first = false;
                    print!("{out}");
                } else {
                    print!("\n\n{out}");
                }
            }
            Err(e) => {
                if !describe_errs
                    .iter()
                    .any(|seen| seen.to_string() == e.to_string())
                {
                    describe_errs.push(e);
                }
            }
        }
    }
    errs.extend(describe_errs);

    if targets.is_empty() && errs.is_empty() {
        if opts.all_namespaces {
            eprintln!("No resources found");
        } else {
            eprintln!("No resources found in {} namespace.", opts.namespace);
        }
    }
    aggregate(errs).map_or(Ok(()), Err)
}

/// `DescribeMatchingResources` (describe.go:238-275).
async fn describe_matching(
    client: &ApiClient,
    mapping: &ResourceMapping,
    opts: &DescribeOptions,
    original: anyhow::Error,
) -> Result<()> {
    let prefix = &opts.args[1];
    let query = match opts.settings.chunk_size {
        n if n > 0 => format!("?limit={n}"),
        _ => String::new(),
    };
    let items = list_value(client, mapping, Some(&opts.namespace), false, &query).await?;
    let mut found = false;
    for item in &items {
        let Some(name) = value_name(item).filter(|n| n.starts_with(prefix.as_str())) else {
            continue;
        };
        found = true;
        let target = Target {
            mapping: mapping.clone(),
            namespace: value_namespace(item).unwrap_or_else(|| opts.namespace.clone()),
            name,
            object: None,
        };
        println!("{}", describe_target(client, &target, opts.settings).await?);
    }
    if found {
        Ok(())
    } else {
        Err(original)
    }
}

/// The describer of one resource.
async fn describe_target(
    client: &ApiClient,
    target: &Target,
    settings: DescriberSettings,
) -> Result<String> {
    let m = &target.mapping;
    let name = &target.name;
    let namespace = Some(target.namespace.as_str());
    let alias = match (m.group.as_str(), m.kind.as_str()) {
        ("", "Pod") => "pod",
        ("", "Service") => "service",
        ("apps", "Deployment") => "deployment",
        ("", "Node") => "node",
        ("", "Namespace") => "namespace",
        _ => return describe_mapping(client, m, name, namespace, settings).await,
    };
    describe_core(client, alias, name, &target.namespace, settings).await
}

// Helper to convert GetError to anyhow::Error. The typed status renders as
// `Error from server (<reason>): <message>` instead of the legacy
// "Resource not found" string.
pub use crate::ops::map_get_error;

pub fn format_duration(duration: chrono::Duration) -> String {
    let days = duration.num_days();
    if days > 0 {
        return format!("{}d", days);
    }
    let hours = duration.num_hours();
    if hours > 0 {
        return format!("{}h", hours);
    }
    let minutes = duration.num_minutes();
    if minutes > 0 {
        return format!("{}m", minutes);
    }
    let seconds = duration.num_seconds();
    format!("{}s", seconds)
}

pub async fn execute(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: Option<&str>,
) -> Result<()> {
    execute_with_settings(
        client,
        resource_type,
        name,
        namespace,
        DescriberSettings::default(),
    )
    .await
}

/// Events block of a typed describer (`DescribeEvents` after the object, when
/// `ShowEvents`): empty when events are not requested. Like upstream, a failed
/// events search is not an error (`events, _ = searchEvents(..)`): the block is
/// then omitted.
pub async fn events_block(
    client: &ApiClient,
    kind: &str,
    obj: &impl serde::Serialize,
    settings: DescriberSettings,
) -> String {
    if !settings.show_events {
        return String::new();
    }
    let Ok(mut v) = serde_json::to_value(obj) else {
        return String::new();
    };
    if v.get("kind")
        .and_then(|k| k.as_str())
        .unwrap_or("")
        .is_empty()
    {
        v["kind"] = serde_json::Value::String(kind.to_string());
    }
    let Ok(evs) = events::search_events(client, &v, settings.chunk_size).await else {
        return String::new();
    };
    let mut w = events::PrefixWriter::new();
    events::describe_events_at(&evs, &mut w, Utc::now());
    w.finish()
}

pub async fn execute_with_settings(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: Option<&str>,
    settings: DescriberSettings,
) -> Result<()> {
    let ns = namespace.unwrap_or("default");
    let out = match resource_type {
        "pod" | "pods" | "service" | "services" | "svc" | "deployment" | "deployments"
        | "deploy" | "node" | "nodes" | "namespace" | "namespaces" | "ns" => {
            describe_core(client, resource_type, name, ns, settings).await?
        }
        _ => describe_to_string(client, resource_type, name, namespace, settings).await?,
    };
    print!("{out}");
    Ok(())
}

/// The describers of this module, by resource alias.
async fn describe_core(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    ns: &str,
    settings: DescriberSettings,
) -> Result<String> {
    Ok(match resource_type {
        "pod" | "pods" => {
            let pod: Pod = client
                .get(&format!("/api/v1/namespaces/{}/pods/{}", ns, name))
                .await
                .map_err(map_get_error)?;
            describe_pod(&pod) + &events_block(client, "Pod", &pod, settings).await
        }
        "service" | "services" | "svc" => {
            let service: Service = client
                .get(&format!("/api/v1/namespaces/{}/services/{}", ns, name))
                .await
                .map_err(map_get_error)?;
            describe_service(&service) + &events_block(client, "Service", &service, settings).await
        }
        "deployment" | "deployments" | "deploy" => {
            let deployment: Deployment = client
                .get(&format!(
                    "/apis/apps/v1/namespaces/{}/deployments/{}",
                    ns, name
                ))
                .await
                .map_err(map_get_error)?;
            describe_deployment(&deployment)
                + &events_block(client, "Deployment", &deployment, settings).await
        }
        "node" | "nodes" => {
            let node: Node = client
                .get(&format!("/api/v1/nodes/{}", name))
                .await
                .map_err(map_get_error)?;
            describe_node(&node) + &events_block(client, "Node", &node, settings).await
        }
        "namespace" | "namespaces" | "ns" => {
            let namespace: Namespace = client
                .get(&format!("/api/v1/namespaces/{}", name))
                .await
                .map_err(map_get_error)?;
            describe_namespace(&namespace)
                + &events_block(client, "Namespace", &namespace, settings).await
        }
        other => anyhow::bail!("the server doesn't have a resource type \"{other}\""),
    })
}

pub fn describe_pod(pod: &Pod) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Name:         {}", pod.metadata.name);
    let _ = writeln!(
        out,
        "Namespace:    {}",
        pod.metadata.namespace.as_deref().unwrap_or("default")
    );

    if let Some(labels) = &pod.metadata.labels {
        let _ = writeln!(
            out,
            "Labels:       {}",
            labels
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect::<Vec<_>>()
                .join("\n              ")
        );
    }

    if let Some(annotations) = &pod.metadata.annotations {
        let _ = writeln!(
            out,
            "Annotations:  {}",
            annotations
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect::<Vec<_>>()
                .join("\n              ")
        );
    }

    if let Some(status) = &pod.status {
        let _ = writeln!(out, "Status:       {:?}", status.phase);
        if let Some(pod_ip) = &status.pod_ip {
            let _ = writeln!(out, "IP:           {}", pod_ip);
        }
    }

    if let Some(spec) = &pod.spec {
        if let Some(node_name) = &spec.node_name {
            let _ = writeln!(out, "Node:         {}", node_name);
        }

        let _ = writeln!(out, "\nContainers:");
        for container in &spec.containers {
            let _ = writeln!(out, "  {}:", container.name);
            let _ = writeln!(out, "    Image:      {}", container.image);
            if let Some(ports) = &container.ports {
                if !ports.is_empty() {
                    let _ = writeln!(
                        out,
                        "    Ports:      {}",
                        ports
                            .iter()
                            .map(|p| format!("{}/{}", p.container_port, p.protocol.as_str()))
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                }
            }
            if let Some(resources) = &container.resources {
                if let Some(limits) = &resources.limits {
                    let _ = writeln!(out, "    Limits:");
                    for (k, v) in limits {
                        let _ = writeln!(out, "      {}: {}", k, v);
                    }
                }
                if let Some(requests) = &resources.requests {
                    let _ = writeln!(out, "    Requests:");
                    for (k, v) in requests {
                        let _ = writeln!(out, "      {}: {}", k, v);
                    }
                }
            }
        }
    }

    if let Some(ts) = pod.metadata.creation_timestamp {
        let age = format_duration(Utc::now().signed_duration_since(ts));
        let _ = writeln!(out, "\nAge:          {}", age);
    }
    out
}

pub fn describe_service(service: &Service) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Name:         {}", service.metadata.name);
    let _ = writeln!(
        out,
        "Namespace:    {}",
        service.metadata.namespace.as_deref().unwrap_or("default")
    );

    if let Some(labels) = &service.metadata.labels {
        let _ = writeln!(
            out,
            "Labels:       {}",
            labels
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect::<Vec<_>>()
                .join("\n              ")
        );
    }

    if let Some(service_type) = &service.spec.service_type {
        let _ = writeln!(out, "Type:         {:?}", service_type);
    } else {
        let _ = writeln!(out, "Type:         ClusterIP");
    }

    if let Some(cluster_ip) = &service.spec.cluster_ip {
        let _ = writeln!(out, "IP:           {}", cluster_ip);
    }

    let _ = writeln!(
        out,
        "Ports:        {}",
        service
            .spec
            .ports
            .iter()
            .map(|p| format!(
                "{}/{} -> {}",
                p.port,
                p.protocol.as_str(),
                match &p.target_port {
                    Some(kubernetes_rs_common::resources::IntOrString::Int(tp)) => tp.to_string(),
                    Some(kubernetes_rs_common::resources::IntOrString::String(tp)) => tp.clone(),
                    None => "default".to_string(),
                }
            ))
            .collect::<Vec<_>>()
            .join("\n              ")
    );

    if let Some(selector) = &service.spec.selector {
        if !selector.is_empty() {
            let _ = writeln!(
                out,
                "Selector:     {}",
                selector
                    .iter()
                    .map(|(k, v)| format!("{}={}", k, v))
                    .collect::<Vec<_>>()
                    .join(",")
            );
        }
    }

    if let Some(ts) = service.metadata.creation_timestamp {
        let age = format_duration(Utc::now().signed_duration_since(ts));
        let _ = writeln!(out, "\nAge:          {}", age);
    }
    out
}

pub fn describe_deployment(deployment: &Deployment) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Name:         {}", deployment.metadata.name);
    let _ = writeln!(
        out,
        "Namespace:    {}",
        deployment
            .metadata
            .namespace
            .as_deref()
            .unwrap_or("default")
    );

    if let Some(labels) = &deployment.metadata.labels {
        let _ = writeln!(
            out,
            "Labels:       {}",
            labels
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect::<Vec<_>>()
                .join("\n              ")
        );
    }

    let _ = writeln!(
        out,
        "Replicas:     {} desired",
        deployment.spec.replicas.unwrap_or(1)
    );

    if let Some(status) = &deployment.status {
        if let Some(ready) = status.ready_replicas {
            let _ = writeln!(out, "              {} ready", ready);
        }
        if let Some(updated) = status.updated_replicas {
            let _ = writeln!(out, "              {} updated", updated);
        }
        if let Some(available) = status.available_replicas {
            let _ = writeln!(out, "              {} available", available);
        }
    }

    let _ = writeln!(
        out,
        "Selector:     match_labels={:?}",
        deployment
            .spec
            .selector
            .as_ref()
            .and_then(|s| s.match_labels.as_ref())
    );

    if let Some(ts) = deployment.metadata.creation_timestamp {
        let age = format_duration(Utc::now().signed_duration_since(ts));
        let _ = writeln!(out, "\nAge:          {}", age);
    }
    out
}

pub fn describe_node(node: &Node) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Name:         {}", node.metadata.name);

    if let Some(labels) = &node.metadata.labels {
        let _ = writeln!(
            out,
            "Labels:       {}",
            labels
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect::<Vec<_>>()
                .join("\n              ")
        );
    }

    if let Some(status) = &node.status {
        if let Some(conditions) = &status.conditions {
            let _ = writeln!(out, "\nConditions:");
            for condition in conditions {
                let _ = writeln!(out, "  {}:  {}", condition.condition_type, condition.status);
            }
        }

        if let Some(addresses) = &status.addresses {
            let _ = writeln!(out, "\nAddresses:");
            for addr in addresses {
                let _ = writeln!(out, "  {}: {}", addr.address_type, addr.address);
            }
        }

        if let Some(capacity) = &status.capacity {
            let _ = writeln!(out, "\nCapacity:");
            for (k, v) in capacity {
                let _ = writeln!(out, "  {}: {}", k, v);
            }
        }

        if let Some(allocatable) = &status.allocatable {
            let _ = writeln!(out, "\nAllocatable:");
            for (k, v) in allocatable {
                let _ = writeln!(out, "  {}: {}", k, v);
            }
        }
    }

    if let Some(ts) = node.metadata.creation_timestamp {
        let age = format_duration(Utc::now().signed_duration_since(ts));
        let _ = writeln!(out, "\nAge:          {}", age);
    }
    out
}

pub fn describe_namespace(namespace: &Namespace) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Name:         {}", namespace.metadata.name);

    if let Some(labels) = &namespace.metadata.labels {
        let _ = writeln!(
            out,
            "Labels:       {}",
            labels
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect::<Vec<_>>()
                .join("\n              ")
        );
    }

    if let Some(status) = &namespace.status {
        let _ = writeln!(out, "Status:       {:?}", status.phase);
    }

    if let Some(ts) = namespace.metadata.creation_timestamp {
        let age = format_duration(Utc::now().signed_duration_since(ts));
        let _ = writeln!(out, "\nAge:          {}", age);
    }
    out
}

/// `DescriberFor` the resource's `GroupKind`, else `GenericDescriberFor`.
pub async fn describe_to_string(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: Option<&str>,
    settings: DescriberSettings,
) -> Result<String> {
    let mapping = resolve(client, resource_type).await?;
    describe_mapping(client, &mapping, name, namespace, settings).await
}

async fn resolve(client: &ApiClient, resource_type: &str) -> Result<ResourceMapping> {
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    mapper
        .resolve_or_refresh(client, resource_type)
        .await
        .cloned()
        .ok_or_else(|| {
            anyhow::anyhow!("the server doesn't have a resource type \"{resource_type}\"")
        })
}

async fn describe_mapping(
    client: &ApiClient,
    mapping: &ResourceMapping,
    name: &str,
    namespace: Option<&str>,
    settings: DescriberSettings,
) -> Result<String> {
    // Its describer does its own gets.
    if (mapping.group.as_str(), mapping.kind.as_str()) == ("autoscaling", "HorizontalPodAutoscaler")
    {
        return typed::describe_horizontal_pod_autoscaler(
            client, mapping, namespace, name, settings,
        )
        .await;
    }
    let obj = crate::ops::get_value(client, mapping, namespace, name).await?;
    match typed::describe_typed(client, mapping, &obj, settings).await? {
        Some(out) => Ok(out),
        None => Ok(describe_generic(client, &obj, settings).await),
    }
}

/// `GenericDescriberFor` (describe.go:258): kinds without a dedicated
/// describer are fetched as unstructured and printed generically, with the
/// Events section when `settings.show_events` (the default). Serves any kind
/// the server serves, CRDs included.
pub async fn describe_generic_to_string(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: Option<&str>,
    settings: DescriberSettings,
) -> Result<String> {
    let mapping = resolve(client, resource_type).await?;
    let obj = crate::ops::get_value(client, &mapping, namespace, name).await?;
    Ok(describe_generic(client, &obj, settings).await)
}

async fn describe_generic(
    client: &ApiClient,
    obj: &serde_json::Value,
    settings: DescriberSettings,
) -> String {
    let evs = if settings.show_events {
        events::search_events(client, obj, settings.chunk_size)
            .await
            .ok()
    } else {
        None
    };
    events::describe_generic(obj, evs.as_deref(), chrono::Utc::now())
}
