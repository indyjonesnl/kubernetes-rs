//! `describerMap` (staging/src/k8s.io/kubectl/pkg/describe/describe.go): the
//! typed describer of a `GroupKind`, with what each `Describe` method fetches
//! besides the object itself.

use std::collections::hash_map::Entry;
use std::collections::HashMap;

use anyhow::Result;
use chrono::Utc;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::resources::Event;
use serde_json::Value;

use super::{
    cluster, controllers, core_a, events, network, rbac_hpa, storage, workloads, DescriberSettings,
};
use crate::discovery::ResourceMapping;
use crate::ops::{build_path, get_value, label_selector_query, list_value};

/// `HorizontalPodAutoscalerDescriber.Describe`: gets v2 whatever version the
/// mapping names, falls back to v1, and returns the v1 error when both fail.
pub async fn describe_horizontal_pod_autoscaler(
    client: &ApiClient,
    m: &ResourceMapping,
    namespace: Option<&str>,
    name: &str,
    settings: DescriberSettings,
) -> Result<String> {
    let at = |version: &str| ResourceMapping {
        version: version.into(),
        ..m.clone()
    };
    let (obj, v2) = match get_value(client, &at("v2"), namespace, name).await {
        Ok(obj) => (obj, true),
        Err(_) => (get_value(client, &at("v1"), namespace, name).await?, false),
    };
    let evs = search(client, &obj, settings).await;
    let describe = if v2 {
        rbac_hpa::describe_horizontal_pod_autoscaler
    } else {
        rbac_hpa::describe_horizontal_pod_autoscaler_v1
    };
    Ok(describe(&obj, evs.as_deref(), Utc::now()))
}

/// The description of `obj` by the describer of its `GroupKind`; `None` when
/// this port has none and the generic describer applies.
pub async fn describe_typed(
    client: &ApiClient,
    m: &ResourceMapping,
    obj: &Value,
    settings: DescriberSettings,
) -> Result<Option<String>> {
    let now = Utc::now();
    let namespace = obj
        .pointer("/metadata/namespace")
        .and_then(Value::as_str)
        .unwrap_or("");
    // Describers that never call `searchEvents`.
    let plain: Option<fn(&Value) -> String> = match (m.group.as_str(), m.kind.as_str()) {
        ("", "Secret") => Some(core_a::describe_secret),
        ("", "ResourceQuota") => Some(core_a::describe_resource_quota),
        ("", "LimitRange") => Some(core_a::describe_limit_range),
        ("networking.k8s.io", "NetworkPolicy") => Some(network::describe_network_policy),
        ("rbac.authorization.k8s.io", "Role") => Some(rbac_hpa::describe_role),
        ("rbac.authorization.k8s.io", "ClusterRole") => Some(rbac_hpa::describe_cluster_role),
        ("rbac.authorization.k8s.io", "RoleBinding") => Some(rbac_hpa::describe_role_binding),
        ("rbac.authorization.k8s.io", "ClusterRoleBinding") => {
            Some(rbac_hpa::describe_cluster_role_binding)
        }
        _ => None,
    };
    if let Some(describe) = plain {
        return Ok(Some(describe(obj)));
    }

    // `ConfigMapDescriber` is the one that returns a failed event search.
    if (m.group.as_str(), m.kind.as_str()) == ("", "ConfigMap") {
        let evs = if settings.show_events {
            Some(events::search_events(client, obj, settings.chunk_size).await?)
        } else {
            None
        };
        return Ok(Some(core_a::describe_config_map(obj, evs.as_deref(), now)));
    }

    type WithEvents = fn(&Value, Option<&[Event]>, chrono::DateTime<Utc>) -> String;
    let with_events: Option<WithEvents> = match (m.group.as_str(), m.kind.as_str()) {
        ("", "ServiceAccount") => Some(core_a::describe_service_account),
        ("" | "scheduling.k8s.io", "PriorityClass") => Some(core_a::describe_priority_class),
        ("", "PersistentVolume") => Some(storage::describe_persistent_volume),
        ("", "Endpoints") => Some(network::describe_endpoints),
        ("discovery.k8s.io", "EndpointSlice") => Some(network::describe_endpoint_slice),
        ("networking.k8s.io", "IngressClass") => Some(network::describe_ingress_class),
        ("storage.k8s.io", "StorageClass") => Some(storage::describe_storage_class),
        ("storage.k8s.io", "CSINode") => Some(storage::describe_csi_node),
        ("policy", "PodDisruptionBudget") => Some(rbac_hpa::describe_pod_disruption_budget),
        ("batch", "Job") => Some(controllers::describe_job),
        ("batch", "CronJob") => Some(controllers::describe_cron_job),
        ("networking.k8s.io", "ServiceCIDR") => Some(cluster::describe_service_cidr),
        ("networking.k8s.io", "IPAddress") => Some(cluster::describe_ip_address),
        ("storage.k8s.io", "VolumeAttributesClass") => {
            Some(cluster::describe_volume_attributes_class)
        }
        _ => None,
    };
    if let Some(describe) = with_events {
        let evs = search(client, obj, settings).await;
        return Ok(Some(describe(obj, evs.as_deref(), now)));
    }

    let out = match (m.group.as_str(), m.kind.as_str()) {
        ("apps", kind @ ("DaemonSet" | "StatefulSet")) => {
            let selector =
                crate::commands::exec::label_selector_string(obj.pointer("/spec/selector"))?;
            let pods = pod_status(client, obj, namespace, &selector, settings).await?;
            let evs = search(client, obj, settings).await;
            let describe = if kind == "DaemonSet" {
                controllers::describe_daemon_set
            } else {
                controllers::describe_stateful_set
            };
            describe(obj, &selector, evs.as_deref(), pods, now)
        }
        ("certificates.k8s.io", "CertificateSigningRequest") => {
            let evs = search(client, obj, settings).await;
            cluster::describe_certificate_signing_request(obj, evs.as_deref(), now)?
        }
        ("", "PersistentVolumeClaim") => {
            let pods = pods_in(client, namespace, "", settings).await?;
            let pods = pods_for_pvc(&pods, obj);
            let evs = search(client, obj, settings).await;
            storage::describe_persistent_volume_claim(obj, &pods, evs.as_deref(), now)
        }
        ("", "ReplicationController") => {
            let selector =
                crate::commands::exec::map_selector_string(obj.pointer("/spec/selector"));
            let pods = pod_status(client, obj, namespace, &selector, settings).await?;
            let evs = search(client, obj, settings).await;
            workloads::describe_replication_controller(obj, evs.as_deref(), pods, now)
        }
        ("apps", "ReplicaSet") => {
            let selector =
                crate::commands::exec::label_selector_string(obj.pointer("/spec/selector"))?;
            // A failed pod list is printed in the status line, not returned.
            let pods = pod_status(client, obj, namespace, &selector, settings)
                .await
                .map_err(|e| e.to_string());
            let evs = search(client, obj, settings).await;
            workloads::describe_replica_set(obj, evs.as_deref(), pods, now)
        }
        ("networking.k8s.io" | "extensions", "Ingress") => {
            let backends = ingress_backends(client, namespace, obj).await;
            let lookup = |name: &str| {
                backends
                    .get(name)
                    .cloned()
                    .unwrap_or_else(|| Err(format!("services \"{name}\" not found")))
            };
            let evs = search(client, obj, settings).await;
            network::describe_ingress(obj, &lookup, evs.as_deref(), now)
        }
        _ => return Ok(None),
    };
    Ok(Some(out))
}

/// `if describerSettings.ShowEvents { events, _ = searchEvents(..) }`.
async fn search(
    client: &ApiClient,
    obj: &Value,
    settings: DescriberSettings,
) -> Option<Vec<Event>> {
    if !settings.show_events {
        return None;
    }
    events::search_events(client, obj, settings.chunk_size)
        .await
        .ok()
}

fn pod_mapping() -> ResourceMapping {
    ResourceMapping {
        group: String::new(),
        version: "v1".into(),
        kind: "Pod".into(),
        plural: "pods".into(),
        singular: "pod".into(),
        namespaced: true,
        verbs: Vec::new(),
        short_names: Vec::new(),
    }
}

/// `getPodsInChunks`.
async fn pods_in(
    client: &ApiClient,
    namespace: &str,
    selector: &str,
    settings: DescriberSettings,
) -> Result<Vec<Value>> {
    let mut query = label_selector_query(Some(selector));
    if settings.chunk_size > 0 {
        let sep = if query.is_empty() { '?' } else { '&' };
        query = format!("{query}{sep}limit={}", settings.chunk_size);
    }
    list_value(client, &pod_mapping(), Some(namespace), false, &query).await
}

/// `getPodStatusForController`.
async fn pod_status(
    client: &ApiClient,
    owner: &Value,
    namespace: &str,
    selector: &str,
    settings: DescriberSettings,
) -> Result<(usize, usize, usize, usize)> {
    let uid = owner
        .pointer("/metadata/uid")
        .and_then(Value::as_str)
        .unwrap_or("");
    let pods = pods_in(client, namespace, selector, settings).await?;
    Ok(workloads::pod_status_for_controller(&pods, uid))
}

/// `getPodsForPVC`: the pods with a volume of this claim, then the claim's
/// owning pods not among them.
fn pods_for_pvc(namespace_pods: &[Value], pvc: &Value) -> Vec<Value> {
    let name = pvc.pointer("/metadata/name").and_then(Value::as_str);
    let mut pods = Vec::new();
    for pod in namespace_pods {
        for volume in pod
            .pointer("/spec/volumes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if name.is_some()
                && volume
                    .pointer("/persistentVolumeClaim/claimName")
                    .and_then(Value::as_str)
                    == name
            {
                pods.push(pod.clone());
            }
        }
    }
    let uid = |v: &Value| v.pointer("/metadata/uid").cloned();
    for owner in pvc
        .pointer("/metadata/ownerReferences")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|o| o.get("kind").and_then(Value::as_str) == Some("Pod"))
    {
        let Some(pod) = namespace_pods
            .iter()
            .find(|p| uid(p).as_ref() == owner.get("uid"))
        else {
            continue;
        };
        if !pods.iter().any(|p| uid(p) == uid(pod)) {
            pods.push(pod.clone());
        }
    }
    pods
}

type Backend = Result<(Vec<Value>, Value), String>;

/// The requests of `describeBackendV1` for every service backend of `ingress`.
async fn ingress_backends(
    client: &ApiClient,
    namespace: &str,
    ingress: &Value,
) -> HashMap<String, Backend> {
    let rules = ingress
        .pointer("/spec/rules")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    let paths = rules
        .filter_map(|r| r.pointer("/http/paths").and_then(Value::as_array))
        .flatten()
        .filter_map(|p| p.get("backend"));
    let names: Vec<String> = ingress
        .pointer("/spec/defaultBackend")
        .into_iter()
        .chain(paths)
        .filter_map(|b| b.pointer("/service/name").and_then(Value::as_str))
        .map(str::to_string)
        .collect();
    let mut out = HashMap::new();
    for name in names {
        if let Entry::Vacant(slot) = out.entry(name) {
            let backend = backend(client, namespace, slot.key()).await;
            slot.insert(backend);
        }
    }
    out
}

async fn backend(client: &ApiClient, namespace: &str, name: &str) -> Backend {
    let slices = ResourceMapping {
        group: "discovery.k8s.io".into(),
        version: "v1".into(),
        kind: "EndpointSlice".into(),
        plural: "endpointslices".into(),
        singular: "endpointslice".into(),
        namespaced: true,
        verbs: Vec::new(),
        short_names: Vec::new(),
    };
    let query = label_selector_query(Some(&format!("kubernetes.io/service-name={name}")));
    let slices = list_value(client, &slices, Some(namespace), false, &query)
        .await
        .map_err(|e| status_message(&e.to_string()))?;
    let service = ResourceMapping {
        group: String::new(),
        version: "v1".into(),
        kind: "Service".into(),
        plural: "services".into(),
        singular: "service".into(),
        namespaced: true,
        verbs: Vec::new(),
        short_names: Vec::new(),
    };
    let path = build_path(&service, Some(namespace), Some(name));
    let service = client.get::<Value>(&path).await.map_err(|e| match e {
        GetError::NotFound(status) => status_message(&status.message),
        GetError::Other(e) => status_message(&e.to_string()),
    })?;
    Ok((slices, service))
}

/// The server's own `Status.Message`, which is what Go's `%v` of a
/// `StatusError` prints: the client's `StandardErrorMessage` text undone.
pub(crate) fn status_message(rendered: &str) -> String {
    if let Some(message) = rendered
        .strip_prefix("error: You must be logged in to the server (")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        return message.to_string();
    }
    rendered
        .strip_prefix("Error from server: ")
        .or_else(|| {
            rendered
                .strip_prefix("Error from server (")
                .and_then(|rest| rest.split_once("): "))
                .map(|(_, message)| message)
        })
        .unwrap_or(rendered)
        .to_string()
}
