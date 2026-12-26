//! The quota monitor's resource set and matching rules
//! (`pkg/controller/resourcequota/resource_quota_monitor.go`): which resources
//! are monitored (`GetQuotableResources`, `DefaultIgnoredResources`) and which
//! quota keys an object of one of them is charged under (the evaluators'
//! `MatchingResources`).

use crate::gc_monitors::GroupResource;
use kubernetes_rs_common::quota;
use kubernetes_rs_discovery::restmapper::{deletable_resources, quotable_resources};
use kubernetes_rs_storage::{ServerResources, Storage};
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::Duration;
use tracing::warn;

/// How often the monitors follow discovery
/// (`cmd/kube-controller-manager/app/core.go:624`,
/// `resourceQuotaController.Sync(ctx, discoveryFunc, 30*time.Second)`).
pub(crate) const MONITOR_SYNC_PERIOD: Duration = Duration::from_secs(30);

/// `ignoredResources` (`pkg/quota/v1/install/registry.go:40-60`): virtual
/// resources that are not stored, and events.
fn is_ignored(group: &str, resource: &str) -> bool {
    matches!(
        (group, resource),
        ("", "bindings" | "componentstatuses" | "events")
            | ("events.k8s.io", "events")
            | (
                "authentication.k8s.io",
                "tokenreviews" | "selfsubjectreviews"
            )
            | (
                "authorization.k8s.io",
                "subjectaccessreviews"
                    | "selfsubjectaccessreviews"
                    | "localsubjectaccessreviews"
                    | "selfsubjectrulesreviews"
            )
    )
}

/// One monitored resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MonitoredResource {
    pub group_resource: GroupResource,
    /// The version discovery reported it at.
    pub version: String,
    /// The storage key segment the resource is stored under.
    pub segment: String,
}

/// What `SyncMonitors` should monitor now: the api-server's discovery, or the
/// built-ins and CRDs where there is none. Fails when nothing can be told: the
/// caller keeps what it has, as `Sync` does on a failed discovery
/// (`resource_quota_controller.go:453-480`).
pub(crate) async fn monitored_resources<S: Storage>(
    storage: &S,
    current: &[MonitoredResource],
) -> kubernetes_rs_common::Result<Vec<MonitoredResource>> {
    let discovered = storage
        .server_preferred_resources()
        .await
        .inspect_err(|e| warn!("quota monitor: discovery failed: {e}"))?;
    if let Some(discovered) = discovered {
        return from_discovery(discovered, current);
    }
    let crds: Vec<Value> = storage
        .list("/registry/customresourcedefinitions/")
        .await
        .inspect_err(|e| warn!("quota monitor: cannot list CustomResourceDefinitions: {e}"))?;
    Ok(resources_of(&crds))
}

/// The built-in resources, all there is to monitor until the first successful
/// discovery.
pub(crate) fn builtin_resources() -> Vec<MonitoredResource> {
    resources_of(&[])
}

/// The key segment of `group`/`resource`: built-ins are stored under their
/// plural, the rest under `<group with . as _>_<plural>`.
pub(crate) fn storage_segment(group: &str, resource: &str) -> String {
    let builtin = group.is_empty()
        || deletable_resources(&[])
            .iter()
            .any(|r| r.group == group && r.resource == resource);
    if builtin {
        resource.to_string()
    } else {
        format!("{}_{}", group.replace('.', "_"), resource)
    }
}

fn monitored(group: &str, version: &str, resource: &str) -> MonitoredResource {
    MonitoredResource {
        group_resource: GroupResource::new(group, resource),
        version: version.to_string(),
        segment: storage_segment(group, resource),
    }
}

fn resources_of(crds: &[Value]) -> Vec<MonitoredResource> {
    let mut out: Vec<MonitoredResource> = quotable_resources(crds)
        .into_iter()
        .filter(|r| !is_ignored(&r.group, &r.resource))
        .map(|r| monitored(&r.group, &r.version, &r.resource))
        .collect();
    out.sort_by(|a, b| a.segment.cmp(&b.segment));
    out
}

/// `GetQuotableResources` (`resource_quota_controller.go:556-571`) and the
/// partial-failure half of `Sync`: what is already monitored in a group/version
/// that could not be read stays monitored.
fn from_discovery(
    discovered: ServerResources,
    current: &[MonitoredResource],
) -> kubernetes_rs_common::Result<Vec<MonitoredResource>> {
    let found: Vec<MonitoredResource> = discovered
        .resources
        .iter()
        .filter(|r| {
            r.namespaced
                && ["create", "list", "watch", "delete"]
                    .iter()
                    .all(|verb| r.verbs.iter().any(|v| v == verb))
                && !is_ignored(&r.group, &r.name)
        })
        .map(|r| monitored(&r.group, &r.version, &r.name))
        .collect();
    let failed: BTreeSet<(&str, &str)> = discovered
        .failed_group_versions
        .iter()
        .map(|(group, version, _)| (group.as_str(), version.as_str()))
        .collect();
    if found.is_empty() && !failed.is_empty() {
        warn!("quota monitor: discovery failed for {failed:?}");
        return Err(kubernetes_rs_common::Error::Internal(format!(
            "failed to discover resources: {failed:?}"
        )));
    }
    let kept: Vec<MonitoredResource> = current
        .iter()
        .filter(|r| failed.contains(&(r.group_resource.group.as_str(), r.version.as_str())))
        .cloned()
        .collect();
    let mut out: Vec<MonitoredResource> = found
        .into_iter()
        .filter(|r| !kept.iter().any(|k| k.segment == r.segment))
        .collect();
    out.extend(kept);
    out.sort_by(|a, b| a.segment.cmp(&b.segment));
    Ok(out)
}

/// `objectCountEvaluator.MatchingResources`: `count/<resource>[.<group>]`
/// (`ObjectCountQuotaResourceNameFor`, `generic/evaluator.go:126-131`), plus
/// the legacy alias of the core resources that have one
/// (`pkg/quota/v1/evaluator/core/registry.go` `legacyObjectCountAliases`).
fn object_count_matches(group: &str, resource: &str, key: &str) -> bool {
    let alias = group.is_empty()
        && matches!(
            resource,
            "configmaps" | "resourcequotas" | "replicationcontrollers" | "secrets"
        );
    if alias && key == resource {
        return true;
    }
    key.strip_prefix("count/").is_some_and(|name| {
        if group.is_empty() {
            name == resource
        } else {
            name.split_once('.') == Some((resource, group))
        }
    })
}

/// Whether an object of `group`/`resource` is charged under the quota key
/// `key`. The DRA extended resource mapping of the claim evaluator is the
/// caller's (it needs the DeviceClasses).
pub(crate) fn matches_resource(group: &str, resource: &str, key: &str) -> bool {
    match (group, resource) {
        // `podEvaluator.MatchingResources` (`core/pods.go:208-222`).
        ("", "pods") => {
            matches!(
                key,
                "count/pods"
                    | "pods"
                    | "cpu"
                    | "memory"
                    | "ephemeral-storage"
                    | "requests.cpu"
                    | "requests.memory"
                    | "requests.ephemeral-storage"
                    | "limits.cpu"
                    | "limits.memory"
                    | "limits.ephemeral-storage"
            ) || key.starts_with(quota::HUGEPAGES_PREFIX)
                || key
                    .strip_prefix(quota::REQUESTS_PREFIX)
                    .is_some_and(|name| {
                        name.starts_with(quota::HUGEPAGES_PREFIX)
                            || name.starts_with(quota::RESOURCE_DEVICE_CLASS_PREFIX)
                            || quota::is_extended_resource_name(name)
                    })
        }
        // `serviceEvaluator.MatchingResources` (`core/services.go:84-86`).
        ("", "services") => matches!(
            key,
            "count/services" | "services" | "services.nodeports" | "services.loadbalancers"
        ),
        ("", "persistentvolumeclaims") => quota::pvc_matches_resource_name(key),
        ("resource.k8s.io", "resourceclaims") => quota::resource_claim_matches_resource_name(key),
        _ => object_count_matches(group, resource, key),
    }
}
