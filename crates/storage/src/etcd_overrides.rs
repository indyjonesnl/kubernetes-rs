//! `--etcd-servers-overrides`: per group/resource etcd servers
//! (`DefaultStorageFactory.SetEtcdLocation`, apiserver/pkg/server/storage/
//! storage_factory.go; applied by `NewConfig`, which takes a `group/*`
//! override first and then the resource's own).

use crate::resource_info::static_resource_info;

/// One `group/resource#servers` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerOverride {
    pub group: String,
    pub resource: String,
    pub servers: Vec<String>,
}

tokio::task_local! {
    static REQUEST_PREFIX: String;
}

/// Serve `fut`, a request for `group`/`resource`, so that the revision reads
/// it makes without naming a key go to that resource's store. Upstream needs no
/// such step: each resource's handlers hold that resource's storage.
pub async fn with_request_resource<F: std::future::Future>(
    group: &str,
    resource: &str,
    fut: F,
) -> F::Output {
    match request_prefix(group, resource) {
        Some(prefix) => REQUEST_PREFIX.scope(prefix, fut).await,
        None => fut.await,
    }
}

/// The `/registry/{resource}/` prefix a built-in resource is stored under;
/// `events.k8s.io` events are the core group's.
fn request_prefix(group: &str, resource: &str) -> Option<String> {
    let stored = group_of(resource)?;
    (stored == group || (resource == "events" && group == "events.k8s.io"))
        .then(|| format!("/registry/{resource}/"))
}

/// The prefix set by [`with_request_resource`], if any.
pub(crate) fn request_resource_prefix() -> Option<String> {
    REQUEST_PREFIX.try_with(String::clone).ok()
}

/// The API group whose `resource` is stored under `/registry/{resource}/`.
fn group_of(resource: &str) -> Option<&'static str> {
    let (root, _) = static_resource_info(resource)?;
    Some(
        root.strip_prefix("/apis/")
            .and_then(|gv| gv.split('/').next())
            .unwrap_or(""),
    )
}

/// The overrides that get their own health and readiness check
/// (`EtcdOptions.addEtcdHealthEndpoint`, server/options/etcd.go): the first
/// entry of every distinct server list, in flag order. Lists naming the same
/// servers in another order are one.
pub fn distinct_server_lists<'a>(
    overrides: impl Iterator<Item = &'a ServerOverride>,
) -> Vec<usize> {
    let mut seen = std::collections::HashSet::new();
    overrides
        .enumerate()
        .filter(|(_, o)| {
            let mut servers = o.servers.clone();
            servers.sort();
            seen.insert(servers.join(";"))
        })
        .map(|(i, _)| i)
        .collect()
}

/// The overrides that are a storage destination of their own
/// (`DefaultStorageFactory.Configs`): one per group/resource, the last entry
/// winning as `SetEtcdLocation` replaces the location.
pub fn configured_overrides<'a>(
    overrides: impl Iterator<Item = &'a ServerOverride> + Clone,
) -> Vec<usize> {
    overrides
        .clone()
        .enumerate()
        .filter(|(i, o)| {
            !overrides
                .clone()
                .skip(i + 1)
                .any(|later| later.group == o.group && later.resource == o.resource)
        })
        .map(|(i, _)| i)
        .collect()
}

/// The API groups with a resource stored through this storage factory
/// (`static_resource_info`, without the apiextensions and aggregator groups).
const STORED_GROUPS: &[&str] = &[
    "",
    "admissionregistration.k8s.io",
    "apps",
    "autoscaling",
    "batch",
    "certificates.k8s.io",
    "coordination.k8s.io",
    "discovery.k8s.io",
    "flowcontrol.apiserver.k8s.io",
    "internal.apiserver.k8s.io",
    "networking.k8s.io",
    "node.k8s.io",
    "policy",
    "rbac.authorization.k8s.io",
    "resource.k8s.io",
    "scheduling.k8s.io",
    "storage.k8s.io",
    "storagemigration.k8s.io",
];

/// The overrides a storage is built for: `newETCD3Storage` runs once per
/// served resource, with the location `SetEtcdLocation` last gave it. A
/// shadowed entry, or one naming a resource that is not stored here, gets no
/// storage, hence no compactor and no start-up dial.
pub fn storage_destinations<'a>(
    overrides: impl Iterator<Item = &'a ServerOverride> + Clone,
) -> Vec<usize> {
    let all: Vec<&ServerOverride> = overrides.clone().collect();
    configured_overrides(overrides)
        .into_iter()
        .filter(|&i| {
            let ServerOverride {
                group, resource, ..
            } = all[i];
            if resource == "*" {
                STORED_GROUPS.contains(&group.as_str())
            } else {
                storage_group_resource(resource) == Some((group.as_str(), resource.as_str()))
            }
        })
        .collect()
}

/// The group/resource whose storage config serves the keys under
/// `/registry/{segment}/`, or `None` when no override applies to them.
fn storage_group_resource(segment: &str) -> Option<(&'static str, &str)> {
    match segment {
        // The ClusterIP and NodePort allocators are built from the storage
        // config of `services`; `ForResource` renames it without moving it
        // (pkg/registry/core/rest/storage_core.go).
        "ranges" => Some(("", "services")),
        // The aggregator and apiextensions servers build their storage with
        // `EtcdOptions.ApplyTo`, a `SimpleStorageFactory` without overrides
        // (pkg/controlplane/apiserver/{aggregator,apiextensions}.go).
        "apiservices" | "customresourcedefinitions" => None,
        _ => Some((group_of(segment)?, segment)),
    }
}

/// The override that serves `key` (a `/registry/...` key or prefix): an index
/// into `targets` (group, resource), or `None` for the default servers.
///
/// Custom resources are not matched: apiextensions-apiserver builds their
/// storage from the default config. Events are stored once, as the core group's
/// (`AddCohabitatingResources(api.Resource("events"), ...)`), which is the
/// group their key segment maps to here.
pub fn override_index<'a>(
    targets: impl Iterator<Item = (&'a str, &'a str)> + Clone,
    key: &str,
) -> Option<usize> {
    let segment = key.strip_prefix("/registry/")?.split('/').next()?;
    let (group, resource) = storage_group_resource(segment)?;
    let find = |wanted: &str| {
        // A later flag entry replaces an earlier one for the same resource.
        targets
            .clone()
            .enumerate()
            .filter(|(_, (g, r))| *g == group && *r == wanted)
            .map(|(i, _)| i)
            .last()
    };
    find(resource).or_else(|| find("*"))
}
