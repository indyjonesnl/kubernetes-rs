use axum::{
    body::Body,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};

pub mod deferred_restmapper;
pub mod deleted_kinds;
pub mod etag;
pub mod group_priority;
pub use kubernetes_rs_common::kube_version;
pub mod negotiation;
pub mod resource_config;
pub mod restmapper;
pub mod vap_typechecking;

/// Version information (`apimachinery/pkg/version.Info`).
pub use kubernetes_rs_common::compatibility::VersionInfo;

/// APIVersions lists the versions that are available, to allow clients to discover
/// the API at /api
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct APIVersions {
    pub kind: String,
    /// Empty for `/api`: `stripVersionEncoder` clears the group and version of
    /// the legacy group's discovery documents (util.go:35-87, applied when
    /// `keepUnversioned(group)`, util.go:31-33), so no `apiVersion` is written.
    #[serde(
        rename = "apiVersion",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub api_version: String,
    pub versions: Vec<String>,
    #[serde(rename = "serverAddressByClientCIDRs")]
    pub server_address_by_client_cidrs: Vec<ServerAddressByClientCIDR>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerAddressByClientCIDR {
    #[serde(rename = "clientCIDR")]
    pub client_cidr: String,
    #[serde(rename = "serverAddress")]
    pub server_address: String,
}

/// APIGroupList is a list of APIGroup, to allow clients to discover the API at /apis
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct APIGroupList {
    pub kind: String,
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    pub groups: Vec<APIGroup>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct APIGroup {
    pub name: String,
    pub versions: Vec<GroupVersionForDiscovery>,
    #[serde(rename = "preferredVersion")]
    pub preferred_version: GroupVersionForDiscovery,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupVersionForDiscovery {
    #[serde(rename = "groupVersion")]
    pub group_version: String,
    pub version: String,
}

/// The aggregated discovery version the Accept header selects, or `None` when
/// the plain `/api` / `/apis` documents are served.
///
/// `WrappedHandler.ServeHTTP` (aggregated/wrapper.go:41-61): the Accept header
/// is negotiated with `DiscoveryEndpointRestrictions`
/// (aggregated/negotiation.go) and the aggregated handler answers only when
/// the negotiated conversion target is `apidiscovery.k8s.io/v2
/// APIGroupDiscoveryList` (`v2beta1` was removed in 1.35,
/// AggregatedDiscoveryRemoveBetaType). Replaces the substring and `;q=`
/// splitting that broke on parameter order and whitespace.
fn aggregated_discovery_version(headers: &HeaderMap) -> Option<&'static str> {
    let accept = headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let restrictions = negotiation::DiscoveryEndpointRestrictions::default();
    let options = negotiation::negotiate_media_type_options(
        accept,
        &negotiation::SUPPORTED_MEDIA_TYPES,
        &restrictions,
    )?;
    let convert = options.convert.as_ref()?;
    if !negotiation::is_aggregated_discovery_gvk(Some(convert), restrictions.remove_beta_type) {
        return None;
    }
    Some("v2")
}

#[cfg(test)]
fn wants_aggregated_discovery(headers: &HeaderMap) -> bool {
    aggregated_discovery_version(headers).is_some()
}

/// Serve an `APIGroupDiscoveryList` with the ETag / `Vary: Accept` /
/// `Cache-Control: public` headers and `If-None-Match` -> 304.
///
/// Port of `ServeHTTPWithETag` over `calculateETag(resources)`
/// (apiserver/pkg/endpoints/discovery/aggregated/handler.go `ServeHTTP`,
/// etag.go:41-97): the tag hashes the group list, here its `items`.
fn serve_aggregated_discovery(
    headers: &HeaderMap,
    discovery: &serde_json::Value,
    content_type: String,
) -> Response {
    let hash = etag::calculate_etag(&discovery["items"]).unwrap_or_default();
    etag::serve_with_etag(&hash, headers, || {
        let json_bytes = serde_json::to_vec(discovery).unwrap_or_default();
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .body(Body::from(json_bytes))
            .unwrap()
    })
}

/// GET /api
/// Returns the list of API versions available at /api/v1
pub async fn get_core_api(headers: HeaderMap) -> Response {
    get_core_api_at(headers, "").await
}

/// `GET /api` advertising `server_address` as the default address of
/// `discovery.DefaultAddresses{DefaultAddress: c.ExternalAddress}`
/// (server/config.go:725), the `serverAddress` of the `0.0.0.0/0` entry
/// (addresses.go:48-60).
pub async fn get_core_api_at(headers: HeaderMap, server_address: &str) -> Response {
    if let Some(disc_version) = aggregated_discovery_version(&headers) {
        // Return aggregated discovery format for /api (core API)
        let core_resources = get_aggregated_resources_for_group("", "v1");
        let api_version = format!("apidiscovery.k8s.io/{}", disc_version);
        let discovery = serde_json::json!({
            "kind": "APIGroupDiscoveryList",
            "apiVersion": api_version,
            "metadata": {},
            "items": [
                {
                    // `ObjectMeta.Name` is `omitempty`: the legacy group's
                    // name is "" and so is not written (handler.go:297).
                    "metadata": {},
                    "versions": [
                        {
                            "version": "v1",
                            "resources": core_resources,
                            "freshness": "Current"
                        }
                    ]
                }
            ]
        });
        let ct = format!(
            "application/json;g=apidiscovery.k8s.io;v={};as=APIGroupDiscoveryList",
            disc_version
        );
        return serve_aggregated_discovery(&headers, &discovery, ct);
    }

    let api_versions = APIVersions {
        kind: "APIVersions".to_string(),
        api_version: String::new(),
        versions: vec!["v1".to_string()],
        server_address_by_client_cidrs: vec![ServerAddressByClientCIDR {
            client_cidr: "0.0.0.0/0".to_string(),
            server_address: server_address.to_string(),
        }],
    };

    let json_bytes = serde_json::to_vec(&api_versions).unwrap_or_default();
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, json_bytes.len().to_string())
        .body(Body::from(json_bytes))
        .unwrap()
}

/// The stored APIService objects: each group's versions in `ByVersionPriority`
/// order, and every group version's priority. Storage-only: nothing is proxied
/// to a backend.
async fn list_registered_apiservices(
    storage: &kubernetes_rs_storage::StorageBackend,
) -> (
    std::collections::BTreeMap<String, Vec<String>>,
    group_priority::ServicePriorities,
) {
    use kubernetes_rs_storage::Storage;

    let prefix = kubernetes_rs_storage::build_prefix("apiservices", None);
    let items: Vec<serde_json::Value> = storage.list(&prefix).await.unwrap_or_default();

    let mut groups = std::collections::BTreeMap::<String, Vec<String>>::new();
    let mut priorities = group_priority::ServicePriorities::new();
    for item in &items {
        let group = item.pointer("/spec/group").and_then(|v| v.as_str());
        let version = item.pointer("/spec/version").and_then(|v| v.as_str());
        let (Some(group), Some(version)) = (group, version) else {
            continue;
        };
        let priority = |field: &str| {
            item.pointer(field)
                .and_then(|v| v.as_i64())
                .and_then(|v| i32::try_from(v).ok())
                .unwrap_or_default()
        };
        groups
            .entry(group.to_string())
            .or_default()
            .push(version.to_string());
        priorities.insert(
            (group.to_string(), version.to_string()),
            group_priority::ServicePriority {
                priority: (
                    priority("/spec/groupPriorityMinimum"),
                    priority("/spec/versionPriority"),
                ),
                remote: item.pointer("/spec/service").is_some_and(|s| !s.is_null()),
            },
        );
    }
    for (group, versions) in &mut groups {
        group_priority::sort_versions(versions, |version| {
            let priority = priorities
                .get(&(group.clone(), version.clone()))
                .map_or(0, |s| s.priority.1);
            (priority, version)
        });
    }
    (groups, priorities)
}

/// `calculateAPIGroupsLocked` (aggregated/handler.go): versions by version
/// priority, groups by the highest group priority of their versions, then by
/// name.
fn sort_aggregated_groups(
    groups: &mut [serde_json::Value],
    services: &group_priority::ServicePriorities,
    custom: &std::collections::HashSet<(String, String)>,
) {
    let name = |group: &serde_json::Value| {
        group["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    };
    let priority = |group: &str, version: &str| {
        let is_custom = custom.contains(&(group.to_string(), version.to_string()));
        group_priority::aggregated_priority(services, group, version, is_custom)
    };
    for group in groups.iter_mut() {
        let group_name = name(group);
        if let Some(versions) = group["versions"].as_array_mut() {
            group_priority::sort_versions(versions, |v| {
                let version = v["version"].as_str().unwrap_or_default();
                (priority(&group_name, version).1, version)
            });
        }
    }
    groups.sort_by_cached_key(|group| {
        let group_name = name(group);
        let group_priority = group["versions"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| priority(&group_name, v["version"].as_str().unwrap_or_default()).0)
            .max()
            .unwrap_or_default();
        (std::cmp::Reverse(group_priority), group_name)
    });
}

pub use kubernetes_rs_common::crd_established::crd_established;

/// The verbs discovery publishes for a custom resource
/// (apiextensions-apiserver
/// `pkg/apiserver/customresource_discovery_controller.go` `sync`): "if we're
/// terminating we don't allow some verbs".
pub fn custom_resource_verbs(terminating: bool) -> &'static [&'static str] {
    if terminating {
        &["delete", "deletecollection", "get", "list", "watch"]
    } else {
        &[
            "create",
            "delete",
            "deletecollection",
            "get",
            "list",
            "patch",
            "update",
            "watch",
        ]
    }
}

/// GET /apis
/// Returns the list of API groups available
pub async fn get_api_groups(
    storage: Option<std::sync::Arc<kubernetes_rs_storage::StorageBackend>>,
    headers: HeaderMap,
) -> Response {
    if let Some(disc_version) = aggregated_discovery_version(&headers) {
        // Return aggregated discovery format for /apis with inline resources
        // Build groups, handling autoscaling specially (v1 + v2)
        let mut groups: Vec<serde_json::Value> = Vec::new();
        let mut services = group_priority::ServicePriorities::new();
        // The group versions that CRDs serve.
        let mut custom = std::collections::HashSet::<(String, String)>::new();
        let mut seen_groups: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (name, version) in get_api_group_names() {
            if seen_groups.contains(name) {
                continue;
            }
            seen_groups.insert(name.to_string());
            let mut versions = if group_v1beta1_served(name) {
                let mut v = vec![
                    serde_json::json!({
                        "version": version,
                        "resources": get_aggregated_resources_for_group(name, version),
                        "freshness": "Current"
                    }),
                    serde_json::json!({
                        "version": "v1beta1",
                        "resources": get_aggregated_resources_for_group(name, "v1beta1"),
                        "freshness": "Current"
                    }),
                ];
                if group_v1alpha1_served(name) {
                    v.push(serde_json::json!({
                        "version": "v1alpha1",
                        "resources": get_aggregated_resources_for_group(name, "v1alpha1"),
                        "freshness": "Current"
                    }));
                }
                v
            } else if name == "autoscaling" {
                vec![
                    serde_json::json!({
                        "version": "v2",
                        "resources": get_aggregated_resources_for_group("autoscaling", "v2"),
                        "freshness": "Current"
                    }),
                    serde_json::json!({
                        "version": "v1",
                        "resources": get_aggregated_resources_for_group("autoscaling", "v1"),
                        "freshness": "Current"
                    }),
                ]
            } else {
                vec![serde_json::json!({
                    "version": version,
                    "resources": get_aggregated_resources_for_group(name, version),
                    "freshness": "Current"
                })]
            };
            if group_v1alpha3_served(name) {
                versions.push(serde_json::json!({
                    "version": "v1alpha3",
                    "resources": get_aggregated_resources_for_group(name, "v1alpha3"),
                    "freshness": "Current"
                }));
            }
            groups.push(serde_json::json!({
                "metadata": { "name": name },
                "versions": versions
            }));
        }

        // Dynamically add CRD groups from storage.
        // Multiple CRDs can share the same group (e.g., different test CRDs under
        // "test.example.com"). Each CRD is a separate resource within the group.
        // K8s aggregated discovery returns one group entry with ALL resources nested
        // under their respective versions.
        if let Some(ref storage) = storage {
            use kubernetes_rs_storage::Storage;
            let crd_prefix = kubernetes_rs_storage::build_prefix("customresourcedefinitions", None);
            if let Ok(crds) = storage.list::<serde_json::Value>(&crd_prefix).await {
                // Collect resources per group+version, then emit one group entry per group.
                // Key: (group, version) → Vec<resource_entry>
                let mut group_version_resources: std::collections::HashMap<
                    (String, String),
                    Vec<serde_json::Value>,
                > = std::collections::HashMap::new();
                for crd in crds.iter().filter(|c| crd_established(c)) {
                    let group = crd.pointer("/spec/group").and_then(|v| v.as_str());
                    // `sync` publishes the accepted names, not the requested ones.
                    let names = crd.pointer("/status/acceptedNames");
                    let versions_arr = crd.pointer("/spec/versions").and_then(|v| v.as_array());
                    if let (Some(group), Some(names), Some(versions_arr)) =
                        (group, names, versions_arr)
                    {
                        let plural = names.get("plural").and_then(|v| v.as_str()).unwrap_or("");
                        let singular = names.get("singular").and_then(|v| v.as_str()).unwrap_or("");
                        let kind = names.get("kind").and_then(|v| v.as_str()).unwrap_or("");
                        let verbs = custom_resource_verbs(
                            kubernetes_rs_common::crd_established::crd_condition_true(
                                crd,
                                "Terminating",
                            ),
                        );
                        let scope = crd
                            .pointer("/spec/scope")
                            .and_then(|v| v.as_str())
                            .unwrap_or("Namespaced");
                        for ver in versions_arr {
                            let served =
                                ver.get("served").and_then(|v| v.as_bool()).unwrap_or(false);
                            if !served {
                                continue;
                            }
                            if let Some(ver_name) = ver.get("name").and_then(|v| v.as_str()) {
                                let mut subresources = Vec::new();
                                if ver.pointer("/subresources/status").is_some()
                                    || crd.pointer("/spec/subresources/status").is_some()
                                {
                                    subresources.push(serde_json::json!({
                                        "subresource": "status",
                                        "responseKind": { "group": group, "version": ver_name, "kind": kind },
                                        "verbs": ["get", "patch", "update"]
                                    }));
                                }
                                if ver.pointer("/subresources/scale").is_some()
                                    || crd.pointer("/spec/subresources/scale").is_some()
                                {
                                    subresources.push(serde_json::json!({
                                        "subresource": "scale",
                                        "responseKind": { "group": "autoscaling", "version": "v1", "kind": "Scale" },
                                        "verbs": ["get", "patch", "update"]
                                    }));
                                }
                                let mut resource_entry = serde_json::json!({
                                    "resource": plural,
                                    "responseKind": { "group": group, "version": ver_name, "kind": kind },
                                    "scope": scope, "singularResource": singular, "verbs": verbs
                                });
                                for field in ["shortNames", "categories"] {
                                    if let Some(v) = names
                                        .get(field)
                                        .filter(|v| v.as_array().is_some_and(|a| !a.is_empty()))
                                    {
                                        resource_entry[field] = v.clone();
                                    }
                                }
                                if !subresources.is_empty() {
                                    resource_entry.as_object_mut().unwrap().insert(
                                        "subresources".to_string(),
                                        serde_json::json!(subresources),
                                    );
                                }
                                group_version_resources
                                    .entry((group.to_string(), ver_name.to_string()))
                                    .or_default()
                                    .push(resource_entry);
                            }
                        }
                    }
                }
                custom.extend(group_version_resources.keys().cloned());
                // Build one group entry per unique group, with all versions and resources
                let mut crd_groups: std::collections::HashMap<String, Vec<serde_json::Value>> =
                    std::collections::HashMap::new();
                for ((group, version), resources) in &group_version_resources {
                    crd_groups
                        .entry(group.clone())
                        .or_default()
                        .push(serde_json::json!({
                            "version": version,
                            "resources": resources,
                            "freshness": "Current"
                        }));
                }
                for (group, mut versions) in crd_groups {
                    // sortGroupDiscoveryByKubeAwareVersion
                    // (customresource_discovery_controller.go:284-288).
                    kube_version::sort_by_kube_aware_version_desc(&mut versions, |v| {
                        v["version"].as_str().unwrap_or("")
                    });
                    if !seen_groups.contains(&group) {
                        seen_groups.insert(group.clone());
                        groups.push(
                            serde_json::json!({ "metadata": { "name": group }, "versions": versions }),
                        );
                    } else {
                        merge_crd_group_versions_aggregated(&mut groups, &group, versions);
                    }
                }
            }

            // Merge aggregated (APIService-backed) groups. The kube-aggregator
            // inlines each backend's resources into the aggregated-discovery
            // document. We list APIService objects from storage to discover
            // registered groups (proxy resource fetching requires the full
            // ApiServerState which is not available in this crate).
            let (registered, registered_priorities) =
                list_registered_apiservices(storage.as_ref()).await;
            services = registered_priorities;
            for (name, versions) in registered {
                if name.is_empty() {
                    continue;
                }
                // `calculateAPIGroupsLocked` (aggregated/handler.go) merges
                // per group version and `AggregatorSource` wins, so a proxied
                // version joins a served group or replaces its version there.
                // Local APIServices are not tracked by the aggregator
                // (handler_discovery.go `AddAPIService`): their group versions
                // come from the built-in and CRD sources.
                let versions: Vec<serde_json::Value> = versions
                    .iter()
                    .filter(|version| {
                        services
                            .get(&(name.clone(), (*version).clone()))
                            .is_some_and(|s| s.remote)
                    })
                    // The resources come from the backend, which only the
                    // api-server can reach: `Stale` with no resources until
                    // it fills them in (`syncAPIService`).
                    .map(|version| {
                        serde_json::json!({
                            "version": version,
                            "resources": [],
                            "freshness": "Stale",
                        })
                    })
                    .collect();
                if versions.is_empty() {
                    continue;
                }
                if seen_groups.contains(&name) {
                    replace_group_versions(&mut groups, &name, versions);
                } else {
                    seen_groups.insert(name.clone());
                    groups.push(serde_json::json!({
                        "metadata": { "name": name },
                        "versions": versions,
                    }));
                }
            }
        }
        sort_aggregated_groups(&mut groups, &services, &custom);

        let discovery = serde_json::json!({
            "kind": "APIGroupDiscoveryList",
            "apiVersion": format!("apidiscovery.k8s.io/{}", disc_version),
            "metadata": {},
            "items": groups
        });
        let ct = format!(
            "application/json;g=apidiscovery.k8s.io;v={};as=APIGroupDiscoveryList",
            disc_version
        );
        return serve_aggregated_discovery(&headers, &discovery, ct);
    }

    let mut groups = vec![
        // apps API group
        APIGroup {
            name: "apps".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "apps/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "apps/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // batch API group
        APIGroup {
            name: "batch".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "batch/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "batch/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // networking.k8s.io API group
        APIGroup {
            name: "networking.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "networking.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "networking.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // rbac.authorization.k8s.io API group
        APIGroup {
            name: "rbac.authorization.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "rbac.authorization.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "rbac.authorization.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // storage.k8s.io API group
        APIGroup {
            name: "storage.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "storage.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "storage.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // scheduling.k8s.io API group
        APIGroup {
            name: "scheduling.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "scheduling.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "scheduling.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // apiextensions.k8s.io API group
        APIGroup {
            name: "apiextensions.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "apiextensions.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "apiextensions.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // admissionregistration.k8s.io API group
        APIGroup {
            name: "admissionregistration.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "admissionregistration.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "admissionregistration.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // coordination.k8s.io API group
        APIGroup {
            name: "coordination.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "coordination.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "coordination.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // flowcontrol.apiserver.k8s.io API group
        APIGroup {
            name: "flowcontrol.apiserver.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "flowcontrol.apiserver.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "flowcontrol.apiserver.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // certificates.k8s.io API group
        APIGroup {
            name: "certificates.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "certificates.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "certificates.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // discovery.k8s.io API group
        APIGroup {
            name: "discovery.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "discovery.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "discovery.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // node.k8s.io API group
        APIGroup {
            name: "node.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "node.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "node.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // authentication.k8s.io API group
        APIGroup {
            name: "authentication.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "authentication.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "authentication.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // authorization.k8s.io API group
        APIGroup {
            name: "authorization.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "authorization.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "authorization.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // autoscaling API group
        APIGroup {
            name: "autoscaling".to_string(),
            versions: vec![
                // Priority order, pkg/apis/autoscaling/install/install.go:43.
                GroupVersionForDiscovery {
                    group_version: "autoscaling/v2".to_string(),
                    version: "v2".to_string(),
                },
                GroupVersionForDiscovery {
                    group_version: "autoscaling/v1".to_string(),
                    version: "v1".to_string(),
                },
            ],
            preferred_version: GroupVersionForDiscovery {
                group_version: "autoscaling/v2".to_string(),
                version: "v2".to_string(),
            },
        },
        // policy API group
        APIGroup {
            name: "policy".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "policy/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "policy/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // resource.k8s.io API group
        APIGroup {
            name: "resource.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "resource.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "resource.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // events.k8s.io API group
        APIGroup {
            name: "events.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "events.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "events.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
        // apiregistration.k8s.io API group
        APIGroup {
            name: "apiregistration.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "apiregistration.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "apiregistration.k8s.io/v1".to_string(),
                version: "v1".to_string(),
            },
        },
    ];

    // storagemigration.k8s.io is served (v1beta1 only) under the
    // StorageVersionMigrator gate (storage_storagemigration.go:54-70).
    if storagemigration_v1beta1_served() {
        groups.push(APIGroup {
            name: "storagemigration.k8s.io".to_string(),
            versions: vec![GroupVersionForDiscovery {
                group_version: "storagemigration.k8s.io/v1beta1".to_string(),
                version: "v1beta1".to_string(),
            }],
            preferred_version: GroupVersionForDiscovery {
                group_version: "storagemigration.k8s.io/v1beta1".to_string(),
                version: "v1beta1".to_string(),
            },
        });
    }

    // The alpha version also needs `--runtime-config`, which
    // `get_api_group_names` applies along with the gate.
    if get_api_group_names().contains(&("internal.apiserver.k8s.io", "v1alpha1")) {
        let version = GroupVersionForDiscovery {
            group_version: "internal.apiserver.k8s.io/v1alpha1".to_string(),
            version: "v1alpha1".to_string(),
        };
        groups.push(APIGroup {
            name: "internal.apiserver.k8s.io".to_string(),
            versions: vec![version.clone()],
            preferred_version: version,
        });
    }

    // certificates.k8s.io/v1beta1 is served under the ClusterTrustBundle gate.
    if group_v1beta1_served("certificates.k8s.io") {
        if let Some(group) = groups.iter_mut().find(|g| g.name == "certificates.k8s.io") {
            group.versions.push(GroupVersionForDiscovery {
                group_version: "certificates.k8s.io/v1beta1".to_string(),
                version: "v1beta1".to_string(),
            });
            // v1alpha1 follows v1beta1 (priority order, aggregator.go:317-352).
            if group_v1alpha1_served("certificates.k8s.io") {
                group.versions.push(GroupVersionForDiscovery {
                    group_version: "certificates.k8s.io/v1alpha1".to_string(),
                    version: "v1alpha1".to_string(),
                });
            }
        }
    }

    // admissionregistration.k8s.io/v1beta1 is served under the
    // MutatingAdmissionPolicy gate (storage_apiserver.go:187-205).
    if group_v1beta1_served("admissionregistration.k8s.io") {
        if let Some(group) = groups
            .iter_mut()
            .find(|g| g.name == "admissionregistration.k8s.io")
        {
            group.versions.push(GroupVersionForDiscovery {
                group_version: "admissionregistration.k8s.io/v1beta1".to_string(),
                version: "v1beta1".to_string(),
            });
        }
    }

    // networking.k8s.io/v1beta1 is served when `--runtime-config` enables it.
    if group_v1beta1_served("networking.k8s.io") {
        if let Some(group) = groups.iter_mut().find(|g| g.name == "networking.k8s.io") {
            group.versions.push(GroupVersionForDiscovery {
                group_version: "networking.k8s.io/v1beta1".to_string(),
                version: "v1beta1".to_string(),
            });
        }
    }

    // resource.k8s.io/v1alpha3 is served under the DRADeviceTaintRules gate.
    if resource_v1alpha3_served() {
        if let Some(group) = groups.iter_mut().find(|g| g.name == "resource.k8s.io") {
            group.versions.push(GroupVersionForDiscovery {
                group_version: "resource.k8s.io/v1alpha3".to_string(),
                version: "v1alpha3".to_string(),
            });
        }
    }

    // Dynamically add CRD groups to the non-aggregated discovery response.
    // kubectl uses this to find resources by GVK. Without CRD groups here,
    // kubectl create/explain fails with "no matches for kind".
    // K8s ref: apiextensions-apiserver registers CRD API groups dynamically.
    let mut custom_groups = std::collections::HashSet::<String>::new();
    if let Some(ref storage) = storage {
        use kubernetes_rs_storage::Storage;
        let crd_prefix = kubernetes_rs_storage::build_prefix("customresourcedefinitions", None);
        if let Ok(crds) = storage.list::<serde_json::Value>(&crd_prefix).await {
            // One APIGroup per group, built from the served versions of
            // every Established CRD in it, de-duplicated by version
            // (customresource_discovery_controller.go:105-135
            // `versionsForDiscoveryMap`).
            let mut group_order: Vec<String> = Vec::new();
            let mut group_versions: std::collections::HashMap<
                String,
                Vec<GroupVersionForDiscovery>,
            > = std::collections::HashMap::new();
            for crd in crds.iter().filter(|c| crd_established(c)) {
                let group = crd.pointer("/spec/group").and_then(|v| v.as_str());
                let versions_arr = crd.pointer("/spec/versions").and_then(|v| v.as_array());
                if let (Some(group), Some(versions_arr)) = (group, versions_arr) {
                    for ver in versions_arr {
                        let ver_name = ver.get("name").and_then(|v| v.as_str()).unwrap_or("v1");
                        let served = ver.get("served").and_then(|v| v.as_bool()).unwrap_or(false);
                        if !served {
                            continue;
                        }
                        if !group_versions.contains_key(group) {
                            group_order.push(group.to_string());
                        }
                        let entry = group_versions.entry(group.to_string()).or_default();
                        if entry.iter().any(|v| v.version == ver_name) {
                            continue;
                        }
                        entry.push(GroupVersionForDiscovery {
                            group_version: format!("{}/{}", group, ver_name),
                            version: ver_name.to_string(),
                        });
                    }
                }
            }
            for group in group_order {
                let Some(mut gv_versions) = group_versions.remove(&group) else {
                    continue;
                };
                // sortGroupDiscoveryByKubeAwareVersion, then the first item
                // is the preferred version
                // (customresource_discovery_controller.go:225-231, 284-288).
                kube_version::sort_by_kube_aware_version_desc(&mut gv_versions, |v| {
                    v.version.as_str()
                });
                custom_groups.insert(group.clone());
                merge_crd_group_versions(&mut groups, group, gv_versions);
            }
        }
    }

    // Merge in groups registered via APIService (kube-aggregator).
    // Skip groups we already expose to avoid duplicates.
    let mut services = group_priority::ServicePriorities::new();
    if let Some(ref storage) = storage {
        let (registered, registered_priorities) =
            list_registered_apiservices(storage.as_ref()).await;
        services = registered_priorities;
        let known: std::collections::HashSet<String> =
            groups.iter().map(|g| g.name.clone()).collect();
        for (name, versions) in registered {
            if name.is_empty() || known.contains(&name) {
                continue;
            }
            let versions: Vec<GroupVersionForDiscovery> = versions
                .into_iter()
                .map(|version| GroupVersionForDiscovery {
                    group_version: format!("{name}/{version}"),
                    version,
                })
                .collect();
            let preferred_version = versions[0].clone();
            groups.push(APIGroup {
                name,
                versions,
                preferred_version,
            });
        }
    }
    // `apisHandler.ServeHTTP` (handler_apis.go): `SortedByGroupAndVersion`.
    groups.sort_by_cached_key(|g| {
        group_priority::legacy_group_key(
            &services,
            &g.name,
            g.versions.iter().map(|v| v.version.as_str()),
            custom_groups.contains(&g.name),
        )
    });

    let api_group_list = APIGroupList {
        kind: "APIGroupList".to_string(),
        api_version: "v1".to_string(),
        groups,
    };

    (StatusCode::OK, Json(api_group_list)).into_response()
}

/// One `APIGroup` per group name (`/apis` lists each group once): a CRD group
/// that a built-in group already occupies is merged
/// into that entry instead of being listed twice. Versions are de-duplicated
/// and sorted by `sortGroupDiscoveryByKubeAwareVersion`; the first is the
/// preferred version (apiextensions-apiserver
/// `customresource_discovery_controller.go:105-135` `versionsForDiscoveryMap`,
/// `:225-231`, `:284-288`). A group with no built-in entry is pushed as is.
fn merge_crd_group_versions(
    groups: &mut Vec<APIGroup>,
    name: String,
    mut crd_versions: Vec<GroupVersionForDiscovery>,
) {
    if let Some(existing) = groups.iter_mut().find(|g| g.name == name) {
        for v in crd_versions {
            if !existing.versions.iter().any(|e| e.version == v.version) {
                existing.versions.push(v);
            }
        }
        kube_version::sort_by_kube_aware_version_desc(&mut existing.versions, |v| {
            v.version.as_str()
        });
        existing.preferred_version = existing.versions[0].clone();
        return;
    }
    kube_version::sort_by_kube_aware_version_desc(&mut crd_versions, |v| v.version.as_str());
    let preferred_version = crd_versions[0].clone();
    groups.push(APIGroup {
        name,
        versions: crd_versions,
        preferred_version,
    });
}

/// Puts `versions` into the entry of the group `name`, replacing the versions
/// it already lists.
fn replace_group_versions(
    groups: &mut [serde_json::Value],
    name: &str,
    versions: Vec<serde_json::Value>,
) {
    let Some(existing) = groups
        .iter_mut()
        .find(|g| g["metadata"]["name"].as_str() == Some(name))
        .and_then(|g| g["versions"].as_array_mut())
    else {
        return;
    };
    for version in versions {
        match existing
            .iter_mut()
            .find(|e| e["version"] == version["version"])
        {
            Some(e) => *e = version,
            None => existing.push(version),
        }
    }
}

/// The aggregated-discovery (`APIGroupDiscoveryList`) counterpart of
/// [`merge_crd_group_versions`]: the CRD versions are merged into the group's
/// existing entry; a version present on both sides gets the union of the
/// resources (by resource name) and the versions are re-sorted by kube-aware
/// version, highest first.
fn merge_crd_group_versions_aggregated(
    groups: &mut [serde_json::Value],
    name: &str,
    crd_versions: Vec<serde_json::Value>,
) {
    let Some(group) = groups
        .iter_mut()
        .find(|g| g.pointer("/metadata/name").and_then(|v| v.as_str()) == Some(name))
    else {
        return;
    };
    let Some(existing) = group.get_mut("versions").and_then(|v| v.as_array_mut()) else {
        return;
    };
    for cv in crd_versions {
        let ver = cv["version"].as_str().unwrap_or("").to_string();
        match existing
            .iter_mut()
            .find(|e| e["version"].as_str() == Some(ver.as_str()))
        {
            Some(e) => {
                let have: Vec<String> = e["resources"]
                    .as_array()
                    .map(|rs| {
                        rs.iter()
                            .filter_map(|r| r["resource"].as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                if let (Some(dst), Some(src)) = (
                    e.get_mut("resources").and_then(|r| r.as_array_mut()),
                    cv["resources"].as_array(),
                ) {
                    for r in src {
                        if !r["resource"]
                            .as_str()
                            .is_some_and(|n| have.iter().any(|h| h == n))
                        {
                            dst.push(r.clone());
                        }
                    }
                }
            }
            None => existing.push(cv),
        }
    }
    kube_version::sort_by_kube_aware_version_desc(existing, |v| {
        v["version"].as_str().unwrap_or("")
    });
}

/// The served versions of every Established CRD in `group`, de-duplicated.
async fn crd_served_versions(
    storage: &kubernetes_rs_storage::StorageBackend,
    group: &str,
) -> Vec<GroupVersionForDiscovery> {
    use kubernetes_rs_storage::Storage;
    let crd_prefix = kubernetes_rs_storage::build_prefix("customresourcedefinitions", None);
    let mut versions: Vec<GroupVersionForDiscovery> = Vec::new();
    let Ok(crds) = storage.list::<serde_json::Value>(&crd_prefix).await else {
        return versions;
    };
    for crd in crds.iter().filter(|c| crd_established(c)) {
        if crd.pointer("/spec/group").and_then(|v| v.as_str()) != Some(group) {
            continue;
        }
        for ver in crd
            .pointer("/spec/versions")
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
        {
            if !ver.get("served").and_then(|v| v.as_bool()).unwrap_or(false) {
                continue;
            }
            if let Some(n) = ver.get("name").and_then(|v| v.as_str()) {
                if !versions.iter().any(|v| v.version == n) {
                    versions.push(GroupVersionForDiscovery {
                        group_version: format!("{group}/{n}"),
                        version: n.to_string(),
                    });
                }
            }
        }
    }
    versions
}

/// Whether `networking.k8s.io/v1beta1` is served: `ipaddresses` and
/// `servicecidrs` (+ `/status`), installed by `v1beta1Storage`
/// (pkg/registry/networking/rest/storage_settings.go:110-134) only while
/// `--runtime-config` enables the version, which is off by default
/// (`betaAPIGroupVersionsDisabledByDefault`, pkg/controlplane/instance.go).
/// So, unlike [`runtime_config_serves_version`], no installed config means off.
fn networking_v1beta1_served() -> bool {
    runtime_config().is_some() && runtime_config_serves_version("networking.k8s.io", "v1beta1")
}

/// Whether `certificates.k8s.io/v1beta1` is served: its resources,
/// `clustertrustbundles` and `podcertificaterequests`, are installed only
/// under the `ClusterTrustBundle` / `PodCertificateRequest` feature gates
/// (pkg/registry/certificates/rest/storage_certificates.go:91-117), and
/// upstream drops a group version that has no storage.
fn certificates_v1beta1_served() -> bool {
    use kubernetes_rs_common::feature_gates::{enabled, Feature};
    enabled(Feature::ClusterTrustBundle) || enabled(Feature::PodCertificateRequest)
}

/// Whether `certificates.k8s.io/v1alpha1` is served: its only resource,
/// `clustertrustbundles`, is installed by `v1alpha1Storage` under the
/// `ClusterTrustBundle` gate
/// (pkg/registry/certificates/rest/storage_certificates.go:122-138), and
/// upstream drops a group version that has no storage. Upstream also needs the
/// alpha version enabled through `--runtime-config`
/// (`alphaAPIGroupVersionsDisabledByDefault`, pkg/controlplane/instance.go);
/// kubernetes-rs has no `--runtime-config`, so the gate stands in for both, as it
/// does for v1beta1.
fn certificates_v1alpha1_served() -> bool {
    kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ClusterTrustBundle,
    )
}

/// Whether `group` also serves a `v1alpha1` next to its v1beta1.
fn group_v1alpha1_served(group: &str) -> bool {
    group == "certificates.k8s.io"
        && certificates_v1alpha1_served()
        && served_at_emulation_version(group, "v1alpha1")
}

/// Whether `admissionregistration.k8s.io/v1beta1` is served: its resources,
/// `mutatingadmissionpolicies` and `mutatingadmissionpolicybindings`, are
/// installed only while the version is enabled, i.e. under the
/// `MutatingAdmissionPolicy` gate (pkg/registry/admissionregistration/rest/
/// storage_apiserver.go:187-205), and upstream drops a group version that has
/// no storage.
fn admissionregistration_v1beta1_served() -> bool {
    kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::MutatingAdmissionPolicy,
    )
}

/// Whether `resource.k8s.io/v1alpha3` is served: its only resource,
/// `devicetaintrules` (+ `/status`), is installed only while the
/// `DRADeviceTaintRules` gate is on (pkg/registry/resource/rest/
/// storage_resource.go:117-130 `v1alpha3Storage`, `ResourceEnabled`), and
/// upstream drops a group version that has no storage.
fn resource_v1alpha3_served() -> bool {
    kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::DRADeviceTaintRules,
    )
}

/// Whether `group` also serves a `v1alpha3` next to its preferred version.
fn group_v1alpha3_served(group: &str) -> bool {
    match group {
        "resource.k8s.io" => resource_v1alpha3_served(),
        _ => false,
    }
}

/// The gate half of serving `internal.apiserver.k8s.io/v1alpha1`: its only
/// resource, `storageversions` (+ `/status`), is installed under the
/// `StorageVersionAPI` gate. Upstream also needs the alpha version enabled
/// through `--runtime-config` (`v1alpha1Storage`, `ResourceEnabled`,
/// pkg/registry/apiserverinternal/rest/storage.go), which
/// [`get_api_group_names`] applies; it cannot be checked here, as
/// [`config_serves_version`] reads the resource list this guards.
fn internal_apiserver_v1alpha1_gate() -> bool {
    kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::StorageVersionAPI,
    )
}

/// Whether `storagemigration.k8s.io/v1beta1` is served: its only resource,
/// `storageversionmigrations` (+ `/status`), is installed only while the
/// `StorageVersionMigrator` gate is on (pkg/registry/storagemigration/rest/
/// storage_storagemigration.go:54-70 `v1beta1Storage`), and upstream drops a
/// group version that has no storage (`len(storageMap) > 0`, :41-43).
fn storagemigration_v1beta1_served() -> bool {
    kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::StorageVersionMigrator,
    )
}

/// Whether `group` also serves a `v1beta1` next to its preferred version.
fn group_v1beta1_served(group: &str) -> bool {
    group_v1beta1_gate(group) && served_at_emulation_version(group, "v1beta1")
}

/// The built-in `(version -> resources)` of `group` that a server at the
/// emulation version serves. Upstream runs `RemoveUnavailableKinds`
/// (deleted_kinds.go) over each `APIGroupInfo` at install time with the
/// evaluator built from `EffectiveVersion.EmulationVersion()` (see
/// [`deleted_kinds`]); the lifecycle of each kind is `APILifecycleIntroduced`
/// from the scheme table. `None` when nothing is filtered, which is always the
/// case at the binary version, as no kind is introduced after it.
fn emulation_served_resources(group: &str) -> Option<deleted_kinds::VersionedResources> {
    emulation_served_resources_at(
        group,
        kubernetes_rs_common::feature_gates::emulation_version(),
    )
}

fn emulation_served_resources_at(
    group: &str,
    emulation: kubernetes_rs_common::feature_gates::Version,
) -> Option<deleted_kinds::VersionedResources> {
    try_emulation_served_resources_at(
        group,
        emulation,
        runtime_config()
            .as_deref()
            .map(|c| c as &dyn deleted_kinds::ResourceConfig),
    )
    .ok()
    .flatten()
}

static RUNTIME_CONFIG: std::sync::RwLock<Option<std::sync::Arc<resource_config::ResourceConfig>>> =
    std::sync::RwLock::new(None);

/// Install the merged `--runtime-config` (`c.MergedResourceConfig`,
/// api_enablement.go `ApplyTo`), which the resource-expiration evaluator reads
/// through `APIResourceConfigSource`. Unset means no runtime-config rules, as
/// before.
pub fn set_runtime_config(config: Option<resource_config::ResourceConfig>) {
    *RUNTIME_CONFIG.write().unwrap_or_else(|e| e.into_inner()) = config.map(std::sync::Arc::new);
    RUNTIME_CONFIG_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Release);
}

/// Bumped by every [`set_runtime_config`]. A document derived from the
/// runtime-config (the filtered `/openapi/v3` documents) is cached under this
/// number so that it is rebuilt when the configuration is replaced.
pub fn runtime_config_generation() -> u64 {
    RUNTIME_CONFIG_GENERATION.load(std::sync::atomic::Ordering::Acquire)
}

static RUNTIME_CONFIG_GENERATION: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// `APIResourceConfigSource` gate for `group/version`: each `NewRESTStorage`
/// installs a version only when its storage map is not empty
/// (`len(storageMap) > 0`), so it is served while one of its resources is
/// enabled. `true` when no `--runtime-config` was given.
pub fn runtime_config_serves_version(group: &str, version: &str) -> bool {
    runtime_config().is_none_or(|c| config_serves_version(&c, group, version))
}

fn config_serves_version(c: &resource_config::ResourceConfig, group: &str, version: &str) -> bool {
    // Only a setting for one of its resources can differ from the version's
    // own, and listing the resources is not free.
    let has_resource_setting = c
        .resource_configs
        .keys()
        .chain(c.explicit_resource_configs.keys())
        .any(|r| r.0 == group && r.1 == version);
    if !has_resource_setting {
        return c.serves_any_of_version(group, version);
    }
    let resources = get_aggregated_resources_for_group_unfiltered(group, version);
    if resources.is_empty() {
        return c.serves_any_of_version(group, version);
    }
    resources
        .iter()
        .filter_map(|r| r["resource"].as_str())
        .any(|r| !c.resource_disabled(group, version, r))
}

/// Per-resource gate (`apiResourceConfigSource.ResourceEnabled` in each
/// `RESTStorageProvider.NewRESTStorage`). `resource` is the plural name with
/// any subresource suffix already stripped.
pub fn runtime_config_serves_resource(group: &str, version: &str, resource: &str) -> bool {
    runtime_config().is_none_or(|c| !c.resource_disabled(group, version, resource))
}

/// `(group, version)` of a per-version discovery path: `/api/<v>` or
/// `/apis/<group>/<v>` (trailing slash allowed), the paths served by the
/// `APIResourceList` handlers.
pub fn resource_list_path_gv(path: &str) -> Option<(&str, &str)> {
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    match segs.as_slice() {
        ["api", v] => Some(("", *v)),
        ["apis", g, v] => Some((*g, *v)),
        _ => None,
    }
}

/// Drop the entries of a per-version `APIResourceList` that `--runtime-config`
/// disables. Upstream never installs a disabled resource
/// (`apiResourceConfigSource.ResourceEnabled` in each `NewRESTStorage`), so
/// `APIGroupVersion.InstallREST` never lists it; subresources (`pods/log`) follow
/// their parent. Returns `true` when the document changed.
pub fn filter_resource_list(group: &str, version: &str, list: &mut serde_json::Value) -> bool {
    match runtime_config() {
        Some(config) => filter_resource_list_with(&config, group, version, list),
        None => false,
    }
}

fn filter_resource_list_with(
    config: &resource_config::ResourceConfig,
    group: &str,
    version: &str,
    list: &mut serde_json::Value,
) -> bool {
    let Some(resources) = list.get_mut("resources").and_then(|r| r.as_array_mut()) else {
        return false;
    };
    let before = resources.len();
    resources.retain(|r| {
        r["name"].as_str().is_none_or(|n| {
            let parent = n.split('/').next().unwrap_or(n);
            !config.resource_disabled(group, version, parent)
        })
    });
    resources.len() != before
}

/// [`retain_openapi_paths`] for what `--runtime-config` disables: upstream
/// builds the spec from the installed web services only, so a disabled version
/// or resource has no path and no definition. `serves` decides per path; the
/// api-server passes its `NewRequestInfo` based gate, since resource
/// extraction lives with `RequestInfo`.
pub fn filter_openapi_paths(doc: &mut serde_json::Value, serves: impl Fn(&str) -> bool) {
    if runtime_config().is_none() {
        return;
    }
    retain_openapi_paths(doc, serves);
}

/// Drop the unserved `paths` of an OpenAPI document (v2 or a v3 group-version
/// document) and the definitions only they refer to: kube-openapi builds
/// definitions from the types of the routes it is given
/// (`pkg/builder/openapi.go` `buildPaths`, `buildDefinitionForType`).
pub fn retain_openapi_paths(doc: &mut serde_json::Value, serves: impl Fn(&str) -> bool) {
    let Some(paths) = doc.get_mut("paths").and_then(|p| p.as_object_mut()) else {
        return;
    };
    let mut dropped = Vec::new();
    paths.retain(|path, item| {
        let keep = serves(path);
        if !keep {
            dropped.push(item.take());
        }
        keep
    });
    if dropped.is_empty() {
        return;
    }
    let (pointer, prefix) = if doc.get("definitions").is_some() {
        ("/definitions", "#/definitions/")
    } else {
        ("/components/schemas", "#/components/schemas/")
    };
    let Some(definitions) = doc.pointer(pointer).and_then(|d| d.as_object()) else {
        return;
    };
    let orphaned = {
        let was_used = referenced_definitions(dropped.iter(), definitions, prefix);
        // Whatever the dropped paths did not use stays, with all it refers to.
        let kept = definitions
            .iter()
            .filter(|(name, _)| !was_used.contains(name.as_str()));
        let kept_names = kept.clone().map(|(name, _)| name.as_str());
        let mut needed = referenced_definitions(
            doc.get("paths").into_iter().chain(kept.map(|(_, def)| def)),
            definitions,
            prefix,
        );
        needed.extend(kept_names);
        was_used
            .difference(&needed)
            .map(|name| name.to_string())
            .collect::<Vec<_>>()
    };
    if let Some(definitions) = doc.pointer_mut(pointer).and_then(|d| d.as_object_mut()) {
        for name in orphaned {
            definitions.remove(&name);
        }
    }
}

/// The definitions `roots` refer to, directly or through other definitions.
fn referenced_definitions<'a>(
    roots: impl Iterator<Item = &'a serde_json::Value>,
    definitions: &'a serde_json::Map<String, serde_json::Value>,
    prefix: &str,
) -> std::collections::HashSet<&'a str> {
    let mut seen = std::collections::HashSet::new();
    let mut pending: Vec<&serde_json::Value> = roots.collect();
    while let Some(value) = pending.pop() {
        match value {
            serde_json::Value::Array(items) => pending.extend(items),
            serde_json::Value::Object(fields) => {
                let name = fields
                    .get("$ref")
                    .and_then(|r| r.as_str())
                    .and_then(|r| r.strip_prefix(prefix));
                if let Some((name, def)) = name.and_then(|n| definitions.get_key_value(n)) {
                    if seen.insert(name.as_str()) {
                        pending.push(def);
                    }
                }
                pending.extend(fields.values());
            }
            _ => {}
        }
    }
    seen
}

#[cfg(test)]
mod runtime_config_gate_tests {
    use super::*;

    #[test]
    fn list_filter_drops_disabled_resources_and_their_subresources() {
        let mut c = resource_config::ResourceConfig::new();
        let gv = |g: &str, v: &str| (g.to_string(), v.to_string());
        c.enable_versions(&[gv("apps", "v1")]);
        c.disable_resources(&[("apps".into(), "v1".into(), "daemonsets".into())]);
        let mut list = serde_json::json!({"resources": [
            {"name": "deployments"}, {"name": "daemonsets"}, {"name": "daemonsets/status"},
            {"name": "deployments/scale"}]});
        assert!(filter_resource_list_with(&c, "apps", "v1", &mut list));
        let names: Vec<&str> = list["resources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["deployments", "deployments/scale"]);
        assert!(!filter_resource_list_with(&c, "apps", "v1", &mut list));
    }

    /// `len(storageMap) > 0` (each `NewRESTStorage`): a version whose
    /// resources are all disabled one by one is not installed.
    #[test]
    fn version_goes_with_its_last_resource() {
        let mut c = resource_config::ResourceConfig::new();
        let gv = |v: &str| ("apps".to_string(), v.to_string());
        c.enable_versions(&[gv("v1")]);
        let resources = [
            "controllerrevisions",
            "daemonsets",
            "deployments",
            "replicasets",
            "statefulsets",
        ];
        let disabled: Vec<_> = resources
            .iter()
            .map(|r| ("apps".to_string(), "v1".to_string(), r.to_string()))
            .collect();
        c.disable_resources(&disabled[1..]);
        // Not through `set_runtime_config`: other tests read that global.
        assert!(config_serves_version(&c, "apps", "v1"));
        c.disable_resources(&disabled);
        assert!(!config_serves_version(&c, "apps", "v1"));
    }

    /// `v1beta1Storage` (pkg/registry/networking/rest/storage_settings.go) has
    /// only `ipaddresses` and `servicecidrs`, so the three other v1 resources
    /// do not keep v1beta1 installed.
    #[test]
    fn version_storage_is_that_of_the_version_not_of_the_group() {
        let mut c = resource_config::ResourceConfig::new();
        let gv = |v: &str| ("networking.k8s.io".to_string(), v.to_string());
        c.enable_versions(&[gv("v1"), gv("v1beta1")]);
        let disabled = |v: &str| {
            ["ipaddresses", "servicecidrs"].map(|r| {
                (
                    "networking.k8s.io".to_string(),
                    v.to_string(),
                    r.to_string(),
                )
            })
        };
        c.disable_resources(&disabled("v1beta1"));
        assert!(!config_serves_version(&c, "networking.k8s.io", "v1beta1"));
        c.disable_resources(&disabled("v1"));
        assert!(config_serves_version(&c, "networking.k8s.io", "v1"));
    }

    #[test]
    fn list_path_gv() {
        assert_eq!(resource_list_path_gv("/api/v1"), Some(("", "v1")));
        assert_eq!(
            resource_list_path_gv("/apis/apps/v1/"),
            Some(("apps", "v1"))
        );
        assert_eq!(resource_list_path_gv("/apis/apps/v1/deployments"), None);
        assert_eq!(resource_list_path_gv("/apis/apps"), None);
    }
}

fn runtime_config() -> Option<std::sync::Arc<resource_config::ResourceConfig>> {
    RUNTIME_CONFIG
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// `InstallAPIGroups` runs `RemoveUnavailableKinds` per group and fails server
/// start on its error (genericapiserver.go): a future API explicitly enabled in
/// `--runtime-config` without forward compatibility. This runs the same pass
/// over every built-in group at the current emulation version.
pub fn check_runtime_config_against_emulation_version() -> Result<(), String> {
    let config = runtime_config();
    let emulation = kubernetes_rs_common::feature_gates::emulation_version();
    let mut groups: Vec<&str> = raw_api_group_names().into_iter().map(|(g, _)| g).collect();
    groups.sort_unstable();
    groups.dedup();
    for group in groups {
        try_emulation_served_resources_at(
            group,
            emulation,
            config
                .as_deref()
                .map(|c| c as &dyn deleted_kinds::ResourceConfig),
        )?;
    }
    Ok(())
}

fn try_emulation_served_resources_at(
    group: &str,
    emulation: kubernetes_rs_common::feature_gates::Version,
    config: Option<&dyn deleted_kinds::ResourceConfig>,
) -> Result<Option<deleted_kinds::VersionedResources>, String> {
    use kubernetes_rs_common::resource_encoding::Scheme;
    static SCHEME: std::sync::OnceLock<Scheme> = std::sync::OnceLock::new();

    if emulation
        >= kubernetes_rs_common::compatibility::default_build_effective_version()
            .emulation_version()
    {
        return Ok(None);
    }
    let scheme = SCHEME.get_or_init(Scheme::legacy);
    let mut versions: Vec<String> = Vec::new();
    for (g, preferred) in raw_api_group_names() {
        if g == group {
            versions.push(preferred.to_string());
        }
    }
    if group_v1beta1_gate(group) {
        versions.push("v1beta1".to_string());
    }
    if group == "certificates.k8s.io" && certificates_v1alpha1_served() {
        versions.push("v1alpha1".to_string());
    }
    if group == "autoscaling" {
        versions.push("v1".to_string());
    }
    let mut resources = deleted_kinds::VersionedResources::new();
    for version in &versions {
        let mut by_name = std::collections::BTreeMap::new();
        for entry in get_aggregated_resources_for_group_unfiltered(group, version) {
            let Some(name) = entry["resource"].as_str() else {
                continue;
            };
            // An empty `responseKind.group`/`version` is the served group
            // version (`GetResourceKind`, installer.go:272-276).
            let lifecycle = |kind: &serde_json::Value| deleted_kinds::Lifecycle {
                introduced: scheme.introduced(
                    kind["group"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .unwrap_or(group),
                    kind["version"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .unwrap_or(version),
                    kind["kind"].as_str().unwrap_or(""),
                ),
                removed: None,
            };
            by_name.insert(name.to_string(), lifecycle(&entry["responseKind"]));
            for sub in entry["subresources"].as_array().into_iter().flatten() {
                if let Some(sub_name) = sub["subresource"].as_str() {
                    by_name.insert(
                        format!("{name}/{sub_name}"),
                        lifecycle(&sub["responseKind"]),
                    );
                }
            }
        }
        if !by_name.is_empty() {
            resources.insert(version.clone(), by_name);
        }
    }
    let evaluator =
        deleted_kinds::ResourceExpirationEvaluator::from_options(deleted_kinds::Options {
            current_version: Some(emulation),
            ..Default::default()
        })?;
    // The evaluator fails only for a future API explicitly enabled in
    // runtime-config (no --emulation-forward-compatible flag exists upstream).
    evaluator.remove_unintroduced_kinds(group, &versions, &mut resources, config)?;
    Ok(Some(resources))
}

/// Whether `group/version` is still served at the emulation version. A version
/// with nothing to filter (including one this crate does not list) is served.
fn served_at_emulation_version(group: &str, version: &str) -> bool {
    match emulation_served_resources(group) {
        None => true,
        Some(served) => {
            served.contains_key(version)
                || get_aggregated_resources_for_group_unfiltered(group, version).is_empty()
        }
    }
}

/// [`get_aggregated_resources_for_group_unfiltered`] without the resources
/// (and subresources) introduced after the emulation version.
fn get_aggregated_resources_for_group_uncategorized(
    group: &str,
    version: &str,
) -> Vec<serde_json::Value> {
    resources_at_emulation_version(
        group,
        version,
        kubernetes_rs_common::feature_gates::emulation_version(),
    )
}

fn resources_at_emulation_version(
    group: &str,
    version: &str,
    emulation: kubernetes_rs_common::feature_gates::Version,
) -> Vec<serde_json::Value> {
    let mut entries = resources_at_emulation_version_unconfigured(group, version, emulation);
    // `--runtime-config`: drop disabled resources from the aggregated lists.
    entries.retain(|e| {
        e["resource"]
            .as_str()
            .is_none_or(|n| runtime_config_serves_resource(group, version, n))
    });
    entries
}

fn resources_at_emulation_version_unconfigured(
    group: &str,
    version: &str,
    emulation: kubernetes_rs_common::feature_gates::Version,
) -> Vec<serde_json::Value> {
    let mut entries = get_aggregated_resources_for_group_unfiltered(group, version);
    let Some(served) = emulation_served_resources_at(group, emulation) else {
        return entries;
    };
    let Some(names) = served.get(version) else {
        return if entries.is_empty() {
            entries
        } else {
            Vec::new()
        };
    };
    entries.retain(|e| {
        e["resource"]
            .as_str()
            .is_some_and(|n| names.contains_key(n))
    });
    for e in entries.iter_mut() {
        let Some(name) = e["resource"].as_str().map(str::to_string) else {
            continue;
        };
        if let Some(subs) = e["subresources"].as_array_mut() {
            subs.retain(|s| {
                s["subresource"]
                    .as_str()
                    .is_some_and(|sub| names.contains_key(&format!("{name}/{sub}")))
            });
        }
    }
    entries
}

/// The gate half of [`group_v1beta1_served`].
fn group_v1beta1_gate(group: &str) -> bool {
    match group {
        "certificates.k8s.io" => certificates_v1beta1_served(),
        "admissionregistration.k8s.io" => admissionregistration_v1beta1_served(),
        "networking.k8s.io" => networking_v1beta1_served(),
        _ => false,
    }
}

/// Helper to get all API group names and their preferred versions
fn get_api_group_names() -> Vec<(&'static str, &'static str)> {
    raw_api_group_names()
        .into_iter()
        .filter(|(group, version)| served_at_emulation_version(group, version))
        .filter(|(group, version)| runtime_config_serves_version(group, version))
        .collect()
}

/// [`get_api_group_names`] before the emulation version filter.
fn raw_api_group_names() -> Vec<(&'static str, &'static str)> {
    let mut groups = vec![
        ("apps", "v1"),
        ("batch", "v1"),
        ("networking.k8s.io", "v1"),
        ("rbac.authorization.k8s.io", "v1"),
        ("storage.k8s.io", "v1"),
        ("scheduling.k8s.io", "v1"),
        ("apiextensions.k8s.io", "v1"),
        ("admissionregistration.k8s.io", "v1"),
        ("coordination.k8s.io", "v1"),
        ("flowcontrol.apiserver.k8s.io", "v1"),
        ("certificates.k8s.io", "v1"),
        ("discovery.k8s.io", "v1"),
        ("node.k8s.io", "v1"),
        ("authentication.k8s.io", "v1"),
        ("authorization.k8s.io", "v1"),
        ("autoscaling", "v2"),
        ("policy", "v1"),
        ("resource.k8s.io", "v1"),
        ("events.k8s.io", "v1"),
        ("apiregistration.k8s.io", "v1"),
    ];
    // storagemigration.k8s.io has only v1beta1, served under the
    // StorageVersionMigrator gate: with the gate off its version has no
    // storage and upstream drops the whole group.
    if storagemigration_v1beta1_served() {
        groups.push(("storagemigration.k8s.io", "v1beta1"));
    }
    if internal_apiserver_v1alpha1_gate() {
        groups.push(("internal.apiserver.k8s.io", "v1alpha1"));
    }
    groups
}

/// The delegate's `ListedPaths` for autoregistration (aggregator.go:354-387
/// `apiServicesToRegister` input): `/api/v1` plus `/apis/<group>/<version>`
/// for every group-version this server serves.
pub fn delegate_listed_paths() -> Vec<String> {
    let mut paths = vec!["/api/v1".to_string()];
    for (group, version) in get_api_group_names() {
        paths.push(format!("/apis/{group}/{version}"));
        if group_v1beta1_served(group) {
            paths.push(format!("/apis/{group}/v1beta1"));
        }
        if group_v1alpha1_served(group) {
            paths.push(format!("/apis/{group}/v1alpha1"));
        }
        if group_v1alpha3_served(group) {
            paths.push(format!("/apis/{group}/v1alpha3"));
        }
        if group == "autoscaling" {
            paths.push("/apis/autoscaling/v1".to_string());
        }
    }
    paths
}

/// The resource a built-in kind is served as at `group/version`: a port of
/// `discoveryResourceResolver.Resolve`
/// (pkg/registry/admissionregistration/resolver/resolver.go:36-60) over the
/// discovery documents this crate serves. The kind must match, subresources
/// (a `/` in the name) are skipped, and a group or version that is not served
/// resolves to nothing (upstream's `NoKindMatchError`).
pub fn resolve_kind_to_resource(group: &str, version: &str, kind: &str) -> Option<String> {
    let served = match (group, version) {
        ("", "v1") | ("autoscaling", "v1") => true,
        ("certificates.k8s.io", "v1beta1")
        | ("admissionregistration.k8s.io", "v1beta1")
        | ("networking.k8s.io", "v1beta1") => group_v1beta1_served(group),
        ("certificates.k8s.io", "v1alpha1") => group_v1alpha1_served(group),
        ("resource.k8s.io", "v1alpha3") => resource_v1alpha3_served(),
        ("storagemigration.k8s.io", "v1beta1") => storagemigration_v1beta1_served(),
        _ => get_api_group_names()
            .iter()
            .any(|(g, v)| *g == group && *v == version),
    };
    if !served {
        return None;
    }
    get_aggregated_resources_for_group_uncategorized(group, version)
        .iter()
        .find(|r| {
            r["responseKind"]["kind"].as_str() == Some(kind)
                && r["resource"].as_str().is_some_and(|n| !n.contains('/'))
        })
        .and_then(|r| r["resource"].as_str().map(str::to_string))
}

/// [`resolve_kind_to_resource`] plus whether the resource is namespaced (the
/// `RESTMapping.Scope` the VAP param informer needs,
/// policy/generic/policy_source.go `ParamScope`).
pub fn resolve_kind_to_resource_scoped(
    group: &str,
    version: &str,
    kind: &str,
) -> Option<(String, bool)> {
    let resource = resolve_kind_to_resource(group, version, kind)?;
    // No scope in the discovery entry is a failed resolution (a RESTMapping
    // always carries a scope), never a guessed namespaced.
    let scope = get_aggregated_resources_for_group_uncategorized(group, version)
        .iter()
        .find(|r| r["resource"].as_str() == Some(resource.as_str()))
        .and_then(|r| r["scope"].as_str().map(str::to_string))?;
    Some((resource, scope == "Namespaced"))
}

/// One `RegisterKindFor` call (installer.go:1127) for a built-in resource or
/// subresource this server serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredKind {
    pub group: String,
    pub version: String,
    pub resource: String,
    /// `""` for the main resource.
    pub subresource: String,
    /// The `fqKindToRegister`.
    pub kind_group: String,
    pub kind_version: String,
    pub kind: String,
}

/// Every built-in `resource[/subresource] -> kind` this server serves.
///
/// installer.go:1127 registers each resource and subresource it installs under
/// its group version, with the kind it serves; the aggregated discovery
/// documents this crate serves are exactly that list (resources, with their
/// subresources nested), so they are the registry's source here.
pub fn registered_kinds() -> Vec<RegisteredKind> {
    let mut group_versions: Vec<(String, String)> = vec![
        ("".to_string(), "v1".to_string()),
        ("autoscaling".to_string(), "v1".to_string()),
    ];
    for (group, version) in get_api_group_names() {
        group_versions.push((group.to_string(), version.to_string()));
        if group_v1beta1_served(group) {
            group_versions.push((group.to_string(), "v1beta1".to_string()));
        }
        if group_v1alpha1_served(group) {
            group_versions.push((group.to_string(), "v1alpha1".to_string()));
        }
        if group_v1alpha3_served(group) {
            group_versions.push((group.to_string(), "v1alpha3".to_string()));
        }
    }
    let text = |v: &serde_json::Value, k: &str| v[k].as_str().unwrap_or("").to_string();
    let mut out = Vec::new();
    for (group, version) in group_versions {
        for entry in get_aggregated_resources_for_group_uncategorized(&group, &version) {
            let resource = text(&entry, "resource");
            let mut push = |subresource: &str, kind: &serde_json::Value| {
                out.push(RegisteredKind {
                    group: group.clone(),
                    version: version.clone(),
                    resource: resource.clone(),
                    subresource: subresource.to_string(),
                    // `fqKindToRegister`: the served group version unless the
                    // storage is a `GroupVersionKindProvider` (installer.go:272-276,
                    // :1119-1124), whose `responseKind` carries its own.
                    kind_group: Some(text(kind, "group"))
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| group.clone()),
                    kind_version: Some(text(kind, "version"))
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| version.clone()),
                    kind: text(kind, "kind"),
                });
            };
            push("", &entry["responseKind"]);
            for sub in entry["subresources"].as_array().into_iter().flatten() {
                push(
                    sub["subresource"].as_str().unwrap_or(""),
                    &sub["responseKind"],
                );
            }
        }
    }
    out
}

/// Build aggregated discovery resource entries for a given API group.
/// Returns a list of resource objects in the apidiscovery.k8s.io/v2 format.
/// In v2, subresources are nested inside their parent resource's "subresources" array,
/// NOT listed as separate top-level entries with slashes in the name.
fn get_aggregated_resources_for_group(group: &str, version: &str) -> Vec<serde_json::Value> {
    let mut resources = get_aggregated_resources_for_group_uncategorized(group, version);
    for entry in resources.iter_mut() {
        let name = entry["resource"].as_str().unwrap_or("");
        let categories = resource_categories(group, name);
        if !categories.is_empty() {
            entry["categories"] = serde_json::json!(categories);
        }
    }
    resources
}

/// Storage `Categories()` per resource, as installer.go:1108-1109 reads them
/// (`rest.CategoriesProvider`) and installer.go:105 copies into the aggregated
/// `APIResourceDiscovery.Categories`. Must agree with the typed
/// `APIResource.categories` in the `get_*_resources` handlers.
fn resource_categories(group: &str, resource: &str) -> &'static [&'static str] {
    match (group, resource) {
        ("", "pods" | "services" | "replicationcontrollers") => &["all"],
        ("apps", "deployments" | "replicasets" | "statefulsets" | "daemonsets") => &["all"],
        ("batch", "jobs" | "cronjobs") => &["all"],
        ("autoscaling", "horizontalpodautoscalers") => &["all"],
        // kube-aggregator pkg/registry/apiservice/etcd/etcd.go:69-71.
        ("apiregistration.k8s.io", "apiservices") => &["api-extensions"],
        // apiextensions-apiserver pkg/registry/customresourcedefinition/etcd.go:79-81.
        ("apiextensions.k8s.io", "customresourcedefinitions") => &["api-extensions"],
        // pkg/registry/admissionregistration/{validatingwebhookconfiguration,
        // mutatingwebhookconfiguration,validatingadmissionpolicy,
        // validatingadmissionpolicybinding,mutatingadmissionpolicy,
        // mutatingadmissionpolicybinding}/storage/storage.go `Categories()`.
        (
            "admissionregistration.k8s.io",
            "validatingwebhookconfigurations"
            | "mutatingwebhookconfigurations"
            | "validatingadmissionpolicies"
            | "validatingadmissionpolicybindings"
            | "mutatingadmissionpolicies"
            | "mutatingadmissionpolicybindings",
        ) => &["api-extensions"],
        _ => &[],
    }
}

/// The `ConnectMethods()` of the proxy subresources (pkg/registry/core/pod/rest/
/// subresources.go:50, core/service/proxy.go:42, core/node/rest/proxy.go:46).
const PROXY_METHODS: &[&str] = &["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"];

/// The `ConnectMethods()` of the attach, exec and portforward subresources
/// (pkg/registry/core/pod/rest/subresources.go:89).
const UPGRADEABLE_METHODS: &[&str] = &["GET", "POST"];

/// A connecter's `ConnectMethods()` as the kube verbs discovery lists
/// (installer.go:1078-1083): each method goes through `toDiscoveryKubeVerb`
/// (installer.go:180-192), and one it has no entry for (HEAD, OPTIONS) adds no verb.
fn connect_verbs(methods: &[&str]) -> Vec<&'static str> {
    methods
        .iter()
        .filter_map(|m| match *m {
            "GET" => Some("get"),
            "POST" => Some("create"),
            "PUT" => Some("update"),
            "PATCH" => Some("patch"),
            "DELETE" => Some("delete"),
            _ => None,
        })
        .collect()
}

/// `apiResource.Verbs` is the set of kube verbs, sorted (installer.go:1099-1103).
fn sorted_verbs(verbs: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = verbs.iter().map(|s| s.to_string()).collect();
    v.sort();
    v.dedup();
    v
}

fn get_aggregated_resources_for_group_unfiltered(
    group: &str,
    version: &str,
) -> Vec<serde_json::Value> {
    // `ConvertGroupVersionIntoToDiscovery` (installer.go:98-102, :156-160) copies
    // `APIResource.Group` / `.Version` into `responseKind`, and
    // `registerResourceHandlers` only sets those for a
    // `rest.GroupVersionKindProvider` (installer.go:1119-1124); every other
    // resource has just its `Kind` (:518, :565). So `group` and `version` are
    // empty here, not the served group version. The kind is still registered
    // under the served group version (`GetResourceKind`, installer.go:272-276);
    // see [`registered_kinds`].
    //
    // Helper to build a subresource entry (nested under parent)
    let sub = |name: &str, kind: &str, verbs: &[&str]| -> serde_json::Value {
        serde_json::json!({
            "subresource": name,
            "responseKind": {
                "group": "",
                "version": "",
                "kind": kind
            },
            "verbs": sorted_verbs(verbs)
        })
    };

    // A subresource whose storage is a `rest.GroupVersionKindProvider`
    // (installer.go:1119-1124): its kind is registered under the group version
    // the provider returns, not the one it is served under. `ScaleREST`
    // (pkg/registry/{core/replicationcontroller,apps/*}/storage) returns
    // autoscaling/v1 `Scale` for every served version; `EvictionREST`
    // (pkg/registry/core/pod/storage/eviction.go:83) policy/v1 `Eviction`.
    let sub_gvk = |name: &str, kgroup: &str, kversion: &str, kind: &str, verbs: &[&str]| {
        serde_json::json!({
            "subresource": name,
            "responseKind": { "group": kgroup, "version": kversion, "kind": kind },
            "verbs": sorted_verbs(verbs)
        })
    };

    // Helper to build a top-level resource entry with optional subresources and short names
    let res_with_short = |name: &str,
                          singular: &str,
                          kind: &str,
                          namespaced: bool,
                          verbs: &[&str],
                          subresources: Vec<serde_json::Value>,
                          short_names: Option<Vec<&str>>| {
        let scope = if namespaced { "Namespaced" } else { "Cluster" };
        let mut entry = serde_json::json!({
            "resource": name,
            "responseKind": {
                "group": "",
                "version": "",
                "kind": kind
            },
            "scope": scope,
            "singularResource": singular,
            "verbs": sorted_verbs(verbs)
        });
        if !subresources.is_empty() {
            // Upstream sorts the registered paths (installer.go:208), so a
            // resource's subresources come out ordered by name.
            let mut subresources = subresources;
            subresources.sort_by(|a, b| a["subresource"].as_str().cmp(&b["subresource"].as_str()));
            entry
                .as_object_mut()
                .unwrap()
                .insert("subresources".to_string(), serde_json::json!(subresources));
        }
        if let Some(sn) = short_names {
            entry
                .as_object_mut()
                .unwrap()
                .insert("shortNames".to_string(), serde_json::json!(sn));
        }
        entry
    };

    // Wrapper that defaults to no short names (most resources)
    let res = |name: &str,
               singular: &str,
               kind: &str,
               namespaced: bool,
               verbs: &[&str],
               subresources: Vec<serde_json::Value>| {
        res_with_short(name, singular, kind, namespaced, verbs, subresources, None)
    };

    let all_verbs: &[&str] = &[
        "create",
        "delete",
        "deletecollection",
        "get",
        "list",
        "patch",
        "update",
        "watch",
    ];
    let status_verbs: &[&str] = &["get", "patch", "update"];

    // Upstream sorts the registered paths (installer.go:208), so resources come
    // out ordered by name and each resource's subresources by name.
    let mut entries = match group {
        "" => vec![
            // BindingREST (pkg/registry/core/pod/storage/storage.go): the
            // top-level `bindings` collection (create only).
            res("bindings", "binding", "Binding", true, &["create"], vec![]),
            res_with_short(
                "namespaces",
                "namespace",
                "Namespace",
                false,
                // NamespaceStorage has no DeleteCollection (pkg/registry/core/
                // namespace/storage/storage.go), so no `deletecollection`.
                &[
                    "create", "delete", "get", "list", "patch", "update", "watch",
                ],
                vec![
                    sub("status", "Namespace", status_verbs),
                    sub("finalize", "Namespace", &["update"]),
                ],
                Some(vec!["ns"]),
            ),
            res_with_short(
                "pods",
                "pod",
                "Pod",
                true,
                all_verbs,
                vec![
                    sub("status", "Pod", status_verbs),
                    sub("log", "Pod", &["get"]),
                    sub(
                        "exec",
                        "PodExecOptions",
                        &connect_verbs(UPGRADEABLE_METHODS),
                    ),
                    sub(
                        "attach",
                        "PodAttachOptions",
                        &connect_verbs(UPGRADEABLE_METHODS),
                    ),
                    sub(
                        "portforward",
                        "PodPortForwardOptions",
                        &connect_verbs(UPGRADEABLE_METHODS),
                    ),
                    sub("binding", "Binding", &["create"]),
                    sub_gvk("eviction", "policy", "v1", "Eviction", &["create"]),
                    sub("ephemeralcontainers", "Pod", &["get", "patch", "update"]),
                    // ResizeREST (pkg/registry/core/pod/storage/storage.go).
                    sub("resize", "Pod", &["get", "patch", "update"]),
                    // ProxyREST.New() is a PodProxyOptions (pkg/registry/core/pod/rest/subresources.go:53).
                    sub("proxy", "PodProxyOptions", &connect_verbs(PROXY_METHODS)),
                ],
                Some(vec!["po"]),
            ),
            res_with_short(
                "services",
                "service",
                "Service",
                true,
                all_verbs,
                vec![
                    sub("status", "Service", status_verbs),
                    // ServiceProxyOptions (pkg/registry/core/service/proxy.go:45).
                    sub(
                        "proxy",
                        "ServiceProxyOptions",
                        &connect_verbs(PROXY_METHODS),
                    ),
                ],
                Some(vec!["svc"]),
            ),
            res_with_short(
                "endpoints",
                "endpoints",
                "Endpoints",
                true,
                all_verbs,
                vec![],
                Some(vec!["ep"]),
            ),
            res_with_short(
                "nodes",
                "node",
                "Node",
                false,
                all_verbs,
                vec![
                    sub("status", "Node", status_verbs),
                    // NodeProxyOptions (pkg/registry/core/node/rest/proxy.go:49).
                    sub("proxy", "NodeProxyOptions", &connect_verbs(PROXY_METHODS)),
                ],
                Some(vec!["no"]),
            ),
            res_with_short(
                "configmaps",
                "configmap",
                "ConfigMap",
                true,
                all_verbs,
                vec![],
                Some(vec!["cm"]),
            ),
            res("secrets", "secret", "Secret", true, all_verbs, vec![]),
            res_with_short(
                "serviceaccounts",
                "serviceaccount",
                "ServiceAccount",
                true,
                all_verbs,
                // `TokenREST` is a `rest.GroupVersionKindProvider`
                // (pkg/registry/core/serviceaccount/storage/token.go:260): the
                // kind is authentication.k8s.io/v1 TokenRequest, not core/v1.
                vec![sub_gvk(
                    "token",
                    "authentication.k8s.io",
                    "v1",
                    "TokenRequest",
                    &["create"],
                )],
                Some(vec!["sa"]),
            ),
            res_with_short(
                "persistentvolumes",
                "persistentvolume",
                "PersistentVolume",
                false,
                all_verbs,
                vec![sub("status", "PersistentVolume", status_verbs)],
                Some(vec!["pv"]),
            ),
            res_with_short(
                "persistentvolumeclaims",
                "persistentvolumeclaim",
                "PersistentVolumeClaim",
                true,
                all_verbs,
                vec![sub("status", "PersistentVolumeClaim", status_verbs)],
                Some(vec!["pvc"]),
            ),
            res_with_short(
                "events",
                "event",
                "Event",
                true,
                all_verbs,
                vec![],
                Some(vec!["ev"]),
            ),
            res_with_short(
                "resourcequotas",
                "resourcequota",
                "ResourceQuota",
                true,
                all_verbs,
                vec![sub("status", "ResourceQuota", status_verbs)],
                Some(vec!["quota"]),
            ),
            res_with_short(
                "limitranges",
                "limitrange",
                "LimitRange",
                true,
                all_verbs,
                vec![],
                Some(vec!["limits"]),
            ),
            res_with_short(
                "replicationcontrollers",
                "replicationcontroller",
                "ReplicationController",
                true,
                all_verbs,
                vec![
                    sub("status", "ReplicationController", status_verbs),
                    sub_gvk("scale", "autoscaling", "v1", "Scale", status_verbs),
                ],
                Some(vec!["rc"]),
            ),
            res_with_short(
                "componentstatuses",
                "componentstatus",
                "ComponentStatus",
                false,
                &["get", "list"],
                vec![],
                // pkg/registry/core/componentstatus/rest.go:182
                Some(vec!["cs"]),
            ),
            res(
                "podtemplates",
                "podtemplate",
                "PodTemplate",
                true,
                all_verbs,
                vec![],
            ),
        ],
        // pkg/registry/admissionregistration/rest/storage_apiserver.go:187-205
        "admissionregistration.k8s.io" if version == "v1beta1" => {
            if !admissionregistration_v1beta1_served() {
                return Vec::new();
            }
            vec![
                res(
                    "mutatingadmissionpolicies",
                    "mutatingadmissionpolicy",
                    "MutatingAdmissionPolicy",
                    false,
                    all_verbs,
                    vec![],
                ),
                res(
                    "mutatingadmissionpolicybindings",
                    "mutatingadmissionpolicybinding",
                    "MutatingAdmissionPolicyBinding",
                    false,
                    all_verbs,
                    vec![],
                ),
                // v1beta1Storage (storage_apiserver.go:155-185).
                res(
                    "validatingadmissionpolicies",
                    "validatingadmissionpolicy",
                    "ValidatingAdmissionPolicy",
                    false,
                    all_verbs,
                    vec![sub("status", "ValidatingAdmissionPolicy", status_verbs)],
                ),
                res(
                    "validatingadmissionpolicybindings",
                    "validatingadmissionpolicybinding",
                    "ValidatingAdmissionPolicyBinding",
                    false,
                    all_verbs,
                    vec![],
                ),
            ]
        }
        "admissionregistration.k8s.io" => vec![
            res(
                "validatingwebhookconfigurations",
                "validatingwebhookconfiguration",
                "ValidatingWebhookConfiguration",
                false,
                all_verbs,
                vec![],
            ),
            res(
                "mutatingwebhookconfigurations",
                "mutatingwebhookconfiguration",
                "MutatingWebhookConfiguration",
                false,
                all_verbs,
                vec![],
            ),
            res(
                "validatingadmissionpolicies",
                "validatingadmissionpolicy",
                "ValidatingAdmissionPolicy",
                false,
                all_verbs,
                vec![sub("status", "ValidatingAdmissionPolicy", status_verbs)],
            ),
            res(
                "validatingadmissionpolicybindings",
                "validatingadmissionpolicybinding",
                "ValidatingAdmissionPolicyBinding",
                false,
                all_verbs,
                vec![],
            ),
        ],
        "apps" => vec![
            res_with_short(
                "deployments",
                "deployment",
                "Deployment",
                true,
                all_verbs,
                vec![
                    sub("status", "Deployment", status_verbs),
                    sub_gvk("scale", "autoscaling", "v1", "Scale", status_verbs),
                ],
                Some(vec!["deploy"]),
            ),
            res_with_short(
                "replicasets",
                "replicaset",
                "ReplicaSet",
                true,
                all_verbs,
                vec![
                    sub("status", "ReplicaSet", status_verbs),
                    sub_gvk("scale", "autoscaling", "v1", "Scale", status_verbs),
                ],
                Some(vec!["rs"]),
            ),
            res_with_short(
                "daemonsets",
                "daemonset",
                "DaemonSet",
                true,
                all_verbs,
                vec![sub("status", "DaemonSet", status_verbs)],
                Some(vec!["ds"]),
            ),
            res_with_short(
                "statefulsets",
                "statefulset",
                "StatefulSet",
                true,
                all_verbs,
                vec![
                    sub("status", "StatefulSet", status_verbs),
                    sub_gvk("scale", "autoscaling", "v1", "Scale", status_verbs),
                ],
                Some(vec!["sts"]),
            ),
            res(
                "controllerrevisions",
                "controllerrevision",
                "ControllerRevision",
                true,
                all_verbs,
                vec![],
            ),
        ],
        "batch" => vec![
            res(
                "jobs",
                "job",
                "Job",
                true,
                all_verbs,
                vec![sub("status", "Job", status_verbs)],
            ),
            res_with_short(
                "cronjobs",
                "cronjob",
                "CronJob",
                true,
                all_verbs,
                vec![sub("status", "CronJob", status_verbs)],
                Some(vec!["cj"]),
            ),
        ],
        // v1beta1Storage (storage_settings.go:110-134) is the first two
        // resources of v1.
        "networking.k8s.io" if version == "v1beta1" => {
            let mut v = get_aggregated_resources_for_group_unfiltered(group, "v1");
            v.retain(|r| matches!(r["resource"].as_str(), Some("ipaddresses" | "servicecidrs")));
            v
        }
        "networking.k8s.io" => vec![
            // pkg/registry/networking/{ipaddress,servicecidr}/storage/storage.go.
            res_with_short(
                "ipaddresses",
                "ipaddress",
                "IPAddress",
                false,
                all_verbs,
                vec![],
                Some(vec!["ip"]),
            ),
            res(
                "servicecidrs",
                "servicecidr",
                "ServiceCIDR",
                false,
                all_verbs,
                vec![sub("status", "ServiceCIDR", status_verbs)],
            ),
            res_with_short(
                "networkpolicies",
                "networkpolicy",
                "NetworkPolicy",
                true,
                all_verbs,
                vec![],
                Some(vec!["netpol"]),
            ),
            res_with_short(
                "ingresses",
                "ingress",
                "Ingress",
                true,
                all_verbs,
                vec![sub("status", "Ingress", status_verbs)],
                Some(vec!["ing"]),
            ),
            res(
                "ingressclasses",
                "ingressclass",
                "IngressClass",
                false,
                all_verbs,
                vec![],
            ),
        ],
        "rbac.authorization.k8s.io" => vec![
            res("roles", "role", "Role", true, all_verbs, vec![]),
            res(
                "rolebindings",
                "rolebinding",
                "RoleBinding",
                true,
                all_verbs,
                vec![],
            ),
            res(
                "clusterroles",
                "clusterrole",
                "ClusterRole",
                false,
                all_verbs,
                vec![],
            ),
            res(
                "clusterrolebindings",
                "clusterrolebinding",
                "ClusterRoleBinding",
                false,
                all_verbs,
                vec![],
            ),
        ],
        "storage.k8s.io" => vec![
            res_with_short(
                "volumeattributesclasses",
                "volumeattributesclass",
                "VolumeAttributesClass",
                false,
                all_verbs,
                vec![],
                Some(vec!["vac"]),
            ),
            res_with_short(
                "storageclasses",
                "storageclass",
                "StorageClass",
                false,
                all_verbs,
                vec![],
                Some(vec!["sc"]),
            ),
            res(
                "volumeattachments",
                "volumeattachment",
                "VolumeAttachment",
                false,
                all_verbs,
                vec![sub("status", "VolumeAttachment", status_verbs)],
            ),
            res("csinodes", "csinode", "CSINode", false, all_verbs, vec![]),
            res(
                "csidrivers",
                "csidriver",
                "CSIDriver",
                false,
                all_verbs,
                vec![],
            ),
            res(
                "csistoragecapacities",
                "csistoragecapacity",
                "CSIStorageCapacity",
                true,
                all_verbs,
                vec![],
            ),
        ],
        "scheduling.k8s.io" => vec![res_with_short(
            "priorityclasses",
            "priorityclass",
            "PriorityClass",
            false,
            all_verbs,
            vec![],
            Some(vec!["pc"]),
        )],
        "apiextensions.k8s.io" => vec![res_with_short(
            "customresourcedefinitions",
            "customresourcedefinition",
            "CustomResourceDefinition",
            false,
            all_verbs,
            vec![sub("status", "CustomResourceDefinition", status_verbs)],
            // apiextensions-apiserver/pkg/registry/customresourcedefinition/etcd.go:70
            Some(vec!["crd", "crds"]),
        )],
        "coordination.k8s.io" => vec![res("leases", "lease", "Lease", true, all_verbs, vec![])],
        // v1beta1 serves ClusterTrustBundle and PodCertificateRequest, each
        // under its own gate (storage_certificates.go:91-117).
        // v1alpha1 serves ClusterTrustBundle only (storage_certificates.go:122-138).
        "certificates.k8s.io" if version == "v1alpha1" => {
            if certificates_v1alpha1_served() {
                vec![res(
                    "clustertrustbundles",
                    "clustertrustbundle",
                    "ClusterTrustBundle",
                    false,
                    all_verbs,
                    vec![],
                )]
            } else {
                Vec::new()
            }
        }
        "certificates.k8s.io" if version == "v1beta1" => {
            use kubernetes_rs_common::feature_gates::{enabled, Feature};
            let mut v = Vec::new();
            if enabled(Feature::ClusterTrustBundle) {
                v.push(res(
                    "clustertrustbundles",
                    "clustertrustbundle",
                    "ClusterTrustBundle",
                    false,
                    all_verbs,
                    vec![],
                ));
            }
            if enabled(Feature::PodCertificateRequest) {
                v.push(res(
                    "podcertificaterequests",
                    "podcertificaterequest",
                    "PodCertificateRequest",
                    true,
                    all_verbs,
                    vec![sub("status", "PodCertificateRequest", status_verbs)],
                ));
            }
            v
        }
        "certificates.k8s.io" => vec![res_with_short(
            "certificatesigningrequests",
            "certificatesigningrequest",
            "CertificateSigningRequest",
            false,
            all_verbs,
            vec![
                sub("status", "CertificateSigningRequest", status_verbs),
                sub(
                    "approval",
                    "CertificateSigningRequest",
                    &["get", "patch", "update"],
                ),
            ],
            Some(vec!["csr"]),
        )],
        "discovery.k8s.io" => vec![res(
            "endpointslices",
            "endpointslice",
            "EndpointSlice",
            true,
            all_verbs,
            vec![],
        )],
        "node.k8s.io" => vec![res(
            "runtimeclasses",
            "runtimeclass",
            "RuntimeClass",
            false,
            all_verbs,
            vec![],
        )],
        "authentication.k8s.io" => vec![
            res(
                "tokenreviews",
                "tokenreview",
                "TokenReview",
                false,
                &["create"],
                vec![],
            ),
            // pkg/registry/authentication/selfsubjectreview/rest.go.
            res(
                "selfsubjectreviews",
                "selfsubjectreview",
                "SelfSubjectReview",
                false,
                &["create"],
                vec![],
            ),
        ],
        "authorization.k8s.io" => vec![
            res(
                "subjectaccessreviews",
                "subjectaccessreview",
                "SubjectAccessReview",
                false,
                &["create"],
                vec![],
            ),
            res(
                "localsubjectaccessreviews",
                "localsubjectaccessreview",
                "LocalSubjectAccessReview",
                true,
                &["create"],
                vec![],
            ),
            res(
                "selfsubjectaccessreviews",
                "selfsubjectaccessreview",
                "SelfSubjectAccessReview",
                false,
                &["create"],
                vec![],
            ),
            res(
                "selfsubjectrulesreviews",
                "selfsubjectrulesreview",
                "SelfSubjectRulesReview",
                false,
                &["create"],
                vec![],
            ),
        ],
        "autoscaling" => vec![res_with_short(
            "horizontalpodautoscalers",
            "horizontalpodautoscaler",
            "HorizontalPodAutoscaler",
            true,
            all_verbs,
            vec![sub("status", "HorizontalPodAutoscaler", status_verbs)],
            Some(vec!["hpa"]),
        )],
        "policy" => vec![res_with_short(
            "poddisruptionbudgets",
            "poddisruptionbudget",
            "PodDisruptionBudget",
            true,
            all_verbs,
            vec![sub("status", "PodDisruptionBudget", status_verbs)],
            Some(vec!["pdb"]),
        )],
        "flowcontrol.apiserver.k8s.io" => vec![
            res(
                "flowschemas",
                "flowschema",
                "FlowSchema",
                false,
                all_verbs,
                vec![sub("status", "FlowSchema", status_verbs)],
            ),
            res(
                "prioritylevelconfigurations",
                "prioritylevelconfiguration",
                "PriorityLevelConfiguration",
                false,
                all_verbs,
                vec![sub("status", "PriorityLevelConfiguration", status_verbs)],
            ),
        ],
        // pkg/registry/storagemigration/rest/storage_storagemigration.go:54-70
        // (`v1beta1Storage`): storageversionmigrations + /status,
        // cluster-scoped, only under the StorageVersionMigrator gate.
        "storagemigration.k8s.io" => {
            if !storagemigration_v1beta1_served() {
                return Vec::new();
            }
            vec![res(
                "storageversionmigrations",
                "storageversionmigration",
                "StorageVersionMigration",
                false,
                all_verbs,
                vec![sub("status", "StorageVersionMigration", status_verbs)],
            )]
        }
        // pkg/registry/apiserverinternal/rest/storage.go `v1alpha1Storage`.
        "internal.apiserver.k8s.io" => {
            if !internal_apiserver_v1alpha1_gate() {
                return Vec::new();
            }
            vec![res(
                "storageversions",
                "storageversion",
                "StorageVersion",
                false,
                all_verbs,
                vec![sub("status", "StorageVersion", status_verbs)],
            )]
        }
        "events.k8s.io" => vec![res_with_short(
            "events",
            "event",
            "Event",
            true,
            all_verbs,
            vec![],
            Some(vec!["ev"]),
        )],
        // pkg/registry/resource/rest/storage_resource.go:117-130
        // (`v1alpha3Storage`): devicetaintrules + /status, cluster-scoped.
        "resource.k8s.io" if version == "v1alpha3" => {
            if !resource_v1alpha3_served() {
                return Vec::new();
            }
            vec![res(
                "devicetaintrules",
                "devicetaintrule",
                "DeviceTaintRule",
                false,
                all_verbs,
                vec![sub("status", "DeviceTaintRule", status_verbs)],
            )]
        }
        "resource.k8s.io" => vec![
            res(
                "resourceclaims",
                "resourceclaim",
                "ResourceClaim",
                true,
                all_verbs,
                vec![sub("status", "ResourceClaim", status_verbs)],
            ),
            res(
                "resourceclaimtemplates",
                "resourceclaimtemplate",
                "ResourceClaimTemplate",
                true,
                all_verbs,
                vec![],
            ),
            res(
                "resourceslices",
                "resourceslice",
                "ResourceSlice",
                false,
                all_verbs,
                vec![],
            ),
            res(
                "deviceclasses",
                "deviceclass",
                "DeviceClass",
                false,
                all_verbs,
                vec![],
            ),
        ],
        "apiregistration.k8s.io" => vec![res(
            "apiservices",
            "apiservice",
            "APIService",
            false,
            all_verbs,
            vec![sub("status", "APIService", status_verbs)],
        )],
        _ => vec![],
    };
    entries.sort_by(|a, b| a["resource"].as_str().cmp(&b["resource"].as_str()));
    entries
}

/// GET /apis/{group}/
/// Returns the APIGroup resource for a specific API group.
///
/// Built-in groups come from the static `get_api_group_names()` table. For any
/// other group name we consult stored CustomResourceDefinitions so that a CRD's
/// group becomes discoverable here *immediately* after the CRD is created —
/// this is the trailing-slash path that client-go's RESTMapper hits while a
/// dynamic client waits for a freshly-created CRD to be served. Upstream
/// apiextensions-apiserver registers CRD API groups dynamically; we synthesize
/// the same APIGroup document on read.
pub async fn get_api_group(
    storage: Option<std::sync::Arc<kubernetes_rs_storage::StorageBackend>>,
    axum::extract::Path(group): axum::extract::Path<String>,
) -> axum::response::Response {
    use axum::response::IntoResponse;

    // Find the group in our known built-in groups first.
    let groups = get_api_group_names();
    let found = groups.iter().find(|(name, _)| *name == group.as_str());

    if let Some((name, version)) = found {
        // autoscaling has both v1 and v2
        let mut versions = if group_v1beta1_served(name) {
            let mut v = vec![
                GroupVersionForDiscovery {
                    group_version: format!("{}/{}", name, version),
                    version: version.to_string(),
                },
                GroupVersionForDiscovery {
                    group_version: format!("{}/v1beta1", name),
                    version: "v1beta1".to_string(),
                },
            ];
            if group_v1alpha1_served(name) {
                v.push(GroupVersionForDiscovery {
                    group_version: format!("{}/v1alpha1", name),
                    version: "v1alpha1".to_string(),
                });
            }
            v
        } else if *name == "autoscaling" {
            vec![
                GroupVersionForDiscovery {
                    group_version: format!("{}/v2", name),
                    version: "v2".to_string(),
                },
                GroupVersionForDiscovery {
                    group_version: format!("{}/v1", name),
                    version: "v1".to_string(),
                },
            ]
        } else {
            vec![GroupVersionForDiscovery {
                group_version: format!("{}/{}", name, version),
                version: version.to_string(),
            }]
        };
        if group_v1alpha3_served(name) {
            versions.push(GroupVersionForDiscovery {
                group_version: format!("{}/v1alpha3", name),
                version: "v1alpha3".to_string(),
            });
        }
        // A CRD may add versions to a built-in group (the external-snapshotter
        // CRDs next to the native `snapshot.storage.k8s.io/v1`): one merged
        // entry, as `/apis`.
        let mut merged = vec![APIGroup {
            name: name.to_string(),
            preferred_version: versions[0].clone(),
            versions,
        }];
        if let Some(ref storage) = storage {
            let crd_versions = crd_served_versions(storage.as_ref(), name).await;
            if !crd_versions.is_empty() {
                merge_crd_group_versions(&mut merged, name.to_string(), crd_versions);
            }
        }
        let api_group = merged.remove(0);
        let response = serde_json::json!({
            "kind": "APIGroup",
            "apiVersion": "v1",
            "name": api_group.name,
            "versions": api_group.versions.iter().map(|v| serde_json::json!({
                "groupVersion": v.group_version,
                "version": v.version,
            })).collect::<Vec<_>>(),
            "preferredVersion": {
                "groupVersion": api_group.preferred_version.group_version,
                "version": api_group.preferred_version.version,
            }
        });
        return (StatusCode::OK, axum::Json(response)).into_response();
    }

    // Not a built-in group: see whether a CRD declares this group. Collect every
    // served version across all CRDs sharing the group, de-duplicated, so a CRD
    // with multiple versions (or several CRDs in the same group) all surface.
    if let Some(ref storage) = storage {
        use kubernetes_rs_storage::Storage;
        let crd_prefix = kubernetes_rs_storage::build_prefix("customresourcedefinitions", None);
        if let Ok(crds) = storage.list::<serde_json::Value>(&crd_prefix).await {
            let mut versions: Vec<GroupVersionForDiscovery> = Vec::new();
            for crd in crds.iter().filter(|c| crd_established(c)) {
                if crd.pointer("/spec/group").and_then(|v| v.as_str()) != Some(group.as_str()) {
                    continue;
                }
                if let Some(vers) = crd.pointer("/spec/versions").and_then(|v| v.as_array()) {
                    for ver in vers {
                        let served = ver.get("served").and_then(|v| v.as_bool()).unwrap_or(false);
                        if !served {
                            continue;
                        }
                        if let Some(ver_name) = ver.get("name").and_then(|v| v.as_str()) {
                            if versions.iter().any(|v| v.version == ver_name) {
                                continue;
                            }
                            versions.push(GroupVersionForDiscovery {
                                group_version: format!("{}/{}", group, ver_name),
                                version: ver_name.to_string(),
                            });
                        }
                    }
                }
            }
            // customresource_discovery_controller.go:225-231, 284-288.
            kube_version::sort_by_kube_aware_version_desc(&mut versions, |v| v.version.as_str());
            if !versions.is_empty() {
                let preferred = versions[0].clone();
                let response = serde_json::json!({
                    "kind": "APIGroup",
                    "apiVersion": "v1",
                    "name": group,
                    "versions": versions.iter().map(|v| serde_json::json!({
                        "groupVersion": v.group_version,
                        "version": v.version,
                    })).collect::<Vec<_>>(),
                    "preferredVersion": {
                        "groupVersion": preferred.group_version,
                        "version": preferred.version,
                    }
                });
                return (StatusCode::OK, axum::Json(response)).into_response();
            }
        }
    }

    (
        StatusCode::NOT_FOUND,
        axum::Json(serde_json::json!({
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Failure",
            "message": "the server could not find the requested resource".to_string(),
            "reason": "NotFound",
            "code": 404
        })),
    )
        .into_response()
}

/// GET /version
/// Returns the version information for the server
pub async fn get_version() -> (StatusCode, Json<VersionInfo>) {
    // `routes.Version{Version: c.EffectiveVersion.Info()}`
    // (apiserver/pkg/server/config.go:1129).
    let version_info = kubernetes_rs_common::compatibility::current_effective_version().info();

    (StatusCode::OK, Json(version_info))
}

/// APIResourceList is the list of APIResources available at a particular group/version
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct APIResourceList {
    pub kind: String,
    /// Empty for `/api/v1`, as for [`APIVersions`] (`keepUnversioned`, util.go:31-33).
    #[serde(
        rename = "apiVersion",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub api_version: String,
    #[serde(rename = "groupVersion")]
    pub group_version: String,
    pub resources: Vec<APIResource>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct APIResource {
    pub name: String,
    #[serde(rename = "singularName")]
    pub singular_name: String,
    pub namespaced: bool,
    pub kind: String,
    pub verbs: Vec<String>,
    #[serde(rename = "shortNames", skip_serializing_if = "Option::is_none")]
    pub short_names: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub categories: Option<Vec<String>>,
    #[serde(rename = "storageVersionHash", skip_serializing_if = "Option::is_none")]
    pub storage_version_hash: Option<String>,
    /// `metav1.APIResource.Group`/`Version`: set when the resource's storage is
    /// a `rest.GroupVersionKindProvider` (installer.go:1119-1124), i.e. the
    /// `Scale` and `Eviction` subresources, whose kind is not in the group
    /// version they are served under.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

/// `APIResourceConfigSource.AnyResourceForGroupEnabled` (resource_config.go:175-193)
/// over the kinds this server registers and `--runtime-config`.
pub fn any_resource_for_group_enabled(group: &str) -> bool {
    registered_kinds()
        .iter()
        .any(|k| k.group == group && runtime_config_serves_version(&k.group, &k.version))
}

impl APIResourceList {
    /// installer.go:488-498: stamp `storageVersionHash` on every top-level
    /// resource whose storage is a `genericregistry.Store`, hashing the
    /// *storage* GVK (shared by every served version). Subresources
    /// (`name` containing `/`) are served by REST objects that are not
    /// `StorageVersionProvider`s and carry no hash.
    pub fn with_storage_version_hashes(mut self) -> Self {
        use kubernetes_rs_common::resource_encoding::{
            storage_version_hash::discovery_storage_version_hash, GroupResource,
            StorageFactoryConfig,
        };
        let group = self
            .group_version
            .split_once('/')
            .map(|(g, _)| g)
            .unwrap_or("")
            .to_string();
        let config = StorageFactoryConfig::new().resource_encoding_config();
        for r in self.resources.iter_mut().filter(|r| !r.name.contains('/')) {
            r.storage_version_hash = discovery_storage_version_hash(
                &config,
                &GroupResource::new(&group, &r.name),
                &r.kind,
                &any_resource_for_group_enabled,
            );
        }
        self
    }
}

/// The `[]metav1.APIResource` the installer builds for a group version
/// (installer.go:287-1100): the typed `APIResourceList` is that list, and
/// aggregated discovery is its conversion (`ConvertGroupVersionIntoToDiscovery`,
/// installer.go:77). Both are read off the one table in
/// [`get_aggregated_resources_for_group`], so they cannot disagree.
///
/// Each resource is followed by its subresources (`name/sub`), the order of the
/// sorted registered paths (installer.go:208).
fn typed_resources(group: &str, version: &str) -> Vec<APIResource> {
    let strings = |v: &serde_json::Value| -> Vec<String> {
        v.as_array()
            .into_iter()
            .flatten()
            .filter_map(|s| s.as_str().map(str::to_string))
            .collect()
    };
    let non_empty = |v: Vec<String>| if v.is_empty() { None } else { Some(v) };
    // `APIResource.Group`/`Version` are set only for a GroupVersionKindProvider
    // (installer.go:1119-1124), which is what a non-empty `responseKind` group
    // or version means.
    let gv = |kind: &serde_json::Value| {
        let text = |k: &str| {
            kind[k]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        };
        (text("group"), text("version"))
    };
    let mut out = Vec::new();
    for entry in get_aggregated_resources_for_group(group, version) {
        let name = entry["resource"].as_str().unwrap_or("").to_string();
        let namespaced = entry["scope"] == "Namespaced";
        let (g, v) = gv(&entry["responseKind"]);
        out.push(APIResource {
            name: name.clone(),
            singular_name: entry["singularResource"].as_str().unwrap_or("").to_string(),
            namespaced,
            kind: entry["responseKind"]["kind"]
                .as_str()
                .unwrap_or("")
                .to_string(),
            verbs: strings(&entry["verbs"]),
            short_names: non_empty(strings(&entry["shortNames"])),
            categories: non_empty(strings(&entry["categories"])),
            storage_version_hash: None,
            group: g,
            version: v,
        });
        for sub in entry["subresources"].as_array().into_iter().flatten() {
            let (g, v) = gv(&sub["responseKind"]);
            out.push(APIResource {
                name: format!("{name}/{}", sub["subresource"].as_str().unwrap_or("")),
                singular_name: String::new(),
                namespaced,
                kind: sub["responseKind"]["kind"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
                verbs: strings(&sub["verbs"]),
                short_names: None,
                categories: None,
                storage_version_hash: None,
                group: g,
                version: v,
            });
        }
    }
    out
}

/// GET /api/v1
/// Returns the list of resources available in the core v1 API
pub async fn get_core_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: String::new(),
        group_version: "v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/apps/v1
/// Returns the list of resources available in the apps/v1 API
pub async fn get_apps_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("apps", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "apps/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/batch/v1
/// Returns the list of resources available in the batch/v1 API
pub async fn get_batch_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("batch", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "batch/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/networking.k8s.io/v1
/// Returns the list of resources available in the networking.k8s.io/v1 API
pub async fn get_networking_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("networking.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "networking.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/rbac.authorization.k8s.io/v1
/// Returns the list of resources available in the rbac.authorization.k8s.io/v1 API
pub async fn get_rbac_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("rbac.authorization.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "rbac.authorization.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/storage.k8s.io/v1
/// Returns the list of resources available in the storage.k8s.io/v1 API
pub async fn get_storage_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("storage.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "storage.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/scheduling.k8s.io/v1
/// Returns the list of resources available in the scheduling.k8s.io/v1 API
pub async fn get_scheduling_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("scheduling.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "scheduling.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/apiextensions.k8s.io/v1
/// Returns the list of resources available in the apiextensions.k8s.io/v1 API
pub async fn get_apiextensions_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("apiextensions.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "apiextensions.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/admissionregistration.k8s.io/v1
/// Returns the list of resources available in the admissionregistration.k8s.io/v1 API
pub async fn get_admissionregistration_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("admissionregistration.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "admissionregistration.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/coordination.k8s.io/v1
/// Returns the list of resources available in the coordination.k8s.io/v1 API
pub async fn get_coordination_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("coordination.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "coordination.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/flowcontrol.apiserver.k8s.io/v1
/// Returns the list of resources available in the flowcontrol.apiserver.k8s.io/v1 API
pub async fn get_flowcontrol_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("flowcontrol.apiserver.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "flowcontrol.apiserver.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/certificates.k8s.io/v1
/// Returns the list of resources available in the certificates.k8s.io/v1 API
pub async fn get_certificates_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("certificates.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "certificates.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/networking.k8s.io/v1beta1
///
/// The runtime-config gate 404s this path while the version is disabled.
pub async fn get_networking_v1beta1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "networking.k8s.io/v1beta1".to_string(),
        resources: typed_resources("networking.k8s.io", "v1beta1"),
    };
    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/storagemigration.k8s.io/v1beta1
/// Returns `storageversionmigrations` and `storageversionmigrations/status`
/// (404 while the `StorageVersionMigrator` gate is off, as for an API version
/// with no storage: storage_storagemigration.go:41-43).
pub async fn get_storagemigration_v1beta1_resources() -> Response {
    if !storagemigration_v1beta1_served() {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "message": "the server could not find the requested resource",
                "reason": "NotFound",
                "code": 404
            })),
        )
            .into_response();
    }
    let verbs = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
    let resources = vec![
        APIResource {
            name: "storageversionmigrations".to_string(),
            singular_name: "storageversionmigration".to_string(),
            namespaced: false,
            kind: "StorageVersionMigration".to_string(),
            verbs: verbs(&[
                "create",
                "delete",
                "deletecollection",
                "get",
                "list",
                "patch",
                "update",
                "watch",
            ]),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        },
        APIResource {
            name: "storageversionmigrations/status".to_string(),
            singular_name: "".to_string(),
            namespaced: false,
            kind: "StorageVersionMigration".to_string(),
            verbs: verbs(&["get", "patch", "update"]),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        },
    ];
    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "storagemigration.k8s.io/v1beta1".to_string(),
        resources,
    };
    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
        .into_response()
}

/// GET /apis/internal.apiserver.k8s.io/v1alpha1
/// Returns `storageversions` and `storageversions/status` (404 while the
/// `StorageVersionAPI` gate is off). While `--runtime-config` disables the
/// version, the api-server's `runtime_config_gate` answers 404 before this
/// handler, as for every other version's resource list.
pub async fn get_internal_apiserver_v1alpha1_resources() -> Response {
    if !internal_apiserver_v1alpha1_gate() {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "message": "the server could not find the requested resource",
                "reason": "NotFound",
                "code": 404
            })),
        )
            .into_response();
    }
    let resource = |name: &str, singular: &str, verbs: &[&str]| APIResource {
        name: name.to_string(),
        singular_name: singular.to_string(),
        namespaced: false,
        kind: "StorageVersion".to_string(),
        verbs: verbs.iter().map(|v| v.to_string()).collect(),
        short_names: None,
        categories: None,
        storage_version_hash: None,
        group: None,
        version: None,
    };
    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "internal.apiserver.k8s.io/v1alpha1".to_string(),
        resources: vec![
            resource(
                "storageversions",
                "storageversion",
                &[
                    "create",
                    "delete",
                    "deletecollection",
                    "get",
                    "list",
                    "patch",
                    "update",
                    "watch",
                ],
            ),
            resource("storageversions/status", "", &["get", "patch", "update"]),
        ],
    };
    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
        .into_response()
}

/// GET /apis/certificates.k8s.io/v1beta1
/// Returns the resources of certificates.k8s.io/v1beta1: `clustertrustbundles`
/// and `podcertificaterequests` (+ `/status`), each present only while its
/// gate is on (404 when neither is, as for an API version with no storage).
pub async fn get_certificates_v1beta1_resources() -> Response {
    if !group_v1beta1_served("certificates.k8s.io") {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "message": "the server could not find the requested resource",
                "reason": "NotFound",
                "code": 404
            })),
        )
            .into_response();
    }
    use kubernetes_rs_common::feature_gates::{enabled, Feature};
    let all_verbs = || -> Vec<String> {
        [
            "create",
            "delete",
            "deletecollection",
            "get",
            "list",
            "patch",
            "update",
            "watch",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    };
    let mut resources = Vec::new();
    if enabled(Feature::ClusterTrustBundle) {
        resources.push(APIResource {
            name: "clustertrustbundles".to_string(),
            singular_name: "clustertrustbundle".to_string(),
            namespaced: false,
            kind: "ClusterTrustBundle".to_string(),
            verbs: all_verbs(),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        });
    }
    if enabled(Feature::PodCertificateRequest) {
        resources.push(APIResource {
            name: "podcertificaterequests".to_string(),
            singular_name: "podcertificaterequest".to_string(),
            namespaced: true,
            kind: "PodCertificateRequest".to_string(),
            verbs: all_verbs(),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        });
        resources.push(APIResource {
            name: "podcertificaterequests/status".to_string(),
            singular_name: "".to_string(),
            namespaced: true,
            kind: "PodCertificateRequest".to_string(),
            verbs: ["get", "patch", "update"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        });
    }
    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "certificates.k8s.io/v1beta1".to_string(),
        resources,
    };
    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
        .into_response()
}

/// GET /apis/certificates.k8s.io/v1alpha1
/// Returns `clustertrustbundles`, the only resource of v1alpha1
/// (`v1alpha1Storage`, storage_certificates.go:122-138), 404 while the
/// `ClusterTrustBundle` gate is off, as for an API version with no storage.
pub async fn get_certificates_v1alpha1_resources() -> Response {
    if !group_v1alpha1_served("certificates.k8s.io") {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "message": "the server could not find the requested resource",
                "reason": "NotFound",
                "code": 404
            })),
        )
            .into_response();
    }
    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "certificates.k8s.io/v1alpha1".to_string(),
        resources: vec![APIResource {
            name: "clustertrustbundles".to_string(),
            singular_name: "clustertrustbundle".to_string(),
            namespaced: false,
            kind: "ClusterTrustBundle".to_string(),
            verbs: [
                "create",
                "delete",
                "deletecollection",
                "get",
                "list",
                "patch",
                "update",
                "watch",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect(),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        }],
    };
    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
        .into_response()
}

/// GET /apis/resource.k8s.io/v1alpha3
/// Returns `devicetaintrules` and `devicetaintrules/status` (404 while the
/// `DRADeviceTaintRules` gate is off, as for an API version with no storage:
/// storage_resource.go:117-130).
pub async fn get_resource_v1alpha3_resources() -> Response {
    if !resource_v1alpha3_served() {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "message": "the server could not find the requested resource",
                "reason": "NotFound",
                "code": 404
            })),
        )
            .into_response();
    }
    let verbs = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
    let resources = vec![
        APIResource {
            name: "devicetaintrules".to_string(),
            singular_name: "devicetaintrule".to_string(),
            namespaced: false,
            kind: "DeviceTaintRule".to_string(),
            verbs: verbs(&[
                "create",
                "delete",
                "deletecollection",
                "get",
                "list",
                "patch",
                "update",
                "watch",
            ]),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        },
        APIResource {
            name: "devicetaintrules/status".to_string(),
            singular_name: "".to_string(),
            namespaced: false,
            kind: "DeviceTaintRule".to_string(),
            verbs: verbs(&["get", "patch", "update"]),
            short_names: None,
            categories: None,
            storage_version_hash: None,
            group: None,
            version: None,
        },
    ];
    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "resource.k8s.io/v1alpha3".to_string(),
        resources,
    };
    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
        .into_response()
}

/// GET /apis/admissionregistration.k8s.io/v1beta1
/// Returns `mutatingadmissionpolicies` and `mutatingadmissionpolicybindings`
/// (404 while the `MutatingAdmissionPolicy` gate is off, as for an API version
/// with no storage: storage_apiserver.go:187-205).
pub async fn get_admissionregistration_v1beta1_resources() -> Response {
    if !group_v1beta1_served("admissionregistration.k8s.io") {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "message": "the server could not find the requested resource",
                "reason": "NotFound",
                "code": 404
            })),
        )
            .into_response();
    }
    let all_verbs = || -> Vec<String> {
        [
            "create",
            "delete",
            "deletecollection",
            "get",
            "list",
            "patch",
            "update",
            "watch",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    };
    let resource = |name: &str, singular: &str, kind: &str| APIResource {
        name: name.to_string(),
        singular_name: singular.to_string(),
        namespaced: false,
        kind: kind.to_string(),
        verbs: all_verbs(),
        short_names: None,
        categories: Some(vec!["api-extensions".to_string()]),
        storage_version_hash: None,
        group: None,
        version: None,
    };
    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "admissionregistration.k8s.io/v1beta1".to_string(),
        resources: vec![
            resource(
                "mutatingadmissionpolicies",
                "mutatingadmissionpolicy",
                "MutatingAdmissionPolicy",
            ),
            resource(
                "mutatingadmissionpolicybindings",
                "mutatingadmissionpolicybinding",
                "MutatingAdmissionPolicyBinding",
            ),
            resource(
                "validatingadmissionpolicies",
                "validatingadmissionpolicy",
                "ValidatingAdmissionPolicy",
            ),
            APIResource {
                name: "validatingadmissionpolicies/status".to_string(),
                singular_name: String::new(),
                namespaced: false,
                kind: "ValidatingAdmissionPolicy".to_string(),
                verbs: ["get", "patch", "update"]
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
                short_names: None,
                categories: None,
                storage_version_hash: None,
                group: None,
                version: None,
            },
            resource(
                "validatingadmissionpolicybindings",
                "validatingadmissionpolicybinding",
                "ValidatingAdmissionPolicyBinding",
            ),
        ],
    };
    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
        .into_response()
}

/// GET /apis/discovery.k8s.io/v1
/// Returns the list of resources available in the discovery.k8s.io/v1 API
pub async fn get_discovery_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("discovery.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "discovery.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/node.k8s.io/v1
/// Returns the list of resources available in the node.k8s.io/v1 API
pub async fn get_node_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("node.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "node.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/authentication.k8s.io/v1
/// Returns the list of resources available in the authentication.k8s.io/v1 API
pub async fn get_authentication_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("authentication.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "authentication.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/authorization.k8s.io/v1
/// Returns the list of resources available in the authorization.k8s.io/v1 API
pub async fn get_authorization_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("authorization.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "authorization.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/resource.k8s.io/v1
/// Returns the list of resources available in the resource.k8s.io/v1 API
pub async fn get_resource_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("resource.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "resource.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/autoscaling/v1
/// Returns the list of resources available in the autoscaling/v1 API
pub async fn get_autoscaling_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("autoscaling", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "autoscaling/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/autoscaling/v2
/// Returns the list of resources available in the autoscaling/v2 API
pub async fn get_autoscaling_v2_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("autoscaling", "v2");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "autoscaling/v2".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/policy/v1
/// Returns the list of resources available in the policy/v1 API
pub async fn get_policy_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("policy", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "policy/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/events.k8s.io/v1
/// Returns the list of resources available in the events.k8s.io/v1 API group
pub async fn get_events_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("events.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "events.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

/// GET /apis/apiregistration.k8s.io/v1
/// Returns the list of resources available in the apiregistration.k8s.io/v1 API group
pub async fn get_apiregistration_v1_resources() -> (StatusCode, Json<APIResourceList>) {
    let resources = typed_resources("apiregistration.k8s.io", "v1");

    let resource_list = APIResourceList {
        kind: "APIResourceList".to_string(),
        api_version: "v1".to_string(),
        group_version: "apiregistration.k8s.io/v1".to_string(),
        resources,
    };

    (
        StatusCode::OK,
        Json(resource_list.with_storage_version_hashes()),
    )
}

#[cfg(test)]
mod listed_paths_tests {
    use super::*;

    #[test]
    fn listed_paths_cover_core_and_every_served_group_version() {
        let paths = delegate_listed_paths();
        assert!(paths.contains(&"/api/v1".to_string()));
        assert!(paths.contains(&"/apis/apps/v1".to_string()));
        assert!(paths.contains(&"/apis/apiregistration.k8s.io/v1".to_string()));
        for (g, _) in get_api_group_names() {
            assert!(
                paths.iter().any(|p| p.starts_with(&format!("/apis/{g}/"))),
                "{g}"
            );
        }
        let mut dedup = paths.clone();
        dedup.sort();
        dedup.dedup();
        assert_eq!(dedup.len(), paths.len(), "no duplicate paths");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn gv(group: &str, v: &str) -> GroupVersionForDiscovery {
        GroupVersionForDiscovery {
            group_version: format!("{group}/{v}"),
            version: v.to_string(),
        }
    }

    /// A natively served group (`snapshot.storage.k8s.io/v1`) plus CRDs that
    /// add `v1beta1` is ONE `APIGroup` with both versions, `v1` preferred
    /// (customresource_discovery_controller.go:225-231, :284-288).
    #[test]
    fn crd_group_merges_into_the_builtin_group_entry() {
        let g = "snapshot.storage.k8s.io";
        let mut groups = vec![APIGroup {
            name: g.to_string(),
            versions: vec![gv(g, "v1")],
            preferred_version: gv(g, "v1"),
        }];
        merge_crd_group_versions(
            &mut groups,
            g.to_string(),
            vec![gv(g, "v1beta1"), gv(g, "v1")],
        );
        assert_eq!(groups.len(), 1);
        let vs: Vec<_> = groups[0]
            .versions
            .iter()
            .map(|v| v.version.as_str())
            .collect();
        assert_eq!(vs, ["v1", "v1beta1"]);
        assert_eq!(groups[0].preferred_version.version, "v1");
    }

    #[test]
    fn crd_only_group_is_pushed_with_highest_version_preferred() {
        let g = "example.com";
        let mut groups = Vec::new();
        merge_crd_group_versions(
            &mut groups,
            g.to_string(),
            vec![gv(g, "v1alpha1"), gv(g, "v2"), gv(g, "v1")],
        );
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].preferred_version.version, "v2");
        assert_eq!(groups[0].versions[2].version, "v1alpha1");
    }

    #[test]
    fn aggregated_crd_group_merges_versions_and_resources() {
        use serde_json::json;
        let mut groups = vec![json!({
            "metadata": {"name": "snapshot.storage.k8s.io"},
            "versions": [{"version": "v1", "freshness": "Current",
                          "resources": [{"resource": "volumesnapshots"}]}]
        })];
        merge_crd_group_versions_aggregated(
            &mut groups,
            "snapshot.storage.k8s.io",
            vec![
                json!({"version": "v1beta1", "freshness": "Current",
                       "resources": [{"resource": "volumesnapshotclasses"}]}),
                json!({"version": "v1", "freshness": "Current",
                       "resources": [{"resource": "volumesnapshots"}, {"resource": "volumesnapshotcontents"}]}),
            ],
        );
        let vs = groups[0]["versions"].as_array().unwrap();
        assert_eq!(vs[0]["version"], "v1");
        assert_eq!(vs[1]["version"], "v1beta1");
        assert_eq!(vs[0]["resources"].as_array().unwrap().len(), 2);
    }

    /// `calculateAPIGroupsLocked` (aggregated/handler.go) merges per group
    /// version, and `AggregatorSource` wins over `BuiltinSource`: a proxied
    /// APIService adds its version to a group that is already served, or
    /// replaces the built-in one. A local APIService (no `spec.service`) is not
    /// a source (`handler_discovery.go`, `AddAPIService`).
    #[tokio::test]
    async fn aggregated_discovery_merges_proxied_versions_into_served_groups() {
        use kubernetes_rs_storage::Storage;
        let storage = std::sync::Arc::new(kubernetes_rs_storage::StorageBackend::Memory(
            std::sync::Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new()),
        ));
        let remote = serde_json::json!({ "name": "svc", "namespace": "default" });
        for (group, version, service) in [
            ("apps", "v1", serde_json::Value::Null),
            ("apps", "v9", remote.clone()),
            ("batch", "v1", remote),
            ("local.example.com", "v1", serde_json::Value::Null),
        ] {
            let name = format!("{version}.{group}");
            let api_service = serde_json::json!({
                "metadata": { "name": name },
                "spec": { "group": group, "version": version, "service": service,
                          "groupPriorityMinimum": 100, "versionPriority": 200 },
            });
            let key = kubernetes_rs_storage::build_key("apiservices", None, &name);
            storage.create(&key, &api_service).await.unwrap();
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"
                .parse()
                .unwrap(),
        );
        let resp = get_api_groups(Some(storage), headers).await;
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let versions = |group: &str| {
            let items: Vec<_> = doc["items"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|g| g["metadata"]["name"] == group)
                .collect();
            assert_eq!(items.len(), 1, "{group}");
            items[0]["versions"].as_array().unwrap().clone()
        };

        assert!(
            !doc["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|g| g["metadata"]["name"] == "local.example.com"),
            "a local APIService is not an aggregator source"
        );

        let apps = versions("apps");
        assert_eq!(apps[0]["version"], "v9", "version priority 200 sorts first");
        assert_eq!(apps[0]["freshness"], "Stale");
        assert_eq!(apps[0]["resources"], serde_json::json!([]));
        assert_eq!(apps[1]["version"], "v1");
        assert_eq!(apps[1]["freshness"], "Current");
        assert!(!apps[1]["resources"].as_array().unwrap().is_empty());

        let batch = versions("batch");
        assert_eq!(batch.len(), 1, "the proxied v1 replaces the built-in one");
        assert_eq!(batch[0]["resources"], serde_json::json!([]));
        assert_eq!(batch[0]["freshness"], "Stale");
    }

    /// installer.go:488-498: top-level resources carry the storage-version
    /// hash, subresources and non-Store resources do not.
    #[tokio::test]
    async fn resource_lists_carry_storage_version_hash() {
        let (_, Json(core)) = get_core_resources().await;
        let find = |l: &APIResourceList, n: &str| {
            l.resources
                .iter()
                .find(|r| r.name == n)
                .unwrap_or_else(|| panic!("{n}"))
                .storage_version_hash
                .clone()
        };
        assert_eq!(find(&core, "pods").as_deref(), Some("xPOwRZ+Yhw8="));
        assert_eq!(find(&core, "pods/status"), None);
        assert_eq!(find(&core, "componentstatuses"), None);
        let (_, Json(apps)) = get_apps_v1_resources().await;
        assert_eq!(find(&apps, "deployments").as_deref(), Some("8aSe+NMegvE="));
    }

    /// config.go:1129 `routes.Version{Version: c.EffectiveVersion.Info()}`:
    /// /version carries the emulation + min-compatibility fields.
    #[tokio::test]
    async fn version_endpoint_carries_emulation_fields() {
        let (status, Json(info)) = get_version().await;
        assert_eq!(status, StatusCode::OK);
        let v = serde_json::to_value(info).unwrap();
        assert_eq!(v["major"], "1");
        assert_eq!(v["minor"], "35");
        assert_eq!(v["emulationMajor"], "1");
        assert_eq!(v["emulationMinor"], "35");
        assert_eq!(v["minCompatibilityMajor"], "1");
        assert_eq!(v["minCompatibilityMinor"], "34");
    }

    /// customresource_discovery_controller.go:105-135 `sync`: every
    /// Established CRD of a group contributes its served versions to one
    /// APIGroup (de-duplicated via versionsForDiscoveryMap), so two CRDs
    /// sharing a group surface the union of their versions in /apis,
    /// matching /apis/{group}.
    #[tokio::test]
    async fn apis_merges_served_versions_across_crds_in_a_group() {
        use kubernetes_rs_storage::Storage;
        let storage = std::sync::Arc::new(kubernetes_rs_storage::StorageBackend::new_memory());
        for (name, plural, kind, vers) in [
            (
                "foos.merge.example.com",
                "foos",
                "Foo",
                vec!["v1", "v1beta1"],
            ),
            ("bars.merge.example.com", "bars", "Bar", vec!["v1", "v2"]),
        ] {
            let versions: Vec<_> = vers
                .iter()
                .map(|v| serde_json::json!({"name": v, "served": true, "storage": *v == "v1"}))
                .collect();
            let crd = serde_json::json!({
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": name},
                "spec": {"group": "merge.example.com", "scope": "Namespaced",
                    "names": {"plural": plural, "singular": plural, "kind": kind},
                    "versions": versions},
                "status": {"acceptedNames":{"plural": plural, "singular": plural, "kind": kind},"conditions": [{"type": "Established", "status": "True"}]}
            });
            let key = kubernetes_rs_storage::build_key("customresourcedefinitions", None, name);
            storage.create(&key, &crd).await.unwrap();
        }
        let resp = get_api_groups(Some(storage.clone()), HeaderMap::new()).await;
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let matching: Vec<_> = doc["groups"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|g| g["name"] == "merge.example.com")
            .collect();
        assert_eq!(matching.len(), 1, "one APIGroup per group");
        let got: Vec<&str> = matching[0]["versions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["version"].as_str().unwrap())
            .collect();
        assert_eq!(got, ["v2", "v1", "v1beta1"]);
        assert_eq!(matching[0]["preferredVersion"]["version"], "v2");
    }

    /// customresource_discovery_controller.go:284-288
    /// `sortGroupDiscoveryByKubeAwareVersion`: a CRD group's versions are
    /// ordered by kube-aware version priority (not the CRD's listed order)
    /// and the first one is the preferred version (:225-231), in every
    /// discovery document and in the RESTMapper input.
    #[tokio::test]
    async fn crd_group_versions_are_ordered_by_kube_aware_priority() {
        use kubernetes_rs_storage::Storage;
        let storage = std::sync::Arc::new(kubernetes_rs_storage::StorageBackend::new_memory());
        let crd = serde_json::json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {"name": "foos.ordered.example.com"},
            "spec": {"group": "ordered.example.com", "scope": "Namespaced",
                "names": {"plural": "foos", "singular": "foo", "kind": "Foo"},
                "versions": [
                    {"name": "v2alpha1", "served": true, "storage": false},
                    {"name": "v1beta1", "served": true, "storage": false},
                    {"name": "v1", "served": true, "storage": true},
                    {"name": "v10", "served": false, "storage": false}
                ]},
            "status": {"acceptedNames":{"plural": "foos", "singular": "foo", "kind": "Foo"},"conditions": [{"type": "Established", "status": "True"}]}
        });
        let key = kubernetes_rs_storage::build_key(
            "customresourcedefinitions",
            None,
            "foos.ordered.example.com",
        );
        storage.create(&key, &crd).await.unwrap();
        let want = ["v1", "v1beta1", "v2alpha1"];

        // GET /apis/{group}
        let resp = get_api_group(
            Some(storage.clone()),
            axum::extract::Path("ordered.example.com".to_string()),
        )
        .await;
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let got: Vec<&str> = doc["versions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["version"].as_str().unwrap())
            .collect();
        assert_eq!(got, want);
        assert_eq!(doc["preferredVersion"]["version"], "v1");

        // GET /apis
        let resp = get_api_groups(Some(storage.clone()), HeaderMap::new()).await;
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let g = doc["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["name"] == "ordered.example.com")
            .unwrap();
        let got: Vec<&str> = g["versions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["version"].as_str().unwrap())
            .collect();
        assert_eq!(got, want);
        assert_eq!(g["preferredVersion"]["version"], "v1");

        // GET /apis (aggregated discovery)
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"
                .parse()
                .unwrap(),
        );
        let resp = get_api_groups(Some(storage.clone()), headers).await;
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let g = doc["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["metadata"]["name"] == "ordered.example.com")
            .unwrap();
        let got: Vec<&str> = g["versions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["version"].as_str().unwrap())
            .collect();
        assert_eq!(got, want);

        // RESTMapper input: versions in kube-aware order, preferred first.
        let groups = restmapper::served_group_resources(std::slice::from_ref(&crd));
        let g = groups
            .iter()
            .find(|g| g.name == "ordered.example.com")
            .unwrap();
        assert_eq!(g.versions, want);
        assert_eq!(g.preferred_version, "v1");
    }

    /// customresource_discovery_controller.go:105 — a CRD that is not
    /// `Established` contributes nothing to discovery.
    #[tokio::test]
    async fn crd_group_is_not_discoverable_until_established() {
        use kubernetes_rs_storage::Storage;
        let storage = std::sync::Arc::new(kubernetes_rs_storage::StorageBackend::new_memory());
        let crd = |name: &str, group: &str, established: &str| {
            serde_json::json!({
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": name},
                "spec": {"group": group, "scope": "Namespaced",
                    "names": {"plural": "foos", "kind": "Foo"},
                    "versions": [{"name": "v1", "served": true, "storage": true}]},
                "status": {"acceptedNames":{"plural": "foos", "kind": "Foo"},"conditions": [{"type": "Established", "status": established}]}
            })
        };
        let k1 = kubernetes_rs_storage::build_key(
            "customresourcedefinitions",
            None,
            "foos.pending.example.com",
        );
        storage
            .create(
                &k1,
                &crd("foos.pending.example.com", "pending.example.com", "False"),
            )
            .await
            .unwrap();
        let k2 = kubernetes_rs_storage::build_key(
            "customresourcedefinitions",
            None,
            "foos.ready.example.com",
        );
        storage
            .create(
                &k2,
                &crd("foos.ready.example.com", "ready.example.com", "True"),
            )
            .await
            .unwrap();

        let resp = get_api_group(
            Some(storage.clone()),
            axum::extract::Path("pending.example.com".to_string()),
        )
        .await;
        assert_eq!(resp.status(), axum::http::StatusCode::NOT_FOUND);
        let resp = get_api_group(
            Some(storage.clone()),
            axum::extract::Path("ready.example.com".to_string()),
        )
        .await;
        assert_eq!(resp.status(), axum::http::StatusCode::OK);

        let resp = get_api_groups(Some(storage.clone()), HeaderMap::new()).await;
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("ready.example.com"));
        assert!(!text.contains("pending.example.com"));
    }

    #[test]
    fn resolve_kind_finds_the_resource_serving_a_kind() {
        // resolver/resolver.go:36-60
        assert_eq!(
            resolve_kind_to_resource("coordination.k8s.io", "v1", "Lease").as_deref(),
            Some("leases")
        );
        assert_eq!(
            resolve_kind_to_resource("", "v1", "Pod").as_deref(),
            Some("pods")
        );
        // a wrong version, an unknown kind, and a subresource-only kind do not resolve
        assert_eq!(
            resolve_kind_to_resource("coordination.k8s.io", "v9", "Lease"),
            None
        );
        assert_eq!(resolve_kind_to_resource("", "v1", "Nope"), None);
        assert_eq!(resolve_kind_to_resource("", "v1", "PodExecOptions"), None);
    }

    #[test]
    fn test_wants_aggregated_discovery_with_explicit_accept() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
            ),
        );
        assert!(wants_aggregated_discovery(&headers));
    }

    #[test]
    fn test_wants_aggregated_discovery_k8s_client_default() {
        // K8s discovery client sends aggregated types first, then plain JSON — all q=1.0
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList,application/json;g=apidiscovery.k8s.io;v=v2beta1;as=APIGroupDiscoveryList,application/json",
            ),
        );
        assert!(wants_aggregated_discovery(&headers));
    }

    #[test]
    fn test_wants_aggregated_discovery_both_equal_q() {
        // When both aggregated and plain have equal q-values, return aggregated
        // (matches real K8s API server behavior)
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json, application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
            ),
        );
        assert!(wants_aggregated_discovery(&headers));
    }

    #[test]
    fn test_wants_aggregated_discovery_with_higher_q_value() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList;q=0.9, application/json;q=0.7",
            ),
        );
        assert!(wants_aggregated_discovery(&headers));
    }

    #[test]
    fn test_wants_aggregated_discovery_plain_json_clause_is_refused_by_discovery_restrictions() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json, application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList;q=0.5",
            ),
        );
        // `WrappedHandler.ServeHTTP` negotiates with
        // `DiscoveryEndpointRestrictions`, which refuses a plain
        // `application/json` clause (`AllowsMediaTypeTransform` is
        // `IsAggregatedDiscoveryGVK(target)`), so the aggregated clause wins
        // even at a lower q (aggregated/wrapper.go:41-61, negotiation.go:29-36).
        assert!(wants_aggregated_discovery(&headers));
    }

    // aggregated/negotiation_test.go-style: parameter order and whitespace do
    // not matter; `profile=nopeer` is accepted; v2beta1 alone is not served.
    #[test]
    fn aggregated_discovery_accept_is_parsed_not_substring_matched() {
        let v = |accept: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert("accept", HeaderValue::from_static(accept));
            aggregated_discovery_version(&headers)
        };
        assert_eq!(
            v("application/json;as=APIGroupDiscoveryList;v=v2;g=apidiscovery.k8s.io"),
            Some("v2")
        );
        assert_eq!(
            v("application/json; g=apidiscovery.k8s.io; v=v2; as=APIGroupDiscoveryList; profile=nopeer, application/json"),
            Some("v2")
        );
        assert_eq!(
            v("application/json;g=apidiscovery.k8s.io;v=v2beta1;as=APIGroupDiscoveryList"),
            None
        );
        assert_eq!(v("*/*"), None);
    }

    #[test]
    fn test_wants_aggregated_discovery_no_apidiscovery() {
        let mut headers = HeaderMap::new();
        headers.insert("accept", HeaderValue::from_static("application/json"));
        assert!(!wants_aggregated_discovery(&headers));
    }

    /// `ConvertGroupVersionIntoToDiscovery` (installer.go:98-102, :156-160) copies
    /// `APIResource.Group`/`.Version`, which `registerResourceHandlers` only sets
    /// for a `rest.GroupVersionKindProvider` (installer.go:1119-1124). So the
    /// served `responseKind` has an empty group and version except for those, while
    /// the kind is still registered under the served group version.
    #[test]
    fn aggregated_response_kind_group_version_only_for_gvk_providers() {
        let kind_of = |v: &serde_json::Value| {
            (
                v["group"].as_str().unwrap().to_string(),
                v["version"].as_str().unwrap().to_string(),
                v["kind"].as_str().unwrap().to_string(),
            )
        };
        let t = |g: &str, v: &str, k: &str| (g.to_string(), v.to_string(), k.to_string());

        let apps = get_aggregated_resources_for_group("apps", "v1");
        let dep = apps
            .iter()
            .find(|r| r["resource"] == "deployments")
            .unwrap();
        assert_eq!(kind_of(&dep["responseKind"]), t("", "", "Deployment"));
        let subs = dep["subresources"].as_array().unwrap();
        let by = |n: &str| subs.iter().find(|s| s["subresource"] == n).unwrap();
        assert_eq!(
            kind_of(&by("status")["responseKind"]),
            t("", "", "Deployment")
        );
        // ScaleREST is a GroupVersionKindProvider: autoscaling/v1 Scale.
        assert_eq!(
            kind_of(&by("scale")["responseKind"]),
            t("autoscaling", "v1", "Scale")
        );

        let core = get_aggregated_resources_for_group("", "v1");
        let sa = core
            .iter()
            .find(|r| r["resource"] == "serviceaccounts")
            .unwrap();
        let token = sa["subresources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["subresource"] == "token")
            .unwrap();
        // TokenREST is a GroupVersionKindProvider (token.go:260).
        assert_eq!(
            kind_of(&token["responseKind"]),
            t("authentication.k8s.io", "v1", "TokenRequest")
        );
    }

    /// Typed resource lists are read off the aggregated table
    /// ([`typed_resources`]), as upstream builds both from one installer list
    /// (installer.go:287-1100, ConvertGroupVersionIntoToDiscovery installer.go:77).
    #[tokio::test]
    async fn typed_lists_agree_with_aggregated_discovery() {
        let (_, core) = get_core_resources().await;
        let names: Vec<&str> = core.0.resources.iter().map(|r| r.name.as_str()).collect();
        // Sorted registered paths (installer.go:208): a resource, then its
        // subresources, then the next resource.
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);
        assert_eq!(names.first(), Some(&"bindings"));
        let by = |n: &str| core.0.resources.iter().find(|r| r.name == n).unwrap();
        // ConnectMethods through toDiscoveryKubeVerb (installer.go:180-192, :1078).
        assert_eq!(
            by("pods/proxy").verbs,
            ["create", "delete", "get", "patch", "update"]
        );
        assert_eq!(by("pods/exec").verbs, ["create", "get"]);
        assert_eq!(
            by("namespaces").verbs,
            ["create", "delete", "get", "list", "patch", "update", "watch"]
        );
        assert_eq!(by("pods/resize").kind, "Pod");
        let tok = by("serviceaccounts/token");
        assert_eq!(
            (
                tok.group.as_deref(),
                tok.version.as_deref(),
                tok.kind.as_str()
            ),
            (Some("authentication.k8s.io"), Some("v1"), "TokenRequest")
        );
        assert_eq!(by("pods").singular_name, "pod");
        assert_eq!(by("pods/status").singular_name, "");
        assert_eq!(
            by("pods").categories.as_deref(),
            Some(&["all".to_string()][..])
        );
        // Every aggregated resource and subresource is in the typed list.
        for entry in get_aggregated_resources_for_group("", "v1") {
            let name = entry["resource"].as_str().unwrap();
            assert!(names.contains(&name), "{name}");
            for sub in entry["subresources"].as_array().into_iter().flatten() {
                let n = format!("{name}/{}", sub["subresource"].as_str().unwrap());
                assert!(names.contains(&n.as_str()), "{n}");
            }
        }
    }

    #[test]
    fn test_aggregated_core_api_response_format() {
        let resources = get_aggregated_resources_for_group("", "v1");

        // Verify pods resource exists and has nested subresources
        let pods = resources
            .iter()
            .find(|r| r.get("resource").and_then(|v| v.as_str()) == Some("pods"))
            .expect("pods resource should exist");

        // pods should NOT have a slash in resource name
        assert_eq!(pods["resource"], "pods");
        assert_eq!(pods["scope"], "Namespaced");
        assert_eq!(pods["singularResource"], "pod");
        assert_eq!(pods["responseKind"]["kind"], "Pod");
        // Upstream leaves both empty for a kind served under its own group
        // version (installer.go:98-102; only a GroupVersionKindProvider sets them).
        assert_eq!(pods["responseKind"]["group"], "");
        assert_eq!(pods["responseKind"]["version"], "");

        // pods should have subresources array
        let subresources = pods["subresources"]
            .as_array()
            .expect("pods should have subresources array");

        // Verify status subresource
        let status = subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("status"))
            .expect("pods should have status subresource");
        assert_eq!(status["responseKind"]["kind"], "Pod");
        assert!(status["verbs"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("get")));

        // Verify log subresource
        let log = subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("log"))
            .expect("pods should have log subresource");
        assert_eq!(log["verbs"], serde_json::json!(["get"]));

        // Verify exec subresource
        let exec = subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("exec"))
            .expect("pods should have exec subresource");
        assert_eq!(exec["responseKind"]["kind"], "PodExecOptions");

        // Verify eviction subresource
        let eviction = subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("eviction"))
            .expect("pods should have eviction subresource");
        assert_eq!(eviction["responseKind"]["kind"], "Eviction");

        // Verify NO flat entries with slashes exist
        for resource in &resources {
            let name = resource["resource"].as_str().unwrap_or("");
            assert!(
                !name.contains('/'),
                "Resource name '{}' should not contain slash in v2 format - subresources must be nested",
                name
            );
        }
    }

    #[test]
    fn test_aggregated_apps_group_response_format() {
        let resources = get_aggregated_resources_for_group("apps", "v1");

        // Verify deployments resource has nested subresources
        let deployments = resources
            .iter()
            .find(|r| r.get("resource").and_then(|v| v.as_str()) == Some("deployments"))
            .expect("deployments resource should exist");

        let subresources = deployments["subresources"]
            .as_array()
            .expect("deployments should have subresources");

        // Should have status and scale
        let status = subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("status"))
            .expect("deployments should have status subresource");
        assert_eq!(status["responseKind"]["kind"], "Deployment");

        let scale = subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("scale"))
            .expect("deployments should have scale subresource");
        assert_eq!(scale["responseKind"]["kind"], "Scale");

        // No flat entries with slashes
        for resource in &resources {
            let name = resource["resource"].as_str().unwrap_or("");
            assert!(
                !name.contains('/'),
                "Resource name '{}' should not contain slash in v2 format",
                name
            );
        }
    }

    #[test]
    fn test_aggregated_grouped_resources_advertise_short_names() {
        // Regression: grouped resources previously returned no shortNames in the
        // aggregated (APIGroupDiscoveryList) format, breaking `kubectl get deploy`.
        let expected: &[(&str, &str, &str, &[&str])] = &[
            ("apps", "v1", "deployments", &["deploy"]),
            ("apps", "v1", "replicasets", &["rs"]),
            ("apps", "v1", "daemonsets", &["ds"]),
            ("apps", "v1", "statefulsets", &["sts"]),
            ("batch", "v1", "cronjobs", &["cj"]),
            ("autoscaling", "v2", "horizontalpodautoscalers", &["hpa"]),
            ("networking.k8s.io", "v1", "networkpolicies", &["netpol"]),
            ("networking.k8s.io", "v1", "ingresses", &["ing"]),
            ("policy", "v1", "poddisruptionbudgets", &["pdb"]),
            (
                "certificates.k8s.io",
                "v1",
                "certificatesigningrequests",
                &["csr"],
            ),
            ("storage.k8s.io", "v1", "storageclasses", &["sc"]),
            ("scheduling.k8s.io", "v1", "priorityclasses", &["pc"]),
            ("events.k8s.io", "v1", "events", &["ev"]),
            (
                "apiextensions.k8s.io",
                "v1",
                "customresourcedefinitions",
                &["crd", "crds"],
            ),
            ("", "v1", "componentstatuses", &["cs"]),
        ];

        for (group, version, resource, short_names) in expected {
            let resources = get_aggregated_resources_for_group(group, version);
            let entry = resources
                .iter()
                .find(|r| r.get("resource").and_then(|v| v.as_str()) == Some(*resource))
                .unwrap_or_else(|| panic!("{group}/{version} should expose {resource}"));
            let actual = entry["shortNames"].as_array().unwrap_or_else(|| {
                panic!("{group}/{version} {resource} should advertise shortNames")
            });
            let actual: Vec<&str> = actual.iter().filter_map(|v| v.as_str()).collect();
            assert_eq!(
                &actual, short_names,
                "{group}/{version} {resource} shortNames mismatch"
            );
        }
    }

    #[test]
    fn test_aggregated_serviceaccounts_has_token_subresource() {
        let resources = get_aggregated_resources_for_group("", "v1");
        let sa = resources
            .iter()
            .find(|r| r.get("resource").and_then(|v| v.as_str()) == Some("serviceaccounts"))
            .expect("serviceaccounts resource should exist");

        let subresources = sa["subresources"]
            .as_array()
            .expect("serviceaccounts should have subresources");

        let token = subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("token"))
            .expect("serviceaccounts should have token subresource");
        assert_eq!(token["responseKind"]["kind"], "TokenRequest");
        assert_eq!(token["verbs"], serde_json::json!(["create"]));
    }

    #[test]
    fn test_aggregated_namespaces_has_finalize_subresource() {
        let resources = get_aggregated_resources_for_group("", "v1");
        let ns = resources
            .iter()
            .find(|r| r.get("resource").and_then(|v| v.as_str()) == Some("namespaces"))
            .expect("namespaces resource should exist");

        let subresources = ns["subresources"]
            .as_array()
            .expect("namespaces should have subresources");

        subresources
            .iter()
            .find(|s| s.get("subresource").and_then(|v| v.as_str()) == Some("finalize"))
            .expect("namespaces should have finalize subresource");
    }

    /// Upstream's default-enabled served versions per built-in group, in
    /// discovery order. pkg/controlplane/instance.go:447-468
    /// (`stableAPIGroupVersionsEnabledByDefault`; beta/alpha are disabled
    /// by default, :471-497) with order from each group's
    /// `SetVersionPriority` (autoscaling: pkg/apis/autoscaling/install/
    /// install.go:43 `v2, v1, ...`; the served ones are v2 then v1).
    const UPSTREAM_SERVED: &[(&str, &[&str])] = &[
        ("admissionregistration.k8s.io", &["v1"]),
        ("apps", &["v1"]),
        ("authentication.k8s.io", &["v1"]),
        ("authorization.k8s.io", &["v1"]),
        ("autoscaling", &["v2", "v1"]),
        ("batch", &["v1"]),
        ("certificates.k8s.io", &["v1"]),
        ("coordination.k8s.io", &["v1"]),
        ("discovery.k8s.io", &["v1"]),
        ("events.k8s.io", &["v1"]),
        ("networking.k8s.io", &["v1"]),
        ("node.k8s.io", &["v1"]),
        ("policy", &["v1"]),
        ("rbac.authorization.k8s.io", &["v1"]),
        ("resource.k8s.io", &["v1"]),
        ("storage.k8s.io", &["v1"]),
        ("scheduling.k8s.io", &["v1"]),
        ("flowcontrol.apiserver.k8s.io", &["v1"]),
        // Served by the apiextensions / kube-aggregator servers.
        ("apiextensions.k8s.io", &["v1"]),
        ("apiregistration.k8s.io", &["v1"]),
    ];

    #[tokio::test]
    async fn test_apis_builtin_group_versions_match_upstream_default_set() {
        let response = get_api_groups(None, HeaderMap::new()).await;
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let groups = v["groups"].as_array().unwrap();
        for (name, want) in UPSTREAM_SERVED {
            let g = groups
                .iter()
                .find(|g| g["name"] == *name)
                .unwrap_or_else(|| panic!("/apis is missing built-in group {name}"));
            let got: Vec<&str> = g["versions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x["version"].as_str().unwrap())
                .collect();
            assert_eq!(&got, want, "/apis versions for {name}");
            assert_eq!(
                g["preferredVersion"]["version"], want[0],
                "{name} preferred"
            );
        }
    }

    #[tokio::test]
    async fn test_apis_group_names_table_matches_upstream_default_set() {
        for (name, want) in UPSTREAM_SERVED {
            let (_, preferred) = get_api_group_names()
                .into_iter()
                .find(|(n, _)| n == name)
                .unwrap_or_else(|| panic!("get_api_group_names() is missing {name}"));
            assert_eq!(preferred, want[0], "table preferred version for {name}");

            let response = get_api_group(None, axum::extract::Path(name.to_string())).await;
            let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let got: Vec<&str> = v["versions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x["version"].as_str().unwrap())
                .collect();
            assert_eq!(&got, want, "/apis/{name} versions");
        }
    }

    #[test]
    fn test_all_api_groups_have_entries() {
        // Verify every group in get_api_group_names returns non-empty (or at least valid) resources
        for (group, version) in get_api_group_names() {
            let resources = get_aggregated_resources_for_group(group, version);
            assert!(
                !resources.is_empty(),
                "Group '{}' version '{}' should have resources",
                group,
                version
            );
            // Verify no flat subresources (no slashes in resource names)
            for resource in &resources {
                let name = resource["resource"].as_str().unwrap_or("");
                assert!(
                    !name.contains('/'),
                    "Group '{}' resource '{}' should not contain slash in v2 format",
                    group,
                    name
                );
            }
        }
    }

    /// `TestBasicResponse` / `TestEtagConsistency` at the handler: aggregated
    /// discovery carries ETag + `Vary: Accept` + `Cache-Control: public`, and
    /// replaying the tag in `If-None-Match` answers 304.
    #[tokio::test]
    async fn discovery_etag_core_api_200_then_304() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
            ),
        );
        let first = get_core_api(headers.clone()).await;
        assert_eq!(first.status(), StatusCode::OK);
        let etag = first.headers()[header::ETAG].to_str().unwrap().to_string();
        assert!(etag.starts_with('"') && etag.ends_with('"') && etag.len() == 130);
        assert_eq!(first.headers()[header::VARY], "Accept");
        assert_eq!(first.headers()[header::CACHE_CONTROL], "public");

        // Deterministic across requests.
        let again = get_core_api(headers.clone()).await;
        assert_eq!(again.headers()[header::ETAG].to_str().unwrap(), etag);

        headers.insert(header::IF_NONE_MATCH, HeaderValue::from_str(&etag).unwrap());
        let replay = get_core_api(headers).await;
        assert_eq!(replay.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(replay.headers()[header::ETAG].to_str().unwrap(), etag);
        let body = axum::body::to_bytes(replay.into_body(), 1024)
            .await
            .unwrap();
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn discovery_etag_apis_200_then_304_and_plain_json_has_no_etag() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
            ),
        );
        let first = get_api_groups(None, headers.clone()).await;
        assert_eq!(first.status(), StatusCode::OK);
        let etag = first.headers()[header::ETAG].to_str().unwrap().to_string();
        headers.insert(header::IF_NONE_MATCH, HeaderValue::from_str(&etag).unwrap());
        let replay = get_api_groups(None, headers).await;
        assert_eq!(replay.status(), StatusCode::NOT_MODIFIED);

        // The legacy (non-aggregated) response is untouched.
        let plain = get_api_groups(None, HeaderMap::new()).await;
        assert!(plain.headers().get(header::ETAG).is_none());
    }

    #[tokio::test]
    async fn test_get_core_api_aggregated_response() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
            ),
        );

        let response = get_core_api(headers).await;
        assert_eq!(response.status(), StatusCode::OK);

        // Verify Content-Type header
        let content_type = response
            .headers()
            .get("content-type")
            .expect("should have content-type header")
            .to_str()
            .unwrap();
        assert_eq!(
            content_type,
            "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"
        );

        // Parse body
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let discovery: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(discovery["kind"], "APIGroupDiscoveryList");
        assert_eq!(discovery["apiVersion"], "apidiscovery.k8s.io/v2");
        assert!(discovery["items"].is_array());

        let items = discovery["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "core API should have exactly 1 group item");

        // The core group's name is empty, and `ObjectMeta.Name` is `omitempty`.
        assert_eq!(items[0]["metadata"], serde_json::json!({}));
        let versions = items[0]["versions"].as_array().unwrap();
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0]["version"], "v1");

        // Verify resources have proper v2 structure (no slashes)
        let resources = versions[0]["resources"].as_array().unwrap();
        for resource in resources {
            let name = resource["resource"].as_str().unwrap_or("");
            assert!(
                !name.contains('/'),
                "Core API resource '{}' should not have slash (v2 nests subresources)",
                name
            );
        }
    }

    #[tokio::test]
    async fn test_aggregated_discovery_v2_format_and_subresources() {
        // Verify the /api endpoint returns v2 format with correct apiVersion
        // and that subresources are nested inside parent resources (not flat).
        let mut headers = HeaderMap::new();
        headers.insert(
            "accept",
            HeaderValue::from_static(
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
            ),
        );

        let response = get_core_api(headers).await;
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let discovery: serde_json::Value = serde_json::from_slice(&body).unwrap();

        // Must have v2 apiVersion
        assert_eq!(
            discovery["apiVersion"], "apidiscovery.k8s.io/v2",
            "aggregated discovery must use apidiscovery.k8s.io/v2"
        );

        // Navigate to core v1 resources
        let resources = discovery["items"][0]["versions"][0]["resources"]
            .as_array()
            .expect("resources array should exist");

        // Find pods and verify it has nested subresources
        let pods = resources
            .iter()
            .find(|r| r.get("resource").and_then(|v| v.as_str()) == Some("pods"))
            .expect("pods resource must exist");

        let subresources = pods["subresources"]
            .as_array()
            .expect("pods must have nested subresources in v2 format");

        // Verify at least status and log subresources exist
        let sub_names: Vec<&str> = subresources
            .iter()
            .filter_map(|s| s.get("subresource").and_then(|v| v.as_str()))
            .collect();
        assert!(
            sub_names.contains(&"status"),
            "pods should have status subresource"
        );
        assert!(
            sub_names.contains(&"log"),
            "pods should have log subresource"
        );
    }

    // kube-aggregator pkg/registry/apiservice/etcd/etcd.go:69-71
    // (`REST.Categories`).
    #[tokio::test]
    async fn apiservices_are_in_the_api_extensions_category() {
        let (_, Json(list)) = get_apiregistration_v1_resources().await;
        let r = list
            .resources
            .iter()
            .find(|r| r.name == "apiservices")
            .expect("apiservices resource");
        assert_eq!(r.categories, Some(vec!["api-extensions".to_string()]));
        // The status subresource carries no categories.
        let st = list
            .resources
            .iter()
            .find(|r| r.name == "apiservices/status")
            .unwrap();
        assert_eq!(st.categories, None);
    }

    // installer.go:105 builds the aggregated entry from the same
    // `r.Categories` (storage `Categories()`) as the typed APIResource.
    #[tokio::test]
    async fn aggregated_discovery_carries_categories_like_typed_discovery() {
        let typed: Vec<(&str, &str, APIResourceList)> = vec![
            ("", "v1", get_core_resources().await.1 .0),
            ("apps", "v1", get_apps_v1_resources().await.1 .0),
            ("batch", "v1", get_batch_v1_resources().await.1 .0),
            (
                "autoscaling",
                "v2",
                get_autoscaling_v2_resources().await.1 .0,
            ),
            (
                "apiregistration.k8s.io",
                "v1",
                get_apiregistration_v1_resources().await.1 .0,
            ),
            (
                "apiextensions.k8s.io",
                "v1",
                get_apiextensions_v1_resources().await.1 .0,
            ),
            (
                "admissionregistration.k8s.io",
                "v1",
                get_admissionregistration_v1_resources().await.1 .0,
            ),
        ];
        let mut checked = 0;
        for (group, version, list) in typed {
            let agg = get_aggregated_resources_for_group(group, version);
            for r in list.resources.iter().filter(|r| !r.name.contains('/')) {
                let entry = agg
                    .iter()
                    .find(|e| e["resource"].as_str() == Some(r.name.as_str()));
                let Some(entry) = entry else { continue };
                let want = r
                    .categories
                    .as_ref()
                    .map(|c| serde_json::json!(c))
                    .unwrap_or(serde_json::Value::Null);
                assert_eq!(
                    entry
                        .get("categories")
                        .cloned()
                        .unwrap_or(serde_json::Value::Null),
                    want,
                    "{group}/{version} {} categories",
                    r.name
                );
                if r.categories.is_some() {
                    checked += 1;
                }
            }
        }
        assert!(
            checked >= 15,
            "only {checked} categorised resources compared"
        );
    }

    /// Every `Categories()` implementation in release-1.35, generated from
    /// `grep -rn -A2 'Categories() \[\]string' pkg/registry
    /// staging/src/k8s.io/apiextensions-apiserver staging/src/k8s.io/kube-aggregator`
    /// (customresource/etcd.go:113 returns the CRD's own `spec.names.categories`,
    /// so it is dynamic and not in this table).
    const UPSTREAM_CATEGORIES: &[(&str, &str, &[&str])] = &[
        // pkg/registry/batch/job/storage/storage.go:96
        ("batch", "jobs", &["all"]),
        // pkg/registry/batch/cronjob/storage/storage.go:71
        ("batch", "cronjobs", &["all"]),
        // pkg/registry/core/pod/storage/storage.go:148
        ("", "pods", &["all"]),
        // pkg/registry/core/replicationcontroller/storage/storage.go:124
        ("", "replicationcontrollers", &["all"]),
        // pkg/registry/core/service/storage/storage.go:162
        ("", "services", &["all"]),
        // pkg/registry/autoscaling/horizontalpodautoscaler/storage/storage.go:78
        ("autoscaling", "horizontalpodautoscalers", &["all"]),
        // pkg/registry/admissionregistration/mutatingadmissionpolicy/storage/storage.go:71
        (
            "admissionregistration.k8s.io",
            "mutatingadmissionpolicies",
            &["api-extensions"],
        ),
        // .../mutatingadmissionpolicybinding/storage/storage.go:74
        (
            "admissionregistration.k8s.io",
            "mutatingadmissionpolicybindings",
            &["api-extensions"],
        ),
        // .../validatingwebhookconfiguration/storage/storage.go:64
        (
            "admissionregistration.k8s.io",
            "validatingwebhookconfigurations",
            &["api-extensions"],
        ),
        // .../mutatingwebhookconfiguration/storage/storage.go:64
        (
            "admissionregistration.k8s.io",
            "mutatingwebhookconfigurations",
            &["api-extensions"],
        ),
        // .../validatingadmissionpolicy/storage/storage.go:87
        (
            "admissionregistration.k8s.io",
            "validatingadmissionpolicies",
            &["api-extensions"],
        ),
        // .../validatingadmissionpolicybinding/storage/storage.go:74
        (
            "admissionregistration.k8s.io",
            "validatingadmissionpolicybindings",
            &["api-extensions"],
        ),
        // pkg/registry/apps/statefulset/storage/storage.go:114
        ("apps", "statefulsets", &["all"]),
        // pkg/registry/apps/daemonset/storage/storage.go:78
        ("apps", "daemonsets", &["all"]),
        // pkg/registry/apps/replicaset/storage/storage.go:126
        ("apps", "replicasets", &["all"]),
        // pkg/registry/apps/deployment/storage/storage.go:130
        ("apps", "deployments", &["all"]),
        // apiextensions-apiserver pkg/registry/customresourcedefinition/etcd.go:79
        (
            "apiextensions.k8s.io",
            "customresourcedefinitions",
            &["api-extensions"],
        ),
        // kube-aggregator pkg/registry/apiservice/etcd/etcd.go:69
        ("apiregistration.k8s.io", "apiservices", &["api-extensions"]),
    ];

    #[test]
    fn resource_categories_matches_every_upstream_categories_impl() {
        for (g, r, want) in UPSTREAM_CATEGORIES {
            assert_eq!(resource_categories(g, r), *want, "{g}/{r}");
        }
        assert!(resource_categories("", "configmaps").is_empty());
    }

    #[tokio::test]
    async fn typed_lists_carry_every_upstream_category() {
        let typed: Vec<(&str, APIResourceList)> = vec![
            ("", get_core_resources().await.1 .0),
            ("apps", get_apps_v1_resources().await.1 .0),
            ("batch", get_batch_v1_resources().await.1 .0),
            ("autoscaling", get_autoscaling_v1_resources().await.1 .0),
            ("autoscaling", get_autoscaling_v2_resources().await.1 .0),
            (
                "apiextensions.k8s.io",
                get_apiextensions_v1_resources().await.1 .0,
            ),
            (
                "admissionregistration.k8s.io",
                get_admissionregistration_v1_resources().await.1 .0,
            ),
            (
                "apiregistration.k8s.io",
                get_apiregistration_v1_resources().await.1 .0,
            ),
        ];
        let mut seen = 0;
        for (group, list) in &typed {
            for r in list.resources.iter().filter(|r| !r.name.contains('/')) {
                let want = UPSTREAM_CATEGORIES
                    .iter()
                    .find(|(g, n, _)| g == group && *n == r.name)
                    .map(|(_, _, c)| c.iter().map(|s| s.to_string()).collect::<Vec<_>>());
                if want.is_some() {
                    seen += 1;
                }
                assert_eq!(r.categories, want, "{group} {} typed categories", r.name);
            }
        }
        // The two mutatingadmissionpolicy kinds are v1beta1 upstream and not
        // served here; HPA appears in both the v1 and v2 lists.
        assert!(seen >= 15, "only {seen} categorised typed resources");
    }
}

/// Serving at an emulation version: kinds whose `APILifecycleIntroduced` is
/// after it are not in discovery (`removeUnintroducedKinds`,
/// deleted_kinds.go). These pass the version explicitly rather than setting
/// the process-wide gate, so they do not race the other tests.
#[cfg(test)]
mod emulation_tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::Version;

    fn names(group: &str, version: &str, emulation: Version) -> Vec<String> {
        resources_at_emulation_version(group, version, emulation)
            .iter()
            .filter_map(|e| e["resource"].as_str().map(str::to_string))
            .collect()
    }

    #[test]
    fn nothing_is_filtered_at_the_binary_version() {
        assert!(
            emulation_served_resources_at("resource.k8s.io", Version::major_minor(1, 35)).is_none()
        );
        assert!(!names("resource.k8s.io", "v1", Version::major_minor(1, 35)).is_empty());
    }

    #[test]
    fn only_kinds_introduced_after_the_emulation_version_are_dropped() {
        // DeviceClass, ResourceClaim, ResourceClaimTemplate and ResourceSlice
        // are introduced in resource.k8s.io/v1 at 1.34 (zz_generated
        // .prerelease-lifecycle.go), and so is VolumeAttributesClass in
        // storage.k8s.io/v1; a group whose kinds all predate 1.30 is untouched.
        let emulation = Version::major_minor(1, 30);
        assert!(names("resource.k8s.io", "v1", emulation).is_empty());
        assert!(!names("storage.k8s.io", "v1", emulation)
            .contains(&"volumeattributesclasses".to_string()));
        for (group, version) in [("apps", "v1"), ("batch", "v1")] {
            assert_eq!(
                names(group, version, emulation),
                get_aggregated_resources_for_group_unfiltered(group, version)
                    .iter()
                    .filter_map(|e| e["resource"].as_str().map(str::to_string))
                    .collect::<Vec<_>>(),
                "{group}/{version}"
            );
        }
    }

    #[test]
    fn a_version_with_no_resources_left_is_not_served() {
        // Every resource.k8s.io/v1 kind is introduced in 1.34.
        let at_33 = emulation_served_resources_at("resource.k8s.io", Version::major_minor(1, 33))
            .expect("filtered below the binary version");
        assert!(!at_33.contains_key("v1"));
        assert!(names("resource.k8s.io", "v1", Version::major_minor(1, 33)).is_empty());
        let at_34 = emulation_served_resources_at("resource.k8s.io", Version::major_minor(1, 34))
            .expect("filtered below the binary version");
        assert!(at_34.contains_key("v1"));
    }

    #[test]
    fn runtime_config_enabling_a_future_api_fails_unless_unset() {
        use crate::resource_config::{
            merge_api_resource_configs, ConfigurationMap, ResourceConfig,
        };
        let emulation = Version::major_minor(1, 33);
        let scheme = kubernetes_rs_common::resource_encoding::Scheme::legacy();
        let mut overrides = ConfigurationMap::new();
        overrides.insert("resource.k8s.io/v1".into(), "true".into());
        let cfg = merge_api_resource_configs(ResourceConfig::new(), &overrides, &scheme).unwrap();
        // resource.k8s.io/v1 is wholly introduced at 1.34 (see above).
        let err = try_emulation_served_resources_at("resource.k8s.io", emulation, Some(&cfg))
            .expect_err("explicitly enabling a future version is an error");
        assert!(
            err.contains("cannot enable version resource.k8s.io/v1 in runtime-config"),
            "{err}"
        );
        // Unset runtime-config is the no-op default.
        assert!(try_emulation_served_resources_at("resource.k8s.io", emulation, None).is_ok());
        let empty = ResourceConfig::new();
        assert!(
            try_emulation_served_resources_at("resource.k8s.io", emulation, Some(&empty)).is_ok()
        );
    }

    #[test]
    fn subresources_of_a_served_resource_stay() {
        let entries = resources_at_emulation_version("apps", "v1", Version::major_minor(1, 30));
        let deployments = entries
            .iter()
            .find(|e| e["resource"] == "deployments")
            .expect("deployments is served");
        assert!(deployments["subresources"]
            .as_array()
            .is_some_and(|s| s.iter().any(|s| s["subresource"] == "scale")));
    }
}
