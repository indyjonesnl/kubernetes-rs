//! [`CompletionEnv`] backed by the cluster and the kubeconfig.
//!
//! The flag values parsed so far (`--namespace`, `--context`, `--kubeconfig`,
//! ...) are bound into a `ConfigFlags` like cobra binds them into the
//! factory before a completion function runs.

use super::funcs::{CompletionEnv, FlagValues};
use crate::config_flags::{build_api_client, loading_rules_for, resolve, ConfigFlags};
use crate::discovery::{ResourceMapping, RestMapper};
use crate::ops::{build_path, list_path};
use clap::{Args, FromArgMatches};
use kubernetes_rs_client::exec_auth::PluginPolicy;
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::future::Future;

/// Cluster-backed environment. Needs a multi-thread tokio runtime.
pub struct ClusterEnv {
    /// kuberc's credential plugin policy, as for every other command.
    pub plugin_policy: kubernetes_rs_client::exec_auth::PluginPolicy,
}

fn block_on<T>(f: impl Future<Output = T>) -> T {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
}

/// The `ConfigFlags` the parsed flag values describe.
fn config_flags(values: &FlagValues) -> ConfigFlags {
    let cmd = ConfigFlags::augment_args(clap::Command::new("kubectl").no_binary_name(true));
    let mut argv: Vec<String> = Vec::new();
    for (name, value) in values {
        if cmd
            .get_arguments()
            .any(|a| a.get_long() == Some(name.as_str()))
        {
            argv.push(format!("--{name}={value}"));
        }
    }
    cmd.try_get_matches_from(argv)
        .ok()
        .and_then(|m| ConfigFlags::from_arg_matches(&m).ok())
        .unwrap_or_default()
}

/// `ToRawKubeConfigLoader().Namespace()` + the client of the factory.
fn client(values: &FlagValues, policy: &PluginPolicy) -> Option<(ApiClient, String)> {
    let flags = config_flags(values);
    let config = loading_rules_for(&flags).load().ok()?;
    let mut resolved = resolve(&config, &flags.to_overrides()).ok()?;
    if let Some(exec) = resolved.auth_info.exec.as_mut() {
        exec.plugin_policy = policy.clone();
    }
    let client = build_api_client(&resolved).ok()?;
    let namespace = if resolved.namespace.is_empty() {
        "default".to_string()
    } else {
        resolved.namespace.clone()
    };
    Some((client, namespace))
}

/// Resolve `pods`, `deployments.apps`, `po`, ... like `RESTMapper.RESTMapping`.
///
/// Name completion goes through the resource builder, i.e. the factory's
/// `DeferredDiscoveryRESTMapper` (completion.go:496 `f.NewBuilder()`), so a miss
/// on a stale cache-backed mapper resets it and retries.
async fn resolve_mapping(
    client: &ApiClient,
    mapper: &mut RestMapper,
    resource: &str,
) -> Option<ResourceMapping> {
    mapper
        .retry_on_miss(client, |mapper| {
            if let Some(m) = mapper.resolve(resource) {
                return Some(m.clone());
            }
            // `<resource>.<group>`
            let (name, group) = resource.split_once('.')?;
            mapper
                .all()
                .iter()
                .find(|m| {
                    m.group == group
                        && (m.plural == name
                            || m.singular == name
                            || m.short_names.iter().any(|s| s == name))
                })
                .cloned()
        })
        .await
}

fn names_of(list: &Value) -> Vec<String> {
    list.get("items")
        .and_then(|i| i.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|i| i.pointer("/metadata/name").and_then(|n| n.as_str()))
                .map(String::from)
                .collect()
        })
        .unwrap_or_default()
}

fn strings_at(v: &Value, pointer: &str, key: &str) -> Vec<String> {
    v.pointer(pointer)
        .and_then(|a| a.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|e| e.get(key))
                .map(|e| match e {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .collect()
        })
        .unwrap_or_default()
}

async fn get_object(
    client: &ApiClient,
    mapper: &mut RestMapper,
    namespace: &str,
    resource: &str,
    name: &str,
) -> Option<Value> {
    let m = resolve_mapping(client, mapper, resource).await?;
    client
        .get::<Value>(&build_path(&m, Some(namespace), Some(name)))
        .await
        .ok()
}

impl CompletionEnv for ClusterEnv {
    fn plugin_path(&self) -> String {
        std::env::var("PATH").unwrap_or_default()
    }

    fn api_resources(&self, flags: &FlagValues) -> Vec<String> {
        let Some((client, _)) = client(flags, &self.plugin_policy) else {
            return Vec::new();
        };
        block_on(async {
            let Ok(mapper) = RestMapper::from_server(&client).await else {
                return Vec::new();
            };
            // `RunAPIResources` with `Verbs=["get"]`, sorted by group then
            // name (`sortableResource`, SortBy ""), printed as `name`:
            // `<resource>[.<group>]`.
            let mut res: Vec<&ResourceMapping> = mapper
                .all()
                .iter()
                .filter(|m| m.verbs.iter().any(|v| v == "get"))
                .collect();
            res.sort_by(|a, b| a.group.cmp(&b.group).then_with(|| a.plural.cmp(&b.plural)));
            res.into_iter()
                .map(|m| {
                    if m.group.is_empty() {
                        m.plural.clone()
                    } else {
                        format!("{}.{}", m.plural, m.group)
                    }
                })
                .collect()
        })
    }

    fn object_names(
        &self,
        flags: &FlagValues,
        resource: &str,
        namespace: Option<&str>,
    ) -> Vec<String> {
        let Some((client, default_ns)) = client(flags, &self.plugin_policy) else {
            return Vec::new();
        };
        let namespace = namespace.unwrap_or(&default_ns).to_string();
        block_on(async {
            let Ok(mut mapper) = RestMapper::from_server(&client).await else {
                return Vec::new();
            };
            let Some(m) = resolve_mapping(&client, &mut mapper, resource).await else {
                return Vec::new();
            };
            match client
                .get::<Value>(&list_path(&m, Some(&namespace), false))
                .await
            {
                Ok(list) => names_of(&list),
                Err(_) => Vec::new(),
            }
        })
    }

    fn containers(&self, flags: &FlagValues, pod: &str) -> Vec<String> {
        let Some((client, ns)) = client(flags, &self.plugin_policy) else {
            return Vec::new();
        };
        block_on(async {
            let Ok(mut mapper) = RestMapper::from_server(&client).await else {
                return Vec::new();
            };
            let Some(p) = get_object(&client, &mut mapper, &ns, "pod", pod).await else {
                return Vec::new();
            };
            let mut out = strings_at(&p, "/spec/initContainers", "name");
            out.extend(strings_at(&p, "/spec/containers", "name"));
            out
        })
    }

    fn pod_ports(&self, flags: &FlagValues, pod: &str) -> Vec<String> {
        let Some((client, ns)) = client(flags, &self.plugin_policy) else {
            return Vec::new();
        };
        block_on(async {
            let Ok(mut mapper) = RestMapper::from_server(&client).await else {
                return Vec::new();
            };
            let Some(p) = get_object(&client, &mut mapper, &ns, "pod", pod).await else {
                return Vec::new();
            };
            let mut out = Vec::new();
            for c in p
                .pointer("/spec/containers")
                .and_then(|c| c.as_array())
                .into_iter()
                .flatten()
            {
                out.extend(strings_at(c, "/ports", "containerPort"));
            }
            out
        })
    }

    fn service_ports(&self, flags: &FlagValues, service: &str) -> Vec<String> {
        let Some((client, ns)) = client(flags, &self.plugin_policy) else {
            return Vec::new();
        };
        block_on(async {
            let Ok(mut mapper) = RestMapper::from_server(&client).await else {
                return Vec::new();
            };
            match get_object(&client, &mut mapper, &ns, "service", service).await {
                Some(s) => strings_at(&s, "/spec/ports", "port"),
                None => Vec::new(),
            }
        })
    }

    /// `AttachablePodForObjectFn` (polymorphichelpers/attachablepodforobject.go):
    /// a pod is itself; otherwise the first of the pods the object's selector
    /// matches, sorted `Reverse(ActivePods)`.
    fn pod_for_resource(&self, flags: &FlagValues, resource: &str) -> Option<String> {
        let (client, ns) = client(flags, &self.plugin_policy)?;
        let (rtype, name) = resource.split_once('/')?;
        block_on(async {
            let mut mapper = RestMapper::from_server(&client).await.ok()?;
            let m = resolve_mapping(&client, &mut mapper, rtype).await?;
            let object = get_object(&client, &mut mapper, &ns, rtype, name).await?;
            if m.kind == "Pod" {
                return Some(name.to_string());
            }
            // `SelectorsForObject`: matchLabels/matchExpressions, or the plain
            // map of a ReplicationController / Service.
            let selector = if let Some(ml) = object.pointer("/spec/selector/matchLabels") {
                label_selector(ml, object.pointer("/spec/selector/matchExpressions"))
            } else if object
                .pointer("/spec/selector")
                .is_some_and(|s| s.is_object() && s.get("matchExpressions").is_none())
            {
                label_selector(object.pointer("/spec/selector")?, None)
            } else {
                label_selector(
                    &Value::Null,
                    object.pointer("/spec/selector/matchExpressions"),
                )
            }?;
            let pods_mapping = resolve_mapping(&client, &mut mapper, "pods").await?;
            let path = format!(
                "{}?labelSelector={}",
                list_path(&pods_mapping, Some(&ns), false),
                urlencode(&selector)
            );
            let list: Value = client.get(&path).await.ok()?;
            let mut pods: Vec<Value> = list.get("items")?.as_array()?.clone();
            if pods.is_empty() {
                return None;
            }
            // Reverse(ActivePods): the greatest first.
            pods.sort_by(|a, b| active_pods_cmp(b, a));
            pods[0]
                .pointer("/metadata/name")?
                .as_str()
                .map(String::from)
        })
    }

    fn contexts(&self, flags: &FlagValues) -> Vec<String> {
        raw_config(flags)
            .map(|c| c.contexts.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn clusters(&self, flags: &FlagValues) -> Vec<String> {
        raw_config(flags)
            .map(|c| c.clusters.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn users(&self, flags: &FlagValues) -> Vec<String> {
        raw_config(flags)
            .map(|c| c.auth_infos.keys().cloned().collect())
            .unwrap_or_default()
    }
}

fn raw_config(flags: &FlagValues) -> Option<crate::config_flags::Config> {
    loading_rules_for(&config_flags(flags)).load().ok()
}

/// `metav1.LabelSelectorAsSelector(...).String()` for the `matchLabels` map
/// and the `matchExpressions` of a selector.
fn label_selector(match_labels: &Value, expressions: Option<&Value>) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let Some(ml) = match_labels.as_object() {
        let mut kv: Vec<_> = ml.iter().collect();
        kv.sort_by(|a, b| a.0.cmp(b.0));
        for (k, v) in kv {
            parts.push(format!("{k}={}", v.as_str()?));
        }
    }
    for e in expressions.and_then(|e| e.as_array()).into_iter().flatten() {
        let key = e.get("key")?.as_str()?;
        let values: Vec<&str> = e
            .get("values")
            .and_then(|v| v.as_array())
            .map(|v| v.iter().filter_map(|s| s.as_str()).collect())
            .unwrap_or_default();
        parts.push(match e.get("operator")?.as_str()? {
            "In" => format!("{key} in ({})", values.join(",")),
            "NotIn" => format!("{key} notin ({})", values.join(",")),
            "Exists" => key.to_string(),
            "DoesNotExist" => format!("!{key}"),
            _ => return None,
        });
    }
    Some(parts.join(","))
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// `podutils.ActivePods.Less` (pkg/controller/controller_utils.go:741) as an
/// ordering: `Less(a, b)` is `Ordering::Less`.
fn active_pods_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let node = |p: &Value| {
        p.pointer("/spec/nodeName")
            .and_then(|n| n.as_str())
            .unwrap_or("")
            .to_string()
    };
    let (na, nb) = (node(a), node(b));
    // 1. Unassigned < assigned.
    if na != nb && (na.is_empty() || nb.is_empty()) {
        return if na.is_empty() {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    // 2. Pending < Unknown < Running.
    let phase = |p: &Value| match p.pointer("/status/phase").and_then(|n| n.as_str()) {
        Some("Pending") => 0,
        Some("Unknown") => 1,
        Some("Running") => 2,
        _ => 0,
    };
    if phase(a) != phase(b) {
        return phase(a).cmp(&phase(b));
    }
    // 3. Not ready < ready.
    let ready_cond = |p: &Value| {
        p.pointer("/status/conditions")
            .and_then(|c| c.as_array())
            .and_then(|c| {
                c.iter()
                    .find(|c| c.get("type").and_then(|t| t.as_str()) == Some("Ready"))
            })
            .cloned()
    };
    let is_ready = |p: &Value| {
        ready_cond(p).is_some_and(|c| c.get("status").and_then(|s| s.as_str()) == Some("True"))
    };
    if is_ready(a) != is_ready(b) {
        return if is_ready(a) {
            Ordering::Greater
        } else {
            Ordering::Less
        };
    }
    // 4. Ready: the latest ready is smaller (afterOrZero(a, b)).
    let time = |v: Option<Value>| {
        v.and_then(|c| {
            c.get("lastTransitionTime")
                .and_then(|t| t.as_str().map(String::from))
        })
    };
    if is_ready(a) && is_ready(b) {
        let (ta, tb) = (time(ready_cond(a)), time(ready_cond(b)));
        if ta != tb {
            return after_or_zero(&ta, &tb);
        }
    }
    // 5. Higher max restart count < lower: compareMaxContainerRestarts
    // (kubectl/pkg/util/podutils/podutils.go:194-230): regular containers
    // first, then restartable init-container sidecars.
    let restarts = |p: &Value| -> (i64, i64) {
        let max_of = |ptr: &str, only: Option<&std::collections::HashSet<String>>| {
            p.pointer(ptr)
                .and_then(|c| c.as_array())
                .map(|c| {
                    c.iter()
                        .filter(|s| {
                            only.is_none_or(|n| {
                                s.get("name")
                                    .and_then(|x| x.as_str())
                                    .is_some_and(|x| n.contains(x))
                            })
                        })
                        .filter_map(|s| s.get("restartCount").and_then(|r| r.as_i64()))
                        .max()
                        .unwrap_or(0)
                })
                .unwrap_or(0)
        };
        let sidecars: std::collections::HashSet<String> = p
            .pointer("/spec/initContainers")
            .and_then(|c| c.as_array())
            .map(|c| {
                c.iter()
                    .filter(|x| x.get("restartPolicy").and_then(|r| r.as_str()) == Some("Always"))
                    .filter_map(|x| x.get("name").and_then(|n| n.as_str()).map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        (
            max_of("/status/containerStatuses", None),
            max_of("/status/initContainerStatuses", Some(&sidecars)),
        )
    };
    let (ra, rb) = (restarts(a), restarts(b));
    if ra.0 != rb.0 {
        return rb.0.cmp(&ra.0);
    }
    if ra.1 != rb.1 {
        return rb.1.cmp(&ra.1);
    }
    // 6. Empty creation time < newer < older.
    let created = |p: &Value| {
        p.pointer("/metadata/creationTimestamp")
            .and_then(|t| t.as_str())
            .map(String::from)
    };
    let (ca, cb) = (created(a), created(b));
    if ca != cb {
        return after_or_zero(&ca, &cb);
    }
    Ordering::Equal
}

/// `afterOrZero(t1, t2)` as an ordering: a zero time is smaller, otherwise
/// the later one is smaller.
fn after_or_zero(a: &Option<String>, b: &Option<String>) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, _) => Ordering::Less,
        (_, None) => Ordering::Greater,
        (Some(x), Some(y)) => y.cmp(x),
    }
}

#[cfg(test)]
mod active_pods_tests {
    use super::active_pods_cmp;
    use serde_json::json;
    use std::cmp::Ordering;

    fn pod(sidecar_restarts: i64, regular: i64) -> serde_json::Value {
        json!({
            "spec": {"nodeName": "n", "initContainers": [
                {"name": "sc", "restartPolicy": "Always"},
                {"name": "plain"}]},
            "status": {"phase": "Running",
                "containerStatuses": [{"name": "c", "restartCount": regular}],
                "initContainerStatuses": [
                    {"name": "sc", "restartCount": sidecar_restarts},
                    {"name": "plain", "restartCount": 99}]},
            "metadata": {"creationTimestamp": "2026-01-01T00:00:00Z"}
        })
    }

    // podutils.go compareMaxContainerRestarts: sidecar restarts break a tie on
    // regular restarts; non-restartable init containers are ignored.
    #[test]
    fn sidecar_restarts_break_regular_restart_ties() {
        assert_eq!(active_pods_cmp(&pod(3, 1), &pod(1, 1)), Ordering::Less);
        assert_eq!(active_pods_cmp(&pod(1, 1), &pod(3, 1)), Ordering::Greater);
        assert_eq!(active_pods_cmp(&pod(2, 1), &pod(2, 1)), Ordering::Equal);
        assert_eq!(active_pods_cmp(&pod(0, 2), &pod(9, 1)), Ordering::Less);
    }
}
