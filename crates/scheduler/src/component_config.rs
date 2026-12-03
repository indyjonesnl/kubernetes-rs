//! Typed, defaulted `KubeSchedulerConfiguration` (the object upstream serves on
//! `/configz` and writes with `--write-config-to`).
//!
//! Ported from:
//! - `staging/src/k8s.io/kube-scheduler/config/v1/types.go` `KubeSchedulerConfiguration`
//! - `pkg/scheduler/apis/config/v1/defaults.go` `SetDefaults_KubeSchedulerConfiguration`
//! - `staging/src/k8s.io/component-base/config/v1alpha1/defaults.go`
//!   `RecommendedDefaultLeaderElectionConfiguration`
//! - `cmd/kube-scheduler/app/options/configfile.go` `LogOrWriteConfig`/`encodeConfig`
//!
//! Slices of #4930: the top-level scalar/struct fields, the default profile
//! name, and `profiles[].plugins` default-plugin merging
//! (`setDefaults_KubeSchedulerProfile`). Per-plugin `pluginConfig` defaults are
//! not rendered yet; extenders are carried through verbatim.

use serde::{Deserialize, Serialize};

pub const API_VERSION: &str = "kubescheduler.config.k8s.io/v1";
pub const KIND: &str = "KubeSchedulerConfiguration";
/// `configv1.SchedulerDefaultLockObjectNamespace` / `...Name`
/// (kube-scheduler/config/v1/types.go).
pub const DEFAULT_LOCK_NAMESPACE: &str = "kube-system";
pub const DEFAULT_LOCK_NAME: &str = "kube-scheduler";
pub const DEFAULT_SCHEDULER_NAME: &str = "default-scheduler";

/// `componentbaseconfigv1alpha1.LeaderElectionConfiguration`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaderElectionConfiguration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader_elect: Option<bool>,
    #[serde(default)]
    pub lease_duration: String,
    #[serde(default)]
    pub renew_deadline: String,
    #[serde(default)]
    pub retry_period: String,
    #[serde(default)]
    pub resource_lock: String,
    #[serde(default)]
    pub resource_name: String,
    #[serde(default)]
    pub resource_namespace: String,
}

/// `componentbaseconfigv1alpha1.ClientConnectionConfiguration`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientConnectionConfiguration {
    #[serde(default)]
    pub kubeconfig: String,
    #[serde(default)]
    pub accept_content_types: String,
    #[serde(default)]
    pub content_type: String,
    #[serde(default, rename = "qps")]
    pub qps: f32,
    #[serde(default)]
    pub burst: i32,
}

/// `configv1.KubeSchedulerConfiguration`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeSchedulerConfiguration {
    #[serde(default)]
    pub api_version: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<i32>,
    #[serde(default)]
    pub leader_election: LeaderElectionConfiguration,
    #[serde(default)]
    pub client_connection: ClientConnectionConfiguration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_profiling: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_contention_profiling: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percentage_of_nodes_to_score: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_initial_backoff_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_max_backoff_seconds: Option<i64>,
    #[serde(default)]
    pub profiles: Vec<serde_yaml::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extenders: Vec<serde_yaml::Value>,
}

impl KubeSchedulerConfiguration {
    /// `SetDefaults_KubeSchedulerConfiguration` (v1/defaults.go:105-171) plus
    /// `RecommendedDefaultLeaderElectionConfiguration`.
    pub fn set_defaults(&mut self) {
        if self.api_version.is_empty() {
            self.api_version = API_VERSION.to_owned();
        }
        if self.kind.is_empty() {
            self.kind = KIND.to_owned();
        }
        if self.parallelism.is_none() {
            self.parallelism = Some(16);
        }
        if self.profiles.is_empty() {
            self.profiles
                .push(serde_yaml::Value::Mapping(Default::default()));
        }
        // "Only apply a default scheduler name when there is a single profile."
        if self.profiles.len() == 1 {
            if let serde_yaml::Value::Mapping(m) = &mut self.profiles[0] {
                let key = serde_yaml::Value::String("schedulerName".into());
                if !m.contains_key(&key) {
                    m.insert(key, DEFAULT_SCHEDULER_NAME.into());
                }
            }
        }
        for profile in &mut self.profiles {
            set_defaults_profile_plugins(profile);
        }
        if self.percentage_of_nodes_to_score.is_none() {
            // config.DefaultPercentageOfNodesToScore
            self.percentage_of_nodes_to_score = Some(0);
        }
        let le = &mut self.leader_election;
        if le.resource_lock.is_empty() {
            le.resource_lock = "leases".to_owned();
        }
        if le.resource_namespace.is_empty() {
            le.resource_namespace = DEFAULT_LOCK_NAMESPACE.to_owned();
        }
        if le.resource_name.is_empty() {
            le.resource_name = DEFAULT_LOCK_NAME.to_owned();
        }
        let cc = &mut self.client_connection;
        if cc.content_type.is_empty() {
            cc.content_type = "application/vnd.kubernetes.protobuf".to_owned();
        }
        if cc.qps == 0.0 {
            cc.qps = 50.0;
        }
        if cc.burst == 0 {
            cc.burst = 100;
        }
        // RecommendedDefaultLeaderElectionConfiguration
        if le.lease_duration.is_empty() {
            le.lease_duration = "15s".to_owned();
        }
        if le.renew_deadline.is_empty() {
            le.renew_deadline = "10s".to_owned();
        }
        if le.retry_period.is_empty() {
            le.retry_period = "2s".to_owned();
        }
        if le.leader_elect.is_none() {
            le.leader_elect = Some(true);
        }
        if self.pod_initial_backoff_seconds.is_none() {
            self.pod_initial_backoff_seconds = Some(1);
        }
        if self.pod_max_backoff_seconds.is_none() {
            self.pod_max_backoff_seconds = Some(10);
        }
        if self.enable_profiling.is_none() {
            self.enable_profiling = Some(true);
        }
        if self.enable_profiling == Some(true) && self.enable_contention_profiling.is_none() {
            self.enable_contention_profiling = Some(true);
        }
    }

    /// Decode a YAML/JSON document and apply defaults (`loadConfig`, whose
    /// UniversalDecoder defaults on decode).
    pub fn from_yaml(data: &str) -> Result<Self, String> {
        let mut cfg: Self = serde_yaml::from_str(data).map_err(|e| e.to_string())?;
        cfg.set_defaults();
        Ok(cfg)
    }

    /// `encodeConfig`: the YAML form written by `--write-config-to`.
    pub fn to_yaml(&self) -> Result<String, String> {
        serde_yaml::to_string(self).map_err(|e| e.to_string())
    }
}

/// The plugin half of `setDefaults_KubeSchedulerProfile` (v1/defaults.go:70-72):
/// `prof.Plugins = mergePlugins(logger, getDefaultPlugins(), prof.Plugins)`.
/// A profile whose `plugins` cannot be decoded is left untouched (validation
/// reports it). Per-plugin `pluginConfig` defaults (defaults.go:73-102) are
/// not rendered yet.
fn set_defaults_profile_plugins(profile: &mut serde_yaml::Value) {
    use crate::framework_runtime::{default_plugins, merge_plugins, Plugins};
    let serde_yaml::Value::Mapping(m) = profile else {
        return;
    };
    let key = serde_yaml::Value::String("plugins".into());
    let custom: Option<Plugins> = match m.get(&key) {
        None | Some(serde_yaml::Value::Null) => None,
        Some(v) => match serde_yaml::from_value(v.clone()) {
            Ok(p) => Some(p),
            Err(_) => return,
        },
    };
    let merged = merge_plugins(default_plugins(), custom.as_ref());
    if let Ok(v) = serde_yaml::to_value(&merged) {
        m.insert(key, v);
    }
    set_defaults_plugin_config(m, &merged);
}

/// Decode `existing` (or start from the zero value), apply the plugin's
/// `SetDefaults_*Args`, and encode it again.
fn default_args<T>(
    existing: Option<&serde_yaml::Value>,
    defaults: impl FnOnce(&mut T),
) -> Option<serde_yaml::Value>
where
    T: Default + serde::de::DeserializeOwned + Serialize,
{
    let mut args: T = match existing {
        Some(v) => serde_yaml::from_value(v.clone()).ok()?,
        None => T::default(),
    };
    defaults(&mut args);
    let mut out = serde_yaml::to_value(&args).ok()?;
    omit_empty(&mut out);
    // The typed args carry no TypeMeta: keep the `kind`/`apiVersion` the
    // document had.
    if let (Some(serde_yaml::Value::Mapping(old)), serde_yaml::Value::Mapping(new)) =
        (existing, &mut out)
    {
        for k in ["kind", "apiVersion"] {
            if let Some(v) = old.get(k) {
                new.insert(k.into(), v.clone());
            }
        }
    }
    Some(out)
}

/// Go's `omitempty` on the pointer and slice fields of the versioned args: a
/// nil pointer and an empty slice are not rendered.
fn omit_empty(v: &mut serde_yaml::Value) {
    if let serde_yaml::Value::Mapping(m) = v {
        m.retain(|_, x| {
            !matches!(x, serde_yaml::Value::Null)
                && !matches!(x, serde_yaml::Value::Sequence(s) if s.is_empty())
        });
        for (_, x) in m.iter_mut() {
            omit_empty(x);
        }
    }
}

/// `scheme.Default` of one plugin's args by name (`GetPluginArgConversionScheme`
/// registers `<Name>Args` for these plugins); `None` for a plugin without args.
fn default_plugin_args(
    name: &str,
    existing: Option<&serde_yaml::Value>,
) -> Option<serde_yaml::Value> {
    use crate::scheduler_config::*;
    match name {
        "DefaultPreemption" => {
            default_args::<DefaultPreemptionArgs>(existing, |a| a.set_defaults())
        }
        "InterPodAffinity" => default_args::<InterPodAffinityArgs>(existing, |a| a.set_defaults()),
        "NodeAffinity" => default_args::<NodeAffinityArgs>(existing, |_| {}),
        "NodeResourcesBalancedAllocation" => {
            default_args::<NodeResourcesBalancedAllocationArgs>(existing, |a| a.set_defaults())
        }
        "NodeResourcesFit" => default_args::<NodeResourcesFitArgs>(existing, |a| a.set_defaults()),
        "PodTopologySpread" => {
            default_args::<PodTopologySpreadArgs>(existing, |a| a.set_defaults())
        }
        "VolumeBinding" => default_args::<VolumeBindingArgs>(existing, |a| {
            a.set_defaults(kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::StorageCapacityScoring,
            ))
        }),
        "DynamicResources" => default_args::<DynamicResourcesArgs>(existing, |a| {
            a.set_defaults(DynamicResourcesFeatures::from_gates())
        }),
        _ => None,
    }
}

/// The `pluginConfig` half of `setDefaults_KubeSchedulerProfile`
/// (v1/defaults.go:73-102): default the args of every configured plugin, then
/// "append default configs for plugins that didn't have one explicitly set"
/// for each enabled plugin (`pluginsNames`, sorted) that has an args type.
fn set_defaults_plugin_config(
    profile: &mut serde_yaml::Mapping,
    plugins: &crate::framework_runtime::Plugins,
) {
    let key = serde_yaml::Value::String("pluginConfig".into());
    let mut configs: Vec<serde_yaml::Value> = match profile.get(&key) {
        Some(serde_yaml::Value::Sequence(s)) => s.clone(),
        _ => Vec::new(),
    };
    let mut existing = std::collections::BTreeSet::new();
    for c in &mut configs {
        let serde_yaml::Value::Mapping(m) = c else {
            continue;
        };
        let Some(name) = m.get("name").and_then(|n| n.as_str()).map(str::to_owned) else {
            continue;
        };
        existing.insert(name.clone());
        if let Some(args) = m.get("args").cloned() {
            if let Some(d) = default_plugin_args(&name, Some(&args)) {
                m.insert("args".into(), d);
            }
        }
    }
    // `pluginsNames`: every enabled plugin of every extension point.
    let mut names = std::collections::BTreeSet::new();
    for set in std::iter::once(&plugins.multi_point).chain(
        crate::framework_runtime::ExtensionPoint::ALL
            .iter()
            .map(|ep| plugins.set(*ep)),
    ) {
        names.extend(set.enabled.iter().map(|p| p.name.clone()));
    }
    for name in names {
        if existing.contains(&name) {
            continue;
        }
        let Some(serde_yaml::Value::Mapping(mut args)) = default_plugin_args(&name, None) else {
            continue;
        };
        args.insert("kind".into(), format!("{name}Args").into());
        args.insert("apiVersion".into(), API_VERSION.into());
        let mut entry = serde_yaml::Mapping::new();
        entry.insert("name".into(), name.into());
        entry.insert("args".into(), serde_yaml::Value::Mapping(args));
        configs.push(serde_yaml::Value::Mapping(entry));
    }
    if !configs.is_empty() {
        profile.insert(key, serde_yaml::Value::Sequence(configs));
    }
}

/// `LogOrWriteConfig` write half: write the defaulted configuration to `file`.
/// The caller exits the process afterwards (configfile.go:97-108).
pub fn write_config(file: &str, cfg: &KubeSchedulerConfiguration) -> Result<(), String> {
    std::fs::write(file, cfg.to_yaml()?).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_config_gets_upstream_defaults() {
        let cfg = KubeSchedulerConfiguration::from_yaml("{}").unwrap();
        assert_eq!(cfg.api_version, API_VERSION);
        assert_eq!(cfg.kind, KIND);
        assert_eq!(cfg.parallelism, Some(16));
        assert_eq!(cfg.pod_initial_backoff_seconds, Some(1));
        assert_eq!(cfg.pod_max_backoff_seconds, Some(10));
        assert_eq!(cfg.client_connection.qps, 50.0);
        assert_eq!(cfg.client_connection.burst, 100);
        assert_eq!(cfg.leader_election.resource_lock, "leases");
        assert_eq!(cfg.leader_election.resource_name, "kube-scheduler");
        assert_eq!(cfg.leader_election.lease_duration, "15s");
        assert_eq!(cfg.leader_election.leader_elect, Some(true));
        assert_eq!(cfg.enable_profiling, Some(true));
        assert_eq!(cfg.enable_contention_profiling, Some(true));
        assert_eq!(cfg.profiles.len(), 1);
        assert_eq!(
            cfg.profiles[0]["schedulerName"],
            serde_yaml::Value::from(DEFAULT_SCHEDULER_NAME)
        );
    }

    #[test]
    fn explicit_values_survive_and_multi_profile_gets_no_default_name() {
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "parallelism: 4\nenableProfiling: false\nprofiles:\n- schedulerName: a\n- schedulerName: b\n",
        )
        .unwrap();
        assert_eq!(cfg.parallelism, Some(4));
        assert_eq!(cfg.enable_profiling, Some(false));
        assert_eq!(cfg.enable_contention_profiling, None);
        assert_eq!(cfg.profiles.len(), 2);
    }

    #[test]
    fn yaml_round_trip_is_stable() {
        let cfg = KubeSchedulerConfiguration::from_yaml("{}").unwrap();
        let again = KubeSchedulerConfiguration::from_yaml(&cfg.to_yaml().unwrap()).unwrap();
        assert_eq!(cfg, again);
    }

    #[test]
    fn profile_plugins_merge_defaults_and_custom() {
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "profiles:\n- schedulerName: a\n  plugins:\n    multiPoint:\n      disabled:\n      - name: ImageLocality\n      enabled:\n      - name: NodeAffinity\n        weight: 9\n",
        )
        .unwrap();
        let plugins: crate::framework_runtime::Plugins =
            serde_yaml::from_value(cfg.profiles[0]["plugins"].clone()).unwrap();
        let names: Vec<_> = plugins
            .multi_point
            .enabled
            .iter()
            .map(|p| p.name.as_str())
            .collect();
        assert!(!names.contains(&"ImageLocality"));
        assert!(names.contains(&"DefaultBinder"));
        let na = plugins
            .multi_point
            .enabled
            .iter()
            .find(|p| p.name == "NodeAffinity")
            .unwrap();
        assert_eq!(na.weight, Some(9));
        assert_eq!(plugins.multi_point.disabled[0].name, "ImageLocality");
    }

    #[test]
    fn profile_without_plugins_gets_default_plugins() {
        let cfg = KubeSchedulerConfiguration::from_yaml("").unwrap();
        let plugins: crate::framework_runtime::Plugins =
            serde_yaml::from_value(cfg.profiles[0]["plugins"].clone()).unwrap();
        assert_eq!(plugins, crate::framework_runtime::default_plugins());
    }

    #[test]
    fn default_plugin_config_is_appended_and_explicit_args_are_defaulted() {
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "profiles:\n- pluginConfig:\n  - name: DefaultPreemption\n    args:\n      minCandidateNodesAbsolute: 7\n",
        )
        .unwrap();
        let pc = cfg.profiles[0]["pluginConfig"].as_sequence().unwrap();
        let by_name = |n: &str| pc.iter().find(|c| c["name"] == n).unwrap();
        // Explicit arg kept, the other defaulted.
        assert_eq!(
            by_name("DefaultPreemption")["args"]["minCandidateNodesAbsolute"],
            7
        );
        assert_eq!(
            by_name("DefaultPreemption")["args"]["minCandidateNodesPercentage"],
            10
        );
        // Absent plugin config appended with kind and apiVersion.
        let ipa = by_name("InterPodAffinity");
        assert_eq!(ipa["args"]["hardPodAffinityWeight"], 1);
        assert_eq!(ipa["args"]["kind"], "InterPodAffinityArgs");
        assert_eq!(ipa["args"]["apiVersion"], API_VERSION);
        assert_eq!(
            by_name("PodTopologySpread")["args"]["defaultingType"],
            "System"
        );
        // Plugins without an args type get none.
        assert!(pc.iter().all(|c| c["name"] != "NodePorts"));
        // Idempotent through a write/read cycle.
        let again = KubeSchedulerConfiguration::from_yaml(&cfg.to_yaml().unwrap()).unwrap();
        assert_eq!(again.profiles, cfg.profiles);
    }
}
