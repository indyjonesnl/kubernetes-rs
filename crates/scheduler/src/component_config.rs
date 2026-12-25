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
//! Also `setDefaults_KubeSchedulerProfile` (v1/defaults.go:67-103): default
//! plugins are merged into each profile (`mergePlugins`) and a defaulted
//! `pluginConfig` entry is added for every enabled plugin that takes args.
//! Extenders are carried through verbatim.

use kubernetes_rs_common::go_duration::{format_go_duration, parse_go_duration};
use kubernetes_rs_validation_base::field::{self, ErrorList, Path};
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
    /// `DelayCacheUntilActive bool json:"delayCacheUntilActive,omitempty"`
    /// (kube-scheduler/config/v1/types.go:98).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delay_cache_until_active: bool,
    #[serde(default)]
    pub profiles: Vec<serde_yaml::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extenders: Vec<serde_yaml::Value>,
}

impl KubeSchedulerConfiguration {
    /// `SetDefaults_KubeSchedulerConfiguration` (v1/defaults.go:105-171) plus
    /// `RecommendedDefaultLeaderElectionConfiguration`.
    pub fn set_defaults(&mut self) {
        // Invalid profile input is rejected by `from_yaml` (try_set_defaults).
        let _ = self.try_set_defaults();
    }

    /// `set_defaults`, reporting malformed `plugins` / `pluginConfig` as the
    /// typed decode of `UniversalDecoder` does (configfile.go loadConfig).
    pub fn try_set_defaults(&mut self) -> Result<(), String> {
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
                // SchedulerName is a *string: null decodes to nil.
                if m.get(&key).is_none_or(|v| v.is_null()) {
                    m.insert(key, DEFAULT_SCHEDULER_NAME.into());
                }
            }
        }
        // "Add the default set of plugins and apply the configuration."
        let mut profile_err = Ok(());
        for (i, prof) in self.profiles.iter_mut().enumerate() {
            if let Err(e) = set_defaults_profile(prof) {
                profile_err = profile_err.and(Err(format!("profiles[{i}]: {e}")));
            }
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
        for (duration, default) in [
            (&mut le.lease_duration, "15s"),
            (&mut le.renew_deadline, "10s"),
            (&mut le.retry_period, "2s"),
        ] {
            // A zero duration is unset too.
            if duration.is_empty() || parse_go_duration(duration) == Ok(0) {
                *duration = default.to_owned();
            }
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
        profile_err
    }

    /// The parts of `ValidateKubeSchedulerConfiguration` on the client
    /// connection and the election (pkg/scheduler/apis/config/validation/
    /// validation.go:40-48), with
    /// `ValidateClientConnectionConfiguration` and
    /// `ValidateLeaderElectionConfiguration`
    /// (component-base/config/validation/validation.go). Run it on the
    /// defaulted configuration with the flags applied.
    pub fn validate_connection_and_leader_election(&self) -> ErrorList {
        let mut errs = ErrorList::new();
        let burst = self.client_connection.burst;
        if burst < 0 {
            errs.push(field::Error::invalid(
                &Path::new("clientConnection").child("burst"),
                i64::from(burst),
                "must be non-negative",
            ));
        }
        let le = &self.leader_election;
        if le.leader_elect != Some(true) {
            return errs;
        }
        let path = Path::new("leaderElection");
        // Decoding has rejected an unparsable duration.
        let durations = [
            ("leaseDuration", &le.lease_duration),
            ("renewDeadline", &le.renew_deadline),
            ("retryPeriod", &le.retry_period),
        ]
        .map(|(name, value)| (name, parse_go_duration(value).ok()));
        for (name, ns) in durations {
            if let Some(ns) = ns.filter(|ns| *ns <= 0) {
                errs.push(field::Error::invalid(
                    &path.child(name),
                    format_go_duration(ns),
                    "must be greater than zero",
                ));
            }
        }
        if let [(_, Some(lease)), (_, Some(renew)), _] = durations {
            if lease <= renew {
                // Upstream reports the renew deadline as the bad value.
                errs.push(field::Error::invalid(
                    &path.child("leaseDuration"),
                    format_go_duration(renew),
                    "must be greater than `RenewDeadline`",
                ));
            }
        }
        for (name, value) in [
            ("resourceLock", &le.resource_lock),
            ("resourceNamespace", &le.resource_namespace),
            ("resourceName", &le.resource_name),
        ] {
            if value.is_empty() {
                errs.push(field::Error::required(&path.child(name), ""));
            }
        }
        // "Only ResourceLock values with leases are allowed".
        if le.resource_lock != "leases" {
            errs.push(field::Error::invalid(
                &path.child("resourceLock"),
                le.resource_lock.clone(),
                "resourceLock value must be \"leases\"",
            ));
        }
        errs
    }

    /// Decode a YAML/JSON document and apply defaults (`loadConfig`, whose
    /// UniversalDecoder defaults on decode).
    pub fn from_yaml(data: &str) -> Result<Self, String> {
        let mut cfg: Self = serde_yaml::from_str(data).map_err(|e| e.to_string())?;
        // `metav1.Duration.UnmarshalJSON`: a malformed duration fails the
        // decode, also of a field a flag overrides.
        let le = &cfg.leader_election;
        for (name, value) in [
            ("leaseDuration", &le.lease_duration),
            ("renewDeadline", &le.renew_deadline),
            ("retryPeriod", &le.retry_period),
        ] {
            if !value.is_empty() {
                parse_go_duration(value).map_err(|e| format!("leaderElection.{name}: {e}"))?;
            }
        }
        cfg.try_set_defaults()?;
        Ok(cfg)
    }

    /// `encodeConfig`: the YAML form written by `--write-config-to`.
    pub fn to_yaml(&self) -> Result<String, String> {
        serde_yaml::to_string(self).map_err(|e| e.to_string())
    }
}

/// `setDefaults_KubeSchedulerProfile` (v1/defaults.go:67-103).
fn set_defaults_profile(prof: &mut serde_yaml::Value) -> Result<(), String> {
    use crate::framework_runtime::{default_plugins, merge_plugins, Plugins};
    use serde_yaml::Value;
    let Value::Mapping(m) = prof else {
        return Err("profile must be a mapping".to_owned());
    };
    // Typed fields of KubeSchedulerProfile (SchedulerName *string,
    // PercentageOfNodesToScore *int32) must decode.
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct ProfileFields {
        #[serde(default, rename = "schedulerName")]
        scheduler_name: Option<String>,
        #[serde(default, rename = "percentageOfNodesToScore")]
        percentage_of_nodes_to_score: Option<i32>,
    }
    let _: ProfileFields =
        serde_yaml::from_value(Value::Mapping(m.clone())).map_err(|e| e.to_string())?;
    let key = |s: &str| Value::String(s.to_owned());
    // prof.Plugins = mergePlugins(getDefaultPlugins(), prof.Plugins)
    let custom: Option<Plugins> = match m.get(key("plugins")) {
        None | Some(Value::Null) => None,
        Some(v) => Some(serde_yaml::from_value(v.clone()).map_err(|e| format!("plugins: {e}"))?),
    };
    let merged = merge_plugins(default_plugins(), custom.as_ref());
    m.insert(
        key("plugins"),
        serde_yaml::to_value(&merged).map_err(|e| e.to_string())?,
    );
    // Default the args of explicitly configured plugins; unknown (out-of-tree)
    // args are skipped, as upstream skips runtime.Unknown.
    let mut configs: Vec<Value> = match m.remove(key("pluginConfig")) {
        Some(Value::Sequence(s)) => s,
        None | Some(Value::Null) => Vec::new(),
        Some(_) => return Err("pluginConfig: must be a list".to_owned()),
    };
    let mut existing = std::collections::BTreeSet::new();
    for (i, pc) in configs.iter_mut().enumerate() {
        let Some(name) = pc.get("name").and_then(|n| n.as_str()).map(str::to_owned) else {
            return Err(format!("pluginConfig[{i}]: name is required"));
        };
        existing.insert(name.clone());
        // An absent args decodes like null: a no-op into the registered args
        // struct, which is then defaulted (decodeNestedObjects + scheme.Default).
        let args = pc.get("args").cloned().unwrap_or(Value::Null);
        if let Some(d) =
            default_args(&name, args).map_err(|e| format!("pluginConfig[{i}].args: {e}"))?
        {
            pc["args"] = d;
        }
    }
    // Append default configs for plugins that didn't have one explicitly set,
    // in sorted name order (pluginsNames).
    let mut names = std::collections::BTreeSet::new();
    let all = [
        &merged.multi_point,
        &merged.pre_filter,
        &merged.filter,
        &merged.post_filter,
        &merged.reserve,
        &merged.pre_score,
        &merged.score,
        &merged.pre_bind,
        &merged.bind,
        &merged.post_bind,
        &merged.permit,
        &merged.pre_enqueue,
        &merged.queue_sort,
    ];
    for set in all {
        for p in &set.enabled {
            names.insert(p.name.clone());
        }
    }
    for name in names {
        if existing.contains(&name) {
            continue;
        }
        if let Some(args) = default_args(&name, Value::Mapping(Default::default()))? {
            let mut pc = serde_yaml::Mapping::new();
            pc.insert(key("name"), Value::String(name));
            pc.insert(key("args"), args);
            configs.push(Value::Mapping(pc));
        }
    }
    if !configs.is_empty() {
        m.insert(key("pluginConfig"), Value::Sequence(configs));
    }
    Ok(())
}

/// `scheme.Default(args)` for the registered `<Plugin>Args` kinds
/// (kube-scheduler/config/v1/register.go:41-48), with the apiVersion/kind
/// upstream sets on the object. `None` for a plugin that takes no args.
fn default_args(name: &str, args: serde_yaml::Value) -> Result<Option<serde_yaml::Value>, String> {
    use crate::scheduler_config::*;
    use kubernetes_rs_common::feature_gates::{enabled, Feature};
    fn go<T: serde::de::DeserializeOwned + Serialize>(
        args: serde_yaml::Value,
        f: impl FnOnce(&mut T),
    ) -> Result<Option<serde_yaml::Value>, String> {
        let mut a: T = serde_yaml::from_value(args).map_err(|e| e.to_string())?;
        f(&mut a);
        serde_yaml::to_value(&a)
            .map(Some)
            .map_err(|e| e.to_string())
    }
    // TypeMeta of the args object (set by a prior encode); not an args field.
    const KNOWN: [&str; 8] = [
        "DefaultPreemption",
        "InterPodAffinity",
        "NodeAffinity",
        "NodeResourcesBalancedAllocation",
        "NodeResourcesFit",
        "PodTopologySpread",
        "VolumeBinding",
        "DynamicResources",
    ];
    // decodeNestedObjects skips an unregistered (out-of-tree) plugin: its args
    // are preserved raw with no GVK requirement.
    if !KNOWN.contains(&name) {
        return Ok(None);
    }
    // A JSON null decodes into the args struct as a no-op in Go.
    let mut args = match args {
        serde_yaml::Value::Null => serde_yaml::Value::Mapping(Default::default()),
        a => a,
    };
    if let serde_yaml::Value::Mapping(m) = &mut args {
        // Explicit TypeMeta must match the expected GVK (the nested decoder
        // defaults to it); an absent one is accepted.
        if let Some(av) = m.remove("apiVersion") {
            if av.as_str() != Some(API_VERSION) {
                return Err(format!("unexpected apiVersion {av:?}, want {API_VERSION}"));
            }
        }
        if let Some(k) = m.remove("kind") {
            if k.as_str() != Some(format!("{name}Args").as_str()) {
                return Err(format!("unexpected kind {k:?}, want {name}Args"));
            }
        }
    }
    let Some(mut v) = (match name {
        "DefaultPreemption" => go::<DefaultPreemptionArgs>(args, |a| a.set_defaults()),
        "InterPodAffinity" => go::<InterPodAffinityArgs>(args, |a| a.set_defaults()),
        "NodeAffinity" => go::<NodeAffinityArgs>(args, |_| {}),
        "NodeResourcesBalancedAllocation" => {
            go::<NodeResourcesBalancedAllocationArgs>(args, |a| a.set_defaults())
        }
        "NodeResourcesFit" => go::<NodeResourcesFitArgs>(args, |a| a.set_defaults()),
        "PodTopologySpread" => go::<PodTopologySpreadArgs>(args, |a| a.set_defaults()),
        "VolumeBinding" => go::<VolumeBindingArgs>(args, |a| {
            a.set_defaults(enabled(Feature::StorageCapacityScoring))
        }),
        "DynamicResources" => go::<DynamicResourcesArgs>(args, |a| {
            a.set_defaults(DynamicResourcesFeatures::from_gates())
        }),
        _ => Ok(None),
    })?
    else {
        return Ok(None);
    };
    if let serde_yaml::Value::Mapping(m) = &mut v {
        let mut out = serde_yaml::Mapping::new();
        out.insert("apiVersion".into(), API_VERSION.into());
        out.insert("kind".into(), format!("{name}Args").into());
        out.extend(std::mem::take(m));
        return Ok(Some(serde_yaml::Value::Mapping(out)));
    }
    Ok(Some(v))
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
    fn delay_cache_until_active_round_trips() {
        let cfg = KubeSchedulerConfiguration::from_yaml("delayCacheUntilActive: true").unwrap();
        assert!(cfg.delay_cache_until_active);
        assert!(cfg
            .to_yaml()
            .unwrap()
            .contains("delayCacheUntilActive: true"));
    }

    #[test]
    fn default_plugins_and_plugin_config_are_completed() {
        let y = KubeSchedulerConfiguration::from_yaml("{}")
            .unwrap()
            .to_yaml()
            .unwrap();
        assert!(y.contains("multiPoint:"), "{y}");
        assert!(y.contains("name: PrioritySort"), "{y}");
        assert!(y.contains("kind: DefaultPreemptionArgs"), "{y}");
        assert!(y.contains("minCandidateNodesPercentage: 10"), "{y}");
        assert!(y.contains("kind: NodeResourcesFitArgs"), "{y}");
        assert!(y.contains("kind: VolumeBindingArgs"), "{y}");
        assert!(y.contains("bindTimeoutSeconds: 600"), "{y}");
    }

    #[test]
    fn explicit_plugin_args_are_defaulted_not_duplicated() {
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "profiles:\n- pluginConfig:\n  - name: InterPodAffinity\n    args: {}\n",
        )
        .unwrap();
        let n = cfg.profiles[0]["pluginConfig"]
            .as_sequence()
            .unwrap()
            .iter()
            .filter(|p| p["name"].as_str() == Some("InterPodAffinity"))
            .count();
        assert_eq!(n, 1);
        assert!(cfg.to_yaml().unwrap().contains("hardPodAffinityWeight: 1"));
    }

    #[test]
    fn malformed_plugins_and_plugin_config_are_rejected() {
        for bad in [
            "profiles:\n- plugins: invalid\n",
            "profiles:\n- pluginConfig: nope\n",
            "profiles:\n- pluginConfig:\n  - name: NodeResourcesFit\n    args: 5\n",
            "profiles:\n- pluginConfig:\n  - args: {}\n",
        ] {
            assert!(KubeSchedulerConfiguration::from_yaml(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn null_args_and_null_scheduler_name_get_defaults() {
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "profiles:\n- schedulerName: null\n  pluginConfig:\n  - name: NodeResourcesFit\n    args: null\n",
        )
        .unwrap();
        assert_eq!(
            cfg.profiles[0]["schedulerName"],
            serde_yaml::Value::from(DEFAULT_SCHEDULER_NAME)
        );
        assert!(cfg.to_yaml().unwrap().contains("scoringStrategy:"));
        let empty =
            KubeSchedulerConfiguration::from_yaml("profiles:\n- schedulerName: ''\n").unwrap();
        assert_eq!(
            empty.profiles[0]["schedulerName"],
            serde_yaml::Value::from("")
        );
    }

    #[test]
    fn out_of_tree_args_keep_their_own_type_meta_and_bad_profile_types_fail() {
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "profiles:\n- pluginConfig:\n  - name: MyPlugin\n    args:\n      apiVersion: my.io/v1\n      kind: Foo\n",
        )
        .unwrap();
        assert!(cfg.to_yaml().unwrap().contains("my.io/v1"));
        for bad in [
            "profiles:\n- schedulerName: 123\n",
            "profiles:\n- percentageOfNodesToScore: abc\n",
        ] {
            assert!(KubeSchedulerConfiguration::from_yaml(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn plugin_config_without_args_is_defaulted() {
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "profiles:\n- pluginConfig:\n  - name: NodeResourcesFit\n",
        )
        .unwrap();
        let fit = cfg.profiles[0]["pluginConfig"]
            .as_sequence()
            .unwrap()
            .iter()
            .find(|p| p["name"].as_str() == Some("NodeResourcesFit"))
            .unwrap();
        assert!(fit["args"]["scoringStrategy"].is_mapping());
        assert_eq!(fit["args"]["kind"].as_str(), Some("NodeResourcesFitArgs"));
    }

    #[test]
    fn mismatched_args_type_meta_is_rejected() {
        for bad in [
            "profiles:\n- pluginConfig:\n  - name: NodeResourcesFit\n    args:\n      kind: VolumeBindingArgs\n",
            "profiles:\n- pluginConfig:\n  - name: NodeResourcesFit\n    args:\n      apiVersion: v2\n",
        ] {
            assert!(KubeSchedulerConfiguration::from_yaml(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn yaml_round_trip_is_stable() {
        let cfg = KubeSchedulerConfiguration::from_yaml("{}").unwrap();
        let again = KubeSchedulerConfiguration::from_yaml(&cfg.to_yaml().unwrap()).unwrap();
        assert_eq!(cfg, again);
    }
}
