use crate::cri_runtime::translate::CpuCfs;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use kubernetes_rs_common::resources::Taint;

/// `ShutdownGracePeriodByPodPriority` (pkg/kubelet/apis/config/types.go:798-804):
/// the shutdown grace period for pods whose priority falls in this band.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShutdownGracePeriodByPodPriority {
    /// `priority` is the priority value associated with the shutdown grace period.
    #[serde(default)]
    pub priority: i32,
    /// `shutdownGracePeriodSeconds` is the shutdown grace period in seconds.
    #[serde(default)]
    pub shutdown_grace_period_seconds: i64,
}

/// Go's `omitempty` drops empty strings, slices and maps when encoding, so a
/// fixture produced by upstream never carries them. Presence is still kept in
/// memory (`Some("")`) where defaulting or validation reads it; only the
/// serialized form follows upstream (conformance/kubelet-config oracle
/// `encoded` output).
mod omit_empty {
    pub fn str(v: &Option<String>) -> bool {
        v.as_deref().is_none_or(str::is_empty)
    }
    pub fn coll<T: IsEmptyColl>(v: &Option<T>) -> bool {
        v.as_ref().is_none_or(|v| v.is_empty_coll())
    }
    pub trait IsEmptyColl {
        fn is_empty_coll(&self) -> bool;
    }
    impl<K, V> IsEmptyColl for std::collections::HashMap<K, V> {
        fn is_empty_coll(&self) -> bool {
            self.is_empty()
        }
    }
    impl<K, V> IsEmptyColl for std::collections::BTreeMap<K, V> {
        fn is_empty_coll(&self) -> bool {
            self.is_empty()
        }
    }
    impl<T> IsEmptyColl for Vec<T> {
        fn is_empty_coll(&self) -> bool {
            self.is_empty()
        }
    }
}

/// `MemoryReservation` (pkg/kubelet/apis/config/types.go:793-796): the memory
/// reservation of different types for each NUMA node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryReservation {
    /// `numaNode` is the NUMA node id the reservation applies to.
    #[serde(default)]
    pub numa_node: i32,
    /// `limits` is the per-resource list of reserved amounts. Values are
    /// resource quantities ("1Gi", "100Mi") in the canonical form upstream
    /// uses; invalid quantities are rejected at decode time.
    // No omitempty upstream (`json:"limits"`): a nil list encodes as null.
    #[serde(
        default,
        serialize_with = "kubernetes_rs_common::quantity::wire::serialize_opt_map",
        deserialize_with = "kubernetes_rs_common::quantity::wire::deserialize_opt_map"
    )]
    pub limits: Option<std::collections::HashMap<String, String>>,
}

/// `MemorySwapConfiguration` (v1beta1/types.go:1030-1039): only
/// `swapBehavior` ("", "NoSwap" or "LimitedSwap"; see validation).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemorySwapConfiguration {
    /// `swapBehavior` (empty = default: no swap; "NoSwap" workloads can not use
    /// swap; "LimitedSwap": workload swap usage is limited, proportionate to
    /// the container's memory request).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub swap_behavior: String,
}

/// `DefaultMemoryThrottlingFactor` (v1beta1/defaults.go:44).
pub const DEFAULT_MEMORY_THROTTLING_FACTOR: f64 = 0.9;

const CONFIG_API_VERSION: &str = "kubelet.config.k8s.io/v1beta1";
const CONFIG_KIND: &str = "KubeletConfiguration";

fn read_yaml(path: &Path) -> Result<serde_json::Value> {
    let contents = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read config file: {path:?}"))?;
    serde_yaml::from_str(&contents)
        .with_context(|| format!("Failed to parse config file: {path:?}"))
}

/// The `*.conf` files under `dir`, in `filepath.WalkDir` order.
fn find_drop_ins(dir: &Path, found: &mut Vec<PathBuf>) -> std::io::Result<()> {
    let mut entries = std::fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        if entry.file_type()?.is_dir() {
            find_drop_ins(&entry.path(), found)?;
        } else if entry.file_name().to_string_lossy().ends_with(".conf") {
            found.push(entry.path());
        }
    }
    Ok(())
}

/// The GroupVersionKind a drop-in must name (server.go:345-354).
fn check_drop_in_kind(config: &serde_json::Value) -> Result<()> {
    let field = |name: &str| {
        config
            .get(name)
            .and_then(|v| v.as_str())
            .filter(|v| !v.is_empty())
    };
    let Some(kind) = field("kind") else {
        anyhow::bail!("Object 'Kind' is missing");
    };
    let Some(api_version) = field("apiVersion") else {
        anyhow::bail!("Object 'apiVersion' is missing");
    };
    if api_version != CONFIG_API_VERSION || kind != CONFIG_KIND {
        anyhow::bail!("unknown apiVersion/kind: {api_version}, Kind={kind}");
    }
    Ok(())
}

/// RFC 7386, as `jsonpatch.MergePatch`: objects merge by key, `null` removes,
/// anything else replaces.
fn json_merge_patch(target: &mut serde_json::Value, patch: serde_json::Value) {
    let serde_json::Value::Object(patch) = patch else {
        *target = patch;
        return;
    };
    if !target.is_object() {
        *target = serde_json::Value::Object(Default::default());
    }
    if let Some(target) = target.as_object_mut() {
        for (key, value) in patch {
            if value.is_null() {
                target.remove(&key);
            } else {
                json_merge_patch(target.entry(key).or_insert(serde_json::Value::Null), value);
            }
        }
    }
}

/// KubeletConfiguration contains the configuration for the Kubelet
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletConfiguration {
    /// API version of the configuration
    #[serde(default = "default_api_version")]
    pub api_version: String,

    /// Kind of the configuration
    #[serde(default = "default_kind")]
    pub kind: String,

    /// Root directory for managing kubelet files
    /// (volume data, plugin state, etc.)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_dir: Option<String>,

    /// Directory path for managing volume data
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_dir: Option<String>,

    /// Directory where volume plugins are installed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_plugin_dir: Option<String>,

    /// `staticPodPath` (v1beta1/types.go): directory or file of static pod
    /// manifests. Unset or empty disables the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub static_pod_path: Option<String>,

    /// How frequently to sync pod state. A `metav1.Duration`: a Go duration
    /// string such as `"1m0s"` or `"500ms"`; zero means "unset" (upstream
    /// `SetDefaults_KubeletConfiguration`,
    /// `pkg/kubelet/apis/config/v1beta1/defaults.go`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub sync_frequency: Option<i64>,

    /// `fileCheckFrequency` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub file_check_frequency: Option<i64>,

    /// `staticPodURL`: manifest URL polled for static pods
    /// (`kubeCfg.StaticPodURL`, pkg/kubelet/kubelet.go:388).
    #[serde(
        rename = "staticPodURL",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub static_pod_url: Option<String>,

    /// `staticPodURLHeader`: HTTP headers sent when fetching `staticPodURL`
    /// (`kubeCfg.StaticPodURLHeader`, pkg/kubelet/kubelet.go:366-373).
    #[serde(
        rename = "staticPodURLHeader",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub static_pod_url_header: Option<std::collections::BTreeMap<String, Vec<String>>>,

    /// `httpCheckFrequency` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub http_check_frequency: Option<i64>,

    /// `streamingConnectionIdleTimeout` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub streaming_connection_idle_timeout: Option<i64>,

    /// `nodeStatusUpdateFrequency` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub node_status_update_frequency: Option<i64>,

    /// `nodeStatusReportFrequency` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub node_status_report_frequency: Option<i64>,

    /// `nodeLeaseDurationSeconds`: how long the node Lease holds (40s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_lease_duration_seconds: Option<i32>,

    /// `nodeStatusMaxImages`: cap on `node.status.images` (default 50, -1 = no cap).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_status_max_images: Option<i32>,

    /// `imageMinimumGCAge` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    #[serde(rename = "imageMinimumGCAge")]
    pub image_minimum_gc_age: Option<i64>,

    /// `imageMaximumGCAge` (`metav1.Duration`, signed nanoseconds): an unused
    /// image older than this is garbage collected regardless of disk usage;
    /// zero (the default) disables it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    #[serde(rename = "imageMaximumGCAge")]
    pub image_maximum_gc_age: Option<i64>,

    /// `imageGCHighThresholdPercent`: image-filesystem usage above which image
    /// GC always runs (default 85, `v1beta1/defaults.go:156-158`).
    #[serde(
        default,
        rename = "imageGCHighThresholdPercent",
        skip_serializing_if = "Option::is_none"
    )]
    pub image_gc_high_threshold_percent: Option<i32>,

    /// `imageGCLowThresholdPercent`: usage image GC frees down to (default 80,
    /// `v1beta1/defaults.go:160-162`).
    #[serde(
        default,
        rename = "imageGCLowThresholdPercent",
        skip_serializing_if = "Option::is_none"
    )]
    pub image_gc_low_threshold_percent: Option<i32>,

    /// `volumeStatsAggPeriod` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub volume_stats_agg_period: Option<i64>,

    /// `cpuManagerReconcilePeriod` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub cpu_manager_reconcile_period: Option<i64>,

    /// `runtimeRequestTimeout` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub runtime_request_timeout: Option<i64>,

    /// `evictionPressureTransitionPeriod` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub eviction_pressure_transition_period: Option<i64>,

    /// `evictionMaxPodGracePeriod` (int32 seconds): maximum grace period used
    /// when terminating pods for a soft eviction threshold. Not defaulted
    /// upstream (0 when unset); negative is passed through
    /// (`pkg/kubelet/apis/config/types.go:337`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eviction_max_pod_grace_period: Option<i32>,

    /// `kernelMemcgNotification` (v1beta1/types.go): use memcg threshold
    /// notifications for memory eviction. Unset is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kernel_memcg_notification: Option<bool>,

    /// `evictionHard` (v1beta1/types.go:559): signal to quantity or percentage.
    /// Unset means the defaults, an empty map disables hard eviction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eviction_hard: Option<HashMap<String, String>>,

    /// `evictionSoft` (v1beta1/types.go:564).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eviction_soft: Option<HashMap<String, String>>,

    /// `evictionSoftGracePeriod` (v1beta1/types.go:569): signal to Go duration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eviction_soft_grace_period: Option<HashMap<String, String>>,

    /// `evictionMinimumReclaim` (v1beta1/types.go:588). Validated; the eviction
    /// manager does not consume it yet (#5527).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eviction_minimum_reclaim: Option<HashMap<String, String>>,

    /// `mergeDefaultEvictionSettings` (v1beta1/types.go:598), default false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_default_eviction_settings: Option<bool>,

    /// `clusterDNS` (v1beta1/types.go:301): DNS server IPs for `ClusterFirst`
    /// pods.
    #[serde(
        default,
        rename = "clusterDNS",
        skip_serializing_if = "Option::is_none"
    )]
    pub cluster_dns: Option<Vec<String>>,

    /// `clusterDomain` (v1beta1/types.go:295).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_domain: Option<String>,

    /// `resolvConf` (v1beta1/types.go:496), default `/etc/resolv.conf`
    /// (v1beta1/defaults.go:202). Empty disables the host base.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolv_conf: Option<String>,

    /// `allowedUnsafeSysctls` (v1beta1/types.go:749).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_unsafe_sysctls: Option<Vec<String>>,

    /// `containerLogMonitorInterval` (`metav1.Duration`, Go duration string).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub container_log_monitor_interval: Option<i64>,

    /// `containerLogMaxSize` (quantity string; default "10Mi", negative
    /// disables rotation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_log_max_size: Option<String>,

    /// `containerLogMaxFiles` (default 5; must be > 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_log_max_files: Option<i32>,

    /// `containerLogMaxWorkers` (default 1; must be >= 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_log_max_workers: Option<i32>,

    /// `shutdownGracePeriod` (`metav1.Duration`, signed nanoseconds).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub shutdown_grace_period: Option<i64>,

    /// `shutdownGracePeriodCriticalPods` (`metav1.Duration`, signed
    /// nanoseconds).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub shutdown_grace_period_critical_pods: Option<i64>,

    /// `shutdownGracePeriodByPodPriority` (`[]ShutdownGracePeriodByPodPriority`,
    /// pkg/kubelet/apis/config/types.go:798-804). Consumed by
    /// `nodeshutdown::new_manager`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shutdown_grace_period_by_pod_priority: Option<Vec<ShutdownGracePeriodByPodPriority>>,

    /// `cpuCFSQuota` (`*bool`, upstream default true): enforce CPU limits.
    #[serde(
        default,
        rename = "cpuCFSQuota",
        skip_serializing_if = "Option::is_none"
    )]
    pub cpu_cfs_quota: Option<bool>,

    /// `cpuCFSQuotaPeriod` (`*metav1.Duration`, upstream default 100ms).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    #[serde(rename = "cpuCFSQuotaPeriod")]
    pub cpu_cfs_quota_period: Option<i64>,

    /// `authentication` (`KubeletAuthentication`, `pkg/kubelet/apis/config/types.go`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authentication: Option<KubeletAuthentication>,

    /// `enableServer` (types.go:111-114): the secured kubelet server. Unset
    /// is true (v1beta1/defaults.go:74-76).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_server: Option<bool>,

    /// `makeIPTablesUtilChains` (types.go:360-363): ensure the kubelet's
    /// iptables utility rules. Unset is true (v1beta1/defaults.go:245-247).
    #[serde(
        rename = "makeIPTablesUtilChains",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub make_iptables_util_chains: Option<bool>,

    /// `tlsCertFile` (types.go:159-172): serving certificate of the kubelet
    /// server; with `tlsPrivateKeyFile` empty too, a self-signed pair is used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_cert_file: Option<String>,

    /// `tlsPrivateKeyFile` (types.go:173-176): key for `tlsCertFile`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_private_key_file: Option<String>,

    /// `tlsCipherSuites` (types.go:130-133): allowed TLS 1.2 cipher suites for
    /// the kubelet server, Go names (`TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_cipher_suites: Option<Vec<String>>,

    /// `tlsMinVersion` (types.go:134-136): minimum TLS version, Go names
    /// (`VersionTLS12`, `VersionTLS13`); empty means `VersionTLS12`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_min_version: Option<String>,

    /// `authorization` (`KubeletAuthorization`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization: Option<KubeletAuthorization>,

    /// `crashLoopBackOff` (`CrashLoopBackOffConfig`, types.go:815-823).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "crashLoopBackOff"
    )]
    pub crash_loop_backoff: Option<CrashLoopBackOffConfig>,

    /// `port` (types.go): port of the kubelet server. Unset or 0 is 10250
    /// (v1beta1/defaults.go:89-91).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<i32>,

    /// `address` (types.go): address the kubelet server listens on. Unset or
    /// empty is `0.0.0.0` (v1beta1/defaults.go:86-88).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,

    /// Log verbosity level
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_level: Option<String>,

    /// Cluster service CIDR (e.g., "10.96.0.0/12")
    /// The first IP in this range is used for the kubernetes service
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_service_cidr: Option<String>,

    /// `enableDebuggingHandlers` (types.go; nil defaults to true,
    /// v1beta1/defaults.go:122-124). Gates `/run`, `/exec`, `/attach`,
    /// `/portForward`, `/containerLogs`, `/runningpods`, `/debug/pprof`, `/logs/`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_debugging_handlers: Option<bool>,

    /// `healthzPort`: port of the localhost healthz endpoint; 0 disables it.
    /// Unset is 10248 (v1beta1/defaults.go:125-127).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthz_port: Option<i32>,

    /// `maxOpenFiles` (types.go): `RLIMIT_NOFILE` of the kubelet process.
    /// Unset or 0 is 1000000 (v1beta1/defaults.go:214-216).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_files: Option<i64>,

    /// `oomScoreAdj` (types.go): `oom_score_adj` of the kubelet process.
    /// Unset is -999 (v1beta1/defaults.go:131-133).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oom_score_adj: Option<i32>,

    /// `healthzBindAddress`; unset or empty is `127.0.0.1`
    /// (v1beta1/defaults.go:128-130).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthz_bind_address: Option<String>,

    /// `enableSystemLogHandler` (nil defaults to true, defaults.go:280-282).
    /// Serves `/logs/`; only honoured when `enableDebuggingHandlers` is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_system_log_handler: Option<bool>,

    /// `enableSystemLogQuery` (zero value false). Makes `/logs/` query-aware
    /// (`?query=`, `sinceTime`, ...); requires the `NodeLogQuery` gate and
    /// `enableSystemLogHandler` (validation.go:355-361).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_system_log_query: Option<bool>,

    /// `enableProfilingHandler` (nil defaults to true, defaults.go:283-285).
    /// Serves `/debug/pprof/`; only honoured when `enableDebuggingHandlers` is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_profiling_handler: Option<bool>,

    /// `enableContentionProfiling` (zero value false). Block/mutex profiling;
    /// only honoured when the profiling handler is installed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_contention_profiling: Option<bool>,

    /// `enableDebugFlagsHandler` (nil defaults to true, defaults.go:286-288).
    /// Serves `/debug/flags/v`; only honoured when `enableDebuggingHandlers` is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_debug_flags_handler: Option<bool>,

    /// `cpuManagerPolicy` (upstream default `"none"`, v1beta1/defaults.go:172-174).
    /// Only `none` and `static` are defined by the CPU manager; the string is
    /// kept verbatim until the manager consumes it.
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub cpu_manager_policy: Option<String>,

    /// `cpuManagerPolicyOptions` (`map[string]string`; no upstream default).
    /// Requires the `CPUManagerPolicyOptions` feature gate, which the caller
    /// is responsible for resolving.
    #[serde(default, skip_serializing_if = "omit_empty::coll")]
    pub cpu_manager_policy_options: Option<std::collections::HashMap<String, String>>,

    /// `memoryManagerPolicy` (upstream default `"None"`, v1beta1/defaults.go:179-181).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub memory_manager_policy: Option<String>,

    /// `topologyManagerPolicy` (upstream default `"none"`,
    /// v1beta1/defaults.go:182-184).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub topology_manager_policy: Option<String>,

    /// `topologyManagerScope` (upstream default `"container"`,
    /// v1beta1/defaults.go:185-189).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub topology_manager_scope: Option<String>,

    /// `topologyManagerPolicyOptions` (`map[string]string`; no upstream default).
    /// Requires both the `TopologyManager` and `TopologyManagerPolicyOptions`
    /// feature gates.
    #[serde(default, skip_serializing_if = "omit_empty::coll")]
    pub topology_manager_policy_options: Option<std::collections::HashMap<String, String>>,

    /// `reservedSystemCPUs` (`string`, Linux cpuset format, e.g. `"0,1"`;
    /// no upstream default). Conflicts with `systemReservedCgroup`/
    /// `kubeReservedCgroup` (validation/validation.go:318-326).
    #[serde(
        default,
        skip_serializing_if = "omit_empty::str",
        rename = "reservedSystemCPUs"
    )]
    pub reserved_system_cpus: Option<String>,

    /// `reservedMemory` (`[]MemoryReservation`; no upstream default).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reserved_memory: Vec<MemoryReservation>,

    /// `qosReserved` (`map[string]string`; no upstream default). Alpha-gated
    /// (`QOSReserved`, types.go:278-279) — stored verbatim; values are
    /// percentages like `"50%"`, parsed by `ParseQOSReserved` in the QoS
    /// container manager when it lands.
    #[serde(default, skip_serializing_if = "omit_empty::coll")]
    pub qos_reserved: Option<std::collections::HashMap<String, String>>,

    /// `enforceNodeAllocatable` (`[]string`; upstream default `["pods"]`,
    /// v1beta1/defaults.go:52-53,272-273).
    #[serde(default, skip_serializing_if = "omit_empty::coll")]
    pub enforce_node_allocatable: Option<Vec<String>>,

    /// `systemReservedCgroup` (`string`; no upstream default).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub system_reserved_cgroup: Option<String>,

    /// `kubeReservedCgroup` (`string`; no upstream default).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub kube_reserved_cgroup: Option<String>,

    /// `systemCgroups` (`string`; no upstream default). Requires `cgroupRoot`
    /// (validation/validation.go:69-71).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub system_cgroups: Option<String>,

    /// `cgroupRoot` (`string`; no upstream default; v1beta1/types.go:382).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub cgroup_root: Option<String>,

    /// `kubeletCgroups` (`string`; no upstream default).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub kubelet_cgroups: Option<String>,

    /// `cgroupsPerQOS` (`bool`; upstream default `true`,
    /// v1beta1/defaults.go:167-169).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "cgroupsPerQOS"
    )]
    pub cgroups_per_qos: Option<bool>,

    /// `cgroupDriver` (`string`; upstream default `"cgroupfs"`,
    /// v1beta1/defaults.go:170-172).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub cgroup_driver: Option<String>,

    /// `featureGates` (`map[string]bool`). Validation resolves these on a copy
    /// of the process gates (`DeepCopy` + `SetFromMap`, validation.go:58-64).
    /// Ordered, so the first bad key reported is deterministic (Go iterates a
    /// map in random order).
    #[serde(
        default,
        skip_serializing_if = "omit_empty::coll",
        rename = "featureGates"
    )]
    pub feature_gates: Option<std::collections::BTreeMap<String, bool>>,
    /// `maxPods` (v1beta1/types.go:481): maximum number of pods running on this
    /// node. Defaults to 110 (v1beta1/defaults.go:194-195).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_pods: Option<i32>,

    /// `podsPerCore` (v1beta1/types.go:604): maximum number of pods per core.
    /// Not in the upstream defaults table; zero means no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pods_per_core: Option<i32>,

    /// `podPidsLimit` (v1beta1/types.go:490): maximum number of PIDs any pod may
    /// have. Defaults to -1 (unlimited, implying node allocatable pid limit;
    /// v1beta1/defaults.go:198-199).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_pids_limit: Option<i64>,

    /// `serializeImagePulls` (v1beta1/types.go:543): pull images one at a time.
    /// Defaults to `true` when `maxParallelImagePulls` is unset or < 2
    /// (v1beta1/defaults.go:226-233).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serialize_image_pulls: Option<bool>,

    /// `maxParallelImagePulls` (v1beta1/types.go:549): max number of images
    /// pulled in parallel. Defaults to nil.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_parallel_image_pulls: Option<i32>,

    /// `registryPullQPS` (v1beta1/types.go): limit of registry pulls per
    /// second. 0 means no limit. Defaults to 5 (v1beta1/defaults.go:110-112).
    #[serde(
        default,
        rename = "registryPullQPS",
        skip_serializing_if = "Option::is_none"
    )]
    pub registry_pull_qps: Option<i32>,

    /// `registryBurst` (v1beta1/types.go): maximum size of a bursty pull,
    /// only used when `registryPullQPS` > 0. Defaults to 10
    /// (v1beta1/defaults.go:113-115; 0 is treated as unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_burst: Option<i32>,

    /// `eventRecordQPS` (v1beta1/types.go:258): QPS limit of event creations.
    /// nil defaults to 50 (v1beta1/defaults.go:116-118); an explicit 0 means
    /// client-go's `DefaultQPS` (5), a negative value is rejected.
    #[serde(
        default,
        rename = "eventRecordQPS",
        skip_serializing_if = "Option::is_none"
    )]
    pub event_record_qps: Option<i32>,

    /// `eventBurst` (v1beta1/types.go:265): maximum size of a bursty event
    /// burst. 0 or unset defaults to 100 (v1beta1/defaults.go:119-121).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_burst: Option<i32>,

    /// `kubeAPIQPS` (v1beta1/types.go:531): QPS to use while talking to the
    /// api-server. nil defaults to 50 (v1beta1/defaults.go:220-222); an
    /// explicit 0 means client-go's `DefaultQPS` (5).
    #[serde(
        default,
        rename = "kubeAPIQPS",
        skip_serializing_if = "Option::is_none"
    )]
    pub kube_api_qps: Option<i32>,

    /// `kubeAPIBurst` (v1beta1/types.go:536): burst to use while talking to
    /// the api-server. 0 or unset defaults to 100 (v1beta1/defaults.go:223-225).
    #[serde(
        default,
        rename = "kubeAPIBurst",
        skip_serializing_if = "Option::is_none"
    )]
    pub kube_api_burst: Option<i32>,

    /// `contentType` (v1beta1/types.go:527): content type of requests sent to
    /// the api-server. Unset or empty defaults to protobuf
    /// (v1beta1/defaults.go:217-219).
    #[serde(
        default,
        rename = "contentType",
        skip_serializing_if = "Option::is_none"
    )]
    pub content_type: Option<String>,

    /// `imagePullCredentialsVerificationPolicy` (kubelet/apis/config/types.go:170,
    /// KubeletEnsureSecretPulledImages gate): one of `NeverVerify`,
    /// `NeverVerifyPreloadedImages`, `NeverVerifyAllowlistedImages`,
    /// `AlwaysVerify`. Defaults to `NeverVerifyPreloadedImages` when the gate is
    /// on (v1beta1/defaults.go:317-321).
    #[serde(default, skip_serializing_if = "omit_empty::str")]
    pub image_pull_credentials_verification_policy: Option<String>,

    /// `preloadedImagesVerificationAllowlist` (types.go:176): images exempted
    /// from credential reverification under `NeverVerifyAllowlistedImages`.
    #[serde(default, skip_serializing_if = "omit_empty::coll")]
    pub preloaded_images_verification_allowlist: Option<Vec<String>>,

    /// `serverTLSBootstrap` (v1beta1/types.go:194-201): request the serving
    /// certificate from the API server instead of self-signing one. Only
    /// validated so far (validation.go:150-152); the bootstrap itself is #4872.
    #[serde(
        default,
        rename = "serverTLSBootstrap",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub server_tls_bootstrap: bool,

    /// `runOnce` (v1beta1/types.go:497-501). Deprecated and rejected by
    /// validation (validation.go:153-155): upstream removed `runonce.go`
    /// ("remove runonce mode", ecf2b402be8), so the mode no longer exists.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub run_once: bool,

    /// `failSwapOn` (v1beta1/types.go:645): fail to start if swap is enabled on
    /// the node. Defaults to true (v1beta1/defaults.go:254-255).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fail_swap_on: Option<bool>,

    /// `seccompDefault` (v1beta1/types.go): `RuntimeDefault` as the default
    /// seccomp profile. Defaults to false (v1beta1/defaults.go:289-290).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seccomp_default: Option<bool>,

    /// `singleProcessOOMKill` (v1beta1/types.go): if true, containers do not get
    /// `memory.oom.group`, so the kernel OOM killer takes one process instead of
    /// the whole cgroup. Unset means false on cgroup v2 (kubelet.go:738-750).
    #[serde(
        default,
        rename = "singleProcessOOMKill",
        skip_serializing_if = "Option::is_none"
    )]
    pub single_process_oom_kill: Option<bool>,

    /// `failCgroupV1` (v1beta1/types.go:917-923): refuse to start on a cgroup
    /// v1 host. Unset means true (defaults.go:292-294).
    #[serde(
        default,
        rename = "failCgroupV1",
        skip_serializing_if = "Option::is_none"
    )]
    pub fail_cgroup_v1: Option<bool>,

    /// `podLogsDir` (v1beta1/types.go:120-125): root directory of the pod log
    /// files. Upstream defaults it to `/var/log/pods`; unset here keeps
    /// `<volume dir>/pod-logs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_logs_dir: Option<String>,

    /// `localStorageCapacityIsolation` (v1beta1/types.go:894-903): local
    /// ephemeral storage isolation. Defaults to true (v1beta1/defaults.go:301).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_storage_capacity_isolation: Option<bool>,

    /// `memorySwap` (v1beta1/types.go:649, NodeSwap feature gate): swap memory
    /// available to container workloads. Zero value (unset) means never set.
    /// A value type upstream (`json:"memorySwap,omitempty"`): Go's omitempty
    /// never drops a struct, so the zero value encodes as `memorySwap: {}`.
    #[serde(default)]
    pub memory_swap: MemorySwapConfiguration,

    /// `memoryThrottlingFactor` (v1beta1/types.go, MemoryQoS gate): sets
    /// `memory.high` of a container. Defaults to 0.9
    /// (v1beta1/defaults.go:44, :295-297).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_throttling_factor: Option<f64>,

    /// `systemReserved` (v1beta1/types.go:694): reserved resources for system
    /// daemons (`ResourceName=ResourceQuantity` pairs). Stored verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_reserved: Option<HashMap<String, String>>,

    /// `kubeReserved` (v1beta1/types.go:702): reserved resources for kubelet
    /// (`ResourceName=ResourceQuantity` pairs). Stored verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kube_reserved: Option<HashMap<String, String>>,

    /// `registerWithTaints` (v1beta1/types.go:883): taints added to the node
    /// object when the kubelet registers itself. Only takes effect when
    /// `registerNode` is true and upon the initial registration of the node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub register_with_taints: Option<Vec<Taint>>,

    /// `registerNode` (v1beta1/types.go:887): create the Node object at
    /// startup. Defaults to true (v1beta1/defaults.go:298-300).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub register_node: Option<bool>,

    /// `providerID` (types.go:759): the node's `spec.providerID` at
    /// registration.
    #[serde(
        default,
        rename = "providerID",
        skip_serializing_if = "Option::is_none"
    )]
    pub provider_id: Option<String>,

    /// `podCIDR` (types.go:383): the pod IP range of a standalone node. In a
    /// cluster the Node's `spec.podCIDRs` replace it.
    #[serde(default, rename = "podCIDR", skip_serializing_if = "Option::is_none")]
    pub pod_cidr: Option<String>,

    /// `containerRuntimeEndpoint` (v1beta1/types.go:908): the CRI socket of
    /// the runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_runtime_endpoint: Option<String>,
}

/// `utilfeature.DefaultFeatureGate.Enabled(features.NodeLogQuery)` on the
/// process gate (not a per-config copy; see `validation_errors` for that).
pub fn node_log_query_gate_enabled() -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled("NodeLogQuery").unwrap_or(false)
}

/// Validate the `memorySwap` config (validation.go:206-216). `swap_gate_on` is
/// the resolved NodeSwap gate value; passed explicitly so the gate-off path is
/// testable without a global gate setter.
pub fn validate_memory_swap(
    memory_swap: Option<&MemorySwapConfiguration>,
    swap_gate_on: bool,
) -> Result<()> {
    if swap_gate_on {
        if let Some(ms) = memory_swap {
            if !ms.swap_behavior.is_empty()
                && ms.swap_behavior != "NoSwap"
                && ms.swap_behavior != "LimitedSwap"
            {
                anyhow::bail!(
                    "invalid configuration: memorySwap.swapBehavior {:?} must be one of: \"\", \"LimitedSwap\" or \"NoSwap\"",
                    ms.swap_behavior
                );
            }
        }
    } else if let Some(ms) = memory_swap {
        if !ms.swap_behavior.is_empty() {
            anyhow::bail!(
                "invalid configuration: memorySwap.swapBehavior cannot be set when NodeSwap feature flag is disabled"
            );
        }
    }
    Ok(())
}

/// `validateKubeletOSConfiguration` (validation_linux.go:40-42): cgroup v1
/// has no `memory.oom.group`, so it cannot be asked for.
pub fn validate_single_process_oom_kill(
    single_process_oom_kill: Option<bool>,
    cgroup2: bool,
) -> Result<()> {
    if !cgroup2 && single_process_oom_kill == Some(false) {
        anyhow::bail!(
            "invalid configuration: singleProcessOOMKill must not be explicitly set to false when using cgroup v1"
        );
    }
    Ok(())
}

/// Whether containers get `memory.oom.group` (kubelet.go:738-750 and
/// kuberuntime_container_linux.go:314): cgroup v2 unless
/// `singleProcessOOMKill` is true.
pub fn memory_oom_group(single_process_oom_kill: Option<bool>, cgroup2: bool) -> bool {
    cgroup2 && single_process_oom_kill != Some(true)
}

/// `validateKubeletConfiguration`'s `podLogsDir` checks (validation.go:375-393).
/// An empty value is defaulted upstream, so it is not an error here.
pub fn validate_pod_logs_dir(dir: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if dir.is_empty() {
        return errs;
    }
    if !Path::new(dir).is_absolute() {
        errs.push(format!(
            "invalid configuration: pod logs path {dir:?} must be absolute path"
        ));
    }
    if crate::cgroup_name::go_path_clean(dir) != dir {
        errs.push(format!(
            "invalid configuration: pod logs path {dir:?} must be normalized"
        ));
    }
    if !dir.is_ascii() {
        errs.push(format!(
            "invalid configuration: pod logs path {dir:?} mut contains ASCII characters only"
        ));
    }
    errs
}

/// Allowed `--node-labels` prefixes (`kubeletLabelNamespaces`, well_known_labels.go:52-55).
const KUBELET_LABEL_NAMESPACES: [&str; 2] = ["kubelet.kubernetes.io", "node.kubernetes.io"];

/// Allowed `--node-labels` keys (`kubeletLabels`, well_known_labels.go:29-43).
const KUBELET_LABELS: [&str; 11] = [
    "kubernetes.io/hostname",
    "topology.kubernetes.io/zone",
    "topology.kubernetes.io/region",
    "failure-domain.beta.kubernetes.io/zone",
    "failure-domain.beta.kubernetes.io/region",
    "beta.kubernetes.io/instance-type",
    "node.kubernetes.io/instance-type",
    "kubernetes.io/os",
    "kubernetes.io/arch",
    "beta.kubernetes.io/os",
    "beta.kubernetes.io/arch",
];

/// `getLabelNamespace` (options.go `isKubernetesLabel` helper): the namespace
/// portion of a label key (the part before the first `/`), or "" if no `/`.
fn get_label_namespace(key: &str) -> &str {
    match key.split_once('/') {
        Some((ns, _)) => ns,
        None => "",
    }
}

/// `isKubernetesLabel` (options.go:176-186): true for keys in (or suffixed by)
/// the `kubernetes.io` or `k8s.io` namespaces, or exactly `k8s.io` itself.
pub fn is_kubernetes_label(key: &str) -> bool {
    let namespace = get_label_namespace(key);
    (namespace == "kubernetes.io" || namespace.ends_with(".kubernetes.io"))
        || (namespace == "k8s.io" || namespace.ends_with(".k8s.io"))
}

/// `IsKubeletLabel` (well_known_labels.go:55-76): true for keys in the allowed
/// set or in an allowed namespace (`kubelet.kubernetes.io`,
/// `node.kubernetes.io` — or any suffix of them).
pub fn is_kubelet_label(key: &str) -> bool {
    if KUBELET_LABELS.contains(&key) {
        return true;
    }
    let namespace = get_label_namespace(key);
    KUBELET_LABEL_NAMESPACES
        .iter()
        .any(|ns| namespace == *ns || namespace.ends_with(&format!(".{ns}")))
}

/// Parse `--node-labels` items (comma-separated `key=value` pairs) into a map.
/// Port of `ConfigurationMap.Set`: an item without `=` gets an empty value; an
/// empty key is rejected later by `validate_node_labels` (IsQualifiedName), as upstream.
pub fn parse_node_labels(items: &[String]) -> Result<HashMap<String, String>> {
    let mut out = HashMap::new();
    for item in items {
        if item.is_empty() {
            continue;
        }
        // ConfigurationMap.Set (component-base/cli/flag/configuration_map.go:36-49):
        // SplitN(s, "=", 2); no "=" -> empty value; both sides TrimSpace'd.
        let (k, v) = item.split_once('=').unwrap_or((item, ""));
        out.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(out)
}

/// `ValidateKubeletFlags`' node-labels portion (options.go:147-172). Unknown
/// kubernetes.io/k8s.io keys are rejected first (upstream's first arm);
/// invalid keys/values are joined into an error message. The upstream map
/// iteration order is nondeterministic; the Rust port sorts the unknown-key
/// list and invalid-entry list for a deterministic message.
pub fn validate_node_labels(labels: &HashMap<String, String>) -> Result<()> {
    let mut unknown: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut invalid: Vec<(String, Vec<String>)> = Vec::new(); // (key_or_value, errs)
    for (k, v) in labels {
        if is_kubernetes_label(k) && !is_kubelet_label(k) {
            unknown.insert(k.clone());
        }
        let key_errs = kubernetes_rs_validation_base::metav1::is_qualified_name(k);
        if !key_errs.is_empty() {
            invalid.push((k.clone(), key_errs));
        }
        let value_errs = kubernetes_rs_validation_base::metav1::is_valid_label_value(v);
        if !value_errs.is_empty() {
            invalid.push((v.clone(), value_errs));
        }
    }
    if !unknown.is_empty() {
        let list = unknown.into_iter().collect::<Vec<_>>().join(", ");
        let mut ns = KUBELET_LABEL_NAMESPACES.to_vec();
        ns.sort();
        let mut labels_set = KUBELET_LABELS.to_vec();
        labels_set.sort();
        anyhow::bail!(
            "unknown 'kubernetes.io' or 'k8s.io' labels specified with --node-labels: {list}\n--node-labels in the 'kubernetes.io' namespace must begin with an allowed prefix ({}) or be in the specifically allowed set ({})",
            ns.join(", "),
            labels_set.join(", ")
        );
    }
    if !invalid.is_empty() {
        invalid.sort_by(|a, b| a.0.cmp(&b.0));
        let parts: Vec<String> = invalid
            .iter()
            .map(|(k, errs)| format!("'{k}' - {}", errs.join(", ")))
            .collect();
        anyhow::bail!("invalid node labels: {}", parts.join("; "));
    }
    Ok(())
}

/// Validate a single `registerWithTaints` entry (validation.go:157-162,
/// ported to `CheckTaintValidation` semantics): key via IsQualifiedName, value
/// (when non-empty) via IsValidLabelValue, effect (when non-empty) must be one
/// of NoSchedule / PreferNoSchedule / NoExecute, and TimeAdded must be nil.
pub fn validate_register_with_taint(taint: &Taint) -> Result<()> {
    let key_errs = kubernetes_rs_validation_base::metav1::is_qualified_name(&taint.key);
    if !key_errs.is_empty() {
        anyhow::bail!("invalid taint: {taint:?}");
    }
    if let Some(value) = taint.value.as_deref().filter(|v| !v.is_empty()) {
        if !kubernetes_rs_validation_base::metav1::is_valid_label_value(value).is_empty() {
            anyhow::bail!("invalid taint: {taint:?}");
        }
    }
    if !taint.effect.is_empty()
        && !matches!(
            taint.effect.as_str(),
            "NoSchedule" | "PreferNoSchedule" | "NoExecute"
        )
    {
        anyhow::bail!("invalid taint: {taint:?}");
    }
    if taint.time_added.is_some() {
        anyhow::bail!("invalid configuration: taint.TimeAdded is not nil");
    }
    Ok(())
}

impl KubeletConfiguration {
    /// `*obj.EnableDebuggingHandlers` after `SetDefaults_KubeletConfiguration`.
    pub fn debugging_handlers_enabled(&self) -> bool {
        self.enable_debugging_handlers.unwrap_or(true)
    }

    /// `*obj.EnableSystemLogHandler` after `SetDefaults_KubeletConfiguration`.
    pub fn system_log_handler_enabled(&self) -> bool {
        self.enable_system_log_handler.unwrap_or(true)
    }

    /// `obj.EnableSystemLogQuery` (zero value false).
    pub fn system_log_query_enabled(&self) -> bool {
        self.enable_system_log_query.unwrap_or(false)
    }

    /// `*obj.EnableProfilingHandler` after `SetDefaults_KubeletConfiguration`.
    pub fn profiling_handler_enabled(&self) -> bool {
        self.enable_profiling_handler.unwrap_or(true)
    }

    /// `obj.EnableContentionProfiling` (plain bool upstream).
    pub fn contention_profiling_enabled(&self) -> bool {
        self.enable_contention_profiling.unwrap_or(false)
    }

    /// `*obj.EnableDebugFlagsHandler` after `SetDefaults_KubeletConfiguration`.
    pub fn debug_flags_handler_enabled(&self) -> bool {
        self.enable_debug_flags_handler.unwrap_or(true)
    }

    /// `cpuManagerPolicy` with the upstream default applied (`"none"`,
    /// v1beta1/defaults.go:172-174).
    pub fn effective_cpu_manager_policy(&self) -> &str {
        self.cpu_manager_policy
            .as_deref()
            .filter(|v| !v.is_empty())
            .unwrap_or("none")
    }

    /// `memoryManagerPolicy` with the upstream default applied (`"None"`,
    /// v1beta1/defaults.go:179-181). Note the capitalization: upstream's
    /// `NoneMemoryManagerPolicy` is `"None"`, not `"none"`.
    pub fn effective_memory_manager_policy(&self) -> &str {
        self.memory_manager_policy
            .as_deref()
            .filter(|v| !v.is_empty())
            .unwrap_or("None")
    }

    /// `topologyManagerPolicy` with the upstream default applied (`"none"`,
    /// v1beta1/defaults.go:182-184).
    pub fn effective_topology_manager_policy(&self) -> &str {
        self.topology_manager_policy
            .as_deref()
            .filter(|v| !v.is_empty())
            .unwrap_or("none")
    }

    /// `topologyManagerScope` with the upstream default applied (`"container"`,
    /// v1beta1/defaults.go:185-189).
    pub fn effective_topology_manager_scope(&self) -> &str {
        self.topology_manager_scope
            .as_deref()
            .filter(|v| !v.is_empty())
            .unwrap_or("container")
    }

    /// `cgroupsPerQOS` with the upstream default applied (`true`,
    /// v1beta1/defaults.go:167-169).
    pub fn effective_cgroups_per_qos(&self) -> bool {
        self.cgroups_per_qos.unwrap_or(true)
    }

    /// `cgroupDriver` with the upstream default applied (`"cgroupfs"`,
    /// v1beta1/defaults.go:170-172).
    pub fn effective_cgroup_driver(&self) -> &str {
        self.cgroup_driver
            .as_deref()
            .filter(|v| !v.is_empty())
            .unwrap_or("cgroupfs")
    }

    /// `enforceNodeAllocatable` with the upstream default applied (`["pods"]`,
    /// v1beta1/defaults.go:52-53,272-273). An explicit empty list is kept
    /// verbatim — upstream defaults only apply to a nil slice.
    pub fn effective_enforce_node_allocatable(&self) -> Vec<String> {
        match &self.enforce_node_allocatable {
            Some(list) => list.clone(),
            None => vec!["pods".to_string()],
        }
    }

    pub fn system_cgroups(&self) -> Option<&str> {
        self.system_cgroups.as_deref()
    }
}

/// `EventRecordQPS` default (v1beta1/defaults.go:116-118).
pub const DEFAULT_EVENT_RECORD_QPS: i32 = 50;
/// `EventBurst` default (v1beta1/defaults.go:119-121).
pub const DEFAULT_EVENT_BURST: i32 = 100;
/// `KubeAPIQPS` default (v1beta1/defaults.go:220-222).
pub const DEFAULT_KUBE_API_QPS: i32 = 50;
/// `KubeAPIBurst` default (v1beta1/defaults.go:223-225).
pub const DEFAULT_KUBE_API_BURST: i32 = 100;

/// `runtime.ContentTypeProtobuf`.
const CONTENT_TYPE_PROTOBUF: &str = "application/vnd.kubernetes.protobuf";

/// The `AcceptContentTypes` and `ContentType` of the kubelet's api-server
/// clients: an explicit `--kube-api-content-type` wins over the file's
/// `contentType`, which defaults to protobuf; then `setContentTypeForClient`
/// (`cmd/kubelet/app/server.go:1184-1198`). An empty result leaves the
/// client's own defaults (JSON); an unknown type fails on the first request.
pub fn client_content_types(flag: Option<&str>, file: Option<&str>) -> (String, String) {
    let content_type = flag
        .or(file.filter(|t| !t.is_empty()))
        .unwrap_or(CONTENT_TYPE_PROTOBUF);
    let accept = if content_type == CONTENT_TYPE_PROTOBUF {
        format!("{CONTENT_TYPE_PROTOBUF},application/json")
    } else {
        String::new()
    };
    (accept, content_type.to_string())
}

/// The four client connection limits after flags, file and defaults are
/// resolved (`cmd/kubelet/app/server.go:685-735, 1092-1098`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConnectionLimits {
    pub kube_api_qps: i32,
    pub kube_api_burst: i32,
    pub event_record_qps: i32,
    pub event_burst: i32,
}

/// The negative-number checks of `ValidateKubeletConfiguration` for the four
/// client connection limits (`pkg/kubelet/apis/config/validation/validation.go`
/// :72-77 and :111-116), shared by the config-file validation and the flag
/// values (`--event-burst`, `--event-qps`, `--kube-api-burst`, `--kube-api-qps`).
pub fn validate_client_connection(
    event_burst: Option<i32>,
    event_record_qps: Option<i32>,
    kube_api_burst: Option<i32>,
    kube_api_qps: Option<i32>,
) -> Vec<String> {
    let mut errs = Vec::new();
    if let Some(n) = event_burst.filter(|n| *n < 0) {
        errs.push(format!(
            "invalid configuration: eventBurst (--event-burst) {n} must not be a negative number"
        ));
    }
    if let Some(n) = event_record_qps.filter(|n| *n < 0) {
        errs.push(format!(
            "invalid configuration: eventRecordQPS (--event-qps) {n} must not be a negative number"
        ));
    }
    if let Some(n) = kube_api_burst.filter(|n| *n < 0) {
        errs.push(format!(
            "invalid configuration: kubeAPIBurst (--kube-api-burst) {n} must not be a negative number"
        ));
    }
    if let Some(n) = kube_api_qps.filter(|n| *n < 0) {
        errs.push(format!(
            "invalid configuration: kubeAPIQPS (--kube-api-qps) {n} must not be a negative number"
        ));
    }
    errs
}

/// [`KubeletConfiguration::resolve_relative_paths`]'s fields in a raw document.
const PATH_FIELD_POINTERS: [&str; 7] = [
    "/authentication/x509/clientCAFile",
    "/tlsCertFile",
    "/tlsPrivateKeyFile",
    "/resolvConf",
    "/volumePluginDir",
    "/staticPodPath",
    "/podLogsDir",
];

/// The directory relative paths are resolved against: that of the absolute,
/// cleaned config file name (`loadConfigFile`, server.go, `filepath.Abs`).
fn config_dir_of(file: &Path) -> Result<PathBuf> {
    let file = std::path::absolute(file)
        .with_context(|| format!("Failed to make config file path absolute: {file:?}"))?;
    let mut dir = clean_path(&file);
    dir.pop();
    Ok(dir)
}

fn resolve_relative_path(path: &mut String, root: &Path) {
    if !path.is_empty() && !Path::new(path.as_str()).is_absolute() {
        *path = clean_path(&root.join(path.as_str())).display().to_string();
    }
}

/// Go's `filepath.Clean` for an absolute path: `.` and `..` are removed
/// lexically.
fn clean_path(path: &Path) -> PathBuf {
    let mut cleaned = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                cleaned.pop();
            }
            other => cleaned.push(other),
        }
    }
    cleaned
}

const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// Whole seconds as `metav1.Duration` nanoseconds, saturating.
pub fn seconds_to_nanos(seconds: u64) -> i64 {
    i64::try_from(seconds)
        .unwrap_or(i64::MAX)
        .saturating_mul(NANOS_PER_SECOND)
}

/// Signed `metav1.Duration` nanoseconds as a `Duration`, negative as zero.
fn non_negative(nanos: Option<i64>) -> Option<std::time::Duration> {
    nanos.map(|ns| std::time::Duration::from_nanos(u64::try_from(ns).unwrap_or(0)))
}

/// The period of a timer whose zero the defaulting has already replaced, so an
/// explicit zero is a flag's: always due, like a negative one.
fn timer_or(nanos: Option<i64>, default_secs: u64) -> std::time::Duration {
    match nanos {
        Some(0) => std::time::Duration::from_nanos(1),
        other => nonzero_or(other, default_secs),
    }
}

/// A `metav1.Duration` with its default: only zero or unset is replaced. A
/// negative value, which upstream keeps, is already past for a deadline or TTL
/// and always due for a timer. That is 1ns here, never zero, which the
/// consumers take for unset.
fn nonzero_or(nanos: Option<i64>, default_secs: u64) -> std::time::Duration {
    match nanos.filter(|ns| *ns != 0) {
        Some(ns) => std::time::Duration::from_nanos(u64::try_from(ns).unwrap_or(1)),
        None => std::time::Duration::from_secs(default_secs),
    }
}

/// `KubeletAuthentication` (types.go:579-586).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletAuthentication {
    #[serde(default)]
    pub x509: KubeletX509Authentication,
    #[serde(default)]
    pub webhook: KubeletWebhookAuthentication,
    #[serde(default)]
    pub anonymous: KubeletAnonymousAuthentication,
}

/// `KubeletX509Authentication` (types.go:589-594).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletX509Authentication {
    /// `clientCAFile`: PEM bundle of the authorities whose client certificates
    /// authenticate (CN -> user, O -> groups).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "clientCAFile"
    )]
    pub client_ca_file: Option<String>,
}

/// `KubeletAnonymousAuthentication` (types.go:605-610); the v1beta1 default is
/// `false` (defaults.go:92-94).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletAnonymousAuthentication {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

/// `KubeletWebhookAuthentication`: `enabled` defaults to true
/// (v1beta1/defaults.go:95-97), `cacheTTL` to 2m (:98-100).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletWebhookAuthentication {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    #[serde(rename = "cacheTTL")]
    pub cache_ttl: Option<i64>,
}

/// `KubeletAuthorization` (types.go:559-566): `mode` defaults to `Webhook`
/// (v1beta1/defaults.go:101-103).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletAuthorization {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default)]
    pub webhook: KubeletWebhookAuthorization,
}

/// `KubeletWebhookAuthorization`: `cacheAuthorizedTTL` 5m, `cacheUnauthorizedTTL` 30s
/// (v1beta1/defaults.go:104-109).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletWebhookAuthorization {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    #[serde(rename = "cacheAuthorizedTTL")]
    pub cache_authorized_ttl: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    #[serde(rename = "cacheUnauthorizedTTL")]
    pub cache_unauthorized_ttl: Option<i64>,
}

/// `CrashLoopBackOffConfig` (types.go:815-823).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CrashLoopBackOffConfig {
    /// Unset means the 300s default; an explicit value must be in [1s, 300s]
    /// (validation.go:223-225).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "kubernetes_rs_common::go_duration::signed_option_serde"
    )]
    pub max_container_restart_period: Option<i64>,
}

/// `DefaultEvictionHard` (pkg/kubelet/eviction/defaults_linux.go).
const DEFAULT_EVICTION_HARD: [(&str, &str); 5] = [
    ("memory.available", "100Mi"),
    ("nodefs.available", "10%"),
    ("nodefs.inodesFree", "5%"),
    ("imagefs.available", "15%"),
    ("imagefs.inodesFree", "5%"),
];

/// `MaxContainerBackOff` (v1beta1/defaults.go:46).
pub const MAX_CONTAINER_BACKOFF: std::time::Duration = std::time::Duration::from_secs(300);

fn default_api_version() -> String {
    "kubelet.config.k8s.io/v1beta1".to_string()
}

fn default_kind() -> String {
    "KubeletConfiguration".to_string()
}

impl Default for KubeletConfiguration {
    fn default() -> Self {
        Self {
            api_version: default_api_version(),
            kind: default_kind(),
            root_dir: None,
            volume_dir: None,
            volume_plugin_dir: None,
            pod_logs_dir: None,
            static_pod_path: None,
            sync_frequency: None,
            file_check_frequency: None,
            static_pod_url: None,
            static_pod_url_header: None,
            http_check_frequency: None,
            streaming_connection_idle_timeout: None,
            node_status_update_frequency: None,
            node_status_report_frequency: None,
            node_lease_duration_seconds: None,
            node_status_max_images: None,
            image_minimum_gc_age: None,
            image_maximum_gc_age: None,
            image_gc_high_threshold_percent: None,
            image_gc_low_threshold_percent: None,
            volume_stats_agg_period: None,
            cpu_manager_reconcile_period: None,
            runtime_request_timeout: None,
            eviction_pressure_transition_period: None,
            eviction_max_pod_grace_period: None,
            kernel_memcg_notification: None,
            eviction_hard: None,
            eviction_soft: None,
            eviction_soft_grace_period: None,
            eviction_minimum_reclaim: None,
            merge_default_eviction_settings: None,
            cluster_dns: None,
            cluster_domain: None,
            resolv_conf: None,
            allowed_unsafe_sysctls: None,
            container_log_monitor_interval: None,
            container_log_max_size: None,
            container_log_max_files: None,
            container_log_max_workers: None,
            shutdown_grace_period: None,
            shutdown_grace_period_critical_pods: None,
            shutdown_grace_period_by_pod_priority: None,
            cpu_cfs_quota: None,
            cpu_cfs_quota_period: None,
            authentication: None,
            authorization: None,
            enable_server: None,
            make_iptables_util_chains: None,
            tls_cert_file: None,
            tls_private_key_file: None,
            tls_cipher_suites: None,
            tls_min_version: None,
            crash_loop_backoff: None,
            port: None,
            address: None,
            log_level: None,
            cluster_service_cidr: None,
            enable_debugging_handlers: None,
            healthz_port: None,
            max_open_files: None,
            oom_score_adj: None,
            healthz_bind_address: None,
            enable_profiling_handler: None,
            enable_contention_profiling: None,
            enable_debug_flags_handler: None,
            enable_system_log_handler: None,
            enable_system_log_query: None,
            cpu_manager_policy: None,
            cpu_manager_policy_options: None,
            memory_manager_policy: None,
            topology_manager_policy: None,
            topology_manager_scope: None,
            topology_manager_policy_options: None,
            reserved_system_cpus: None,
            reserved_memory: Vec::new(),
            qos_reserved: None,
            enforce_node_allocatable: None,
            system_reserved_cgroup: None,
            kube_reserved_cgroup: None,
            system_cgroups: None,
            cgroup_root: None,
            kubelet_cgroups: None,
            cgroups_per_qos: None,
            cgroup_driver: None,
            feature_gates: None,
            max_pods: None,
            pods_per_core: None,
            pod_pids_limit: None,
            serialize_image_pulls: None,
            max_parallel_image_pulls: None,
            registry_pull_qps: None,
            registry_burst: None,
            event_record_qps: None,
            event_burst: None,
            kube_api_qps: None,
            kube_api_burst: None,
            content_type: None,
            image_pull_credentials_verification_policy: None,
            preloaded_images_verification_allowlist: None,
            server_tls_bootstrap: false,
            run_once: false,
            fail_swap_on: None,
            seccomp_default: None,
            single_process_oom_kill: None,
            fail_cgroup_v1: None,
            memory_throttling_factor: None,
            local_storage_capacity_isolation: None,
            memory_swap: MemorySwapConfiguration::default(),
            system_reserved: None,
            kube_reserved: None,
            register_with_taints: None,
            register_node: None,
            provider_id: None,
            pod_cidr: None,
            container_runtime_endpoint: None,
        }
    }
}

impl KubeletConfiguration {
    /// `maxPods` with the upstream default applied: 110 when unset
    /// (v1beta1/defaults.go:194-195). A 0 here came from `--max-pods`;
    /// [`Self::parse_file`] defaults the file's 0.
    pub fn effective_max_pods(&self) -> i32 {
        self.max_pods.unwrap_or(110)
    }

    /// `podsPerCore` (not in the upstream defaults table; `0` = no limit).
    pub fn effective_pods_per_core(&self) -> i32 {
        self.pods_per_core.unwrap_or(0)
    }

    /// `podPidsLimit` with the upstream default applied: nil or < 0 -> -1
    /// (v1beta1/defaults.go:198-199).
    pub fn effective_pod_pids_limit(&self) -> i64 {
        self.pod_pids_limit.filter(|v| *v >= 0).unwrap_or(-1)
    }

    /// `serializeImagePulls` with the upstream default applied: `true` when
    /// `maxParallelImagePulls` is unset or < 2, `false` when it is >= 2
    /// (v1beta1/defaults.go:226-233).
    pub fn effective_serialize_image_pulls(&self) -> bool {
        self.serialize_image_pulls
            .unwrap_or(!matches!(self.max_parallel_image_pulls, Some(n) if n >= 2))
    }

    /// `registryPullQPS` with the upstream default applied: 5
    /// (v1beta1/defaults.go:110-112).
    pub fn effective_registry_pull_qps(&self) -> i32 {
        self.registry_pull_qps.unwrap_or(5)
    }

    /// `registryBurst` with the upstream default applied: 10 when unset
    /// (v1beta1/defaults.go:113-115). A 0 here came from the command line;
    /// [`Self::parse_file`] defaults the file's 0.
    pub fn effective_memory_throttling_factor(&self) -> f64 {
        self.memory_throttling_factor
            .unwrap_or(DEFAULT_MEMORY_THROTTLING_FACTOR)
    }

    pub fn effective_registry_burst(&self) -> i32 {
        self.registry_burst.unwrap_or(10)
    }

    /// `eventRecordQPS` with the upstream default applied: 50
    /// (v1beta1/defaults.go:116-118).
    pub fn effective_event_record_qps(&self) -> i32 {
        self.event_record_qps.unwrap_or(DEFAULT_EVENT_RECORD_QPS)
    }

    /// `eventBurst` with the upstream default applied: 100 when unset or 0
    /// (v1beta1/defaults.go:119-121).
    pub fn effective_event_burst(&self) -> i32 {
        match self.event_burst {
            None | Some(0) => DEFAULT_EVENT_BURST,
            Some(n) => n,
        }
    }

    /// `kubeAPIQPS` with the upstream default applied: 50
    /// (v1beta1/defaults.go:220-222).
    pub fn effective_kube_api_qps(&self) -> i32 {
        self.kube_api_qps.unwrap_or(DEFAULT_KUBE_API_QPS)
    }

    /// `kubeAPIBurst` with the upstream default applied: 100 when unset or 0
    /// (v1beta1/defaults.go:223-225).
    pub fn effective_kube_api_burst(&self) -> i32 {
        match self.kube_api_burst {
            None | Some(0) => DEFAULT_KUBE_API_BURST,
            Some(n) => n,
        }
    }

    /// `failSwapOn` with the upstream default applied: true
    /// (v1beta1/defaults.go:254-255).
    pub fn effective_fail_swap_on(&self) -> bool {
        self.fail_swap_on.unwrap_or(true)
    }

    /// `syncFrequency` with the upstream default applied (1m).
    ///
    /// Ported from `SetDefaults_KubeletConfiguration`
    /// (`pkg/kubelet/apis/config/v1beta1/defaults.go`). NOTE: the kubelet's
    /// *runtime* sync-loop tick (`RuntimeConfig::sync_frequency`) deliberately
    /// stays at 10s: it drives pod reconciliation latency here, and moving it
    /// to 1m would slow every pod status convergence. This accessor reports
    /// the upstream-defaulted value for config consumers.
    pub fn effective_sync_frequency(&self) -> std::time::Duration {
        timer_or(self.sync_frequency, 60)
    }

    /// `fileCheckFrequency` with the upstream default applied (20s).
    pub fn effective_file_check_frequency(&self) -> std::time::Duration {
        timer_or(self.file_check_frequency, 20)
    }

    /// `httpCheckFrequency` with the upstream default applied (20s).
    pub fn effective_http_check_frequency(&self) -> std::time::Duration {
        timer_or(self.http_check_frequency, 20)
    }

    /// `streamingConnectionIdleTimeout` with the upstream default applied (14400s).
    pub fn effective_streaming_connection_idle_timeout(&self) -> std::time::Duration {
        nonzero_or(self.streaming_connection_idle_timeout, 14400)
    }

    /// `nodeStatusUpdateFrequency` with the upstream default applied (10s).
    pub fn effective_node_status_update_frequency(&self) -> std::time::Duration {
        timer_or(self.node_status_update_frequency, 10)
    }

    /// `nodeLeaseDurationSeconds` with the v1beta1 default (40), which also
    /// replaces 0 (defaults.go:150-152).
    pub fn effective_node_lease_duration_seconds(&self) -> i32 {
        self.node_lease_duration_seconds
            .filter(|s| *s != 0)
            .unwrap_or(40)
    }

    /// `nodeStatusMaxImages` with the v1beta1 default (50).
    pub fn effective_node_status_max_images(&self) -> i32 {
        self.node_status_max_images.unwrap_or(50)
    }

    /// `imageMinimumGCAge` with the upstream default applied (120s).
    pub fn effective_image_minimum_gc_age(&self) -> std::time::Duration {
        match self.image_minimum_gc_age {
            Some(0) => std::time::Duration::ZERO,
            age => nonzero_or(age, 120),
        }
    }

    /// `imageMinimumGCAge` as upstream's defaulting leaves it, sign included.
    pub fn image_minimum_gc_age_ns(&self) -> i64 {
        self.image_minimum_gc_age.unwrap_or(120 * NANOS_PER_SECOND)
    }

    /// `imageMaximumGCAge` (default 0 = disabled; `v1beta1/defaults.go` leaves it unset).
    pub fn effective_image_maximum_gc_age(&self) -> std::time::Duration {
        non_negative(self.image_maximum_gc_age).unwrap_or_default()
    }

    /// `shutdownGracePeriod`; validation rejects a negative value.
    pub fn effective_shutdown_grace_period(&self) -> Option<std::time::Duration> {
        non_negative(self.shutdown_grace_period)
    }

    /// `shutdownGracePeriodCriticalPods`; validation rejects a negative value.
    pub fn effective_shutdown_grace_period_critical_pods(&self) -> Option<std::time::Duration> {
        non_negative(self.shutdown_grace_period_critical_pods)
    }

    /// `imageGCHighThresholdPercent` with the upstream default applied (85).
    pub fn effective_image_gc_high_threshold_percent(&self) -> i32 {
        self.image_gc_high_threshold_percent.unwrap_or(85)
    }

    /// `imageGCLowThresholdPercent` with the upstream default applied (80).
    pub fn effective_image_gc_low_threshold_percent(&self) -> i32 {
        self.image_gc_low_threshold_percent.unwrap_or(80)
    }

    /// `volumeStatsAggPeriod` with the upstream default applied (60s). A
    /// negative period is zero, which disables collection.
    pub fn effective_volume_stats_agg_period(&self) -> std::time::Duration {
        non_negative(self.volume_stats_agg_period).unwrap_or(std::time::Duration::from_secs(60))
    }

    /// `cpuManagerReconcilePeriod` with the upstream default applied (10s).
    pub fn effective_cpu_manager_reconcile_period(&self) -> std::time::Duration {
        nonzero_or(self.cpu_manager_reconcile_period, 10)
    }

    /// `runtimeRequestTimeout` with the upstream default applied (120s).
    pub fn effective_runtime_request_timeout(&self) -> std::time::Duration {
        timer_or(self.runtime_request_timeout, 120)
    }

    /// `evictionHard` as `loadConfigFile` leaves it (cmd/kubelet/app/server.go
    /// :449-461): the defaults when unset; with `mergeDefaultEvictionSettings`
    /// the defaults fill the signals the file does not name.
    pub fn effective_eviction_hard(&self) -> HashMap<String, String> {
        let defaults = || {
            DEFAULT_EVICTION_HARD
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
        };
        let Some(hard) = &self.eviction_hard else {
            return defaults().collect();
        };
        let mut hard = hard.clone();
        if self.merge_default_eviction_settings == Some(true) {
            for (signal, value) in defaults() {
                hard.entry(signal).or_insert(value);
            }
        }
        hard
    }

    /// `evictionPressureTransitionPeriod` with the upstream default applied (300s).
    pub fn effective_eviction_pressure_transition_period(&self) -> std::time::Duration {
        nonzero_or(self.eviction_pressure_transition_period, 300)
    }

    /// `evictionMaxPodGracePeriod`; unset is 0 (no defaulting upstream).
    pub fn effective_eviction_max_pod_grace_period(&self) -> i32 {
        self.eviction_max_pod_grace_period.unwrap_or(0)
    }

    /// `containerLogMonitorInterval` with the upstream default applied (10s).
    pub fn effective_container_log_monitor_interval(&self) -> std::time::Duration {
        non_negative(Some(self.container_log_monitor_interval_ns())).unwrap_or_default()
    }

    /// `containerLogMonitorInterval` with its sign. Only a nil pointer is
    /// defaulted (defaults.go:266-268); an explicit `0s` is kept.
    pub fn container_log_monitor_interval_ns(&self) -> i64 {
        self.container_log_monitor_interval
            .unwrap_or(10 * NANOS_PER_SECOND)
    }

    /// The container log manager inputs with the v1beta1 defaults applied
    /// (`defaults.go:257-267`: 10Mi, 5 files, 1 worker, 10s).
    pub fn effective_container_log_config(
        &self,
    ) -> crate::container_log_manager::ContainerLogConfig {
        let d = crate::container_log_manager::ContainerLogConfig::default();
        crate::container_log_manager::ContainerLogConfig {
            max_size: self.container_log_max_size.clone().unwrap_or(d.max_size),
            max_files: self.container_log_max_files.unwrap_or(d.max_files),
            max_workers: self.container_log_max_workers.unwrap_or(d.max_workers),
            monitor_interval: self.effective_container_log_monitor_interval(),
        }
    }

    /// `nodeStatusReportFrequency` with the upstream default applied: 5m, or
    /// the (explicit) `nodeStatusUpdateFrequency` for backward compatibility
    /// (`defaults.go`, `NodeStatusReportFrequency` block).
    pub fn effective_node_status_report_frequency(&self) -> std::time::Duration {
        let set = |ns: Option<i64>| ns.filter(|ns| *ns != 0);
        nonzero_or(
            set(self.node_status_report_frequency)
                .or_else(|| set(self.node_status_update_frequency)),
            300,
        )
    }

    /// `authentication.webhook.cacheTTL`, default 2m (defaults.go:98-100).
    pub fn effective_authentication_webhook_cache_ttl(&self) -> std::time::Duration {
        nonzero_or(
            self.authentication
                .as_ref()
                .and_then(|a| a.webhook.cache_ttl),
            120,
        )
    }

    /// `authorization.webhook.cacheAuthorizedTTL`, default 5m (defaults.go:104-106).
    pub fn effective_authorization_webhook_cache_authorized_ttl(&self) -> std::time::Duration {
        nonzero_or(
            self.authorization
                .as_ref()
                .and_then(|a| a.webhook.cache_authorized_ttl),
            300,
        )
    }

    /// `authorization.webhook.cacheUnauthorizedTTL`, default 30s (defaults.go:107-109).
    pub fn effective_authorization_webhook_cache_unauthorized_ttl(&self) -> std::time::Duration {
        nonzero_or(
            self.authorization
                .as_ref()
                .and_then(|a| a.webhook.cache_unauthorized_ttl),
            30,
        )
    }

    /// `crashLoopBackOff.maxContainerRestartPeriod`; a *nil* pointer takes
    /// `MaxContainerBackOff` (defaults.go:311-314). Unlike the other durations an
    /// explicit zero is kept (and rejected by `validate`).
    pub fn effective_max_container_restart_period(&self) -> std::time::Duration {
        non_negative(Some(self.max_container_restart_period_ns())).unwrap_or_default()
    }

    /// `crashLoopBackOff.maxContainerRestartPeriod` with its sign, a nil
    /// pointer defaulted.
    pub fn max_container_restart_period_ns(&self) -> i64 {
        self.crash_loop_backoff
            .as_ref()
            .and_then(|c| c.max_container_restart_period)
            .unwrap_or_else(|| i64::try_from(MAX_CONTAINER_BACKOFF.as_nanos()).unwrap_or(i64::MAX))
    }

    /// Gate-aware defaulting of `crashLoopBackOff.maxContainerRestartPeriod`
    /// (v1beta1/defaults.go:311-315): only when `KubeletCrashLoopBackOffMax` is
    /// enabled is a nil pointer defaulted to `MaxContainerBackOff`; with the
    /// gate off the field stays unset (and `validate` rejects a set value).
    pub fn default_max_container_restart_period(
        configured: Option<std::time::Duration>,
    ) -> Option<std::time::Duration> {
        if kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::KubeletCrashLoopBackOffMax,
        ) {
            Some(configured.unwrap_or(MAX_CONTAINER_BACKOFF))
        } else {
            configured
        }
    }

    /// The defaulted value fed to `newCrashLoopBackOff` (kubelet.go:353-356).
    pub fn effective_max_container_restart_period_gated(&self) -> Option<std::time::Duration> {
        let configured = non_negative(
            self.crash_loop_backoff
                .as_ref()
                .and_then(|c| c.max_container_restart_period),
        );
        // SetDefaults_KubeletConfiguration resolves the gate on a copy with this
        // config's featureGates applied (defaults.go:69-72, 311-315). A bad
        // featureGates map panics upstream; `validate` rejects it here first.
        match self.local_gates() {
            Ok(g) => {
                if g.enabled(
                    kubernetes_rs_common::feature_gates::Feature::KubeletCrashLoopBackOffMax,
                ) {
                    Some(configured.unwrap_or(MAX_CONTAINER_BACKOFF))
                } else {
                    configured
                }
            }
            Err(_) => Self::default_max_container_restart_period(configured),
        }
    }

    /// `imagePullCredentialsVerificationPolicy` with the gate-aware default
    /// applied (v1beta1/defaults.go:317-321): `NeverVerifyPreloadedImages` when
    /// `KubeletEnsureSecretPulledImages` is enabled and the field is empty;
    /// otherwise the configured value (`None` when unset).
    pub fn effective_image_pull_credentials_verification_policy(&self) -> Option<String> {
        let configured = self
            .image_pull_credentials_verification_policy
            .clone()
            .filter(|s| !s.is_empty());
        let enabled = match self.local_gates() {
            Ok(g) => g.enabled_by_name("KubeletEnsureSecretPulledImages"),
            Err(_) => kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::KubeletEnsureSecretPulledImages,
            ),
        };
        if enabled {
            Some(configured.unwrap_or_else(|| "NeverVerifyPreloadedImages".to_string()))
        } else {
            configured
        }
    }

    /// `DefaultMutableFeatureGate.DeepCopy()` + `SetFromMap(featureGates)`
    /// (defaults.go:69-72, validation.go:58-64).
    pub fn local_gates(&self) -> Result<kubernetes_rs_common::feature_gates::LocalGates, String> {
        let mut g = kubernetes_rs_common::feature_gates::LocalGates::deep_copy();
        if let Some(m) = &self.feature_gates {
            let pairs: Vec<(String, bool)> = m.iter().map(|(k, v)| (k.clone(), *v)).collect();
            g.set_from_map(&pairs)?;
        }
        Ok(g)
    }

    /// `cpuCFSQuotaPeriod` with the upstream default applied (100ms).
    pub fn effective_cpu_cfs_quota_period(&self) -> std::time::Duration {
        non_negative(self.cpu_cfs_quota_period.filter(|ns| *ns != 0))
            .unwrap_or(std::time::Duration::from_millis(100))
    }

    /// What the CRI resources are computed with: the period is only honoured
    /// under `CustomCPUCFSQuotaPeriod`
    /// (kuberuntime_container_linux.go:296-305).
    pub fn effective_cpu_cfs(&self) -> CpuCfs {
        let mut cfs = CpuCfs {
            quota: self.cpu_cfs_quota.unwrap_or(true),
            ..Default::default()
        };
        if kubernetes_rs_common::feature_gates::gate_enabled("CustomCPUCFSQuotaPeriod")
            == Some(true)
        {
            cfs.period_us = self.effective_cpu_cfs_quota_period().as_micros() as i64;
        }
        cfs
    }

    /// `syncFrequency` in whole seconds, rounded up; `None` when unset or zero
    /// (zero is defaulted upstream, so it must not override the CLI/default).
    pub fn sync_frequency_secs(&self) -> Option<u64> {
        non_negative(self.sync_frequency)
            .filter(|d| !d.is_zero())
            .map(|d| d.as_secs() + u64::from(d.subsec_nanos() > 0))
    }

    /// Load configuration from a YAML file
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let config = Self::parse_file(path)?;
        config.validate()?;
        Ok(config)
    }

    /// Decode a configuration file without validating it. Startup applies the
    /// file's `featureGates` process-wide before validating (server.go:615-620).
    pub fn parse_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let contents = std::fs::read_to_string(path.as_ref())
            .with_context(|| format!("Failed to read config file: {:?}", path.as_ref()))?;

        let mut config: KubeletConfiguration = serde_yaml::from_str(&contents)
            .with_context(|| format!("Failed to parse config file: {:?}", path.as_ref()))?;
        config.resolve_relative_paths(&config_dir_of(path.as_ref())?);
        Ok(config.defaulted())
    }

    /// `resolveRelativePaths` (configfiles.go:82) over the fields of
    /// `KubeletConfigurationPathRefs` (helpers.go:22-31) decoded here.
    fn resolve_relative_paths(&mut self, root: &Path) {
        let client_ca = self
            .authentication
            .as_mut()
            .and_then(|a| a.x509.client_ca_file.as_mut());
        [
            client_ca,
            self.tls_cert_file.as_mut(),
            self.tls_private_key_file.as_mut(),
            self.resolv_conf.as_mut(),
            self.volume_plugin_dir.as_mut(),
            self.static_pod_path.as_mut(),
            self.pod_logs_dir.as_mut(),
        ]
        .into_iter()
        .flatten()
        .for_each(|path| resolve_relative_path(path, root));
    }

    /// Decode `--config` (or, without one, the flag defaults) with the
    /// `--config-dir` drop-ins merged over it, unvalidated like
    /// [`Self::parse_file`]. `mergeKubeletConfigurations`
    /// (cmd/kubelet/app/server.go:318-404): every `*.conf` file under `dir`, in
    /// lexical walk order, is applied as a JSON merge patch.
    pub fn parse_with_drop_ins<P: AsRef<Path>>(base: Option<&Path>, dir: P) -> Result<Self> {
        let mut merged = match base {
            // Only the main file's paths are resolved; a drop-in's are taken
            // as written (server.go:318-404).
            Some(path) => {
                let mut base = read_yaml(path)?;
                for pointer in PATH_FIELD_POINTERS {
                    if let Some(serde_json::Value::String(value)) = base.pointer_mut(pointer) {
                        resolve_relative_path(value, &config_dir_of(path)?);
                    }
                }
                base
            }
            // `applyLegacyDefaults` (options.go:211-221): what the flag-built
            // configuration holds where the file's defaults differ.
            None => serde_json::json!({
                "apiVersion": CONFIG_API_VERSION,
                "kind": CONFIG_KIND,
                "authentication": {
                    "anonymous": {"enabled": true},
                    "webhook": {"enabled": false},
                },
                "authorization": {"mode": "AlwaysAllow"},
            }),
        };
        let mut drop_ins = Vec::new();
        find_drop_ins(dir.as_ref(), &mut drop_ins).with_context(|| {
            format!(
                "failed to walk through kubelet dropin directory {:?}",
                dir.as_ref()
            )
        })?;
        for path in drop_ins {
            let patch = read_yaml(&path)?;
            check_drop_in_kind(&patch)
                .with_context(|| format!("failed to load kubelet dropin file, path: {path:?}"))?;
            json_merge_patch(&mut merged, patch);
        }
        let config: KubeletConfiguration =
            serde_json::from_value(merged).context("failed to unmarshal merged configuration")?;
        Ok(config.defaulted())
    }

    /// The zero-value rules of `SetDefaults_KubeletConfiguration`
    /// (v1beta1/defaults.go): a file's zero is unset. It runs when the file is
    /// decoded, before the flags are applied (`kubeletConfigFlagPrecedence`,
    /// cmd/kubelet/app/server.go:405-431), so a zero from a flag stays.
    fn defaulted(mut self) -> Self {
        fn unset<T: Default + PartialEq>(field: &mut Option<T>) {
            if *field == Some(T::default()) {
                *field = None;
            }
        }
        unset(&mut self.registry_burst);
        unset(&mut self.max_pods);
        unset(&mut self.sync_frequency);
        unset(&mut self.file_check_frequency);
        unset(&mut self.http_check_frequency);
        unset(&mut self.node_status_update_frequency);
        unset(&mut self.runtime_request_timeout);
        unset(&mut self.volume_stats_agg_period);
        unset(&mut self.image_minimum_gc_age);
        unset(&mut self.container_log_max_size);
        self
    }

    /// Validate the configuration
    pub fn validate(&self) -> Result<()> {
        // Validate API version
        if self.api_version != "kubelet.config.k8s.io/v1beta1" {
            anyhow::bail!(
                "Unsupported apiVersion: {}. Expected: kubelet.config.k8s.io/v1beta1",
                self.api_version
            );
        }

        // Validate kind
        if self.kind != "KubeletConfiguration" {
            anyhow::bail!(
                "Invalid kind: {}. Expected: KubeletConfiguration",
                self.kind
            );
        }

        match self.validation_errors().as_slice() {
            [] => Ok(()),
            [only] => anyhow::bail!("{only}"),
            // utilerrors.NewAggregate formats multiple errors as "[a, b]".
            all => anyhow::bail!("[{}]", all.join(", ")),
        }
    }

    /// The graceful node shutdown rules of `ValidateKubeletConfiguration`
    /// (validation.go:181-206). `%v` of a `metav1.Duration` prints `{30s}`.
    fn shutdown_errors(
        &self,
        gates: &kubernetes_rs_common::feature_gates::LocalGates,
    ) -> Vec<String> {
        use kubernetes_rs_common::feature_gates::Feature;
        let format = |ns| {
            format!(
                "{{{}}}",
                kubernetes_rs_common::go_duration::format_go_duration(ns)
            )
        };
        let period = self.shutdown_grace_period.unwrap_or(0);
        let critical = self.shutdown_grace_period_critical_pods.unwrap_or(0);
        let enabled = gates.enabled(Feature::GracefulNodeShutdown);
        let mut errs = Vec::new();
        if enabled {
            if critical > period {
                errs.push(format!(
                    "invalid configuration: shutdownGracePeriodCriticalPods {} must be <= shutdownGracePeriod {}",
                    format(critical),
                    format(period)
                ));
            }
            for (field, value) in [
                ("shutdownGracePeriod", period),
                ("shutdownGracePeriodCriticalPods", critical),
            ] {
                if value < 0 || (value > 0 && value < NANOS_PER_SECOND) {
                    errs.push(format!(
                        "invalid configuration: {field} {} must be either zero or otherwise >= 1 sec",
                        format(value)
                    ));
                }
            }
        }
        let set = period > 0 || critical > 0;
        if set && !enabled {
            errs.push("invalid configuration: specifying shutdownGracePeriod or shutdownGracePeriodCriticalPods requires feature gate GracefulNodeShutdown".to_string());
        }
        let by_priority = self
            .shutdown_grace_period_by_pod_priority
            .as_ref()
            .is_some_and(|p| !p.is_empty());
        if gates.enabled(Feature::GracefulNodeShutdownBasedOnPodPriority) {
            if by_priority && set {
                errs.push("invalid configuration: Cannot specify both shutdownGracePeriodByPodPriority and shutdownGracePeriod at the same time".to_string());
            }
        } else if by_priority {
            errs.push("invalid configuration: Specifying shutdownGracePeriodByPodPriority requires feature gate GracefulNodeShutdownBasedOnPodPriority".to_string());
        }
        errs
    }

    /// Every validation failure, accumulated like upstream's
    /// `ValidateKubeletConfiguration` (`allErrors`), in upstream order.
    pub fn validation_errors(&self) -> Vec<String> {
        let mut errs: Vec<String> = Vec::new();
        // validation.go:58-64: validate against the gates this config will run
        // with, on a copy; a SetFromMap error is returned on its own.
        let local_gates = match self.local_gates() {
            Ok(g) => g,
            Err(e) => return vec![e],
        };
        errs.extend(local_gates.validate());
        // validation.go:66-68.
        if self.effective_node_lease_duration_seconds() <= 0 {
            errs.push(
                "invalid configuration: nodeLeaseDurationSeconds must be greater than 0"
                    .to_string(),
            );
        }
        // validation.go:132-134; 0 is defaulted (defaults.go:89-91).
        if let Some(port) = self.port {
            if port != 0 && !(1..=65535).contains(&port) {
                errs.push(format!(
                    "invalid configuration: port (--port) {port} must be between 1 and 65535, inclusive"
                ));
            }
        }
        // validation.go:78-80.
        if let Some(port) = self.healthz_port {
            if port != 0 && !(1..=65535).contains(&port) {
                errs.push(format!(
                    "invalid configuration: healthzPort (--healthz-port) {port} must be between 1 and 65535, inclusive"
                ));
            }
        }
        // validation.go:81-86.
        const DEFAULT_CFS_PERIOD_NS: i64 = 100_000_000;
        let period = self.cpu_cfs_quota_period.unwrap_or(DEFAULT_CFS_PERIOD_NS);
        let printed = || kubernetes_rs_common::go_duration::format_go_duration(period);
        if !local_gates.enabled_by_name("CustomCPUCFSQuotaPeriod") {
            if period != DEFAULT_CFS_PERIOD_NS {
                errs.push(format!(
                    "invalid configuration: cpuCFSQuotaPeriod (--cpu-cfs-quota-period) {{{}}} requires feature gate CustomCPUCFSQuotaPeriod",
                    printed()
                ));
            }
        } else if !(1_000_000..=NANOS_PER_SECOND).contains(&period) {
            errs.push(format!(
                "invalid configuration: cpuCFSQuotaPeriod (--cpu-cfs-quota-period) {{{}}} must be between 1ms and 1sec, inclusive",
                printed()
            ));
        }
        // validation.go:120-129.
        if let Some(n) = self.max_open_files.filter(|n| *n < 0) {
            errs.push(format!(
                "invalid configuration: maxOpenFiles (--max-open-files) {n} must not be a negative number"
            ));
        }
        if let Some(n) = self.oom_score_adj.filter(|n| !(-1000..=1000).contains(n)) {
            errs.push(format!(
                "invalid configuration: oomScoreAdj (--oom-score-adj) {n} must be between -1000 and 1000, inclusive"
            ));
        }
        // Validate paths exist if specified
        if let Some(root_dir) = &self.root_dir {
            let path = PathBuf::from(root_dir);
            if !path.exists() {
                tracing::warn!(
                    "Root directory does not exist and will be created: {}",
                    root_dir
                );
            }
        }

        if let Some(volume_dir) = &self.volume_dir {
            let path = PathBuf::from(volume_dir);
            if !path.exists() {
                tracing::warn!(
                    "Volume directory does not exist and will be created: {}",
                    volume_dir
                );
            }
        }

        // Validate sync frequency
        if let Some(sync_freq) = self.sync_frequency_secs() {
            if sync_freq > 3600 {
                tracing::warn!(
                    "syncFrequency of {} seconds is unusually high (> 1 hour)",
                    sync_freq
                );
            }
        }

        // Validate log level
        if let Some(level) = &self.log_level {
            match level.to_lowercase().as_str() {
                "trace" | "debug" | "info" | "warn" | "error" => {}
                _ => errs.push(format!(
                    "Invalid logLevel: {}. Must be one of: trace, debug, info, warn, error",
                    level
                )),
            }
        }

        // --- Resource management (pkg/kubelet/apis/config/validation/validation.go) ---
        // Like upstream, every failure is accumulated and reported together.
        // systemCgroups requires cgroupRoot (validation.go:69-71).
        if self
            .system_cgroups
            .as_deref()
            .is_some_and(|v| !v.is_empty())
            && self.cgroup_root.as_deref().is_none_or(str::is_empty)
        {
            errs.push("invalid configuration: systemCgroups (--system-cgroups) was specified and cgroupRoot (--cgroup-root) was not specified".to_string());
        }
        // validation.go:87-103 (`ValidateKubeletConfiguration`). The
        // ImageMaximumGCAge gate is GA and locked on in 1.35, so the
        // "feature gate is required" rule can not fire.
        let high = self.effective_image_gc_high_threshold_percent();
        let low = self.effective_image_gc_low_threshold_percent();
        if !(0..=100).contains(&high) {
            errs.push(format!(
                "invalid configuration: imageGCHighThresholdPercent (--image-gc-high-threshold) {high} must be between 0 and 100, inclusive"
            ));
        }
        if !(0..=100).contains(&low) {
            errs.push(format!(
                "invalid configuration: imageGCLowThresholdPercent (--image-gc-low-threshold) {low} must be between 0 and 100, inclusive"
            ));
        }
        if low >= high {
            errs.push(format!(
                "invalid configuration: imageGCLowThresholdPercent (--image-gc-low-threshold) {low} must be less than imageGCHighThresholdPercent (--image-gc-high-threshold) {high}"
            ));
        }
        let max_age_ns = self.image_maximum_gc_age.unwrap_or(0);
        if max_age_ns < 0 {
            errs.push(format!(
                "invalid configuration: imageMaximumGCAge {} must not be negative",
                kubernetes_rs_common::go_duration::format_go_duration(max_age_ns)
            ));
        }
        let min_age_ns = self.image_minimum_gc_age_ns();
        if max_age_ns > 0 && max_age_ns <= min_age_ns {
            errs.push(format!(
                "invalid configuration: imageMaximumGCAge {} must be greater than imageMinimumGCAge {}",
                kubernetes_rs_common::go_duration::format_go_duration(max_age_ns),
                kubernetes_rs_common::go_duration::format_go_duration(min_age_ns)
            ));
        }

        // topologyManagerPolicy enum (validation.go:169-177).
        match self.effective_topology_manager_policy() {
            "none" | "best-effort" | "restricted" | "single-numa-node" => {}
            other => errs.push(format!(
                "invalid configuration: topologyManagerPolicy (--topology-manager-policy) {:?} must be one of: [\"none\" \"best-effort\" \"restricted\" \"single-numa-node\"]",
                other
            )),
        }

        // topologyManagerScope enum (validation.go:179-185).
        match self.effective_topology_manager_scope() {
            "container" | "pod" => {}
            other => errs.push(format!(
                "invalid configuration: topologyManagerScope (--topology-manager-scope) {:?} must be one of: \"container\", or \"pod\"",
                other
            )),
        }

        errs.extend(self.shutdown_errors(&local_gates));

        // validation.go:219-228. KubeletCrashLoopBackOffMax is Beta/default-on in
        // 1.35 (kube_features.go:1429-1432); the nil case is the defaulted 300s
        // (defaults.go:311-315) so only a set value is range-checked.
        let period = self
            .crash_loop_backoff
            .as_ref()
            .and_then(|c| c.max_container_restart_period);
        if local_gates
            .enabled(kubernetes_rs_common::feature_gates::Feature::KubeletCrashLoopBackOffMax)
        {
            if let Some(ns) = period {
                // `Duration.Milliseconds` truncates toward zero.
                let ms = ns / 1_000_000;
                if !(1000..=300_000).contains(&ms) {
                    errs.push(format!(
                        "invalid configuration: CrashLoopBackOff.MaxContainerRestartPeriod (got: {} seconds) must be set between 1s and 300s",
                        ns as f64 / NANOS_PER_SECOND as f64
                    ));
                }
            }
        } else if period.is_some() {
            errs.push("invalid configuration: FeatureGate KubeletCrashLoopBackOffMax not enabled, CrashLoopBackOff.MaxContainerRestartPeriod must not be set".to_string());
        }

        // enforceNodeAllocatable (validation.go:236-282).
        let enforce = self.effective_enforce_node_allocatable();
        let mut reserved_keys: std::collections::HashSet<&str> = Default::default();
        for val in &enforce {
            reserved_keys.insert(val.as_str());
        }
        if reserved_keys.contains("system-reserved")
            && reserved_keys.contains("system-reserved-compressible")
        {
            errs.push("invalid configuration: both \"system-reserved\" and \"system-reserved-compressible\" cannot be specified together in enforceNodeAllocatable (--enforce-node-allocatable)".to_string());
        }
        if reserved_keys.contains("kube-reserved")
            && reserved_keys.contains("kube-reserved-compressible")
        {
            errs.push("invalid configuration: both \"kube-reserved\" and \"kube-reserved-compressible\" cannot be specified together in enforceNodeAllocatable (--enforce-node-allocatable)".to_string());
        }
        let mut seen: std::collections::HashSet<&str> = Default::default();
        for val in &enforce {
            if !seen.insert(val.as_str()) {
                errs.push(format!(
                    "invalid configuration: duplicated enforcements {:?} in enforceNodeAllocatable (--enforce-node-allocatable)",
                    val
                ));
                continue;
            }
            match val.as_str() {
                "pods" => {}
                "system-reserved" | "system-reserved-compressible" => {
                    if self
                        .system_reserved_cgroup
                        .as_deref()
                        .unwrap_or("")
                        .is_empty()
                    {
                        errs.push("invalid configuration: systemReservedCgroup (--system-reserved-cgroup) must be specified when \"system-reserved\" or \"system-reserved-compressible\" included in enforceNodeAllocatable (--enforce-node-allocatable)".to_string());
                    }
                }
                "kube-reserved" | "kube-reserved-compressible" => {
                    if self
                        .kube_reserved_cgroup
                        .as_deref()
                        .unwrap_or("")
                        .is_empty()
                    {
                        errs.push("invalid configuration: kubeReservedCgroup (--kube-reserved-cgroup) must be specified when \"kube-reserved\" or \"kube-reserved-compressible\" included in enforceNodeAllocatable (--enforce-node-allocatable)".to_string());
                    }
                }
                "none" => {
                    if enforce.len() > 1 {
                        errs.push("invalid configuration: enforceNodeAllocatable (--enforce-node-allocatable) may not contain additional enforcements when \"none\" is specified".to_string());
                    }
                    // Skip all further checks when this is explicitly "none".
                    continue;
                }
                other => {
                    errs.push(format!(
                        "invalid configuration: option {:?} specified for enforceNodeAllocatable (--enforce-node-allocatable). Valid options are \"pods\", \"system-reserved\", \"system-reserved-compressible\", \"kube-reserved\", \"kube-reserved-compressible\" or \"none\"",
                        other
                    ));
                    continue;
                }
            }
            if !self.effective_cgroups_per_qos() {
                errs.push(format!(
                    "invalid configuration: cgroupsPerQOS (--cgroups-per-qos) must be set to true when \"{}\" contained in enforceNodeAllocatable (--enforce-node-allocatable)",
                    val
                ));
            }
        }

        // reservedSystemCPUs (validation.go:318-326).
        let reserved_cpus = self.reserved_system_cpus.as_deref().unwrap_or("");
        if !reserved_cpus.is_empty() {
            // --reserved-cpus does not support --system-reserved-cgroup or --kube-reserved-cgroup
            if !self
                .system_reserved_cgroup
                .as_deref()
                .unwrap_or("")
                .is_empty()
                || !self
                    .kube_reserved_cgroup
                    .as_deref()
                    .unwrap_or("")
                    .is_empty()
            {
                errs.push("invalid configuration: can't use reservedSystemCPUs (--reserved-cpus) with systemReservedCgroup (--system-reserved-cgroup) or kubeReservedCgroup (--kube-reserved-cgroup)".to_string());
            }
            if let Err(e) = crate::cpuset::parse(reserved_cpus) {
                errs.push(format!(
                    "invalid configuration: unable to parse reservedSystemCPUs (--reserved-cpus) {}, error: {}",
                    reserved_cpus,
                    e
                ));
            }
        }

        // reservedMemory (validation_reserved_memory.go:28-57).
        let mut seen_per_node: std::collections::HashMap<i32, std::collections::HashSet<String>> =
            Default::default();
        for reservation in &self.reserved_memory {
            let Some(limits) = reservation.limits.as_ref() else {
                continue;
            };
            for (resource_name, raw_quantity) in limits {
                if resource_name != "memory" && !resource_name.starts_with("hugepages-") {
                    errs.push(format!(
                        "invalid configuration: the limit type {:?} for NUMA node {} is not supported, only [memory hugepages-<HugePageSize>] is accepted",
                        resource_name,
                        reservation.numa_node
                    ));
                }
                let quantity = match kubernetes_rs_common::quantity::Quantity::parse(raw_quantity) {
                    Ok(q) => q,
                    Err(e) => {
                        errs.push(format!(
                            "invalid configuration: unable to parse reserved memory quantity {:?} for NUMA node {} and resource {:?}: {}",
                            raw_quantity, reservation.numa_node, resource_name, e
                        ));
                        continue;
                    }
                };
                if quantity.is_zero() {
                    errs.push(format!(
                        "invalid configuration: reserved memory may not be zero for NUMA node {} and resource {:?}",
                        reservation.numa_node,
                        resource_name
                    ));
                }
                let entry = seen_per_node.entry(reservation.numa_node).or_default();
                if !entry.insert(resource_name.clone()) {
                    errs.push(format!(
                        "invalid configuration: the reserved memory has a duplicate value for NUMA node {} and resource {:?}",
                        reservation.numa_node,
                        resource_name
                    ));
                }
            }
        }

        // ValidateKubeletConfiguration (validation.go:355-361).
        if self.system_log_query_enabled() {
            if !local_gates.enabled_by_name("NodeLogQuery") {
                errs.push("invalid configuration: NodeLogQuery feature gate is required for enableSystemLogQuery".to_string());
            }
            if !self.system_log_handler_enabled() {
                errs.push("invalid configuration: enableSystemLogHandler is required for enableSystemLogQuery".to_string());
            }
        }

        // validation.go:363-373.
        let log = self.effective_container_log_config();
        if log.max_workers < 1 {
            errs.push(
                "invalid configuration: containerLogMaxWorkers must be greater than or equal to 1"
                    .to_string(),
            );
        }
        if self.container_log_monitor_interval_ns() < 3 * NANOS_PER_SECOND {
            errs.push("invalid configuration: containerLogMonitorInterval must be a positive time duration greater than or equal to 3s".to_string());
        }
        if log.max_files <= 1 {
            errs.push(
                "invalid configuration: containerLogMaxFiles must be greater than 1".to_string(),
            );
        }

        // validation.go:117-119.
        if let Some(n) = self.node_status_max_images.filter(|n| *n < -1) {
            errs.push(format!(
                "invalid configuration: nodeStatusMaxImages (--node-status-max-images) {n} must be -1 or greater"
            ));
        }

        // validation.go:123-124 (maxPods) and :129-130 (podsPerCore).
        if let Some(v) = self.max_pods.filter(|v| *v < 0) {
            errs.push(format!(
                "invalid configuration: maxPods (--max-pods) {v} must not be a negative number"
            ));
        }
        if let Some(v) = self.pods_per_core.filter(|v| *v < 0) {
            errs.push(format!(
                "invalid configuration: podsPerCore (--pods-per-core) {v} must not be a negative number"
            ));
        }

        // validation.go:72-77 (eventBurst, eventRecordQPS) and :111-116
        // (kubeAPIBurst, kubeAPIQPS).
        errs.extend(validate_client_connection(
            self.event_burst,
            self.event_record_qps,
            self.kube_api_burst,
            self.kube_api_qps,
        ));

        // validation.go:138-143.
        if let Some(n) = self.registry_burst.filter(|n| *n < 0) {
            errs.push(format!(
                "invalid configuration: registryBurst (--registry-burst) {n} must not be a negative number"
            ));
        }
        if let Some(n) = self.registry_pull_qps.filter(|n| *n < 0) {
            errs.push(format!(
                "invalid configuration: registryPullQPS (--registry-qps) {n} must not be a negative number"
            ));
        }

        // validation.go:144-148.
        if let Some(n) = self.max_parallel_image_pulls.filter(|n| *n < 1) {
            errs.push(format!(
                "invalid configuration: maxParallelImagePulls {n} must be a positive number"
            ));
        }
        if self.effective_serialize_image_pulls()
            && self.max_parallel_image_pulls.is_some_and(|n| n > 1)
        {
            errs.push("invalid configuration: maxParallelImagePulls cannot be larger than 1 unless SerializeImagePulls (--serialize-image-pulls) is set to false".to_string());
        }

        // validation.go:150-152.
        if self.server_tls_bootstrap
            && !local_gates.enabled_by_name("RotateKubeletServerCertificate")
        {
            errs.push("invalid configuration: serverTLSBootstrap true requires feature gate RotateKubeletServerCertificate".to_string());
        }

        // validation.go:153-155.
        if self.run_once {
            errs.push(RUN_ONCE_DEPRECATED.to_string());
        }

        // validation.go:294-317 (imagePullCredentialsVerificationPolicy).
        let policy = self
            .effective_image_pull_credentials_verification_policy()
            .unwrap_or_default();
        let allowlist: &[String] = self
            .preloaded_images_verification_allowlist
            .as_deref()
            .unwrap_or(&[]);
        if local_gates.enabled_by_name("KubeletEnsureSecretPulledImages") {
            if crate::image_manager::image_pull_policies::ImagePullCredentialsVerificationPolicy::parse(&policy)
                .is_err()
            {
                errs.push(format!(
                    "invalid configuration: option {policy:?} specified for imagePullCredentialsVerificationPolicy. Valid options are \"NeverVerify\", \"NeverVerifyPreloadedImages\", \"NeverVerifyAllowlistedImages\" or \"AlwaysVerify\""
                ));
            }
            if !allowlist.is_empty() && policy != "NeverVerifyAllowlistedImages" {
                errs.push("invalid configuration: can't set `preloadedImagesVerificationAllowlist` if `imagePullCredentialsVertificationPolicy` is not \"NeverVerifyAllowlistedImages\"".to_string());
            } else if let Err(e) =
                crate::image_manager::image_pull_policies::validate_allowlist_images_patterns(
                    allowlist,
                )
            {
                errs.push(format!(
                    "invalid configuration: invalid image pattern in `preloadedImagesVerificationAllowlist`: {e}"
                ));
            }
        } else {
            if !policy.is_empty() {
                errs.push("invalid configuration: `imagePullCredentialsVerificationPolicy` must not be set if KubeletEnsureSecretPulledImages feature gate is not enabled".to_string());
            }
            if !allowlist.is_empty() {
                errs.push("invalid configuration: `preloadedImagesVerificationAllowlist` must not be set if KubeletEnsureSecretPulledImages feature gate is not enabled".to_string());
            }
        }

        // validation.go:157-162 (registerWithTaints).
        for taint in self.register_with_taints.iter().flatten() {
            if let Err(e) = validate_register_with_taint(taint) {
                errs.push(e.to_string());
            }
        }

        // validation.go:206-216 (memorySwap): NodeSwap resolved on the local
        // gate copy that already merged this config's featureGates (:58-64).
        if let Err(e) = validate_memory_swap(
            Some(&self.memory_swap),
            local_gates.enabled_by_name("NodeSwap"),
        ) {
            errs.push(e.to_string());
        }

        // validation_linux.go:40-42.
        if let Err(e) = validate_single_process_oom_kill(
            self.single_process_oom_kill,
            crate::swap_util::is_cgroup2_unified_mode(),
        ) {
            errs.push(e.to_string());
        }
        // validation.go:375-393.
        errs.extend(validate_pod_logs_dir(
            self.pod_logs_dir.as_deref().unwrap_or_default(),
        ));

        // validation.go:347-349. The "required" check before it cannot fire:
        // the factor is defaulted.
        let factor = self.effective_memory_throttling_factor();
        if factor <= 0.0 || factor > 1.0 {
            errs.push(format!(
                "invalid configuration: memoryThrottlingFactor {factor} must be greater than 0 and less than or equal to 1.0"
            ));
        }

        errs
    }
}

/// validation.go:154, `runOnce` set via the file or `--runonce` (options.go:466).
pub const RUN_ONCE_DEPRECATED: &str = "invalid configuration: runOnce (--runOnce) true, Runonce mode has been deprecated and should not be set";

/// RuntimeConfig holds the resolved runtime configuration for the kubelet
/// after merging CLI flags, config file, environment variables, and defaults
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    /// Root directory for kubelet files
    pub root_dir: PathBuf,

    /// Directory for volume data
    pub volume_dir: PathBuf,

    /// Directory for volume plugins
    pub volume_plugin_dir: PathBuf,

    /// Sync frequency in seconds
    pub sync_frequency: u64,

    /// Port of the kubelet server
    pub port: u16,

    /// Log level
    pub log_level: String,

    /// Node name
    pub node_name: String,

    /// Etcd endpoints
    pub etcd_endpoints: Vec<String>,

    /// Kubernetes service ClusterIP (first IP in service CIDR)
    pub kubernetes_service_host: String,
}

/// Extract the first usable IP address from a CIDR range
/// For example, "10.96.0.0/12" -> "10.96.0.1"
fn first_ip_from_cidr(cidr: &str) -> Result<String> {
    use std::net::IpAddr;

    let parts: Vec<&str> = cidr.split('/').collect();
    if parts.len() != 2 {
        anyhow::bail!("Invalid CIDR format: {}", cidr);
    }

    let base_ip: IpAddr = parts[0]
        .parse()
        .with_context(|| format!("Invalid IP address in CIDR: {}", parts[0]))?;

    match base_ip {
        IpAddr::V4(ipv4) => {
            // Get the IP as u32, add 1, convert back
            let ip_u32 = u32::from(ipv4);
            let first_ip_u32 = ip_u32 + 1;
            let first_ip = std::net::Ipv4Addr::from(first_ip_u32);
            Ok(first_ip.to_string())
        }
        IpAddr::V6(ipv6) => {
            // For IPv6, convert to u128, add 1, convert back
            let ip_u128 = u128::from(ipv6);
            let first_ip_u128 = ip_u128 + 1;
            let first_ip = std::net::Ipv6Addr::from(first_ip_u128);
            Ok(first_ip.to_string())
        }
    }
}

impl RuntimeConfig {
    /// Build RuntimeConfig from multiple sources with proper precedence:
    /// CLI flags > Config file > Environment variables > Defaults
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        cli_root_dir: Option<String>,
        cli_volume_dir: Option<String>,
        cli_volume_plugin_dir: Option<String>,
        cli_sync_frequency: Option<u64>,
        cli_port: Option<u16>,
        cli_log_level: Option<String>,
        config_file: Option<KubeletConfiguration>,
        node_name: String,
        etcd_endpoints: Vec<String>,
    ) -> Result<Self> {
        // Determine root directory
        // Precedence: CLI > Config > Env > Default
        let root_dir = cli_root_dir
            .or_else(|| config_file.as_ref().and_then(|c| c.root_dir.clone()))
            .or_else(|| std::env::var("KUBELET_ROOT_DIR").ok())
            .unwrap_or_else(|| {
                // For development: use current dir, for production: /var/lib/kubelet
                std::env::current_dir()
                    .ok()
                    .and_then(|p| p.to_str().map(String::from))
                    .unwrap_or_else(|| "/var/lib/kubelet".to_string())
            });

        // Determine volume directory
        // Precedence: CLI > Config > Env > Root-dir-based default
        let volume_dir = cli_volume_dir
            .or_else(|| config_file.as_ref().and_then(|c| c.volume_dir.clone()))
            .or_else(|| std::env::var("KUBELET_VOLUMES_PATH").ok())
            .unwrap_or_else(|| format!("{}/volumes", root_dir));

        // Determine volume plugin directory
        let volume_plugin_dir = cli_volume_plugin_dir
            .or_else(|| {
                config_file
                    .as_ref()
                    .and_then(|c| c.volume_plugin_dir.clone())
            })
            .or_else(|| std::env::var("KUBELET_VOLUME_PLUGIN_DIR").ok())
            .unwrap_or_else(|| "/usr/libexec/kubernetes/kubelet-plugins/volume/exec".to_string());

        // Determine sync frequency
        let sync_frequency = cli_sync_frequency
            .or_else(|| config_file.as_ref().and_then(|c| c.sync_frequency_secs()))
            .unwrap_or(10);

        // The kubelet server's port (defaults.go:89-91).
        let port = cli_port
            .or_else(|| {
                let port = config_file.as_ref().and_then(|c| c.port)?;
                u16::try_from(port).ok().filter(|p| *p != 0)
            })
            .unwrap_or(10250);

        // Determine log level
        let log_level = cli_log_level
            .or_else(|| config_file.as_ref().and_then(|c| c.log_level.clone()))
            .or_else(|| std::env::var("RUST_LOG").ok())
            .unwrap_or_else(|| "info".to_string());

        // Determine cluster service CIDR and extract kubernetes service host IP
        // Precedence: Config > Env > Default (10.96.0.0/12)
        let cluster_service_cidr = config_file
            .as_ref()
            .and_then(|c| c.cluster_service_cidr.clone())
            .or_else(|| std::env::var("CLUSTER_SERVICE_CIDR").ok())
            .unwrap_or_else(|| "10.96.0.0/12".to_string());

        // Use KUBERNETES_SERVICE_HOST_OVERRIDE if set — this allows the API server
        // address to be configured for environments where ClusterIP routing doesn't
        // work from pod containers (e.g., Podman Machine without br_netfilter).
        // Falls back to the kubernetes service ClusterIP (10.96.0.1).
        let kubernetes_service_host = std::env::var("KUBERNETES_SERVICE_HOST_OVERRIDE")
            .unwrap_or_else(|_| {
                first_ip_from_cidr(&cluster_service_cidr)
                    .unwrap_or_else(|_| "10.96.0.1".to_string())
            });

        let config = Self {
            root_dir: PathBuf::from(root_dir),
            volume_dir: PathBuf::from(volume_dir),
            volume_plugin_dir: PathBuf::from(volume_plugin_dir),
            sync_frequency,
            port,
            log_level,
            node_name,
            etcd_endpoints,
            kubernetes_service_host,
        };

        config.validate()?;
        config.create_directories()?;

        Ok(config)
    }

    /// Validate the runtime configuration
    fn validate(&self) -> Result<()> {
        if self.node_name.is_empty() {
            anyhow::bail!("Node name cannot be empty");
        }

        if self.etcd_endpoints.is_empty() {
            anyhow::bail!("At least one etcd endpoint must be specified");
        }

        if self.sync_frequency == 0 {
            anyhow::bail!("Sync frequency must be greater than 0");
        }

        Ok(())
    }

    /// Create necessary directories
    fn create_directories(&self) -> Result<()> {
        // Create root directory
        std::fs::create_dir_all(&self.root_dir)
            .with_context(|| format!("Failed to create root directory: {:?}", self.root_dir))?;

        // Create volume directory
        std::fs::create_dir_all(&self.volume_dir)
            .with_context(|| format!("Failed to create volume directory: {:?}", self.volume_dir))?;

        // Create volume plugin directory
        if let Err(e) = std::fs::create_dir_all(&self.volume_plugin_dir) {
            tracing::warn!(
                "Failed to create volume plugin directory {:?}: {}. This is non-fatal for basic operation.",
                self.volume_plugin_dir,
                e
            );
        }

        Ok(())
    }

    /// Display the configuration (for logging/debugging)
    pub fn display(&self) -> String {
        format!(
            r#"Kubelet Runtime Configuration:
  Node Name: {}
  Root Directory: {}
  Volume Directory: {}
  Volume Plugin Directory: {}
  Sync Frequency: {}s
  Metrics Port: {}
  Log Level: {}
  Etcd Endpoints: {}"#,
            self.node_name,
            self.root_dir.display(),
            self.volume_dir.display(),
            self.volume_plugin_dir.display(),
            self.sync_frequency,
            self.port,
            self.log_level,
            self.etcd_endpoints.join(", ")
        )
    }
}

/// `--local-storage-capacity-isolation` over `localStorageCapacityIsolation`.
pub fn resolve_local_storage_capacity_isolation(
    flag: Option<bool>,
    file: Option<&KubeletConfiguration>,
) -> bool {
    flag.or_else(|| file.and_then(|c| c.local_storage_capacity_isolation))
        .unwrap_or(true)
}

/// `KubeletFlags.SeccompDefault || KubeletConfiguration.SeccompDefault`
/// (cmd/kubelet/app/server.go:1312): an explicit `--seccomp-default=false`
/// does not turn the config file off.
pub fn resolve_seccomp_default(flag: Option<bool>, file: Option<&KubeletConfiguration>) -> bool {
    flag == Some(true) || file.and_then(|c| c.seccomp_default) == Some(true)
}

/// Effective `failCgroupV1`: the `--fail-cgroupv1` flag, else the config file,
/// else true (v1beta1/defaults.go:292-294).
pub fn resolve_fail_cgroup_v1(flag: Option<bool>, file: Option<&KubeletConfiguration>) -> bool {
    flag.or_else(|| file.and_then(|c| c.fail_cgroup_v1))
        .unwrap_or(true)
}

/// `validateKubeletOSConfiguration` (validation_linux.go:35-38).
pub fn check_fail_cgroup_v1(fail_cgroup_v1: bool, cgroup2: bool) -> Result<()> {
    if fail_cgroup_v1 && !cgroup2 {
        anyhow::bail!(
            "kubelet is configured to not run on a host using cgroup v1. cgroup v1 support is unsupported and will be removed in a future release"
        );
    }
    Ok(())
}

/// Effective `failSwapOn`: an explicit `--fail-swap-on` flag overrides the
/// config file (upstream `kubeletConfigFlagPrecedence`, cmd/kubelet/app/server.go:404,
/// re-parses flags over the loaded KubeletConfiguration), and the default is true
/// (v1beta1/defaults.go SetDefaults_KubeletConfiguration).
pub fn resolve_fail_swap_on(flag: Option<bool>, file: Option<&KubeletConfiguration>) -> bool {
    flag.or_else(|| file.and_then(|c| c.fail_swap_on))
        .unwrap_or(true)
}
/// Effective `registerNode`: the flag, else the file, else true.
pub fn resolve_register_node(flag: Option<bool>, file: Option<&KubeletConfiguration>) -> bool {
    flag.or_else(|| file.and_then(|c| c.register_node))
        .unwrap_or(true)
}

/// `--provider-id` over `providerID` in the config file (options.go:447);
/// empty is unset.
pub fn resolve_provider_id(
    flag: Option<&str>,
    file: Option<&KubeletConfiguration>,
) -> Option<String> {
    flag.or_else(|| file.and_then(|c| c.provider_id.as_deref()))
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// `--pod-cidr` over `podCIDR` in the config file (options.go:461); empty is
/// unset.
pub fn resolve_pod_cidr(flag: Option<&str>, file: Option<&KubeletConfiguration>) -> Option<String> {
    flag.or_else(|| file.and_then(|c| c.pod_cidr.as_deref()))
        .filter(|cidr| !cidr.is_empty())
        .map(str::to_string)
}

/// The CRI endpoint set by `--container-runtime-endpoint` or, failing that, by
/// the config file, where an empty value is the unset one
/// (v1beta1/defaults.go:304-306). `None` leaves the environment or the default.
/// An empty flag is an error, as `NewRemoteRuntimeService("")` is upstream.
pub fn resolve_container_runtime_endpoint(
    flag: Option<&str>,
    file: Option<&KubeletConfiguration>,
) -> Result<Option<String>> {
    match flag {
        Some("") => anyhow::bail!("--container-runtime-endpoint must not be empty"),
        Some(endpoint) => Ok(Some(endpoint.to_string())),
        None => Ok(file
            .and_then(|c| c.container_runtime_endpoint.clone())
            .filter(|endpoint| !endpoint.is_empty())),
    }
}
