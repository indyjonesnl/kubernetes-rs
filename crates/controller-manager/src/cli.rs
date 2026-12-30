//! The `controller-manager` command line: flag definitions, flag-to-config
//! translation and the direct-storage startup path. Lives in the library (not
//! `main.rs`) so the generic controllers are monomorphized once, here. Public
//! (but hidden) only so `tests/it/cli_flags.rs` can exercise the flags.

use crate::controllers;

use crate::flags_concurrent_syncs::workers;
use anyhow::Result;
use clap::Parser;
use controllers::{
    apiservice::APIServiceAvailabilityController,
    clusterrole_aggregation::ClusterRoleAggregationController,
    cronjob::CronJobController,
    daemonset::DaemonSetController,
    deployment::DeploymentController,
    dynamic_provisioner::DynamicProvisionerController,
    endpoints::EndpointsController,
    endpointslice::EndpointSliceController,
    endpointslicemirroring::EndpointSliceMirroringController,
    ephemeral_volume::EphemeralVolumeController,
    garbage_collector::GarbageCollector,
    hpa::HorizontalPodAutoscalerController,
    hpa_metrics_client::HttpMetricsConfig,
    job::JobController,
    namespace::NamespaceController,
    node::NodeController,
    node_ipam::{self, NodeCidrMaskSizes, NodeIpamConfig},
    pod_disruption_budget::{PodDisruptionBudgetController, StalePodDisruptionController},
    priorityclass::PriorityClassController,
    pv_binder::PVBinderController,
    pv_protection::PvProtectionController,
    pvc_protection::PvcProtectionController,
    replicaset::ReplicaSetController,
    replicationcontroller::ReplicationControllerController,
    resource_quota::ResourceQuotaController,
    service::ServiceController,
    serviceaccount::ServiceAccountController,
    servicecidr::ServiceCIDRController,
    statefulset::StatefulSetController,
    storage_class::StorageClassController,
    storageversiongc::StorageVersionGCController,
    ttl::TtlController,
    ttl_after_finished::TTLAfterFinishedController,
    vac_protection::VacProtectionController,
    volume_data_source_validator::VolumeDataSourceValidator,
    volume_expansion::VolumeExpansionController,
};
use kubernetes_rs_middleware::healthz::MutableHealthzHandler;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::sync::Arc;
use tracing::{error, info, warn};

/// The recycler plugin config the flags describe, built the way
/// `newPersistentVolumeBinderController` (`core.go:322-325`) probes the volume
/// plugins: a template file that fails to load/validate aborts startup.
/// A macro because the bin's own `mod controllers` and the library crate each
/// carry a distinct copy of `pv_recycler`.
#[macro_export]
#[doc(hidden)]
macro_rules! recycler_config {
    ($args:expr, $module:path) => {{
        use $module::{PersistentVolumeRecyclerConfiguration, RecyclerConfig};
        let args: &$crate::cli::Args = $args;
        RecyclerConfig::from_configuration(&PersistentVolumeRecyclerConfiguration {
            minimum_timeout_nfs: args.pv_recycler_minimum_timeout_nfs,
            pod_template_file_path_nfs: args.pv_recycler_pod_template_filepath_nfs.clone(),
            increment_timeout_nfs: args.pv_recycler_increment_timeout_nfs,
            minimum_timeout_host_path: args.pv_recycler_minimum_timeout_hostpath,
            pod_template_file_path_host_path: args
                .pv_recycler_pod_template_filepath_hostpath
                .clone(),
            increment_timeout_host_path: args.pv_recycler_timeout_increment_hostpath,
        })
        .map(|c| {
            c.with_host_path_provisioning(args.sync_period_volume_flags.enable_hostpath_provisioner)
        })
        .map_err(|e| {
            anyhow::anyhow!(
                "failed to probe volume plugins when starting persistentvolume controller: {e}"
            )
        })
    }};
}

#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs-controller-manager")]
#[command(about = "kubernetes-rs Controller Manager - Runs controller loops")]
pub struct Args {
    /// Comma-separated `[component:]Gate=bool` pairs, e.g.
    /// `StorageCapacityScoring=true` or `kube:StorageCapacityScoring=true`;
    /// may be repeated (upstream `--feature-gates`,
    /// compatibility/registry.go:249-253). The component prefix defaults to
    /// `kube`; do not mix prefixed and unprefixed pairs.
    #[arg(long)]
    pub feature_gates: Vec<String>,

    /// The version the component emulates (APIs, features, ...), as
    /// `[component=]major.minor`, e.g. `--emulated-version=1.34`. Options are:
    /// kube=1.32..1.35(default:1.35) (upstream `--emulated-version`,
    /// compatibility/registry.go:231-236).
    #[arg(long, value_delimiter = ',')]
    pub emulated_version: Vec<String>,

    /// The min version of control plane components the server should be
    /// compatible with; must be <= `--emulated-version`. Options are:
    /// kube=1.32..1.35(default:1.34) (upstream `--min-compatibility-version`,
    /// compatibility/registry.go:243-247).
    #[arg(long, value_delimiter = ',')]
    pub min_compatibility_version: Vec<String>,

    /// Etcd endpoints (comma-separated)
    #[arg(long, default_value = "http://localhost:2379")]
    pub etcd_servers: String,

    /// Run a CSI external-provisioner for a driver: `<driver-name>=<controller
    /// socket path>` (the sidecar's `--csi-address`). Repeatable.
    #[arg(long = "csi-provisioner", value_name = "DRIVER=SOCKET")]
    pub csi_provisioners: Vec<String>,

    /// Run a CSI external-attacher for a driver: `<driver-name>=<controller
    /// socket path>` (the sidecar's `--csi-address` + `--attacher`).
    /// Repeatable.
    #[arg(long = "csi-attacher", value_name = "DRIVER=SOCKET")]
    pub csi_attachers: Vec<String>,

    /// Run the bootstrap signer (`bootstrapsigner`). Upstream registers it
    /// `isDisabledByDefault: true` (bootstrap.go:35); opt-in here too.
    #[arg(long = "bootstrap-signer-controller", default_value_t = false)]
    pub bootstrap_signer_controller: bool,
    /// Run the bootstrap token cleaner (`tokencleaner`). Upstream registers
    /// it `isDisabledByDefault: true` (bootstrap.go:59); opt-in here too.
    #[arg(long = "token-cleaner-controller", default_value_t = false)]
    pub token_cleaner_controller: bool,

    /// Run the SELinux warning controller (`selinux-warning-controller`):
    /// events and a metric when pods sharing a volume use conflicting SELinux
    /// labels. Disabled by default upstream; requires the
    /// `SELinuxChangePolicy` feature gate.
    #[arg(long = "selinux-warning-controller", default_value_t = false)]
    pub selinux_warning_controller: bool,

    /// `--terminated-pod-gc-threshold`: number of terminated pods that can
    /// exist before the pod garbage collector starts deleting the oldest.
    /// `<= 0` disables that pass (default 12500, podgc config defaults.go:34).
    #[arg(long, default_value_t = controllers::podgc::DEFAULT_TERMINATED_POD_GC_THRESHOLD, allow_hyphen_values = true)]
    pub terminated_pod_gc_threshold: i32,

    /// `AttachDetachControllerConfiguration.ReconcilerMaxWaitForUnmountDuration`
    /// (default 6m): how long a volume still mounted on an unhealthy node is
    /// kept attached before it is force detached.
    #[arg(long, default_value = "360")]
    pub attach_detach_max_wait_for_unmount_seconds: u64,

    /// `--disable-attach-detach-reconcile-sync`,
    /// `--attach-detach-reconcile-sync-period` and
    /// `--disable-force-detach-on-timeout` (options/attachdetachcontroller.go).
    #[command(flatten)]
    pub attach_detach_flags: crate::flags_attach_detach::AttachDetachFlags,

    /// `--default-fstype` of external-provisioner, for every `--csi-provisioner`.
    #[arg(long, default_value = "")]
    pub csi_default_fstype: String,

    /// `--reconcile-sync` of external-attacher (`main.go:76`), in seconds.
    #[arg(long, default_value_t = 60)]
    pub csi_attacher_reconcile_sync_seconds: u64,

    /// `--max-entries` of external-attacher (`main.go:72`); 0 means no limit.
    #[arg(long, default_value_t = 0)]
    pub csi_attacher_max_entries: i32,

    /// `--extra-create-metadata` of external-provisioner.
    #[arg(long)]
    pub csi_extra_create_metadata: bool,

    /// `--controller-publish-readonly` of external-provisioner.
    #[arg(long)]
    pub csi_controller_publish_readonly: bool,

    /// `--prevent-volume-mode-conversion` of external-provisioner
    /// (csi-provisioner.go:112, default true).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub csi_prevent_volume_mode_conversion: bool,

    /// `--retry-interval-start` of external-provisioner
    /// (csi-provisioner.go:83, default 1s): the initial retry interval of
    /// failed provisioning or deletion, doubling up to `--retry-interval-max`.
    #[arg(long, default_value = "1s", value_parser = parse_clean_up_period)]
    pub csi_retry_interval_start: std::time::Duration,

    /// `--snapshot-orphan-sweep-interval` of external-provisioner
    /// (csi-provisioner.go:88, default 5m): how often orphaned snapshot
    /// source-protection finalizers are removed. 0 disables the sweep.
    #[arg(long, default_value = "5m", value_parser = parse_clean_up_period)]
    pub csi_snapshot_orphan_sweep_interval: std::time::Duration,

    /// `--retry-interval-max` of external-provisioner
    /// (csi-provisioner.go:84, default 5m): the retry backoff cap and how long
    /// an infeasible claim is delayed.
    #[arg(long, default_value = "5m", value_parser = parse_clean_up_period)]
    pub csi_retry_interval_max: std::time::Duration,

    /// `--strict-topology` of external-provisioner (csi-provisioner.go:91):
    /// late binding passes only the selected node's topology to CreateVolume.
    #[arg(long)]
    pub csi_strict_topology: bool,

    /// Deprecated alias for `--feature-gates=CrossNamespaceVolumeDataSource=true`
    /// (alpha, default off): honour `dataSourceRef.namespace` when a
    /// ReferenceGrant allows it.
    #[arg(long)]
    pub csi_cross_namespace_volume_data_source: bool,

    /// `--immediate-topology` of external-provisioner (csi-provisioner.go:92,
    /// default true): immediate binding passes the aggregated cluster
    /// topology, or none when disabled.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub csi_immediate_topology: bool,

    /// `--node-deployment` of external-provisioner (csi-provisioner.go:106):
    /// deploy together with a CSI driver on a node to manage node-local
    /// volumes. Needs the `NODE_NAME` environment variable and a driver
    /// socket that serves the CSI Node service.
    #[arg(long)]
    pub csi_node_deployment: bool,

    /// `--node-deployment-immediate-binding` (csi-provisioner.go:107,
    /// default true).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub csi_node_deployment_immediate_binding: bool,

    /// `--node-deployment-base-delay` (csi-provisioner.go:108, default 20s).
    #[arg(long, default_value = "20s", value_parser = parse_clean_up_period)]
    pub csi_node_deployment_base_delay: std::time::Duration,

    /// `--node-deployment-max-delay` (csi-provisioner.go:109, default 60s).
    #[arg(long, default_value = "60s", value_parser = parse_clean_up_period)]
    pub csi_node_deployment_max_delay: std::time::Duration,

    /// `--enable-capacity` of external-provisioner (csi-provisioner.go:101):
    /// publish CSIStorageCapacity objects from the driver's GetCapacity for
    /// every `--csi-provisioner`. Needs the `NAMESPACE` environment variable
    /// (and `POD_NAME` unless the ownerref level is negative).
    #[arg(long)]
    pub csi_enable_capacity: bool,

    /// `--capacity-for-immediate-binding` (csi-provisioner.go:102).
    #[arg(long)]
    pub csi_capacity_for_immediate_binding: bool,

    /// `--capacity-poll-interval` (csi-provisioner.go:103, default 1m).
    #[arg(long, default_value = "1m", value_parser = parse_clean_up_period)]
    pub csi_capacity_poll_interval: std::time::Duration,

    /// `--capacity-ownerref-level` (csi-provisioner.go:104, default 1): -1 no
    /// owner, 0 the pod itself, 1 its StatefulSet/DaemonSet, 2 a Deployment.
    #[arg(long, default_value_t = 1, allow_hyphen_values = true)]
    pub csi_capacity_ownerref_level: i32,

    /// `--capacity-threads` (csi-provisioner.go:88, default 1): workers on the
    /// CSIStorageCapacity queue (`Controller.Run`, capacity.go:238-253).
    #[arg(long, default_value_t = 1)]
    pub csi_capacity_threads: u32,

    /// `--kube-api-capacity-qps` (csi-provisioner.go:98, default 1): QPS of the
    /// dedicated client that writes CSIStorageCapacity objects (:456). Zero
    /// means client-go's default of 5, a negative value no limit
    /// (`rest/config.go:370-381`).
    #[arg(long, default_value_t = 1.0, allow_hyphen_values = true)]
    pub csi_kube_api_capacity_qps: f64,

    /// `--kube-api-capacity-burst` (csi-provisioner.go:99, default 5): burst of
    /// that client (:457). Zero means client-go's default of 10.
    #[arg(long, default_value_t = 5, allow_hyphen_values = true)]
    pub csi_kube_api_capacity_burst: i32,

    /// Storage backend: "etcd" or "sqlite"
    #[arg(long, default_value = "etcd")]
    pub storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    pub data_dir: String,

    /// Log level
    #[arg(long, default_value = "info")]
    pub log_level: String,

    /// Upstream component-base logging flags (`-v`, `--vmodule`,
    /// `--logging-format`, `--log-flush-frequency`, `--log-*`).
    #[command(flatten)]
    pub logging: kubernetes_rs_logging::LoggingArgs,

    /// `--show-hidden-metrics-for-version`, `--disabled-metrics`.
    #[command(flatten)]
    pub metrics: kubernetes_rs_common::metrics_options::MetricsOptions,

    #[command(flatten)]
    pub version: kubernetes_rs_logging::VersionArgs,

    /// Controller sync interval in seconds
    #[arg(long, default_value = "5")]
    pub sync_interval: u64,

    /// The file path to a pod definition used as a template for NFS persistent
    /// volume recycling (`--pv-recycler-pod-template-filepath-nfs`,
    /// `options/persistentvolumebindercontroller.go:37`).
    #[arg(long, default_value = "")]
    pub pv_recycler_pod_template_filepath_nfs: String,

    /// The minimum ActiveDeadlineSeconds to use for an NFS Recycler pod.
    #[arg(long, default_value_t = 300)]
    pub pv_recycler_minimum_timeout_nfs: i32,

    /// the increment of time added per Gi to ActiveDeadlineSeconds for an NFS
    /// scrubber pod.
    #[arg(long, default_value_t = 30)]
    pub pv_recycler_increment_timeout_nfs: i32,

    /// The file path to a pod definition used as a template for HostPath
    /// persistent volume recycling. This is for development and testing only
    /// and will not work in a multi-node cluster.
    #[arg(long, default_value = "")]
    pub pv_recycler_pod_template_filepath_hostpath: String,

    /// The minimum ActiveDeadlineSeconds to use for a HostPath Recycler pod.
    /// This is for development and testing only and will not work in a
    /// multi-node cluster.
    #[arg(long, default_value_t = 60)]
    pub pv_recycler_minimum_timeout_hostpath: i32,

    /// the increment of time added per Gi to ActiveDeadlineSeconds for a
    /// HostPath scrubber pod. This is for development and testing only and
    /// will not work in a multi-node cluster. (Upstream registers this one as
    /// `--pv-recycler-timeout-increment-hostpath`, not `-increment-timeout-`:
    /// `persistentvolumebindercontroller.go:42`.)
    #[arg(long, default_value_t = 30)]
    pub pv_recycler_timeout_increment_hostpath: i32,

    /// Upstream `--cloud-provider` (`cloud-provider/options/cloudprovider.go:37`).
    /// In-tree providers are disabled since v1.31 (KEP-2395): only `external`
    /// (or empty) is accepted, anything else is rejected at startup
    /// (`cmd/kube-controller-manager/app/options/options.go:480-483`).
    #[arg(long)]
    pub cloud_provider: Option<String>,

    /// Cloud-shared, service-controller and content-type flags.
    #[command(flatten)]
    pub cloud_shared_flags: crate::flags_cloud_shared::CloudSharedFlags,

    /// Cluster name (`--cluster-name`, default `kubernetes`:
    /// cloud-provider/config/v1alpha1/defaults.go).
    #[arg(long, default_value = "kubernetes")]
    pub cluster_name: String,

    /// Accepted for compatibility: leader election is on unless
    /// `--leader-elect=false`.
    #[arg(long)]
    pub enable_leader_election: bool,

    /// Leader election identity (unique for each instance)
    #[arg(long)]
    pub leader_election_identity: Option<String>,

    /// Leader election lock key (etcd key of the retired etcd-lease elector;
    /// accepted and ignored, the lock is now a Lease -- see
    /// `--leader-election-resource-namespace` / `--leader-election-resource-name`).
    #[arg(long, hide = true)]
    pub leader_election_lock_key: Option<String>,

    /// Namespace of the leader-election Lease
    /// (`--leader-elect-resource-namespace`, kube-system by default).
    #[arg(
        long,
        alias = "leader-elect-resource-namespace",
        default_value = "kube-system"
    )]
    pub leader_election_resource_namespace: String,

    /// Name of the leader-election Lease (`--leader-elect-resource-name`).
    #[arg(
        long,
        alias = "leader-elect-resource-name",
        default_value = "kube-controller-manager"
    )]
    pub leader_election_resource_name: String,

    /// Leader election lease duration in seconds
    /// (`LeaseDuration`, 15s: component-base v1alpha1 defaults.go:37-39)
    #[arg(long, default_value = "15")]
    pub leader_election_lease_duration: u64,

    /// Seconds the acting leader retries refreshing leadership before giving up
    /// (`RenewDeadline`, 10s: defaults.go:40-42)
    #[arg(long, default_value = "10")]
    pub leader_election_renew_deadline: u64,

    /// Seconds between tries of leader-election actions
    /// (`RetryPeriod`, 2s: defaults.go:43-45)
    #[arg(long, default_value = "2")]
    pub leader_election_retry_period: u64,

    /// `SecureServing` (`--bind-address`, `--secure-port` default 10257,
    /// `--tls-cert-file`, ...): HTTPS for `/metrics`, `/statusz`, `/flagz`
    /// (cmd/kube-controller-manager/app/options/options.go:224-238).
    #[command(flatten)]
    pub secure_serving: kubernetes_rs_middleware::secure_serving::options::SecureServingFlags,

    /// `Authentication` (`--authentication-kubeconfig`, `--client-ca-file`, ...).
    #[command(flatten)]
    pub authentication: kubernetes_rs_middleware::secure_serving::options::AuthenticationFlags,

    /// `Authorization` (`--authorization-kubeconfig`, ...).
    #[command(flatten)]
    pub authorization: kubernetes_rs_middleware::secure_serving::options::AuthorizationFlags,

    /// Upstream `--master` (kube-controller-manager/app/options/options.go:308):
    /// the api-server address, overriding any in the kubeconfig. It wins over
    /// `--api-server-url` (`clientcmd.BuildConfigFromFlags`).
    #[arg(long, default_value = "")]
    pub master: String,

    /// API server base URL for the HPA metrics client
    #[arg(long, default_value = "https://api-server:6443")]
    pub api_server_url: String,

    /// Directory holding the controller-manager client cert/key + CA for the metrics client
    #[arg(long, default_value = "/etc/kubernetes/pki")]
    pub pki_dir: String,

    /// Upstream `--horizontal-pod-autoscaler-tolerance`
    /// (`cmd/kube-controller-manager/app/options/hpacontroller.go:41`, default
    /// 0.1): the minimum change (from 1.0) in the desired-to-actual metrics
    /// ratio for the HPA to consider scaling.
    #[arg(long, default_value_t = 0.1)]
    pub horizontal_pod_autoscaler_tolerance: f64,

    /// Upstream `--horizontal-pod-autoscaler-sync-period`
    /// (`options/hpacontroller.go:40`, default 15s,
    /// `config/v1alpha1/defaults.go:41`).
    #[arg(long, default_value = "15s", value_parser = parse_clean_up_period)]
    pub horizontal_pod_autoscaler_sync_period: std::time::Duration,

    /// Upstream `--horizontal-pod-autoscaler-downscale-stabilization`
    /// (`hpacontroller.go:41`, default 5m, `defaults.go:44`).
    #[arg(long, default_value = "5m", value_parser = parse_clean_up_period)]
    pub horizontal_pod_autoscaler_downscale_stabilization: std::time::Duration,

    /// Upstream `--horizontal-pod-autoscaler-cpu-initialization-period`
    /// (default 5m, `defaults.go:47`).
    #[arg(long, default_value = "5m", value_parser = parse_clean_up_period)]
    pub horizontal_pod_autoscaler_cpu_initialization_period: std::time::Duration,

    /// Upstream `--horizontal-pod-autoscaler-initial-readiness-delay`
    /// (default 30s, `defaults.go:50`).
    #[arg(long, default_value = "30s", value_parser = parse_clean_up_period)]
    pub horizontal_pod_autoscaler_initial_readiness_delay: std::time::Duration,

    /// Skip api-server cert verification for the HPA metrics client. Defaults to
    /// true because the cluster ships a self-signed api-server cert.
    #[arg(long, default_value_t = true)]
    pub metrics_insecure_skip_tls_verify: bool,

    /// Path to a kubeconfig for API mode (CA + server URL). When set, the
    /// controller-manager runs as an api-server client (every controller's
    /// `Storage` calls proxy to the api-server via `ApiStorage`) with no direct
    /// storage handle — the in-cluster static-pod path. When unset, the storage
    /// backend is used (all-in-one / legacy compose path).
    #[arg(long)]
    pub kubeconfig: Option<String>,

    /// Sustained requests/second EACH controller's api client may send
    /// (upstream `--kube-api-qps`; upstream's default is 20,
    /// `pkg/controller/apis/config/v1alpha1/defaults.go:59`). Applied per
    /// controller, not shared: every controller gets its own limiter (#1863).
    /// `<= 0` disables client-side throttling. API mode only.
    #[arg(long, default_value_t = kubernetes_rs_client::ratelimit::CONTROLLER_MANAGER_QPS)]
    pub kube_api_qps: f64,

    /// Burst each controller's api client may send at once (upstream
    /// `--kube-api-burst`, default 30: `defaults.go:62`). API mode only.
    #[arg(long, default_value_t = kubernetes_rs_client::ratelimit::CONTROLLER_MANAGER_BURST)]
    pub kube_api_burst: f64,

    /// Skip TLS verification for the api-server data-plane connection in API
    /// mode (the kubeconfig CA normally validates the self-signed cert).
    #[arg(long)]
    pub insecure_skip_tls_verify: bool,

    /// Allocate `node.spec.podCIDR` from `--cluster-cidr` (node IPAM). Off by
    /// default, matching upstream kube-controller-manager. Requires
    /// `--cluster-cidr` when enabled.
    /// A pflag bool: bare `--allocate-node-cidrs` or `=true|false` (kubeadm
    /// passes `--allocate-node-cidrs=true`,
    /// `cmd/kubeadm/app/phases/controlplane/manifests.go:352`).
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value = "false",
        action = clap::ArgAction::Set
    )]
    pub allocate_node_cidrs: bool,

    /// NoExecute taints per second applied to nodes of a healthy zone
    /// (upstream `--node-eviction-rate`, default 0.1).
    #[arg(long, default_value = "0.1")]
    pub node_eviction_rate: f32,

    /// Eviction rate used when a zone is unhealthy and the cluster is large
    /// (upstream `--secondary-node-eviction-rate`, default 0.01).
    #[arg(long, default_value = "0.01")]
    pub secondary_node_eviction_rate: f32,

    /// Number of nodes above which a partially disrupted zone is "large" and
    /// uses the secondary rate; at or below it evictions stop (upstream
    /// `--large-cluster-size-threshold`, default 50).
    #[arg(long, default_value = "50")]
    pub large_cluster_size_threshold: i32,

    /// Fraction of not-ready nodes at which a zone is partially disrupted
    /// (upstream `--unhealthy-zone-threshold`, default 0.55).
    #[arg(long, default_value = "0.55")]
    pub unhealthy_zone_threshold: f32,

    /// Cluster pod-network CIDR(s) carved into per-node subnets (e.g.
    /// `10.244.0.0/16`, or `10.244.0.0/16,fd00::/48` for dual-stack: at most
    /// two, one per IP family). Only used when `--allocate-node-cidrs` is set.
    #[arg(long)]
    pub cluster_cidr: Option<String>,

    /// Per-node pod-CIDR mask size for a single-stack cluster. Default 24 for
    /// IPv4 and 64 for IPv6; not allowed with a dual-stack `--cluster-cidr`.
    #[arg(long, default_value = "0")]
    pub node_cidr_mask_size: u8,

    /// IPv4 per-node pod-CIDR mask size in a dual-stack cluster. Default 24.
    #[arg(long, default_value = "0")]
    pub node_cidr_mask_size_ipv4: u8,

    /// IPv6 per-node pod-CIDR mask size in a dual-stack cluster. Default 64.
    #[arg(long, default_value = "0")]
    pub node_cidr_mask_size_ipv6: u8,

    /// Service CIDR(s) (e.g. `10.96.0.0/12`, at most two, one per family).
    /// When it overlaps `--cluster-cidr`,
    /// the overlapping subnets are never allocated to nodes (upstream
    /// `--service-cluster-ip-range`, `filterOutServiceRange`). Also the range
    /// the Service controller allocates ClusterIPs from; the node-IPAM filter
    /// only applies when `--allocate-node-cidrs` is set.
    #[arg(long)]
    pub service_cluster_ip_range: Option<String>,

    /// The period of time since the last usage of a legacy service account
    /// token before it can be deleted (upstream
    /// `--legacy-service-account-token-clean-up-period`, default 365d:
    /// `cmd/kube-controller-manager/app/options/legacyserviceaccounttokencleaner.go:36`).
    /// Go duration syntax (`8760h`).
    #[arg(
        long,
        default_value = "8760h",
        value_parser = parse_clean_up_period
    )]
    pub legacy_service_account_token_clean_up_period: std::time::Duration,

    /// Endpoint-family flags (`options/endpoint*controller.go`).
    #[command(flatten)]
    pub endpoint_flags: crate::flags_endpoint::EndpointFlags,

    /// Upstream `--leader-elect` (`leaderelectionconfig.go:26-30`), a pflag
    /// bool defaulting to true.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub leader_elect: Option<bool>,

    /// `--concurrent-*-syncs` (`options/*controller.go`).
    #[command(flatten)]
    pub(crate) concurrent_syncs_flags: crate::flags_concurrent_syncs::ConcurrentSyncsFlags,

    /// Node-lifecycle grace-period flags (`options/nodelifecyclecontroller.go`).
    #[command(flatten)]
    pub(crate) node_lifecycle_flags: crate::flags_node_lifecycle::NodeLifecycleFlags,

    /// Upstream `--leader-elect-lease-duration` (Go duration, e.g. `15s`).
    #[arg(long)]
    pub leader_elect_lease_duration: Option<String>,

    /// Upstream `--leader-elect-renew-deadline` (Go duration, e.g. `10s`).
    #[arg(long)]
    pub leader_elect_renew_deadline: Option<String>,

    /// Upstream `--leader-elect-retry-period` (Go duration, e.g. `2s`).
    #[arg(long)]
    pub leader_elect_retry_period: Option<String>,

    /// Upstream `--leader-elect-resource-lock`; only `leases` is supported
    /// (`leaderelectionconfig.go:48-50`).
    #[arg(long)]
    pub leader_elect_resource_lock: Option<String>,

    /// Sync-period and volume-provisioning flags (`options/namespacecontroller.go` et al.).
    #[command(flatten)]
    pub sync_period_volume_flags: crate::flags_sync_period_volume::SyncPeriodVolumeFlags,

    /// Upstream `--profiling` (`controller-manager/options/debugging.go:46`),
    /// true by default: serve `/debug/pprof/` and `/debug/flags/v`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub profiling: Option<bool>,

    /// Upstream `--contention-profiling` (`debugging.go:48`). Accepted, ignored.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub contention_profiling: Option<bool>,

    /// Upstream `--controllers` (`controller-manager/options/generic.go:65`).
    /// Selects which controllers run; aliases are resolved and `*`/`-name`
    /// follow `IsControllerEnabled`. Empty means `*`.
    #[arg(long, value_delimiter = ',')]
    pub controllers: Vec<String>,

    /// Upstream `--enable-garbage-collector`
    /// (cmd/kube-controller-manager/app/options/garbagecollectorcontroller.go:37).
    /// Default true. MUST be synced with the api-server's flag.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub enable_garbage_collector: Option<bool>,

    /// Upstream `--enable-leader-migration`
    /// (`staging/src/k8s.io/controller-manager/pkg/leadermigration/options/options.go:52`).
    /// Run the controllers named in the migration configuration under a
    /// second lock ([`crate::leader_migration`]). Needs leader election.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub enable_leader_migration: Option<bool>,

    /// Upstream `--leader-migration-config` (`options.go:53`); empty selects
    /// the default configuration.
    #[arg(long)]
    pub leader_migration_config: Option<String>,

    /// Upstream `--use-service-account-credentials`
    /// (`cloud-provider/options/kubecloudshared.go:57`): each controller
    /// authenticates as its own `kube-system` ServiceAccount (API mode).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub use_service_account_credentials: Option<bool>,

    /// Upstream `--configure-cloud-routes` (`kubecloudshared.go:67`, default
    /// true). Accepted, ignored.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub configure_cloud_routes: Option<bool>,

    /// Per-signer `--cluster-signing-*-{cert,key}-file` flags.
    #[command(flatten)]
    pub csr_signing_flags: crate::flags_csr_signing::CsrSigningFlags,

    /// Upstream `--root-ca-file` (`serviceaccountcontroller.go:38`): the CA
    /// published to ServiceAccount token Secrets and `kube-root-ca.crt`
    /// instead of the client config's.
    #[arg(long)]
    pub root_ca_file: Option<String>,

    /// Upstream `--service-account-private-key-file`
    /// (`serviceaccountcontroller.go:36`): the RSA or ECDSA key legacy
    /// service-account token Secrets are signed with.
    #[arg(long)]
    pub service_account_private_key_file: Option<String>,

    /// Upstream `--min-resync-period` (`options/generic.go:60`): the informers
    /// resync every `MinResyncPeriod` to twice that.
    #[arg(long, default_value = "12h", value_parser = parse_clean_up_period)]
    pub min_resync_period: std::time::Duration,

    /// Upstream `--controller-start-interval` (`options/generic.go:64`): each
    /// controller waits this long, jittered, before it runs.
    #[arg(long, default_value = "0s", value_parser = parse_clean_up_period)]
    pub controller_start_interval: std::time::Duration,

    /// Upstream `--cluster-signing-duration`
    /// (`options/csrsigningcontroller.go:48`, default 365 days): the longest
    /// lifetime signed certificates are given.
    #[arg(long, default_value = "8760h", value_parser = parse_clean_up_period)]
    pub cluster_signing_duration: std::time::Duration,

    /// Upstream `--cluster-signing-cert-file` (`csrsigningcontroller.go:38`):
    /// the CA certificate the in-process CSR signer issues with. Without both
    /// this and `--cluster-signing-key-file` the signer is skipped.
    #[arg(long)]
    pub cluster_signing_cert_file: Option<String>,

    /// Upstream `--cluster-signing-key-file` (`csrsigningcontroller.go:39`).
    #[arg(long)]
    pub cluster_signing_key_file: Option<String>,
}

/// Effective leader-election settings after resolving the upstream flag
/// names (`--leader-elect*`) over the native `--leader-election-*` ones.
#[derive(Debug, PartialEq)]
pub struct LeaderElectionSettings {
    pub enabled: bool,
    pub lease_duration: std::time::Duration,
    pub renew_deadline: std::time::Duration,
    pub retry_period: std::time::Duration,
}

impl Args {
    /// `--master` overrides the server address.
    pub fn apply_master(&mut self) {
        if !self.master.is_empty() {
            self.api_server_url = self.master.clone();
        }
    }

    /// Upstream flag names win over the native ones when given (same shape as
    /// the scheduler, #3907).
    pub fn leader_election_settings(&self) -> Result<LeaderElectionSettings, String> {
        let dur =
            |flag: &str, v: &Option<String>, native: u64| -> Result<std::time::Duration, String> {
                match v {
                    None => Ok(std::time::Duration::from_secs(native)),
                    Some(s) => {
                        let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)
                            .map_err(|e| format!("invalid value {s:?} for --{flag}: {e}"))?;
                        Ok(std::time::Duration::from_nanos(ns.max(0) as u64))
                    }
                }
            };
        if let Some(lock) = &self.leader_elect_resource_lock {
            if lock != "leases" {
                return Err(format!(
                    "invalid --leader-elect-resource-lock {lock:?}: only \"leases\" is supported"
                ));
            }
        }
        Ok(LeaderElectionSettings {
            // `LeaderElect` is true unless turned off (component-base
            // config/v1alpha1/defaults.go:51-53).
            enabled: self.leader_elect.unwrap_or(true),
            lease_duration: dur(
                "leader-elect-lease-duration",
                &self.leader_elect_lease_duration,
                self.leader_election_lease_duration,
            )?,
            renew_deadline: dur(
                "leader-elect-renew-deadline",
                &self.leader_elect_renew_deadline,
                self.leader_election_renew_deadline,
            )?,
            retry_period: dur(
                "leader-elect-retry-period",
                &self.leader_elect_retry_period,
                self.leader_election_retry_period,
            )?,
        })
    }

    /// `GarbageCollectorControllerConfiguration.EnableGarbageCollector`
    /// (pkg/controller/garbagecollector/config/v1alpha1/defaults.go:34-35).
    pub fn garbage_collector_enabled(&self) -> bool {
        self.enable_garbage_collector.unwrap_or(true)
    }

    /// Names of accepted-but-unimplemented upstream flags that were given.
    pub fn ignored_upstream_flags(&self) -> Vec<&'static str> {
        let given = [
            (
                self.contention_profiling == Some(true),
                "--contention-profiling",
            ),
            (
                self.configure_cloud_routes.is_some(),
                "--configure-cloud-routes",
            ),
        ];
        let mut out: Vec<&'static str> = given
            .into_iter()
            .filter(|(g, _)| *g)
            .map(|(_, n)| n)
            .collect();
        out.extend(self.sync_period_volume_flags.given());
        out.extend(self.cloud_shared_flags.given());
        out
    }
}

/// The `--controllers` selection (`IsControllerEnabled`, controllermanager.go),
/// shared by both modes.
pub fn controller_selector_for(args: &Args) -> crate::controller_selector::ControllerSelector {
    crate::controller_selector::ControllerSelector::new(&args.controllers)
        // bootstrap.go:35,59 / core.go:1107: disabled by default; the kubernetes-rs
        // flags take them out of that set, `--controllers` still wins.
        .enable_by_flag(&[
            (
                "bootstrap-signer-controller",
                args.bootstrap_signer_controller,
            ),
            ("token-cleaner-controller", args.token_cleaner_controller),
            (
                "selinux-warning-controller",
                args.selinux_warning_controller,
            ),
        ])
}

/// The CSR signing/approving configuration shared by both modes
/// (certificates.go:40-125,155-192): one struct, one construction path
/// (`CsrSigningConfig::build_controller`).
pub fn csr_signing_config(
    args: &Args,
    selector: &crate::controller_selector::ControllerSelector,
) -> crate::flags_csr_signing::CsrSigningConfig {
    crate::flags_csr_signing::CsrSigningConfig {
        signing_enabled: selector.csr_signing_enabled(),
        approving_enabled: selector.csr_approving_enabled(),
        flags: args.csr_signing_flags.clone(),
        cluster_cert_file: args.cluster_signing_cert_file.clone(),
        cluster_key_file: args.cluster_signing_key_file.clone(),
        duration: args.cluster_signing_duration,
    }
}

/// Parse a Go duration (`time.ParseDuration`) for a clap flag.
pub fn parse_clean_up_period(s: &str) -> Result<std::time::Duration, String> {
    let nanos = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
    u64::try_from(nanos)
        .map(std::time::Duration::from_nanos)
        .map_err(|_| format!("negative duration {s:?}"))
}

/// The `NodeDeployment` literal of csi-provisioner.go:321-328 (everything but
/// `NodeInfo`, which `GetNodeInfo` fills in from the driver), or `None`
/// without `--csi-node-deployment`. `node_name` is the `NODE_NAME` environment
/// variable, fatal when empty (csi-provisioner.go:146-149).
pub fn node_deployment_settings(
    args: &Args,
    node_name: Option<String>,
) -> Result<Option<controllers::csi_provisioner::NodeDeployment>> {
    if !args.csi_node_deployment {
        return Ok(None);
    }
    let node_name = node_name.filter(|n| !n.is_empty()).ok_or_else(|| {
        anyhow::anyhow!(
            "The NODE_NAME environment variable must be set when using --csi-node-deployment."
        )
    })?;
    Ok(Some(controllers::csi_provisioner::NodeDeployment {
        node_name,
        immediate_binding: args.csi_node_deployment_immediate_binding,
        base_delay: args.csi_node_deployment_base_delay,
        max_delay: args.csi_node_deployment_max_delay,
        accessible_topology: None,
    }))
}

/// Resolve node-IPAM flags into `(cluster_cidr, mask_sizes, service_cidr)`, or `None` when
/// `--allocate-node-cidrs` is off. Errors if the flag is set without
/// `--cluster-cidr` (mirrors upstream `node_ipam_controller.go`).
pub fn node_ipam_params(
    args: &Args,
) -> Result<Option<(String, NodeCidrMaskSizes, Option<String>)>> {
    if !args.allocate_node_cidrs {
        return Ok(None);
    }
    let cidr = args.cluster_cidr.clone().ok_or_else(|| {
        anyhow::anyhow!("--cluster-cidr is required when --allocate-node-cidrs is set")
    })?;
    Ok(Some((
        cidr,
        NodeCidrMaskSizes {
            general: args.node_cidr_mask_size,
            ipv4: args.node_cidr_mask_size_ipv4,
            ipv6: args.node_cidr_mask_size_ipv6,
        },
        args.service_cluster_ip_range.clone(),
    )))
}

/// The `SecureServing` / `Authentication` / `Authorization` options of
/// kube-controller-manager with the command line applied
/// (cmd/kube-controller-manager/app/options/options.go:224-238).
pub fn component_secure_serving(
    args: &Args,
) -> kubernetes_rs_middleware::secure_serving::ComponentSecureServing {
    let mut c =
        kubernetes_rs_middleware::secure_serving::ComponentSecureServing::for_controller_manager();
    c.apply_flags(
        &args.secure_serving,
        &args.authentication,
        &args.authorization,
    );
    c
}

/// `utilerrors.NewAggregate(errs).Error()` of the options `Validate`.
pub fn aggregate_errors(errs: &[String]) -> String {
    if errs.len() == 1 {
        errs[0].clone()
    } else {
        format!("[{}]", errs.join(", "))
    }
}

/// The routes of the secure port's mux (`NewBaseHandler` and
/// `controllermanager.go:214-234`), before the authn/authz filters.
pub fn secure_app(
    profiling: Option<bool>,
    metrics: axum::routing::MethodRouter,
    effective_version: kubernetes_rs_common::compatibility::EffectiveVersion,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    healthz: Arc<MutableHealthzHandler>,
    component_config: serde_json::Value,
) -> axum::Router {
    let app = axum::Router::new().route("/metrics", metrics);
    // `healthz.InstallHandler` (controllermanager.go:217): `/healthz` on the
    // mux, before `/metrics`, `/flagz` and `/statusz` are added. With no
    // checks yet the handler installs the ping fallback, as upstream.
    let app = healthz.install(app);
    // `NewBaseHandler` (controller-manager/app/serve.go): `--profiling`, true
    // by default (options/debugging.go:35), installs `/debug/pprof/` and
    // `/debug/flags/v`, both unlisted.
    let app = if profiling.unwrap_or(true) {
        kubernetes_rs_common::debug_routes::install_debug_handlers(
            app,
            Arc::new(kubernetes_rs_common::debug_routes::glog_setter),
        )
    } else {
        app
    };
    // `configz.InstallHandler` (serve.go) with the configuration `Run`
    // registers (controllermanager.go:198); every method reaches it.
    let configz = serde_json::json!({ (crate::component_config::CONFIGZ_NAME): component_config })
        .to_string();
    let app = app.route(
        "/configz",
        axum::routing::any(move || {
            let body = configz.clone();
            async move {
                use axum::http::header;
                (
                    [
                        (header::CONTENT_TYPE, "application/json"),
                        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                    ],
                    body,
                )
            }
        }),
    );
    // `slis.SLIMetricsWithReset{}.Install(unsecuredMux)` (controllermanager.go:218).
    let app = kubernetes_rs_middleware::slis::install(app);
    // `flagz.Install` behind the `ComponentFlagz` gate
    // (cmd/kube-controller-manager/app/controllermanager.go:219-223).
    let app = kubernetes_rs_common::flagz::install_if_enabled(
        app,
        "kube-controller-manager",
        Some(Box::new(flags)),
    );
    // `statusz.Install` behind the `ComponentStatusz` gate
    // (cmd/kube-controller-manager/app/controllermanager.go:225-234), with
    // `ComponentGlobalsRegistry.EffectiveVersionFor(DefaultKubeComponent)`
    // and the listed paths of the mux (here `/configz`, `/healthz`, `/metrics`, `/metrics/slis` and, with `ComponentFlagz`, `/flagz`).
    //
    // `unsecuredMux.ListedPaths()` includes `/flagz` exactly when
    // `flagz.Install` ran above, i.e. when `ComponentFlagz` is enabled.
    let mut listed_paths = vec![
        "/configz".to_string(),
        "/healthz".to_string(),
        "/metrics".to_string(),
        kubernetes_rs_middleware::slis::SLIS_PATH.to_string(),
    ];
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ComponentFlagz,
    ) {
        listed_paths.push("/flagz".to_string());
    }
    kubernetes_rs_common::statusz::install_if_enabled(app, "kube-controller-manager", || {
        kubernetes_rs_common::statusz::Registry::new(Some(effective_version))
            .with_listed_paths(listed_paths)
    })
}

/// Serve `GET /metrics`, `/healthz`, `/statusz` and `/flagz` over the secure
/// port behind the authentication and authorization filters, as
/// `cmd/kube-controller-manager/app/controllermanager.go:195-240` does:
/// `BuildHandlerChain(unsecuredMux, &c.Authorization, &c.Authentication)`.
/// Like upstream there is no insecure port, and a failure to set up secure
/// serving is fatal.
///
/// `healthz` holds the leader-election watchdog (when leader election is on)
/// and receives the per-controller checks; it is installed before the statusz handler, whose listed paths include
/// `/healthz`. The watchdog is served before the elector exists and reports
/// healthy until it is wired in (healthzadaptor.go:45-56).
pub async fn serve_secure(
    args: &Args,
    metrics: axum::routing::MethodRouter,
    effective_version: kubernetes_rs_common::compatibility::EffectiveVersion,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    healthz: Arc<MutableHealthzHandler>,
) -> Result<()> {
    let component = component_secure_serving(args);
    let errs = component.validate();
    if !errs.is_empty() {
        anyhow::bail!("{}", aggregate_errors(&errs));
    }
    let app = secure_app(
        args.profiling,
        metrics,
        effective_version,
        flags,
        healthz,
        crate::component_config::component_config(args),
    );
    component
        .serve(app)
        .await
        .map_err(|e| anyhow::anyhow!("failed to start secure serving: {e}"))?;
    Ok(())
}

/// `makeLeaderElectionConfig` and `leaderElectAndRun`
/// (cmd/kube-controller-manager/app/controllermanager.go): campaign in the
/// background for the controller-manager's Lease in `storage`.
fn start_leader_election(
    args: &Args,
    le: &LeaderElectionSettings,
    storage: Arc<StorageBackend>,
    watch_dog: Option<Arc<kubernetes_rs_common::leaderelection::HealthzAdaptor>>,
    effective_version: &kubernetes_rs_common::compatibility::EffectiveVersion,
    healthz: &MutableHealthzHandler,
) -> Result<Arc<kubernetes_rs_common::leaderelection::LeaderElector>> {
    let identity = match args.leader_election_identity.clone() {
        Some(identity) => identity,
        None => kubernetes_rs_common::leaderelection::default_identity()?,
    };
    if args.leader_election_lock_key.is_some() {
        warn!("--leader-election-lock-key is ignored: the lock is a coordination.k8s.io Lease");
    }

    info!(
        identity = %identity,
        "Leader election enabled - starting in follower mode"
    );

    // controllermanager.go:323-348, before the main lock is started.
    let coordinated = kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::CoordinatedLeaderElection,
    );
    if coordinated {
        let (spec, synced) =
            crate::healthz::coordinated_lease_candidate(effective_version, healthz);
        let candidate = kubernetes_rs_storage::lease_candidate::LeaseCandidateController::new(
            storage.clone(),
            "kube-system",
            identity.clone(),
            spec,
        )
        .with_synced_flag(synced);
        // `go leaseCandidate.Run(ctx)` (cmd/kube-controller-manager/app/
        // controllermanager.go:348), where `ctx` is `context.Background()`
        // (:136): as the elector below, it is never cancelled and ends
        // with the process.
        tokio::spawn(async move {
            candidate
                .run(kubernetes_rs_common::signal::ShutdownContext::new())
                .await
        });
    }

    // OnStoppedLeading (cmd/kube-controller-manager/app/controllermanager.go:367-369):
    // "leaderelection lost", then `klog.FlushAndExit(.., 1)`, so every
    // controller stops with the process; the restart policy brings it
    // back as a fresh follower. Upstream runs with context.Background()
    // and without ReleaseOnCancel (see the note at the end of
    // `run_controller_manager`).
    let elector = Arc::new(kubernetes_rs_common::leaderelection::LeaderElector::new(
        kubernetes_rs_common::leaderelection::ElectionConfig {
            lock: Arc::new(
                kubernetes_rs_storage::lease_lock::LeaseLock::new(
                    storage.clone(),
                    args.leader_election_resource_namespace.clone(),
                    args.leader_election_resource_name.clone(),
                    identity,
                )
                // LockConfig.EventRecorder (options.go makeLeaderElectionConfig).
                .with_event_recorder(
                    kubernetes_rs_storage::EventRecorder::new(storage),
                    "kube-controller-manager",
                ),
            ),
            lease_duration: le.lease_duration,
            renew_deadline: le.renew_deadline,
            retry_period: le.retry_period,
            release_on_cancel: false,
            name: args.leader_election_resource_name.clone(),
            callbacks: kubernetes_rs_common::leaderelection::LeaderCallbacks {
                on_started_leading: Arc::new(|_| {}),
                on_stopped_leading: Arc::new(|| {
                    tracing::error!("leaderelection lost");
                    kubernetes_rs_logging::flush_and_exit(
                        kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT,
                        1,
                    );
                }),
                on_new_leader: None,
            },
            watch_dog,
            coordinated,
        },
    )?);

    // Start leader election in background (`go leaderElectAndRun`).
    let elector_clone = elector.clone();
    tokio::spawn(async move {
        elector_clone
            .run_or_die(kubernetes_rs_common::signal::ShutdownContext::new())
            .await
    });
    Ok(elector)
}

/// The elector of the migration lock (controllermanager.go, `Run`): same
/// identity, namespace and timings as the main lock.
fn migration_elector(
    args: &Args,
    le: &LeaderElectionSettings,
    config: &crate::leader_migration::LeaderMigrationConfiguration,
    main_elector: &kubernetes_rs_common::leaderelection::LeaderElector,
    storage: Arc<StorageBackend>,
    watch_dog: Option<Arc<kubernetes_rs_common::leaderelection::HealthzAdaptor>>,
) -> Result<Arc<kubernetes_rs_common::leaderelection::LeaderElector>> {
    crate::leader_migration::check_resource_lock(&config.resource_lock)
        .map_err(|e| anyhow::anyhow!("error creating lock: {e}"))?;
    let identity = main_elector.config.lock.identity();
    Ok(Arc::new(
        kubernetes_rs_common::leaderelection::LeaderElector::new(
            kubernetes_rs_common::leaderelection::ElectionConfig {
                lock: Arc::new(
                    kubernetes_rs_storage::lease_lock::LeaseLock::new(
                        storage.clone(),
                        args.leader_election_resource_namespace.clone(),
                        config.leader_name.clone(),
                        identity,
                    )
                    .with_event_recorder(
                        kubernetes_rs_storage::EventRecorder::new(storage),
                        "kube-controller-manager",
                    ),
                ),
                lease_duration: le.lease_duration,
                renew_deadline: le.renew_deadline,
                retry_period: le.retry_period,
                release_on_cancel: false,
                name: config.leader_name.clone(),
                callbacks: kubernetes_rs_common::leaderelection::LeaderCallbacks {
                    on_started_leading: Arc::new(|_| {
                        info!("leader migration: starting migrated controllers.");
                    }),
                    on_stopped_leading: Arc::new(|| {
                        tracing::error!("migration leaderelection lost");
                        kubernetes_rs_logging::flush_and_exit(
                            kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT,
                            1,
                        );
                    }),
                    on_new_leader: None,
                },
                watch_dog,
                coordinated: false,
            },
        )?,
    ))
}

async fn wait_until_leading(elector: &kubernetes_rs_common::leaderelection::LeaderElector) {
    while !elector.is_leader() {
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
    }
}

/// Seek the migration lock only once the main lock is held, so that one
/// instance cannot hold each.
fn campaign_once_leading(
    main_elector: Arc<kubernetes_rs_common::leaderelection::LeaderElector>,
    migration: Arc<kubernetes_rs_common::leaderelection::LeaderElector>,
    migration_ready: impl std::future::Future<Output = ()> + Send + 'static,
) {
    tokio::spawn(async move {
        wait_until_leading(&main_elector).await;
        migration_ready.await;
        migration
            .run_or_die(kubernetes_rs_common::signal::ShutdownContext::new())
            .await
    });
}

/// Run the controller-manager as an api-server client (in-cluster static pod).
/// Resolves the api-server CA from `--kubeconfig` and the URL from
/// `--api-server-url`, builds an [`ApiClient`], and delegates to the library's
/// `run_with_api`, which drives every controller through `ApiStorage`.
pub async fn run_api_mode(
    args: Args,
    effective_version: kubernetes_rs_common::compatibility::EffectiveVersion,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    migration: Option<crate::leader_migration::LeaderMigrationConfiguration>,
) -> Result<()> {
    use kubernetes_rs_client::http::ApiClient;
    use kubernetes_rs_client::kubeconfig::KubeConfig;

    let mut args = args;
    args.apply_master();

    // API mode runs the lib's controllers, so serve the lib's registry (the
    // bin compiles its own copy of `controllers`, with a separate registry).
    let le = args
        .leader_election_settings()
        .map_err(|e| anyhow::anyhow!(e))?;
    // `/healthz` checks: the leader-election watchdog
    // (controllermanager.go:204-213); the controller checks follow once built.
    let healthz_watchdog = le.enabled.then(|| {
        Arc::new(kubernetes_rs_common::leaderelection::HealthzAdaptor::new(
            crate::healthz::HEALTHZ_WATCHDOG_TIMEOUT,
        ))
    });
    let healthz = MutableHealthzHandler::new(
        healthz_watchdog
            .iter()
            .map(|w| w.clone() as Arc<dyn kubernetes_rs_middleware::healthz::HealthChecker>)
            .collect(),
    );
    serve_secure(
        &args,
        crate::controllers::metrics_handler(),
        effective_version.clone(),
        flags,
        healthz.clone(),
    )
    .await?;

    let mut kubeconfig = None;
    let (ca_pem, kube_insecure, client_cert, client_key) =
        if let Some(path) = args.kubeconfig.as_deref() {
            let mut cfg = KubeConfig::load_from_file_resolved(path)?;
            // The CA is also published to pods, so it is still read under the
            // insecure flag, which drops it from the connection (below).
            let ca = cfg.get_ca_cert_pem_under_override(args.insecure_skip_tls_verify)?;
            let insecure = cfg.should_skip_tls_verify().unwrap_or(false);
            // Client cert/key for mTLS auth (#1578): required when the
            // api-server authenticates clients by certificate.
            let (cert, key) = cfg.static_client_cert_pem()?;
            // For the exec plugin's cluster info (`ConfigToExecCluster`).
            if args.insecure_skip_tls_verify {
                cfg.override_insecure_skip_tls_verify()?;
            }
            kubeconfig = Some(cfg);
            (ca, insecure, cert, key)
        } else {
            (None, false, None, None)
        };
    let insecure = args.insecure_skip_tls_verify || kube_insecure;
    info!(
        "Controller-manager API mode: api-server={}, ca={}, insecure={}",
        args.api_server_url,
        ca_pem.is_some(),
        insecure
    );

    // The CA validates the server's TLS cert; client cert/key (when the
    // kubeconfig provides them) authenticate this component via mTLS (#1578).
    // This is the SKELETON: `run_with_api` clones it once per controller and
    // each clone gets its own limiter at this QPS/burst (upstream's
    // `SimpleControllerClientBuilder`, clientbuilder/client_builder.go:40-47).
    let mut client = ApiClient::with_tls(
        &args.api_server_url,
        insecure,
        // An insecure flag override clears the kubeconfig's CA for the
        // connection (clientcmd client_config.go:586-590).
        ca_pem.clone().filter(|_| !args.insecure_skip_tls_verify),
        client_cert.map(|p| p.into_bytes()),
        client_key.map(|p| p.into_bytes()),
        None,
    )?;
    // The kubeconfig user's `token`, `tokenFile` or `exec`.
    if let Some(cfg) = &kubeconfig {
        client = client.with_kubeconfig_credentials(cfg)?;
    }
    let client = Arc::new(
        client
            .with_rate_limit(args.kube_api_qps, args.kube_api_burst)
            // `rest.SetKubernetesDefaults`; each controller's clone appends its
            // name (`AddUserAgent`).
            .with_default_user_agent(
                kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
            ),
    );
    let mut config = api_mode_config(&args, ca_pem, None, insecure)?;
    // `horizontal-pod-autoscaler`'s client: the same credentials, its own
    // limiter and user agent (autoscaling.go `NewClientConfigOrDie`).
    if let Some(metrics) = &mut config.metrics_config {
        metrics.api_client = Some(crate::controllers::hpa_metrics_client::MetricsApiClient(
            Arc::new(
                client
                    .with_independent_rate_limit(args.kube_api_qps, args.kube_api_burst)
                    .with_added_user_agent("horizontal-pod-autoscaler"),
            ),
        ));
    }
    // `leaderElectAndRun`: `OnStartedLeading` runs the controllers. The lock
    // has its own client and limiter (`makeLeaderElectionConfig`,
    // options.go: `rest.AddUserAgent(kubeconfig, "leader-election")`).
    let mut api_migration = None;
    if le.enabled {
        let lock_client = client
            .with_independent_rate_limit(args.kube_api_qps, args.kube_api_burst)
            .with_added_user_agent("leader-election");
        let lock_storage = Arc::new(StorageBackend::new_api(Arc::new(lock_client)));
        let elector = start_leader_election(
            &args,
            &le,
            lock_storage.clone(),
            healthz_watchdog.clone(),
            &effective_version,
            &healthz,
        )?;
        // `leadermigration.Enabled`: leader election and
        // `--enable-leader-migration`.
        if let Some(migration) = &migration {
            info!("starting leader migration");
            let elector_of_main = elector.clone();
            let migration_elector = migration_elector(
                &args,
                &le,
                migration,
                &elector,
                lock_storage,
                healthz_watchdog,
            )?;
            api_migration = Some(crate::ApiModeMigration {
                migrator: crate::leader_migration::LeaderMigrator::new(
                    migration,
                    crate::leader_migration::KUBE_CONTROLLER_MANAGER,
                ),
                leading: Box::pin(async move {
                    // The lib waits for the tokens controller before this.
                    let ready = std::future::ready(());
                    campaign_once_leading(elector_of_main, migration_elector.clone(), ready);
                    wait_until_leading(&migration_elector).await;
                }),
            });
        }
        wait_until_leading(&elector).await;
    }
    crate::run_with_api_and_migration(client, config, Some(healthz), api_migration).await
}

/// `readCA` (cmd/kube-controller-manager/app/controllermanager.go): the file's
/// content as it is, once it holds a parsable certificate. The error is
/// `newServiceAccountTokenController`'s (service_accounts.go).
fn read_ca(path: &str) -> Result<String> {
    let error = |e: String| anyhow::anyhow!("error parsing root-ca-file at {path}: {e}");
    let pem = std::fs::read_to_string(path).map_err(|e| error(e.to_string()))?;
    kubernetes_rs_common::clusterauthenticationtrust::parse_certs_pem(&pem).map_err(error)?;
    Ok(pem)
}

/// The library `ControllerManagerConfig` for API mode (`run_api_mode`).
pub fn api_mode_config(
    args: &Args,
    ca_pem: Option<Vec<u8>>,
    token: Option<String>,
    insecure: bool,
) -> Result<crate::ControllerManagerConfig> {
    Ok(crate::ControllerManagerConfig {
        controllers: args.controllers.clone(),
        concurrent_syncs: args.concurrent_syncs_flags.clone(),
        enable_garbage_collector: args.garbage_collector_enabled(),
        csr_sar_reviewer: None,
        use_service_account_credentials: args.use_service_account_credentials.unwrap_or(false),
        node_lifecycle: args.node_lifecycle_flags.clone(),
        csr_signing: csr_signing_config(args, &controller_selector_for(args)),
        sync_interval: args.sync_interval,
        hpa: crate::HpaOptions {
            tolerance: args.horizontal_pod_autoscaler_tolerance,
            sync_period: args.horizontal_pod_autoscaler_sync_period,
            downscale_stabilization: args.horizontal_pod_autoscaler_downscale_stabilization,
            cpu_initialization_period: args.horizontal_pod_autoscaler_cpu_initialization_period,
            initial_readiness_delay: args.horizontal_pod_autoscaler_initial_readiness_delay,
        },
        node_eviction: crate::controllers::node_lifecycle_zone::EvictionConfig {
            eviction_limiter_qps: args.node_eviction_rate,
            secondary_eviction_limiter_qps: args.secondary_node_eviction_rate,
            large_cluster_threshold: args.large_cluster_size_threshold,
            unhealthy_zone_threshold: args.unhealthy_zone_threshold,
        },
        attach_detach: crate::AttachDetachOptions {
            max_wait_for_unmount_seconds: args.attach_detach_max_wait_for_unmount_seconds,
            flags: args.attach_detach_flags.clone(),
        },
        endpoints: args.endpoint_flags.endpoints_options(),
        endpointslice: args.endpoint_flags.endpointslice_options(),
        endpointslice_mirroring: args.endpoint_flags.mirroring_options(),
        pv_recycler: recycler_config!(args, crate::controllers::pv_recycler)?,
        pv_dynamic_provisioning: args.sync_period_volume_flags.enable_dynamic_provisioning,
        sync_periods: args.sync_period_volume_flags.clone(),
        // `--csi-attacher` is still not parsed here (see `spawn_controller!` in
        // `run_cli`, which API mode never reaches); the opt-in controllers below
        // are plain booleans the library spawns itself, so a flag given with
        // `--api-server-url` must reach it instead of being dropped.
        csi_attachers: Vec::new(),
        bootstrap_signer_controller: args.bootstrap_signer_controller,
        selinux_warning_controller: args.selinux_warning_controller,
        terminated_pod_gc_threshold: args.terminated_pod_gc_threshold,
        token_cleaner_controller: args.token_cleaner_controller,
        service_cluster_ip_range: args.service_cluster_ip_range.clone().unwrap_or_default(),
        // Route HPA metric fetches through the same kubeconfig-derived
        // credentials as the data plane (CA + bearer token, honouring the
        // insecure flag) instead of the default mTLS client cert under
        // /etc/kubernetes/pki, which the static pod doesn't have. (#1144)
        // NB: the lib-qualified type — `ControllerManagerConfig` lives in the
        // library crate, whose `HttpMetricsConfig` is distinct from the bin's
        // own `mod controllers` copy imported at the top of this file.
        metrics_config: Some(crate::controllers::hpa_metrics_client::HttpMetricsConfig {
            api_server_url: args.api_server_url.clone(),
            ca_pem: ca_pem.clone(),
            ca_cert_path: None,
            client_cert_path: None,
            client_key_path: None,
            token,
            insecure_skip_tls_verify: insecure,
            api_client: None,
        }),
        // The namespace controller can't read the CA from the api-server's
        // cert paths in its own container — hand it the kubeconfig-resolved CA
        // so it can (re)create kube-root-ca.crt in every namespace.
        // `--root-ca-file` wins over the client config's CA
        // (`newServiceAccountTokenController`, service_accounts.go).
        ca_cert_pem: match &args.root_ca_file {
            Some(path) => Some(read_ca(path)?),
            None => ca_pem.and_then(|b| String::from_utf8(b).ok()),
        },
        legacy_sa_token_clean_up_period: args.legacy_service_account_token_clean_up_period,
        // API mode runs the lib's ServiceAccount controller (`run_with_api`
        // -> `spawn_controllers`), so `--service-account-private-key-file`
        // must reach it here; `main` already loaded it once to fail fast
        // (`newServiceAccountTokenController`, service_accounts.go:55-58).
        service_account_private_key_file: args
            .service_account_private_key_file
            .as_deref()
            .map(std::path::PathBuf::from),
        // Lib-qualified NodeIpamConfig (distinct from the bin's `mod controllers`
        // copy), so it matches the type ControllerManagerConfig expects.
        node_ipam: match node_ipam_params(args)? {
            Some((cidr, masks, svc)) => Some(
                crate::controllers::node_ipam::NodeIpamConfig::from_flags(
                    &cidr,
                    crate::controllers::node_ipam::NodeCidrMaskSizes {
                        general: masks.general,
                        ipv4: masks.ipv4,
                        ipv6: masks.ipv6,
                    },
                    svc.as_deref(),
                )
                .map_err(|e| anyhow::anyhow!(e))?,
            ),
            None => None,
        },
    })
}

/// Apply `--emulated-version`, `--min-compatibility-version` and
/// `--feature-gates` process-wide: `ComponentGlobalsRegistry.Set()`
/// (cmd/kube-controller-manager/app/controllermanager.go:124) then `Validate`
/// (staging/src/k8s.io/component-base/compatibility/registry.go:344-451).
pub fn apply_feature_gates(
    args: &Args,
) -> Result<kubernetes_rs_common::compatibility::EffectiveVersion> {
    let effective_version = kubernetes_rs_common::compatibility::apply_flags(
        &args.emulated_version,
        &args.min_compatibility_version,
        &args.feature_gates,
    )
    .map_err(|e| anyhow::anyhow!("invalid --feature-gates/--emulated-version: {e}"))?;
    // `ComponentGlobalsRegistry.AddMetrics()`
    // (cmd/kube-controller-manager/app/controllermanager.go:146;
    // component-base/compatibility/registry.go:123-131): record `version_info`.
    kubernetes_rs_common::compat_version_metrics::add_metrics(
        kubernetes_rs_common::compatibility::DEFAULT_KUBE_COMPONENT,
        &effective_version,
    );
    // `legacyregistry` process collector, build info and
    // `featureGate.AddMetrics`.
    kubernetes_rs_common::component_metrics::register();
    kubernetes_rs_common::component_metrics::add_feature_metrics();
    // #3190: legacy alias for the CrossNamespaceVolumeDataSource gate; the
    // provisioner reads the gate (upstream has only the gate).
    if args.csi_cross_namespace_volume_data_source {
        kubernetes_rs_common::feature_gates::set(
            kubernetes_rs_common::feature_gates::Feature::CrossNamespaceVolumeDataSource,
            true,
        );
    }
    Ok(effective_version)
}

/// The binary's entry point: builds the multi-thread runtime and drives
/// [`run_cli`] to completion — what `#[tokio::main]` expands to, but done HERE.
///
/// This must be a plain (non-async) function in the library. A coroutine (async
/// body) is code-generated in every crate that instantiates it, so a bin doing
/// `#[tokio::main] async fn main() { cli::run_cli().await }` re-codegens the whole
/// `run_cli` future (7M+ LLVM lines, the serial tail of a cold build) even though
/// the function lives in the library.
pub fn main_blocking() -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run_cli())
}

/// `newSVMController`'s garbage collector requirement
/// (cmd/kube-controller-manager/app/storageversionmigrator.go:47-49). A
/// migrator disabled by `--controllers` is never built, so requires nothing.
pub fn check_storage_version_migrator_requirements(
    migrator_enabled: bool,
    garbage_collector_enabled: bool,
) -> Result<()> {
    if migrator_enabled && !garbage_collector_enabled {
        anyhow::bail!("storage version migrator requires garbage collector");
    }
    Ok(())
}

/// `work` until it returns or `shutdown` is cancelled. `work` is polled
/// first, so one that waits for `shutdown` itself still finishes its cleanup.
pub async fn until_shutdown(
    shutdown: &kubernetes_rs_common::signal::ShutdownContext,
    work: impl std::future::Future<Output = Result<()>>,
) -> Result<()> {
    tokio::select! {
        biased;
        result = work => result,
        _ = shutdown.cancelled() => Ok(()),
    }
}

/// The controller-manager command line, run to completion (see [`main_blocking`]).
pub async fn run_cli() -> Result<()> {
    // Upstream runs with `context.Background()`
    // (cmd/kube-controller-manager/app/controllermanager.go:136), so SIGTERM and
    // SIGINT end the process at any point. As PID 1 in a container a process
    // without a handler ignores them, so one is registered before anything
    // else: startup, a follower's wait and the running controllers all end.
    let shutdown = kubernetes_rs_common::signal::setup_signal_context();
    until_shutdown(
        &shutdown,
        Box::pin(run_controller_manager(shutdown.clone())),
    )
    .await
}

async fn run_controller_manager(
    shutdown: kubernetes_rs_common::signal::ShutdownContext,
) -> Result<()> {
    // `options.Flags` / `ParsedFlags` -> `flagz.NamedFlagSetsReader`
    // (cmd/kube-controller-manager/app/options/options.go:535-539).
    let cmd = <Args as clap::CommandFactory>::command();
    let matches = cmd
        .clone()
        .get_matches_from(kubernetes_rs_common::command_line::args_os(&cmd));
    let flags = kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches);
    let args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    args.version.print_and_exit_if_requested();
    kubernetes_rs_controller_core::set_min_resync_period(args.min_resync_period);
    kubernetes_rs_controller_core::set_controller_start_interval(args.controller_start_interval);
    let effective_version = apply_feature_gates(&args)?;

    let _log_flush = kubernetes_rs_logging::init_from_flags(
        "controller-manager",
        &args.log_level,
        &args.logging,
    )?;

    // `s.Metrics.Validate()` / `Apply()` (options/options.go).
    let errs = args.metrics.validate();
    if !errs.is_empty() {
        anyhow::bail!("{}", aggregate_errors(&errs));
    }
    args.metrics.apply();

    // `Validate` (options/generic.go:114-122): unknown controller names fail startup.
    let controllers_errs =
        kubernetes_rs_controller_core::known_controllers::validate_controllers_flag(
            &args.controllers,
        );
    if !controllers_errs.is_empty() {
        anyhow::bail!("invalid --controllers: {}", controllers_errs.join("; "));
    }

    for flag in args.ignored_upstream_flags() {
        warn!("{flag} is accepted for upstream argv compatibility and ignored (not implemented)");
    }
    // `newServiceAccountTokenController`: the key is read up front and a bad
    // one fails startup (cmd/kube-controller-manager/app/service_accounts.go:55-58).
    let sa_signing_key = args
        .service_account_private_key_file
        .as_deref()
        .map(|p| controllers::serviceaccount::load_signing_key_file(std::path::Path::new(p)))
        .transpose()?;
    if let Some(name) = args.cloud_provider.as_deref() {
        // options.go:480-483 `cloudprovider.ErrorForDisabledProvider`.
        if !name.is_empty() && name != "external" {
            anyhow::bail!(
                "cloud provider {name:?} was specified, but built-in cloud providers are disabled. Please set --cloud-provider=external and migrate to an external cloud provider"
            );
        }
    }
    // options.go `Validate()`: the CIDR allocator.
    let cloud_shared_errs = args.cloud_shared_flags.validate();
    if !cloud_shared_errs.is_empty() {
        anyhow::bail!("invalid flags: {}", cloud_shared_errs.join("; "));
    }
    // options.go `Validate()`: endpoint-family bounds.
    let endpoint_flags_errs = args.endpoint_flags.validate();
    if !endpoint_flags_errs.is_empty() {
        anyhow::bail!("invalid flags: {}", endpoint_flags_errs.join("; "));
    }
    // options.go `Validate()`: AttachDetachControllerOptions.Validate.
    let attach_detach_flags_errs = args.attach_detach_flags.validate();
    if !attach_detach_flags_errs.is_empty() {
        anyhow::bail!("invalid flags: {}", attach_detach_flags_errs.join("; "));
    }
    // options.go `Validate()`: `concurrent-*-syncs` must be > 0 where upstream checks.
    let concurrent_syncs_flags_errs = args.concurrent_syncs_flags.validate();
    if !concurrent_syncs_flags_errs.is_empty() {
        anyhow::bail!("invalid flags: {}", concurrent_syncs_flags_errs.join("; "));
    }
    {
        // options.go `Validate()` (csrsigningcontroller.go:78-120).
        let errs = args.csr_signing_flags.validate(
            args.cluster_signing_cert_file.as_deref(),
            args.cluster_signing_key_file.as_deref(),
        );
        if !errs.is_empty() {
            anyhow::bail!("invalid flags: {}", errs.join("; "));
        }
    }
    let le = args
        .leader_election_settings()
        .map_err(|e| anyhow::anyhow!(e))?;
    // `LeaderMigrationOptions.ApplyTo`: a bad configuration fails startup.
    let migration = crate::leader_migration::apply_options(
        args.enable_leader_migration == Some(true),
        args.leader_migration_config.as_deref().unwrap_or_default(),
    )
    .map_err(|e| anyhow::anyhow!(e))?;

    // In-cluster static-pod path: run as an api-server client, no storage handle.
    if args.kubeconfig.is_some() || !args.master.is_empty() {
        info!(
            "Starting kubernetes-rs Controller Manager (API mode) {}",
            kubernetes_rs_common::build_info::version_line()
        );
        return run_api_mode(args, effective_version, flags, migration).await;
    }

    // `/healthz` checks: the leader-election watchdog (controllermanager.go:204-213).
    // The secure port is served before the elector exists; the watchdog
    // reports healthy until it is wired in (healthzadaptor.go:45-56).
    let healthz_watchdog = le.enabled.then(|| {
        Arc::new(kubernetes_rs_common::leaderelection::HealthzAdaptor::new(
            crate::healthz::HEALTHZ_WATCHDOG_TIMEOUT,
        ))
    });
    let healthz = MutableHealthzHandler::new(
        healthz_watchdog
            .iter()
            .map(|w| w.clone() as Arc<dyn kubernetes_rs_middleware::healthz::HealthChecker>)
            .collect(),
    );

    serve_secure(
        &args,
        controllers::metrics_handler(),
        effective_version.clone(),
        flags,
        healthz.clone(),
    )
    .await?;

    info!(
        "Starting kubernetes-rs Controller Manager {}",
        kubernetes_rs_common::build_info::version_line()
    );

    let garbage_collector_enabled = args.garbage_collector_enabled();
    // Resolve node-IPAM params before `args` is partially moved below.
    let ipam_params = node_ipam_params(&args)?;

    // Initialize storage
    let storage_config = match args.storage_backend.as_str() {
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            info!("Using SQLite storage backend at: {}", args.data_dir);
            StorageConfig::Sqlite {
                path: args.data_dir.clone(),
            }
        }
        _ => {
            let etcd_endpoints: Vec<String> = args
                .etcd_servers
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            info!("Connecting to etcd: {:?}", etcd_endpoints);
            StorageConfig::Etcd {
                endpoints: etcd_endpoints,
                tls: None,
            }
        }
    };
    let storage = Arc::new(StorageBackend::new(storage_config).await?);

    // Initialize leader election if enabled
    let leader_elector = if le.enabled {
        Some(start_leader_election(
            &args,
            &le,
            storage.clone(),
            healthz_watchdog.clone(),
            &effective_version,
            &healthz,
        )?)
    } else {
        warn!("Leader election disabled - running in single-instance mode");
        None
    };

    // `leadermigration.Enabled`: leader election and `--enable-leader-migration`.
    let migration = migration.filter(|_| le.enabled);
    let migrator = migration.as_ref().map(|config| {
        info!("starting leader migration");
        crate::leader_migration::LeaderMigrator::new(
            config,
            crate::leader_migration::KUBE_CONTROLLER_MANAGER,
        )
    });
    // The migration lock (controllermanager.go, `Run`), sought once the
    // tokens controller has started (`<-leaderMigrator.MigrationReady`).
    let migration_ready = Arc::new(tokio::sync::Notify::new());
    let migration_elector = match (&migration, &leader_elector) {
        (Some(config), Some(main_elector)) => {
            let elector = migration_elector(
                &args,
                &le,
                config,
                main_elector,
                storage.clone(),
                healthz_watchdog.clone(),
            )?;
            let ready = migration_ready.clone();
            campaign_once_leading(main_elector.clone(), elector.clone(), async move {
                ready.notified().await
            });
            Some(elector)
        }
        _ => None,
    };

    // --controllers selection (IsControllerEnabled, controllermanager.go).
    let controller_selector = controller_selector_for(&args);

    // The healthz check names of the CSR roles being spawned.
    let mut csr_names: Vec<&str> = Vec::new();

    // `BuildControllers`, then `RunControllers` (controllermanager.go:255-269):
    // nothing runs until every controller below is constructed.
    let mut built = kubernetes_rs_controller_core::BuiltControllers::default();

    // Macro to build controllers with leader election support
    macro_rules! spawn_controller {
        ($name:expr, $elector:expr, $fut:expr) => {{
            // Our additions have no upstream name and stay under the main lock.
            let group = match (&migrator, crate::controller_selector::upstream_name($name)) {
                (Some(migrator), Some(name)) => migrator.filter(name),
                _ => crate::leader_migration::FilterResult::ControllerNonMigrated,
            };
            spawn_controller!($name, group, $elector, $fut);
        }};
        // The name stays first: the completeness test in
        // `tests/it/a_unit/controller_selector.rs` reads it there.
        ($name:expr, $group:expr, $elector:expr, $fut:expr) => {{
            if !controller_selector.is_enabled($name) {
                info!("{} is disabled by --controllers", $name);
            } else if $group == crate::leader_migration::FilterResult::ControllerUnowned {
                info!(
                    "{} is owned by another controller manager (leader migration)",
                    $name
                );
            } else {
                let elector_clone =
                    if $group == crate::leader_migration::FilterResult::ControllerMigrated {
                        migration_elector.clone()
                    } else {
                        $elector.clone()
                    };
                // `BuildControllers` runs once this process leads, and adds a
                // `NamedPingChecker` per controller.
                let healthz = healthz.clone();
                let check_names: Vec<&str> = match crate::controller_selector::upstream_name($name)
                {
                    Some(name) => vec![name],
                    None if $name == "CertificateSigningRequest controller" => csr_names.clone(),
                    None if $name == "ServiceAccount token controller" => {
                        vec!["serviceaccount-token-controller"]
                    }
                    None => Vec::new(),
                };
                let add_checks = move || {
                    healthz.add_health_checkers(crate::healthz::named_ping_checks(&check_names))
                };
                built.add_undelayed(async move {
                    // Wait until we're the leader (if leader election is enabled)
                    if let Some(ref elector) = elector_clone {
                        loop {
                            while !elector.is_leader() {
                                tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                            }
                            info!("{} starting (leader acquired)", $name);
                            add_checks();
                            tokio::time::sleep(
                                kubernetes_rs_controller_core::controller_start_delay(),
                            )
                            .await;

                            // Run controller under crash supervision: a panic inside
                            // tokio::spawn is otherwise swallowed and the controller
                            // silently stops reconciling forever (#1775).
                            crate::supervise_controller(
                                $name,
                                None,
                                std::time::Duration::from_secs(1),
                                || $fut,
                            )
                            .await;

                            // Check if we're still the leader
                            if !elector.is_leader() {
                                warn!("{} stopped (lost leadership)", $name);
                                continue;
                            }
                            break;
                        }
                    } else {
                        add_checks();
                        tokio::time::sleep(kubernetes_rs_controller_core::controller_start_delay())
                            .await;
                        // No leader election, run directly — still supervised, so a
                        // panicking controller is logged and restarted rather than
                        // disappearing (#1775: a futures Unfold panic killed the
                        // ResourceQuota controller and froze every quota's
                        // status.used until the process was restarted).
                        crate::supervise_controller(
                            $name,
                            None,
                            std::time::Duration::from_secs(1),
                            || $fut,
                        )
                        .await;
                    }
                });
            }
        }};
    }

    // Start deployment controller
    let deployment_controller = Arc::new(
        DeploymentController::new(storage.clone(), args.sync_interval).with_workers(workers(
            args.concurrent_syncs_flags.concurrent_deployment_syncs,
        )),
    );
    spawn_controller!("Deployment controller", leader_elector, {
        let controller = deployment_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Deployment controller error: {}", e);
            }
        }
    });

    // Start replicationcontroller controller
    // One pod informer (one watch, one cache) feeds both controllers' pod
    // event handlers (client-go `sharedIndexInformer` + `sharedProcessor`).
    let pod_informer = Arc::new(controllers::pod_informer::SharedPodInformer::new(
        storage.clone(),
        std::time::Duration::from_secs(args.sync_interval),
    ));
    let rc_controller = Arc::new(
        ReplicationControllerController::with_pod_informer(
            storage.clone(),
            args.sync_interval,
            pod_informer.clone(),
        )
        .with_workers(workers(args.concurrent_syncs_flags.concurrent_rc_syncs)),
    );
    spawn_controller!("ReplicationController controller", leader_elector, {
        let controller = rc_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("ReplicationController controller error: {}", e);
            }
        }
    });

    // Start ReplicaSet controller
    let replicaset_controller = Arc::new(
        ReplicaSetController::with_pod_informer(
            storage.clone(),
            args.sync_interval,
            pod_informer.clone(),
        )
        .with_workers(workers(
            args.concurrent_syncs_flags.concurrent_replicaset_syncs,
        )),
    );
    spawn_controller!("ReplicaSet controller", leader_elector, {
        let controller = replicaset_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("ReplicaSet controller error: {}", e);
            }
        }
    });

    // Start StatefulSet controller
    let statefulset_controller = Arc::new(
        StatefulSetController::with_pod_informer(storage.clone(), pod_informer.clone())
            .with_workers(workers(
                args.concurrent_syncs_flags.concurrent_statefulset_syncs,
            )),
    );
    spawn_controller!("StatefulSet controller", leader_elector, {
        let controller = statefulset_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("StatefulSet controller error: {}", e);
            }
        }
    });

    // Start DaemonSet controller
    let daemonset_controller = Arc::new(
        DaemonSetController::with_pod_informer(storage.clone(), pod_informer.clone()).with_workers(
            workers(args.concurrent_syncs_flags.concurrent_daemonset_syncs),
        ),
    );
    spawn_controller!("DaemonSet controller", leader_elector, {
        let controller = daemonset_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("DaemonSet controller error: {}", e);
            }
        }
    });

    // Start Job controller
    let job_controller = Arc::new(
        JobController::with_pod_informer(storage.clone(), pod_informer)
            .with_workers(workers(args.concurrent_syncs_flags.concurrent_job_syncs)),
    );
    spawn_controller!("Job controller", leader_elector, {
        let controller = job_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Job controller error: {}", e);
            }
        }
    });

    // Start CronJob controller
    let cronjob_controller = Arc::new(CronJobController::new(storage.clone()).with_workers(
        workers(args.concurrent_syncs_flags.concurrent_cron_job_syncs),
    ));
    spawn_controller!("CronJob controller", leader_elector, {
        let controller = cronjob_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("CronJob controller error: {}", e);
            }
        }
    });

    // Start PV/PVC Binder controller
    let pv_binder_controller = Arc::new(
        PVBinderController::new(storage.clone())
            .with_recycler_config(recycler_config!(&args, controllers::pv_recycler)?)
            .with_dynamic_provisioning(args.sync_period_volume_flags.enable_dynamic_provisioning)
            .with_sync_period(args.sync_period_volume_flags.pv_claim_binder_sync_period()),
    );
    spawn_controller!("PV/PVC Binder controller", leader_elector, {
        let controller = pv_binder_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("PV/PVC Binder controller error: {}", e);
            }
        }
    });

    // Start PVC protection controller (pvcprotection.NewPVCProtectionController)
    let pvc_protection_controller = Arc::new(PvcProtectionController::new(storage.clone()));
    spawn_controller!("PVC protection controller", leader_elector, {
        let controller = pvc_protection_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("PVC protection controller error: {}", e);
            }
        }
    });

    // Start generic ephemeral volume controller (ephemeral.NewController)
    let ephemeral_volume_controller = Arc::new(
        EphemeralVolumeController::new(storage.clone()).with_workers(workers(
            args.concurrent_syncs_flags.concurrent_ephemeralvolume_syncs,
        )),
    );
    spawn_controller!("Ephemeral volume controller", leader_elector, {
        let controller = ephemeral_volume_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Ephemeral volume controller error: {}", e);
            }
        }
    });

    // Start PV protection controller (pvprotection.NewPVProtectionController)
    let pv_protection_controller = Arc::new(PvProtectionController::new(storage.clone()));
    spawn_controller!("PV protection controller", leader_elector, {
        let controller = pv_protection_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("PV protection controller error: {}", e);
            }
        }
    });

    // Start VAC protection controller (vacprotection.NewVACProtectionController)
    let vac_protection_controller = Arc::new(VacProtectionController::new(storage.clone()));
    spawn_controller!("VAC protection controller", leader_elector, {
        let controller = vac_protection_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("VAC protection controller error: {}", e);
            }
        }
    });

    // Start Dynamic Provisioner controller
    let dynamic_provisioner_controller =
        Arc::new(DynamicProvisionerController::new(storage.clone()));
    spawn_controller!("Dynamic Provisioner controller", leader_elector, {
        let controller = dynamic_provisioner_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Dynamic Provisioner controller error: {}", e);
            }
        }
    });

    // Start one CSI external-provisioner per `--csi-provisioner` driver.
    let mut csi_provisioner_handles = Vec::new();
    for spec in &args.csi_provisioners {
        let Some((driver, socket)) = spec.split_once('=') else {
            anyhow::bail!("--csi-provisioner {spec:?}: expected <driver-name>=<socket path>");
        };
        let mut node_deployment = node_deployment_settings(&args, std::env::var("NODE_NAME").ok())?;
        if let Some(nd) = node_deployment.as_mut() {
            // `ctrl.GetNodeInfo` (controller.go:350-355); failure is fatal
            // (csi-provisioner.go:330-332).
            let info =
                kubernetes_rs_csi::controller_client::CsiControllerClient::with_endpoint(socket)
                    .get_node_info()
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to get node info from CSI driver: {e}"))?;
            nd.accessible_topology = info.accessible_topology.map(|t| t.segments);
        }
        let mut provisioner = controllers::csi_provisioner::CsiProvisioner::new(
            storage.clone(),
            driver,
            kubernetes_rs_csi::controller_client::CsiControllerClient::with_endpoint(socket),
        );
        let capacity_node_deployment = node_deployment.clone();
        if let Some(nd) = node_deployment {
            provisioner = provisioner.with_node_deployment(nd);
        }
        // csi-provisioner.go:546-548: "Wrap Provision and Delete to detect when
        // it is time to refresh capacity."
        let capacity_refresher: Arc<controllers::csi_capacity_refresh::CapacityRefresher> =
            Default::default();
        if args.csi_enable_capacity {
            provisioner = provisioner.with_capacity_refresher(capacity_refresher.clone());
        }
        let provisioner = Arc::new(
            provisioner
                .with_default_fs_type(args.csi_default_fstype.clone())
                .with_extra_create_metadata(args.csi_extra_create_metadata)
                .with_controller_publish_read_only(args.csi_controller_publish_readonly)
                .with_prevent_volume_mode_conversion(args.csi_prevent_volume_mode_conversion)
                .with_retry_interval_start(args.csi_retry_interval_start)
                .with_retry_interval_max(args.csi_retry_interval_max)
                .with_snapshot_orphan_sweep_interval(args.csi_snapshot_orphan_sweep_interval)
                .with_cross_namespace_volume_data_source(kubernetes_rs_common::feature_gates::enabled(
                    kubernetes_rs_common::feature_gates::Feature::CrossNamespaceVolumeDataSource,
                ))
                .with_strict_topology(args.csi_strict_topology)
                .with_immediate_topology(args.csi_immediate_topology),
        );
        if args.csi_enable_capacity {
            // csi-provisioner.go:464-486: NAMESPACE required; POD_NAME unless level < 0.
            let namespace = std::env::var("NAMESPACE").unwrap_or_default();
            if namespace.is_empty() {
                anyhow::bail!("need NAMESPACE env variable for CSIStorageCapacity objects");
            }
            let owner = if args.csi_capacity_ownerref_level >= 0 {
                let pod_name = std::env::var("POD_NAME").unwrap_or_default();
                if pod_name.is_empty() {
                    anyhow::bail!(
                        "need POD_NAME env variable to determine CSIStorageCapacity owner"
                    );
                }
                Some(
                    controllers::csi_capacity::lookup_owner(
                        &*storage,
                        &namespace,
                        &pod_name,
                        "v1",
                        "Pod",
                        args.csi_capacity_ownerref_level,
                        &controllers::csi_capacity::capacity_limiter(
                            args.csi_kube_api_capacity_qps,
                            args.csi_kube_api_capacity_burst,
                        ),
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("look up owner(s) of pod: {e}"))?,
                )
            } else {
                None
            };
            let (topology, node) = match &capacity_node_deployment {
                Some(nd) => (
                    controllers::csi_capacity::TopologySource::Fixed(
                        controllers::csi_capacity::fixed_segment(nd.accessible_topology.as_ref()),
                    ),
                    Some(nd.node_name.clone()),
                ),
                None => (controllers::csi_capacity::TopologySource::Discovered, None),
            };
            let managed_by_id = controllers::csi_capacity::managed_by_id(node.as_deref());
            let immediate_binding = args.csi_capacity_for_immediate_binding;
            let poll = args.csi_capacity_poll_interval;
            // `--retry-interval-start` and `--retry-interval-max`: the
            // capacity queue's `NewTypedItemExponentialFailureRateLimiter`
            // (:528).
            let retry_start = args.csi_retry_interval_start;
            let retry_max = args.csi_retry_interval_max;
            let threads = args.csi_capacity_threads;
            // csi-provisioner.go:453-458: "Publishing storage capacity
            // information uses its own client with separate rate limiting."
            let capacity_limiter = controllers::csi_capacity::capacity_limiter(
                args.csi_kube_api_capacity_qps,
                args.csi_kube_api_capacity_burst,
            );
            let cap_storage = storage.clone();
            let cap_driver = driver.to_string();
            let cap_socket = socket.to_string();
            spawn_controller!("CSI capacity publisher", leader_elector, {
                let storage = cap_storage.clone();
                let driver = cap_driver.clone();
                let socket = cap_socket.clone();
                let owner = owner.clone();
                let managed_by_id = managed_by_id.clone();
                let namespace = namespace.clone();
                let topology = topology.clone();
                let refresher = capacity_refresher.clone();
                let limiter = capacity_limiter.clone();
                async move {
                    let client =
                        kubernetes_rs_csi::controller_client::CsiControllerClient::with_endpoint(
                            socket,
                        );
                    let ctl = controllers::csi_capacity::CapacityController {
                        storage: &*storage,
                        client: &client,
                        driver_name: driver,
                        owner,
                        managed_by_id,
                        owner_namespace: namespace,
                        immediate_binding,
                        refresher,
                        limiter,
                    };
                    controllers::csi_capacity::run_capacity_loop(
                        &ctl,
                        &topology,
                        poll,
                        retry_start,
                        retry_max,
                        threads,
                    )
                    .await;
                }
            });
        }
        csi_provisioner_handles.push(provisioner.clone());
        spawn_controller!("CSI provisioner", leader_elector, {
            let controller = provisioner.clone();
            async move {
                if let Err(e) = controller.run().await {
                    // klog.Fatalf / FlushAndExit(1): the supervisor restarts the process.
                    tracing::error!("CSI provisioner error: {}", e);
                    kubernetes_rs_logging::flush_and_exit(
                        kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT,
                        1,
                    );
                }
            }
        });
    }

    // Start one CSI external-attacher per `--csi-attacher` driver.
    for spec in &args.csi_attachers {
        let Some((driver, socket)) = spec.split_once('=') else {
            anyhow::bail!("--csi-attacher {spec:?}: expected <driver-name>=<socket path>");
        };
        let attacher = Arc::new(
            controllers::csi_attacher::CsiAttacher::new(
                storage.clone(),
                driver,
                kubernetes_rs_csi::controller_client::CsiControllerClient::with_endpoint(socket)
                    .with_timeout(kubernetes_rs_csi::controller_client::DEFAULT_ATTACHER_TIMEOUT)
                    .with_driver_name_timeout(
                        kubernetes_rs_csi::controller_client::ATTACHER_DRIVER_NAME_TIMEOUT,
                    ),
            )
            .with_default_fs_type(args.csi_default_fstype.clone())
            .with_reconcile_sync(std::time::Duration::from_secs(
                args.csi_attacher_reconcile_sync_seconds,
            ))
            .with_max_entries(args.csi_attacher_max_entries),
        );
        spawn_controller!("CSI attacher", leader_elector, {
            let controller = attacher.clone();
            async move {
                if let Err(e) = controller.run().await {
                    // csi-attacher main.go: `klog.FlushAndExit(.., 1)`.
                    tracing::error!("CSI attacher error: {e}");
                    kubernetes_rs_logging::flush_and_exit(
                        kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT,
                        1,
                    );
                }
            }
        });
    }

    // AttachDetachController (#3048), on by default
    // (cmd/kube-controller-manager/app/core.go newAttachDetachControllerDescriptor).
    {
        let attach_detach = Arc::new(
            controllers::attach_detach::AttachDetachController::new(storage.clone())
                .with_max_wait_for_unmount(std::time::Duration::from_secs(
                    args.attach_detach_max_wait_for_unmount_seconds,
                ))
                .with_disable_force_detach_on_timeout(
                    args.attach_detach_flags.disable_force_detach_on_timeout,
                )
                .with_reconciler_sync_period(args.attach_detach_flags.reconciler_sync_period())
                .with_disable_reconciliation_sync(
                    args.attach_detach_flags
                        .disable_attach_detach_reconcile_sync,
                ),
        );
        spawn_controller!("AttachDetach controller", leader_elector, {
            let controller = attach_detach.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("AttachDetach controller error: {e}");
                }
            }
        });
    }

    // BootstrapSigner (`newBootstrapSignerController`, bootstrap.go:30-53), opt-in.
    {
        let bootstrap_signer =
            Arc::new(controllers::bootstrap_signer::Signer::new(storage.clone()));
        spawn_controller!("BootstrapSigner controller", leader_elector, {
            let controller = bootstrap_signer.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("BootstrapSigner controller error: {e}");
                }
            }
        });
    }

    // TokenCleaner (`newTokenCleanerController`, bootstrap.go:55-80), opt-in.
    {
        let token_cleaner = Arc::new(controllers::bootstrap_token_cleaner::TokenCleaner::new(
            storage.clone(),
        ));
        spawn_controller!("TokenCleaner controller", leader_elector, {
            let controller = token_cleaner.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("TokenCleaner controller error: {e}");
                }
            }
        });
    }

    // `newSELinuxWarningControllerDescriptor` (core.go:1107), opt-in.
    if controller_selector.is_upstream_enabled("selinux-warning-controller")
        && controllers::selinux_warning::feature_gates_enabled()
    {
        let selinux_warning = Arc::new(
            controllers::selinux_warning::SELinuxWarningController::new(storage.clone()),
        );
        spawn_controller!("SELinuxWarning controller", leader_elector, {
            let controller = selinux_warning.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("SELinuxWarning controller error: {e}");
                }
            }
        });
    }

    // Start volume-data-source-validator (kubernetes-csi/volume-data-source-validator)
    let volume_data_source_validator = Arc::new(VolumeDataSourceValidator::new(storage.clone()));
    spawn_controller!("Volume Data Source Validator", leader_elector, {
        let controller = volume_data_source_validator.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Volume Data Source Validator error: {}", e);
            }
        }
    });

    // Start Volume Expansion controller
    let volume_expansion_controller = Arc::new(VolumeExpansionController::new(storage.clone()));
    spawn_controller!("Volume Expansion controller", leader_elector, {
        let controller = volume_expansion_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Volume Expansion controller error: {}", e);
            }
        }
    });

    // Start StorageClass controller
    let storage_class_controller = Arc::new(StorageClassController::new(storage.clone()));
    spawn_controller!("StorageClass controller", leader_elector, {
        let controller = storage_class_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("StorageClass controller error: {}", e);
            }
        }
    });

    // Start Endpoints controller (watch-based)
    let endpoints_controller = Arc::new(EndpointsController::with_options(
        storage.clone(),
        args.endpoint_flags.endpoints_options(),
    ));
    spawn_controller!("Endpoints controller", leader_elector, {
        let controller = endpoints_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Endpoints controller error: {}", e);
            }
        }
    });

    // Start EndpointSlice controller (watch-based)
    let endpointslice_controller = Arc::new(EndpointSliceController::with_options(
        storage.clone(),
        args.endpoint_flags.endpointslice_options(),
    ));
    spawn_controller!("EndpointSlice controller", leader_elector, {
        let controller = endpointslice_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("EndpointSlice controller error: {}", e);
            }
        }
    });

    // `newEndpointSliceMirroringControllerDescriptor`
    // (cmd/kube-controller-manager/app/discovery.go).
    let mirroring_controller = Arc::new(EndpointSliceMirroringController::with_options(
        storage.clone(),
        args.endpoint_flags.mirroring_options(),
    ));
    spawn_controller!("EndpointSliceMirroring controller", leader_elector, {
        let controller = mirroring_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("EndpointSliceMirroring controller error: {}", e);
            }
        }
    });

    // Start ResourceQuota controller
    let resource_quota_controller = Arc::new(
        ResourceQuotaController::new(storage.clone())
            .with_workers(workers(
                args.concurrent_syncs_flags.concurrent_resource_quota_syncs,
            ))
            .with_resync_period(args.sync_period_volume_flags.resource_quota_resync_period()),
    );
    spawn_controller!("ResourceQuota controller", leader_elector, {
        let controller = resource_quota_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("ResourceQuota controller error: {}", e);
            }
        }
    });

    // Start Garbage Collector, unless `--enable-garbage-collector=false`
    // (cmd/kube-controller-manager/app/core.go:756-758).
    if garbage_collector_enabled {
        let garbage_collector = Arc::new(
            GarbageCollector::new(storage.clone())
                .with_workers(workers(args.concurrent_syncs_flags.concurrent_gc_syncs)),
        );
        spawn_controller!("Garbage Collector", leader_elector, {
            let controller = garbage_collector.clone();
            async move {
                controller.run().await;
            }
        });
    }

    // Start HPA controller
    let hpa_metrics_cfg = HttpMetricsConfig {
        api_server_url: args.api_server_url.clone(),
        ca_pem: None,
        ca_cert_path: Some(format!("{}/ca.crt", args.pki_dir)),
        client_cert_path: Some(format!("{}/api-server.crt", args.pki_dir)),
        client_key_path: Some(format!("{}/api-server.key", args.pki_dir)),
        token: None,
        insecure_skip_tls_verify: args.metrics_insecure_skip_tls_verify,
        api_client: None,
    };
    let hpa_controller = Arc::new(
        HorizontalPodAutoscalerController::with_config(storage.clone(), hpa_metrics_cfg)
            .with_workers(workers(
                args.concurrent_syncs_flags
                    .concurrent_horizontal_pod_autoscaler_syncs,
            ))
            .with_tolerance(args.horizontal_pod_autoscaler_tolerance)
            .with_sync_period(args.horizontal_pod_autoscaler_sync_period)
            .with_timing(
                args.horizontal_pod_autoscaler_downscale_stabilization,
                args.horizontal_pod_autoscaler_cpu_initialization_period,
                args.horizontal_pod_autoscaler_initial_readiness_delay,
            ),
    );
    spawn_controller!("HPA controller", leader_elector, {
        let controller = hpa_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                error!("HPA controller error: {}", e);
            }
        }
    });

    // Start TTL controller (newTTLController, cmd/kube-controller-manager/app/core.go:721)
    let node_ttl_controller = Arc::new(TtlController::new(storage.clone()));
    spawn_controller!("TTL controller", leader_elector, {
        let controller = node_ttl_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                error!("TTL controller error: {}", e);
            }
        }
    });

    // Start TTL-after-finished controller (newTTLAfterFinishedController,
    // cmd/kube-controller-manager/app/core.go:907)
    let ttl_controller = Arc::new(
        TTLAfterFinishedController::new(storage.clone()).with_workers(workers(
            args.concurrent_syncs_flags
                .concurrent_ttl_after_finished_syncs,
        )),
    );
    spawn_controller!("TTL after finished controller", leader_elector, {
        let controller = ttl_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                error!("TTL after finished controller error: {}", e);
            }
        }
    });

    // Start PodDisruptionBudget controller
    let pdb_controller = Arc::new(PodDisruptionBudgetController::new(storage.clone()));
    spawn_controller!("PodDisruptionBudget controller", leader_elector, {
        let controller = pdb_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                error!("PodDisruptionBudget controller error: {}", e);
            }
        }
    });

    // Start StalePodDisruption sub-controller
    let stale_pdb_controller = Arc::new(StalePodDisruptionController::new(storage.clone()));
    spawn_controller!("StalePodDisruption controller", leader_elector, {
        let controller = stale_pdb_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                error!("StalePodDisruption controller error: {}", e);
            }
        }
    });

    // Start CertificateSigningRequest controller, enabling the in-process signer
    // when --cluster-signing-cert-file/--cluster-signing-key-file are given.
    // One struct plays the signing and the approving roles; each role follows
    // its own upstream controller selection, and the controller starts when
    // either is selected.
    if controller_selector.csr_signing_enabled() || controller_selector.csr_approving_enabled() {
        // Under leader migration the two roles may run under different locks.
        for (group, config) in crate::leader_migration::csr_signing_groups(
            migrator.as_ref(),
            csr_signing_config(&args, &controller_selector),
        ) {
            csr_names = Vec::new();
            if config.signing_enabled {
                csr_names.push("certificatesigningrequest-signing-controller");
            }
            if config.approving_enabled {
                csr_names.push("certificatesigningrequest-approving-controller");
            }
            let csr_controller = Arc::new(
                config
                    .build_controller(storage.clone())?
                    .with_sar_reviewer(Arc::new(
                        controllers::csr_sar_approver::StorageSubjectAccessReviewer::new(
                            storage.clone(),
                        ),
                    )),
            );
            spawn_controller!(
                "CertificateSigningRequest controller",
                group,
                leader_elector,
                {
                    let controller = csr_controller.clone();
                    async move {
                        if let Err(e) = controller.run().await {
                            tracing::error!("CertificateSigningRequest controller error: {}", e);
                        }
                    }
                }
            );
        }
    } else {
        info!(
            "CertificateSigningRequest controller is disabled by --controllers \
             (certificatesigningrequest-signing-controller and \
             certificatesigningrequest-approving-controller are both off)"
        );
    }

    // Start the pod garbage collector (`newPodGarbageCollectorController`,
    // cmd/kube-controller-manager/app/core.go:564-576).
    // `storage` is the direct backend here (API mode takes `run_with_api`).
    let podgc = Arc::new(
        controllers::podgc::PodGcController::new(storage.clone(), args.terminated_pod_gc_threshold)
            .with_direct_storage(),
    );
    spawn_controller!("PodGC controller", leader_elector, {
        let controller = podgc.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("PodGC controller error: {}", e);
            }
        }
    });

    // Start the device taint eviction controller
    // (`newDeviceTaintEvictionController`, cmd/kube-controller-manager/app/
    // core.go:251-284; `requiredFeatureGates`: DynamicResourceAllocation and
    // DRADeviceTaints).
    if controllers::device_taint_eviction::feature_enabled() {
        let device_taint_eviction = Arc::new(
            controllers::device_taint_eviction::DeviceTaintEvictionController::new(storage.clone()),
        );
        spawn_controller!("DeviceTaintEviction controller", leader_elector, {
            let controller = device_taint_eviction.clone();
            async move {
                if let Err(e) = controller
                    .run(workers(
                        args.concurrent_syncs_flags
                            .concurrent_device_taint_eviction_syncs,
                    ))
                    .await
                {
                    tracing::error!("DeviceTaintEviction controller error: {}", e);
                }
            }
        });
    }

    // Start the storage version migrator (`newSVMController`,
    // cmd/kube-controller-manager/app/storageversionmigrator.go:33-110;
    // gated on `StorageVersionMigrator`). `SVMController` and
    // `ResourceVersionController` run together (`concurrentRun`).
    if controllers::storage_version_migrator::feature_enabled() {
        check_storage_version_migrator_requirements(
            controller_selector.is_enabled("Storage version migrator"),
            garbage_collector_enabled,
        )?;
        let svm_storage = storage.clone();
        spawn_controller!("Storage version migrator", leader_elector, {
            let storage = svm_storage.clone();
            async move {
                if let Err(e) =
                    controllers::storage_version_migrator::run_controllers(storage).await
                {
                    tracing::error!("Storage version migrator error: {}", e);
                }
            }
        });
    }

    // Start the ResourceClaim controller (`newResourceClaimController`,
    // cmd/kube-controller-manager/app/core.go:463-499; `requiredFeatureGates`:
    // DynamicResourceAllocation).
    if controllers::resourceclaim::feature_enabled() {
        let resourceclaim = Arc::new(controllers::resourceclaim::ResourceClaimController::new(
            storage.clone(),
            controllers::resourceclaim::Features::from_gates(),
        ));
        spawn_controller!("ResourceClaim controller", leader_elector, {
            let controller = resourceclaim.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("ResourceClaim controller error: {}", e);
                }
            }
        });
    }

    // Start the CSR cleaner (`newCertificateSigningRequestCleanerController`,
    // cmd/kube-controller-manager/app/certificates.go:217-230).
    let csr_cleaner = Arc::new(controllers::csr_cleaner::CsrCleanerController::new(
        storage.clone(),
    ));
    spawn_controller!("CSR cleaner controller", leader_elector, {
        let controller = csr_cleaner.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("CSR cleaner controller error: {}", e);
            }
        }
    });

    // Start the kube-apiserver-serving ClusterTrustBundle publisher
    // (certificates.go:289-353): ClusterTrustBundle gate, root CA from pki_dir.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ClusterTrustBundle,
    ) {
        let root_ca = std::fs::read_to_string(format!("{}/ca.crt", args.pki_dir)).ok();
        match controllers::clustertrustbundle_publisher::ClusterTrustBundlePublisher::for_kube_apiserver_serving(
            storage.clone(),
            root_ca.as_deref(),
        ) {
            Ok(Some(publisher)) => {
                let publisher = Arc::new(publisher);
                spawn_controller!("ClusterTrustBundle publisher", leader_elector, {
                    let controller = publisher.clone();
                    async move {
                        if let Err(e) = controller.run().await {
                            tracing::error!("ClusterTrustBundle publisher error: {}", e);
                        }
                    }
                });
            }
            Ok(None) => {}
            Err(e) => tracing::error!("ClusterTrustBundle publisher not started: {}", e),
        }
    }

    // Start the PodCertificateRequest cleaner
    // (`newPodCertificateRequestCleanerController`,
    // cmd/kube-controller-manager/app/certificates.go:232-253), gated on the
    // `PodCertificateRequest` feature gate.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::PodCertificateRequest,
    ) {
        let pcr_cleaner = Arc::new(controllers::pcr_cleaner::PcrCleanerController::new(
            storage.clone(),
        ));
        spawn_controller!(
            "PodCertificateRequest cleaner controller",
            leader_elector,
            {
                let controller = pcr_cleaner.clone();
                async move {
                    if let Err(e) = controller.run().await {
                        tracing::error!("PodCertificateRequest cleaner controller error: {}", e);
                    }
                }
            }
        );
    }

    // Start the ValidatingAdmissionPolicy status controller
    // (`newValidatingAdmissionPolicyStatusController`,
    // cmd/kube-controller-manager/app/validatingadmissionpolicystatus.go:41-77):
    // no feature gate, enabled by default.
    {
        let vap_status = Arc::new(
            controllers::vap_status::VapStatusController::new(storage.clone()).with_workers(
                workers(
                    args.concurrent_syncs_flags
                        .concurrent_validating_admission_policy_status_syncs,
                ),
            ),
        );
        spawn_controller!(
            "ValidatingAdmissionPolicy status controller",
            leader_elector,
            {
                let controller = vap_status.clone();
                async move {
                    if let Err(e) = controller.run().await {
                        tracing::error!("ValidatingAdmissionPolicy status controller error: {}", e);
                    }
                }
            }
        );
    }

    // Start Namespace controller (watch-based).
    let namespace_controller = Arc::new(NamespaceController::new(storage.clone()).with_workers(
        workers(args.concurrent_syncs_flags.concurrent_namespace_syncs),
    ));
    spawn_controller!("Namespace controller", leader_elector, {
        let controller = namespace_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Namespace controller error: {}", e);
            }
        }
    });

    // Start the root CA cert publisher (watch-based): keeps kube-root-ca.crt in
    // every namespace (newRootCACertificatePublisherController,
    // cmd/kube-controller-manager/app/certificates.go:263). The CA is read from
    // pki_dir, the same dir the metrics/cert paths use above.
    let ns_ca = std::fs::read_to_string(format!("{}/ca.crt", args.pki_dir)).ok();
    if let Some(root_ca) = ns_ca.clone().filter(|c| !c.is_empty()) {
        let publisher = Arc::new(
            crate::controllers::root_ca_cert_publisher::RootCACertPublisher::new(
                storage.clone(),
                root_ca,
            ),
        );
        spawn_controller!("Root CA cert publisher", leader_elector, {
            let controller = publisher.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("Root CA cert publisher error: {}", e);
                }
            }
        });
    } else {
        tracing::warn!(
            "Skipping root CA cert publisher: no CA at {}/ca.crt",
            args.pki_dir
        );
    }

    // Start TaintEviction controller (watch-based)
    let taint_eviction_controller =
        Arc::new(crate::controllers::taint_eviction::TaintEvictionController::new(storage.clone()));
    spawn_controller!("TaintEviction controller", leader_elector, {
        let controller = taint_eviction_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("TaintEviction controller error: {}", e);
            }
        }
    });

    // Start ClusterRole aggregation controller (watch-based)
    let clusterrole_aggregation_controller =
        Arc::new(ClusterRoleAggregationController::new(storage.clone()));
    spawn_controller!("ClusterRoleAggregator controller", leader_elector, {
        let controller = clusterrole_aggregation_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("ClusterRoleAggregator controller error: {}", e);
            }
        }
    });

    // Start the ServiceAccount token controller: under the main lock and not
    // subject to `--controllers` (`requiresSpecialHandling`), and only with a
    // key (service_accounts.go:47-53).
    if let Some(key) = sa_signing_key {
        let tokens_controller = Arc::new(
            ServiceAccountController::new(storage.clone())
                .with_signing_key(key)
                .with_ca_cert(ns_ca)
                .with_token_workers(workers(
                    args.concurrent_syncs_flags
                        .concurrent_serviceaccount_token_syncs,
                )),
        );
        spawn_controller!("ServiceAccount token controller", leader_elector, {
            let controller = tokens_controller.clone();
            let ready = migration_ready.clone();
            async move {
                ready.notify_one();
                if let Err(e) = controller.run_tokens_controller().await {
                    tracing::error!("ServiceAccount token controller error: {}", e);
                }
            }
        });
    } else {
        info!("ServiceAccount token controller is disabled because there is no private key");
        migration_ready.notify_one();
    }

    // Start ServiceAccount controller (watch-based)
    let serviceaccount_controller = Arc::new(ServiceAccountController::new(storage.clone()));
    spawn_controller!("ServiceAccount controller", leader_elector, {
        let controller = serviceaccount_controller.clone();
        async move {
            if let Err(e) = controller.run_service_accounts_controller().await {
                tracing::error!("ServiceAccount controller error: {}", e);
            }
        }
    });

    // Start legacy service-account token cleaner
    // (`newLegacyServiceAccountTokenCleanerController`, core.go:933-963).
    let legacy_cleaner = Arc::new(
        controllers::legacy_serviceaccount_token_cleaner::LegacySATokenCleaner::new(
            storage.clone(),
            controllers::legacy_serviceaccount_token_cleaner::LegacySATokenCleanerOptions {
                clean_up_period: args.legacy_service_account_token_clean_up_period,
                sync_interval:
                    controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEANER_SYNC_INTERVAL,
            },
        )
        .map_err(|e| {
            anyhow::anyhow!("failed to init the legacy service account token cleaner: {e}")
        })?,
    );
    spawn_controller!(
        "LegacyServiceAccountTokenCleaner controller",
        leader_elector,
        {
            let controller = legacy_cleaner.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("LegacyServiceAccountTokenCleaner controller error: {}", e);
                }
            }
        }
    );

    // Start Service controller (watch-based)
    let service_controller = Arc::new(
        ServiceController::new(storage.clone())
            .with_service_cluster_ip_range(args.service_cluster_ip_range.as_deref().unwrap_or(""))
            .map_err(|e| anyhow::anyhow!("invalid --service-cluster-ip-range: {e}"))?,
    );
    spawn_controller!("Service controller", leader_elector, {
        let controller = service_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Service controller error: {}", e);
            }
        }
    });

    // Start Node controller (watch-based)
    let node_controller = Arc::new(
        NodeController::with_eviction_config(
            storage.clone(),
            controllers::node_lifecycle_zone::EvictionConfig {
                eviction_limiter_qps: args.node_eviction_rate,
                secondary_eviction_limiter_qps: args.secondary_node_eviction_rate,
                large_cluster_threshold: args.large_cluster_size_threshold,
                unhealthy_zone_threshold: args.unhealthy_zone_threshold,
            },
        )
        .with_grace_periods(
            args.node_lifecycle_flags.node_startup_grace_period,
            args.node_lifecycle_flags.node_monitor_grace_period,
        )
        .with_monitor_period(args.node_lifecycle_flags.node_monitor_period),
    );
    spawn_controller!("Node controller", leader_elector, {
        let controller = node_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("Node controller error: {}", e);
            }
        }
    });

    // Start Node IPAM (range allocator: 30 dedicated workers over an in-memory
    // CidrSet; upstream pkg/controller/nodeipam/ipam/range_allocator.go).
    if let Some((cidr, masks, svc)) = ipam_params.clone() {
        let cfg = NodeIpamConfig::from_flags(&cidr, masks, svc.as_deref())
            .map_err(|e| anyhow::anyhow!(e))?;
        info!(
            "Node IPAM enabled: cluster-cidr={cidr}, node-masks={:?}",
            cfg.node_masks
        );
        let ipam_storage = storage.clone();
        spawn_controller!("Node IPAM controller", leader_elector, {
            let storage = ipam_storage.clone();
            let cfg = cfg.clone();
            async move {
                if let Err(e) = node_ipam::run_node_ipam(storage, cfg).await {
                    tracing::error!("Node IPAM controller error: {}", e);
                }
            }
        });
    }

    // Start PriorityClass controller
    let priorityclass_controller = Arc::new(PriorityClassController::new(storage.clone()));
    spawn_controller!("PriorityClass controller", leader_elector, {
        let controller = priorityclass_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("PriorityClass controller error: {}", e);
            }
        }
    });

    // Start APIService availability controller
    let apiservice_controller = Arc::new(APIServiceAvailabilityController::new(storage.clone()));
    spawn_controller!("APIService availability controller", leader_elector, {
        let controller = apiservice_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("APIService availability controller error: {}", e);
            }
        }
    });

    // Start ServiceCIDR controller (upstream `service-cidr-controller`):
    // protection finalizer, Ready condition, and the Terminating path that
    // stops a range being deleted out from under live IPAddresses.
    let servicecidr_controller = Arc::new(ServiceCIDRController::new(storage.clone()));
    spawn_controller!("ServiceCIDR controller", leader_elector, {
        let controller = servicecidr_controller.clone();
        async move {
            if let Err(e) = controller.run().await {
                tracing::error!("ServiceCIDR controller error: {}", e);
            }
        }
    });

    // Start storage version garbage collector (upstream
    // `storage-version-garbage-collector-controller`; requires the
    // APIServerIdentity and StorageVersionAPI gates).
    if controllers::storageversiongc::gates_enabled() {
        let svgc_controller = Arc::new(StorageVersionGCController::new(storage.clone()));
        spawn_controller!("StorageVersionGC controller", leader_elector, {
            let controller = svgc_controller.clone();
            async move {
                if let Err(e) = controller.run().await {
                    tracing::error!("StorageVersionGC controller error: {}", e);
                }
            }
        });
    }

    built.run();
    info!("All controllers started successfully");

    // Keep the main thread alive until SIGTERM/SIGINT (see `run_cli`).
    // Upstream does NOT set ReleaseOnCancel on its election (only
    // kube-scheduler does, options.go:375): the lease expires, so the elector
    // is deliberately not released here.
    shutdown.cancelled().await;
    info!("Shutting down controller manager");
    // Cancel the context Run(ctx) hands to each provisioner (controller.go:1749).
    for p in &csi_provisioner_handles {
        p.shutdown();
    }

    Ok(())
}
