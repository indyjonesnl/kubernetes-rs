//! The effective `KubeControllerManagerConfiguration` served on `/configz`.
//!
//! The internal type (`pkg/controller/apis/config/types.go` and the
//! per-controller `config/types.go`) has no JSON tags, so it marshals with the
//! Go field names and `metav1.Duration` as `Duration.String()`. The values are
//! what `NewKubeControllerManagerOptions` defaults and `ApplyTo` overwrites
//! with the flags (`cmd/kube-controller-manager/app/options/`).
//!
//! `Run` registers the internal object itself (controllermanager.go:199,
//! `cfgz.Set(c.ComponentConfig)`; app/config/config.go:35), not a versioned
//! one: its `TypeMeta` is never set, so there is no `apiVersion` or `kind`,
//! and it has no `NodeLifecycleController.PodEvictionTimeout`, which only the v1alpha1 type
//! carries (nodelifecycle/config/v1alpha1/zz_generated.conversion.go).

use crate::cli::Args;
use kubernetes_rs_common::go_duration::format_go_duration;
use serde_json::{json, Map, Value};

/// `ConfigzName` (cmd/kube-controller-manager/app/controllermanager.go:95).
pub const CONFIGZ_NAME: &str = "kubecontrollermanager.config.k8s.io";

fn nanos(n: i64) -> Value {
    Value::String(format_go_duration(n))
}

fn duration(d: std::time::Duration) -> Value {
    nanos(i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

/// Go marshals a `float32` with its own shortest form, not the `float64` one.
fn float32(f: f32) -> Value {
    json!(f.to_string().parse::<f64>().unwrap_or_default())
}

fn text(s: &Option<String>) -> &str {
    s.as_deref().unwrap_or_default()
}

fn generic(args: &Args) -> Value {
    let election = args.leader_election_settings().ok();
    let controllers = if args.controllers.is_empty() {
        vec!["*".to_string()]
    } else {
        kubernetes_rs_controller_core::known_controllers::resolve_controller_aliases(
            &args.controllers,
        )
    };
    let migration = crate::leader_migration::apply_options(
        args.enable_leader_migration == Some(true),
        text(&args.leader_migration_config),
    )
    .ok()
    .flatten();
    let leader_migration = match &migration {
        Some(m) => json!({
            "LeaderName": m.leader_name,
            "ResourceLock": m.resource_lock,
            "ControllerLeaders": m
                .controller_leaders
                .iter()
                .map(|c| json!({"Name": c.name, "Component": c.component}))
                .collect::<Vec<_>>(),
        }),
        None => json!({"LeaderName": "", "ResourceLock": "", "ControllerLeaders": null}),
    };
    let leader_election = json!({
        "LeaderElect": election.as_ref().is_some_and(|e| e.enabled),
        "LeaseDuration": election.as_ref().map(|e| duration(e.lease_duration)),
        "RenewDeadline": election.as_ref().map(|e| duration(e.renew_deadline)),
        "RetryPeriod": election.as_ref().map(|e| duration(e.retry_period)),
        "ResourceLock": "leases",
        "ResourceName": args.leader_election_resource_name,
        "ResourceNamespace": args.leader_election_resource_namespace,
    });
    let client_connection = json!({
        "Kubeconfig": text(&args.kubeconfig),
        "AcceptContentTypes": "",
        "ContentType": args
            .cloud_shared_flags
            .kube_api_content_type
            .as_deref()
            .unwrap_or("application/vnd.kubernetes.protobuf"),
        "QPS": args.kube_api_qps,
        "Burst": args.kube_api_burst as i32,
    });
    json!({
        "Port": 0,
        "Address": "0.0.0.0",
        "MinResyncPeriod": duration(args.min_resync_period),
        "ClientConnection": client_connection,
        "ControllerStartInterval": duration(args.controller_start_interval),
        "LeaderElection": leader_election,
        "Controllers": controllers,
        "Debugging": {
            "EnableProfiling": args.profiling.unwrap_or(true),
            "EnableContentionProfiling": args.contention_profiling.unwrap_or(false),
        },
        "LeaderMigrationEnabled": migration.is_some(),
        "LeaderMigration": leader_migration,
    })
}

fn kube_cloud_shared(args: &Args) -> Value {
    let node_monitor_period = args.node_lifecycle_flags.node_monitor_period;
    let cloud = &args.cloud_shared_flags;
    let mut shared = Map::new();
    for (key, value) in [
        (
            "CloudProvider",
            json!({"Name": text(&args.cloud_provider), "CloudConfigFile": text(&cloud.cloud_config)}),
        ),
        (
            "ExternalCloudVolumePlugin",
            json!(text(&cloud.external_cloud_volume_plugin)),
        ),
        (
            "UseServiceAccountCredentials",
            json!(args.use_service_account_credentials.unwrap_or(false)),
        ),
        (
            "AllowUntaggedCloud",
            json!(cloud.allow_untagged_cloud.unwrap_or(false)),
        ),
        (
            "RouteReconciliationPeriod",
            // `SetDefaults_KubeCloudSharedConfiguration`: 10s.
            nanos(cloud.route_reconciliation_period.unwrap_or(10_000_000_000)),
        ),
        (
            "NodeMonitorPeriod",
            nanos(node_monitor_period.num_nanoseconds().unwrap_or(i64::MAX)),
        ),
        ("ClusterName", json!(args.cluster_name)),
        ("ClusterCIDR", json!(text(&args.cluster_cidr))),
        ("AllocateNodeCIDRs", json!(args.allocate_node_cidrs)),
        ("CIDRAllocatorType", json!(cloud.cidr_allocator_type)),
        (
            "ConfigureCloudRoutes",
            json!(args.configure_cloud_routes.unwrap_or(true)),
        ),
        ("NodeSyncPeriod", nanos(cloud.node_sync_period.unwrap_or(0))),
    ] {
        shared.insert(key.to_string(), value);
    }
    Value::Object(shared)
}

fn csr_signing(args: &Args) -> Value {
    let flags = &args.csr_signing_flags;
    let signer = |cert: &Option<String>, key: &Option<String>| json!({"CertFile": text(cert), "KeyFile": text(key)});
    json!({
        "ClusterSigningCertFile": text(&args.cluster_signing_cert_file),
        "ClusterSigningKeyFile": text(&args.cluster_signing_key_file),
        "KubeletServingSignerConfiguration":
            signer(&flags.kubelet_serving_cert_file, &flags.kubelet_serving_key_file),
        "KubeletClientSignerConfiguration":
            signer(&flags.kubelet_client_cert_file, &flags.kubelet_client_key_file),
        "KubeAPIServerClientSignerConfiguration": signer(
            &flags.kube_apiserver_client_cert_file,
            &flags.kube_apiserver_client_key_file
        ),
        "LegacyUnknownSignerConfiguration":
            signer(&flags.legacy_unknown_cert_file, &flags.legacy_unknown_key_file),
        "ClusterSigningDuration": duration(args.cluster_signing_duration),
    })
}

fn hpa(args: &Args) -> Value {
    json!({
        "ConcurrentHorizontalPodAutoscalerSyncs":
            args.concurrent_syncs_flags.concurrent_horizontal_pod_autoscaler_syncs,
        "HorizontalPodAutoscalerSyncPeriod":
            duration(args.horizontal_pod_autoscaler_sync_period),
        "HorizontalPodAutoscalerDownscaleStabilizationWindow":
            duration(args.horizontal_pod_autoscaler_downscale_stabilization),
        "HorizontalPodAutoscalerTolerance": args.horizontal_pod_autoscaler_tolerance,
        "HorizontalPodAutoscalerCPUInitializationPeriod":
            duration(args.horizontal_pod_autoscaler_cpu_initialization_period),
        "HorizontalPodAutoscalerInitialReadinessDelay":
            duration(args.horizontal_pod_autoscaler_initial_readiness_delay),
    })
}

fn node_ipam(args: &Args) -> Value {
    let mut services = text(&args.service_cluster_ip_range).split(',');
    json!({
        "ServiceCIDR": services.next().unwrap_or_default(),
        "SecondaryServiceCIDR": services.next().unwrap_or_default(),
        "NodeCIDRMaskSize": args.node_cidr_mask_size,
        "NodeCIDRMaskSizeIPv4": args.node_cidr_mask_size_ipv4,
        "NodeCIDRMaskSizeIPv6": args.node_cidr_mask_size_ipv6,
    })
}

fn node_lifecycle(args: &Args) -> Value {
    let flags = &args.node_lifecycle_flags;
    json!({
        "NodeEvictionRate": float32(args.node_eviction_rate),
        "SecondaryNodeEvictionRate": float32(args.secondary_node_eviction_rate),
        "NodeStartupGracePeriod":
            nanos(flags.node_startup_grace_period.num_nanoseconds().unwrap_or(i64::MAX)),
        "NodeMonitorGracePeriod":
            nanos(flags.node_monitor_grace_period.num_nanoseconds().unwrap_or(i64::MAX)),
        "LargeClusterSizeThreshold": args.large_cluster_size_threshold,
        "UnhealthyZoneThreshold": float32(args.unhealthy_zone_threshold),
    })
}

fn persistent_volume_binder(args: &Args) -> Value {
    let volume = &args.sync_period_volume_flags;
    let recycler = json!({
        "MaximumRetry": 3,
        "MinimumTimeoutNFS": args.pv_recycler_minimum_timeout_nfs,
        "PodTemplateFilePathNFS": args.pv_recycler_pod_template_filepath_nfs,
        "IncrementTimeoutNFS": args.pv_recycler_increment_timeout_nfs,
        "PodTemplateFilePathHostPath": args.pv_recycler_pod_template_filepath_hostpath,
        "MinimumTimeoutHostPath": args.pv_recycler_minimum_timeout_hostpath,
        "IncrementTimeoutHostPath": args.pv_recycler_timeout_increment_hostpath,
    });
    json!({
        "PVClaimBinderSyncPeriod": nanos(volume.pvclaimbinder_sync_period),
        "VolumeConfiguration": {
            "EnableHostPathProvisioning": volume.enable_hostpath_provisioner,
            "EnableDynamicProvisioning": volume.enable_dynamic_provisioning,
            "PersistentVolumeRecyclerConfiguration": recycler,
            "FlexVolumePluginDir": volume.flex_volume_plugin_dir,
        },
    })
}

/// `c.ComponentConfig`.
pub fn component_config(args: &Args) -> Value {
    let syncs = &args.concurrent_syncs_flags;
    let endpoints = &args.endpoint_flags;
    let attach_detach = &args.attach_detach_flags;
    let mut config = Map::new();
    for (key, value) in [
        ("Generic", generic(args)),
        ("KubeCloudShared", kube_cloud_shared(args)),
        (
            "AttachDetachController",
            json!({
                "DisableAttachDetachReconcilerSync":
                    attach_detach.disable_attach_detach_reconcile_sync,
                "ReconcilerSyncLoopPeriod":
                    nanos(attach_detach.attach_detach_reconcile_sync_period),
                "DisableForceDetachOnTimeout": attach_detach.disable_force_detach_on_timeout,
            }),
        ),
        (
            "CronJobController",
            json!({"ConcurrentCronJobSyncs": syncs.concurrent_cron_job_syncs}),
        ),
        ("CSRSigningController", csr_signing(args)),
        (
            "DaemonSetController",
            json!({"ConcurrentDaemonSetSyncs": syncs.concurrent_daemonset_syncs}),
        ),
        (
            "DeploymentController",
            json!({"ConcurrentDeploymentSyncs": syncs.concurrent_deployment_syncs}),
        ),
        (
            "DeviceTaintEvictionController",
            json!({"ConcurrentSyncs": syncs.concurrent_device_taint_eviction_syncs}),
        ),
        ("DeprecatedController", json!({})),
        (
            "EndpointController",
            json!({
                "ConcurrentEndpointSyncs": endpoints.concurrent_endpoint_syncs,
                "EndpointUpdatesBatchPeriod": nanos(endpoints.endpoint_updates_batch_period),
            }),
        ),
        (
            "EndpointSliceController",
            json!({
                "ConcurrentServiceEndpointSyncs": endpoints.concurrent_service_endpoint_syncs,
                "MaxEndpointsPerSlice": endpoints.max_endpoints_per_slice,
                "EndpointUpdatesBatchPeriod":
                    nanos(endpoints.endpointslice_updates_batch_period),
            }),
        ),
        (
            "EndpointSliceMirroringController",
            json!({
                "MirroringConcurrentServiceEndpointSyncs":
                    endpoints.mirroring_concurrent_service_endpoint_syncs,
                "MirroringMaxEndpointsPerSubset": endpoints.mirroring_max_endpoints_per_subset,
                "MirroringEndpointUpdatesBatchPeriod":
                    nanos(endpoints.mirroring_endpointslice_updates_batch_period),
            }),
        ),
        (
            "EphemeralVolumeController",
            json!({"ConcurrentEphemeralVolumeSyncs": syncs.concurrent_ephemeralvolume_syncs}),
        ),
        (
            "GarbageCollectorController",
            json!({
                "EnableGarbageCollector": args.garbage_collector_enabled(),
                "ConcurrentGCSyncs": syncs.concurrent_gc_syncs,
                // `garbagecollector.DefaultIgnoredResources` (graph_builder.go:410).
                "GCIgnoredResources": [
                    {"Group": "", "Resource": "events"},
                    {"Group": "events.k8s.io", "Resource": "events"},
                ],
            }),
        ),
        ("HPAController", hpa(args)),
        (
            "JobController",
            json!({"ConcurrentJobSyncs": syncs.concurrent_job_syncs}),
        ),
        (
            "LegacySATokenCleaner",
            json!({
                "CleanUpPeriod": duration(args.legacy_service_account_token_clean_up_period),
            }),
        ),
        (
            "NamespaceController",
            json!({
                "NamespaceSyncPeriod":
                    nanos(args.sync_period_volume_flags.namespace_sync_period),
                "ConcurrentNamespaceSyncs": syncs.concurrent_namespace_syncs,
            }),
        ),
        ("NodeIPAMController", node_ipam(args)),
        ("NodeLifecycleController", node_lifecycle(args)),
        (
            "PersistentVolumeBinderController",
            persistent_volume_binder(args),
        ),
        (
            "PodGCController",
            json!({"TerminatedPodGCThreshold": args.terminated_pod_gc_threshold}),
        ),
        (
            "ReplicaSetController",
            json!({"ConcurrentRSSyncs": syncs.concurrent_replicaset_syncs}),
        ),
        (
            "ReplicationController",
            json!({"ConcurrentRCSyncs": syncs.concurrent_rc_syncs}),
        ),
        (
            "ResourceQuotaController",
            json!({
                "ResourceQuotaSyncPeriod":
                    nanos(args.sync_period_volume_flags.resource_quota_sync_period),
                "ConcurrentResourceQuotaSyncs": syncs.concurrent_resource_quota_syncs,
            }),
        ),
        (
            "SAController",
            json!({
                "ServiceAccountKeyFile": text(&args.service_account_private_key_file),
                "ConcurrentSATokenSyncs": syncs.concurrent_serviceaccount_token_syncs,
                "RootCAFile": text(&args.root_ca_file),
            }),
        ),
        // `RecommendedDefaultServiceControllerConfiguration`: one worker.
        (
            "ServiceController",
            json!({
                "ConcurrentServiceSyncs":
                    args.cloud_shared_flags.concurrent_service_syncs.unwrap_or(1),
            }),
        ),
        (
            "StatefulSetController",
            json!({"ConcurrentStatefulSetSyncs": syncs.concurrent_statefulset_syncs}),
        ),
        (
            "TTLAfterFinishedController",
            json!({"ConcurrentTTLSyncs": syncs.concurrent_ttl_after_finished_syncs}),
        ),
        (
            "ValidatingAdmissionPolicyStatusController",
            json!({
                "ConcurrentPolicySyncs":
                    syncs.concurrent_validating_admission_policy_status_syncs,
            }),
        ),
    ] {
        config.insert(key.to_string(), value);
    }
    Value::Object(config)
}
