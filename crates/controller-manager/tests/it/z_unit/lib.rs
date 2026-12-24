//! Unit tests moved from `src/lib.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_client::http::ApiClient;
    pub use kubernetes_rs_controller_manager::controllers::*;
    pub use kubernetes_rs_controller_manager::controllers::{
        apiservice::APIServiceAvailabilityController,
        certificate_signing_request::CertificateSigningRequestController,
        clusterrole_aggregation::ClusterRoleAggregationController,
        cronjob::CronJobController,
        daemonset::DaemonSetController,
        deployment::DeploymentController,
        dynamic_provisioner::DynamicProvisionerController,
        endpoints::EndpointsController,
        endpointslice::EndpointSliceController,
        ephemeral_volume::EphemeralVolumeController,
        garbage_collector::GarbageCollector,
        hpa::HorizontalPodAutoscalerController,
        hpa_metrics_client::HttpMetricsConfig,
        ingress::IngressController,
        job::JobController,
        namespace::NamespaceController,
        network_policy::NetworkPolicyController,
        node::NodeController,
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
        ttl_after_finished::TTLAfterFinishedController,
        volume_expansion::VolumeExpansionController,
        vpa::VerticalPodAutoscalerController,
    };
    pub use kubernetes_rs_storage::api_storage::ApiStorage;
    pub use kubernetes_rs_storage::{Storage, StorageBackend};
    pub use std::sync::Arc;
    pub use tracing::{error, info};
}

mod supervisor_tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    /// #1775: a panicking controller must be restarted, not silently lost.
    ///
    /// The live failure was a `futures` Unfold panic inside the ResourceQuota
    /// controller; `tokio::spawn` swallowed it, the task vanished, and quota
    /// `status.used` was never published again until the process restarted.
    #[tokio::test]
    async fn a_panicking_controller_is_restarted() {
        let attempts = Arc::new(AtomicU32::new(0));
        let seen = Arc::clone(&attempts);

        kubernetes_rs_controller_manager::supervise_controller(
            "test controller",
            Some(3),
            std::time::Duration::ZERO,
            move || {
                let seen = Arc::clone(&seen);
                async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                    panic!("simulated controller crash");
                }
            },
        )
        .await;

        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "the supervisor must restart a panicking controller up to the attempt limit"
        );
    }

    /// A controller whose run() returns has given up — an infinite reconcile
    /// loop returning at all is a failure, so it is restarted too.
    #[tokio::test]
    async fn a_returning_controller_is_restarted() {
        let attempts = Arc::new(AtomicU32::new(0));
        let seen = Arc::clone(&attempts);

        kubernetes_rs_controller_manager::supervise_controller(
            "test controller",
            Some(2),
            std::time::Duration::ZERO,
            move || {
                let seen = Arc::clone(&seen);
                async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
            },
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    /// The panic payload must be recoverable for the log — a silent restart
    /// would hide the defect that caused it.
    #[test]
    fn the_panic_payload_is_recovered_for_logging() {
        let payload: Box<dyn std::any::Any + Send> = Box::new(format!("boom {}", 1));
        let as_string = payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned());
        assert_eq!(as_string.as_deref(), Some("boom 1"));
    }
}

mod per_controller_client_tests {
    use super::__parent::*;
    use kubernetes_rs_controller_manager::*;
    use kubernetes_rs_storage::MemoryStorage;
    use std::sync::Mutex;

    /// #1863: the number of controllers started equals the number of clients
    /// (hence limiters) built, one each, and no two share a bucket. Sharing one
    /// limiter across the 35 controllers is what #1856 did and #1862 reverted.
    #[tokio::test]
    async fn every_controller_gets_its_own_client_and_limiter() {
        let skeleton = ApiClient::new("http://127.0.0.1:1", true, None)
            .unwrap()
            .with_rate_limit(20.0, 30.0);
        let built: Mutex<Vec<(&'static str, Arc<ApiClient>)>> = Mutex::new(Vec::new());
        let storage = Arc::new(MemoryStorage::new());

        let handles = spawn_controllers(
            |name| {
                built
                    .lock()
                    .unwrap()
                    .push((name, controller_client(&skeleton, name)));
                storage.clone()
            },
            ControllerManagerConfig {
                controllers: Vec::new(),
                enable_garbage_collector: true,
                node_lifecycle: Default::default(),
                sync_interval: 3600,
                hpa: Default::default(),
                node_eviction: Default::default(),
                attach_detach: Default::default(),
                endpoints: Default::default(),
                endpointslice: Default::default(),
                endpointslice_mirroring: Default::default(),
                pv_recycler: Default::default(),
                pv_dynamic_provisioning: true,
                metrics_config: None,
                ca_cert_pem: None,
                node_ipam: None,
                legacy_sa_token_clean_up_period:
                    controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEAN_UP_PERIOD,
                csi_attachers: Vec::new(),
                bootstrap_signer_controller: false,
                selinux_warning_controller: false,
                terminated_pod_gc_threshold:
                    controllers::podgc::DEFAULT_TERMINATED_POD_GC_THRESHOLD,
                token_cleaner_controller: false,
                service_cluster_ip_range: String::new(),
                service_account_private_key_file: None,
                csr_sar_reviewer: None,
                use_service_account_credentials: false,
                concurrent_syncs: Default::default(),
                csr_signing: Default::default(),
            },
        );
        for h in &handles {
            h.abort();
        }

        let built = built.into_inner().unwrap();
        assert!(!handles.is_empty());
        // The ServiceAccount task runs upstream's serviceaccount and
        // serviceaccount-token controllers, and the latter has its own client
        // (`tokens-controller`, app/service_accounts.go).
        assert_eq!(
            built.len(),
            handles.len() + 1,
            "exactly one client per controller started"
        );

        let mut names: Vec<_> = built.iter().map(|(n, _)| *n).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), built.len(), "controller names are distinct");

        for (i, (na, a)) in built.iter().enumerate() {
            assert!(
                !a.shares_limiter_with(&skeleton),
                "{na} must not share the skeleton's limiter"
            );
            for (nb, b) in &built[i + 1..] {
                assert!(
                    !a.shares_limiter_with(b),
                    "{na} and {nb} must not share a limiter"
                );
            }
        }
    }
}

mod csi_attach_wiring_tests {
    use super::__parent::*;
    use kubernetes_rs_controller_manager::*;
    use kubernetes_rs_storage::MemoryStorage;

    fn count(csi_attachers: Vec<(String, String)>) -> usize {
        let storage = Arc::new(MemoryStorage::new());
        let handles = spawn_controllers(
            |_| storage.clone(),
            ControllerManagerConfig {
                controllers: Vec::new(),
                enable_garbage_collector: true,
                node_lifecycle: Default::default(),
                sync_interval: 3600,
                hpa: Default::default(),
                node_eviction: Default::default(),
                attach_detach: Default::default(),
                endpoints: Default::default(),
                endpointslice: Default::default(),
                endpointslice_mirroring: Default::default(),
                pv_recycler: Default::default(),
                pv_dynamic_provisioning: true,
                metrics_config: None,
                ca_cert_pem: None,
                node_ipam: None,
                legacy_sa_token_clean_up_period:
                    controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEAN_UP_PERIOD,
                csi_attachers,
                bootstrap_signer_controller: false,
                selinux_warning_controller: false,
                terminated_pod_gc_threshold:
                    controllers::podgc::DEFAULT_TERMINATED_POD_GC_THRESHOLD,
                token_cleaner_controller: false,
                service_cluster_ip_range: String::new(),
                service_account_private_key_file: None,
                csr_sar_reviewer: None,
                use_service_account_credentials: false,
                concurrent_syncs: Default::default(),
                csr_signing: Default::default(),
            },
        );
        for h in &handles {
            h.abort();
        }
        handles.len()
    }

    /// #3128: one CSI external-attacher per `--csi-attacher`, on top of the
    /// default set (which includes the AttachDetachController, #5701).
    #[tokio::test]
    async fn csi_attacher_is_opt_in() {
        let base = count(Vec::new());
        let one = vec![(
            "hostpath.csi.k8s.io".to_string(),
            "/tmp/csi.sock".to_string(),
        )];
        assert_eq!(count(one.clone()), base + 1);
        let two = vec![
            one[0].clone(),
            ("b.csi".to_string(), "/tmp/b.sock".to_string()),
        ];
        assert_eq!(count(two), base + 2);
    }
}

/// #5851: `--controllers` and `--enable-garbage-collector` reach the library
/// controller set (API mode and the all-in-one), as `IsControllerEnabled` gates
/// every controller in `BuildControllers`
/// (cmd/kube-controller-manager/app/controllermanager.go).
mod controllers_flag_tests {
    use super::__parent::*;
    use kubernetes_rs_controller_manager::*;
    use kubernetes_rs_storage::MemoryStorage;
    use std::sync::Mutex;

    async fn started(controllers: &[&str], enable_gc: bool) -> Vec<&'static str> {
        let storage = Arc::new(MemoryStorage::new());
        let names = Mutex::new(Vec::new());
        let handles = spawn_controllers(
            |name| {
                names.lock().unwrap().push(name);
                storage.clone()
            },
            ControllerManagerConfig {
                controllers: controllers.iter().map(|s| s.to_string()).collect(),
                enable_garbage_collector: enable_gc,
                node_lifecycle: Default::default(),
                sync_interval: 3600,
                hpa: Default::default(),
                node_eviction: Default::default(),
                attach_detach: Default::default(),
                endpoints: Default::default(),
                endpointslice: Default::default(),
                endpointslice_mirroring: Default::default(),
                pv_recycler: Default::default(),
                pv_dynamic_provisioning: true,
                metrics_config: None,
                ca_cert_pem: None,
                node_ipam: None,
                legacy_sa_token_clean_up_period:
                    controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEAN_UP_PERIOD,
                csi_attachers: Vec::new(),
                bootstrap_signer_controller: false,
                selinux_warning_controller: false,
                terminated_pod_gc_threshold:
                    controllers::podgc::DEFAULT_TERMINATED_POD_GC_THRESHOLD,
                token_cleaner_controller: false,
                service_cluster_ip_range: String::new(),
                service_account_private_key_file: None,
                csr_sar_reviewer: None,
                use_service_account_credentials: false,
                concurrent_syncs: Default::default(),
                csr_signing: Default::default(),
            },
        );
        for h in &handles {
            h.abort();
        }
        names.into_inner().unwrap()
    }

    /// `persistentvolume-attach-detach-controller` is registered without
    /// `isDisabledByDefault` (cmd/kube-controller-manager/app/core.go
    /// `newAttachDetachControllerDescriptor`).
    #[tokio::test]
    async fn attach_detach_controller_is_on_by_default() {
        assert!(started(&[], true).await.contains(&"AttachDetach"));
        let off = started(&["*", "-persistentvolume-attach-detach-controller"], true).await;
        assert!(!off.contains(&"AttachDetach"));
    }

    #[tokio::test]
    async fn a_disabled_controller_is_not_started() {
        let names = started(&["*", "-deployment-controller"], true).await;
        assert!(!names.contains(&"Deployment"), "{names:?}");
        assert!(names.contains(&"ReplicaSet"), "{names:?}");
    }

    /// Without `*` only the named controllers run, plus the spawns that have no
    /// kube-controller-manager counterpart.
    #[tokio::test]
    async fn a_list_without_star_starts_only_the_named_controllers() {
        let mut names = started(&["deployment-controller"], true).await;
        names.sort_unstable();
        let mut want = vec![
            "Deployment",
            // `INDEPENDENT_OF_CONTROLLERS_FLAG`.
            "DynamicProvisioner",
            "StorageClass",
            "VerticalPodAutoscaler",
            "StalePodDisruption",
            "NetworkPolicy",
            "Ingress",
            "Service",
            "PriorityClass",
            "APIServiceAvailability",
        ];
        want.sort_unstable();
        assert_eq!(names, want);
    }

    /// `--controllers=*,bootstrapsigner,tokencleaner`, as kubeadm passes it.
    #[tokio::test]
    async fn a_disabled_by_default_controller_is_started_by_name() {
        let base = started(&[], true).await;
        assert!(!base.contains(&"BootstrapSigner"), "{base:?}");
        let names = started(&["*", "bootstrapsigner", "tokencleaner"], true).await;
        assert!(names.contains(&"BootstrapSigner"), "{names:?}");
        assert!(names.contains(&"TokenCleaner"), "{names:?}");
    }

    /// Signing and approving are separate controllers: one of them is enough to
    /// build the combined one, with both off no client is created for it.
    #[tokio::test]
    async fn the_csr_controller_follows_both_of_its_roles() {
        const SIGN: &str = "-certificatesigningrequest-signing-controller";
        const APPROVE: &str = "-certificatesigningrequest-approving-controller";
        let name = "CertificateSigningRequest";
        assert!(started(&["*", SIGN], true).await.contains(&name));
        assert!(started(&["*", APPROVE], true).await.contains(&name));
        assert!(!started(&["*", SIGN, APPROVE], true).await.contains(&name));
    }

    #[tokio::test]
    async fn the_garbage_collector_can_be_disabled() {
        assert!(started(&[], true).await.contains(&"GarbageCollector"));
        assert!(!started(&[], false).await.contains(&"GarbageCollector"));
    }
}
