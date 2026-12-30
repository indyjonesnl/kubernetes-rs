//! Flag-parsing tests for the controller-manager command line
//! (`kubernetes_rs_controller_manager::cli`). They used to live at the bottom of
//! `main.rs`; the binary is now a thin wrapper and the library test target is
//! disabled (`[lib] test = false`), so they run here like every other lib test.

#![allow(unused_imports)]
use anyhow::Result;
use clap::Parser;
use kubernetes_rs_controller_manager::cli::*;
use kubernetes_rs_controller_manager::controllers;
use kubernetes_rs_controller_manager::recycler_config;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::sync::Arc;
use tracing::{error, info, warn};

mod hpa_tolerance_flag_tests {
    use super::*;

    #[test]
    fn hpa_tolerance_flag_defaults_to_upstream_and_parses() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        assert_eq!(args.horizontal_pod_autoscaler_tolerance, 0.1);
        let args = Args::try_parse_from([
            "controller-manager",
            "--horizontal-pod-autoscaler-tolerance=0.25",
        ])
        .unwrap();
        assert_eq!(args.horizontal_pod_autoscaler_tolerance, 0.25);
    }
}

mod hpa_timing_flag_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn hpa_timing_flags_default_to_upstream_and_parse() {
        let a = Args::try_parse_from(["controller-manager"]).unwrap();
        assert_eq!(
            a.horizontal_pod_autoscaler_sync_period,
            Duration::from_secs(15)
        );
        assert_eq!(
            a.horizontal_pod_autoscaler_downscale_stabilization,
            Duration::from_secs(300)
        );
        assert_eq!(
            a.horizontal_pod_autoscaler_cpu_initialization_period,
            Duration::from_secs(300)
        );
        assert_eq!(
            a.horizontal_pod_autoscaler_initial_readiness_delay,
            Duration::from_secs(30)
        );
        let a = Args::try_parse_from([
            "controller-manager",
            "--horizontal-pod-autoscaler-sync-period=1m",
            "--horizontal-pod-autoscaler-downscale-stabilization=10m",
        ])
        .unwrap();
        assert_eq!(
            a.horizontal_pod_autoscaler_sync_period,
            Duration::from_secs(60)
        );
        assert_eq!(
            a.horizontal_pod_autoscaler_downscale_stabilization,
            Duration::from_secs(600)
        );
    }
}

mod leader_migration_flag_tests {
    use super::*;

    /// options_test.go (leadermigration): both flags parse and are acted on.
    #[test]
    fn leader_migration_flags_parse() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--enable-leader-migration",
            "--leader-migration-config=/etc/leader-migration.yaml",
        ])
        .unwrap();
        assert_eq!(args.enable_leader_migration, Some(true));
        assert_eq!(
            args.leader_migration_config.as_deref(),
            Some("/etc/leader-migration.yaml")
        );
        assert!(args.ignored_upstream_flags().is_empty());
    }
}

mod cluster_signing_flag_tests {
    use super::*;

    fn signing_authority(
        args: &Args,
    ) -> Result<Option<Arc<controllers::cert_authority::CertificateAuthority>>> {
        csr_signing_config(args, &controller_selector_for(args)).signing_authority()
    }

    #[test]
    fn cluster_signing_flags_default_and_parse() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        assert_eq!(
            args.cluster_signing_duration,
            std::time::Duration::from_secs(365 * 24 * 3600)
        );
        assert!(signing_authority(&args).unwrap().is_none());
        let args = Args::try_parse_from([
            "controller-manager",
            "--cluster-signing-duration=48h",
            "--cluster-signing-cert-file=/nonexistent/ca.crt",
            "--cluster-signing-key-file=/nonexistent/ca.key",
        ])
        .unwrap();
        assert_eq!(
            args.cluster_signing_duration,
            std::time::Duration::from_secs(48 * 3600)
        );
        // Unreadable CA material fails startup (certificates.go:75-78).
        assert!(signing_authority(&args).is_err());
        // Empty values are unset: the signer is skipped, not an error (certificates.go:54-60).
        let args = Args::try_parse_from([
            "controller-manager",
            "--cluster-signing-cert-file=",
            "--cluster-signing-key-file=",
        ])
        .unwrap();
        assert!(signing_authority(&args).unwrap().is_none());
        // A load failure names the signer (certificates.go:74-77).
        let err = signing_authority(
            &Args::try_parse_from([
                "controller-manager",
                "--cluster-signing-cert-file=/nonexistent/ca.crt",
                "--cluster-signing-key-file=/nonexistent/ca.key",
            ])
            .unwrap(),
        )
        .err()
        .unwrap();
        assert!(
            format!("{err:#}").starts_with(
                "failed to init kubernetes.io/kubelet-serving certificate controller:"
            ),
            "{err:#}"
        );
        // Exactly one file: signer skipped, never another CA (certificates.go:57-60).
        let args = Args::try_parse_from([
            "controller-manager",
            "--cluster-signing-cert-file=/nonexistent/ca.crt",
        ])
        .unwrap();
        assert!(csr_signing_config(&args, &controller_selector_for(&args))
            .signing_authority()
            .unwrap()
            .is_none());
        let args = Args::try_parse_from([
            "controller-manager",
            "--cluster-signing-duration=48h",
            "--cluster-signing-cert-file=/nonexistent/ca.crt",
            "--cluster-signing-key-file=/nonexistent/ca.key",
        ])
        .unwrap();
        // Not reported as ignored any more.
        assert!(args.ignored_upstream_flags().is_empty());
    }
}

mod csi_node_deployment_flag_tests {
    use super::*;
    use std::time::Duration;

    /// external-provisioner v6.4.0 csi-provisioner.go:106-109: off by default,
    /// immediate binding on, base delay 20s, max delay 60s.
    #[test]
    fn node_deployment_flag_defaults_match_upstream() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        assert!(!args.csi_node_deployment);
        assert!(args.csi_node_deployment_immediate_binding);
        assert_eq!(args.csi_node_deployment_base_delay, Duration::from_secs(20));
        assert_eq!(args.csi_node_deployment_max_delay, Duration::from_secs(60));
        assert!(node_deployment_settings(&args, None).unwrap().is_none());
    }

    /// csi-provisioner.go:147-149: `--node-deployment` without NODE_NAME is fatal.
    #[test]
    fn node_deployment_requires_node_name() {
        let args = Args::try_parse_from(["controller-manager", "--csi-node-deployment"]).unwrap();
        let err = node_deployment_settings(&args, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("NODE_NAME"), "{err}");
        let err = node_deployment_settings(&args, Some(String::new()))
            .unwrap_err()
            .to_string();
        assert!(err.contains("NODE_NAME"), "{err}");
    }

    /// csi-provisioner.go:321-328: NodeName/ImmediateBinding/BaseDelay/MaxDelay
    /// come straight from the flags.
    #[test]
    fn node_deployment_settings_carry_the_flags() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--csi-node-deployment",
            "--csi-node-deployment-immediate-binding=false",
            "--csi-node-deployment-base-delay=5s",
            "--csi-node-deployment-max-delay=2m",
        ])
        .unwrap();
        let nd = node_deployment_settings(&args, Some("node-1".into()))
            .unwrap()
            .unwrap();
        assert_eq!(nd.node_name, "node-1");
        assert!(!nd.immediate_binding);
        assert_eq!(nd.base_delay, Duration::from_secs(5));
        assert_eq!(nd.max_delay, Duration::from_secs(120));
        assert!(nd.accessible_topology.is_none());
    }
}

mod default_rate_limit_tests {
    use super::*;
    use kubernetes_rs_client::http::ApiClient;

    /// Upstream defaults (`defaults.go:59,62`): 20 QPS / 30 burst, per controller.
    #[test]
    fn default_args_build_limited_per_controller_clients() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        assert_eq!(args.kube_api_qps, 20.0);
        assert_eq!(args.kube_api_burst, 30.0);

        let skeleton = ApiClient::new("http://127.0.0.1:1", true, None)
            .unwrap()
            .with_rate_limit(args.kube_api_qps, args.kube_api_burst);
        let c = skeleton.for_controller("x");
        assert_eq!(c.qps(), 20.0, "per-controller client must be limited");
    }
}

mod feature_gates_flag_tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::{enabled, reset_to_defaults, Feature};
    use serial_test::serial;

    fn parse(gates: &str) -> Args {
        let mut v: Vec<&str> = vec!["controller-manager"];
        v.push(gates);
        Args::try_parse_from(v).unwrap()
    }

    /// Upstream `--feature-gates` (component-base featuregate `Set`,
    /// feature_gate.go:340-359) is applied process-wide from the flag.
    #[test]
    #[serial]
    fn feature_gates_flag_applies() {
        reset_to_defaults();
        apply_feature_gates(&parse("--feature-gates=StorageCapacityScoring=true")).unwrap();
        assert!(enabled(Feature::StorageCapacityScoring));
        reset_to_defaults();
    }

    /// feature_gate.go:385-389.
    #[test]
    #[serial]
    fn feature_gates_flag_rejects_unknown_gate() {
        reset_to_defaults();
        let err = apply_feature_gates(&parse("--feature-gates=fooBarBaz=true")).unwrap_err();
        assert!(
            err.to_string()
                .contains("unrecognized feature gate: fooBarBaz"),
            "{err}"
        );
    }

    /// #3190: the legacy CSI flag is an alias for the gate; the provisioner
    /// reads the gate.
    #[test]
    #[serial]
    fn csi_cross_namespace_flag_aliases_gate() {
        reset_to_defaults();
        let args = Args::try_parse_from([
            "controller-manager",
            "--csi-cross-namespace-volume-data-source",
        ])
        .unwrap();
        apply_feature_gates(&args).unwrap();
        assert!(enabled(Feature::CrossNamespaceVolumeDataSource));
        reset_to_defaults();
        apply_feature_gates(&parse(
            "--feature-gates=CrossNamespaceVolumeDataSource=true",
        ))
        .unwrap();
        assert!(enabled(Feature::CrossNamespaceVolumeDataSource));
        reset_to_defaults();
    }
}

mod csi_capacity_flag_tests {
    use super::*;
    use std::time::Duration;

    /// external-provisioner v6.4.0 csi-provisioner.go:88,101-104 defaults.
    #[test]
    fn capacity_flag_defaults_match_upstream() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        assert!(!args.csi_enable_capacity);
        assert!(!args.csi_capacity_for_immediate_binding);
        assert_eq!(args.csi_capacity_poll_interval, Duration::from_secs(60));
        assert_eq!(args.csi_capacity_ownerref_level, 1);
        assert_eq!(args.csi_capacity_threads, 1);
        // csi-provisioner.go:98-99
        assert_eq!(args.csi_kube_api_capacity_qps, 1.0);
        assert_eq!(args.csi_kube_api_capacity_burst, 5);
    }

    #[test]
    fn capacity_flags_parse() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--csi-enable-capacity",
            "--csi-capacity-for-immediate-binding",
            "--csi-capacity-poll-interval=5s",
            "--csi-capacity-ownerref-level=-1",
            "--csi-capacity-threads=3",
            "--csi-kube-api-capacity-qps=-1",
            "--csi-kube-api-capacity-burst=7",
        ])
        .unwrap();
        assert_eq!(args.csi_kube_api_capacity_qps, -1.0);
        assert_eq!(args.csi_kube_api_capacity_burst, 7);
        assert!(args.csi_enable_capacity);
        assert!(args.csi_capacity_for_immediate_binding);
        assert_eq!(args.csi_capacity_poll_interval, Duration::from_secs(5));
        assert_eq!(args.csi_capacity_ownerref_level, -1);
        assert_eq!(args.csi_capacity_threads, 3);
    }
}

mod pv_recycler_flag_tests {
    use super::*;

    /// `persistentvolumebindercontroller.go:37-42` flag names; defaults from
    /// `config/v1alpha1/defaults.go:81-92`. Note the hostPath increment flag is
    /// `--pv-recycler-timeout-increment-hostpath` upstream.
    #[test]
    fn recycler_flag_defaults_and_names_match_upstream() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        assert_eq!(args.pv_recycler_minimum_timeout_nfs, 300);
        assert_eq!(args.pv_recycler_increment_timeout_nfs, 30);
        assert_eq!(args.pv_recycler_minimum_timeout_hostpath, 60);
        assert_eq!(args.pv_recycler_timeout_increment_hostpath, 30);
        assert_eq!(args.pv_recycler_pod_template_filepath_nfs, "");
        assert_eq!(args.pv_recycler_pod_template_filepath_hostpath, "");
        let args = Args::try_parse_from([
            "controller-manager",
            "--pv-recycler-minimum-timeout-nfs=1",
            "--pv-recycler-increment-timeout-nfs=2",
            "--pv-recycler-minimum-timeout-hostpath=3",
            "--pv-recycler-timeout-increment-hostpath=4",
            "--pv-recycler-pod-template-filepath-nfs=/a",
            "--pv-recycler-pod-template-filepath-hostpath=/b",
        ])
        .unwrap();
        assert_eq!(args.pv_recycler_minimum_timeout_nfs, 1);
        assert_eq!(args.pv_recycler_increment_timeout_nfs, 2);
        assert_eq!(args.pv_recycler_minimum_timeout_hostpath, 3);
        assert_eq!(args.pv_recycler_timeout_increment_hostpath, 4);
        assert_eq!(args.pv_recycler_pod_template_filepath_nfs, "/a");
        assert_eq!(args.pv_recycler_pod_template_filepath_hostpath, "/b");
    }

    /// `--retry-interval-start` (csi-provisioner.go:83): default 1s, and the
    /// flag reaches the args the provisioner and capacity queues are built from.
    #[test]
    fn retry_interval_start_flag_defaults_to_one_second() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        assert_eq!(
            args.csi_retry_interval_start,
            std::time::Duration::from_secs(1)
        );
        let args = Args::try_parse_from(["controller-manager", "--csi-retry-interval-start=250ms"])
            .unwrap();
        assert_eq!(
            args.csi_retry_interval_start,
            std::time::Duration::from_millis(250)
        );
    }

    /// A bad template file aborts startup with core.go:324's wrapper.
    #[test]
    fn bad_template_file_aborts_controller_start() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--pv-recycler-pod-template-filepath-nfs=/nonexistent/pod.yaml",
        ])
        .unwrap();
        let err = recycler_config!(&args, controllers::pv_recycler).unwrap_err();
        assert!(err.to_string().starts_with(
            "failed to probe volume plugins when starting persistentvolume controller: failed to read file path /nonexistent/pod.yaml: "
        ));
    }
}

/// Upstream-argv fixtures (#3908 / #1882): feed the real kubeadm argv to our
/// clap definition and assert it parses with the expected effective values.
mod upstream_argv_tests {
    use super::*;
    use std::time::Duration;

    fn fixture_argv(text: &str) -> Vec<String> {
        text.lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(String::from)
            .collect()
    }

    #[test]
    fn kubeadm_kube_controller_manager_argv_parses() {
        let argv = fixture_argv(include_str!(
            "../fixtures/kubeadm-kube-controller-manager.args"
        ));
        let args = Args::try_parse_from(&argv).expect("kubeadm argv must parse");
        assert!(args.allocate_node_cidrs);
        assert_eq!(args.cluster_cidr.as_deref(), Some("10.244.0.0/16"));
        assert_eq!(
            args.service_cluster_ip_range.as_deref(),
            Some("10.96.0.0/12")
        );
        assert_eq!(args.cluster_name, "kubernetes");
        assert_eq!(
            args.kubeconfig.as_deref(),
            Some("/etc/kubernetes/controller-manager.conf")
        );
        let le = args.leader_election_settings().unwrap();
        assert!(le.enabled);
        assert_eq!(le.lease_duration, Duration::from_secs(15));
        assert_eq!(args.use_service_account_credentials, Some(true));
        assert_eq!(
            args.root_ca_file.as_deref(),
            Some("/etc/kubernetes/pki/ca.crt")
        );
        // The accepted-but-ignored flags are reported, never silent.
        assert!(args.ignored_upstream_flags().is_empty());
    }

    // component-base leaderelectionconfig.go:26-57 names; Go durations.
    #[test]
    fn upstream_leader_elect_flags_resolve() {
        let a = Args::try_parse_from([
            "kube-controller-manager",
            "--leader-elect",
            "--leader-elect-lease-duration=30s",
            "--leader-elect-renew-deadline=20s",
            "--leader-elect-retry-period=5s",
            "--leader-elect-resource-lock=leases",
            "--leader-elect-resource-name=cm",
            "--leader-elect-resource-namespace=ns",
        ])
        .unwrap();
        let s = a.leader_election_settings().unwrap();
        assert_eq!(
            s,
            LeaderElectionSettings {
                enabled: true,
                lease_duration: Duration::from_secs(30),
                renew_deadline: Duration::from_secs(20),
                retry_period: Duration::from_secs(5),
            }
        );
        assert_eq!(a.leader_election_resource_name, "cm");
        assert_eq!(a.leader_election_resource_namespace, "ns");
    }

    #[test]
    fn native_leader_election_flags_unchanged() {
        let a = Args::try_parse_from(["cm", "--enable-leader-election"]).unwrap();
        let s = a.leader_election_settings().unwrap();
        assert!(s.enabled);
        assert_eq!(s.retry_period, Duration::from_secs(2));
        let a = Args::try_parse_from(["cm", "--enable-leader-election", "--leader-elect=false"])
            .unwrap();
        assert!(!a.leader_election_settings().unwrap().enabled);
    }

    #[test]
    fn invalid_lock_and_duration_rejected() {
        let a = Args::try_parse_from(["cm", "--leader-elect-resource-lock=configmaps"]).unwrap();
        assert!(a.leader_election_settings().is_err());
        let a = Args::try_parse_from(["cm", "--leader-elect-lease-duration=abc"]).unwrap();
        assert!(a.leader_election_settings().is_err());
    }

    #[test]
    fn allocate_node_cidrs_pflag_bool_forms() {
        assert!(!Args::try_parse_from(["cm"]).unwrap().allocate_node_cidrs);
        assert!(
            Args::try_parse_from(["cm", "--allocate-node-cidrs"])
                .unwrap()
                .allocate_node_cidrs
        );
        assert!(
            !Args::try_parse_from(["cm", "--allocate-node-cidrs=false"])
                .unwrap()
                .allocate_node_cidrs
        );
    }
}

mod secure_serving_flag_tests {
    use super::*;

    // cmd/kube-controller-manager/app/options/options.go:233-238
    #[test]
    fn default_secure_port_is_10257() {
        let args = Args::try_parse_from(["controller-manager"]).unwrap();
        let c = component_secure_serving(&args);
        assert_eq!(c.secure_serving.bind_port, 10257);
    }

    // `--secure-port` / `--bind-address` (apiserver SecureServingOptions.AddFlags)
    #[test]
    fn secure_port_and_bind_address_flags_apply() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--secure-port=1234",
            "--bind-address=127.0.0.1",
        ])
        .unwrap();
        let c = component_secure_serving(&args);
        assert_eq!(c.secure_serving.bind_port, 1234);
        assert_eq!(c.secure_serving.bind_address.to_string(), "127.0.0.1");
    }

    // upstream has no plain-HTTP metrics port, so the flag is gone
    #[test]
    fn insecure_metrics_port_flag_is_gone() {
        assert!(Args::try_parse_from(["controller-manager", "--metrics-port=8080"]).is_err());
    }
}

mod api_mode_service_account_key_tests {
    use super::*;
    use kubernetes_rs_common::resources::{Secret, ServiceAccount};
    use kubernetes_rs_storage::{MemoryStorage, Storage};

    /// API mode (`--kubeconfig`) runs the library's ServiceAccount controller,
    /// so `--service-account-private-key-file` must reach it: a legacy
    /// `kubernetes.io/service-account-token` Secret is signed with the flag's
    /// key (`newServiceAccountTokenController` -> `JWTTokenGenerator`,
    /// cmd/kube-controller-manager/app/service_accounts.go:47-77), not left
    /// unsigned because the API-mode config dropped the path.
    #[tokio::test]
    #[serial_test::parallel(attach_detach_gauges)]
    async fn api_mode_signs_legacy_tokens_with_the_flag_key() {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("sa.key");
        let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        std::fs::write(&key_path, kp.serialize_pem()).unwrap();
        let kid =
            kubernetes_rs_common::sa_keys::signing_key_from_pem(kp.serialize_pem().as_bytes())
                .unwrap()
                .key_id;
        let args = Args::try_parse_from([
            "controller-manager",
            "--kubeconfig",
            "/dev/null",
            "--service-account-private-key-file",
            key_path.to_str().unwrap(),
        ])
        .unwrap();
        let config = api_mode_config(&args, None, None, false).unwrap();
        assert_eq!(
            config.service_account_private_key_file.as_deref(),
            Some(key_path.as_path())
        );

        let storage = Arc::new(MemoryStorage::new());
        let sa: ServiceAccount = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "ServiceAccount",
            "metadata": {"name": "legacy", "namespace": "default", "uid": "sa-uid"}
        }))
        .unwrap();
        storage
            .create("/registry/serviceaccounts/default/legacy", &sa)
            .await
            .unwrap();
        let secret: Secret = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": "legacy-token", "namespace": "default", "uid": "s-uid",
                "annotations": {"kubernetes.io/service-account.name": "legacy"}},
            "type": "kubernetes.io/service-account-token"
        }))
        .unwrap();
        storage
            .create("/registry/secrets/default/legacy-token", &secret)
            .await
            .unwrap();

        let handles =
            kubernetes_rs_controller_manager::spawn_controllers(|_| storage.clone(), config);
        let mut token = None;
        for _ in 0..100 {
            let s: Secret = storage
                .get("/registry/secrets/default/legacy-token")
                .await
                .unwrap();
            if let Some(t) = s.data.as_ref().and_then(|d| d.get("token")) {
                token = Some(String::from_utf8(t.to_vec()).unwrap());
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        for h in &handles {
            h.abort();
        }
        let token = token.expect("the ServiceAccount controller populated the token");
        let header = jsonwebtoken::decode_header(&token).unwrap();
        assert_eq!(header.alg, jsonwebtoken::Algorithm::ES256);
        assert_eq!(header.kid.as_deref(), Some(kid.as_str()));
    }
}

mod api_mode_csr_signing_tests {
    use super::*;

    /// API mode (`--kubeconfig`) carries the CSR signing flags and the
    /// `--controllers` role switches into `ControllerManagerConfig`
    /// (certificates.go:40-125,188-192); #5511.
    #[test]
    fn api_mode_config_carries_signing_flags_and_roles() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--kubeconfig",
            "/dev/null",
            "--cluster-signing-cert-file=/ca.crt",
            "--cluster-signing-key-file=/ca.key",
            "--cluster-signing-duration=1h",
            "--controllers=*,-certificatesigningrequest-approving-controller",
        ])
        .unwrap();
        let c = api_mode_config(&args, None, None, false)
            .unwrap()
            .csr_signing;
        assert_eq!(c.cluster_cert_file.as_deref(), Some("/ca.crt"));
        assert_eq!(c.cluster_key_file.as_deref(), Some("/ca.key"));
        assert_eq!(c.duration, std::time::Duration::from_secs(3600));
        assert!(c.signing_enabled && !c.approving_enabled);

        let args = Args::try_parse_from([
            "controller-manager",
            "--kubeconfig",
            "/dev/null",
            "--cluster-signing-kubelet-serving-cert-file=/s.crt",
            "--cluster-signing-kubelet-serving-key-file=/s.key",
            "--controllers=*,-certificatesigningrequest-signing-controller",
        ])
        .unwrap();
        let c = api_mode_config(&args, None, None, false)
            .unwrap()
            .csr_signing;
        assert_eq!(c.flags.kubelet_serving_cert_file.as_deref(), Some("/s.crt"));
        assert!(!c.signing_enabled && c.approving_enabled);
    }
}

mod api_mode_opt_in_controller_tests {
    use super::*;

    /// Each `--concurrent-*-syncs` value reaches the library config (the
    /// options' `ApplyTo`).
    #[test]
    fn api_mode_config_carries_concurrent_syncs() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--kubeconfig",
            "/dev/null",
            "--concurrent-deployment-syncs=11",
            "--concurrent-gc-syncs=12",
            "--concurrent-ephemeralvolume-syncs=13",
            "--concurrent-serviceaccount-token-syncs=14",
        ])
        .unwrap();
        let c = api_mode_config(&args, None, None, false).unwrap();
        assert_eq!(c.concurrent_syncs.concurrent_deployment_syncs, 11);
        assert_eq!(c.concurrent_syncs.concurrent_gc_syncs, 12);
        assert_eq!(c.concurrent_syncs.concurrent_ephemeralvolume_syncs, 13);
        assert_eq!(c.concurrent_syncs.concurrent_serviceaccount_token_syncs, 14);
    }

    /// `--api-server-url` / `--kubeconfig` selects API mode, which builds the
    /// library config from the flags: the opt-in controllers must not be
    /// hard-wired off there.
    #[test]
    fn api_mode_config_carries_opt_in_controller_flags() {
        let base = ["controller-manager", "--kubeconfig", "/dev/null"];
        let c = api_mode_config(&Args::try_parse_from(base).unwrap(), None, None, false).unwrap();
        assert!(!c.bootstrap_signer_controller);
        assert!(!c.token_cleaner_controller);
        assert!(!c.selinux_warning_controller);

        let args = Args::try_parse_from(base.into_iter().chain([
            "--bootstrap-signer-controller",
            "--token-cleaner-controller",
            "--selinux-warning-controller",
        ]))
        .unwrap();
        let c = api_mode_config(&args, None, None, false).unwrap();
        assert!(c.bootstrap_signer_controller);
        assert!(c.token_cleaner_controller);
        assert!(c.selinux_warning_controller);
    }

    /// The HPA, node eviction and attach/detach flags must reach the library
    /// config too (each option struct's `ApplyTo`,
    /// cmd/kube-controller-manager/app/options/{hpacontroller,
    /// nodelifecyclecontroller,attachdetachcontroller}.go).
    #[test]
    fn api_mode_config_carries_hpa_eviction_and_attach_detach_flags() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--kubeconfig",
            "/dev/null",
            "--horizontal-pod-autoscaler-tolerance=0.2",
            "--horizontal-pod-autoscaler-sync-period=30s",
            "--horizontal-pod-autoscaler-downscale-stabilization=1m",
            "--horizontal-pod-autoscaler-cpu-initialization-period=2m",
            "--horizontal-pod-autoscaler-initial-readiness-delay=10s",
            "--node-eviction-rate=0.5",
            "--secondary-node-eviction-rate=0.25",
            "--large-cluster-size-threshold=7",
            "--unhealthy-zone-threshold=0.75",
            "--attach-detach-max-wait-for-unmount-seconds=42",
            "--attach-detach-reconcile-sync-period=2m",
            "--disable-attach-detach-reconcile-sync",
            "--disable-force-detach-on-timeout",
        ])
        .unwrap();
        let c = api_mode_config(&args, None, None, false).unwrap();
        let secs = std::time::Duration::from_secs;
        assert_eq!(c.hpa.tolerance, 0.2);
        assert_eq!(c.hpa.sync_period, secs(30));
        assert_eq!(c.hpa.downscale_stabilization, secs(60));
        assert_eq!(c.hpa.cpu_initialization_period, secs(120));
        assert_eq!(c.hpa.initial_readiness_delay, secs(10));
        assert_eq!(c.node_eviction.eviction_limiter_qps, 0.5);
        assert_eq!(c.node_eviction.secondary_eviction_limiter_qps, 0.25);
        assert_eq!(c.node_eviction.large_cluster_threshold, 7);
        assert_eq!(c.node_eviction.unhealthy_zone_threshold, 0.75);
        assert_eq!(c.attach_detach.max_wait_for_unmount_seconds, 42);
        assert_eq!(c.attach_detach.flags, args.attach_detach_flags);
    }
}

mod attach_detach_flag_tests {
    use super::*;

    const NANOS: i64 = 1_000_000_000;

    /// options/attachdetachcontroller.go:38-40 and defaults.go:35-40: the
    /// reconciler sync period defaults to 60s, both switches to false.
    #[test]
    fn attach_detach_flags_default_to_upstream() {
        let a = Args::try_parse_from(["controller-manager"]).unwrap();
        assert!(!a.attach_detach_flags.disable_attach_detach_reconcile_sync);
        assert_eq!(
            a.attach_detach_flags.attach_detach_reconcile_sync_period,
            60 * NANOS
        );
        assert!(!a.attach_detach_flags.disable_force_detach_on_timeout);
        assert!(a.attach_detach_flags.validate().is_empty());
        assert_eq!(
            a.attach_detach_flags.reconciler_sync_period(),
            std::time::Duration::from_secs(60)
        );
    }

    /// The sync period is a Go duration (pflag `DurationVar`), and the two
    /// switches are bare booleans (pflag `BoolVar`).
    #[test]
    fn attach_detach_flags_parse_go_durations_and_bare_bools() {
        let a = Args::try_parse_from([
            "controller-manager",
            "--attach-detach-reconcile-sync-period=2m30s",
            "--disable-attach-detach-reconcile-sync",
            "--disable-force-detach-on-timeout",
        ])
        .unwrap();
        assert_eq!(
            a.attach_detach_flags.attach_detach_reconcile_sync_period,
            150 * NANOS
        );
        assert!(a.attach_detach_flags.disable_attach_detach_reconcile_sync);
        assert!(a.attach_detach_flags.disable_force_detach_on_timeout);

        let a = Args::try_parse_from([
            "controller-manager",
            "--disable-force-detach-on-timeout=false",
        ])
        .unwrap();
        assert!(!a.attach_detach_flags.disable_force_detach_on_timeout);
    }

    /// `Validate()` (attachdetachcontroller.go:57-69) rejects anything below one
    /// second, including a negative Go duration, with upstream's message.
    #[test]
    fn attach_detach_sync_period_below_one_second_is_rejected() {
        let msg = "duration time must be greater than one second as set via command line option reconcile-sync-loop-period";
        for v in ["999ms", "0s", "-5s"] {
            let a = Args::try_parse_from([
                "controller-manager".to_string(),
                format!("--attach-detach-reconcile-sync-period={v}"),
            ])
            .unwrap();
            assert_eq!(
                a.attach_detach_flags.validate(),
                vec![msg.to_string()],
                "{v}"
            );
        }
        let a = Args::try_parse_from([
            "controller-manager",
            "--attach-detach-reconcile-sync-period=1s",
        ])
        .unwrap();
        assert!(a.attach_detach_flags.validate().is_empty());
    }

    /// The non-upstream spellings are gone.
    #[test]
    fn attach_detach_non_upstream_flag_names_are_rejected() {
        for flag in [
            "--attach-detach-reconcile-sync-period-seconds=60",
            "--attach-detach-disable-force-detach-on-timeout",
            "--attach-detach-controller",
        ] {
            assert!(
                Args::try_parse_from(["controller-manager", flag]).is_err(),
                "{flag} must not be accepted"
            );
        }
    }
}

mod enable_garbage_collector_flag_tests {
    use super::*;

    /// `--enable-garbage-collector`
    /// (cmd/kube-controller-manager/app/options/garbagecollectorcontroller.go:37),
    /// default true (pkg/controller/garbagecollector/config/v1alpha1/defaults.go:34).
    #[test]
    fn enable_garbage_collector_defaults_on_and_can_be_turned_off() {
        let parse = |flag: Option<&str>| {
            let argv = std::iter::once("controller-manager").chain(flag);
            Args::try_parse_from(argv)
                .unwrap()
                .garbage_collector_enabled()
        };
        assert!(parse(None));
        assert!(parse(Some("--enable-garbage-collector")));
        assert!(parse(Some("--enable-garbage-collector=true")));
        assert!(!parse(Some("--enable-garbage-collector=false")));
    }

    /// Startup fails only for an enabled migrator without the collector
    /// (app/storageversionmigrator.go:47-49).
    #[test]
    fn the_storage_version_migrator_with_enable_garbage_collector_false() {
        let check = check_storage_version_migrator_requirements;
        assert_eq!(
            check(true, false).unwrap_err().to_string(),
            "storage version migrator requires garbage collector"
        );
        assert!(check(false, false).is_ok());
        assert!(check(true, true).is_ok());
    }

    /// `--master` overrides the server address
    /// (kube-controller-manager/app/options/options.go:308) and
    /// `--node-monitor-period` sets the health-monitor period
    /// (cloud-provider/options/kubecloudshared.go:61).
    #[test]
    fn master_and_node_monitor_period_are_applied() {
        let mut args = Args::try_parse_from(["controller-manager"]).unwrap();
        args.apply_master();
        assert_eq!(args.api_server_url, "https://api-server:6443");
        let config = api_mode_config(&args, None, None, false).unwrap();
        assert_eq!(
            config.node_lifecycle.node_monitor_period,
            chrono::Duration::seconds(5)
        );

        let mut args = Args::try_parse_from([
            "controller-manager",
            "--master=https://10.0.0.1:6443",
            "--node-monitor-period=10s",
        ])
        .unwrap();
        args.apply_master();
        assert_eq!(args.api_server_url, "https://10.0.0.1:6443");
        let config = api_mode_config(&args, None, None, false).unwrap();
        assert_eq!(
            config.node_lifecycle.node_monitor_period,
            chrono::Duration::seconds(10)
        );
    }
}

/// `--root-ca-file` goes through `readCA` (controllermanager.go): its bytes
/// are published as they are, and a file without a parsable certificate stops
/// startup.
#[test]
fn root_ca_file_must_hold_a_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ca.crt");
    let config = |content: &str| {
        std::fs::write(&path, content).unwrap();
        let args = Args::try_parse_from([
            "controller-manager",
            "--kubeconfig",
            "/dev/null",
            "--root-ca-file",
            path.to_str().unwrap(),
        ])
        .unwrap();
        api_mode_config(&args, None, None, false)
    };

    let ca = rcgen::generate_simple_self_signed(vec!["ca".to_string()])
        .unwrap()
        .cert
        .pem();
    let bundle = format!("# kept as written\n{ca}");
    assert_eq!(config(&bundle).unwrap().ca_cert_pem, Some(bundle));

    for bad in [
        "",
        "not a certificate",
        "-----BEGIN CERTIFICATE-----\nbm90IERFUg==\n-----END CERTIFICATE-----\n",
    ] {
        let err = config(bad).err().expect(bad).to_string();
        assert!(err.starts_with("error parsing root-ca-file at "), "{err}");
    }
}

mod debug_routes_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    async fn flags_index(args: &[&str]) -> StatusCode {
        let argv: Vec<&str> = std::iter::once("controller-manager")
            .chain(args.iter().copied())
            .collect();
        let cmd = <Args as clap::CommandFactory>::command();
        let flags = kubernetes_rs_common::flagz::flags_from_clap(
            &cmd,
            &cmd.clone().get_matches_from(argv.clone()),
        );
        let app = secure_app(
            Args::try_parse_from(argv).unwrap().profiling,
            controllers::metrics_handler(),
            kubernetes_rs_common::compatibility::EffectiveVersion::from_string("1.35", "", "")
                .unwrap(),
            flags,
            kubernetes_rs_middleware::healthz::MutableHealthzHandler::new(Vec::new()),
            serde_json::Value::Null,
        );
        let request = Request::get("/debug/flags").body(Body::empty()).unwrap();
        app.oneshot(request).await.unwrap().status()
    }

    /// `/configz` serves the effective configuration under `ConfigzName`,
    /// with the Go field names and the upstream defaults.
    #[tokio::test]
    async fn configz_serves_the_effective_configuration() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--concurrent-deployment-syncs=7",
            "--controllers=*,-bootstrapsigner",
        ])
        .unwrap();
        let app = secure_app(
            None,
            controllers::metrics_handler(),
            kubernetes_rs_common::compatibility::EffectiveVersion::from_string("1.35", "", "")
                .unwrap(),
            Default::default(),
            kubernetes_rs_middleware::healthz::MutableHealthzHandler::new(Vec::new()),
            kubernetes_rs_controller_manager::component_config::component_config(&args),
        );
        let request = Request::get("/configz").body(Body::empty()).unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let config = &body["kubecontrollermanager.config.k8s.io"];
        assert_eq!(config["Generic"]["MinResyncPeriod"], "12h0m0s");
        assert_eq!(
            config["DeploymentController"]["ConcurrentDeploymentSyncs"],
            7
        );
        assert_eq!(
            config["NodeLifecycleController"]["NodeEvictionRate"],
            serde_json::json!(0.1)
        );
        assert_eq!(config["LegacySATokenCleaner"]["CleanUpPeriod"], "8760h0m0s");
        assert_eq!(
            config["Generic"]["Controllers"],
            serde_json::json!(["*", "-bootstrap-signer-controller"])
        );
    }

    /// A signal ends the work wherever it is, also in the middle of startup.
    #[tokio::test]
    async fn shutdown_ends_work_that_does_not_return() {
        let shutdown = kubernetes_rs_common::signal::ShutdownContext::new();
        shutdown.cancel();
        until_shutdown(&shutdown, std::future::pending())
            .await
            .unwrap();
    }

    /// Work that waits for the signal itself still runs its cleanup.
    #[tokio::test]
    async fn work_waiting_for_shutdown_finishes_its_cleanup() {
        let shutdown = kubernetes_rs_common::signal::ShutdownContext::new();
        shutdown.cancel();
        let mut cleaned = false;
        until_shutdown(&shutdown, async {
            shutdown.cancelled().await;
            cleaned = true;
            Ok(())
        })
        .await
        .unwrap();
        assert!(cleaned);
    }

    /// Without flags `/configz` reports the upstream defaults
    /// (`NewKubeControllerManagerOptions` and the `config/v1alpha1/defaults.go`
    /// files).
    #[test]
    fn default_component_config_is_upstreams() {
        let args = Args::try_parse_from(["kube-controller-manager"]).unwrap();
        let config = kubernetes_rs_controller_manager::component_config::component_config(&args);
        let generic = &config["Generic"];
        assert_eq!(
            generic["LeaderElection"],
            serde_json::json!({
                "LeaderElect": true,
                "LeaseDuration": "15s",
                "RenewDeadline": "10s",
                "RetryPeriod": "2s",
                "ResourceLock": "leases",
                "ResourceName": "kube-controller-manager",
                "ResourceNamespace": "kube-system",
            })
        );
        assert_eq!(generic["ClientConnection"]["QPS"], serde_json::json!(20.0));
        assert_eq!(generic["ClientConnection"]["Burst"], 30);
        assert_eq!(generic["Controllers"], serde_json::json!(["*"]));
        assert_eq!(config["KubeCloudShared"]["ClusterName"], "kubernetes");
        assert_eq!(config["KubeCloudShared"]["NodeMonitorPeriod"], "5s");
        assert_eq!(config["KubeCloudShared"]["ConfigureCloudRoutes"], true);
        for (controller, field, expected) in [
            ("CronJobController", "ConcurrentCronJobSyncs", 5),
            ("DaemonSetController", "ConcurrentDaemonSetSyncs", 2),
            ("DeploymentController", "ConcurrentDeploymentSyncs", 5),
            ("DeviceTaintEvictionController", "ConcurrentSyncs", 8),
            ("GarbageCollectorController", "ConcurrentGCSyncs", 20),
            ("NamespaceController", "ConcurrentNamespaceSyncs", 10),
            ("NodeLifecycleController", "LargeClusterSizeThreshold", 50),
            ("PodGCController", "TerminatedPodGCThreshold", 12500),
            ("ServiceController", "ConcurrentServiceSyncs", 1),
        ] {
            assert_eq!(config[controller][field], expected, "{controller}.{field}");
        }
        for (controller, field, expected) in [
            ("AttachDetachController", "ReconcilerSyncLoopPeriod", "1m0s"),
            (
                "CSRSigningController",
                "ClusterSigningDuration",
                "8760h0m0s",
            ),
            ("HPAController", "HorizontalPodAutoscalerSyncPeriod", "15s"),
            ("NamespaceController", "NamespaceSyncPeriod", "5m0s"),
            ("NodeLifecycleController", "NodeMonitorGracePeriod", "50s"),
            ("NodeLifecycleController", "NodeStartupGracePeriod", "1m0s"),
            (
                "PersistentVolumeBinderController",
                "PVClaimBinderSyncPeriod",
                "15s",
            ),
            ("ResourceQuotaController", "ResourceQuotaSyncPeriod", "5m0s"),
        ] {
            assert_eq!(config[controller][field], expected, "{controller}.{field}");
        }
    }

    /// `NewBaseHandler` (controller-manager/app/serve.go): `--profiling`,
    /// true by default, installs `/debug/flags/`.
    #[tokio::test]
    async fn debug_flags_are_served_unless_profiling_is_off() {
        assert_eq!(flags_index(&[]).await, StatusCode::OK);
        assert_eq!(
            flags_index(&["--profiling=false"]).await,
            StatusCode::NOT_FOUND
        );
    }
}

// cloud-provider config/v1alpha1/defaults.go:62-64 (`SetDefaults_KubeCloudSharedConfiguration`).
#[test]
fn cluster_name_defaults_to_upstream() {
    let args = Args::try_parse_from(["controller-manager"]).unwrap();
    assert_eq!(args.cluster_name, "kubernetes");
}

mod generic_timing_flag_tests {
    use super::*;

    /// `--min-resync-period` and `--controller-start-interval`
    /// (`staging/src/k8s.io/controller-manager/options/generic.go:60,64`) are
    /// accepted and reported on `/configz`.
    #[test]
    fn min_resync_period_and_controller_start_interval_reach_configz() {
        let args = Args::try_parse_from([
            "controller-manager",
            "--min-resync-period=1h30m",
            "--controller-start-interval=2s",
        ])
        .unwrap();
        let config = kubernetes_rs_controller_manager::component_config::component_config(&args);
        assert_eq!(config["Generic"]["MinResyncPeriod"], "1h30m0s");
        assert_eq!(config["Generic"]["ControllerStartInterval"], "2s");
    }
}
