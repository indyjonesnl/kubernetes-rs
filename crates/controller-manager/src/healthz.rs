//! `/healthz` on the secure port: the leader-election watchdog.
//!
//! Upstream (release-1.35):
//! * `cmd/kube-controller-manager/app/controllermanager.go:204-213` — when
//!   leader election is enabled, the checks are `[electionChecker]`
//!   (`leaderelection.NewLeaderHealthzAdaptor(time.Second * 20)`).
//! * `staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor.go` —
//!   `HealthzAdaptor` (`Name`, `Check`, `SetLeaderElection`).
//! * `staging/src/k8s.io/client-go/tools/leaderelection/leaderelection.go:506-521`
//!   (`LeaderElector.Check`): fails when the lease is held but the observed
//!   record is older than `leaseDuration + maxTolerableExpiredLease`.
//!
//! * `cmd/kube-controller-manager/app/controllermanager.go` `BuildControllers`
//!   — every built controller adds a `NamedPingChecker` under its name. No
//!   kube-controller-manager controller implements `HealthCheckable`, so no
//!   other per-controller check exists to port.
//!
//! * `cmd/kube-controller-manager/app/controllermanager.go:323-348` — with
//!   leader election and `CoordinatedLeaderElection`, a `LeaseCandidate` for
//!   `kube-controller-manager` and its informer-sync check
//!   ([`coordinated_lease_candidate`]).

use crate::{ControllerManagerConfig, NAMESPACE_CONTROLLER_CLIENT};
use kubernetes_rs_common::compatibility::EffectiveVersion;
use kubernetes_rs_common::feature_gates::Version;
use kubernetes_rs_common::resources::coordination::{LeaseCandidateSpec, OLDEST_EMULATION_VERSION};
use kubernetes_rs_middleware::healthz::{
    informer_sync_healthz, named_check, HealthChecker, MutableHealthzHandler,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// `NewLeaderHealthzAdaptor(time.Second * 20)`
/// (`cmd/kube-controller-manager/app/controllermanager.go:209`).
pub const HEALTHZ_WATCHDOG_TIMEOUT: Duration = Duration::from_secs(20);

/// The `leaderelection.NewCandidate` half of coordinated leader election
/// (controllermanager.go:323-346): the candidate's spec, the `informer-sync`
/// check added to `healthz`, and the flag the candidate controller sets once
/// its informer has synced.
pub fn coordinated_lease_candidate(
    effective_version: &EffectiveVersion,
    healthz: &MutableHealthzHandler,
) -> (LeaseCandidateSpec, Arc<AtomicBool>) {
    // `FinalizeVersion`: major.minor.patch.
    let finalize = |v: Version| format!("{v}.0");
    let synced = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&synced);
    healthz.add_health_checkers(vec![Arc::new(informer_sync_healthz(move || {
        if flag.load(Ordering::SeqCst) {
            Vec::new()
        } else {
            vec!["*v1beta1.LeaseCandidate".to_string()]
        }
    }))]);
    let spec = LeaseCandidateSpec {
        lease_name: "kube-controller-manager".to_string(),
        binary_version: finalize(effective_version.binary_version()),
        emulation_version: finalize(effective_version.emulation_version()),
        strategy: OLDEST_EMULATION_VERSION.to_string(),
        ..Default::default()
    };
    (spec, synced)
}

/// `controllerhealthz.NamedPingChecker` for each controller name.
pub fn named_ping_checks(names: &[&str]) -> Vec<Arc<dyn HealthChecker>> {
    names
        .iter()
        .map(|name| Arc::new(named_check(name, || Ok(()))) as Arc<dyn HealthChecker>)
        .collect()
}

/// What in the configuration decides whether a controller is built.
#[derive(Debug, Default)]
pub struct BuildFacts {
    /// The CSR signing controller is selected and has a signer.
    pub csr_signing: bool,
    /// The CSR approving controller is selected.
    pub csr_approving: bool,
    /// A root CA is configured.
    pub root_ca: bool,
    /// `--service-account-private-key-file` is set.
    pub service_account_key: bool,
}

impl From<&ControllerManagerConfig> for BuildFacts {
    fn from(config: &ControllerManagerConfig) -> Self {
        let csr = &config.csr_signing;
        let set = |f: &Option<String>| f.as_deref().is_some_and(|f| !f.is_empty());
        Self {
            // No signing files, no signing controller (certificates.go:55-60).
            csr_signing: csr.signing_enabled
                && ((set(&csr.cluster_cert_file) && set(&csr.cluster_key_file))
                    || csr.flags.any_specific_files_set()),
            csr_approving: csr.approving_enabled,
            root_ca: set(&config.ca_cert_pem),
            service_account_key: config.service_account_private_key_file.is_some(),
        }
    }
}

/// The controller names (`cmd/kube-controller-manager/names`) that the lib's
/// `storage_for` client `client` is built for. Clients of controllers that
/// kube-controller-manager does not have map to nothing.
fn controller_names(client: &str, facts: &BuildFacts) -> Vec<&'static str> {
    let name = match client {
        "Deployment" => "deployment-controller",
        "ReplicationController" => "replicationcontroller-controller",
        "ReplicaSet" => "replicaset-controller",
        "StatefulSet" => "statefulset-controller",
        "DaemonSet" => "daemonset-controller",
        "Job" => "job-controller",
        "CronJob" => "cronjob-controller",
        "PVBinder" => "persistentvolume-binder-controller",
        "PvcProtection" => "persistentvolumeclaim-protection-controller",
        "EphemeralVolume" => "ephemeral-volume-controller",
        "PvProtection" => "persistentvolume-protection-controller",
        "VacProtection" => "volumeattributesclass-protection-controller",
        "AttachDetach" => "persistentvolume-attach-detach-controller",
        "BootstrapSigner" => "bootstrap-signer-controller",
        "TokenCleaner" => "token-cleaner-controller",
        "SELinuxWarning" => "selinux-warning-controller",
        "VolumeExpansion" => "persistentvolume-expander-controller",
        "Endpoints" => "endpoints-controller",
        "EndpointSlice" => "endpointslice-controller",
        "EndpointSliceMirroring" => "endpointslice-mirroring-controller",
        "ResourceQuota" => "resourcequota-controller",
        "GarbageCollector" => "garbage-collector-controller",
        "HorizontalPodAutoscaler" => "horizontal-pod-autoscaler-controller",
        "TTLController" => "ttl-controller",
        "TTL" => "ttl-after-finished-controller",
        "PodDisruptionBudget" => "disruption-controller",
        // One client for both roles.
        "CertificateSigningRequest" => {
            return [
                (
                    facts.csr_signing,
                    "certificatesigningrequest-signing-controller",
                ),
                (
                    facts.csr_approving,
                    "certificatesigningrequest-approving-controller",
                ),
            ]
            .into_iter()
            .filter_map(|(built, name)| built.then_some(name))
            .collect();
        }
        "CertificateSigningRequestCleaner" => "certificatesigningrequest-cleaner-controller",
        "PodGarbageCollector" => "pod-garbage-collector-controller",
        "DeviceTaintEviction" => "device-taint-eviction-controller",
        "StorageVersionMigrator" => "storage-version-migrator-controller",
        "ResourceClaim" => "resourceclaim-controller",
        // Not built without a CA (certificates.go:289-353).
        "ClusterTrustBundlePublisher" if facts.root_ca => {
            "kube-apiserver-serving-clustertrustbundle-publisher-controller"
        }
        "PodCertificateRequestCleaner" => "podcertificaterequest-cleaner-controller",
        "ValidatingAdmissionPolicyStatus" => "validatingadmissionpolicy-status-controller",
        NAMESPACE_CONTROLLER_CLIENT => "namespace-controller",
        "RootCACertPublisher" => "root-ca-certificate-publisher-controller",
        "TaintEviction" => "taint-eviction-controller",
        "ClusterRoleAggregation" => "clusterrole-aggregation-controller",
        "ServiceAccount" => {
            let mut names = vec!["serviceaccount-controller"];
            // The tokens controller needs the key (service_accounts.go:47-53).
            if facts.service_account_key {
                names.push("serviceaccount-token-controller");
            }
            return names;
        }
        "LegacyServiceAccountTokenCleaner" => "legacy-serviceaccount-token-cleaner-controller",
        "Node" => "node-lifecycle-controller",
        "NodeIPAM" => "node-ipam-controller",
        "ServiceCIDR" => "service-cidr-controller",
        "StorageVersionGC" => "storageversion-garbage-collector-controller",
        _ => return Vec::new(),
    };
    vec![name]
}

/// The checks `BuildControllers` registers for the controllers built with the
/// clients `clients`.
pub fn built_controller_checks(
    clients: &[&str],
    facts: &BuildFacts,
) -> Vec<Arc<dyn HealthChecker>> {
    let names: Vec<&str> = clients
        .iter()
        .flat_map(|client| controller_names(client, facts))
        .collect();
    named_ping_checks(&names)
}
