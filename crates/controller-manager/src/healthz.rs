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
//! Not ported: the `CoordinatedLeaderElection` informer-sync check, which
//! belongs to the `LeaseCandidate` controller this tree does not have yet.

use crate::{ControllerManagerConfig, NAMESPACE_CONTROLLER_CLIENT};
use kubernetes_rs_common::leaderelection::LeaderElector;
use kubernetes_rs_middleware::healthz::{named_check, HealthChecker};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `NewLeaderHealthzAdaptor(time.Second * 20)`
/// (`cmd/kube-controller-manager/app/controllermanager.go:209`).
pub const HEALTHZ_WATCHDOG_TIMEOUT: Duration = Duration::from_secs(20);

/// `leaderelection.HealthzAdaptor` (`staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor.go`).
///
/// The watchdog is created before the elector exists (the secure port is
/// served before the elector is started by the caller), so it tolerates a nil
/// elector — exactly like the Go adaptor, which returns healthy when `le` is
/// nil. Once [`LeaderElectionWatchdog::set_elector`] is called the check reads
/// the elector on every request.
pub struct LeaderElectionWatchdog {
    timeout: Duration,
    elector: Mutex<Option<Arc<LeaderElector>>>,
}

impl LeaderElectionWatchdog {
    /// `NewLeaderHealthzAdaptor(timeout)` (healthzadaptor.go:73-79).
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            elector: Mutex::new(None),
        }
    }

    /// The `NewLeaderHealthzAdaptor(time.Second * 20)` default.
    pub fn with_default_timeout() -> Self {
        Self::new(HEALTHZ_WATCHDOG_TIMEOUT)
    }

    /// `SetLeaderElection` (healthzadaptor.go:62-67): tie the watchdog to the
    /// elector. Called once the elector exists; the check reads the elector at
    /// request time, so later calls overwrite the current one.
    pub fn set_elector(&self, elector: Arc<LeaderElector>) {
        *self.elector.lock().unwrap() = Some(elector);
    }

    fn elector(&self) -> Option<Arc<LeaderElector>> {
        self.elector.lock().unwrap().clone()
    }
}

impl HealthChecker for LeaderElectionWatchdog {
    /// `HealthzAdaptor.Name` — the health check name is `"leaderElection"`.
    fn name(&self) -> &str {
        "leaderElection"
    }

    /// `HealthzAdaptor.Check` → `LeaderElector.Check` (healthzadaptor.go:45-56,
    /// leaderelection.go:506-521): fails only when this client owns the lease
    /// and the observed record is older than `leaseDuration + timeout`.
    fn check(&self) -> Result<(), String> {
        let Some(elector) = self.elector() else {
            // The Go adaptor returns healthy when `le` is nil.
            return Ok(());
        };
        if !elector.is_leader() {
            // Currently not the leader: the lease is not renewed by us, so
            // there is nothing to fail against (hot standby).
            return Ok(());
        }
        let now = (elector.clock)();
        let lease = elector.config.lease_duration;
        let observed = elector.observed.lock().unwrap();
        let elapsed = now.signed_duration_since(observed.time);
        let allowed = chrono::TimeDelta::from_std(lease + self.timeout).unwrap_or_default();
        if elapsed > allowed {
            return Err(format!(
                "failed election to renew leadership on lease {}",
                elector.config.name
            ));
        }
        Ok(())
    }
}

impl Default for LeaderElectionWatchdog {
    fn default() -> Self {
        Self::with_default_timeout()
    }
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
