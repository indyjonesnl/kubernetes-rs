//! `--controllers` selection for the controllers this binary spawns.
//!
//! Upstream starts a controller only when
//! `IsControllerEnabled(name, disabledByDefault, c.ComponentConfig.Generic.Controllers)`
//! (`cmd/kube-controller-manager/app/controllermanager.go:441-450`,
//! `staging/src/k8s.io/controller-manager/app/helper.go`), with aliases already
//! replaced by canonical names (`generic.go` `ApplyTo`) and a default of `*`.
//!
//! Our controllers are spawned under display names; [`upstream_name`] maps
//! each one onto the upstream controller it implements. A spawn with no
//! upstream counterpart (our additions) is not subject to `--controllers`.

use crate::leader_migration::{FilterResult, LeaderMigrator};
use kubernetes_rs_controller_core::controller_selection::is_controller_enabled;
use kubernetes_rs_controller_core::known_controllers::{
    disabled_by_default, resolve_controller_aliases,
};
use std::collections::HashSet;

/// Spawn display name -> upstream controller name
/// (`cmd/kube-controller-manager/names/controller_names.go`). The three
/// controllers that are off by default upstream (bootstrap signer, token
/// cleaner, SELinux warning) are listed too: `--controllers=name` enables them
/// and `-name` disables them (see [`ControllerSelector::enable_by_flag`] for
/// their kubernetes-rs enabling flags). The combined CSR signing+approving
/// controller is not a single upstream controller; its two roles follow
/// [`ControllerSelector::csr_signing_enabled`] and
/// [`ControllerSelector::csr_approving_enabled`].
pub const UPSTREAM_NAMES: &[(&str, &str)] = &[
    ("BootstrapSigner controller", "bootstrap-signer-controller"),
    ("TokenCleaner controller", "token-cleaner-controller"),
    ("SELinuxWarning controller", "selinux-warning-controller"),
    (
        "PodCertificateRequest cleaner controller",
        "podcertificaterequest-cleaner-controller",
    ),
    (
        "ValidatingAdmissionPolicy status controller",
        "validatingadmissionpolicy-status-controller",
    ),
    (
        "LegacyServiceAccountTokenCleaner controller",
        "legacy-serviceaccount-token-cleaner-controller",
    ),
    ("Deployment controller", "deployment-controller"),
    (
        "ReplicationController controller",
        "replicationcontroller-controller",
    ),
    ("ReplicaSet controller", "replicaset-controller"),
    ("StatefulSet controller", "statefulset-controller"),
    ("DaemonSet controller", "daemonset-controller"),
    ("Job controller", "job-controller"),
    ("CronJob controller", "cronjob-controller"),
    (
        "PV/PVC Binder controller",
        "persistentvolume-binder-controller",
    ),
    (
        "PVC protection controller",
        "persistentvolumeclaim-protection-controller",
    ),
    (
        "PV protection controller",
        "persistentvolume-protection-controller",
    ),
    (
        "VAC protection controller",
        "volumeattributesclass-protection-controller",
    ),
    ("Ephemeral volume controller", "ephemeral-volume-controller"),
    (
        "AttachDetach controller",
        "persistentvolume-attach-detach-controller",
    ),
    (
        "Volume Expansion controller",
        "persistentvolume-expander-controller",
    ),
    ("Endpoints controller", "endpoints-controller"),
    ("EndpointSlice controller", "endpointslice-controller"),
    (
        "EndpointSliceMirroring controller",
        "endpointslice-mirroring-controller",
    ),
    ("ResourceQuota controller", "resourcequota-controller"),
    ("Garbage Collector", "garbage-collector-controller"),
    ("HPA controller", "horizontal-pod-autoscaler-controller"),
    ("TTL controller", "ttl-controller"),
    (
        "TTL after finished controller",
        "ttl-after-finished-controller",
    ),
    ("PodDisruptionBudget controller", "disruption-controller"),
    ("PodGC controller", "pod-garbage-collector-controller"),
    (
        "DeviceTaintEviction controller",
        "device-taint-eviction-controller",
    ),
    (
        "Storage version migrator",
        "storage-version-migrator-controller",
    ),
    ("ResourceClaim controller", "resourceclaim-controller"),
    (
        "CSR cleaner controller",
        "certificatesigningrequest-cleaner-controller",
    ),
    (
        "ClusterTrustBundle publisher",
        "kube-apiserver-serving-clustertrustbundle-publisher-controller",
    ),
    ("Namespace controller", "namespace-controller"),
    (
        "Root CA cert publisher",
        "root-ca-certificate-publisher-controller",
    ),
    ("TaintEviction controller", "taint-eviction-controller"),
    (
        "ClusterRoleAggregator controller",
        "clusterrole-aggregation-controller",
    ),
    ("ServiceAccount controller", "serviceaccount-controller"),
    ("Node controller", "node-lifecycle-controller"),
    ("Node IPAM controller", "node-ipam-controller"),
    ("ServiceCIDR controller", "service-cidr-controller"),
    (
        "StorageVersionGC controller",
        "storageversion-garbage-collector-controller",
    ),
];

/// The spawns with no counterpart in kube-controller-manager's controller
/// table (kubernetes-rs additions, or controllers upstream runs in another
/// binary such as the cloud-controller-manager or kube-aggregator). They are
/// not subject to `--controllers`. The completeness test requires every spawn
/// site in `cli.rs` to be in `UPSTREAM_NAMES` or here.
pub const INDEPENDENT_OF_CONTROLLERS_FLAG: &[&str] = &[
    "Dynamic Provisioner controller",
    "CSI capacity publisher",
    "CSI provisioner",
    "CSI attacher",
    "Volume Data Source Validator",
    "StorageClass controller",
    "StalePodDisruption controller",
    // The combined signer + approver; gated by
    // `csr_signing_enabled` / `csr_approving_enabled` before it is spawned.
    "CertificateSigningRequest controller",
    "Service controller",
    "PriorityClass controller",
    "APIService availability controller",
    // `requiresSpecialHandling` (controllermanager.go, `BuildControllers`):
    // neither `--controllers` nor leader migration selects it.
    "ServiceAccount token controller",
];

/// The upstream controller a spawn display name implements, if any.
pub fn upstream_name(display: &str) -> Option<&'static str> {
    UPSTREAM_NAMES
        .iter()
        .find(|(d, _)| *d == display)
        .map(|(_, n)| *n)
}

/// The effective `--controllers` list.
pub struct ControllerSelector {
    controllers: Vec<String>,
    disabled_by_default: HashSet<&'static str>,
    /// Under leader migration, the one lock whose controllers are selected.
    group: Option<(LeaderMigrator, FilterResult)>,
}

impl ControllerSelector {
    /// `controllers` as given on the command line; empty means the upstream
    /// default `*`. Aliases are replaced by canonical names.
    pub fn new(controllers: &[String]) -> Self {
        let controllers = if controllers.is_empty() {
            vec!["*".to_string()]
        } else {
            resolve_controller_aliases(controllers)
        };
        Self {
            controllers,
            disabled_by_default: disabled_by_default(),
            group: None,
        }
    }

    /// kubernetes-rs enabling flags for controllers that are disabled by default
    /// upstream (`--bootstrap-signer-controller`, ...): a set flag takes the
    /// controller out of `ControllersDisabledByDefault`, so `*` and the flag
    /// start it, `--controllers=name` starts it, and `--controllers=-name`
    /// still prevents it, whatever the flag says.
    pub fn enable_by_flag(mut self, flags: &[(&'static str, bool)]) -> Self {
        for (name, on) in flags {
            if *on {
                self.disabled_by_default.remove(name);
            }
        }
        self
    }

    /// `IsControllerEnabled` for an upstream controller name.
    pub fn is_upstream_enabled(&self, name: &str) -> bool {
        is_controller_enabled(name, &self.disabled_by_default, &self.controllers)
    }

    /// `certificatesigningrequest-signing-controller` selected
    /// (`IsControllerEnabled`, helper.go:60), independent of the approver.
    pub fn csr_signing_enabled(&self) -> bool {
        self.is_upstream_enabled("certificatesigningrequest-signing-controller")
    }

    /// `certificatesigningrequest-approving-controller` selected, independent
    /// of the signer.
    pub fn csr_approving_enabled(&self) -> bool {
        self.is_upstream_enabled("certificatesigningrequest-approving-controller")
    }

    /// Select only the controllers the migrator's filter puts in `group`
    /// (`filteredControllerDescriptors`, controllermanager.go).
    pub fn in_group(mut self, group: Option<(&LeaderMigrator, FilterResult)>) -> Self {
        self.group = group.map(|(migrator, group)| (migrator.clone(), group));
        self
    }

    /// Whether the controller spawned as `display` should run.
    pub fn is_enabled(&self, display: &str) -> bool {
        if let Some((migrator, group)) = &self.group {
            // What has no upstream name stays under the main lock.
            let filtered = upstream_name(display)
                .map_or(FilterResult::ControllerNonMigrated, |name| {
                    migrator.filter(name)
                });
            if filtered != *group {
                return false;
            }
        }
        match upstream_name(display) {
            Some(name) => is_controller_enabled(name, &self.disabled_by_default, &self.controllers),
            None => true,
        }
    }
}
