//! The known-controllers table (`KnownControllers`, `ControllerAliases`,
//! `ControllersDisabledByDefault`).
//!
//! Ported from `cmd/kube-controller-manager/app/controller_descriptor.go:116-146`
//! over the descriptors registered in `NewControllerDescriptors` (:148-243); the
//! names are `cmd/kube-controller-manager/names/controller_names.go` and
//! `staging/src/k8s.io/cloud-provider/names/controller_names.go`, the aliases are
//! each descriptor's `aliases:` (`app/*.go`), and the default-off set is the
//! descriptors with `isDisabledByDefault: true` (bootstrap.go:32,60, core.go:1111).
//! `--controllers` is validated against this by
//! [`crate::controller_selection::validate_controllers`].

use crate::controller_selection::validate_controllers;
use std::collections::{HashMap, HashSet};

/// `KnownControllers()`: every registered controller name (sorted, as upstream).
pub const KNOWN_CONTROLLERS: &[&str] = &[
    "bootstrap-signer-controller",
    "certificatesigningrequest-approving-controller",
    "certificatesigningrequest-cleaner-controller",
    "certificatesigningrequest-signing-controller",
    "cloud-node-lifecycle-controller",
    "clusterrole-aggregation-controller",
    "cronjob-controller",
    "daemonset-controller",
    "deployment-controller",
    "device-taint-eviction-controller",
    "disruption-controller",
    "endpoints-controller",
    "endpointslice-controller",
    "endpointslice-mirroring-controller",
    "ephemeral-volume-controller",
    "garbage-collector-controller",
    "horizontal-pod-autoscaler-controller",
    "job-controller",
    "kube-apiserver-serving-clustertrustbundle-publisher-controller",
    "legacy-serviceaccount-token-cleaner-controller",
    "namespace-controller",
    "node-ipam-controller",
    "node-lifecycle-controller",
    "node-route-controller",
    "persistentvolume-attach-detach-controller",
    "persistentvolume-binder-controller",
    "persistentvolume-expander-controller",
    "persistentvolume-protection-controller",
    "persistentvolumeclaim-protection-controller",
    "pod-garbage-collector-controller",
    "podcertificaterequest-cleaner-controller",
    "replicaset-controller",
    "replicationcontroller-controller",
    "resourceclaim-controller",
    "resourcequota-controller",
    "root-ca-certificate-publisher-controller",
    "selinux-warning-controller",
    "service-cidr-controller",
    "service-lb-controller",
    "serviceaccount-controller",
    "serviceaccount-token-controller",
    "statefulset-controller",
    "storage-version-migrator-controller",
    "storageversion-garbage-collector-controller",
    "taint-eviction-controller",
    "token-cleaner-controller",
    "ttl-after-finished-controller",
    "ttl-controller",
    "validatingadmissionpolicy-status-controller",
    "volumeattributesclass-protection-controller",
];

/// `ControllersDisabledByDefault()`.
pub const DISABLED_BY_DEFAULT: &[&str] = &[
    "bootstrap-signer-controller",
    "selinux-warning-controller",
    "token-cleaner-controller",
];

/// `ControllerAliases()`: alias -> canonical controller name.
pub const CONTROLLER_ALIASES: &[(&str, &str)] = &[
    ("attachdetach", "persistentvolume-attach-detach-controller"),
    ("bootstrapsigner", "bootstrap-signer-controller"),
    ("cloud-node-lifecycle", "cloud-node-lifecycle-controller"),
    (
        "clusterrole-aggregation",
        "clusterrole-aggregation-controller",
    ),
    ("cronjob", "cronjob-controller"),
    (
        "csrapproving",
        "certificatesigningrequest-approving-controller",
    ),
    ("csrcleaner", "certificatesigningrequest-cleaner-controller"),
    ("csrsigning", "certificatesigningrequest-signing-controller"),
    ("daemonset", "daemonset-controller"),
    ("deployment", "deployment-controller"),
    ("disruption", "disruption-controller"),
    ("endpoint", "endpoints-controller"),
    ("endpointslice", "endpointslice-controller"),
    (
        "endpointslicemirroring",
        "endpointslice-mirroring-controller",
    ),
    ("ephemeral-volume", "ephemeral-volume-controller"),
    ("garbagecollector", "garbage-collector-controller"),
    (
        "horizontalpodautoscaling",
        "horizontal-pod-autoscaler-controller",
    ),
    ("job", "job-controller"),
    (
        "legacy-service-account-token-cleaner",
        "legacy-serviceaccount-token-cleaner-controller",
    ),
    ("namespace", "namespace-controller"),
    ("nodeipam", "node-ipam-controller"),
    ("nodelifecycle", "node-lifecycle-controller"),
    (
        "persistentvolume-binder",
        "persistentvolume-binder-controller",
    ),
    (
        "persistentvolume-expander",
        "persistentvolume-expander-controller",
    ),
    ("podgc", "pod-garbage-collector-controller"),
    ("pv-protection", "persistentvolume-protection-controller"),
    (
        "pvc-protection",
        "persistentvolumeclaim-protection-controller",
    ),
    ("replicaset", "replicaset-controller"),
    ("replicationcontroller", "replicationcontroller-controller"),
    ("resource-claim-controller", "resourceclaim-controller"),
    ("resourcequota", "resourcequota-controller"),
    (
        "root-ca-cert-publisher",
        "root-ca-certificate-publisher-controller",
    ),
    ("route", "node-route-controller"),
    ("service", "service-lb-controller"),
    ("serviceaccount", "serviceaccount-controller"),
    ("serviceaccount-token", "serviceaccount-token-controller"),
    ("statefulset", "statefulset-controller"),
    (
        "storage-version-gc",
        "storageversion-garbage-collector-controller",
    ),
    ("svm", "storage-version-migrator-controller"),
    ("tokencleaner", "token-cleaner-controller"),
    ("ttl", "ttl-controller"),
    ("ttl-after-finished", "ttl-after-finished-controller"),
];

pub fn controller_aliases() -> HashMap<&'static str, &'static str> {
    CONTROLLER_ALIASES.iter().copied().collect()
}

pub fn disabled_by_default() -> HashSet<&'static str> {
    DISABLED_BY_DEFAULT.iter().copied().collect()
}

/// `--controllers` validation against the known table (the unknown-controller
/// half of `GenericControllerManagerConfigurationOptions.Validate`).
pub fn validate_controllers_flag(controllers: &[String]) -> Vec<String> {
    validate_controllers(controllers, KNOWN_CONTROLLERS, &controller_aliases())
}

/// `GenericControllerManagerConfigurationOptions.ApplyTo`
/// (`staging/src/k8s.io/controller-manager/options/generic.go:92-104`): the
/// `--controllers` entries with aliases replaced by canonical names, keeping a
/// leading `-`.
pub fn resolve_controller_aliases(controllers: &[String]) -> Vec<String> {
    let aliases = controller_aliases();
    controllers
        .iter()
        .map(|initial| {
            let bare = initial.strip_prefix('-').unwrap_or(initial);
            let name = aliases.get(bare).copied().unwrap_or(bare);
            if initial.starts_with('-') {
                format!("-{name}")
            } else {
                name.to_string()
            }
        })
        .collect()
}
