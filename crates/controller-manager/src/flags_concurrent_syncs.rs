//! `--concurrent-*-syncs` kube-controller-manager flags (#3908, CM#5).
//!
//! Ported from `cmd/kube-controller-manager/app/options/*controller.go`
//! (`AddFlags`/`Validate`); defaults from the `defaults.go` of each
//! `pkg/controller/*/config/v1alpha1`. The controllers still run with their
//! own worker counts; a non-default value is reported as accepted-but-ignored.

use clap::Args;

#[derive(Args, Debug, Clone, PartialEq)]
pub struct ConcurrentSyncsFlags {
    /// `--concurrent-cron-job-syncs` (options/cronjobcontroller.go:38). Default 5.
    #[arg(long = "concurrent-cron-job-syncs", default_value_t = 5)]
    pub concurrent_cron_job_syncs: i32,

    /// `--concurrent-daemonset-syncs` (options/daemonsetcontroller.go:38). Default 2.
    #[arg(long = "concurrent-daemonset-syncs", default_value_t = 2)]
    pub concurrent_daemonset_syncs: i32,

    /// `--concurrent-deployment-syncs` (options/deploymentcontroller.go:36). Default 5.
    #[arg(long = "concurrent-deployment-syncs", default_value_t = 5)]
    pub concurrent_deployment_syncs: i32,

    /// `--concurrent-ephemeralvolume-syncs` (options/ephemeralcontroller.go:38). Default 5.
    #[arg(long = "concurrent-ephemeralvolume-syncs", default_value_t = 5)]
    pub concurrent_ephemeralvolume_syncs: i32,

    /// `--concurrent-gc-syncs` (options/garbagecollectorcontroller.go:36). Default 20.
    #[arg(long = "concurrent-gc-syncs", default_value_t = 20)]
    pub concurrent_gc_syncs: i32,

    /// `--concurrent-horizontal-pod-autoscaler-syncs` (options/hpacontroller.go:38). Default 5.
    #[arg(
        long = "concurrent-horizontal-pod-autoscaler-syncs",
        default_value_t = 5
    )]
    pub concurrent_horizontal_pod_autoscaler_syncs: i32,

    /// `--concurrent-job-syncs` (options/jobcontroller.go:38). Default 5.
    #[arg(long = "concurrent-job-syncs", default_value_t = 5)]
    pub concurrent_job_syncs: i32,

    /// `--concurrent-namespace-syncs` (options/namespacecontroller.go:37). Default 10.
    #[arg(long = "concurrent-namespace-syncs", default_value_t = 10)]
    pub concurrent_namespace_syncs: i32,

    /// `--concurrent_rc_syncs` (options/replicationcontroller.go:36). Default 5.
    #[arg(long = "concurrent_rc_syncs", default_value_t = 5)]
    pub concurrent_rc_syncs: i32,

    /// `--concurrent-replicaset-syncs` (options/replicasetcontroller.go:36). Default 5.
    #[arg(long = "concurrent-replicaset-syncs", default_value_t = 5)]
    pub concurrent_replicaset_syncs: i32,

    /// `--concurrent-resource-quota-syncs` (options/resourcequotacontroller.go:37). Default 5.
    #[arg(long = "concurrent-resource-quota-syncs", default_value_t = 5)]
    pub concurrent_resource_quota_syncs: i32,

    /// `--concurrent-serviceaccount-token-syncs` (options/serviceaccountcontroller.go:37). Default 5.
    #[arg(long = "concurrent-serviceaccount-token-syncs", default_value_t = 5)]
    pub concurrent_serviceaccount_token_syncs: i32,

    /// `--concurrent-statefulset-syncs` (options/statefulsetcontroller.go:38). Default 5.
    #[arg(long = "concurrent-statefulset-syncs", default_value_t = 5)]
    pub concurrent_statefulset_syncs: i32,

    /// `--concurrent-ttl-after-finished-syncs` (options/ttlafterfinishedcontroller.go:39). Default 5.
    #[arg(long = "concurrent-ttl-after-finished-syncs", default_value_t = 5)]
    pub concurrent_ttl_after_finished_syncs: i32,

    /// `--concurrent-device-taint-eviction-syncs` (options/devicetaintevictioncontroller.go:38).
    /// Default 8 (pkg/controller/devicetainteviction/config/v1alpha1/defaults.go:39).
    #[arg(long = "concurrent-device-taint-eviction-syncs", default_value_t = 8)]
    pub concurrent_device_taint_eviction_syncs: i32,

    /// `--concurrent-validating-admission-policy-status-syncs` (options/validatingadmissionpolicycontroller.go:38). Default 5.
    #[arg(
        long = "concurrent-validating-admission-policy-status-syncs",
        default_value_t = 5
    )]
    pub concurrent_validating_admission_policy_status_syncs: i32,
}

impl Default for ConcurrentSyncsFlags {
    fn default() -> Self {
        Self {
            concurrent_cron_job_syncs: 5,
            concurrent_daemonset_syncs: 2,
            concurrent_deployment_syncs: 5,
            concurrent_ephemeralvolume_syncs: 5,
            concurrent_gc_syncs: 20,
            concurrent_horizontal_pod_autoscaler_syncs: 5,
            concurrent_job_syncs: 5,
            concurrent_namespace_syncs: 10,
            concurrent_rc_syncs: 5,
            concurrent_replicaset_syncs: 5,
            concurrent_resource_quota_syncs: 5,
            concurrent_serviceaccount_token_syncs: 5,
            concurrent_statefulset_syncs: 5,
            concurrent_ttl_after_finished_syncs: 5,
            concurrent_validating_admission_policy_status_syncs: 5,
            concurrent_device_taint_eviction_syncs: 8,
        }
    }
}

impl ConcurrentSyncsFlags {
    /// `Validate()` of the option structs that check `> 0` upstream. The endpoint
    /// family flags live in `flags_endpoint` (#5116).
    pub fn validate(&self) -> Vec<String> {
        let mut errs = Vec::new();
        if self.concurrent_cron_job_syncs <= 0 {
            errs.push(format!(
                "concurrent-cron-job-syncs must be greater than 0, but got {}",
                self.concurrent_cron_job_syncs
            ));
        }
        if self.concurrent_daemonset_syncs <= 0 {
            errs.push(format!(
                "concurrent-daemonset-syncs must be greater than 0, but got {}",
                self.concurrent_daemonset_syncs
            ));
        }
        if self.concurrent_ephemeralvolume_syncs <= 0 {
            errs.push(format!(
                "concurrent-ephemeralvolume-syncs must be greater than 0, but got {}",
                self.concurrent_ephemeralvolume_syncs
            ));
        }
        if self.concurrent_horizontal_pod_autoscaler_syncs <= 0 {
            errs.push(format!(
                "concurrent-horizontal-pod-autoscaler-syncs must be greater than 0, but got {}",
                self.concurrent_horizontal_pod_autoscaler_syncs
            ));
        }
        if self.concurrent_job_syncs <= 0 {
            errs.push(format!(
                "concurrent-job-syncs must be greater than 0, but got {}",
                self.concurrent_job_syncs
            ));
        }
        if self.concurrent_statefulset_syncs <= 0 {
            errs.push(format!(
                "concurrent-statefulset-syncs must be greater than 0, but got {}",
                self.concurrent_statefulset_syncs
            ));
        }
        // options/devicetaintevictioncontroller.go:59-61.
        if self.concurrent_device_taint_eviction_syncs <= 0 {
            errs.push(format!(
                "concurrent-device-taint-eviction-syncs must be greater than zero, got {}",
                self.concurrent_device_taint_eviction_syncs
            ));
        }
        // options/validatingadmissionpolicycontroller.go:58-60 (message carries no flag
        // name upstream; the CLI prefixes it).
        if self.concurrent_validating_admission_policy_status_syncs <= 0 {
            errs.push(format!(
                "must be positive, got {}",
                self.concurrent_validating_admission_policy_status_syncs
            ));
        }
        errs
    }

    /// Flags set to a non-default value (not honoured yet).
    pub fn given(&self) -> Vec<&'static str> {
        let d = Self::default();
        let mut out = Vec::new();
        if self.concurrent_cron_job_syncs != d.concurrent_cron_job_syncs {
            out.push("--concurrent-cron-job-syncs");
        }
        if self.concurrent_daemonset_syncs != d.concurrent_daemonset_syncs {
            out.push("--concurrent-daemonset-syncs");
        }
        if self.concurrent_deployment_syncs != d.concurrent_deployment_syncs {
            out.push("--concurrent-deployment-syncs");
        }
        if self.concurrent_ephemeralvolume_syncs != d.concurrent_ephemeralvolume_syncs {
            out.push("--concurrent-ephemeralvolume-syncs");
        }
        if self.concurrent_gc_syncs != d.concurrent_gc_syncs {
            out.push("--concurrent-gc-syncs");
        }
        if self.concurrent_horizontal_pod_autoscaler_syncs
            != d.concurrent_horizontal_pod_autoscaler_syncs
        {
            out.push("--concurrent-horizontal-pod-autoscaler-syncs");
        }
        if self.concurrent_job_syncs != d.concurrent_job_syncs {
            out.push("--concurrent-job-syncs");
        }
        if self.concurrent_namespace_syncs != d.concurrent_namespace_syncs {
            out.push("--concurrent-namespace-syncs");
        }
        if self.concurrent_rc_syncs != d.concurrent_rc_syncs {
            out.push("--concurrent_rc_syncs");
        }
        if self.concurrent_replicaset_syncs != d.concurrent_replicaset_syncs {
            out.push("--concurrent-replicaset-syncs");
        }
        if self.concurrent_resource_quota_syncs != d.concurrent_resource_quota_syncs {
            out.push("--concurrent-resource-quota-syncs");
        }
        if self.concurrent_serviceaccount_token_syncs != d.concurrent_serviceaccount_token_syncs {
            out.push("--concurrent-serviceaccount-token-syncs");
        }
        if self.concurrent_statefulset_syncs != d.concurrent_statefulset_syncs {
            out.push("--concurrent-statefulset-syncs");
        }
        if self.concurrent_ttl_after_finished_syncs != d.concurrent_ttl_after_finished_syncs {
            out.push("--concurrent-ttl-after-finished-syncs");
        }
        if self.concurrent_validating_admission_policy_status_syncs
            != d.concurrent_validating_admission_policy_status_syncs
        {
            out.push("--concurrent-validating-admission-policy-status-syncs");
        }
        if self.concurrent_device_taint_eviction_syncs != d.concurrent_device_taint_eviction_syncs {
            out.push("--concurrent-device-taint-eviction-syncs");
        }
        out
    }
}
