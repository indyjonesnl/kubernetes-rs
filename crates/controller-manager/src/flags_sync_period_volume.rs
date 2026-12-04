//! Sync-period and volume-provisioning flags (#3908, CM#5).
//!
//! Ported from cmd/kube-controller-manager/app/options/{namespacecontroller,resourcequotacontroller,persistentvolumebindercontroller}.go
//! with defaults from the matching `config/v1alpha1/defaults.go`.
//! The controllers still run with built-in values; a non-default value is
//! reported as accepted-but-ignored.

use clap::Args;

fn parse_duration(s: &str) -> Result<std::time::Duration, String> {
    let nanos = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
    u64::try_from(nanos)
        .map(std::time::Duration::from_nanos)
        .map_err(|_| format!("negative duration {s:?}"))
}

#[derive(Args, Debug, Clone, PartialEq)]
pub struct SyncPeriodVolumeFlags {
    /// `--namespace-sync-period` (options/namespacecontroller.go:36). Default 5m.
    #[arg(long = "namespace-sync-period", value_parser = parse_duration, default_value = "5m")]
    pub namespace_sync_period: std::time::Duration,

    /// `--resource-quota-sync-period` (options/resourcequotacontroller.go:36). Default 5m.
    #[arg(long = "resource-quota-sync-period", value_parser = parse_duration, default_value = "5m")]
    pub resource_quota_sync_period: std::time::Duration,

    /// `--pvclaimbinder-sync-period` (options/persistentvolumebindercontroller.go:36). Default 15s.
    #[arg(long = "pvclaimbinder-sync-period", value_parser = parse_duration, default_value = "15s")]
    pub pvclaimbinder_sync_period: std::time::Duration,

    /// `--enable-hostpath-provisioner` (options/persistentvolumebindercontroller.go:43). Default false.
    #[arg(long = "enable-hostpath-provisioner", num_args = 0..=1, require_equals = true, default_missing_value = "true", default_value_t = false)]
    pub enable_hostpath_provisioner: bool,

    /// `--enable-dynamic-provisioning` (options/persistentvolumebindercontroller.go:44). Default true.
    #[arg(long = "enable-dynamic-provisioning", num_args = 0..=1, require_equals = true, default_missing_value = "true", default_value_t = true)]
    pub enable_dynamic_provisioning: bool,

    /// `--flex-volume-plugin-dir` (options/persistentvolumebindercontroller.go:45).
    #[arg(
        long = "flex-volume-plugin-dir",
        default_value = "/usr/libexec/kubernetes/kubelet-plugins/volume/exec/"
    )]
    pub flex_volume_plugin_dir: String,
}

impl Default for SyncPeriodVolumeFlags {
    fn default() -> Self {
        Self {
            namespace_sync_period: std::time::Duration::from_secs(300),
            resource_quota_sync_period: std::time::Duration::from_secs(300),
            pvclaimbinder_sync_period: std::time::Duration::from_secs(15),
            enable_hostpath_provisioner: false,
            enable_dynamic_provisioning: true,
            flex_volume_plugin_dir: "/usr/libexec/kubernetes/kubelet-plugins/volume/exec/"
                .to_string(),
        }
    }
}

impl SyncPeriodVolumeFlags {
    /// Flags set to a non-default value (not honoured yet).
    pub fn given(&self) -> Vec<&'static str> {
        let d = Self::default();
        let mut out = Vec::new();
        if self.namespace_sync_period != d.namespace_sync_period {
            out.push("--namespace-sync-period");
        }
        if self.resource_quota_sync_period != d.resource_quota_sync_period {
            out.push("--resource-quota-sync-period");
        }
        if self.pvclaimbinder_sync_period != d.pvclaimbinder_sync_period {
            out.push("--pvclaimbinder-sync-period");
        }
        if self.enable_hostpath_provisioner != d.enable_hostpath_provisioner {
            out.push("--enable-hostpath-provisioner");
        }
        if self.enable_dynamic_provisioning != d.enable_dynamic_provisioning {
            out.push("--enable-dynamic-provisioning");
        }
        if self.flex_volume_plugin_dir != d.flex_volume_plugin_dir {
            out.push("--flex-volume-plugin-dir");
        }
        out
    }
}
