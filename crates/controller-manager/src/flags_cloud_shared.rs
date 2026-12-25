//! The cloud-shared, service-controller and client content-type flags of
//! kube-controller-manager (#5749).
//!
//! Ported from `staging/src/k8s.io/cloud-provider/options/{kubecloudshared,
//! cloudprovider,servicecontroller}.go` and
//! `staging/src/k8s.io/controller-manager/options/generic.go:61`. Only
//! `--cloud-provider=external` (or none) is supported, as upstream since v1.31,
//! so the cloud flags have nothing to configure here: they are accepted so an
//! upstream command line starts.

use clap::Args;

/// `ipam.RangeAllocatorType`, the only allocator without an in-tree provider.
const RANGE_ALLOCATOR: &str = "RangeAllocator";

#[derive(Args, Debug, Clone, PartialEq)]
pub struct CloudSharedFlags {
    /// `--cidr-allocator-type` (kubecloudshared.go:66).
    #[arg(long, default_value = RANGE_ALLOCATOR)]
    pub cidr_allocator_type: String,

    /// `--cloud-config` (cloudprovider.go:40).
    #[arg(long)]
    pub cloud_config: Option<String>,

    /// `--external-cloud-volume-plugin` (kubecloudshared.go:56); only in-tree
    /// providers read it.
    #[arg(long)]
    pub external_cloud_volume_plugin: Option<String>,

    /// `--allow-untagged-cloud` (kubecloudshared.go:58, deprecated).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub allow_untagged_cloud: Option<bool>,

    /// `--route-reconciliation-period` (kubecloudshared.go:60): for the route
    /// controller of a cloud-controller-manager.
    #[arg(long, value_parser = kubernetes_rs_common::go_duration::parse_go_duration, allow_hyphen_values = true)]
    pub route_reconciliation_period: Option<i64>,

    /// `--node-sync-period` (kubecloudshared.go:69-72): a deprecated no-op.
    #[arg(long, value_parser = kubernetes_rs_common::go_duration::parse_go_duration, allow_hyphen_values = true)]
    pub node_sync_period: Option<i64>,

    /// `--concurrent-service-syncs` (servicecontroller.go:35): for the service
    /// controller of a cloud-controller-manager. No bounds upstream.
    #[arg(long, allow_hyphen_values = true)]
    pub concurrent_service_syncs: Option<i32>,

    /// `--kube-api-content-type` (generic.go:61).
    #[arg(long)]
    pub kube_api_content_type: Option<String>,
}

impl CloudSharedFlags {
    /// `KubeControllerManagerOptions.Validate`
    /// (cmd/kube-controller-manager/app/options/options.go:485-487).
    pub fn validate(&self) -> Vec<String> {
        let allocator = &self.cidr_allocator_type;
        if allocator.is_empty() || allocator == RANGE_ALLOCATOR {
            return Vec::new();
        }
        vec![format!(
            "built-in cloud providers are disabled. The ipam {allocator} is not available"
        )]
    }

    /// Flags that would change behaviour upstream and do not here.
    pub fn given(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.kube_api_content_type.is_some() {
            out.push("--kube-api-content-type");
        }
        out
    }
}
