//! Node-lifecycle flags (#3908, CM#5).
//!
//! Ported from cmd/kube-controller-manager/app/options/nodelifecyclecontroller.go
//! (AddFlags :39-41, ApplyTo) and
//! pkg/controller/nodelifecycle/config/v1alpha1/defaults.go:45-49.
//! Upstream binds both with `pflag.DurationVar`, i.e. a signed Go duration, so a
//! negative value is accepted (`Validate()` does not reject it). Both values are
//! applied to the `NodeController` (`nodeStartupGracePeriod`, `nodeMonitorGracePeriod`).
//! `--node-monitor-period` is `KubeCloudShared.NodeMonitorPeriod`
//! (cloud-provider/options/kubecloudshared.go:61, default 5s:
//! cloud-provider/config/v1alpha1/defaults.go:59), which the node-lifecycle
//! controller is built with (app/core.go:203).

use chrono::Duration;
use clap::Args;

fn parse_duration(s: &str) -> Result<Duration, String> {
    let nanos = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
    Ok(Duration::nanoseconds(nanos))
}

#[derive(Args, Debug, Clone, PartialEq)]
pub struct NodeLifecycleFlags {
    /// `--node-startup-grace-period` (options/nodelifecyclecontroller.go:39). Default 60s.
    #[arg(long = "node-startup-grace-period", value_parser = parse_duration, default_value = "60s", allow_hyphen_values = true)]
    pub node_startup_grace_period: Duration,

    /// `--node-monitor-grace-period` (options/nodelifecyclecontroller.go:41). Default 50s.
    #[arg(long = "node-monitor-grace-period", value_parser = parse_duration, default_value = "50s", allow_hyphen_values = true)]
    pub node_monitor_grace_period: Duration,

    /// `--node-monitor-period` (kubecloudshared.go:61). Default 5s.
    #[arg(long = "node-monitor-period", value_parser = parse_duration, default_value = "5s", allow_hyphen_values = true)]
    pub node_monitor_period: Duration,
}

impl Default for NodeLifecycleFlags {
    fn default() -> Self {
        Self {
            node_startup_grace_period: Duration::seconds(60),
            node_monitor_grace_period: Duration::seconds(50),
            node_monitor_period: Duration::seconds(5),
        }
    }
}
