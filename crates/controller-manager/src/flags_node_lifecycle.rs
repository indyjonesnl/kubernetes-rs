//! Node-lifecycle flags (#3908, CM#5).
//!
//! Ported from cmd/kube-controller-manager/app/options/nodelifecyclecontroller.go (AddFlags :39-41) and
//! pkg/controller/nodelifecycle/config/v1alpha1/defaults.go:45-49.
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
pub struct NodeLifecycleFlags {
    /// `--node-startup-grace-period` (options/nodelifecyclecontroller.go:39). Default 60s.
    #[arg(long = "node-startup-grace-period", value_parser = parse_duration, default_value = "60s")]
    pub node_startup_grace_period: std::time::Duration,

    /// `--node-monitor-grace-period` (options/nodelifecyclecontroller.go:41). Default 50s.
    #[arg(long = "node-monitor-grace-period", value_parser = parse_duration, default_value = "50s")]
    pub node_monitor_grace_period: std::time::Duration,
}

impl Default for NodeLifecycleFlags {
    fn default() -> Self {
        Self {
            node_startup_grace_period: std::time::Duration::from_secs(60),
            node_monitor_grace_period: std::time::Duration::from_secs(50),
        }
    }
}

impl NodeLifecycleFlags {
    /// Flags set to a non-default value (not honoured yet).
    pub fn given(&self) -> Vec<&'static str> {
        let d = Self::default();
        let mut out = Vec::new();
        if self.node_startup_grace_period != d.node_startup_grace_period {
            out.push("--node-startup-grace-period");
        }
        if self.node_monitor_grace_period != d.node_monitor_grace_period {
            out.push("--node-monitor-grace-period");
        }
        out
    }
}
