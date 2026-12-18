//! AttachDetachController flags (#5701).
//!
//! Ported from `cmd/kube-controller-manager/app/options/attachdetachcontroller.go`
//! (`AddFlags`, `Validate`), with the default of
//! `pkg/controller/volume/attachdetach/config/v1alpha1/defaults.go:35-40`
//! (`ReconcilerSyncLoopPeriod` 60s). Upstream has no flag for
//! `ReconcilerMaxWaitForUnmountDuration` (component config only), so
//! `--attach-detach-max-wait-for-unmount-seconds` stays a separate argument.

use clap::Args;

/// Parse a Go duration (`time.ParseDuration`, as pflag `DurationVar`) into signed
/// nanoseconds. `Validate()` rejects values below one second, so the sign is kept
/// until then.
fn parse_duration(s: &str) -> Result<i64, String> {
    kubernetes_rs_common::go_duration::parse_go_duration(s)
}

const SECOND_NANOS: i64 = 1_000_000_000;

#[derive(Args, Debug, Clone, PartialEq)]
pub struct AttachDetachFlags {
    /// `--disable-attach-detach-reconcile-sync` (attachdetachcontroller.go:38).
    /// Disable the volume attach detach reconciler sync. Disabling this may
    /// cause volumes to be mismatched with pods. Use wisely.
    #[arg(
        long = "disable-attach-detach-reconcile-sync",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false
    )]
    pub disable_attach_detach_reconcile_sync: bool,

    /// `--attach-detach-reconcile-sync-period` (attachdetachcontroller.go:39).
    /// The reconciler sync wait time between volume attach detach. Must be larger
    /// than one second. Default 60s.
    #[arg(
        long = "attach-detach-reconcile-sync-period",
        value_parser = parse_duration,
        allow_hyphen_values = true,
        default_value = "60s"
    )]
    pub attach_detach_reconcile_sync_period: i64,

    /// `--disable-force-detach-on-timeout` (attachdetachcontroller.go:40).
    /// Prevent force detaching volumes based on maximum unmount time and node
    /// status. If set, the non-graceful node shutdown feature must be used to
    /// recover from node failure.
    #[arg(
        long = "disable-force-detach-on-timeout",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false
    )]
    pub disable_force_detach_on_timeout: bool,
}

impl Default for AttachDetachFlags {
    fn default() -> Self {
        Self {
            disable_attach_detach_reconcile_sync: false,
            attach_detach_reconcile_sync_period: 60 * SECOND_NANOS,
            disable_force_detach_on_timeout: false,
        }
    }
}

impl AttachDetachFlags {
    /// `Validate()` (attachdetachcontroller.go:57-69); the message matches upstream.
    pub fn validate(&self) -> Vec<String> {
        let mut errs = Vec::new();
        if self.attach_detach_reconcile_sync_period < SECOND_NANOS {
            errs.push(
                "duration time must be greater than one second as set via command line option reconcile-sync-loop-period"
                    .to_string(),
            );
        }
        errs
    }

    /// The reconciler sync period for the controller. `validate()` has already
    /// rejected anything below one second, so the conversion cannot lose a sign.
    pub fn reconciler_sync_period(&self) -> std::time::Duration {
        std::time::Duration::from_nanos(self.attach_detach_reconcile_sync_period.max(0) as u64)
    }
}
