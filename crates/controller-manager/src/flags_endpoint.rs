//! Endpoint-family kube-controller-manager flags (#3908, CM#5).
//!
//! Ported from `cmd/kube-controller-manager/app/options/endpointcontroller.go`,
//! `endpointslicecontroller.go` and `endpointslicemirroringcontroller.go`
//! (`AddFlags`, `Validate`; the bounds are the `min*`/`max*` constants there).
//! Defaults come from `pkg/controller/{endpoint,endpointslice,endpointslicemirroring}/config/v1alpha1/defaults.go`.
//!
//! The `--mirroring-*` flags configure the EndpointSlice mirroring controller
//! (`mirroring_options`), as do the concurrency and batch period flags of the
//! Endpoints and EndpointSlice controllers. `--max-endpoints-per-slice` is
//! reported as accepted-but-ignored (see `given`).

use clap::Args;
use kubernetes_rs_controller_endpoints::endpointslicemirroring::Options;
use kubernetes_rs_controller_endpoints::{endpoints, endpointslice};

const MIN_CONCURRENT_SERVICE_ENDPOINT_SYNCS: i32 = 1;
const MAX_CONCURRENT_SERVICE_ENDPOINT_SYNCS: i32 = 50;
const MIN_MAX_ENDPOINTS_PER_SLICE: i32 = 1;
const MAX_MAX_ENDPOINTS_PER_SLICE: i32 = 1000;
const MIN_MIRRORING_CONCURRENT_SERVICE_ENDPOINT_SYNCS: i32 = 1;
const MAX_MIRRORING_CONCURRENT_SERVICE_ENDPOINT_SYNCS: i32 = 50;
const MIN_MIRRORING_MAX_ENDPOINTS_PER_SUBSET: i32 = 1;
const MAX_MIRRORING_MAX_ENDPOINTS_PER_SUBSET: i32 = 1000;

/// Parse a Go duration (`time.ParseDuration`, as pflag `DurationVar`) into signed
/// nanoseconds. Go durations may be negative and upstream's `Validate()` does
/// not reject negative batching periods, so the sign is preserved
/// (`std::time::Duration` cannot hold it).
pub fn parse_duration_flag(s: &str) -> Result<i64, String> {
    kubernetes_rs_common::go_duration::parse_go_duration(s)
}

#[derive(Args, Debug, Clone, PartialEq)]
pub struct EndpointFlags {
    /// `--concurrent-endpoint-syncs` (endpointcontroller.go:36). Default 5.
    #[arg(long = "concurrent-endpoint-syncs", default_value_t = 5)]
    pub concurrent_endpoint_syncs: i32,

    /// `--endpoint-updates-batch-period` (endpointcontroller.go:37). Default 0.
    #[arg(long = "endpoint-updates-batch-period", value_parser = parse_duration_flag, allow_hyphen_values = true, default_value = "0s")]
    pub endpoint_updates_batch_period: i64,

    /// `--concurrent-service-endpoint-syncs` (endpointslicecontroller.go:45). Default 5.
    #[arg(long = "concurrent-service-endpoint-syncs", default_value_t = 5)]
    pub concurrent_service_endpoint_syncs: i32,

    /// `--max-endpoints-per-slice` (endpointslicecontroller.go:46). Default 100.
    #[arg(long = "max-endpoints-per-slice", default_value_t = 100)]
    pub max_endpoints_per_slice: i32,

    /// `--endpointslice-updates-batch-period` (endpointslicecontroller.go:47). Default 0.
    #[arg(long = "endpointslice-updates-batch-period", value_parser = parse_duration_flag, allow_hyphen_values = true, default_value = "0s")]
    pub endpointslice_updates_batch_period: i64,

    /// `--mirroring-concurrent-service-endpoint-syncs` (endpointslicemirroringcontroller.go:48). Default 5.
    #[arg(
        long = "mirroring-concurrent-service-endpoint-syncs",
        default_value_t = 5
    )]
    pub mirroring_concurrent_service_endpoint_syncs: i32,

    /// `--mirroring-max-endpoints-per-subset` (endpointslicemirroringcontroller.go:49). Default 1000.
    #[arg(long = "mirroring-max-endpoints-per-subset", default_value_t = 1000)]
    pub mirroring_max_endpoints_per_subset: i32,

    /// `--mirroring-endpointslice-updates-batch-period` (endpointslicemirroringcontroller.go:50). Default 0.
    #[arg(long = "mirroring-endpointslice-updates-batch-period", value_parser = parse_duration_flag, allow_hyphen_values = true, default_value = "0s")]
    pub mirroring_endpointslice_updates_batch_period: i64,
}

impl Default for EndpointFlags {
    fn default() -> Self {
        Self {
            concurrent_endpoint_syncs: 5,
            endpoint_updates_batch_period: 0,
            concurrent_service_endpoint_syncs: 5,
            max_endpoints_per_slice: 100,
            endpointslice_updates_batch_period: 0,
            mirroring_concurrent_service_endpoint_syncs: 5,
            mirroring_max_endpoints_per_subset: 1000,
            mirroring_endpointslice_updates_batch_period: 0,
        }
    }
}

fn bounds(name: &str, v: i32, min: i32, max: i32, errs: &mut Vec<String>) {
    if v < min {
        errs.push(format!("{name} must not be less than {min}, but got {v}"));
    } else if v > max {
        errs.push(format!("{name} must not be more than {max}, but got {v}"));
    }
}

impl EndpointFlags {
    /// `Validate()` of the three option structs; messages match upstream.
    pub fn validate(&self) -> Vec<String> {
        let mut errs = Vec::new();
        bounds(
            "concurrent-service-endpoint-syncs",
            self.concurrent_service_endpoint_syncs,
            MIN_CONCURRENT_SERVICE_ENDPOINT_SYNCS,
            MAX_CONCURRENT_SERVICE_ENDPOINT_SYNCS,
            &mut errs,
        );
        bounds(
            "max-endpoints-per-slice",
            self.max_endpoints_per_slice,
            MIN_MAX_ENDPOINTS_PER_SLICE,
            MAX_MAX_ENDPOINTS_PER_SLICE,
            &mut errs,
        );
        bounds(
            "mirroring-concurrent-service-endpoint-syncs",
            self.mirroring_concurrent_service_endpoint_syncs,
            MIN_MIRRORING_CONCURRENT_SERVICE_ENDPOINT_SYNCS,
            MAX_MIRRORING_CONCURRENT_SERVICE_ENDPOINT_SYNCS,
            &mut errs,
        );
        bounds(
            "mirroring-max-endpoints-per-subset",
            self.mirroring_max_endpoints_per_subset,
            MIN_MIRRORING_MAX_ENDPOINTS_PER_SUBSET,
            MAX_MIRRORING_MAX_ENDPOINTS_PER_SUBSET,
            &mut errs,
        );
        errs
    }

    /// `EndpointControllerOptions.ApplyTo` (options/endpointcontroller.go:40-49).
    pub fn endpoints_options(&self) -> endpoints::Options {
        endpoints::Options {
            // EndpointControllerOptions.Validate() checks nothing and Run starts
            // `for i := 0; i < workers; i++` (endpoints_controller.go:207):
            // zero or negative means no workers.
            concurrent_syncs: self.concurrent_endpoint_syncs.max(0) as usize,
            batch_period: std::time::Duration::from_nanos(
                self.endpoint_updates_batch_period.max(0) as u64,
            ),
        }
    }

    /// `EndpointSliceControllerOptions.ApplyTo`
    /// (options/endpointslicecontroller.go). `--max-endpoints-per-slice` needs
    /// the slice reconciler's packing, which is not ported yet (#5700).
    pub fn endpointslice_options(&self) -> endpointslice::Options {
        endpointslice::Options {
            concurrent_syncs: self.concurrent_service_endpoint_syncs.max(1) as usize,
            batch_period: std::time::Duration::from_nanos(
                self.endpointslice_updates_batch_period.max(0) as u64,
            ),
        }
    }

    /// The configuration of the EndpointSlice mirroring controller. A negative
    /// batch period delays nothing, as `AddAfter` with one does.
    pub fn mirroring_options(&self) -> Options {
        Options {
            concurrent_syncs: self.mirroring_concurrent_service_endpoint_syncs.max(1) as usize,
            max_endpoints_per_subset: self.mirroring_max_endpoints_per_subset.max(1) as usize,
            batch_period: std::time::Duration::from_nanos(
                self.mirroring_endpointslice_updates_batch_period.max(0) as u64,
            ),
        }
    }

    /// Flags set to a non-default value that no controller honours yet.
    pub fn given(&self) -> Vec<&'static str> {
        let d = Self::default();
        if self.max_endpoints_per_slice != d.max_endpoints_per_slice {
            vec!["--max-endpoints-per-slice"]
        } else {
            Vec::new()
        }
    }
}
