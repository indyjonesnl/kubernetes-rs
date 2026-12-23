//! Cases for the endpoint-family flag group (options_test.go:1094-1171).

use clap::Parser;
use kubernetes_rs_controller_manager::flags_endpoint::EndpointFlags;

#[derive(Parser)]
struct Wrap {
    #[command(flatten)]
    f: EndpointFlags,
}

fn parse(a: &[&str]) -> EndpointFlags {
    let mut v = vec!["cm"];
    v.extend(a);
    Wrap::try_parse_from(v).unwrap().f
}

#[test]
fn defaults_validate() {
    let f = parse(&[]);
    assert_eq!(f, EndpointFlags::default());
    assert!(f.validate().is_empty());
    assert!(f.given().is_empty());
}

// options_test.go:1094-1171 expectedErrorSubString cases.
#[test]
fn bounds_match_upstream_messages() {
    let cases: &[(&str, &str)] = &[
        (
            "--concurrent-service-endpoint-syncs=0",
            "concurrent-service-endpoint-syncs must not be less than 1",
        ),
        (
            "--concurrent-service-endpoint-syncs=51",
            "concurrent-service-endpoint-syncs must not be more than 50",
        ),
        (
            "--max-endpoints-per-slice=0",
            "max-endpoints-per-slice must not be less than 1",
        ),
        (
            "--max-endpoints-per-slice=1001",
            "max-endpoints-per-slice must not be more than 1000",
        ),
        (
            "--mirroring-concurrent-service-endpoint-syncs=0",
            "mirroring-concurrent-service-endpoint-syncs must not be less than 1",
        ),
        (
            "--mirroring-concurrent-service-endpoint-syncs=51",
            "mirroring-concurrent-service-endpoint-syncs must not be more than 50",
        ),
        (
            "--mirroring-max-endpoints-per-subset=0",
            "mirroring-max-endpoints-per-subset must not be less than 1",
        ),
        (
            "--mirroring-max-endpoints-per-subset=1001",
            "mirroring-max-endpoints-per-subset must not be more than 1000",
        ),
    ];
    for (arg, want) in cases {
        let errs = parse(&[arg]).validate();
        assert!(errs.iter().any(|e| e.contains(want)), "{arg}: {errs:?}");
    }
}

#[test]
fn non_default_values_are_reported() {
    let f = parse(&[
        "--endpoint-updates-batch-period=500ms",
        "--max-endpoints-per-slice=50",
    ]);
    assert_eq!(f.given(), vec!["--max-endpoints-per-slice"]);
    assert!(f.validate().is_empty());
}

// ApplyTo (options/endpointcontroller.go, endpointslicecontroller.go).
#[test]
fn values_reach_the_controller_options() {
    let f = parse(&[
        "--concurrent-endpoint-syncs=7",
        "--endpoint-updates-batch-period=500ms",
        "--concurrent-service-endpoint-syncs=9",
        "--endpointslice-updates-batch-period=2s",
    ]);
    let endpoints = f.endpoints_options();
    assert_eq!(endpoints.concurrent_syncs, 7);
    assert_eq!(endpoints.batch_period.as_millis(), 500);
    let slices = f.endpointslice_options();
    assert_eq!(slices.concurrent_syncs, 9);
    assert_eq!(slices.batch_period.as_secs(), 2);
    assert!(f.given().is_empty());
}

// EndpointControllerOptions.Validate() accepts any worker count; Run's
// `for i := 0; i < workers; i++` starts none for zero or less.
#[test]
fn non_positive_endpoint_syncs_start_no_workers() {
    for flag in [
        "--concurrent-endpoint-syncs=0",
        "--concurrent-endpoint-syncs=-1",
    ] {
        let f = parse(&[flag]);
        assert!(f.validate().is_empty());
        assert_eq!(f.endpoints_options().concurrent_syncs, 0);
    }
}

// pflag DurationVar uses time.ParseDuration, which accepts negatives; none of the
// three upstream Validate() funcs reject them (endpoint*controller.go).
#[test]
fn negative_batch_periods_accepted() {
    let f = parse(&[
        "--endpoint-updates-batch-period=-1s",
        "--endpointslice-updates-batch-period",
        "-500ms",
        "--mirroring-endpointslice-updates-batch-period=-1m",
    ]);
    assert_eq!(f.endpoint_updates_batch_period, -1_000_000_000);
    assert_eq!(f.endpointslice_updates_batch_period, -500_000_000);
    assert_eq!(
        f.mirroring_endpointslice_updates_batch_period,
        -60_000_000_000
    );
    assert!(f.validate().is_empty());
    // The periods are honoured, so none is reported as ignored.
    assert!(f.given().is_empty());
    assert!(f.endpoints_options().batch_period.is_zero());
    assert!(f.endpointslice_options().batch_period.is_zero());
    assert!(f.mirroring_options().batch_period.is_zero());
}
