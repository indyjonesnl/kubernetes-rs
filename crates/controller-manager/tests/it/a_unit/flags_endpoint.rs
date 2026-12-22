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
    assert_eq!(
        f.given(),
        vec![
            "--endpoint-updates-batch-period",
            "--max-endpoints-per-slice"
        ]
    );
    assert!(f.validate().is_empty());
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
    // The mirroring period is honoured, so it is not reported as ignored.
    assert_eq!(f.given().len(), 2);
    assert!(f.mirroring_options().batch_period.is_zero());
}
