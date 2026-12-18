//! `cron.ParseStandard` error strings (robfig/cron v3 parser.go), as
//! `validateScheduleFormat` reports them (batch validation.go:833-857).

use kubernetes_rs_validation::robfig_cron::parse_standard_body;

#[test]
fn field_count_must_be_exactly_five() {
    assert_eq!(
        parse_standard_body("not cron").unwrap_err(),
        "expected exactly 5 fields, found 2: [not cron]"
    );
    assert_eq!(
        parse_standard_body("0 * * * * *").unwrap_err(),
        "expected exactly 5 fields, found 6: [0 * * * * *]"
    );
    assert_eq!(parse_standard_body("").unwrap_err(), "empty spec string");
}

#[test]
fn range_errors_match() {
    assert_eq!(
        parse_standard_body("60 * * * *").unwrap_err(),
        "end of range (60) above maximum (59): 60"
    );
    assert_eq!(
        parse_standard_body("5-1 * * * *").unwrap_err(),
        "beginning of range (5) beyond end of range (1): 5-1"
    );
    assert_eq!(
        parse_standard_body("*/0 * * * *").unwrap_err(),
        "step of range should be a positive number: */0"
    );
    assert_eq!(
        parse_standard_body("a * * * *").unwrap_err(),
        "failed to parse int from a: strconv.Atoi: parsing \"a\": invalid syntax"
    );
    assert_eq!(
        parse_standard_body("1-2-3 * * * *").unwrap_err(),
        "too many hyphens: 1-2-3"
    );
}

#[test]
fn valid_specs_and_descriptors() {
    for ok in [
        "*/5 * * * ?",
        "0 0 1 jan mon-fri",
        "1,2,3 4 5 6 0",
        "@hourly",
        "@every 1h30m",
    ] {
        assert!(parse_standard_body(ok).is_ok(), "{ok}");
    }
    assert_eq!(
        parse_standard_body("@nope").unwrap_err(),
        "unrecognized descriptor: @nope"
    );
}

/// Expected strings produced by running the vendored robfig/cron v3
/// `Parser.Parse` (parser.go:95-103) under `recover`, as
/// `ParseCronScheduleWithPanicRecovery` does (pkg/util/parsers/parsers.go:59-69).
#[test]
fn inline_tz_without_space_reports_the_go_runtime_panic() {
    use kubernetes_rs_validation::cronjob::parse_schedule;
    for s in [
        "TZ=UTC",
        "CRON_TZ=Europe/Amsterdam",
        "TZ=",
        "TZ=0",
        "CRON_TZ=",
    ] {
        assert_eq!(
            parse_schedule(s).unwrap_err(),
            "invalid schedule format: runtime error: slice bounds out of range [:-1]",
            "{s}"
        );
    }
}

#[test]
fn inline_tz_with_space_resolves_the_location() {
    use kubernetes_rs_validation::cronjob::parse_schedule;
    for ok in [
        "TZ=UTC * * * * *",
        "TZ= * * * * *",
        "TZ=UTC  * * * * *",
        "TZ=Local * * * * *",
    ] {
        assert!(parse_schedule(ok).is_ok(), "{ok}");
    }
    assert_eq!(
        parse_schedule("TZ=Bad/Zone * * * * *").unwrap_err(),
        "provided bad location Bad/Zone: unknown time zone Bad/Zone"
    );
    assert_eq!(
        parse_schedule("TZ=UTC\t* * * * *").unwrap_err(),
        "provided bad location UTC\t*: unknown time zone UTC\t*"
    );
}
