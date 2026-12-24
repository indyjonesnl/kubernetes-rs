//! Port of `component-base/logs/api/v1/pflags_test.go` (vmodule/verbosity
//! parsing) plus the clap surface.

use clap::Parser;
use kubernetes_rs_logging::flags::parse_vmodule;
use kubernetes_rs_logging::{LoggingArgs, VModuleItem};

#[derive(Parser, Debug)]
struct Cli {
    #[command(flatten)]
    logging: LoggingArgs,
}

fn parse(args: &[&str]) -> Result<LoggingArgs, clap::Error> {
    let mut v = vec!["bin"];
    v.extend_from_slice(args);
    Cli::try_parse_from(v).map(|c| c.logging)
}

#[test]
fn defaults_match_upstream() {
    let a = parse(&[]).unwrap();
    assert!(a.is_default());
    let c = a.to_config();
    assert_eq!(c.format, "text");
    assert_eq!(c.flush_frequency, 5_000_000_000);
    assert_eq!(c.verbosity, 0);
    assert!(c.vmodule.is_empty());
}

#[test]
fn verbosity_short_and_long() {
    assert_eq!(parse(&["-v", "3"]).unwrap().v, 3);
    assert_eq!(parse(&["-v=4"]).unwrap().v, 4);
    assert_eq!(parse(&["--v=2"]).unwrap().v, 2);
    assert_eq!(parse(&["--v", "7"]).unwrap().v, 7);
}

#[test]
fn verbosity_rejects_non_uint31() {
    let e = parse(&["--v=-1"]).unwrap_err().to_string();
    assert!(e.contains("invalid"), "{e}");
    let e = parse(&["--v=2147483648"]).unwrap_err().to_string();
    assert!(e.contains("value out of range"), "{e}");
    let e = parse(&["--v=abc"]).unwrap_err().to_string();
    assert!(e.contains("invalid syntax"), "{e}");
}

#[test]
fn vmodule_parses_pattern_n_list() {
    let items = parse_vmodule("a=1,b*=3").unwrap();
    assert_eq!(
        items,
        vec![
            VModuleItem {
                file_pattern: "a".into(),
                verbosity: 1
            },
            VModuleItem {
                file_pattern: "b*".into(),
                verbosity: 3
            },
        ]
    );
}

#[test]
fn vmodule_ignores_empty_entries() {
    assert_eq!(parse_vmodule("a=1,").unwrap().len(), 1);
    assert_eq!(parse_vmodule(",,").unwrap().len(), 0);
    assert_eq!(parse_vmodule("").unwrap().len(), 0);
}

#[test]
fn vmodule_errors_match_upstream_text() {
    for bad in ["a", "a=", "=1", "a=1=2"] {
        assert_eq!(
            parse_vmodule(bad).unwrap_err(),
            format!("{bad:?} does not have the pattern=N format")
        );
    }
    let e = parse_vmodule("a=x").unwrap_err();
    assert!(e.starts_with("parsing verbosity in \"a=x\": "), "{e}");
}

#[test]
fn vmodule_flag_accumulates() {
    let a = parse(&["--vmodule=a=1", "--vmodule=b=2"]).unwrap();
    assert_eq!(a.to_config().vmodule.len(), 2);
}

#[test]
fn flush_frequency_uses_go_duration_syntax() {
    assert_eq!(
        parse(&["--log-flush-frequency=1m30s"])
            .unwrap()
            .log_flush_frequency,
        90_000_000_000
    );
    // A negative value parses; Validate reports it.
    assert_eq!(
        parse(&["--log-flush-frequency=-1s"])
            .unwrap()
            .log_flush_frequency,
        -1_000_000_000
    );
    assert!(parse(&["--log-flush-frequency=soon"]).is_err());
}

#[test]
fn info_buffer_size_is_a_quantity() {
    let a = parse(&[
        "--log-text-info-buffer-size=2Ki",
        "--log-json-info-buffer-size=1M",
    ])
    .unwrap();
    assert_eq!(a.log_text_info_buffer_size.value(), 2048);
    assert_eq!(a.log_json_info_buffer_size.value(), 1_000_000);
}

#[test]
fn split_stream_flags_take_optional_bool() {
    assert!(
        parse(&["--log-text-split-stream"])
            .unwrap()
            .log_text_split_stream
    );
    assert!(
        !parse(&["--log-json-split-stream=false"])
            .unwrap()
            .log_json_split_stream
    );
}

#[test]
fn any_changed_flag_is_not_default() {
    assert!(!parse(&["-v", "1"]).unwrap().is_default());
    assert!(!parse(&["--logging-format=json"]).unwrap().is_default());
}
