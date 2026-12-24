//! Port of `component-base/logs/api/v1/options_test.go` (`TestValidation`).

use kubernetes_rs_logging::types::{LoggingConfiguration, VModuleItem};
use kubernetes_rs_logging::validate;
use kubernetes_rs_validation_base::field::Path;

/// A valid configuration to mutate one field of.
fn base() -> LoggingConfiguration {
    LoggingConfiguration::default()
}

fn run(c: &LoggingConfiguration, alpha: bool, beta: bool) -> Vec<String> {
    validate(
        c,
        &|n| match n {
            "LoggingAlphaOptions" => alpha,
            "LoggingBetaOptions" => beta,
            _ => false,
        },
        &Path::new("config"),
    )
    .iter()
    .map(|e| e.to_string())
    .collect()
}

#[test]
fn default_config_is_valid() {
    assert!(run(&LoggingConfiguration::default(), false, true).is_empty());
}

#[test]
fn zero_flush_frequency() {
    let mut c = base();
    c.flush_frequency = 0;
    assert_eq!(
        run(&c, false, true),
        vec!["config.flushFrequency: Invalid value: \"0s\": Must be greater than zero"]
    );
}

#[test]
fn negative_flush_frequency_keeps_its_value() {
    let mut c = base();
    c.flush_frequency = -1_000_000_000;
    assert_eq!(
        run(&c, false, true),
        vec!["config.flushFrequency: Invalid value: \"-1s\": Must be greater than zero"]
    );
}

#[test]
fn unsupported_format() {
    let mut c = base();
    c.format = "xml".into();
    assert_eq!(
        run(&c, false, true),
        vec!["config.format: Invalid value: \"xml\": Unsupported log format"]
    );
}

#[test]
fn json_format_needs_beta_gate() {
    let mut c = base();
    c.format = "json".into();
    assert!(run(&c, false, true).is_empty());
    assert_eq!(
        run(&c, false, false),
        vec![
            "config.format: Forbidden: Log format json is disabled, see LoggingBetaOptions feature"
        ]
    );
}

#[test]
fn verbosity_over_int32() {
    let mut c = base();
    c.verbosity = 1 << 31;
    assert_eq!(
        run(&c, false, true),
        vec!["config.verbosity: Invalid value: 2147483648: Must be <= 2147483647"]
    );
}

#[test]
fn vmodule_only_for_text() {
    let mut c = base();
    c.format = "json".into();
    c.vmodule = vec![VModuleItem {
        file_pattern: "a".into(),
        verbosity: 1,
    }];
    assert_eq!(
        run(&c, false, true),
        vec!["config.vmodule: Forbidden: Only supported for text log format"]
    );
}

#[test]
fn vmodule_items() {
    let mut c = base();
    c.vmodule = vec![
        VModuleItem {
            file_pattern: String::new(),
            verbosity: 1,
        },
        VModuleItem {
            file_pattern: "a=b".into(),
            verbosity: 1,
        },
        VModuleItem {
            file_pattern: "c,d".into(),
            verbosity: 1,
        },
        VModuleItem {
            file_pattern: "ok".into(),
            verbosity: 1 << 31,
        },
    ];
    let errs = run(&c, false, true);
    assert!(
        errs.contains(
            &"config.vmodule[0]: Required value: File pattern must not be empty".to_string()
        ),
        "{errs:?}"
    );
    assert!(errs.contains(&"config.vmodule[1]: Invalid value: \"a=b\": File pattern must not contain equal sign or comma".to_string()), "{errs:?}");
    assert!(errs.contains(&"config.vmodule[2]: Invalid value: \"c,d\": File pattern must not contain equal sign or comma".to_string()), "{errs:?}");
    assert!(
        errs.contains(
            &"config.vmodule[3]: Invalid value: 2147483648: Must be <= 2147483647".to_string()
        ),
        "{errs:?}"
    );
}

#[test]
fn alpha_options_need_alpha_gate() {
    let mut c = base();
    c.options.text.split_stream = true;
    c.options.json.info_buffer_size = 4096.into();
    assert!(run(&c, true, true).is_empty());
    let errs = run(&c, false, true);
    assert_eq!(
        errs,
        vec![
            "config.options.text.splitStream: Forbidden: Feature LoggingAlphaOptions is disabled",
            "config.options.json.infoBufferSize: Forbidden: Feature LoggingAlphaOptions is disabled",
        ]
    );
}
