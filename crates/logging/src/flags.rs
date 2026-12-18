//! The logging command-line flags.
//!
//! Port of `component-base/logs/api/v1/options.go:addFlags` (the flag names,
//! defaults and help text) and `pflags.go` (`VerbosityLevelPflag`,
//! `VModuleConfigurationPflag`, whose `Set` mirrors klog's `vmodule` parser:
//! `klog.go:287-313`).

use std::time::Duration;

use clap::Args;
use kubernetes_rs_types::quantity::Quantity;

use crate::types::{LoggingConfiguration, VModuleItem, DEFAULT_LOG_FORMAT, LOG_FLUSH_FREQ_DEFAULT};

/// `logsapi.AddFlags` as a clap argument group; flatten it into a binary's
/// `Args` with `#[command(flatten)]`.
#[derive(Args, Debug, Clone)]
pub struct LoggingArgs {
    /// Sets the log format. Permitted formats: "json" (gated by LoggingBetaOptions), "text".
    #[arg(long = "logging-format", default_value = DEFAULT_LOG_FORMAT)]
    pub logging_format: String,

    /// Maximum number of seconds between log flushes
    #[arg(
        long = "log-flush-frequency",
        default_value = "5s",
        value_parser = parse_flush_frequency,
        value_name = "duration"
    )]
    pub log_flush_frequency: i64,

    /// number for the log level verbosity
    #[arg(
        short = 'v',
        long = "v",
        default_value_t = 0,
        value_parser = parse_verbosity,
        value_name = "Level"
    )]
    pub v: u32,

    /// comma-separated list of pattern=N settings for file-filtered logging (only works for text log format)
    #[arg(
        long = "vmodule",
        value_parser = parse_vmodule,
        value_name = "pattern=N,...",
        action = clap::ArgAction::Append
    )]
    pub vmodule: Vec<Vec<VModuleItem>>,

    /// [Alpha] In text format, write error messages to stderr and info messages to stdout. The default is to write a single stream to stdout. Enable the LoggingAlphaOptions feature gate to use this.
    #[arg(
        long = "log-text-split-stream",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value = "false"
    )]
    pub log_text_split_stream: bool,

    /// [Alpha] In text format with split output streams, the info messages can be buffered for a while to increase performance. The default value of zero bytes disables buffering. The size can be specified as number of bytes (512), multiples of 1000 (1K), multiples of 1024 (2Ki), or powers of those (3M, 4G, 5Mi, 6Gi). Enable the LoggingAlphaOptions feature gate to use this.
    #[arg(
        long = "log-text-info-buffer-size",
        default_value = "0",
        value_parser = parse_info_buffer_size,
        value_name = "quantity"
    )]
    pub log_text_info_buffer_size: i64,

    /// [Alpha] In JSON format, write error messages to stderr and info messages to stdout. The default is to write a single stream to stdout. Enable the LoggingAlphaOptions feature gate to use this.
    #[arg(
        long = "log-json-split-stream",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value = "false"
    )]
    pub log_json_split_stream: bool,

    /// [Alpha] In JSON format with split output streams, the info messages can be buffered for a while to increase performance. The default value of zero bytes disables buffering. The size can be specified as number of bytes (512), multiples of 1000 (1K), multiples of 1024 (2Ki), or powers of those (3M, 4G, 5Mi, 6Gi). Enable the LoggingAlphaOptions feature gate to use this.
    #[arg(
        long = "log-json-info-buffer-size",
        default_value = "0",
        value_parser = parse_info_buffer_size,
        value_name = "quantity"
    )]
    pub log_json_info_buffer_size: i64,
}

impl LoggingArgs {
    /// The `LoggingConfiguration` the flags bind to in upstream's `addFlags`.
    pub fn to_config(&self) -> LoggingConfiguration {
        let mut c = LoggingConfiguration {
            format: self.logging_format.clone(),
            flush_frequency: self.log_flush_frequency,
            verbosity: self.v,
            vmodule: self.vmodule.iter().flatten().cloned().collect(),
            ..LoggingConfiguration::default()
        };
        c.options.text.split_stream = self.log_text_split_stream;
        c.options.text.info_buffer_size = self.log_text_info_buffer_size;
        c.options.json.split_stream = self.log_json_split_stream;
        c.options.json.info_buffer_size = self.log_json_info_buffer_size;
        c
    }

    /// True when no logging flag was changed from its default, so a binary can
    /// keep its pre-existing `--log-level` behaviour untouched.
    pub fn is_default(&self) -> bool {
        self.to_config() == LoggingConfiguration::default()
    }
}

/// `--log-flush-frequency` is a `DurationVar`: Go `time.ParseDuration` syntax.
/// The flag keeps the signed value (`time.Duration` is an int64): a negative
/// frequency parses and is rejected by `Validate`, which reports it.
fn parse_flush_frequency(s: &str) -> Result<i64, String> {
    kubernetes_rs_common::go_duration::parse_go_duration(s)
}

/// `verbosityLevelPflag.Set`: `strconv.ParseUint(value, 10, 31)`, limited to
/// int32 for compatibility with klog.
fn parse_verbosity(s: &str) -> Result<u32, String> {
    parse_uint31(s)
}

fn parse_uint31(s: &str) -> Result<u32, String> {
    let v: u64 = s
        .parse()
        .map_err(|_| format!("strconv.ParseUint: parsing {s:?}: invalid syntax"))?;
    if v >= 1 << 31 {
        return Err(format!(
            "strconv.ParseUint: parsing {s:?}: value out of range"
        ));
    }
    Ok(v as u32)
}

/// `vmoduleConfigurationPFlag.Set`: a comma-separated list of `pattern=N`.
pub fn parse_vmodule(value: &str) -> Result<Vec<VModuleItem>, String> {
    let mut items = Vec::new();
    for pat in value.split(',') {
        if pat.is_empty() {
            // Empty strings such as from a trailing comma can be ignored.
            continue;
        }
        let pat_lev: Vec<&str> = pat.split('=').collect();
        if pat_lev.len() != 2 || pat_lev[0].is_empty() || pat_lev[1].is_empty() {
            return Err(format!("{pat:?} does not have the pattern=N format"));
        }
        let v =
            parse_uint31(pat_lev[1]).map_err(|e| format!("parsing verbosity in {pat:?}: {e}"))?;
        items.push(VModuleItem {
            file_pattern: pat_lev[0].to_string(),
            verbosity: v,
        });
    }
    Ok(items)
}

/// `QuantityValue.Set` + `Value()`: a resource quantity rounded up to a whole
/// number of bytes.
fn parse_info_buffer_size(s: &str) -> Result<i64, String> {
    let q = Quantity::parse(s).map_err(|e| e.to_string())?;
    Ok(i64::try_from(q.value()).unwrap_or(i64::MAX))
}

/// Re-exported for tests and callers that build a default frequency.
pub const DEFAULT_FLUSH_FREQUENCY: Duration = LOG_FLUSH_FREQ_DEFAULT;
