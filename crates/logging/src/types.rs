//! `logsapi.LoggingConfiguration` and its defaults.
//!
//! Port of `staging/src/k8s.io/component-base/logs/api/v1/types.go`
//! (`LoggingConfiguration`, `VModuleItem`, `FormatOptions`) and
//! `options.go:SetRecommendedLoggingConfiguration`. Only the command-line half
//! is wired today; embedding the struct in `KubeletConfiguration` /
//! `KubeProxyConfiguration` (`logging:`) needs serde support and is tracked
//! separately.

use std::time::Duration;

/// `DefaultLogFormat` (types.go): the traditional klog output format.
pub const DEFAULT_LOG_FORMAT: &str = "text";
/// `JSONLogFormat` (types.go): each log message as a JSON struct.
pub const JSON_LOG_FORMAT: &str = "json";
/// `LogFlushFreqDefault` (options.go).
pub const LOG_FLUSH_FREQ_DEFAULT: Duration = Duration::from_secs(5);

/// `VModuleItem`: a base file name (no extension, no directory) or a glob for
/// one, and the verbosity threshold for the files it matches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VModuleItem {
    pub file_pattern: String,
    pub verbosity: u32,
}

/// `OutputRoutingOptions`: the options both "text" and "json" support.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct OutputRoutingOptions {
    /// `SplitStream`: errors to stderr, everything else to stdout.
    pub split_stream: bool,
    /// `InfoBufferSize.Value()` in bytes; 0 disables buffering.
    pub info_buffer_size: i64,
}

/// `FormatOptions`.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct FormatOptions {
    pub text: OutputRoutingOptions,
    pub json: OutputRoutingOptions,
}

/// `LoggingConfiguration`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoggingConfiguration {
    pub format: String,
    /// `FlushFrequency` as a Go `time.Duration`: signed nanoseconds. The flag
    /// accepts a negative value and `Validate` rejects it, reporting it.
    pub flush_frequency: i64,
    pub verbosity: u32,
    pub vmodule: Vec<VModuleItem>,
    pub options: FormatOptions,
}

impl Default for LoggingConfiguration {
    /// `NewLoggingConfiguration` → `SetRecommendedLoggingConfiguration`
    /// (options.go): format `text`, flush frequency 5s, verbosity 0.
    fn default() -> Self {
        Self {
            format: DEFAULT_LOG_FORMAT.to_string(),
            flush_frequency: i64::try_from(LOG_FLUSH_FREQ_DEFAULT.as_nanos()).unwrap_or(i64::MAX),
            verbosity: 0,
            vmodule: Vec::new(),
            options: FormatOptions::default(),
        }
    }
}
