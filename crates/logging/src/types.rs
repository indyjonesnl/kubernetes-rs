//! `logsapi.LoggingConfiguration` and its defaults.
//!
//! Port of `staging/src/k8s.io/component-base/logs/api/v1/types.go`
//! (`LoggingConfiguration`, `VModuleItem`, `FormatOptions`) and
//! `options.go:SetRecommendedLoggingConfiguration`. The serde form is the
//! component config files' `logging:` block; `KubeletConfiguration` does not
//! embed it yet.

use std::time::Duration;

use kubernetes_rs_common::go_duration::{format_go_duration, parse_go_duration};
use kubernetes_rs_types::quantity::{Format, Quantity};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// `DefaultLogFormat` (types.go): the traditional klog output format.
pub const DEFAULT_LOG_FORMAT: &str = "text";
/// `JSONLogFormat` (types.go): each log message as a JSON struct.
pub const JSON_LOG_FORMAT: &str = "json";
/// `LogFlushFreqDefault` (options.go).
pub const LOG_FLUSH_FREQ_DEFAULT: Duration = Duration::from_secs(5);

/// `VModuleItem`: a base file name (no extension, no directory) or a glob for
/// one, and the verbosity threshold for the files it matches.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct VModuleItem {
    pub file_pattern: String,
    pub verbosity: u32,
}

/// `resource.QuantityValue`: a byte count that keeps the unit it was written
/// in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InfoBufferSize(Quantity);

impl InfoBufferSize {
    /// `QuantityValue.Set`.
    pub fn parse(s: &str) -> Result<Self, String> {
        Quantity::parse(s).map(Self).map_err(|e| e.to_string())
    }

    /// `Quantity.Value()`: the size in bytes, rounded up.
    pub fn value(&self) -> i64 {
        i64::try_from(self.0.value()).unwrap_or(i64::MAX)
    }
}

impl From<i64> for InfoBufferSize {
    fn from(bytes: i64) -> Self {
        Self(Quantity::from_value(bytes, Format::DecimalSI))
    }
}

impl Default for InfoBufferSize {
    fn default() -> Self {
        Self::from(0)
    }
}

impl Serialize for InfoBufferSize {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0.canonical_string())
    }
}

/// `Quantity.UnmarshalJSON` takes a string, a number or `null`.
impl<'de> Deserialize<'de> for InfoBufferSize {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum StringOrNumber {
            Text(String),
            Integer(i64),
            Float(f64),
        }
        match Option::<StringOrNumber>::deserialize(d)? {
            None => Ok(Self::default()),
            Some(StringOrNumber::Integer(n)) => Ok(Self::from(n)),
            // Upstream hands a number's text to `ParseQuantity`.
            Some(StringOrNumber::Float(n)) => {
                Self::parse(&n.to_string()).map_err(serde::de::Error::custom)
            }
            Some(StringOrNumber::Text(t)) => Self::parse(&t).map_err(serde::de::Error::custom),
        }
    }
}

/// `OutputRoutingOptions`: the options both "text" and "json" support.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct OutputRoutingOptions {
    /// `SplitStream`: errors to stderr, everything else to stdout.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub split_stream: bool,
    /// Size of the info stream's buffer; 0 disables buffering.
    pub info_buffer_size: InfoBufferSize,
}

/// `FormatOptions`.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FormatOptions {
    pub text: OutputRoutingOptions,
    pub json: OutputRoutingOptions,
}

/// `LoggingConfiguration`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "Wire", into = "Wire")]
pub struct LoggingConfiguration {
    pub format: String,
    /// `FlushFrequency` as a Go `time.Duration`: signed nanoseconds. The flag
    /// accepts a negative value and `Validate` rejects it, reporting it.
    pub flush_frequency: i64,
    /// `TimeOrMetaDuration.SerializeAsString`: write `flushFrequency` back in
    /// the form it was read in.
    pub flush_frequency_as_string: bool,
    pub verbosity: u32,
    pub vmodule: Vec<VModuleItem>,
    pub options: FormatOptions,
}

impl Default for LoggingConfiguration {
    /// `NewLoggingConfiguration` → `SetRecommendedLoggingConfiguration`
    /// (options.go): format `text`, flush frequency 5s, verbosity 0.
    fn default() -> Self {
        let mut c = Self::from(Wire::default());
        c.set_recommended();
        c
    }
}

impl LoggingConfiguration {
    /// `SetRecommendedLoggingConfiguration` (options.go:390-400): fill the
    /// unset format and flush frequency. A defaulted frequency is written back
    /// as a string.
    pub fn set_recommended(&mut self) {
        if self.format.is_empty() {
            self.format = DEFAULT_LOG_FORMAT.to_string();
        }
        if self.flush_frequency == 0 {
            self.flush_frequency =
                i64::try_from(LOG_FLUSH_FREQ_DEFAULT.as_nanos()).unwrap_or(i64::MAX);
            self.flush_frequency_as_string = true;
        }
    }
}

/// The JSON form. Every field also takes `null`, as `encoding/json` does.
#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Wire {
    #[serde(skip_serializing_if = "is_unset")]
    format: Option<String>,
    flush_frequency: Option<TimeOrMetaDuration>,
    verbosity: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    vmodule: Option<Vec<VModuleItem>>,
    options: Option<FormatOptions>,
}

fn is_unset(format: &Option<String>) -> bool {
    format.as_deref().is_none_or(str::is_empty)
}

impl From<Wire> for LoggingConfiguration {
    fn from(w: Wire) -> Self {
        let (flush_frequency, flush_frequency_as_string) = match w.flush_frequency {
            Some(TimeOrMetaDuration::Text(d)) => (d.0, true),
            Some(TimeOrMetaDuration::Nanos(n)) => (n, false),
            None => (0, false),
        };
        Self {
            format: w.format.unwrap_or_default(),
            flush_frequency,
            flush_frequency_as_string,
            verbosity: w.verbosity.unwrap_or_default(),
            vmodule: w.vmodule.unwrap_or_default(),
            options: w.options.unwrap_or_default(),
        }
    }
}

impl From<LoggingConfiguration> for Wire {
    fn from(c: LoggingConfiguration) -> Self {
        let flush_frequency = if c.flush_frequency_as_string {
            TimeOrMetaDuration::Text(DurationText(c.flush_frequency))
        } else {
            TimeOrMetaDuration::Nanos(c.flush_frequency)
        };
        Self {
            format: Some(c.format),
            flush_frequency: Some(flush_frequency),
            verbosity: Some(c.verbosity),
            vmodule: (!c.vmodule.is_empty()).then_some(c.vmodule),
            options: Some(c.options),
        }
    }
}

/// `TimeOrMetaDuration` (types.go:64-90): a duration string, or an integer
/// number of nanoseconds.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum TimeOrMetaDuration {
    Nanos(i64),
    Text(DurationText),
}

struct DurationText(i64);

impl Serialize for DurationText {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format_go_duration(self.0))
    }
}

impl<'de> Deserialize<'de> for DurationText {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        parse_go_duration(&String::deserialize(d)?)
            .map(DurationText)
            .map_err(serde::de::Error::custom)
    }
}
