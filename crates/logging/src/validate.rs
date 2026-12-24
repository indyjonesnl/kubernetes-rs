//! `logsapi.Validate`.
//!
//! Port of `component-base/logs/api/v1/options.go:Validate`,
//! `validateFormatOptions`, `validateTextOptions`, `validateJSONOptions`.
//!
//! Not ported: the "Non-default format doesn't honor flag" loop over
//! `unsupportedLoggingFlags`. It inspects klog's own global flag set (the only
//! klog flags left in Kubernetes components are `-v` and `-vmodule`, and `-v`
//! is supported by every format). This process has no klog flag set, so the
//! check can never fire; `vmodule` with a non-text format is rejected by the
//! explicit "Only supported for text log format" rule below, as upstream does.

use kubernetes_rs_validation_base::field::{Error, ErrorList, Path};

use crate::types::{LoggingConfiguration, DEFAULT_LOG_FORMAT, JSON_LOG_FORMAT};

/// `LoggingAlphaOptions` (kube_features.go): guards the split-stream and
/// info-buffer options. Never graduates; default off.
pub const LOGGING_ALPHA_OPTIONS: &str = "LoggingAlphaOptions";
/// `LoggingBetaOptions` (kube_features.go): guards the "json" format. Default on.
pub const LOGGING_BETA_OPTIONS: &str = "LoggingBetaOptions";

/// `math.MaxInt32`: klog only accepts verbosity values that fit an int32.
const MAX_INT32: u64 = i32::MAX as u64;

/// `Validate(c, featureGate, fldPath)`. `gate_enabled` answers
/// `featureGate.Enabled(name)` for the two logging gates.
pub fn validate(
    c: &LoggingConfiguration,
    gate_enabled: &dyn Fn(&str) -> bool,
    fld_path: &Path,
) -> ErrorList {
    let mut errs = ErrorList::new();
    if c.flush_frequency <= 0 {
        errs.push(Error::invalid(
            &fld_path.child("flushFrequency"),
            kubernetes_rs_common::go_duration::format_go_duration(c.flush_frequency),
            "Must be greater than zero",
        ));
    }

    // logRegistry.get(c.Format): "text" is always registered, "json" is the
    // optional format every Kubernetes binary registers
    // (component-base/logs/json/register), behind LoggingBetaOptions.
    match c.format.as_str() {
        DEFAULT_LOG_FORMAT => {}
        JSON_LOG_FORMAT => {
            if !gate_enabled(LOGGING_BETA_OPTIONS) {
                errs.push(Error::forbidden(
                    &fld_path.child("format"),
                    format!(
                        "Log format {} is disabled, see {} feature",
                        c.format, LOGGING_BETA_OPTIONS
                    ),
                ));
            }
        }
        _ => errs.push(Error::invalid(
            &fld_path.child("format"),
            c.format.as_str(),
            "Unsupported log format",
        )),
    }

    // The type in upstream's struct is uint32, but klog only accepts positive int32.
    if u64::from(c.verbosity) > MAX_INT32 {
        errs.push(Error::invalid(
            &fld_path.child("verbosity"),
            i64::from(c.verbosity),
            format!("Must be <= {MAX_INT32}"),
        ));
    }
    let vmodule_path = fld_path.child("vmodule");
    if !c.vmodule.is_empty() && !c.format.is_empty() && c.format != DEFAULT_LOG_FORMAT {
        errs.push(Error::forbidden(
            &vmodule_path,
            "Only supported for text log format",
        ));
    }
    for (i, item) in c.vmodule.iter().enumerate() {
        if item.file_pattern.is_empty() {
            errs.push(Error::required(
                &vmodule_path.index(i),
                "File pattern must not be empty",
            ));
        }
        if item.file_pattern.contains(['=', ',']) {
            errs.push(Error::invalid(
                &vmodule_path.index(i),
                item.file_pattern.as_str(),
                "File pattern must not contain equal sign or comma",
            ));
        }
        if u64::from(item.verbosity) > MAX_INT32 {
            errs.push(Error::invalid(
                &vmodule_path.index(i),
                i64::from(item.verbosity),
                format!("Must be <= {MAX_INT32}"),
            ));
        }
    }

    let options = fld_path.child("options");
    for (name, o) in [("text", &c.options.text), ("json", &c.options.json)] {
        let p = options.child(name);
        if o.split_stream && !gate_enabled(LOGGING_ALPHA_OPTIONS) {
            errs.push(Error::forbidden(
                &p.child("splitStream"),
                format!("Feature {LOGGING_ALPHA_OPTIONS} is disabled"),
            ));
        }
        if o.info_buffer_size.value() != 0 && !gate_enabled(LOGGING_ALPHA_OPTIONS) {
            errs.push(Error::forbidden(
                &p.child("infoBufferSize"),
                format!("Feature {LOGGING_ALPHA_OPTIONS} is disabled"),
            ));
        }
    }
    errs
}
