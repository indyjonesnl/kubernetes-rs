//! `ValidatePodLogOptions`, shared by the api-server
//! (`pkg/apis/core/validation/validation.go`) and the kubelet's
//! `/containerLogs` (`pkg/apis/core/v1/validation/validation.go`).

use crate::field::{Error, ErrorList, Path};

/// The `PodLogOptions` fields `ValidatePodLogOptions` reads.
pub struct LogSelection<'a> {
    pub tail_lines: Option<i64>,
    pub limit_bytes: Option<i64>,
    pub since_seconds: Option<i64>,
    /// Whether `sinceTime` is set.
    pub since_time: bool,
    pub stream: Option<&'a str>,
}

/// `allow_stream_selection` makes `stream` required, and forbidden otherwise.
pub fn validate(opts: &LogSelection<'_>, allow_stream_selection: bool) -> ErrorList {
    const LOG_STREAM_ALL: &str = "All";
    const LOG_STREAM_STDERR: &str = "Stderr";
    const LOG_STREAM_STDOUT: &str = "Stdout";
    let mut errs = ErrorList::new();
    if let Some(n) = opts.tail_lines.filter(|n| *n < 0) {
        // isNegativeErrorMsg
        errs.push(Error::invalid(
            &Path::new("tailLines"),
            n,
            "must be greater than or equal to 0",
        ));
    }
    if let Some(n) = opts.limit_bytes.filter(|n| *n < 1) {
        errs.push(Error::invalid(
            &Path::new("limitBytes"),
            n,
            "must be greater than 0",
        ));
    }
    match (opts.since_seconds, opts.since_time.then_some(())) {
        (Some(_), Some(_)) => errs.push(Error::forbidden(
            &Path::new(""),
            "at most one of `sinceTime` or `sinceSeconds` may be specified",
        )),
        (Some(n), None) if n < 1 => errs.push(Error::invalid(
            &Path::new("sinceSeconds"),
            n,
            "must be greater than 0",
        )),
        _ => {}
    }
    if allow_stream_selection {
        match opts.stream {
            None => errs.push(Error::required(&Path::new("stream"), "must be specified")),
            Some(s) => {
                let valid = [LOG_STREAM_ALL, LOG_STREAM_STDERR, LOG_STREAM_STDOUT];
                if !valid.contains(&s) {
                    errs.push(Error::not_supported(
                        &Path::new("stream"),
                        s.to_string(),
                        &valid,
                    ));
                }
                if s != LOG_STREAM_ALL && opts.tail_lines.is_some() {
                    errs.push(Error::forbidden(
                        &Path::new(""),
                        "`tailLines` and specific `stream` are mutually exclusive for now",
                    ));
                }
            }
        }
    } else if opts.stream.is_some() {
        errs.push(Error::forbidden(
            &Path::new("stream"),
            "may not be specified",
        ));
    }
    errs
}
