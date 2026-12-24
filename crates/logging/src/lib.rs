//! The upstream component-base logging flags for every kubernetes-rs binary.
//!
//! Port of `k8s.io/component-base/logs` (`logs.go:AddFlags`,
//! `api/v1/{types,options,pflags}.go`): `-v/--v`, `--vmodule`,
//! `--logging-format`, `--log-flush-frequency` and the alpha
//! `--log-{text,json}-{split-stream,info-buffer-size}` options, their
//! `LoggingConfiguration` validation, and the application of the result to the
//! process's tracing subscriber.
//!
//! Rust-specific (no upstream equivalent): klog verbosity levels map onto
//! tracing levels, see [`apply::level_for_verbosity`].

pub mod apply;
pub mod filepath_match;
pub mod flags;
pub mod types;
pub mod validate;
pub mod verflag;

pub use apply::{
    apply, apply_with_options, flush_and_exit, flush_logs, init_from_flags, LogFlush,
    LoggingOptions, EXIT_FLUSH_TIMEOUT,
};
pub use flags::LoggingArgs;
pub use types::{InfoBufferSize, LoggingConfiguration, VModuleItem};
pub use validate::validate;
pub use verflag::{VersionArgs, VersionValue};
