//! The `--version` flag of every server binary.
//!
//! Port of `component-base/version/verflag/verflag.go`.

use clap::Args;
use kubernetes_rs_common::compatibility::{base_version_get, set_dynamic_version, VersionInfo};

/// `programName`.
const PROGRAM_NAME: &str = "Kubernetes";

/// `versionValue`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum VersionValue {
    #[default]
    False,
    True,
    Raw,
    /// `--version=vX.Y.Z`: sets the reported version and does not quit.
    Dynamic(String),
}

/// `versionValue.Set`, with `strconv.ParseBool`'s spellings.
fn parse_version_value(s: &str) -> Result<VersionValue, String> {
    if s == "raw" {
        return Ok(VersionValue::Raw);
    }
    if s.starts_with('v') {
        set_dynamic_version(s)?;
        return Ok(VersionValue::Dynamic(s.to_string()));
    }
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(VersionValue::True),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(VersionValue::False),
        _ => Err(format!("strconv.ParseBool: parsing {s:?}: invalid syntax")),
    }
}

/// `verflag.AddFlags` as a clap argument group.
#[derive(Args, Debug, Clone)]
pub struct VersionArgs {
    /// --version, --version=raw prints version information and quits; --version=vX.Y.Z... sets the reported version
    #[arg(
        long = "version",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value = "false",
        value_parser = parse_version_value,
        value_name = "version"
    )]
    pub version: VersionValue,
}

/// Go's `%#v` of `version.Info`.
fn go_syntax(i: &VersionInfo) -> String {
    format!(
        "version.Info{{Major:{:?}, Minor:{:?}, EmulationMajor:{:?}, EmulationMinor:{:?}, \
         MinCompatibilityMajor:{:?}, MinCompatibilityMinor:{:?}, GitVersion:{:?}, \
         GitCommit:{:?}, GitTreeState:{:?}, BuildDate:{:?}, GoVersion:{:?}, \
         Compiler:{:?}, Platform:{:?}}}",
        i.major,
        i.minor,
        i.emulation_major,
        i.emulation_minor,
        i.min_compatibility_major,
        i.min_compatibility_minor,
        i.git_version,
        i.git_commit,
        i.git_tree_state,
        i.build_date,
        i.go_version,
        i.compiler,
        i.platform,
    )
}

impl VersionArgs {
    /// What `--version` / `--version=raw` print; `None` when the binary goes on.
    pub fn output(&self) -> Option<String> {
        let info = base_version_get();
        match self.version {
            VersionValue::Raw => Some(go_syntax(&info)),
            VersionValue::True => Some(format!("{PROGRAM_NAME} {}", info.git_version)),
            VersionValue::False | VersionValue::Dynamic(_) => None,
        }
    }

    /// `PrintAndExitIfRequested`.
    pub fn print_and_exit_if_requested(&self) {
        if let Some(out) = self.output() {
            println!("{out}");
            std::process::exit(0);
        }
    }
}
