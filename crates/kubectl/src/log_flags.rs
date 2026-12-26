//! klog's `-vmodule`, which kubectl has on its root command next to `-v`
//! (`component-base/logs/klogflags.Init`): a verbosity per source file.

use kubernetes_rs_logging::{apply::vmodule_verbosity, VModuleItem};

const SYNTAX_ERROR: &str = "syntax error: expect comma-separated list of filename=N";

/// One `--vmodule` value, as `moduleSpec` keeps it.
#[derive(Clone, Debug, Default)]
pub struct VModule(Vec<VModuleItem>);

impl VModule {
    /// The level `V()` is enabled at in the Go file `file` (no `.go`): the
    /// global `-v`, or the first matching pattern when that is higher
    /// (`loggingT.setV`, klog.go).
    pub fn verbosity(&self, global: i32, file: &str) -> i32 {
        vmodule_verbosity(&self.0, file)
            .and_then(|v| i32::try_from(v).ok())
            .map_or(global, |v| v.max(global))
    }
}

/// `parseModuleSpec` (klog.go). It is not `parse_vmodule` of the logging
/// flags, whose errors are those of the components' `LoggingConfiguration`.
pub fn parse_vmodule(value: &str) -> Result<VModule, String> {
    let mut filter = Vec::new();
    for pat in value.split(',').filter(|pat| !pat.is_empty()) {
        let (pattern, level) = pat
            .split_once('=')
            .filter(|(p, l)| !p.is_empty() && !l.is_empty() && !l.contains('='))
            .ok_or(SYNTAX_ERROR)?;
        let level: i32 = level.parse().map_err(|_| SYNTAX_ERROR)?;
        let verbosity = u32::try_from(level).map_err(|_| "negative value for vmodule level")?;
        // "Ignore. It's harmless but no point in paying the overhead."
        if verbosity != 0 {
            filter.push(VModuleItem {
                file_pattern: pattern.to_string(),
                verbosity,
            });
        }
    }
    Ok(VModule(filter))
}
