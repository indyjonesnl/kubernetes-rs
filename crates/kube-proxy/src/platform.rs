//! Process-level platform setup run before the proxier starts.
//!
//! - `apply_oom_score_adj`: `ProxyServer.Run`
//!   (cmd/kube-proxy/app/server.go:537-542) applies
//!   `Config.Linux.OOMScoreAdj` through `oom.OOMAdjuster.ApplyOOMScoreAdj(0, v)`
//!   (pkg/util/oom/oom_linux.go:50-82): write `/proc/self/oom_score_adj`, retrying
//!   once after 100ms; a failure is only logged (`V(2)`).
//! - `platform_setup`: `ProxyServer.platformSetup`
//!   (cmd/kube-proxy/app/server_linux.go:71-79) calls `setupConntrack` with a
//!   `realConntracker`; a failure is returned (fatal), a read-only `/sys` is
//!   downgraded to a Warning event (here: a warning log).

use std::path::Path;
use std::time::Duration;

use crate::config::KubeProxyConntrackConfiguration;
use crate::conntrack_sysctl::{setup_conntrack, RealConntracker, READ_ONLY_SYSFS_MESSAGE};

/// `applyOOMScoreAdj(0, value)` against `proc_root` (`/proc`), `maxTries = 2`.
pub fn apply_oom_score_adj_at(proc_root: &Path, value: i32) -> std::io::Result<()> {
    let path = proc_root.join("self").join("oom_score_adj");
    let mut last = None;
    for i in 0..2 {
        match std::fs::write(&path, value.to_string()) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::debug!(path = %path.display(), "oom_score_adj file does not exist");
                return Err(e);
            }
            Err(e) => {
                last = Some(e);
                if i == 0 {
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }
    Err(last.expect("two attempts were made"))
}

/// Apply `--oom-score-adj` to this process; failures are logged, not fatal.
/// Linux only (oom_linux.go); a no-op elsewhere (oom_unsupported.go).
pub fn apply_oom_score_adj(value: i32) {
    if !cfg!(target_os = "linux") {
        return;
    }
    if let Err(e) = apply_oom_score_adj_at(Path::new("/proc"), value) {
        tracing::debug!(error = %e, "Failed to apply OOMScore");
    }
}

/// `platformSetup`: tune the conntrack sysctls from the configuration.
/// Linux only (server_linux.go); a no-op elsewhere (server_others.go).
pub fn platform_setup(conntrack: &KubeProxyConntrackConfiguration) -> anyhow::Result<()> {
    if !cfg!(target_os = "linux") {
        let _ = conntrack;
        return Ok(());
    }
    let read_only = setup_conntrack(&RealConntracker::default(), conntrack)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    if read_only {
        tracing::warn!(reason = "readOnlySysFS", "{READ_ONLY_SYSFS_MESSAGE}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_value_to_self_oom_score_adj() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("self")).unwrap();
        apply_oom_score_adj_at(d.path(), -999).unwrap();
        assert_eq!(
            std::fs::read_to_string(d.path().join("self/oom_score_adj")).unwrap(),
            "-999"
        );
    }

    // oom_linux.go:68-72: a missing file is os.ErrNotExist, not retried.
    #[test]
    fn missing_proc_entry_is_not_found() {
        let d = tempfile::tempdir().unwrap();
        let e = apply_oom_score_adj_at(d.path(), 5).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
    }
}
