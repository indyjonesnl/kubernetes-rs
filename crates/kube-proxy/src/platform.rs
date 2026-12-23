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
//!   downgraded to a Warning event on the Node ([`record_read_only_sysfs`]).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_storage::Storage;
use tokio::task::JoinHandle;

use crate::config::KubeProxyConntrackConfiguration;
use crate::conntrack_sysctl::{
    setup_conntrack, ConntrackError, RealConntracker, READ_ONLY_SYSFS_MESSAGE,
};
use crate::service_health::{StorageEventRecorder, KUBE_PROXY_COMPONENT};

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
/// `Ok(true)` when `/sys` is read-only: the caller records it with
/// [`record_read_only_sysfs`] once it can reach the API.
pub fn platform_setup(conntrack: &KubeProxyConntrackConfiguration) -> anyhow::Result<bool> {
    if !cfg!(target_os = "linux") {
        let _ = conntrack;
        return Ok(false);
    }
    let read_only = setup_conntrack(&RealConntracker::default(), conntrack)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    if read_only {
        tracing::warn!(reason = "readOnlySysFS", "{READ_ONLY_SYSFS_MESSAGE}");
    }
    Ok(read_only)
}

/// The Warning event `setupConntrack` records on the Node
/// (server_linux.go:309-316): reason `err.Error()`, action `StartKubeProxy`.
/// Sent in the background, as `Eventf` is.
pub fn record_read_only_sysfs<S: Storage + ?Sized + 'static>(
    storage: Arc<S>,
    node_name: &str,
) -> JoinHandle<()> {
    StorageEventRecorder::new(storage, KUBE_PROXY_COMPONENT).node_warning(
        node_name,
        &ConntrackError::ReadOnlySysFs.to_string(),
        "StartKubeProxy",
        READ_ONLY_SYSFS_MESSAGE,
    )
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

#[cfg(test)]
mod read_only_sysfs_event_tests {
    use super::*;
    use kubernetes_rs_common::resources::{Event, EventType};
    use kubernetes_rs_storage::{memory::MemoryStorage, Storage};

    /// `Recorder.Eventf(NodeRef, nil, Warning, "readOnlySysFS",
    /// "StartKubeProxy", message)` (server_linux.go:309-316).
    #[tokio::test]
    async fn read_only_sysfs_is_recorded_on_the_node() {
        let storage = Arc::new(MemoryStorage::new());
        record_read_only_sysfs(Arc::clone(&storage), "node-a")
            .await
            .unwrap();
        let events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
        assert_eq!(events.len(), 1);
        let e = &events[0];
        assert_eq!(e.involved_object.kind.as_deref(), Some("Node"));
        assert_eq!(e.involved_object.name.as_deref(), Some("node-a"));
        assert_eq!(e.involved_object.api_version.as_deref(), Some("v1"));
        assert_eq!(e.event_type, EventType::Warning);
        assert_eq!(e.reason, "readOnlySysFS");
        assert_eq!(e.message, READ_ONLY_SYSFS_MESSAGE);
        assert_eq!(e.action.as_deref(), Some("StartKubeProxy"));
        assert_eq!(e.reporting_component.as_deref(), Some("kube-proxy"));
    }
}
