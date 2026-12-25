//! The `/var/log/containers` symlinks node log collectors read, a port of
//! `pkg/kubelet/kuberuntime/legacy.go` and the dead-symlink sweep of
//! `evictPodLogsDirectories` (kuberuntime_gc.go:350-397).

use std::path::{Path, PathBuf};

use kubernetes_rs_cri::{v1, CriClient};
use tracing::{debug, error, info};

/// `kubelet.DefaultContainerLogsDir` (kubelet.go:159-160).
pub const DEFAULT_CONTAINER_LOGS_DIR: &str = "/var/log/containers";

const LOG_SUFFIX: &str = ".log";
const EXT4_MAX_FILE_NAME_LEN: usize = 255;

/// `legacyLogSymlink` / `logSymlink` (legacy.go:41-46, :67-75):
/// `<dir>/<pod>_<namespace>_<container>-<id>.log`, the name cut to ext4's limit.
pub fn legacy_log_symlink(
    dir: &Path,
    container_id: &str,
    container_name: &str,
    pod_name: &str,
    pod_namespace: &str,
) -> PathBuf {
    let mut name = format!("{pod_name}_{pod_namespace}_{container_name}-{container_id}");
    let mut len = name.len().min(EXT4_MAX_FILE_NAME_LEN - LOG_SUFFIX.len());
    while !name.is_char_boundary(len) {
        len -= 1;
    }
    name.truncate(len);
    name.push_str(LOG_SUFFIX);
    dir.join(name)
}

/// `getContainerIDFromLegacyLogSymlink` (legacy.go:48-65).
pub fn container_id_from_legacy_log_symlink(symlink: &str) -> Option<&str> {
    let id = symlink.rsplit('-').next()?.strip_suffix(LOG_SUFFIX)?;
    // A container can be retrieved with an ID as short as 6 characters.
    (id.len() >= 6).then_some(id)
}

/// Remove the symlinks in `dir` whose log is gone, unless their container is
/// known and has not exited: log rotation leaves the file missing for a moment
/// (kubernetes/kubernetes#52172).
pub(crate) async fn remove_dead_log_symlinks(cri: &mut CriClient, dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !entry.file_name().to_string_lossy().ends_with(LOG_SUFFIX) {
            continue;
        }
        // `os.Stat` follows the link: only a missing target is dead.
        if !matches!(std::fs::metadata(&path), Err(e) if e.kind() == std::io::ErrorKind::NotFound) {
            continue;
        }
        let full = path.to_string_lossy();
        match container_id_from_legacy_log_symlink(&full) {
            // A status error (the container is gone) removes the link.
            Some(id) => match cri.container_status(id, false).await {
                Ok(resp) => match resp.status {
                    None => continue,
                    Some(s) if s.state != v1::ContainerState::ContainerExited as i32 => continue,
                    Some(_) => {}
                },
                Err(e) => info!("Error getting ContainerStatus for container {id}: {e}"),
            },
            None => debug!("Unable to obtain container ID from {path:?}"),
        }
        match std::fs::remove_file(&path) {
            Ok(()) => debug!("Removed symlink {path:?}"),
            Err(e) => error!("Failed to remove container log dead symlink {path:?}: {e}"),
        }
    }
}
