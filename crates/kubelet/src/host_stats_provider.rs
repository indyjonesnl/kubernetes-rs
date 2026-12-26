//! `hostStatsProvider` (`pkg/kubelet/stats/host_stats_provider.go`): the
//! filesystem usage the runtime does not report, plus the filesystem
//! capacities upstream reads from cAdvisor `FsInfo` (`statfs` here:
//! `RootFsInfo` is the filesystem of the kubelet root directory,
//! `cadvisor_linux.go:159-161`).

use std::io;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use kubernetes_rs_kubelet_volume::volume_plugins::{metrics_du, metrics_statfs};

use crate::cri_stats_provider::FsStats;

/// `rootFsInfoToFsStats`: capacity and free space, no usage.
fn statfs(path: &str) -> io::Result<FsStats> {
    let (available, capacity, _, inodes, inodes_free, _) = metrics_statfs::fs_info(path)?;
    Ok(FsStats {
        time: Some(Utc::now()),
        available_bytes: Some(available as u64),
        capacity_bytes: Some(capacity as u64),
        inodes_free: Some(inodes_free as u64),
        inodes: Some(inodes as u64),
        ..Default::default()
    })
}

/// `Provider.RootFsStats` (`pkg/kubelet/stats/provider.go`): unlike the
/// container and pod stats it carries the filesystem's own usage. `time` is
/// the root cgroup sample's.
pub fn root_fs_stats(root_dir: &str, time: DateTime<Utc>) -> io::Result<FsStats> {
    let (available, capacity, usage, inodes, inodes_free, inodes_used) =
        metrics_statfs::fs_info(root_dir)
            .map_err(|e| io::Error::new(e.kind(), format!("failed to get rootFs info: {e}")))?;
    Ok(FsStats {
        time: Some(time),
        available_bytes: Some(available as u64),
        capacity_bytes: Some(capacity as u64),
        used_bytes: Some(usage as u64),
        inodes_free: Some(inodes_free as u64),
        inodes: Some(inodes as u64),
        inodes_used: Some(inodes_used as u64),
    })
}

/// `criStatsProvider.getFsInfo` (`cri_stats_provider.go:564-584`):
/// `None` for a filesystem this node does not know, so the stats are
/// omitted. A mountpoint that does not exist here (a runtime in another
/// mount namespace) is cAdvisor's `ErrNoSuchDevice` case.
pub(crate) fn dir_fs_info(mountpoint: &str) -> io::Result<Option<FsStats>> {
    match statfs(mountpoint) {
        Ok(info) => Ok(Some(info)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The host stats of one summary request.
#[derive(Debug, Clone)]
pub struct HostStats {
    pods_root: Option<String>,
    pod_logs_dir: PathBuf,
    root_fs: FsStats,
}

impl HostStats {
    /// `root_dir` is the kubelet root directory, `pods_root` the directory
    /// holding `pods/<uid>`, `pod_logs_dir` the root of the pod logs. Fails like `RootFsInfo`
    /// (`cri_stats_provider.go:143-148`).
    pub fn new(root_dir: &str, pods_root: Option<&str>, pod_logs_dir: &str) -> io::Result<Self> {
        let root_fs = statfs(root_dir)
            .map_err(|e| io::Error::new(e.kind(), format!("failed to get rootFs info: {e}")))?;
        Ok(Self {
            pods_root: pods_root.map(str::to_string),
            pod_logs_dir: PathBuf::from(pod_logs_dir),
            root_fs,
        })
    }

    pub fn root_fs(&self) -> &FsStats {
        &self.root_fs
    }

    /// [`dir_fs_info`].
    pub fn fs_info(&self, mountpoint: &str) -> io::Result<Option<FsStats>> {
        dir_fs_info(mountpoint)
    }

    /// `BuildPodLogsDirectory` (`kuberuntime/helpers.go:217-220`).
    fn pod_logs_directory(&self, namespace: &str, name: &str, uid: &str) -> PathBuf {
        self.pod_logs_dir.join(format!("{namespace}_{name}_{uid}"))
    }

    /// `getPodContainerLogStats`.
    pub fn container_log_stats(
        &self,
        namespace: &str,
        name: &str,
        uid: &str,
        container: &str,
    ) -> io::Result<FsStats> {
        let dir = self
            .pod_logs_directory(namespace, name, uid)
            .join(container);
        self.files_stats(&dir)
    }

    /// `getPodLogStats`: the files directly under the pod log directory.
    pub fn pod_log_stats(&self, namespace: &str, name: &str, uid: &str) -> io::Result<FsStats> {
        self.files_stats(&self.pod_logs_directory(namespace, name, uid))
    }

    /// `getPodEtcHostsStats`: `None` for a pod without a managed hosts file.
    pub fn etc_hosts_stats(&self, uid: &str) -> io::Result<Option<FsStats>> {
        let Some(root) = &self.pods_root else {
            return Ok(None);
        };
        let path = crate::pod_dirs::get_pod_dir(root, uid).join("etc-hosts");
        if matches!(std::fs::metadata(&path), Err(e) if e.kind() == io::ErrorKind::NotFound) {
            return Ok(None);
        }
        let mut result = self.root_fs.clone();
        add_disk_usage(&mut result, &path)?;
        Ok(Some(result))
    }

    /// `fileMetricsByDir` + `metricsByPathToFsStats`.
    fn files_stats(&self, dir: &std::path::Path) -> io::Result<FsStats> {
        let mut result = self.root_fs.clone();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                continue;
            }
            add_disk_usage(&mut result, &entry.path())?;
        }
        Ok(result)
    }
}

/// `volume.NewMetricsDu(path).GetMetrics()` added into `result`.
fn add_disk_usage(result: &mut FsStats, path: &std::path::Path) -> io::Result<()> {
    let usage = metrics_du::disk_usage(&path.to_string_lossy())
        .map_err(|e| io::Error::other(format!("failed to get fsstats for {path:?}: {e}")))?;
    result.used_bytes = Some(result.used_bytes.unwrap_or(0) + usage.bytes as u64);
    result.inodes_used = Some(result.inodes_used.unwrap_or(0) + usage.inodes as u64);
    result.time = result.time.max(Some(Utc::now()));
    Ok(())
}
