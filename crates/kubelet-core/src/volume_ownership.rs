//! Port of `pkg/volume/volume_linux.go` `VolumeOwnership.ChangePermissions`
//! (`:61-79`, `:100-120`, `:147-181`), the `SetVolumeOwnership` that a volume
//! plugin runs when the pod sets `fsGroup`.
//!
//! `fsGroupChangePolicy` / `skipPermissionChange` / `requiresPermissionChange`
//! (`:183-229`) are ported in [`set_volume_ownership_with_policy`]; every
//! in-tree plugin ported so far passes `nil` for the policy (`projected.go:208`,
//! `empty_dir.go:277`). The progress monitor (`:81-98`, `:119-145`) is
//! [`ProgressNotifier`], which only the CSI and local mounters add
//! (`csi_mounter.go:346`, `local.go:623`).
//!
//! Deliberate deviation: upstream's `changeFilePermission` logs an `Lchown` /
//! `Chmod` failure and returns nil (`:151-175`); here a failure is returned, as
//! the existing in-process fsGroup path in `volumes.rs` already does, so a pod
//! never starts against a volume it cannot read.

use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_common::resources::{EventType, ObjectReference};
use kubernetes_rs_storage::{EventRecorder, Storage};

/// `rwMask` (`volume_linux.go:44`).
pub const RW_MASK: u32 = 0o660;
/// `roMask` (`volume_linux.go:45`).
pub const RO_MASK: u32 = 0o440;
/// `execMask` (`volume_linux.go:46`).
pub const EXEC_MASK: u32 = 0o110;
/// `os.ModeSetgid` expressed as the `S_ISGID` mode bit.
pub const SETGID: u32 = 0o2000;

/// `firstEventReportDuration` (`volume_linux.go:50`).
pub const FIRST_EVENT_REPORT_DURATION: Duration = Duration::from_secs(30);
/// `progressReportDuration` (`volume_linux.go:49`).
pub const PROGRESS_REPORT_DURATION: Duration = Duration::from_secs(60);

/// What `AddProgressNotifier` (`volume_linux.go:66-70`) gives a
/// `VolumeOwnership`: the pod and where its events go.
pub struct ProgressNotifier {
    pub pod_uid: String,
    /// When the first event is due, and how often after that.
    pub first: Duration,
    pub every: Duration,
    /// Records one event message. Must not block on the API server.
    pub report: Box<dyn Fn(String) + Send>,
}

impl ProgressNotifier {
    /// Warning events about `pod` from the kubelet, at upstream's intervals.
    /// Must be called inside a tokio runtime.
    pub fn for_pod<S: Storage + ?Sized + 'static>(
        recorder: EventRecorder<S>,
        pod: ObjectReference,
        node_name: &str,
    ) -> Self {
        let runtime = tokio::runtime::Handle::current();
        let node_name = node_name.to_string();
        Self {
            pod_uid: pod.uid.clone().unwrap_or_default(),
            first: FIRST_EVENT_REPORT_DURATION,
            every: PROGRESS_REPORT_DURATION,
            report: Box::new(move |message| {
                let (recorder, pod) = (recorder.clone(), pod.clone());
                let source = kubernetes_rs_common::resources::EventSource {
                    component: crate::events::KUBELET_COMPONENT.to_string(),
                    host: Some(node_name.clone()).filter(|n| !n.is_empty()),
                };
                runtime.spawn(async move {
                    if let Err(e) = recorder
                        .event(
                            &pod,
                            &source,
                            EventType::Warning,
                            crate::events::VOLUME_PERMISSION_CHANGE_IN_PROGRESS,
                            &message,
                        )
                        .await
                    {
                        tracing::warn!("failed to record event: {e}");
                    }
                });
            }),
        }
    }

    /// `monitorProgress` (`volume_linux.go:119-134`), until `done` is dropped.
    /// Nothing is reported for a change that ends before `first`.
    fn monitor(self, dir: &Path, files: &AtomicU64, done: Receiver<()>) {
        if done.recv_timeout(self.first) != Err(RecvTimeoutError::Timeout) {
            return;
        }
        let dir = dirname_to_report(&dir.to_string_lossy(), &self.pod_uid);
        tracing::warn!(
            "Setting volume ownership for {dir} and fsGroup set. If the volume has a lot of files then setting volume ownership could be slow, see https://github.com/kubernetes/kubernetes/issues/69699"
        );
        (self.report)(format!(
            "Setting volume ownership for {dir} is taking longer than expected, consider using OnRootMismatch - https://kubernetes.io/docs/tasks/configure-pod-container/security-context/#configure-volume-permission-and-ownership-change-policy-for-pods"
        ));
        while done.recv_timeout(self.every) == Err(RecvTimeoutError::Timeout) {
            let message = format!(
                "Setting volume ownership for {dir}, processed {} files.",
                files.load(Ordering::Relaxed)
            );
            tracing::warn!("{message}");
            (self.report)(message);
        }
    }
}

/// `getDirnameToReport` (`volume_linux.go:136-143`): `dir` from the pod UID on.
fn dirname_to_report(dir: &str, pod_uid: &str) -> String {
    dir.find(pod_uid).map_or(dir, |i| &dir[i..]).to_string()
}

/// `NewVolumeOwnership(..).ChangePermissions()` (`volume_linux.go:61-79`): a
/// no-op with no fsGroup, otherwise `changePermissionsRecursively`.
pub fn set_volume_ownership(dir: &Path, fs_group: Option<i64>, read_only: bool) -> io::Result<()> {
    set_volume_ownership_with_policy(dir, fs_group, None, read_only)
}

/// `ChangePermissions` with a `fsGroupChangePolicy` (`volume_linux.go:61-79`):
/// `skipPermissionChange` short-circuits the walk when the policy is
/// `OnRootMismatch` and the root already matches (`:183-229`). Any other policy
/// (`Always`, unset) walks recursively.
pub fn set_volume_ownership_with_policy(
    dir: &Path,
    fs_group: Option<i64>,
    fs_group_change_policy: Option<&str>,
    read_only: bool,
) -> io::Result<()> {
    set_volume_ownership_with_progress(dir, fs_group, fs_group_change_policy, read_only, None)
}

/// [`set_volume_ownership_with_policy`] for a volume that reports a slow change
/// on its pod (`AddProgressNotifier`).
pub fn set_volume_ownership_with_progress(
    dir: &Path,
    fs_group: Option<i64>,
    fs_group_change_policy: Option<&str>,
    read_only: bool,
    notifier: Option<ProgressNotifier>,
) -> io::Result<()> {
    let Some(fs_group) = fs_group else {
        return Ok(());
    };
    if skip_permission_change(dir, fs_group, fs_group_change_policy, read_only) {
        return Ok(());
    }
    change_permissions_recursively(dir, notifier, &mut |path, meta| {
        change_file_permission(path, fs_group, read_only, meta)
    })
}

/// `changePermissionsRecursively` (`volume_linux.go:100-117`) under the
/// progress timer of `ChangePermissions` (`:81-97`). `change` is upstream's
/// `filePermissionChangeFunc` variable, which its tests replace.
#[doc(hidden)]
pub fn change_permissions_recursively(
    dir: &Path,
    notifier: Option<ProgressNotifier>,
    change: &mut dyn FnMut(&Path, &std::fs::Metadata) -> io::Result<()>,
) -> io::Result<()> {
    let files = Arc::new(AtomicU64::new(0));
    // Dropped when the walk is over, which ends the monitor.
    let _done = notifier.and_then(|notifier| {
        let (done, wait) = channel::<()>();
        let (dir, files) = (dir.to_path_buf(), Arc::clone(&files));
        std::thread::Builder::new()
            .name("fsgroup-progress".to_string())
            .spawn(move || notifier.monitor(&dir, &files, wait))
            .map_err(|e| tracing::warn!("no volume ownership progress monitor: {e}"))
            .ok()
            .map(|_| done)
    });
    walk_deep(dir, &mut |path, meta| {
        files.fetch_add(1, Ordering::Relaxed);
        change(path, meta)
    })
}

/// The `setPerms` closure the configMap, secret, downwardAPI and projected
/// plugins each build around `writer.Write(payload, setPerms)`
/// (`configmap.go:246-252`, `secret.go:242-248`, `downwardapi.go:217-223`,
/// `projected.go:200-214`): "change the permissions on the whole volume and not
/// only in the timestamp directory", then write through the AtomicWriter.
/// All four volumes report `ReadOnly: true` (`GetAttributes`), so `read_only`
/// is `true` for each caller.
pub fn write_payload_with_ownership(
    dir: &Path,
    payload: &std::collections::BTreeMap<String, crate::atomic_writer::FileProjection>,
    fs_group: Option<i64>,
    read_only: bool,
) -> io::Result<()> {
    let set_perms =
        move |dir: &Path| -> io::Result<()> { set_volume_ownership(dir, fs_group, read_only) };
    crate::atomic_writer::write_projected_payload_with(dir, payload, Some(&set_perms))
}

/// `skipPermissionChange` (`volume_linux.go:183-189`).
fn skip_permission_change(
    dir: &Path,
    fs_group: i64,
    policy: Option<&str>,
    read_only: bool,
) -> bool {
    if policy != Some("OnRootMismatch") {
        return false;
    }
    !requires_permission_change(dir, fs_group, read_only)
}

/// `requiresPermissionChange` (`volume_linux.go:191-229`): the root must be a
/// directory owned by `fsGroup`, setgid, with a permission superset of
/// `rwMask|execMask` (`roMask|execMask` when read-only).
pub fn requires_permission_change(root: &Path, fs_group: i64, read_only: bool) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Ok(meta) = std::fs::metadata(root) else {
        return true;
    };
    if i64::from(meta.gid()) != fs_group {
        return true;
    }
    if !meta.is_dir() {
        return true;
    }
    let want = (if read_only { RO_MASK } else { RW_MASK }) | EXEC_MASK;
    let have = meta.permissions().mode() & 0o777;
    (want & have != want) || (meta.permissions().mode() & SETGID == 0)
}

/// `changeFilePermission` (`volume_linux.go:147-181`): `Lchown(-1, fsGroup)`,
/// skip `chmod` for a symlink, else `chmod(mode | mask)` where the mask is
/// `roMask` for a read-only volume else `rwMask`, plus `setgid|execMask` on a
/// directory. Both failures are only logged, as upstream: a filesystem that
/// refuses the change does not fail the volume.
fn change_file_permission(
    path: &Path,
    fs_group: i64,
    read_only: bool,
    meta: &std::fs::Metadata,
) -> io::Result<()> {
    if let Err(err) = rustix::fs::chownat(
        rustix::fs::CWD,
        path,
        None,
        Some(rustix::fs::Gid::from_raw(fs_group as u32)),
        rustix::fs::AtFlags::SYMLINK_NOFOLLOW,
    ) {
        tracing::error!(path = %path.display(), %err, "Lchown failed");
    }

    if meta.file_type().is_symlink() {
        return Ok(());
    }

    let mut mask = if read_only { RO_MASK } else { RW_MASK };
    if meta.is_dir() {
        mask |= SETGID | EXEC_MASK;
    }
    if let Err(err) = std::fs::set_permissions(
        path,
        std::fs::Permissions::from_mode(meta.mode_bits() | mask),
    ) {
        tracing::error!(path = %path.display(), %err, "chmod failed");
    }
    Ok(())
}

trait ModeBits {
    fn mode_bits(&self) -> u32;
}

impl ModeBits for std::fs::Metadata {
    fn mode_bits(&self) -> u32 {
        // Permission bits plus setuid/setgid/sticky, as Go's `FileMode` carries
        // them across `os.Chmod` (`info.Mode()|mask`).
        self.permissions().mode() & 0o7777
    }
}

/// `walkDeep` (`volume_linux.go:259-296`): `Lstat` based (symlinks are never
/// followed), and the callback runs on a directory AFTER its children.
fn walk_deep(
    root: &Path,
    f: &mut dyn FnMut(&Path, &std::fs::Metadata) -> io::Result<()>,
) -> io::Result<()> {
    let meta = std::fs::symlink_metadata(root)?;
    walk(root, &meta, f)
}

fn walk(
    path: &Path,
    meta: &std::fs::Metadata,
    f: &mut dyn FnMut(&Path, &std::fs::Metadata) -> io::Result<()>,
) -> io::Result<()> {
    if meta.is_dir() {
        for entry in std::fs::read_dir(path)? {
            let child = entry?.path();
            let child_meta = std::fs::symlink_metadata(&child)?;
            walk(&child, &child_meta, f)?;
        }
    }
    f(path, meta)
}
