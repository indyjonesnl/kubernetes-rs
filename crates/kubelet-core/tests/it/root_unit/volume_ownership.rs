//! Unit tests moved from `src/volume_ownership.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use std::io;
    pub use std::os::unix::fs::PermissionsExt;
    pub use std::path::Path;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet_core::volume_ownership::*;
    use std::os::unix::fs::MetadataExt;

    fn tmp(tag: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!("volown-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn mode(p: &Path) -> u32 {
        std::fs::symlink_metadata(p).unwrap().permissions().mode() & 0o7777
    }

    /// `ChangePermissions` (`volume_linux.go:62-64`): no fsGroup, no change.
    #[test]
    fn no_fs_group_changes_nothing() {
        let d = tmp("nofsg");
        let f = d.join("token");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        set_volume_ownership(&d, None, true).unwrap();
        assert_eq!(mode(&f), 0o600);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The conformance case `service_accounts.go:368` "fsGroup": the token is
    /// written 0600 (`projected.go:279-282`) and `changeFilePermission` ORs
    /// `roMask` (0440) for the projected volume (`GetAttributes().ReadOnly`,
    /// `projected.go:175-181`) => `-rw-r-----` (0640), NOT 0660.
    #[test]
    fn read_only_volume_ors_ro_mask_so_0600_becomes_0640() {
        let d = tmp("ro");
        let f = d.join("token");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        let gid = std::fs::metadata(&f).unwrap().gid() as i64;
        set_volume_ownership(&d, Some(gid), true).unwrap();
        assert_eq!(mode(&f), 0o640);
        // The root dir gets setgid and execMask: `mask |= ModeSetgid; mask |= execMask`.
        let dm = mode(&d);
        assert_eq!(dm & SETGID, SETGID, "root dir must be setgid");
        assert_eq!(dm & 0o110, 0o110, "dir gets execMask (0110)");
        assert_eq!(dm & 0o440, 0o440, "dir gets roMask");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A read-write volume ORs `rwMask` (0660).
    #[test]
    fn read_write_volume_ors_rw_mask() {
        let d = tmp("rw");
        let f = d.join("f");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        let gid = std::fs::metadata(&f).unwrap().gid() as i64;
        set_volume_ownership(&d, Some(gid), false).unwrap();
        assert_eq!(mode(&f), 0o660);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// `changeFilePermission` (`volume_linux.go:157-164`): a symlink is
    /// lchown'd but never chmod'd — chmod would pass through to its target and
    /// override the plugin's `defaultMode`. The AtomicWriter's `..data` and
    /// user-visible entries are symlinks, so the target keeps its own mode.
    #[test]
    fn symlinks_are_not_chmodded_and_not_followed() {
        let d = tmp("symlink");
        let ts = d.join("..ts");
        std::fs::create_dir_all(&ts).unwrap();
        let real = ts.join("token");
        std::fs::write(&real, b"x").unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o400)).unwrap();
        std::os::unix::fs::symlink("..ts", d.join("..data")).unwrap();
        std::os::unix::fs::symlink("..data/token", d.join("token")).unwrap();
        let gid = std::fs::metadata(&real).unwrap().gid() as i64;
        // rw volume: if the symlink were chmod'd through, 0400 would become 0660.
        set_volume_ownership(&d, Some(gid), false).unwrap();
        // The real file is reached once, as a regular file inside `..ts`
        // (0400|0660 = 0660), never twice via the links; the links stay links.
        assert!(std::fs::symlink_metadata(d.join("token"))
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(mode(&real), 0o660);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// `walkDeep` (`volume_linux.go:252-255`): a failure is surfaced.
    #[test]
    fn missing_dir_is_an_error() {
        let d = std::env::temp_dir().join(format!("volown-missing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        assert!(set_volume_ownership(&d, Some(0), true).is_err());
    }

    fn own_gid(p: &Path) -> i64 {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(p).unwrap().gid() as i64
    }

    #[test]
    fn on_root_mismatch_skips_when_root_already_matches() {
        let d = tmp("orm-skip");
        let gid = own_gid(&d);
        // A conforming root, with a child that a recursive walk would change.
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o2770)).unwrap();
        let f = d.join("f");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        set_volume_ownership_with_policy(&d, Some(gid), Some("OnRootMismatch"), false).unwrap();
        assert_eq!(
            mode(&f),
            0o600,
            "OnRootMismatch with matching root must not walk"
        );
    }

    #[test]
    fn on_root_mismatch_walks_when_root_lacks_setgid() {
        let d = tmp("orm-walk");
        let gid = own_gid(&d);
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o770)).unwrap();
        let f = d.join("f");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        set_volume_ownership_with_policy(&d, Some(gid), Some("OnRootMismatch"), false).unwrap();
        assert_eq!(mode(&f), 0o660);
        assert_eq!(mode(&d) & 0o2000, 0o2000);
    }

    #[test]
    fn always_policy_walks_even_when_root_matches() {
        let d = tmp("always");
        let gid = own_gid(&d);
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o2770)).unwrap();
        let f = d.join("f");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        set_volume_ownership_with_policy(&d, Some(gid), Some("Always"), false).unwrap();
        assert_eq!(mode(&f), 0o660);
    }

    #[test]
    fn requires_change_for_root_readonly_superset_check() {
        let d = tmp("ro-superset");
        let gid = own_gid(&d);
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o2550)).unwrap();
        // roMask|execMask = 0550 is satisfied; rwMask|execMask = 0770 is not.
        assert!(!requires_permission_change(&d, gid, true));
        assert!(requires_permission_change(&d, gid, false));
        assert!(requires_permission_change(&d, gid + 1, true));
    }

    /// `verifyDirectoryPermission` (`volume_linux_test.go:474-494`).
    fn verify_directory_permission(p: &Path, read_only: bool) -> bool {
        let Ok(m) = std::fs::symlink_metadata(p) else {
            return false;
        };
        let want = (if read_only { RO_MASK } else { RW_MASK }) | EXEC_MASK;
        let have = m.permissions().mode();
        (want & (have & 0o777) == want) && (have & SETGID != 0)
    }

    /// `TestSetVolumeOwnershipMode` "fsgroupchangepolicy=always"
    /// (`volume_linux_test.go:197-229`): a subdirectory without setgid is fixed.
    #[test]
    fn upstream_mode_always_fixes_rogue_subdir() {
        let d = tmp("up-always");
        let gid = own_gid(&d);
        let m = mode(&d);
        std::fs::set_permissions(
            &d,
            std::fs::Permissions::from_mode(m | RW_MASK | SETGID | EXEC_MASK),
        )
        .unwrap();
        let rogue = d.join("roguedir");
        std::fs::create_dir(&rogue).unwrap();
        std::fs::set_permissions(&rogue, std::fs::Permissions::from_mode(m & !SETGID)).unwrap();
        set_volume_ownership_with_policy(&d, Some(gid), Some("Always"), false).unwrap();
        assert!(verify_directory_permission(&rogue, false));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// "onrootmismatch,rootdir=validperm" (`:230-262`): a valid root means the
    /// rogue subdirectory is left alone.
    #[test]
    fn upstream_mode_on_root_mismatch_valid_root_skips_subdir() {
        let d = tmp("up-orm-valid");
        let gid = own_gid(&d);
        let m = mode(&d);
        std::fs::set_permissions(
            &d,
            std::fs::Permissions::from_mode(m | RW_MASK | SETGID | EXEC_MASK),
        )
        .unwrap();
        let rogue = d.join("roguedir");
        std::fs::create_dir(&rogue).unwrap();
        std::fs::set_permissions(&rogue, std::fs::Permissions::from_mode(RW_MASK)).unwrap();
        set_volume_ownership_with_policy(&d, Some(gid), Some("OnRootMismatch"), false).unwrap();
        assert!(!verify_directory_permission(&rogue, false));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// "onrootmismatch,rootdir=invalidperm" (`:263-293`): root 0770 lacks
    /// setgid, so the walk runs and the subdirectory is fixed.
    #[test]
    fn upstream_mode_on_root_mismatch_invalid_root_walks() {
        let d = tmp("up-orm-invalid");
        let gid = own_gid(&d);
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o770)).unwrap();
        let rogue = d.join("roguedir");
        std::fs::create_dir(&rogue).unwrap();
        std::fs::set_permissions(&rogue, std::fs::Permissions::from_mode(RW_MASK)).unwrap();
        set_volume_ownership_with_policy(&d, Some(gid), Some("OnRootMismatch"), false).unwrap();
        assert!(verify_directory_permission(&rogue, false));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// `TestSetVolumeOwnershipOwner` "symlink" (`:555-583`), runnable as a
    /// non-root user by chowning to the caller's own gid: the link itself is
    /// lchown'd (`Lstat` owner), and the walk succeeds on it.
    #[test]
    fn upstream_owner_symlink_is_lchowned_not_followed() {
        let d = tmp("up-owner-symlink");
        let gid = own_gid(&d);
        let f = d.join("file.txt");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = d.join("file_link.txt");
        std::os::unix::fs::symlink(&f, &link).unwrap();
        set_volume_ownership_with_policy(&d, Some(gid), Some("Always"), false).unwrap();
        let lm = std::fs::symlink_metadata(&link).unwrap();
        assert!(lm.file_type().is_symlink());
        assert_eq!(i64::from(lm.gid()), gid);
        assert_eq!(
            i64::from(lm.uid()),
            i64::from(std::fs::metadata(&f).unwrap().uid())
        );
        // The target was reached once as a regular file: 0755 | rwMask.
        assert_eq!(mode(&f), 0o775);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// `TestSetVolumeOwnershipOwner` "fsGroup=nil" (`:520-541`): owner and
    /// group are untouched.
    #[test]
    fn upstream_owner_nil_fs_group_keeps_owner() {
        let d = tmp("up-owner-nil");
        let f = d.join("file.txt");
        std::fs::write(&f, b"x").unwrap();
        let before = std::fs::metadata(&f).unwrap();
        set_volume_ownership_with_policy(&d, None, Some("Always"), false).unwrap();
        let after = std::fs::metadata(&f).unwrap();
        assert_eq!((before.uid(), before.gid()), (after.uid(), after.gid()));
        let _ = std::fs::remove_dir_all(&d);
    }

    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// Events reported while a walk of one directory, whose single change takes
    /// `change_takes`, runs.
    fn progress_events(tag: &str, change_takes: Duration, notify: bool) -> Vec<String> {
        let d = tmp(tag);
        let volume = d.join("pod1uid/volumes/faketype");
        std::fs::create_dir_all(&volume).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&events);
        let notifier = notify.then(|| ProgressNotifier {
            pod_uid: "pod1uid".to_string(),
            first: Duration::from_millis(150),
            every: Duration::from_millis(300),
            report: Box::new(move |m| sink.lock().unwrap().push(m)),
        });
        change_permissions_recursively(&volume, notifier, &mut |_, _| {
            std::thread::sleep(change_takes);
            Ok(())
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(400));
        let _ = std::fs::remove_dir_all(&d);
        let events = events.lock().unwrap().clone();
        events
    }

    /// `TestProgressTracking` (`volume_linux_test.go:333`).
    #[test]
    fn a_slow_ownership_change_is_reported() {
        assert_eq!(
            progress_events("slow", Duration::from_millis(600), true),
            [
                "Setting volume ownership for pod1uid/volumes/faketype is taking longer than expected, consider using OnRootMismatch - https://kubernetes.io/docs/tasks/configure-pod-container/security-context/#configure-volume-permission-and-ownership-change-policy-for-pods",
                "Setting volume ownership for pod1uid/volumes/faketype, processed 1 files.",
            ]
        );
    }

    #[test]
    fn a_quick_ownership_change_is_not_reported() {
        assert!(progress_events("quick", Duration::from_millis(30), true).is_empty());
        assert!(progress_events("nopod", Duration::from_millis(300), false).is_empty());
    }

    #[tokio::test]
    async fn progress_is_a_warning_event_on_the_pod() {
        use kubernetes_rs_common::resources::{Event, ObjectReference};
        use kubernetes_rs_storage::{build_prefix, EventRecorder, MemoryStorage, Storage};

        let storage = Arc::new(MemoryStorage::new());
        let pod = ObjectReference {
            kind: Some("Pod".to_string()),
            namespace: Some("default".to_string()),
            name: Some("pod1".to_string()),
            uid: Some("pod1uid".to_string()),
            api_version: Some("v1".to_string()),
            resource_version: None,
            field_path: None,
        };
        let notifier =
            ProgressNotifier::for_pod(EventRecorder::new(Arc::clone(&storage)), pod, "node1");
        assert_eq!(notifier.pod_uid, "pod1uid");
        assert_eq!(notifier.first, Duration::from_secs(30));
        assert_eq!(notifier.every, Duration::from_secs(60));
        (notifier.report)("slow".to_string());

        let mut events: Vec<Event> = Vec::new();
        for _ in 0..100 {
            events = storage
                .list(&build_prefix("events", Some("default")))
                .await
                .unwrap();
            if !events.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].reason, "VolumePermissionChangeInProgress");
        assert_eq!(events[0].message, "slow");
    }
}

/// `changeFilePermission` (`volume_linux.go:147-181`) only logs a failed
/// `Lchown`, still runs `chmod`, and returns nil.
mod chown_refused {
    use kubernetes_rs_kubelet_core::volume_ownership::set_volume_ownership;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn a_refused_chown_does_not_fail_the_volume() {
        let d = tempfile::tempdir().unwrap();
        let f = d.path().join("data");
        std::fs::write(&f, b"x").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();

        // A group the test process is not a member of: `lchown` is EPERM
        // unless the tests run as root.
        set_volume_ownership(d.path(), Some(2_000_000_123), false).unwrap();

        let mode = std::fs::metadata(&f).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o660);
    }
}
