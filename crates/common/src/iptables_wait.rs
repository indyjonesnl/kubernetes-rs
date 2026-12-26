//! Which wait flag this host's `iptables` and `iptables-restore` take, ported
//! from `pkg/util/iptables/iptables.go` `newInternal` (:209-240),
//! `getIPTablesWaitFlag` / `getIPTablesRestoreWaitFlag` (:696-744) and the
//! lock fallback of `pkg/util/iptables/iptables_linux.go` `grabIptablesLocks`.
//! In `common` because the kubelet and kube-proxy both run iptables.

use std::collections::HashMap;
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixListener};
use std::process::{Command, Stdio};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

/// `WaitMinVersion`: `-w` exists.
const WAIT_MIN_VERSION: &[u64] = &[1, 4, 20];
/// `WaitSecondsMinVersion`: `-w <seconds>` exists.
const WAIT_SECONDS_MIN_VERSION: &[u64] = &[1, 4, 22];
/// `WaitRestoreMinVersion`: `iptables-restore -w <seconds>` exists.
const WAIT_RESTORE_MIN_VERSION: &[u64] = &[1, 6, 2];

/// `WaitString` `WaitSecondsValue`.
const WAIT_SECONDS: &[&str] = &["-w", "5"];
/// `WaitString` alone.
const WAIT: &[&str] = &["-w"];

/// `LockfilePath16x`.
pub const LOCKFILE_PATH_16X: &str = "/run/xtables.lock";
/// `LockfilePath14x`: an abstract unix socket (`@` prefix).
pub const LOCKFILE_PATH_14X: &str = "@xtables";

/// The first `v1.2.3` in `output` (`iptablesVersionPattern`).
fn parse_version(output: &str) -> Option<Vec<u64>> {
    output.split('v').skip(1).find_map(|rest| {
        let end = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rest.len());
        let parts: Vec<u64> = rest[..end]
            .trim_end_matches('.')
            .split('.')
            .map(str::parse)
            .collect::<std::result::Result<_, _>>()
            .ok()?;
        (parts.len() >= 2).then_some(parts)
    })
}

fn wait_flag(version: &[u64]) -> &'static [&'static str] {
    if version >= WAIT_SECONDS_MIN_VERSION {
        WAIT_SECONDS
    } else if version >= WAIT_MIN_VERSION {
        WAIT
    } else {
        &[]
    }
}

/// `restore_version` answers `iptables-restore --version`; it is asked only
/// below 1.6.2, where a backported `--version` implies `--wait`.
fn restore_wait_flag(
    version: &[u64],
    restore_version: impl FnOnce() -> Option<String>,
) -> &'static [&'static str] {
    if version >= WAIT_RESTORE_MIN_VERSION {
        return WAIT_SECONDS;
    }
    match restore_version().as_deref().and_then(parse_version) {
        Some(_) => WAIT,
        None => &[],
    }
}

/// `CombinedOutput` of `binary --version` with empty stdin (older
/// `iptables-restore` otherwise waits for input).
fn version_output(binary: &str) -> Option<String> {
    let out = Command::new(binary)
        .arg("--version")
        .stdin(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&out.stderr));
    Some(text)
}

type Cache<K> = OnceLock<Mutex<HashMap<K, &'static [&'static str]>>>;

/// `probe` once per key, as upstream probes once per runner.
fn cached<K: std::hash::Hash + Eq>(
    cache: &Cache<K>,
    key: K,
    probe: impl FnOnce(&K) -> &'static [&'static str],
) -> &'static [&'static str] {
    let mut map = cache
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    match map.get(&key) {
        Some(flags) => flags,
        None => {
            let flags = probe(&key);
            map.insert(key, flags);
            flags
        }
    }
}

/// `iptables` with the wait flag it supports. A version that cannot be read
/// gives no flag.
pub fn iptables_command(iptables: &str) -> Command {
    static CACHE: Cache<String> = OnceLock::new();
    let flags = cached(&CACHE, iptables.to_string(), |bin| {
        version_output(bin)
            .as_deref()
            .and_then(parse_version)
            .map_or(&[][..], |v| wait_flag(&v))
    });
    let mut command = Command::new(iptables);
    command.args(flags);
    command
}

/// `iptables-restore` with the wait flag it supports. Without one, the xtables
/// locks are taken here and must be held until the command has finished
/// (`restoreInternal`, iptables.go:427-441).
pub fn restore_command(
    iptables: &str,
    restore: &str,
    lock_paths: (&str, &str),
) -> Result<(Command, Option<IptablesLocks>)> {
    static CACHE: Cache<(String, String)> = OnceLock::new();
    let key = (iptables.to_string(), restore.to_string());
    let flags = cached(&CACHE, key, |(iptables, restore)| {
        version_output(iptables)
            .as_deref()
            .and_then(parse_version)
            .map_or(&[][..], |v| {
                restore_wait_flag(&v, || version_output(restore))
            })
    });
    let locks = if flags.is_empty() {
        Some(grab_iptables_locks(lock_paths.0, lock_paths.1)?)
    } else {
        None
    };
    let mut command = Command::new(restore);
    command.args(flags);
    Ok((command, locks))
}

/// The locks iptables 1.6.x and 1.4.x take; both are released on drop.
pub struct IptablesLocks {
    _lock16: File,
    _lock14: UnixListener,
}

/// `wait.PollImmediate(200ms, 2s, ...)`.
fn poll<T>(mut attempt: impl FnMut() -> std::io::Result<T>) -> std::io::Result<T> {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match attempt() {
            Ok(v) => return Ok(v),
            Err(e) if Instant::now() >= deadline => return Err(e),
            Err(_) => std::thread::sleep(Duration::from_millis(200)),
        }
    }
}

/// Both lock styles, since a restore without `--wait` may use either.
fn grab_iptables_locks(path_14x: &str, path_16x: &str) -> Result<IptablesLocks> {
    let lock16 = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path_16x)
        .with_context(|| format!("failed to open iptables lock {path_16x}"))?;
    poll(|| {
        // SAFETY: flock on a descriptor that `lock16` keeps open.
        match unsafe { libc::flock(lock16.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        }
    })
    .context("failed to acquire new iptables lock")?;
    let lock14 = poll(|| match path_14x.strip_prefix('@') {
        Some(name) => UnixListener::bind_addr(&SocketAddr::from_abstract_name(name)?),
        None => UnixListener::bind(path_14x),
    })
    .context("failed to acquire old iptables lock")?;
    Ok(IptablesLocks {
        _lock16: lock16,
        _lock14: lock14,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// iptables_test.go `TestIPTablesWaitFlag`.
    #[test]
    fn wait_flag_by_version() {
        for (version, want) in [
            ("0.55.55", &[][..]),
            ("1.0.55", &[]),
            ("1.4.19", &[]),
            ("1.4.20", WAIT),
            ("1.4.21", WAIT),
            ("1.4.22", WAIT_SECONDS),
            ("1.5.0", WAIT_SECONDS),
            ("1.8.7", WAIT_SECONDS),
            ("2.0.0", WAIT_SECONDS),
        ] {
            let v = parse_version(&format!("iptables v{version} (nf_tables)")).unwrap();
            assert_eq!(wait_flag(&v), want, "{version}");
        }
        assert_eq!(parse_version("invalid-version"), None);
    }

    /// iptables_test.go `TestGetIPTablesRestoreWaitFlag`.
    #[test]
    fn restore_wait_flag_by_version() {
        for (version, restore, want) in [
            ("1.6.2", None, WAIT_SECONDS),
            ("1.4.22", Some("iptables v1.4.22"), WAIT),
            ("1.4.21", Some(""), &[][..]),
            ("1.4.21", Some("invalid-version"), &[]),
            ("1.4.21", None, &[]),
            ("1.0.0", Some("iptables v1.0.0"), WAIT),
            ("1.6.1", Some("iptables v1.6.1"), WAIT),
        ] {
            let v = parse_version(&format!("v{version}")).unwrap();
            let got = restore_wait_flag(&v, || restore.map(String::from));
            assert_eq!(got, want, "{version} {restore:?}");
        }
    }

    fn script(dir: &std::path::Path, name: &str, body: &str) -> String {
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path.display().to_string()
    }

    fn args(command: &Command) -> Vec<String> {
        command
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    /// iptables_test.go `TestWaitFlagUnavailable`/`Old`/`New`,
    /// `TestRestoreAllWait` and `TestRestoreAllWaitOldIptablesRestore`.
    #[test]
    fn commands_carry_the_detected_flags() {
        let dir = tempfile::tempdir().unwrap();
        let lock16 = dir.path().join("xtables.lock").display().to_string();
        let lock14 = format!("@kubernetes-rs-wait-test-{}", std::process::id());
        let locks = (lock14.as_str(), lock16.as_str());
        let no_restore_version = script(dir.path(), "restore-old", "exit 1");
        for (name, version, iptables_flags, restore_flags) in [
            ("unavailable", "1.4.19", &[][..], &[][..]),
            ("old", "1.4.20", WAIT, &[]),
            ("new", "1.4.22", WAIT_SECONDS, &[]),
            ("restore", "1.6.2", WAIT_SECONDS, WAIT_SECONDS),
        ] {
            let iptables = script(dir.path(), name, &format!("echo 'iptables v{version}'"));
            assert_eq!(args(&iptables_command(&iptables)), iptables_flags, "{name}");
            let (restore, held) = restore_command(&iptables, &no_restore_version, locks).unwrap();
            assert_eq!(args(&restore), restore_flags, "{name}");
            assert_eq!(held.is_some(), restore_flags.is_empty(), "{name}");
        }
    }

    /// iptables_linux_test.go: a held lock of either style fails the grab.
    #[test]
    fn a_held_lock_fails_the_grab() {
        let dir = tempfile::tempdir().unwrap();
        let path = |n: &str| dir.path().join(n).display().to_string();
        let (a16, b16) = (path("a.lock"), path("b.lock"));
        let a14 = format!("@kubernetes-rs-held-test-{}", std::process::id());
        let b14 = format!("{a14}-b");
        let held = grab_iptables_locks(&a14, &a16).unwrap();
        let err = |p14: &str, p16: &str| grab_iptables_locks(p14, p16).err().unwrap().to_string();
        assert_eq!(err(&b14, &a16), "failed to acquire new iptables lock");
        assert_eq!(err(&a14, &b16), "failed to acquire old iptables lock");
        drop(held);
        grab_iptables_locks(&a14, &a16).unwrap();
    }
}
