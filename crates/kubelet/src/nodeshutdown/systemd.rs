//! Port of `pkg/kubelet/nodeshutdown/systemd/inhibit_linux.go` (and
//! `inhibit_others.go`).
//!
//! [`DBusCon`] is upstream's `DBusCon`: it talks to logind and systemd over
//! the system bus (`github.com/godbus/dbus/v5` upstream, `zbus` here) to read
//! the inhibit delay, take a `shutdown` delay inhibitor, reload logind and
//! monitor `PrepareForShutdown`. The functions that need no bus
//! (`ReleaseInhibitLock`, a `close(2)` on the lock fd, and
//! `OverrideInhibitDelay`, a logind drop-in file) are free functions.

use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use zbus::blocking::{proxy::SignalIterator, Connection, Proxy};

/// `logindService` (inhibit_linux.go:34).
pub const LOGIND_SERVICE: &str = "org.freedesktop.login1";
/// `logindObject` (inhibit_linux.go:35).
pub const LOGIND_OBJECT: &str = "/org/freedesktop/login1";
/// `logindInterface` (inhibit_linux.go:36).
pub const LOGIND_INTERFACE: &str = "org.freedesktop.login1.Manager";
/// `logindConfigDirectory` (inhibit_linux.go:176).
pub const LOGIND_CONFIG_DIRECTORY: &str = "/etc/systemd/logind.conf.d/";
/// `kubeletLogindConf` (inhibit_linux.go:177).
pub const KUBELET_LOGIND_CONF: &str = "99-kubelet.conf";

/// `InhibitLock` (inhibit_linux.go:55): the file descriptor logind returns
/// from `Inhibit()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct InhibitLock(pub u32);

/// `DBusCon.ReleaseInhibitLock` (inhibit_linux.go:92-100): close the lock fd,
/// which lets logind start the shutdown.
pub fn release_inhibit_lock(lock: InhibitLock) -> Result<(), String> {
    // SAFETY: close(2) on an integer fd has no memory-safety preconditions.
    let rc = unsafe { libc::close(lock.0 as libc::c_int) };
    if rc != 0 {
        return Err(format!(
            "unable to close systemd inhibitor lock: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// `DBusCon.OverrideInhibitDelay` (inhibit_linux.go:179-200).
pub fn override_inhibit_delay(inhibit_delay_max: Duration) -> Result<(), String> {
    override_inhibit_delay_in(Path::new(LOGIND_CONFIG_DIRECTORY), inhibit_delay_max)
}

/// [`override_inhibit_delay`] with the config directory as a parameter (the
/// directory is a package constant upstream; the parameter only lets tests
/// avoid writing under `/etc`).
pub fn override_inhibit_delay_in(dir: &Path, inhibit_delay_max: Duration) -> Result<(), String> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o755)
        .create(dir)
        .map_err(|e| format!("failed creating {} directory: {e}", dir.display()))?;

    // `%.0f` of `inhibitDelayMax.Seconds()`.
    let secs = format!("{:.0}", inhibit_delay_max.as_secs_f64());
    let inhibit_override =
        format!("# Kubelet logind override\n[Login]\nInhibitDelayMaxSec={secs}\n");

    let path: PathBuf = dir.join(KUBELET_LOGIND_CONF);
    std::fs::write(&path, inhibit_override.as_bytes()).map_err(|e| {
        format!(
            "failed writing logind shutdown inhibit override file {}: {e}",
            path.display()
        )
    })?;
    // os.WriteFile(…, 0644) applies the mode on create (subject to umask).
    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644));
    Ok(())
}

/// `systemdService`, `systemdObject`, `systemdInterface`
/// (`ReloadLogindConf`, inhibit_linux.go:119-121).
const SYSTEMD_SERVICE: &str = "org.freedesktop.systemd1";
const SYSTEMD_OBJECT: &str = "/org/freedesktop/systemd1";
const SYSTEMD_INTERFACE: &str = "org.freedesktop.systemd1.Manager";

/// `DBusCon` (inhibit_linux.go:49-51): a connection to the system bus.
pub struct DBusCon {
    system_bus: Connection,
}

impl DBusCon {
    /// `NewDBusCon` (inhibit_linux.go:53-62): connect to the system bus.
    pub fn new() -> Result<Self, String> {
        let conn = Connection::system().map_err(|e| e.to_string())?;
        Ok(Self::with_connection(conn))
    }

    /// A `DBusCon` over an existing connection (tests use a private bus).
    pub fn with_connection(system_bus: Connection) -> Self {
        Self { system_bus }
    }

    /// `bus.SystemBus.Object(dest, path)`. Properties are read live, not
    /// cached: `InhibitDelayMaxUSec` changes when logind reloads.
    fn object(
        &self,
        dest: &'static str,
        path: &'static str,
        iface: &'static str,
    ) -> zbus::Result<Proxy<'static>> {
        zbus::blocking::proxy::Builder::new(&self.system_bus)
            .destination(dest)?
            .path(path)?
            .interface(iface)?
            .cache_properties(zbus::proxy::CacheProperties::No)
            .build()
    }

    /// `CurrentInhibitDelay` (inhibit_linux.go:67-82): logind's
    /// `InhibitDelayMaxUSec` property, in microseconds.
    pub fn current_inhibit_delay(&self) -> Result<Duration, String> {
        let obj = self
            .object(LOGIND_SERVICE, LOGIND_OBJECT, LOGIND_INTERFACE)
            .map_err(|e| e.to_string())?;
        let delay: u64 = obj
            .get_property("InhibitDelayMaxUSec")
            .map_err(|e| format!("failed reading InhibitDelayMaxUSec property from logind: {e}"))?;
        Ok(Duration::from_micros(delay))
    }

    /// `InhibitShutdown` (inhibit_linux.go:84-105): logind `Inhibit(shutdown,
    /// kubelet, ..., delay)`; the returned fd is the lock, kept open until
    /// [`release_inhibit_lock`].
    pub fn inhibit_shutdown(&self) -> Result<InhibitLock, String> {
        use std::os::fd::{IntoRawFd, OwnedFd};
        let obj = self
            .object(LOGIND_SERVICE, LOGIND_OBJECT, LOGIND_INTERFACE)
            .map_err(|e| format!("failed creating systemd inhibitor: {e}"))?;
        let fd: zbus::zvariant::OwnedFd = obj
            .call(
                "Inhibit",
                &(
                    "shutdown",
                    "kubelet",
                    "Kubelet needs time to handle node shutdown",
                    "delay",
                ),
            )
            .map_err(|e| format!("failed creating systemd inhibitor: {e}"))?;
        Ok(InhibitLock(OwnedFd::from(fd).into_raw_fd() as u32))
    }

    /// `ReloadLogindConf` (inhibit_linux.go:117-135): `KillUnit` of
    /// `systemd-logind.service` with SIGHUP, so logind rereads its config.
    pub fn reload_logind_conf(&self) -> Result<(), String> {
        let obj = self
            .object(SYSTEMD_SERVICE, SYSTEMD_OBJECT, SYSTEMD_INTERFACE)
            .map_err(|e| format!("unable to reload logind conf: {e}"))?;
        obj.call::<_, _, ()>("KillUnit", &("systemd-logind.service", "all", 1i32))
            .map_err(|e| format!("unable to reload logind conf: {e}"))
    }

    /// `MonitorShutdown` (inhibit_linux.go:137-175): subscribe to logind's
    /// `PrepareForShutdown` and forward each boolean. The channel closes when
    /// the bus connection ends. Malformed events are logged and skipped.
    pub fn monitor_shutdown(&self) -> Result<Receiver<bool>, String> {
        let obj = self
            .object(LOGIND_SERVICE, LOGIND_OBJECT, LOGIND_INTERFACE)
            .map_err(|e| e.to_string())?;
        let signals: SignalIterator<'static> = obj
            .receive_signal("PrepareForShutdown")
            .map_err(|e| e.to_string())?;
        // Buffer of one, as upstream's `make(chan bool, 1)`.
        let (tx, rx) = mpsc::sync_channel::<bool>(1);
        std::thread::Builder::new()
            .name("logind-prepare-for-shutdown".into())
            .spawn(move || {
                for msg in signals {
                    let body = msg.body();
                    match body.deserialize::<bool>() {
                        Ok(active) => {
                            if tx.send(active).is_err() {
                                return;
                            }
                        }
                        Err(e) => tracing::error!(
                            "Failed obtaining shutdown event, PrepareForShutdown event was not a bool as expected: {e}"
                        ),
                    }
                }
                // Dropping the sender closes the channel: the connection ended.
            })
            .map_err(|e| e.to_string())?;
        Ok(rx)
    }
}

impl super::linux::DbusInhibiter for DBusCon {
    fn current_inhibit_delay(&self) -> Result<Duration, String> {
        DBusCon::current_inhibit_delay(self)
    }
    fn inhibit_shutdown(&self) -> Result<InhibitLock, String> {
        DBusCon::inhibit_shutdown(self)
    }
    fn release_inhibit_lock(&self, lock: InhibitLock) -> Result<(), String> {
        release_inhibit_lock(lock)
    }
    fn reload_logind_conf(&self) -> Result<(), String> {
        DBusCon::reload_logind_conf(self)
    }
    fn monitor_shutdown(&self, _logger: &dyn super::Logger) -> Result<Receiver<bool>, String> {
        // The listener thread outlives the borrowed logger, so it logs through
        // `tracing` directly, which is what the manager's logger is.
        DBusCon::monitor_shutdown(self)
    }
    fn override_inhibit_delay(&self, inhibit_delay_max: Duration) -> Result<(), String> {
        override_inhibit_delay(inhibit_delay_max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    // Port of the file contents written by `OverrideInhibitDelay`
    // (inhibit_linux.go:179-200); upstream has no unit test for it because
    // the directory is a package constant, so this pins the format.
    #[test]
    fn override_inhibit_delay_writes_logind_dropin() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("logind.conf.d");
        override_inhibit_delay_in(&dir, Duration::from_secs(90)).unwrap();
        let path = dir.join(KUBELET_LOGIND_CONF);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "# Kubelet logind override\n[Login]\nInhibitDelayMaxSec=90\n"
        );
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o644);
    }

    #[test]
    fn override_inhibit_delay_overwrites_and_rounds() {
        let tmp = tempfile::tempdir().unwrap();
        override_inhibit_delay_in(tmp.path(), Duration::from_secs(30)).unwrap();
        // `%.0f` rounds to the nearest second.
        override_inhibit_delay_in(tmp.path(), Duration::from_millis(1600)).unwrap();
        let got = std::fs::read_to_string(tmp.path().join(KUBELET_LOGIND_CONF)).unwrap();
        assert!(got.contains("InhibitDelayMaxSec=2\n"), "{got}");
        assert!(!got.contains("=30"));
    }

    #[test]
    fn release_inhibit_lock_closes_fd_and_errors_on_bad_fd() {
        use std::os::fd::IntoRawFd;
        let f = std::fs::File::open("/dev/null").unwrap();
        let fd = f.into_raw_fd() as u32;
        release_inhibit_lock(InhibitLock(fd)).unwrap();
        // Error path uses a never-valid fd (-1 as RawFd), not the one just
        // closed: another test thread could have reused that number.
        let err = release_inhibit_lock(InhibitLock(u32::MAX)).unwrap_err();
        assert!(
            err.contains("unable to close systemd inhibitor lock"),
            "{err}"
        );
    }
}
