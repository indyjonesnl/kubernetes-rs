//! `systemd::DBusCon` against a real D-Bus daemon: a private `dbus-daemon`
//! with a fake logind (`org.freedesktop.login1`) and systemd
//! (`org.freedesktop.systemd1`) on it. Skipped when `dbus-daemon` is not
//! installed.

use std::io::{BufRead, BufReader};
use std::os::fd::OwnedFd;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubernetes_rs_kubelet::nodeshutdown::systemd::{release_inhibit_lock, DBusCon};
use zbus::blocking::connection;

type InhibitCall = (String, String, String, String);
type KillCall = (String, String, i32);

struct Logind {
    inhibits: Arc<Mutex<Vec<InhibitCall>>>,
}

#[zbus::interface(name = "org.freedesktop.login1.Manager")]
impl Logind {
    fn inhibit(&self, what: &str, who: &str, why: &str, mode: &str) -> zbus::zvariant::OwnedFd {
        self.inhibits
            .lock()
            .unwrap()
            .push((what.into(), who.into(), why.into(), mode.into()));
        let fd: OwnedFd = std::fs::File::open("/dev/null").unwrap().into();
        fd.into()
    }

    #[zbus(property, name = "InhibitDelayMaxUSec")]
    fn inhibit_delay_max_usec(&self) -> u64 {
        5_000_000
    }
}

struct Systemd {
    kills: Arc<Mutex<Vec<KillCall>>>,
}

#[zbus::interface(name = "org.freedesktop.systemd1.Manager")]
impl Systemd {
    fn kill_unit(&self, unit: &str, who: &str, signal: i32) {
        self.kills
            .lock()
            .unwrap()
            .push((unit.into(), who.into(), signal));
    }
}

struct Bus {
    daemon: Child,
    address: String,
}

impl Drop for Bus {
    fn drop(&mut self) {
        let _ = self.daemon.kill();
        let _ = self.daemon.wait();
    }
}

fn start_bus() -> Option<Bus> {
    let mut daemon = Command::new("dbus-daemon")
        .args(["--session", "--nofork", "--print-address=1"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut address = String::new();
    BufReader::new(daemon.stdout.take()?)
        .read_line(&mut address)
        .ok()?;
    Some(Bus {
        daemon,
        address: address.trim().to_string(),
    })
}

fn connect(address: &str) -> connection::Builder<'_> {
    connection::Builder::address(address).expect("bus address")
}

#[test]
fn dbus_con_speaks_logind_and_systemd() {
    let Some(bus) = start_bus() else {
        eprintln!("skipped: dbus-daemon is not installed");
        return;
    };
    let inhibits = Arc::new(Mutex::new(Vec::new()));
    let kills = Arc::new(Mutex::new(Vec::new()));
    let server = connect(&bus.address)
        .name("org.freedesktop.login1")
        .unwrap()
        .name("org.freedesktop.systemd1")
        .unwrap()
        .serve_at(
            "/org/freedesktop/login1",
            Logind {
                inhibits: inhibits.clone(),
            },
        )
        .unwrap()
        .serve_at(
            "/org/freedesktop/systemd1",
            Systemd {
                kills: kills.clone(),
            },
        )
        .unwrap()
        .build()
        .expect("fake logind");

    let con = DBusCon::with_connection(connect(&bus.address).build().expect("client"));

    // CurrentInhibitDelay: microseconds -> Duration.
    assert_eq!(con.current_inhibit_delay().unwrap(), Duration::from_secs(5));

    // InhibitShutdown: the delay inhibitor, and an fd that is open until released.
    let lock = con.inhibit_shutdown().unwrap();
    assert_eq!(
        inhibits.lock().unwrap().as_slice(),
        [(
            "shutdown".to_string(),
            "kubelet".to_string(),
            "Kubelet needs time to handle node shutdown".to_string(),
            "delay".to_string()
        )]
    );
    // SAFETY: fcntl(F_GETFD) on an integer fd has no memory-safety preconditions.
    assert_ne!(unsafe { libc::fcntl(lock.0 as i32, libc::F_GETFD) }, -1);
    release_inhibit_lock(lock).unwrap();
    assert_eq!(unsafe { libc::fcntl(lock.0 as i32, libc::F_GETFD) }, -1);

    // ReloadLogindConf: SIGHUP to systemd-logind.service.
    con.reload_logind_conf().unwrap();
    assert_eq!(
        kills.lock().unwrap().as_slice(),
        [("systemd-logind.service".to_string(), "all".to_string(), 1)]
    );

    // MonitorShutdown: PrepareForShutdown booleans arrive in order.
    let events = con.monitor_shutdown().unwrap();
    for active in [true, false] {
        server
            .emit_signal(
                None::<&str>,
                "/org/freedesktop/login1",
                "org.freedesktop.login1.Manager",
                "PrepareForShutdown",
                &active,
            )
            .unwrap();
        assert_eq!(events.recv_timeout(Duration::from_secs(5)).unwrap(), active);
    }
    // A malformed event is skipped, not forwarded and not fatal.
    server
        .emit_signal(
            None::<&str>,
            "/org/freedesktop/login1",
            "org.freedesktop.login1.Manager",
            "PrepareForShutdown",
            &"not a bool",
        )
        .unwrap();
    server
        .emit_signal(
            None::<&str>,
            "/org/freedesktop/login1",
            "org.freedesktop.login1.Manager",
            "PrepareForShutdown",
            &true,
        )
        .unwrap();
    assert!(events.recv_timeout(Duration::from_secs(5)).unwrap());

    // The channel closes when the bus connection ends.
    drop(server);
    drop(bus);
    assert!(events.recv_timeout(Duration::from_secs(10)).is_err());
}
