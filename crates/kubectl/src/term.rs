//! The local terminal of `exec`/`attach -it`: `term.TTY.Safe` and
//! `MonitorSize` (`kubectl/pkg/util/term/{term,resize,resizeevents}.go`) with
//! the signal handling of `util/interrupt`, and `StreamOptions.SetupTTY`
//! (`cmd/exec/exec.go:261-311`).

use std::io::Write;

use serde::Serialize;

/// `remotecommand.TerminalSize`, as the resize stream encodes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct TerminalSize {
    pub width: u16,
    pub height: u16,
}

/// `SetupTTY`: whether to ask for a TTY (and put the terminal in raw mode).
/// `-t` needs `-i` and a terminal on stdin.
pub fn setup_tty(stdin: bool, tty: bool, quiet: bool, err_out: &mut dyn Write) -> bool {
    if !stdin || !tty {
        return false;
    }
    if std::io::IsTerminal::is_terminal(&std::io::stdin()) {
        return true;
    }
    if !quiet {
        let _ = writeln!(
            err_out,
            "Unable to use a TTY - input is not a terminal or the right kind of file"
        );
    }
    false
}

/// stdin read on a thread of its own: a read of a terminal cannot be
/// cancelled, and one on the runtime's blocking pool would hold `kubectl` open
/// after the session ended until a key was pressed.
pub fn stdin() -> tokio::io::DuplexStream {
    let (reader, mut writer) = tokio::io::duplex(8192);
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let mut input = std::io::stdin().lock();
        let mut buf = [0u8; 8192];
        loop {
            let n = match std::io::Read::read(&mut input, &mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    eprintln!("websocket stdin read error: {e}");
                    break;
                }
            };
            let write = tokio::io::AsyncWriteExt::write_all(&mut writer, &buf[..n]);
            if runtime.block_on(write).is_err() {
                break;
            }
        }
    });
    reader
}

#[cfg(unix)]
pub use unix::Raw;

/// The width of stdout's terminal, if it is one: `GetWinsize` of
/// `moby/term` (`term_unix.go`, `term_windows.go`).
pub fn stdout_width() -> Option<u16> {
    #[cfg(unix)]
    {
        unix::size().map(|s| s.width)
    }
    #[cfg(windows)]
    {
        windows::width()
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

/// The columns of a console window whose edges are both inclusive.
#[cfg(any(windows, test))]
fn window_width(left: i16, right: i16) -> u16 {
    (i32::from(right) - i32::from(left) + 1) as u16
}

#[cfg(windows)]
mod windows {
    use windows_sys::Win32::System::Console::{
        GetConsoleScreenBufferInfo, GetStdHandle, CONSOLE_SCREEN_BUFFER_INFO, STD_OUTPUT_HANDLE,
    };

    /// `getWinsize`: the visible window, not the screen buffer. `None` when
    /// stdout is not a console.
    pub(super) fn width() -> Option<u16> {
        // SAFETY: an all-zero CONSOLE_SCREEN_BUFFER_INFO is a valid value.
        let mut info: CONSOLE_SCREEN_BUFFER_INFO = unsafe { std::mem::zeroed() };
        // SAFETY: `info` is writable; a bad handle makes the call fail.
        let ok = unsafe { GetConsoleScreenBufferInfo(GetStdHandle(STD_OUTPUT_HANDLE), &mut info) };
        (ok != 0).then(|| super::window_width(info.srWindow.Left, info.srWindow.Right))
    }
}

#[cfg(unix)]
mod unix {
    use super::TerminalSize;
    use std::os::fd::RawFd;
    use std::sync::atomic::{AtomicPtr, Ordering};
    use tokio::signal::unix::{signal, SignalKind};
    use tokio::sync::mpsc;

    const STDIN: RawFd = 0;
    const STDOUT: RawFd = 1;

    /// `interrupt.terminationSignals`.
    const TERMINATION: [libc::c_int; 4] =
        [libc::SIGHUP, libc::SIGINT, libc::SIGTERM, libc::SIGQUIT];

    /// The state the termination handler restores. Leaked, one per session: a
    /// handler on another thread may still be reading it after the session.
    static SAVED: AtomicPtr<libc::termios> = AtomicPtr::new(std::ptr::null_mut());

    fn restore() {
        let saved = SAVED.load(Ordering::SeqCst);
        if !saved.is_null() {
            // SAFETY: a leaked state tcgetattr returned for this descriptor;
            // tcsetattr is async-signal-safe.
            unsafe { libc::tcsetattr(STDIN, libc::TCSANOW, saved) };
        }
    }

    /// `Handler.Signal`: restore the terminal, then the default `os.Exit(1)`.
    extern "C" fn on_termination(_: libc::c_int) {
        restore();
        // SAFETY: _exit is async-signal-safe.
        unsafe { libc::_exit(1) };
    }

    /// `term.MakeRaw` (moby/term): `cfmakeraw`.
    fn make_raw() -> std::io::Result<()> {
        // SAFETY: an all-zero termios is a valid value for tcgetattr to fill.
        let mut state: libc::termios = unsafe { std::mem::zeroed() };
        // SAFETY: `state` is writable.
        if unsafe { libc::tcgetattr(STDIN, &mut state) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let mut raw = state;
        // SAFETY: `raw` is a termios tcgetattr filled.
        unsafe { libc::cfmakeraw(&mut raw) };
        SAVED.store(Box::into_raw(Box::new(state)), Ordering::SeqCst);
        // SAFETY: as above.
        if unsafe { libc::tcsetattr(STDIN, libc::TCSANOW, &raw) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    /// `signal.Notify` with the `signal.Stop` of `Handler.Run`: the actions
    /// the termination signals had before come back when this is dropped.
    struct Notify(Vec<(libc::c_int, libc::sigaction)>);

    impl Notify {
        fn new() -> std::io::Result<Self> {
            let mut notify = Self(Vec::new());
            for signal in TERMINATION {
                // SAFETY: an all-zero sigaction is valid: no flags, empty mask.
                let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
                action.sa_sigaction =
                    on_termination as extern "C" fn(libc::c_int) as libc::sighandler_t;
                // SAFETY: as above, filled by sigaction.
                let mut before: libc::sigaction = unsafe { std::mem::zeroed() };
                // SAFETY: the handler only calls async-signal-safe functions.
                if unsafe { libc::sigaction(signal, &action, &mut before) } != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                notify.0.push((signal, before));
            }
            Ok(notify)
        }
    }

    impl Drop for Notify {
        fn drop(&mut self) {
            for (signal, before) in &self.0 {
                // SAFETY: the action sigaction returned for this signal.
                unsafe { libc::sigaction(*signal, before, std::ptr::null_mut()) };
            }
        }
    }

    /// `GetSize(t.Out)`: `None` when stdout is not a terminal.
    pub(super) fn size() -> Option<TerminalSize> {
        // SAFETY: an all-zero winsize is valid, and TIOCGWINSZ fills it.
        let mut ws: libc::winsize = unsafe { std::mem::zeroed() };
        // SAFETY: `ws` is writable.
        if unsafe { libc::ioctl(STDOUT, libc::TIOCGWINSZ, &mut ws) } != 0 {
            return None;
        }
        Some(TerminalSize {
            width: ws.ws_col,
            height: ws.ws_row,
        })
    }

    /// A raw terminal; dropping it restores the previous state.
    pub struct Raw {
        /// The size now, then one for every `SIGWINCH`.
        pub sizes: Option<mpsc::Receiver<TerminalSize>>,
        resize: tokio::task::JoinHandle<()>,
        _notify: Notify,
    }

    impl Raw {
        /// `None` when stdin is not a terminal (`TTY.Safe` then just runs).
        /// `nudge_size`: send the size one larger before the real one.
        pub fn enter(nudge_size: bool) -> std::io::Result<Option<Self>> {
            if !std::io::IsTerminal::is_terminal(&std::io::stdin()) {
                return Ok(None);
            }
            // Listen before the first size goes out, so no change is missed.
            let mut winch = signal(SignalKind::window_change())?;
            let notify = Notify::new()?;
            make_raw()?;
            let (tx, sizes) = mpsc::channel(2);
            if let Some(size) = size() {
                if nudge_size {
                    let _ = tx.try_send(TerminalSize {
                        width: size.width.saturating_add(1),
                        height: size.height.saturating_add(1),
                    });
                }
                let _ = tx.try_send(size);
            }
            let resize = tokio::spawn(async move {
                while winch.recv().await.is_some() {
                    // As upstream, a size nobody has room for is dropped.
                    if let Some(size) = size() {
                        let _ = tx.try_send(size);
                    }
                }
            });
            Ok(Some(Self {
                sizes: Some(sizes),
                resize,
                _notify: notify,
            }))
        }
    }

    impl Drop for Raw {
        fn drop(&mut self) {
            self.resize.abort();
            restore();
        }
    }
}

/// No raw mode or resize events off unix.
#[cfg(not(unix))]
pub struct Raw {
    pub sizes: Option<tokio::sync::mpsc::Receiver<TerminalSize>>,
}

#[cfg(not(unix))]
impl Raw {
    pub fn enter(_nudge_size: bool) -> std::io::Result<Option<Self>> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::window_width;

    #[test]
    fn window_width_counts_both_edges() {
        assert_eq!(window_width(0, 79), 80);
        assert_eq!(window_width(40, 159), 120);
    }
}
