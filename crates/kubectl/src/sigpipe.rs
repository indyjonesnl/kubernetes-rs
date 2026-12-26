//! Go's `SIGPIPE` rule, which upstream kubectl runs under (os/signal,
//! "SIGPIPE"): a write to file descriptor 1 or 2 of a broken pipe ends the
//! process with the signal; on any other descriptor it only returns `EPIPE`.
//!
//! As in Go (`os.File.Write` calls `epipecheck`, src/os/file_unix.go) the check
//! is made where the descriptor is known, on the write itself: a signal handler
//! is not told which descriptor raised it. The Rust runtime already ignores
//! `SIGPIPE`, and these definitions of libc's `write` and `writev` take its
//! place for the whole program, so `println!`, the panic message and every
//! other writer of this binary go through them.
//!
//! A module of each binary, not of the library: nothing else may inherit it.

/// Go's `epipecheck`, with `sigpipe`/`dieFromSignal` (src/runtime/signal_unix.go).
#[cfg(target_os = "linux")]
fn epipecheck(fd: libc::c_int, written: libc::c_long) -> libc::ssize_t {
    if written < 0
        && (fd == libc::STDOUT_FILENO || fd == libc::STDERR_FILENO)
        && std::io::Error::last_os_error().raw_os_error() == Some(libc::EPIPE)
    {
        // SAFETY: plain libc calls; `set` is initialised by `sigemptyset`.
        unsafe {
            libc::signal(libc::SIGPIPE, libc::SIG_DFL);
            let mut set: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut set);
            libc::sigaddset(&mut set, libc::SIGPIPE);
            libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut());
            libc::raise(libc::SIGPIPE);
            // The signal did not end the process (PID 1 of a namespace).
            libc::_exit(2);
        }
    }
    written as libc::ssize_t
}

/// # Safety
/// As write(2): `buf` must be readable for `count` bytes.
#[cfg(target_os = "linux")]
#[no_mangle]
pub unsafe extern "C" fn write(
    fd: libc::c_int,
    buf: *const libc::c_void,
    count: libc::size_t,
) -> libc::ssize_t {
    epipecheck(fd, libc::syscall(libc::SYS_write, fd, buf, count))
}

/// # Safety
/// As writev(2): `iov` must hold `count` readable buffers.
#[cfg(target_os = "linux")]
#[no_mangle]
pub unsafe extern "C" fn writev(
    fd: libc::c_int,
    iov: *const libc::iovec,
    count: libc::c_int,
) -> libc::ssize_t {
    epipecheck(fd, libc::syscall(libc::SYS_writev, fd, iov, count))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::{ErrorKind, IoSlice, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, ExitStatus};

    const CHILD: &str = "KUBECTL_SIGPIPE_TEST_CHILD";

    /// Runs `body` in a copy of this test binary, with descriptor 1 a pipe
    /// that has no reader.
    fn with_broken_stdout(test: &str, body: fn()) -> Option<ExitStatus> {
        if std::env::var_os(CHILD).is_some() {
            let (reader, writer) = std::io::pipe().unwrap();
            drop(reader);
            // SAFETY: both descriptors are open; the child ends right here.
            unsafe {
                assert_eq!(libc::dup2(writer.as_raw_fd(), 1), 1);
                body();
                libc::_exit(42);
            }
        }
        let name = format!("sigpipe::tests::{test}");
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap()
            .status;
        Some(status)
    }

    fn assert_epipe(mut writer: impl Write) {
        let error = writer.write(b"x").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::BrokenPipe);
        let error = writer.write_vectored(&[IoSlice::new(b"x")]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::BrokenPipe);
    }

    #[test]
    fn other_descriptors_return_epipe_while_stdout_is_broken() {
        let status = with_broken_stdout(
            "other_descriptors_return_epipe_while_stdout_is_broken",
            || {
                let (reader, writer) = std::io::pipe().unwrap();
                drop(reader);
                assert_epipe(writer);
                let (socket, peer) = UnixStream::pair().unwrap();
                drop(peer);
                assert_epipe(socket);
            },
        );
        assert_eq!(status.unwrap().code(), Some(42));
    }

    #[test]
    fn a_vectored_write_to_stdout_raises_sigpipe() {
        let status = with_broken_stdout("a_vectored_write_to_stdout_raises_sigpipe", || {
            let iov = libc::iovec {
                iov_base: b"x".as_ptr() as *mut libc::c_void,
                iov_len: 1,
            };
            // SAFETY: one valid buffer.
            unsafe { libc::writev(1, &iov, 1) };
        });
        assert_eq!(status.unwrap().signal(), Some(libc::SIGPIPE));
    }
}
