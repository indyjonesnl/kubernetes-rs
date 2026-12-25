//! The kubelet's lock file (`--lock-file`, `--exit-on-lock-contention`):
//! `cmd/kubelet/app/server.go:629-645`, `pkg/util/flock/flock_unix.go` and
//! `watchForLockfileContention` (server_linux.go).

use anyhow::{anyhow, Context, Result};
use inotify::{Inotify, WatchMask};
use rustix::fs::{flock, FlockOperation, Mode, OFlags};
use tokio::sync::oneshot;

/// Resolves when another process opens or deletes the lock file.
pub type Contention = oneshot::Receiver<()>;

/// Lock `path`, if one is given, for the life of the process, waiting for its
/// current holder.
pub fn obtain(path: &str, exit_on_contention: bool) -> Result<Option<Contention>> {
    if path.is_empty() {
        if exit_on_contention {
            return Err(anyhow!(
                "cannot exit on lock file contention: no lock file specified"
            ));
        }
        return Ok(None);
    }
    tracing::info!(path, "Acquiring file lock");
    acquire(path).with_context(|| format!("unable to acquire file lock on \"{path}\""))?;
    if !exit_on_contention {
        return Ok(None);
    }
    tracing::info!(path, "Watching for inotify events");
    watch(path).map(Some)
}

/// `flock.Acquire`: the descriptor is never closed, so the lock is held until
/// the process exits.
fn acquire(path: &str) -> std::io::Result<()> {
    let fd = rustix::fs::open(
        path,
        OFlags::CREATE | OFlags::RDWR | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?;
    flock(&fd, FlockOperation::LockExclusive)?;
    std::mem::forget(fd);
    Ok(())
}

/// `watchForLockfileContention`: the first event, or a watch error, ends it.
fn watch(path: &str) -> Result<Contention> {
    let mut inotify = Inotify::init().context("Unable to create watcher for lockfile")?;
    inotify
        .watches()
        .add(path, WatchMask::OPEN | WatchMask::DELETE_SELF)
        .context("Unable to watch lockfile")?;
    let (done, contention) = oneshot::channel();
    std::thread::Builder::new()
        .name("lockfile-watch".into())
        .spawn(move || {
            let mut buffer = [0; 1024];
            match inotify.read_events_blocking(&mut buffer) {
                Ok(mut events) => tracing::info!(event = ?events.next(), "Inotify event"),
                Err(e) => tracing::error!("inotify watcher error: {e}"),
            }
            let _ = done.send(());
        })?;
    Ok(contention)
}
