//! Limits a component sets on its own process.
//!
//! - [`apply_oom_score_adj_at`]: `applyOOMScoreAdj(0, value)`
//!   (pkg/util/oom/oom_linux.go:50-82).
//! - [`set_num_files`]: `rlimit.SetNumFiles` (pkg/util/rlimit/rlimit_linux.go).

use std::path::Path;
use std::time::Duration;

/// Write `value` to `<proc_root>/self/oom_score_adj` (`proc_root` is `/proc`),
/// `maxTries = 2`.
pub fn apply_oom_score_adj_at(proc_root: &Path, value: i32) -> std::io::Result<()> {
    let path = proc_root.join("self").join("oom_score_adj");
    let mut last = None;
    for i in 0..2 {
        match std::fs::write(&path, value.to_string()) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::debug!(path = %path.display(), "oom_score_adj file does not exist");
                return Err(e);
            }
            Err(e) => {
                last = Some(e);
                if i == 0 {
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }
    Err(last.expect("two attempts were made"))
}

/// Set the soft and hard `RLIMIT_NOFILE` to `max_open_files`.
#[cfg(target_os = "linux")]
pub fn set_num_files(max_open_files: u64) -> std::io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: max_open_files as libc::rlim_t,
        rlim_max: max_open_files as libc::rlim_t,
    };
    // SAFETY: `limit` is a valid rlimit that outlives the call.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Unsupported outside Linux (rlimit_unsupported.go).
#[cfg(not(target_os = "linux"))]
pub fn set_num_files(_max_open_files: u64) -> std::io::Result<()> {
    Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
}
