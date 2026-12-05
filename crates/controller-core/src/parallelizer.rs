//! Port of `ParallelizeUntil`
//! (`staging/src/k8s.io/client-go/util/workqueue/parallelizer.go:46-90`).
//!
//! Runs `pieces` independent units of work on up to `workers` threads until
//! all are done or `stop` is set. Work is handed out in chunks of
//! `chunk_size` consecutive pieces (`WithChunkSize`, :38-42); the stop flag is
//! checked before every piece, as upstream's `select { case <-stop: ... }`.
//! Replaces upstream's `ctx.Done()` with a shared `AtomicBool`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// Options for [`parallelize_until`] (`workqueue.Options`).
#[derive(Debug, Clone, Copy, Default)]
pub struct Options {
    /// `WithChunkSize`: values below 1 are treated as 1.
    pub chunk_size: usize,
}

/// `ParallelizeUntil(ctx, workers, pieces, doWorkPiece, opts...)`.
///
/// Blocks until every worker has finished. A panic in `do_work_piece`
/// propagates to the caller after the other workers are joined, as upstream's
/// `defer utilruntime.HandleCrashWithContext(ctx)` re-panics (`ReallyCrash`
/// defaults to true, util/runtime/runtime.go).
pub fn parallelize_until<F>(
    stop: Option<&AtomicBool>,
    workers: usize,
    pieces: usize,
    do_work_piece: F,
    opts: Options,
) where
    F: Fn(usize) + Sync,
{
    if pieces == 0 {
        return;
    }
    let chunk_size = opts.chunk_size.max(1);
    let chunks = pieces.div_ceil(chunk_size);
    let workers = workers.min(chunks);
    let next = AtomicUsize::new(0);
    let run = || loop {
        let chunk = next.fetch_add(1, Ordering::Relaxed);
        if chunk >= chunks {
            return;
        }
        let start = chunk * chunk_size;
        let end = (start + chunk_size).min(pieces);
        for p in start..end {
            if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                return;
            }
            do_work_piece(p);
        }
    };
    std::thread::scope(|s| {
        for _ in 0..workers {
            s.spawn(run);
        }
    });
}
