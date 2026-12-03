//! `Parallelizer` (`pkg/scheduler/framework/parallelize/parallelism.go`) on
//! top of a port of `workqueue.ParallelizeUntil`
//! (`staging/src/k8s.io/client-go/util/workqueue/parallelizer.go`).
//!
//! Runs N independent pieces of work on up to `parallelism` workers, handing
//! out chunks of `chunkSizeFor(n, parallelism)` pieces, and records the
//! worker count in the `goroutines{operation}` gauge for the duration.
//!
//! Slice 1 of #4861: the primitive. The Filter/Score/PreScore/preemption call
//! sites (schedule_one.go:694, framework.go:1300/1331/1350,
//! preemption.go:472/605/819) still run sequentially.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// `DefaultParallelism` (parallelism.go:28).
pub const DEFAULT_PARALLELISM: usize = 16;

/// `chunkSizeFor` (parallelism.go:44-54): `max(1, min(sqrt(n), n/parallelism + 1))`.
pub fn chunk_size_for(n: usize, parallelism: usize) -> usize {
    let mut s = (n as f64).sqrt() as usize;
    let r = n / parallelism.max(1) + 1;
    if s > r {
        s = r;
    } else if s < 1 {
        s = 1;
    }
    s
}

/// `numWorkersForChunkSize` (parallelism.go:59-65).
pub fn num_workers_for_chunk_size(parallelism: usize, pieces: usize, chunk_size: usize) -> usize {
    let chunks = pieces.div_ceil(chunk_size);
    chunks.min(parallelism)
}

/// `parallelize.Parallelizer`.
#[derive(Clone, Copy, Debug)]
pub struct Parallelizer {
    parallelism: usize,
}

impl Default for Parallelizer {
    fn default() -> Self {
        Self::new(DEFAULT_PARALLELISM)
    }
}

impl Parallelizer {
    /// `NewParallelizer`.
    pub fn new(parallelism: usize) -> Self {
        Self { parallelism }
    }

    pub fn parallelism(&self) -> usize {
        self.parallelism
    }

    /// `Until` (parallelism.go:68-80): run `do_work_piece(0..pieces)` on up to
    /// `parallelism` workers. `operation` labels the `goroutines` gauge.
    pub fn until<F>(&self, pieces: usize, operation: &str, do_work_piece: F)
    where
        F: Fn(usize) + Sync,
    {
        self.until_cancellable(pieces, operation, &AtomicBool::new(false), do_work_piece);
    }

    /// `Until` with a context: workers stop picking up pieces once `cancelled`
    /// is set (`ParallelizeUntil`'s `case <-stop: return`).
    pub fn until_cancellable<F>(
        &self,
        pieces: usize,
        operation: &str,
        cancelled: &AtomicBool,
        do_work_piece: F,
    ) where
        F: Fn(usize) + Sync,
    {
        if pieces == 0 {
            return;
        }
        let chunk_size = chunk_size_for(pieces, self.parallelism);
        let workers = num_workers_for_chunk_size(self.parallelism, pieces, chunk_size);

        let gauge = crate::metrics::metrics()
            .goroutines
            .with_label_values(&[operation]);
        // "Calling single Add with workers' count is more efficient than
        // calling Inc or Dec per each work piece."
        gauge.add(workers as f64);
        struct Done<'a>(&'a prometheus::Gauge, f64);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                self.0.add(-self.1);
            }
        }
        let _done = Done(&gauge, workers as f64);

        let chunks = pieces.div_ceil(chunk_size);
        let next_chunk = AtomicUsize::new(0);
        let worker = || loop {
            let chunk = next_chunk.fetch_add(1, Ordering::Relaxed);
            if chunk >= chunks {
                return;
            }
            let start = chunk * chunk_size;
            let end = (start + chunk_size).min(pieces);
            for p in start..end {
                if cancelled.load(Ordering::Relaxed) {
                    return;
                }
                do_work_piece(p);
            }
        };
        if workers <= 1 {
            worker();
            return;
        }
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(worker);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    /// `TestChunkSize` (parallelism_test.go:25-54).
    #[test]
    fn chunk_size() {
        for (n, want) in [(32, 3), (16, 2), (1, 1), (0, 1)] {
            assert_eq!(chunk_size_for(n, DEFAULT_PARALLELISM), want, "n={n}");
        }
    }

    #[test]
    fn workers_never_exceed_chunks_or_parallelism() {
        assert_eq!(num_workers_for_chunk_size(16, 10, 3), 4);
        assert_eq!(num_workers_for_chunk_size(2, 100, 1), 2);
    }

    #[test]
    fn every_piece_runs_exactly_once() {
        let p = Parallelizer::new(4);
        let hits: Vec<AtomicU64> = (0..1000).map(|_| AtomicU64::new(0)).collect();
        p.until(hits.len(), "parallelize_test", |i| {
            hits[i].fetch_add(1, Ordering::SeqCst);
        });
        assert!(hits.iter().all(|h| h.load(Ordering::SeqCst) == 1));
    }

    #[test]
    fn zero_pieces_is_a_noop() {
        Parallelizer::default().until(0, "parallelize_test", |_| panic!("no work expected"));
    }

    #[test]
    fn cancellation_stops_new_pieces() {
        let p = Parallelizer::new(1);
        let cancelled = AtomicBool::new(false);
        let ran = AtomicUsize::new(0);
        p.until_cancellable(100, "parallelize_test", &cancelled, |i| {
            ran.fetch_add(1, Ordering::SeqCst);
            if i == 4 {
                cancelled.store(true, Ordering::SeqCst);
            }
        });
        assert_eq!(ran.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn goroutines_gauge_returns_to_zero() {
        let p = Parallelizer::new(4);
        p.until(64, "parallelize_gauge_test", |_| {});
        let g = crate::metrics::metrics()
            .goroutines
            .with_label_values(&["parallelize_gauge_test"]);
        assert_eq!(g.get(), 0.0);
    }
}
