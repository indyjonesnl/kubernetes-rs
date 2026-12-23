//! `Parallelizer` (`pkg/scheduler/framework/parallelize/parallelism.go`) over a
//! port of `workqueue.ParallelizeUntil`
//! (`staging/src/k8s.io/client-go/util/workqueue/parallelizer.go`). These used to
//! sit in `src/parallelize.rs`, where `test = false` for this crate's lib
//! target meant they never ran.

use kubernetes_rs_scheduler::metrics::metrics;
use kubernetes_rs_scheduler::parallelize::{
    chunk_size_for, num_workers_for_chunk_size, Parallelizer, DEFAULT_PARALLELISM,
};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

fn gauge(operation: &str) -> f64 {
    metrics().goroutines.with_label_values(&[operation]).get()
}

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
    assert_eq!(gauge("parallelize_gauge_test"), 0.0);
}

/// `ParallelizeUntil` caps the workers at the number of chunks.
#[test]
fn parallelism_above_pieces_runs_each_piece_once() {
    let p = Parallelizer::new(16);
    let hits: Vec<AtomicU64> = (0..3).map(|_| AtomicU64::new(0)).collect();
    p.until(hits.len(), "parallelize_test", |i| {
        hits[i].fetch_add(1, Ordering::SeqCst);
    });
    assert!(hits.iter().all(|h| h.load(Ordering::SeqCst) == 1));
    assert_eq!(num_workers_for_chunk_size(16, 3, chunk_size_for(3, 16)), 3);
}

#[test]
fn chunk_size_one_through_until() {
    // chunkSizeFor(1, 16) == 1: one chunk, one worker, one piece.
    assert_eq!(chunk_size_for(1, DEFAULT_PARALLELISM), 1);
    let ran = AtomicUsize::new(0);
    Parallelizer::default().until(1, "parallelize_test", |i| {
        assert_eq!(i, 0);
        ran.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(ran.load(Ordering::SeqCst), 1);
}

/// Several workers: once a piece cancels, the pieces already running finish
/// and no worker starts another (`case <-stop: return`). Pieces other than 0
/// wait for the cancellation, so at most one piece per worker can have been
/// started.
#[test]
fn cancellation_stops_every_worker() {
    let workers = 4;
    let p = Parallelizer::new(workers);
    let cancelled = AtomicBool::new(false);
    let ran = AtomicUsize::new(0);
    p.until_cancellable(10_000, "parallelize_test", &cancelled, |i| {
        if i == 0 {
            cancelled.store(true, Ordering::Release);
        } else {
            while !cancelled.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
        }
        ran.fetch_add(1, Ordering::SeqCst);
    });
    let ran = ran.load(Ordering::SeqCst);
    assert!((1..=workers).contains(&ran), "ran {ran} pieces");
}

/// `defer utilruntime.HandleCrashWithContext(ctx)` with `ReallyCrash`: the
/// panic is logged and re-raised in the caller with its original payload, and
/// the gauge still returns to zero.
#[test]
fn worker_panic_propagates_and_gauge_recovers() {
    let p = Parallelizer::new(4);
    let result = std::panic::catch_unwind(|| {
        p.until(64, "parallelize_panic_test", |i| {
            if i == 3 {
                panic!("boom at piece 3");
            }
        });
    });
    let panic = result.expect_err("the worker panic must reach the caller");
    assert_eq!(
        panic.downcast_ref::<&str>().copied(),
        Some("boom at piece 3")
    );
    assert_eq!(gauge("parallelize_panic_test"), 0.0);
}

/// The single-worker path re-raises too.
#[test]
fn single_worker_panic_propagates() {
    let result = std::panic::catch_unwind(|| {
        Parallelizer::new(1).until(5, "parallelize_panic_single_test", |_| {
            panic!("inline boom")
        });
    });
    let panic = result.expect_err("the panic must reach the caller");
    assert_eq!(panic.downcast_ref::<&str>().copied(), Some("inline boom"));
    assert_eq!(gauge("parallelize_panic_single_test"), 0.0);
}

/// A single worker runs on the calling thread (documented deviation from
/// ParallelizeUntil, which always starts a goroutine).
#[test]
fn single_worker_runs_on_the_calling_thread() {
    let caller = std::thread::current().id();
    Parallelizer::new(1).until(5, "parallelize_test", |_| {
        assert_eq!(std::thread::current().id(), caller);
    });
}

#[test]
#[should_panic(expected = "parallelism must be greater than 0")]
fn zero_parallelism_is_rejected() {
    let _ = Parallelizer::new(0);
}

/// `chunkSizeFor` divides by `parallelism`: 0 panics, as the Go integer
/// division does.
#[test]
#[should_panic]
fn chunk_size_for_zero_parallelism_panics() {
    let _ = chunk_size_for(10, 0);
}

/// An inlined worker panic.
#[inline(never)]
fn explode_here() {
    panic!("exploded");
}

#[derive(Clone, Default)]
struct LogBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `logPanic` logs the stack trace of where the panic happened: the logged
/// `stacktrace` names the function that panicked, which a trace taken after
/// unwinding (at the catch site) would not.
#[test]
fn panic_log_carries_the_panic_site_stacktrace() {
    // The other panic tests reach the same `tracing::error!` with no
    // subscriber, and a callsite first registered by one of them while the
    // scoped subscriber below is being installed stays cached as "never". A
    // global subscriber that discards everything is always interested.
    let _ = tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_writer(std::io::sink)
            .finish(),
    );
    let buf = LogBuf::default();
    let writer = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let result = tracing::subscriber::with_default(subscriber, || {
        std::panic::catch_unwind(|| {
            // One worker runs on this thread, where the subscriber is set.
            Parallelizer::new(1).until(1, "parallelize_trace_test", |_| explode_here());
        })
    });
    assert!(result.is_err());
    let log = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains("Observed a panic"), "{log}");
    assert!(log.contains("exploded"), "{log}");
    assert!(log.contains("stacktrace"), "{log}");
    assert!(log.contains("explode_here"), "{log}");
}
