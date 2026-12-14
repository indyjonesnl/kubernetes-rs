//! Ported from client-go `parallelizer_test.go` (TestParallelizeUntil,
//! TestParallelizeUntilChunkSize-style coverage, cancellation).

use kubernetes_rs_controller_core::parallelizer::{parallelize_until, Options};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn run(workers: usize, pieces: usize, chunk: usize) -> Vec<usize> {
    let hits: Vec<AtomicUsize> = (0..pieces).map(|_| AtomicUsize::new(0)).collect();
    parallelize_until(
        None,
        workers,
        pieces,
        |p| {
            hits[p].fetch_add(1, Ordering::SeqCst);
        },
        Options { chunk_size: chunk },
    );
    hits.iter().map(|h| h.load(Ordering::SeqCst)).collect()
}

#[test]
fn every_piece_runs_exactly_once() {
    for (workers, pieces, chunk) in [
        (1, 10, 0),
        (4, 100, 0),
        (8, 3, 0),
        (4, 100, 7),
        (4, 101, 25),
        (2, 5, 100),
    ] {
        assert!(
            run(workers, pieces, chunk).iter().all(|&h| h == 1),
            "{workers}/{pieces}/{chunk}"
        );
    }
}

#[test]
fn zero_pieces_is_a_noop() {
    parallelize_until(None, 4, 0, |_| panic!("must not run"), Options::default());
}

#[test]
fn stop_flag_halts_work() {
    let stop = AtomicBool::new(false);
    let done = AtomicUsize::new(0);
    parallelize_until(
        Some(&stop),
        1,
        1000,
        |_| {
            if done.fetch_add(1, Ordering::SeqCst) == 9 {
                stop.store(true, Ordering::SeqCst);
            }
        },
        Options::default(),
    );
    assert_eq!(done.load(Ordering::SeqCst), 10);
}

/// With no workers nothing runs (`min(workers, chunks)` goroutines, :60-67).
#[test]
fn zero_workers_runs_nothing() {
    parallelize_until(None, 0, 10, |_| panic!("must not run"), Options::default());
}

/// A stop flag that is already set runs no piece (the per-piece
/// `select { case <-stop: ... }` check, :72-77).
#[test]
fn pre_cancelled_runs_nothing() {
    let stop = std::sync::atomic::AtomicBool::new(true);
    parallelize_until(
        Some(&stop),
        4,
        100,
        |_| panic!("must not run"),
        Options { chunk_size: 7 },
    );
}
