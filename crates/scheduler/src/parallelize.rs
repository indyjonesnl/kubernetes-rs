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
    // Divides by `parallelism` as upstream does: 0 panics (Go: integer divide
    // by zero) instead of being silently replaced by 1.
    let r = n / parallelism + 1;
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
    /// `NewParallelizer`. Upstream takes any `int` and a 0 only fails later,
    /// when `chunkSizeFor` divides by it (the scheduler config validates
    /// `parallelism > 0`); a 0 is rejected here, where it is created.
    pub fn new(parallelism: usize) -> Self {
        assert!(parallelism > 0, "parallelism must be greater than 0");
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
    /// is set (`ParallelizeUntil`'s `case <-stop: return`). A canceller should
    /// store with `Release` (or stronger): the flag is loaded with `Acquire`.
    ///
    /// A panic in `do_work_piece` is logged and re-raised in the caller, as
    /// `defer utilruntime.HandleCrashWithContext(ctx)` does with
    /// `ReallyCrash = true` (runtime.go `handleCrash`).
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
        let run = || loop {
            let chunk = next_chunk.fetch_add(1, Ordering::Relaxed);
            if chunk >= chunks {
                return;
            }
            let start = chunk * chunk_size;
            let end = (start + chunk_size).min(pieces);
            for p in start..end {
                if cancelled.load(Ordering::Acquire) {
                    return;
                }
                do_work_piece(p);
            }
        };
        // `defer utilruntime.HandleCrashWithContext(ctx)`: log the panic and
        // keep its payload; it is re-raised below once every worker has
        // finished (`ReallyCrash`). `thread::scope` would replace the payload
        // with "a scoped thread panicked".
        let first_panic: std::sync::Mutex<Option<Box<dyn std::any::Any + Send>>> =
            std::sync::Mutex::new(None);
        let worker = || {
            install_panic_hook();
            let _in_worker = InWorker::enter();
            if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
                // `logPanic` (runtime.go:119-144): the panic and the stack
                // trace of where it happened, capped at 64 KiB. The trace was
                // taken by the panic hook, before unwinding; the catch-site
                // fallback only runs if another hook replaced ours.
                let stacktrace = PANIC_STACKTRACE
                    .with(|s| s.borrow_mut().take())
                    .unwrap_or_else(capture_stacktrace);
                tracing::error!(
                    operation,
                    panic = %panic_message(panic.as_ref()),
                    %stacktrace,
                    "Observed a panic"
                );
                first_panic
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get_or_insert(panic);
            }
        };
        // Deliberate deviation: ParallelizeUntil always starts worker
        // goroutines while its caller waits in `wg.Wait()`. With a single
        // worker the caller would only wait, so the worker runs on the
        // calling thread instead of paying for a thread.
        if workers <= 1 {
            worker();
        } else {
            std::thread::scope(|s| {
                for _ in 0..workers {
                    s.spawn(worker);
                }
            });
        }
        if let Some(panic) = first_panic.into_inner().unwrap_or_else(|e| e.into_inner()) {
            std::panic::resume_unwind(panic);
        }
    }
}

/// `const size = 64 << 10` (runtime.go:130): the stack trace is capped.
const MAX_STACKTRACE: usize = 64 << 10;

thread_local! {
    /// Set while the thread runs a [`Parallelizer`] worker, so the panic hook
    /// only pays for a backtrace on panics `HandleCrash` would log.
    static IN_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The stack trace the panic hook took at the panic site, before unwinding.
    static PANIC_STACKTRACE: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

struct InWorker(bool);

impl InWorker {
    fn enter() -> Self {
        Self(IN_WORKER.with(|w| w.replace(true)))
    }
}

impl Drop for InWorker {
    fn drop(&mut self) {
        IN_WORKER.with(|w| w.set(self.0));
    }
}

fn capture_stacktrace() -> String {
    let mut stacktrace = std::backtrace::Backtrace::force_capture().to_string();
    let mut end = stacktrace.len().min(MAX_STACKTRACE);
    while !stacktrace.is_char_boundary(end) {
        end -= 1;
    }
    stacktrace.truncate(end);
    stacktrace
}

/// Go's `logPanic` runs while the panicking goroutine's stack is still intact
/// (`runtime.Stack`). Rust has unwound by the time `catch_unwind` returns, so
/// the stack trace has to be taken in the panic hook. The hook is installed
/// once, chains to the hook that was installed before it (so the panic message
/// and location are still reported as before), and only captures on threads
/// running a worker.
fn install_panic_hook() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if IN_WORKER.with(|w| w.get()) {
                let stacktrace = capture_stacktrace();
                PANIC_STACKTRACE.with(|s| *s.borrow_mut() = Some(stacktrace));
            }
            previous(info);
        }));
    });
}

/// The text of a panic payload (`&str` or `String`, what `panic!` produces).
fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}
