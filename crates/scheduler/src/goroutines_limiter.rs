//! `goroutinesLimiter` (`pkg/scheduler/backend/api_dispatcher/goroutines_limiter.go`):
//! bounds the number of API calls the `APIDispatcher` runs concurrently.
//!
//! Slice of #4931 (the dispatcher). Go blocks on a `sync.Cond`; here
//! [`GoroutinesLimiter::acquire`] is async and wakes on a [`tokio::sync::Notify`].

use std::sync::Mutex;

use tokio::sync::Notify;

#[derive(Default)]
struct State {
    closed: bool,
    /// "the current number of goroutines allowed to run".
    goroutines: usize,
}

/// `goroutinesLimiter`.
pub struct GoroutinesLimiter {
    state: Mutex<State>,
    cond: Notify,
    /// "the maximum number of goroutines that can be dispatched concurrently".
    max_goroutines: usize,
}

impl GoroutinesLimiter {
    /// `newGoroutinesLimiter`.
    pub fn new(max_goroutines: usize) -> Self {
        Self {
            state: Mutex::new(State::default()),
            cond: Notify::new(),
            max_goroutines,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `acquire`: reserve a slot, waiting until one is free. Returns `false` if
    /// the limiter was closed while the limit was reached. Pair every `true`
    /// with a [`GoroutinesLimiter::release`].
    pub async fn acquire(&self) -> bool {
        loop {
            // Register interest before checking so a release between the check
            // and the await is not lost (the `sync.Cond` loop's job in Go).
            let notified = self.cond.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut s = self.lock();
                if s.goroutines < self.max_goroutines {
                    s.goroutines += 1;
                    return true;
                }
                if s.closed {
                    return false;
                }
            }
            notified.await;
        }
    }

    /// `release`: "decrements the active goroutine count".
    pub fn release(&self) {
        self.lock().goroutines -= 1;
        self.cond.notify_waiters();
    }

    /// `close`: shut the limiter down; blocked and later `acquire`s at the limit
    /// return `false`.
    pub fn close(&self) {
        self.lock().closed = true;
        self.cond.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::timeout;

    /// `TestGoroutinesLimiter` "Two goroutines are correctly acquired".
    #[tokio::test]
    async fn two_goroutines_are_acquired() {
        let l = GoroutinesLimiter::new(2);
        assert!(l.acquire().await);
        assert!(l.acquire().await);
    }

    /// "Goroutine is acquired after releasing".
    #[tokio::test]
    async fn acquired_after_release() {
        let l = Arc::new(GoroutinesLimiter::new(1));
        assert!(l.acquire().await);
        let l2 = l.clone();
        let h = tokio::spawn(async move { l2.acquire().await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!h.is_finished(), "acquire must block at the limit");
        l.release();
        assert!(timeout(Duration::from_millis(100), h)
            .await
            .unwrap()
            .unwrap());
    }

    /// "Acquiring terminates when limiter is closed".
    #[tokio::test]
    async fn close_unblocks_acquire() {
        let l = Arc::new(GoroutinesLimiter::new(1));
        assert!(l.acquire().await);
        let l2 = l.clone();
        let h = tokio::spawn(async move { l2.acquire().await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!h.is_finished(), "acquire must block at the limit");
        l.close();
        assert!(!timeout(Duration::from_millis(100), h)
            .await
            .unwrap()
            .unwrap());
    }
}
