//! Image pullers: port of `pkg/kubelet/images/puller.go`.
//!
//! `EnsureImageExists` hands every pull to an `imagePuller`
//! (`image_manager.go:86-94`): the serial puller (`newSerialImagePuller`) runs
//! one pull at a time, the parallel puller (`newParallelImagePuller`) runs them
//! concurrently, bounded by `maxParallelImagePulls` when that is >= 1.
//! [`ImagePuller::new`] makes the same choice from
//! `KubeletConfiguration.serializeImagePulls` / `maxParallelImagePulls`.
//!
//! Deviations from Go, all forced by Rust ownership rather than behaviour:
//! - Go sends the result on a `pullChan`; here [`ImagePuller::pull_image`]
//!   returns it.
//! - `serialImagePuller` is a goroutine draining a `maxImagePullRequests = 10`
//!   channel (`puller.go:79-90`). The service here is borrowed per call, so
//!   the goroutine is replaced by a one-permit FIFO tokio semaphore (the same
//!   single consumer and arrival order) behind an admission semaphore of
//!   `maxImagePullRequests + 1` permits: one request being processed plus
//!   10 queued; further callers block on admission, as a send on the full Go
//!   channel does (`puller.go:96-108`).
//! - `throttleImagePulling` (qps/burst) is not part of this slice.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// `maxImagePullRequests` (`puller.go:79`): queued serial pull requests.
pub const MAX_IMAGE_PULL_REQUESTS: usize = 10;

/// The pull-relevant half of `kubecontainer.ImageService`, bound to one image
/// spec (and its credentials / sandbox config) by the implementor.
pub trait ImageService {
    /// `TrackedAuthConfig` of the credentials the pull used.
    type Creds;

    /// `ImageService.PullImage`: the image ref and the credentials used.
    fn pull_image(
        &mut self,
    ) -> impl Future<Output = anyhow::Result<(String, Option<Self::Creds>)>> + Send;

    /// `ImageService.GetImageSize`: best effort, errors are the caller's to
    /// turn into 0.
    fn get_image_size(&mut self) -> impl Future<Output = u64> + Send;
}

/// `pullResult` (`puller.go:31-37`).
#[derive(Debug)]
pub struct PullResult<C> {
    pub image_ref: String,
    pub image_size: u64,
    pub err: Option<anyhow::Error>,
    /// Does not include the time spent waiting for a token / turn; includes
    /// getting the image size (as in Go).
    pub pull_duration: Duration,
    pub credentials_used: Option<C>,
}

/// `imagePuller`: `parallelImagePuller` or `serialImagePuller`.
#[derive(Debug, Clone)]
pub enum ImagePuller {
    /// `tokens == nil` is unbounded.
    Parallel { tokens: Option<Arc<Semaphore>> },
    Serial {
        queue: Arc<Semaphore>,
        /// The `pullRequests` channel capacity plus the request the worker
        /// has taken out of it.
        admission: Arc<Semaphore>,
    },
}

impl ImagePuller {
    /// `NewImageManager`'s choice (`image_manager.go:90-95`).
    pub fn new(serialized: bool, max_parallel_image_pulls: Option<i32>) -> Self {
        if serialized {
            Self::new_serial()
        } else {
            Self::new_parallel(max_parallel_image_pulls)
        }
    }

    /// `newParallelImagePuller` (`puller.go:46-51`): nil or < 1 is unbounded.
    pub fn new_parallel(max_parallel_image_pulls: Option<i32>) -> Self {
        match max_parallel_image_pulls {
            Some(n) if n >= 1 => Self::Parallel {
                tokens: Some(Arc::new(Semaphore::new(n as usize))),
            },
            _ => Self::Parallel { tokens: None },
        }
    }

    /// `newSerialImagePuller` (`puller.go:86-90`).
    pub fn new_serial() -> Self {
        Self::Serial {
            queue: Arc::new(Semaphore::new(1)),
            admission: Arc::new(Semaphore::new(MAX_IMAGE_PULL_REQUESTS + 1)),
        }
    }

    /// `pullImage` (`puller.go:53-76` parallel, `:111-131` serial): wait for a
    /// token / turn, pull, then best-effort fetch the image size when the pull
    /// returned a non-empty ref.
    pub async fn pull_image<S: ImageService>(&self, service: &mut S) -> PullResult<S::Creds> {
        // Serial: block while the request channel is full (`puller.go:96-108`).
        let _admitted = match self {
            Self::Serial { admission, .. } => admission.acquire().await.ok(),
            Self::Parallel { .. } => None,
        };
        let gate = match self {
            Self::Parallel { tokens } => tokens,
            Self::Serial { queue, .. } => &Some(queue.clone()),
        };
        // The semaphore is never closed, so acquire cannot fail.
        let _permit = match gate {
            Some(s) => s.acquire().await.ok(),
            None => None,
        };
        let start = Instant::now();
        let (image_ref, creds, err) = match service.pull_image().await {
            Ok((r, c)) => (r, c, None),
            Err(e) => (String::new(), None, Some(e)),
        };
        let image_size = if err.is_none() && !image_ref.is_empty() {
            service.get_image_size().await
        } else {
            0
        };
        PullResult {
            image_ref,
            image_size,
            err,
            pull_duration: start.elapsed(),
            credentials_used: creds,
        }
    }
}

#[cfg(test)]
mod tests {
    //! Ports the intent of `TestParallelPuller` / `TestSerializedPuller`
    //! (`image_manager_test.go:885-957`): the table drives `EnsureImageExists`
    //! through each puller and expects identical results. Upstream has no
    //! test of the concurrency bound itself, so the bound tests below are
    //! additions that pin `puller.go`'s semantics.
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Default)]
    struct Probe {
        running: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        order: Arc<std::sync::Mutex<Vec<u32>>>,
        /// Holds every pull until this many are in flight, so a peak does
        /// not depend on scheduling (the fake runtime's blocked pulls in
        /// `TestMaxParallelImagePullsLimit`, `image_manager_test.go:1127`).
        overlap: Option<Arc<tokio::sync::Barrier>>,
    }

    struct Fake {
        id: u32,
        probe: Probe,
        result: Result<&'static str, &'static str>,
        sizes: Arc<AtomicUsize>,
    }

    impl ImageService for Fake {
        type Creds = u32;
        async fn pull_image(&mut self) -> anyhow::Result<(String, Option<u32>)> {
            let now = self.probe.running.fetch_add(1, Ordering::SeqCst) + 1;
            self.probe.peak.fetch_max(now, Ordering::SeqCst);
            self.probe.order.lock().unwrap().push(self.id);
            match &self.probe.overlap {
                Some(barrier) => {
                    tokio::time::timeout(Duration::from_secs(30), barrier.wait())
                        .await
                        .map_err(|_| anyhow::anyhow!("pulls did not overlap"))?;
                }
                None => tokio::time::sleep(Duration::from_millis(20)).await,
            }
            self.probe.running.fetch_sub(1, Ordering::SeqCst);
            match self.result {
                Ok(r) => Ok((r.to_string(), Some(self.id))),
                Err(e) => Err(anyhow::anyhow!(e)),
            }
        }
        async fn get_image_size(&mut self) -> u64 {
            self.sizes.fetch_add(1, Ordering::SeqCst);
            42
        }
    }

    async fn run(puller: ImagePuller, n: u32) -> Probe {
        run_with(puller, n, Probe::default()).await
    }

    async fn run_with(puller: ImagePuller, n: u32, probe: Probe) -> Probe {
        let mut handles = Vec::new();
        for id in 0..n {
            let (p, probe) = (puller.clone(), probe.clone());
            handles.push(tokio::spawn(async move {
                let mut f = Fake {
                    id,
                    probe,
                    result: Ok("ref"),
                    sizes: Default::default(),
                };
                p.pull_image(&mut f).await
            }));
            // Fix the arrival order.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for h in handles {
            assert!(h.await.unwrap().err.is_none());
        }
        probe
    }

    #[tokio::test]
    async fn parallel_unbounded_when_unset_or_below_one() {
        for max in [None, Some(0), Some(-3)] {
            let probe = Probe {
                overlap: Some(Arc::new(tokio::sync::Barrier::new(4))),
                ..Default::default()
            };
            let probe = run_with(ImagePuller::new(false, max), 4, probe).await;
            assert_eq!(probe.peak.load(Ordering::SeqCst), 4, "max={max:?}");
        }
    }

    #[tokio::test]
    async fn parallel_bounded_by_max_parallel_image_pulls() {
        let probe = run(ImagePuller::new(false, Some(2)), 5).await;
        assert_eq!(probe.peak.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn serial_runs_one_at_a_time_in_arrival_order() {
        // `serializeImagePulls` wins over any maxParallelImagePulls.
        let probe = run(ImagePuller::new(true, Some(5)), 4).await;
        assert_eq!(probe.peak.load(Ordering::SeqCst), 1);
        assert_eq!(*probe.order.lock().unwrap(), vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn serial_admits_one_active_plus_ten_queued() {
        // `puller.go:79`: the channel holds 10 requests and the worker has
        // taken one out; the 12th sender blocks until a slot frees.
        let puller = ImagePuller::new_serial();
        let probe = Probe::default();
        let mut handles = Vec::new();
        for id in 0..12u32 {
            let (p, probe) = (puller.clone(), probe.clone());
            handles.push(tokio::spawn(async move {
                let mut f = Fake {
                    id,
                    probe,
                    result: Ok("ref"),
                    sizes: Default::default(),
                };
                p.pull_image(&mut f).await
            }));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        let ImagePuller::Serial { admission, .. } = &puller else {
            unreachable!()
        };
        assert_eq!(admission.available_permits(), 0);
        assert_eq!(probe.order.lock().unwrap().len(), 1, "one pull active");
        for h in handles {
            assert!(h.await.unwrap().err.is_none());
        }
        assert_eq!(admission.available_permits(), MAX_IMAGE_PULL_REQUESTS + 1);
        assert_eq!(probe.peak.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn result_fields_for_success_and_failure() {
        for puller in [ImagePuller::new_serial(), ImagePuller::new_parallel(None)] {
            let sizes = Arc::new(AtomicUsize::new(0));
            let mut ok = Fake {
                id: 7,
                probe: Probe::default(),
                result: Ok("sha256:abc"),
                sizes: sizes.clone(),
            };
            let r = puller.pull_image(&mut ok).await;
            assert_eq!(r.image_ref, "sha256:abc");
            assert_eq!(r.image_size, 42);
            assert_eq!(r.credentials_used, Some(7));
            assert!(r.pull_duration >= Duration::from_millis(20));

            // An empty ref skips the size lookup; an error does too.
            let mut empty = Fake {
                id: 1,
                probe: Probe::default(),
                result: Ok(""),
                sizes: sizes.clone(),
            };
            assert_eq!(puller.pull_image(&mut empty).await.image_size, 0);
            let mut bad = Fake {
                id: 2,
                probe: Probe::default(),
                result: Err("boom"),
                sizes: sizes.clone(),
            };
            let r = puller.pull_image(&mut bad).await;
            assert_eq!(r.err.unwrap().to_string(), "boom");
            assert_eq!((r.image_size, r.image_ref.as_str()), (0, ""));
            assert_eq!(sizes.load(Ordering::SeqCst), 1);
        }
    }
}
