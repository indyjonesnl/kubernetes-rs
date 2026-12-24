//! The image manager's metrics: `ensure_image_requests_total`
//! (`pkg/kubelet/images/metrics.go`), `image_pull_duration_seconds`
//! (`pkg/kubelet/metrics/metrics.go`, `ImagePullDuration`), and
//! `pkg/kubelet/images/pullmanager/metrics.go` (release-1.35): the
//! `kubelet_imagemanager_*` metrics and `meteringRecordsAccessor`, a
//! `PullRecordsAccessor` wrapper that refreshes the on-disk record gauges
//! after every successful write or delete.
//!
//! The in-memory cache usage gauges are fed by wrapping the cached accessor.

use std::sync::{LazyLock, Once};

use kubernetes_rs_common::observability::register_tracked;
use prometheus::{Gauge, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry};

use super::image_pull_manager::{
    CachedPullRecordsAccessor, Error, FsPullRecordsAccessor, ImagePullIntent, ImagePulledRecord,
    PullRecordsAccessor,
};

/// The package-level vars of `pullmanager/metrics.go`.
pub static IMAGE_PULL_METRICS: LazyLock<ImagePullMetrics> = LazyLock::new(ImagePullMetrics::new);

/// `ensureImageRequestsCounter` (`images/metrics.go`).
pub static ENSURE_IMAGE_REQUESTS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ensure_image_requests_total",
            "[ALPHA] Number of ensure-image requests processed by the kubelet.",
        )
        .subsystem("kubelet_image_manager"),
        &["pull_policy", "present_locally", "pull_required"],
    )
    .expect("static metric opts are valid")
});

/// `ImagePullDuration`, with `imagePullDurationBuckets`.
pub static IMAGE_PULL_DURATION_SECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "image_pull_duration_seconds",
            "[ALPHA] Duration in seconds to pull an image.",
        )
        .subsystem("kubelet")
        .buckets(vec![
            1.0, 5.0, 10.0, 20.0, 30.0, 60.0, 120.0, 180.0, 240.0, 300.0, 360.0, 480.0, 600.0,
            900.0, 1200.0, 1800.0, 2700.0, 3600.0,
        ]),
        &["image_size_in_bytes"],
    )
    .expect("static metric opts are valid")
});

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

/// `imageSizeBuckets`: lower bound (exclusive) and label.
const IMAGE_SIZE_BUCKETS: [(u64, &str); 12] = [
    (0, "0-10MB"),
    (10 * MIB, "10MB-100MB"),
    (100 * MIB, "100MB-500MB"),
    (500 * MIB, "500MB-1GB"),
    (GIB, "1GB-5GB"),
    (5 * GIB, "5GB-10GB"),
    (10 * GIB, "10GB-20GB"),
    (20 * GIB, "20GB-30GB"),
    (30 * GIB, "30GB-40GB"),
    (40 * GIB, "40GB-60GB"),
    (60 * GIB, "60GB-100GB"),
    (100 * GIB, "GT100GB"),
];

/// `GetImageSizeBucket`.
pub fn image_size_bucket(size_in_bytes: u64) -> &'static str {
    IMAGE_SIZE_BUCKETS
        .iter()
        .rev()
        .find(|(lower, _)| size_in_bytes > *lower)
        .map_or("N/A", |(_, label)| label)
}

/// `recordEnsureImageRequest`; `None` is "unknown".
pub fn record_ensure_image_request(
    pull_policy: &str,
    present_locally: Option<bool>,
    pull_required: Option<bool>,
) {
    let label = |b: Option<bool>| match b {
        Some(true) => "true",
        Some(false) => "false",
        None => "unknown",
    };
    ENSURE_IMAGE_REQUESTS_TOTAL
        .with_label_values(&[
            pull_policy.to_lowercase().as_str(),
            label(present_locally),
            label(pull_required),
        ])
        .inc();
}

static REGISTER: Once = Once::new();

/// The `legacyregistry.MustRegister` calls of the three upstream files.
pub fn register_image_manager_metrics() {
    REGISTER.call_once(|| {
        let registry = prometheus::default_registry();
        let m = &*IMAGE_PULL_METRICS;
        for gauge in [
            &m.fs_pull_intents_size,
            &m.fs_pulled_records_size,
            &m.in_mem_intents_percent,
            &m.in_mem_pulled_records_percent,
        ] {
            let _ = register_tracked(registry, gauge);
        }
        let _ = register_tracked(registry, &m.must_pull_checks_total);
        let _ = register_tracked(registry, &*ENSURE_IMAGE_REQUESTS_TOTAL);
        let _ = register_tracked(registry, &*IMAGE_PULL_DURATION_SECONDS);
    });
}

/// `imageManagerSubsystem = kubeletmetrics.KubeletSubsystem + "_imagemanager"`.
const IMAGE_MANAGER_SUBSYSTEM: &str = "kubelet_imagemanager";

/// `sizeExposedPullRecordsAccessor`: an accessor that can report how many
/// records it stores.
pub trait SizeExposedPullRecordsAccessor: PullRecordsAccessor {
    fn intents_size(&self) -> Result<usize, Error>;
    fn pulled_records_size(&self) -> Result<usize, Error>;
}

impl SizeExposedPullRecordsAccessor for FsPullRecordsAccessor {
    fn intents_size(&self) -> Result<usize, Error> {
        FsPullRecordsAccessor::intents_size(self)
    }
    fn pulled_records_size(&self) -> Result<usize, Error> {
        FsPullRecordsAccessor::pulled_records_size(self)
    }
}

impl SizeExposedPullRecordsAccessor for CachedPullRecordsAccessor {
    fn intents_size(&self) -> Result<usize, Error> {
        Ok(CachedPullRecordsAccessor::intents_size(self))
    }
    fn pulled_records_size(&self) -> Result<usize, Error> {
        Ok(CachedPullRecordsAccessor::pulled_records_size(self))
    }
}

fn gauge(name: &str, help: &str) -> Gauge {
    Gauge::with_opts(Opts::new(name, help).subsystem(IMAGE_MANAGER_SUBSYSTEM))
        .expect("static metric opts are valid")
}

/// The package-level metric vars of metrics.go.
#[derive(Clone)]
pub struct ImagePullMetrics {
    /// `ondisk_pullintents`
    pub fs_pull_intents_size: Gauge,
    /// `ondisk_pulledrecords`
    pub fs_pulled_records_size: Gauge,
    /// `inmemory_pullintents_usage_percent`
    pub in_mem_intents_percent: Gauge,
    /// `inmemory_pulledrecords_usage_percent`
    pub in_mem_pulled_records_percent: Gauge,
    /// `image_mustpull_checks_total{result}`
    pub must_pull_checks_total: IntCounterVec,
}

impl Default for ImagePullMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ImagePullMetrics {
    pub fn new() -> Self {
        Self {
            fs_pull_intents_size: gauge("ondisk_pullintents", "Number of ImagePullIntents stored on disk."),
            fs_pulled_records_size: gauge("ondisk_pulledrecords", "Number of ImagePulledRecords stored on disk."),
            in_mem_intents_percent: gauge(
                "inmemory_pullintents_usage_percent",
                "The ImagePullIntents in-memory cache usage in percent.",
            ),
            in_mem_pulled_records_percent: gauge(
                "inmemory_pulledrecords_usage_percent",
                "The ImagePulledRecords in-memory cache usage in percent.",
            ),
            must_pull_checks_total: IntCounterVec::new(
                Opts::new(
                    "image_mustpull_checks_total",
                    "Counter for how many times kubelet checked whether credentials need to be re-verified to access an image",
                )
                .subsystem(IMAGE_MANAGER_SUBSYSTEM),
                &["result"],
            )
            .expect("static metric opts are valid"),
        }
    }

    /// `init()`: `legacyregistry.MustRegister` of the five collectors.
    pub fn register(&self, registry: &Registry) -> prometheus::Result<()> {
        registry.register(Box::new(self.fs_pull_intents_size.clone()))?;
        registry.register(Box::new(self.fs_pulled_records_size.clone()))?;
        registry.register(Box::new(self.in_mem_intents_percent.clone()))?;
        registry.register(Box::new(self.in_mem_pulled_records_percent.clone()))?;
        registry.register(Box::new(self.must_pull_checks_total.clone()))
    }

    /// `recordMustAttemptImagePullResult`; `result` is one of
    /// `MustAttemptImagePullResult::as_str` of the pull manager.
    pub fn record_must_attempt_image_pull_result(&self, result: &str) {
        self.must_pull_checks_total
            .with_label_values(&[result])
            .inc();
    }
}

/// `meteringRecordsAccessor`: updates the on-disk size gauges on write
/// operations that succeed.
pub struct MeteringRecordsAccessor<A: SizeExposedPullRecordsAccessor> {
    inner: A,
    intents_size: Gauge,
    pulled_records_size: Gauge,
}

impl<A: SizeExposedPullRecordsAccessor> MeteringRecordsAccessor<A> {
    /// `NewMeteringRecordsAccessor`.
    pub fn new(inner: A, intents_size: Gauge, pulled_records_size: Gauge) -> Self {
        Self {
            inner,
            intents_size,
            pulled_records_size,
        }
    }

    fn record_intents_size(&self) {
        match self.inner.intents_size() {
            Ok(n) => self.intents_size.set(n as f64),
            Err(e) => {
                tracing::debug!(%e, "failed to read number of ImagePullIntents, can't update metric")
            }
        }
    }

    fn record_pulled_records_size(&self) {
        match self.inner.pulled_records_size() {
            Ok(n) => self.pulled_records_size.set(n as f64),
            Err(e) => {
                tracing::debug!(%e, "failed to read number of ImagePulledRecords, can't update metric")
            }
        }
    }
}

impl<A: SizeExposedPullRecordsAccessor> PullRecordsAccessor for MeteringRecordsAccessor<A> {
    fn list_image_pull_intents(&self) -> (Vec<ImagePullIntent>, Option<Error>) {
        self.inner.list_image_pull_intents()
    }
    fn image_pull_intent_exists(&self, image: &str) -> Result<bool, Error> {
        self.inner.image_pull_intent_exists(image)
    }
    fn write_image_pull_intent(&self, image: &str) -> Result<(), Error> {
        self.inner.write_image_pull_intent(image)?;
        self.record_intents_size();
        Ok(())
    }
    fn delete_image_pull_intent(&self, image: &str) -> Result<(), Error> {
        self.inner.delete_image_pull_intent(image)?;
        self.record_intents_size();
        Ok(())
    }
    fn list_image_pulled_records(&self) -> (Vec<ImagePulledRecord>, Option<Error>) {
        self.inner.list_image_pulled_records()
    }
    fn get_image_pulled_record(&self, image_ref: &str) -> Result<Option<ImagePulledRecord>, Error> {
        self.inner.get_image_pulled_record(image_ref)
    }
    fn write_image_pulled_record(&self, record: &ImagePulledRecord) -> Result<(), Error> {
        self.inner.write_image_pulled_record(record)?;
        self.record_pulled_records_size();
        Ok(())
    }
    fn delete_image_pulled_record(&self, image_ref: &str) -> Result<(), Error> {
        self.inner.delete_image_pulled_record(image_ref)?;
        self.record_pulled_records_size();
        Ok(())
    }
}
