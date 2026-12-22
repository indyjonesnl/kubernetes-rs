//! Port of pkg/controller/endpointslicemirroring/metrics (`metrics.go`,
//! `cache.go`). The series live in the process-wide prometheus registry, this
//! project's `legacyregistry`.

use kubernetes_rs_common::observability::register_vec;
use prometheus::{
    default_registry, exponential_buckets, GaugeVec, HistogramOpts, HistogramVec, IntCounterVec,
    Opts,
};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

const SUBSYSTEM: &str = "endpoint_slice_mirroring_controller";

fn histogram(name: &str, help: &str, start: f64) -> HistogramVec {
    let buckets = exponential_buckets(start, 2.0, 15).expect("valid buckets");
    let h = HistogramVec::new(
        HistogramOpts::new(name, help)
            .subsystem(SUBSYSTEM)
            .buckets(buckets),
        &[],
    )
    .expect("valid metric");
    let _ = register_vec(default_registry(), &h);
    h
}

fn gauge(name: &str, help: &str) -> GaugeVec {
    let g = GaugeVec::new(Opts::new(name, help).subsystem(SUBSYSTEM), &[]).expect("valid metric");
    let _ = register_vec(default_registry(), &g);
    g
}

pub static ENDPOINTS_ADDED_PER_SYNC: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "endpoints_added_per_sync",
        "Number of endpoints added on each Endpoints sync",
        2.0,
    )
});

pub static ENDPOINTS_UPDATED_PER_SYNC: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "endpoints_updated_per_sync",
        "Number of endpoints updated on each Endpoints sync",
        2.0,
    )
});

pub static ENDPOINTS_REMOVED_PER_SYNC: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "endpoints_removed_per_sync",
        "Number of endpoints removed on each Endpoints sync",
        2.0,
    )
});

pub static ADDRESSES_SKIPPED_PER_SYNC: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "addresses_skipped_per_sync",
        "Number of addresses skipped on each Endpoints sync due to being invalid or exceeding MaxEndpointsPerSubset",
        2.0,
    )
});

pub static ENDPOINTS_SYNC_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "endpoints_sync_duration",
        "Duration of syncEndpoints() in seconds",
        0.001,
    )
});

pub static ENDPOINTS_DESIRED: LazyLock<GaugeVec> =
    LazyLock::new(|| gauge("endpoints_desired", "Number of endpoints desired"));

pub static NUM_ENDPOINT_SLICES: LazyLock<GaugeVec> =
    LazyLock::new(|| gauge("num_endpoint_slices", "Number of EndpointSlices"));

pub static DESIRED_ENDPOINT_SLICES: LazyLock<GaugeVec> = LazyLock::new(|| {
    gauge(
        "desired_endpoint_slices",
        "Number of EndpointSlices that would exist with perfect endpoint allocation",
    )
});

pub static ENDPOINT_SLICE_CHANGES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let c = IntCounterVec::new(
        Opts::new("changes", "Number of EndpointSlice changes").subsystem(SUBSYSTEM),
        &["operation"],
    )
    .expect("valid metric");
    let _ = register_vec(default_registry(), &c);
    c
});

/// `RegisterMetrics`.
pub fn register_metrics() {
    LazyLock::force(&ENDPOINTS_ADDED_PER_SYNC);
    LazyLock::force(&ENDPOINTS_UPDATED_PER_SYNC);
    LazyLock::force(&ENDPOINTS_REMOVED_PER_SYNC);
    LazyLock::force(&ADDRESSES_SKIPPED_PER_SYNC);
    LazyLock::force(&ENDPOINTS_SYNC_DURATION);
    LazyLock::force(&ENDPOINTS_DESIRED);
    LazyLock::force(&NUM_ENDPOINT_SLICES);
    LazyLock::force(&DESIRED_ENDPOINT_SLICES);
    LazyLock::force(&ENDPOINT_SLICE_CHANGES);
}

/// `EfficiencyInfo`: the endpoints and slices of one port map of one Endpoints.
#[derive(Debug, Clone, Copy)]
pub struct EfficiencyInfo {
    pub endpoints: usize,
    pub slices: usize,
}

/// `Cache` (cache.go): totals over every mirrored Endpoints.
pub struct Cache {
    max_endpoints_per_slice: usize,
    /// (namespace, name) -> one [`EfficiencyInfo`] per port map.
    cache: Mutex<HashMap<(String, String), Vec<EfficiencyInfo>>>,
}

impl Cache {
    pub fn new(max_endpoints_per_slice: usize) -> Self {
        Self {
            max_endpoints_per_slice: max_endpoints_per_slice.max(1),
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// `UpdateEndpointPortCache`.
    pub fn update_endpoint_port_cache(&self, key: (String, String), info: Vec<EfficiencyInfo>) {
        let mut cache = self.cache.lock().unwrap();
        cache.insert(key, info);
        self.update_metrics(&cache);
    }

    /// `DeleteEndpoints`.
    pub fn delete_endpoints(&self, key: &(String, String)) {
        let mut cache = self.cache.lock().unwrap();
        if cache.remove(key).is_some() {
            self.update_metrics(&cache);
        }
    }

    /// `updateMetrics` / `desiredAndActualSlices`.
    fn update_metrics(&self, cache: &HashMap<(String, String), Vec<EfficiencyInfo>>) {
        let (mut actual, mut desired, mut endpoints) = (0, 0, 0);
        for info in cache.values().flatten() {
            actual += info.slices;
            desired += info.endpoints.div_ceil(self.max_endpoints_per_slice);
            endpoints += info.endpoints;
        }
        NUM_ENDPOINT_SLICES
            .with_label_values::<&str>(&[])
            .set(actual as f64);
        DESIRED_ENDPOINT_SLICES
            .with_label_values::<&str>(&[])
            .set(desired as f64);
        ENDPOINTS_DESIRED
            .with_label_values::<&str>(&[])
            .set(endpoints as f64);
    }
}
