//! Port of `component-base/metrics/options.go` (release-1.35): the shared
//! `--show-hidden-metrics-for-version` and `--disabled-metrics` flags.
//! `--allow-metric-labels[-manifest]` is not ported (#5729).

use prometheus::{proto::MetricFamily, IntCounter};
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, RwLock};

/// `disabledMetrics` (registry.go:38), process-wide as upstream's.
static DISABLED: LazyLock<RwLock<BTreeSet<String>>> = LazyLock::new(Default::default);

/// The api-server metrics this port serves that are hidden at this binary
/// version (`shouldHide`, registry.go:76-112). All are ALPHA, so hidden from
/// the version that deprecated them: 1.27 (endpoints/metrics/metrics.go:116-122),
/// 1.30 and 1.31 (util/flowcontrol/metrics/metrics.go:234-274). The STABLE
/// `apiserver_storage_objects`, deprecated in 1.34, stays until 1.37.
const HIDDEN_DEPRECATED: [&str; 4] = [
    "apiserver_flowcontrol_request_concurrency_in_use",
    "apiserver_flowcontrol_request_concurrency_limit",
    "apiserver_request_slo_duration_seconds",
    "apiserver_storage_db_total_size_in_bytes",
];

/// `showHidden` (registry.go:40), set by `SetShowHidden`.
static SHOW_HIDDEN: AtomicBool = AtomicBool::new(false);

/// `disabledMetricsTotal` (registry.go:48-54).
static DISABLED_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    let c = IntCounter::new(
        "disabled_metrics_total",
        "[BETA] The count of disabled metrics.",
    )
    .expect("valid disabled_metrics_total opts");
    crate::observability::register_tracked(prometheus::default_registry(), &c)
        .expect("disabled_metrics_total registered once");
    c
});

/// `Options` of `metrics/options.go`.
#[derive(Debug, Clone, Default)]
#[cfg_attr(feature = "clap-support", derive(clap::Args))]
pub struct MetricsOptions {
    /// The previous version for which you want to show hidden metrics. Only
    /// the previous minor version is meaningful, other values will not be
    /// allowed. The format is <major>.<minor>, e.g.: '1.16'.
    #[cfg_attr(
        feature = "clap-support",
        arg(long, default_value = "", hide_default_value = true)
    )]
    pub show_hidden_metrics_for_version: String,

    /// This flag provides an escape hatch for misbehaving metrics. You must
    /// provide the fully qualified metric name in order to disable it.
    /// Disclaimer: disabling metrics is higher in precedence than showing
    /// hidden metrics.
    #[cfg_attr(feature = "clap-support", arg(long, value_delimiter = ','))]
    pub disabled_metrics: Vec<String>,
}

impl MetricsOptions {
    /// `Options.Validate` with `validateShowHiddenMetricsVersion`.
    pub fn validate(&self) -> Vec<String> {
        let binary = crate::compatibility::base_version_get();
        let minor: u32 = binary.minor.parse().unwrap_or_default();
        let valid = format!("{}.{}", binary.major, minor.saturating_sub(1));
        let target = &self.show_hidden_metrics_for_version;
        if target.is_empty() || *target == valid {
            return Vec::new();
        }
        vec![format!(
            "--show-hidden-metrics-for-version must be omitted or have the value '{valid}'. \
             Only the previous minor version is allowed"
        )]
    }

    /// `Options.Apply`.
    pub fn apply(&self) {
        LazyLock::force(&DISABLED_TOTAL);
        if !self.show_hidden_metrics_for_version.is_empty() {
            SHOW_HIDDEN.store(true, Ordering::Relaxed);
        }
        for name in &self.disabled_metrics {
            set_disabled_metric(name);
        }
    }
}

/// `SetDisabledMetric` (registry.go:138-143).
pub fn set_disabled_metric(name: &str) {
    DISABLED
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(name.to_owned());
    DISABLED_TOTAL.inc();
}

/// `families` without the disabled and the hidden ones. Upstream never
/// registers either (metric.go:98-113); leaving them out of the exposition is
/// the same to a scraper.
pub fn enabled_families(families: &[MetricFamily]) -> Cow<'_, [MetricFamily]> {
    let disabled = DISABLED.read().unwrap_or_else(|e| e.into_inner());
    let show_hidden = SHOW_HIDDEN.load(Ordering::Relaxed);
    let exposed = |f: &MetricFamily| {
        !disabled.contains(f.name()) && (show_hidden || !HIDDEN_DEPRECATED.contains(&f.name()))
    };
    if families.iter().all(exposed) {
        return Cow::Borrowed(families);
    }
    Cow::Owned(families.iter().filter(|f| exposed(f)).cloned().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counter_family(name: &str) -> MetricFamily {
        use prometheus::core::Collector;
        let c = IntCounter::new(name, "help").unwrap();
        c.collect().remove(0)
    }

    #[test]
    fn disabled_metrics_are_not_exposed() {
        let families = [
            counter_family("metrics_options_off_total"),
            counter_family("metrics_options_on_total"),
        ];
        MetricsOptions {
            disabled_metrics: vec!["metrics_options_off_total".to_string()],
            ..Default::default()
        }
        .apply();
        let (_, body) = crate::promhttp::encode(&families, "").unwrap();
        let body = String::from_utf8(body).unwrap();
        assert!(!body.contains("metrics_options_off_total"), "{body}");
        assert!(body.contains("metrics_options_on_total"), "{body}");
        assert!(DISABLED_TOTAL.get() >= 1);
    }

    /// `shouldHide` (registry.go:76-112): an ALPHA metric is hidden from the
    /// version that deprecates it, a STABLE one three minors later.
    #[test]
    fn hidden_deprecated_metrics_need_the_flag() {
        let families = [
            counter_family("apiserver_flowcontrol_request_concurrency_limit"),
            counter_family("apiserver_storage_objects"),
            counter_family("apiserver_storage_db_total_size_in_bytes"),
        ];
        let names = || {
            enabled_families(&families)
                .iter()
                .map(|f| f.name().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(), ["apiserver_storage_objects"]);
        MetricsOptions {
            show_hidden_metrics_for_version: "1.34".to_string(),
            ..Default::default()
        }
        .apply();
        assert_eq!(names().len(), 3);
    }

    /// `validateShowHiddenMetricsVersion`: only the previous minor.
    #[test]
    fn only_the_previous_minor_shows_hidden_metrics() {
        let validate = |v: &str| {
            MetricsOptions {
                show_hidden_metrics_for_version: v.to_string(),
                ..Default::default()
            }
            .validate()
        };
        assert!(validate("").is_empty());
        assert!(validate("1.34").is_empty());
        assert_eq!(
            validate("1.35"),
            [
                "--show-hidden-metrics-for-version must be omitted or have the value '1.34'. \
              Only the previous minor version is allowed"
            ]
        );
    }
}
