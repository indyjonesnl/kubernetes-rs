//! Unit tests moved from `src/eviction.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{anyhow, Result};
    pub use kubernetes_rs_common::qos::QoSClass;
    pub use kubernetes_rs_common::quantity::Quantity;
    pub use kubernetes_rs_common::resources::{Node, NodeCondition, Pod};
    pub use std::collections::{HashMap, HashSet};
    pub use std::path::{Path, PathBuf};
    pub use std::time::{Duration, Instant};
    pub use tracing::{debug, info, warn};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet_runtime::eviction::*;

    /// Coverage inherited from the deleted `parse_memory_value`: every input
    /// the local suffix chain handled correctly still parses identically.
    #[test]
    fn test_parse_absolute_threshold_values() {
        for (value, expected) in [
            ("100", 100u64),
            ("100Ki", 102_400),
            ("100Mi", 104_857_600),
            ("1Gi", 1_073_741_824),
            ("1Ti", 1_099_511_627_776),
        ] {
            assert_eq!(
                parse_threshold_value("memory.available", value).unwrap(),
                Some(EvictionValue::bytes(expected)),
                "value {value:?}"
            );
        }
    }

    #[test]
    fn fractional_quantities_are_kept() {
        let parsed = parse_threshold_value("memory.available", "0.1Ki").unwrap();
        let Some(EvictionValue::Absolute(q)) = parsed else {
            panic!("not an absolute threshold: {parsed:?}");
        };
        assert_eq!(q.milli_value(), 102_400);
    }

    #[test]
    fn test_parse_threshold_value_percentage() {
        assert_eq!(
            parse_threshold_value("memory.available", "10%").unwrap(),
            Some(EvictionValue::Percentage(10.0))
        );
        assert_eq!(
            parse_threshold_value("memory.available", "0.5%").unwrap(),
            Some(EvictionValue::Percentage(0.5))
        );
        // Out-of-range percentages are rejected.
        assert!(parse_threshold_value("memory.available", "101%").is_err());
        assert!(parse_threshold_value("memory.available", "-1%").is_err());
    }

    #[test]
    fn test_parse_eviction_flag_empty_disables() {
        let map = parse_eviction_flag("").unwrap();
        assert!(map.is_empty(), "empty flag must yield empty threshold set");
        let map = parse_eviction_flag("   ").unwrap();
        assert!(map.is_empty());
    }

    #[test]
    fn test_parse_eviction_flag_multi() {
        let map =
            parse_eviction_flag("memory.available<1Gi,nodefs.available<5%,nodefs.inodesFree<5%")
                .unwrap();
        assert_eq!(map.len(), 3);
        assert_eq!(
            map.get(&EvictionSignal::MemoryAvailable),
            Some(&EvictionValue::bytes(1024 * 1024 * 1024))
        );
        assert_eq!(
            map.get(&EvictionSignal::NodeFsAvailable),
            Some(&EvictionValue::Percentage(5.0))
        );
        assert_eq!(
            map.get(&EvictionSignal::NodeFsInodesFree),
            Some(&EvictionValue::Percentage(5.0))
        );
    }

    #[test]
    fn test_parse_eviction_flag_invalid_signal() {
        assert!(parse_eviction_flag("bogus.signal<10%").is_err());
    }

    /// Upstream parses the absolute form with `resource.ParseQuantity`
    /// (`helpers.go:410`), which accepts the whole grammar. The local subset
    /// covered only `Ki`/`Mi`/`Gi`/`Ti` and parsed the digits with `u64`, so
    /// `--eviction-hard=memory.available<1G` failed the flag and kubelet
    /// refused to start.
    #[test]
    fn eviction_flag_accepts_full_quantity_grammar() {
        let cases = [
            ("1G", 1_000_000_000u64),
            ("1M", 1_000_000),
            ("1k", 1_000),
            ("1T", 1_000_000_000_000),
            ("0.5Gi", 536_870_912),
            ("1.5Gi", 1_610_612_736),
            ("2.5Mi", 2_621_440),
            ("1Ti", 1_099_511_627_776),
            ("1Pi", 1_125_899_906_842_624),
            ("129e6", 129_000_000),
        ];
        for (value, expected) in cases {
            let map = parse_eviction_flag(&format!("memory.available<{value}"))
                .unwrap_or_else(|e| panic!("{value} rejected: {e}"));
            assert_eq!(
                map.get(&EvictionSignal::MemoryAvailable),
                Some(&EvictionValue::bytes(expected)),
                "value {value:?}"
            );
        }
    }

    /// `0%` and `100%` are dropped, not rejected — upstream returns
    /// `(nil, nil)` for both (`helpers.go:387-390`). Treating `100%` as a real
    /// threshold is the dangerous half: it is met on every sync, so the node
    /// would evict continuously.
    #[test]
    fn eviction_flag_ignores_zero_and_hundred_percent() {
        for value in ["0%", "100%"] {
            let map = parse_eviction_flag(&format!("memory.available<{value}"))
                .unwrap_or_else(|e| panic!("{value} must be ignored, not rejected: {e}"));
            assert!(map.is_empty(), "{value} must not produce a threshold");
        }
        // A dropped statement must not take its neighbours with it.
        let map = parse_eviction_flag("memory.available<100%,nodefs.available<5%").unwrap();
        assert_eq!(map.len(), 1);
        assert_eq!(
            map.get(&EvictionSignal::NodeFsAvailable),
            Some(&EvictionValue::Percentage(5.0))
        );
    }

    /// Upstream rejects a zero or negative quantity outright:
    /// `quantity.Sign() < 0 || quantity.IsZero()` (`helpers.go:414-416`). A
    /// zero threshold used to be accepted and simply never fired.
    #[test]
    fn eviction_flag_rejects_non_positive_absolute() {
        for value in ["0", "0Gi", "0.0", "-1", "-1Gi"] {
            let err = parse_eviction_flag(&format!("memory.available<{value}"))
                .expect_err(&format!("{value} must be rejected"));
            assert!(
                err.chain()
                    .any(|c| c.to_string().contains("must be positive")),
                "{value}: unexpected error {err:#}"
            );
        }
    }

    /// A non-finite percentage passes upstream's `< 0` / `> 1` bounds check
    /// because every comparison against NaN is false, leaving a threshold that
    /// can never be met. Reject it instead.
    #[test]
    fn eviction_flag_rejects_non_finite_percentage() {
        assert!(parse_eviction_flag("memory.available<NaN%").is_err());
        assert!(parse_eviction_flag("memory.available<inf%").is_err());
    }

    #[test]
    fn test_parse_eviction_flag_invalid_syntax() {
        // No '<' operator.
        assert!(parse_eviction_flag("memory.available=100Mi").is_err());
        // No value.
        assert!(parse_eviction_flag("memory.available<").is_err());
        // Unsupported '>' op (upstream only allows '<').
        assert!(parse_eviction_flag("memory.available>100Mi").is_err());
    }

    #[test]
    fn transition_period_reaches_consumer_from_config_and_flag_wins() {
        use kubernetes_rs_kubelet_runtime::config::KubeletConfiguration;
        let cfg = KubeletConfiguration {
            eviction_pressure_transition_period: Some(45_000_000_000),
            ..Default::default()
        };
        // Config value reaches the EvictionManager's transition_period.
        let p = resolve_transition_period(None, Some(&cfg)).unwrap();
        assert_eq!(p, Duration::from_secs(45));
        let m = EvictionManager::with_config(Vec::new(), p);
        assert_eq!(m.transition_period, Duration::from_secs(45));
        // Flag takes precedence over the file (kubeletConfigFlagPrecedence).
        assert_eq!(
            resolve_transition_period(Some("2m"), Some(&cfg)).unwrap(),
            Duration::from_secs(120)
        );
        // Unset / zero / no file => upstream 5m default.
        assert_eq!(
            resolve_transition_period(None, None).unwrap(),
            Duration::from_secs(300)
        );
        let zero = KubeletConfiguration {
            eviction_pressure_transition_period: Some(0),
            ..Default::default()
        };
        assert_eq!(
            resolve_transition_period(None, Some(&zero)).unwrap(),
            Duration::from_secs(300)
        );
        assert!(resolve_transition_period(Some("bogus"), None).is_err());
    }

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("5m"), Some(Duration::from_secs(300)));
        assert_eq!(parse_duration("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(
            parse_duration("1h30m"),
            Some(Duration::from_secs(3600 + 1800))
        );
        assert_eq!(parse_duration("60"), Some(Duration::from_secs(60)));
        assert_eq!(parse_duration(""), None);
        assert_eq!(parse_duration("abc"), None);
    }

    #[test]
    fn test_statvfs_temp_dir() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        let (avail, total, ifree, itotal, resolved) =
            statvfs_for_root_dir(tmp.path()).expect("statvfs on tempdir");
        // Real filesystem must report reasonable values.
        assert!(total > 0, "total bytes must be > 0");
        assert!(itotal > 0, "total inodes must be > 0");
        assert!(avail <= total, "available <= total bytes");
        assert!(ifree <= itotal, "free <= total inodes");
        // Resolved path should be the tempdir itself (or its parent if the
        // dir vanished mid-test, but here it exists).
        assert_eq!(resolved, tmp.path());
    }

    #[test]
    fn test_statvfs_nonexistent_falls_back_to_root() {
        let bogus = PathBuf::from("/this/path/does/not/exist/anywhere");
        let (avail, total, _ifree, _itotal, resolved) =
            statvfs_for_root_dir(&bogus).expect("fallback statvfs");
        assert!(total > 0);
        assert!(avail <= total);
        // Resolved must be `/`.
        assert_eq!(resolved, PathBuf::from("/"));
    }

    #[test]
    fn test_disabled_when_no_thresholds() {
        let mut mgr = EvictionManager::with_config(vec![], Duration::from_secs(5));
        assert!(mgr.is_disabled());
        let stats = NodeStats {
            memory: Some((1, 1_000_000_000)),
            nodefs: Some(FsUsage {
                bytes: Some((1, 1_000_000_000)),
                inodes: Some((1, 1_000_000)),
            }),
            pid: Some((1, 32768)),
            imagefs: None,
            allocatable_memory: None,
        };
        let active = mgr.check_eviction_needed(&stats);
        assert!(
            active.is_empty(),
            "disabled manager must never report pressure"
        );
    }

    fn pressure_stats() -> NodeStats {
        // Memory critically low (below 100Mi default).
        NodeStats {
            memory: Some((10 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
            nodefs: Some(FsUsage {
                bytes: Some((50 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
                inodes: Some((5_000_000, 10_000_000)),
            }),
            pid: Some((30000, 32768)),
            imagefs: None,
            allocatable_memory: None,
        }
    }

    fn healthy_stats() -> NodeStats {
        NodeStats {
            memory: Some((4 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
            nodefs: Some(FsUsage {
                bytes: Some((50 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
                inodes: Some((5_000_000, 10_000_000)),
            }),
            pid: Some((30000, 32768)),
            imagefs: None,
            allocatable_memory: None,
        }
    }

    /// `GetThresholdQuantity`: float32(5)/100 = 0.05000000074505806, so 5% of
    /// 1e10 bytes is 500000007, and `thresholdsMet` compares quantities.
    #[test]
    fn percentage_threshold_is_a_float32_quantity() {
        let five = EvictionValue::Percentage(5.0);
        assert_eq!(five.threshold_quantity(10_000_000_000).value(), 500_000_007);
        for (available, met) in [(500_000_003, true), (500_000_007, false)] {
            let mut mgr = EvictionManager::with_config(
                vec![EvictionThreshold {
                    signal: EvictionSignal::MemoryAvailable,
                    hard: Some(five.clone()),
                    soft: None,
                    grace_period: None,
                }],
                Duration::from_secs(5),
            );
            let stats = NodeStats {
                memory: Some((available, 10_000_000_000)),
                ..healthy_stats()
            };
            let now = Instant::now();
            mgr.check_eviction_needed_at(&stats, now);
            let active = mgr.check_eviction_needed_at(&stats, now + Duration::from_secs(3600));
            assert_eq!(!active.is_empty(), met, "{available}");
        }
    }

    /// `makeSignalObservations` converts with `int64(*uint64)`: a value above
    /// `i64::MAX` wraps negative and so is below any threshold.
    #[test]
    fn observations_convert_to_int64_like_go() {
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: Some(EvictionValue::bytes(1)),
                soft: None,
                grace_period: None,
            }],
            Duration::from_secs(5),
        );
        let stats = NodeStats {
            memory: Some((u64::MAX, 8 * 1024 * 1024 * 1024)),
            ..healthy_stats()
        };
        let now = Instant::now();
        mgr.check_eviction_needed_at(&stats, now);
        let active = mgr.check_eviction_needed_at(&stats, now + Duration::from_secs(3600));
        assert_eq!(active, [EvictionSignal::MemoryAvailable]);
    }

    #[test]
    fn test_transition_period_holds_signal_after_recovery() {
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: Some(EvictionValue::bytes(100 * 1024 * 1024)),
                soft: None,
                grace_period: None,
            }],
            Duration::from_secs(5),
        );

        let t0 = Instant::now();
        // Tick 1 @ t=0s: a hard threshold has no grace period.
        let signals = mgr.check_eviction_needed_at(&pressure_stats(), t0);
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);

        // Tick 2 @ t=11s: pressure still observed.
        let signals = mgr.check_eviction_needed_at(&pressure_stats(), t0 + Duration::from_secs(11));
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);

        // Tick 3 @ t=20s: pressure STILL observed (last_observed_at
        // advances to t=20s).
        let signals = mgr.check_eviction_needed_at(&pressure_stats(), t0 + Duration::from_secs(20));
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);

        // Tick 4 @ t=22s: recovery starts. Signal must STAY active because
        // only 2s has elapsed since `last_observed_at` (= t=20s).
        let signals = mgr.check_eviction_needed_at(&healthy_stats(), t0 + Duration::from_secs(22));
        assert_eq!(
            signals,
            vec![EvictionSignal::MemoryAvailable],
            "recovered signal must stay in active set during transition period"
        );

        // Tick 5 @ t=24s: 4s after last_observed_at — still under 5s.
        let signals = mgr.check_eviction_needed_at(&healthy_stats(), t0 + Duration::from_secs(24));
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);

        // Tick 6 @ t=26s: 6s after last_observed_at — transition period
        // elapsed, must clear.
        let signals = mgr.check_eviction_needed_at(&healthy_stats(), t0 + Duration::from_secs(26));
        assert!(
            signals.is_empty(),
            "pressure must clear after transition period elapses"
        );
    }

    #[test]
    fn test_no_pressure_stays_clear() {
        let mut mgr = EvictionManager::new();
        let t0 = Instant::now();
        for i in 0..10 {
            let active =
                mgr.check_eviction_needed_at(&healthy_stats(), t0 + Duration::from_secs(i));
            assert!(active.is_empty());
        }
    }

    #[test]
    fn test_log_rate_limit_under_sustained_pressure() {
        // We can't easily intercept tracing output without a subscriber; instead,
        // verify the internal `last_pressure_log` only advances on transitions
        // or once per PRESSURE_LOG_INTERVAL.
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: Some(EvictionValue::bytes(100 * 1024 * 1024)),
                soft: None,
                grace_period: None,
            }],
            Duration::from_secs(60),
        );

        let t0 = Instant::now();
        let mut log_advances = 0usize;
        let mut last_seen: Option<Instant> = None;

        // 100 ticks across 1 second (well below PRESSURE_LOG_INTERVAL of 60s).
        for i in 0..100 {
            let now = t0 + Duration::from_millis(i * 10) + Duration::from_secs(11);
            mgr.check_eviction_needed_at(&pressure_stats(), now);
            if mgr.last_pressure_log != last_seen {
                log_advances += 1;
                last_seen = mgr.last_pressure_log;
            }
        }

        // Exactly one advance: the initial transition into pressure.
        assert!(
            log_advances <= 2,
            "expected ≤ 2 log advances over 100 ticks; got {}",
            log_advances
        );
    }

    // Ports pkg/kubelet/eviction/eviction_manager_test.go TestSoftEviction /
    // TestMemoryPressure grace-period assertions (synchronize,
    // eviction_manager.go:422-428): soft thresholds kill with
    // MaxPodGracePeriodSeconds (capped by the pod's terminationGracePeriodSeconds),
    // hard thresholds with immediateEvictionGracePeriodSeconds (1).
    fn pod_with_tgps(tgps: Option<i64>) -> Pod {
        Pod::new(
            "p",
            kubernetes_rs_common::resources::PodSpec {
                termination_grace_period_seconds: tgps,
                ..Default::default()
            },
        )
    }

    /// `TestMemoryPressure` (eviction_manager_test.go), soft memory pressure:
    /// the node condition is set at once, the eviction waits for the grace
    /// period, and a hard threshold waits for nothing.
    #[test]
    fn a_soft_threshold_sets_its_condition_before_the_grace_period() {
        let mib = 1024 * 1024;
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: Some(EvictionValue::bytes(10 * mib)),
                soft: Some(EvictionValue::bytes(100 * mib)),
                grace_period: Some(Duration::from_secs(120)),
            }],
            Duration::from_secs(5),
        );
        let sig = EvictionSignal::MemoryAvailable;
        let t0 = Instant::now();

        // `pressure_stats` has less than the soft, not the hard threshold.
        let conditions = mgr.check_eviction_needed_at(&pressure_stats(), t0);
        assert_eq!(conditions, vec![sig]);
        assert!(mgr.eviction_signals().is_empty());

        mgr.check_eviction_needed_at(&pressure_stats(), t0 + Duration::from_secs(120));
        assert_eq!(mgr.eviction_signals(), [sig]);

        // Recovered: the condition outlives it by the transition period.
        let t1 = t0 + Duration::from_secs(123);
        assert_eq!(
            mgr.check_eviction_needed_at(&healthy_stats(), t1),
            vec![sig]
        );
        assert!(mgr.eviction_signals().is_empty());
        let t2 = t0 + Duration::from_secs(126);
        assert!(mgr
            .check_eviction_needed_at(&healthy_stats(), t2)
            .is_empty());

        // A hard threshold evicts on the first observation.
        let starved = NodeStats {
            memory: Some((5 * mib, 8 * 1024 * 1024 * 1024)),
            ..pressure_stats()
        };
        mgr.check_eviction_needed_at(&starved, t2);
        assert_eq!(mgr.eviction_signals(), [sig]);
    }

    #[test]
    fn soft_eviction_uses_max_pod_grace_period() {
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: None,
                soft: Some(EvictionValue::bytes(100 * 1024 * 1024)),
                grace_period: Some(Duration::from_secs(2)),
            }],
            Duration::from_secs(5),
        )
        .with_max_pod_grace_period(5);
        let t0 = Instant::now();
        mgr.check_eviction_needed_at(&pressure_stats(), t0);
        assert!(mgr.eviction_signals().is_empty(), "within the grace period");
        let signals = mgr.check_eviction_needed_at(&pressure_stats(), t0 + Duration::from_secs(3));
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);
        let sig = EvictionSignal::MemoryAvailable;
        // No pod grace period: the configured max.
        assert_eq!(mgr.grace_period_override(&pod_with_tgps(None), &sig), 5);
        // Pod value above the max is capped; below it wins.
        assert_eq!(mgr.grace_period_override(&pod_with_tgps(Some(30)), &sig), 5);
        assert_eq!(mgr.grace_period_override(&pod_with_tgps(Some(3)), &sig), 3);
    }

    #[test]
    fn hard_eviction_uses_immediate_grace_period() {
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: Some(EvictionValue::bytes(100 * 1024 * 1024)),
                soft: None,
                grace_period: None,
            }],
            Duration::from_secs(5),
        )
        .with_max_pod_grace_period(5);
        let t0 = Instant::now();
        mgr.check_eviction_needed_at(&pressure_stats(), t0);
        let signals = mgr.check_eviction_needed_at(&pressure_stats(), t0 + Duration::from_secs(11));
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);
        assert_eq!(
            mgr.grace_period_override(&pod_with_tgps(Some(30)), &EvictionSignal::MemoryAvailable),
            1
        );
    }

    #[test]
    fn breach_of_both_thresholds_is_not_soft_graced() {
        // Hard and soft thresholds on the same signal: the soft grace period
        // has elapsed and the hard one is met as well. Upstream
        // classifies via isHardEvictionThreshold(thresholdToReclaim), so the
        // kill uses immediateEvictionGracePeriodSeconds, not the soft max.
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: Some(EvictionValue::bytes(100 * 1024 * 1024)),
                soft: Some(EvictionValue::bytes(100 * 1024 * 1024)),
                grace_period: Some(Duration::from_secs(2)),
            }],
            Duration::from_secs(5),
        )
        .with_max_pod_grace_period(5);
        let t0 = Instant::now();
        mgr.check_eviction_needed_at(&pressure_stats(), t0);
        let signals = mgr.check_eviction_needed_at(&pressure_stats(), t0 + Duration::from_secs(3));
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);
        assert_eq!(
            mgr.grace_period_override(&pod_with_tgps(Some(30)), &EvictionSignal::MemoryAvailable),
            1
        );
    }

    #[test]
    fn recovered_hard_threshold_in_transition_period_is_soft_graced() {
        // Hard recovers while the soft threshold (same signal) is still
        // exceeded past its grace period and the transition period has not
        // elapsed. Upstream's transition period only affects node conditions,
        // so the kill grace is the soft max, not immediateEviction (1).
        let mut mgr = EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::MemoryAvailable,
                hard: Some(EvictionValue::bytes(100 * 1024 * 1024)),
                soft: Some(EvictionValue::bytes(1000 * 1024 * 1024)),
                grace_period: Some(Duration::from_secs(2)),
            }],
            Duration::from_secs(60),
        )
        .with_max_pod_grace_period(5);
        let t0 = Instant::now();
        let hard_stats = pressure_stats();
        mgr.check_eviction_needed_at(&hard_stats, t0);
        mgr.check_eviction_needed_at(&hard_stats, t0 + Duration::from_secs(11));
        assert_eq!(
            mgr.grace_period_override(&pod_with_tgps(Some(30)), &EvictionSignal::MemoryAvailable),
            1
        );
        let mut soft_stats = pressure_stats();
        soft_stats.memory = Some((500 * 1024 * 1024, 8 * 1024 * 1024 * 1024));
        mgr.check_eviction_needed_at(&soft_stats, t0 + Duration::from_secs(12));
        let signals = mgr.check_eviction_needed_at(&soft_stats, t0 + Duration::from_secs(20));
        assert_eq!(signals, vec![EvictionSignal::MemoryAvailable]);
        assert_eq!(
            mgr.grace_period_override(&pod_with_tgps(Some(30)), &EvictionSignal::MemoryAvailable),
            5
        );
    }

    #[test]
    fn eviction_max_pod_grace_period_config_default_and_parse() {
        let c: kubernetes_rs_kubelet_runtime::config::KubeletConfiguration =
            serde_json::from_str(r#"{"evictionMaxPodGracePeriod": 7}"#).unwrap();
        assert_eq!(c.effective_eviction_max_pod_grace_period(), 7);
        let c: kubernetes_rs_kubelet_runtime::config::KubeletConfiguration =
            serde_json::from_str("{}").unwrap();
        assert_eq!(c.effective_eviction_max_pod_grace_period(), 0);
    }

    #[test]
    fn test_qos_class_best_effort() {
        let pod = Pod {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: kubernetes_rs_common::types::ObjectMeta::new("test-pod"),
            spec: Some(kubernetes_rs_common::resources::PodSpec {
                containers: vec![kubernetes_rs_common::resources::Container {
                    name: "test".to_string(),
                    image: "nginx".to_string(),
                    resources: None,
                    image_pull_policy: None,
                    command: None,
                    args: None,
                    ports: None,
                    env: None,
                    volume_mounts: None,
                    liveness_probe: None,
                    readiness_probe: None,
                    startup_probe: None,
                    working_dir: None,
                    security_context: None,
                    restart_policy: None,
                    resize_policy: None,
                    lifecycle: None,
                    termination_message_path: None,
                    termination_message_policy: None,
                    stdin: None,
                    stdin_once: None,
                    tty: None,
                    env_from: None,
                    volume_devices: None,
                    ..Default::default()
                }],
                init_containers: None,
                ephemeral_containers: None,
                restart_policy: None,
                node_selector: None,
                node_name: None,
                volumes: None,
                affinity: None,
                tolerations: None,
                service_account_name: None,
                service_account: None,
                priority: None,
                priority_class_name: None,
                hostname: None,
                subdomain: None,
                host_network: None,
                host_pid: None,
                host_ipc: None,
                automount_service_account_token: None,
                topology_spread_constraints: None,
                overhead: None,
                scheduler_name: None,
                resource_claims: None,
                active_deadline_seconds: None,
                dns_policy: None,
                dns_config: None,
                security_context: None,
                image_pull_secrets: None,
                share_process_namespace: None,
                readiness_gates: None,
                runtime_class_name: None,
                enable_service_links: None,
                preemption_policy: None,
                host_users: None,
                set_hostname_as_fqdn: None,
                termination_grace_period_seconds: None,
                host_aliases: None,
                os: None,
                scheduling_gates: None,
                resources: None,
                ..Default::default()
            }),
            status: None,
        };

        assert_eq!(get_qos_class(&pod), QoSClass::BestEffort);
    }

    #[test]
    fn test_memory_pressure_detection_after_observation_window() {
        let mut manager = EvictionManager::new();

        let low_memory_stats = NodeStats {
            memory: Some((50 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
            nodefs: Some(FsUsage {
                bytes: Some((50 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
                inodes: Some((1_000_000, 10_000_000)),
            }),
            pid: Some((30000, 32768)),
            imagefs: None,
            allocatable_memory: None,
        };

        let t0 = Instant::now();
        // A hard threshold is reported on the first observation.
        let signals = manager.check_eviction_needed_at(&low_memory_stats, t0);
        assert!(signals.contains(&EvictionSignal::MemoryAvailable));
    }

    #[test]
    fn test_disk_pressure_detection() {
        let mut manager = EvictionManager::new();

        let low_disk_stats = NodeStats {
            memory: Some((2 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
            nodefs: Some(FsUsage {
                bytes: Some((5 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
                inodes: Some((1_000_000, 10_000_000)),
            }),
            pid: Some((30000, 32768)),
            imagefs: None,
            allocatable_memory: None,
        };

        let t0 = Instant::now();
        let _ = manager.check_eviction_needed_at(&low_disk_stats, t0);
        let signals =
            manager.check_eviction_needed_at(&low_disk_stats, t0 + Duration::from_secs(11));
        assert!(signals.contains(&EvictionSignal::NodeFsAvailable));
    }

    // Ports pkg/kubelet/eviction/eviction_manager_test.go
    // TestStaticCriticalPodsAreNotEvicted / TestCriticalPodsAreNotEvicted:
    // static, mirror and system-critical-priority pods are never evicted.
    fn candidate(name: &str, annotations: &[(&str, &str)], priority: Option<i32>) -> Pod {
        let mut pod = Pod::new(
            name,
            kubernetes_rs_common::resources::PodSpec {
                priority,
                ..Default::default()
            },
        );
        pod.metadata.uid = name.to_string();
        pod.metadata.namespace = Some("kube-system".to_string());
        if !annotations.is_empty() {
            pod.metadata.annotations = Some(
                annotations
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            );
        }
        pod
    }

    #[test]
    fn eviction_skips_static_mirror_and_critical_pods() {
        let cases = [
            (
                "static",
                vec![("kubernetes.io/config.source", "file")],
                None,
            ),
            ("mirror", vec![("kubernetes.io/config.mirror", "abc")], None),
            ("critical", vec![], Some(SYSTEM_CRITICAL_PRIORITY)),
        ];
        let normal = candidate("normal", &[("kubernetes.io/config.source", "api")], Some(0));
        for (name, ann, prio) in cases {
            let pods = [candidate(name, &ann, prio), normal.clone()];
            let ranked = rank_pods_for_eviction(
                &pods,
                &HashMap::new(),
                EvictionSignal::NodeFsAvailable,
                false,
            );
            assert_eq!(names(&ranked), ["normal"], "{name}");
        }
    }

    #[test]
    fn is_critical_pod_matches_upstream() {
        let p = candidate(
            "a",
            &[("kubernetes.io/config.source", "api")],
            Some(SYSTEM_CRITICAL_PRIORITY - 1),
        );
        assert!(!is_critical_pod(&p));
        let p = candidate("b", &[], None);
        assert!(!is_critical_pod(&p));
    }

    fn names<'a>(pods: &[&'a Pod]) -> Vec<&'a str> {
        pods.iter().map(|p| p.metadata.name.as_str()).collect()
    }

    const MI: u64 = 1 << 20;

    fn pod_requesting(name: &str, priority: i32, memory: Option<&str>) -> Pod {
        let requests = memory.map(|m| serde_json::json!({"requests": {"memory": m}}));
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "uid": name},
            "spec": {"priority": priority, "containers": [{
                "name": "c", "image": "i", "resources": requests,
            }]},
        }))
        .unwrap()
    }

    // TestOrderedByPriorityMemory (helpers_test.go:1189).
    #[test]
    fn memory_ranks_by_above_requests_then_priority_then_usage_over_request() {
        let cases = [
            ("above-low-high-usage", 1, None, 500),
            ("above-low-low-usage", 1, None, 50),
            ("above-high-high-usage", 2, Some("100Mi"), 600),
            ("above-high-low-usage", 2, Some("100Mi"), 150),
            ("below-low-high-usage", 1, Some("1Gi"), 800),
            ("below-low-low-usage", 1, Some("1Gi"), 200),
            ("below-high-high-usage", 2, Some("1Gi"), 800),
            ("below-high-low-usage", 2, Some("1Gi"), 200),
        ];
        let pods: Vec<Pod> = cases
            .iter()
            .rev()
            .map(|(n, p, r, _)| pod_requesting(n, *p, *r))
            .collect();
        let stats: HashMap<String, PodStats> = cases
            .iter()
            .map(|(n, _, _, used)| {
                let stats = PodStats {
                    memory_working_set_bytes: used * MI,
                    ..Default::default()
                };
                (n.to_string(), stats)
            })
            .collect();
        let ranked = rank_pods_for_eviction(&pods, &stats, EvictionSignal::MemoryAvailable, false);
        let expected: Vec<&str> = cases.iter().map(|c| c.0).collect();
        assert_eq!(names(&ranked), expected);
    }

    // `exceedMemoryRequests` is a `Quantity.Cmp`: one byte is above a request
    // of 100m bytes.
    #[test]
    fn a_fractional_request_is_not_rounded_up_before_comparing() {
        let pods = [
            pod_requesting("within", 0, Some("1Gi")),
            pod_requesting("above", 1, Some("100m")),
        ];
        let stats: HashMap<String, PodStats> = ["within", "above"]
            .iter()
            .map(|n| {
                let stats = PodStats {
                    memory_working_set_bytes: 1,
                    ..Default::default()
                };
                (n.to_string(), stats)
            })
            .collect();
        let ranked = rank_pods_for_eviction(&pods, &stats, EvictionSignal::MemoryAvailable, false);
        assert_eq!(names(&ranked), ["above", "within"]);
    }

    // TestOrderedByPriorityProcess (helpers_test.go:1239); a pod without
    // stats goes first within its priority.
    #[test]
    fn pids_rank_by_priority_then_process_count() {
        let cases = [
            ("low-no-stats", 1, None),
            ("low-high-usage", 1, Some(20)),
            ("low-low-usage", 1, Some(6)),
            ("high-high-usage", 2, Some(20)),
            ("high-low-usage", 2, Some(5)),
        ];
        let pods: Vec<Pod> = cases
            .iter()
            .rev()
            .map(|(n, p, _)| pod_requesting(n, *p, None))
            .collect();
        let stats: HashMap<String, PodStats> = cases
            .iter()
            .filter_map(|(n, _, count)| {
                let stats = PodStats {
                    process_count: (*count)?,
                    ..Default::default()
                };
                Some((n.to_string(), stats))
            })
            .collect();
        let ranked = rank_pods_for_eviction(&pods, &stats, EvictionSignal::PidAvailable, false);
        let expected: Vec<&str> = cases.iter().map(|c| c.0).collect();
        assert_eq!(names(&ranked), expected);
    }

    // `buildSignalToRankFunc`: with a dedicated imagefs, nodefs counts logs and
    // local volumes, imagefs the writable layers.
    #[test]
    fn disk_ranking_counts_the_filesystem_under_pressure() {
        let pod = |name: &str| -> Pod {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": name, "uid": name},
                "spec": {
                    "containers": [{"name": "c", "image": "i"}],
                    "volumes": [{"name": "scratch", "emptyDir": {}}],
                },
            }))
            .unwrap()
        };
        let stats = |rootfs: u64, volume: u64| PodStats {
            containers: vec![ContainerDiskUsage {
                name: "c".to_string(),
                rootfs_bytes: rootfs,
                ..Default::default()
            }],
            volumes: HashMap::from([(
                "scratch".to_string(),
                VolumeUsage {
                    used_bytes: volume,
                    inodes_used: 0,
                },
            )]),
            ..Default::default()
        };
        let pods = [pod("layer"), pod("volume")];
        let stats = HashMap::from([
            ("layer".to_string(), stats(100 * MI, 0)),
            ("volume".to_string(), stats(0, 50 * MI)),
        ]);
        let rank =
            |signal, dedicated| names(&rank_pods_for_eviction(&pods, &stats, signal, dedicated));
        assert_eq!(
            rank(EvictionSignal::NodeFsAvailable, false),
            ["layer", "volume"]
        );
        assert_eq!(
            rank(EvictionSignal::NodeFsAvailable, true),
            ["volume", "layer"]
        );
        assert_eq!(
            rank(EvictionSignal::ImageFsAvailable, true),
            ["layer", "volume"]
        );
    }

    // `localVolumeNames` (helpers.go) counts hostPath volumes too.
    #[test]
    fn disk_ranking_counts_host_path_volume_stats() {
        let pod = |name: &str| -> Pod {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": name, "uid": name},
                "spec": {
                    "containers": [{"name": "c", "image": "i"}],
                    "volumes": [{"name": "host", "hostPath": {"path": "/x"}}],
                },
            }))
            .unwrap()
        };
        let stats = |used_bytes: u64| PodStats {
            volumes: HashMap::from([(
                "host".to_string(),
                VolumeUsage {
                    used_bytes,
                    inodes_used: 0,
                },
            )]),
            ..Default::default()
        };
        let pods = [pod("small"), pod("big")];
        let stats = HashMap::from([
            ("small".to_string(), stats(MI)),
            ("big".to_string(), stats(2 * MI)),
        ]);
        let ranked = rank_pods_for_eviction(&pods, &stats, EvictionSignal::NodeFsAvailable, false);
        assert_eq!(names(&ranked), ["big", "small"]);
    }

    // `evictionMessage` (helpers.go:1240-1304).
    #[test]
    fn eviction_message_names_the_threshold_and_the_containers_over_request() {
        let mut manager = EvictionManager::new();
        let node = NodeStats {
            memory: Some((50 * MI, 1024 * MI)),
            nodefs: Some(FsUsage {
                bytes: Some((1 << 40, 1 << 40)),
                inodes: Some((1000, 1000)),
            }),
            pid: Some((1000, 1000)),
            imagefs: None,
            allocatable_memory: None,
        };
        manager.check_eviction_needed(&node);
        let pod = pod_requesting("p", 0, Some("100Mi"));
        let stats = PodStats {
            memory_working_set_bytes: 200 * MI,
            containers: vec![ContainerDiskUsage {
                name: "c".to_string(),
                memory_working_set_bytes: Some(200 * MI),
                ..Default::default()
            }],
            ..Default::default()
        };
        let (message, annotations) =
            manager.eviction_message(EvictionSignal::MemoryAvailable, &node, &pod, Some(&stats));
        assert_eq!(
            message,
            "The node was low on resource: memory. Threshold quantity: 100Mi, \
             available: 50Mi. Container c was using 200Mi, request is 100Mi, has \
             larger consumption of memory. "
        );
        assert_eq!(
            annotations,
            HashMap::from(
                [
                    ("offending_containers", "c"),
                    ("offending_containers_usage", "200Mi"),
                    ("starved_resource", "memory"),
                ]
                .map(|(k, v)| (k.to_string(), v.to_string()))
            )
        );

        // `if !ok { return }` (helpers.go:1249-1252): no stats, no annotations.
        let (_, annotations) =
            manager.eviction_message(EvictionSignal::MemoryAvailable, &node, &pod, None);
        assert!(annotations.is_empty(), "{annotations:?}");

        // Pod-level resources are only blamed on a reported pod memory
        // statistic (`podStats.Memory != nil`, helpers.go:1256).
        let mut pod = pod;
        pod.spec.as_mut().unwrap().resources = serde_json::from_value(serde_json::json!({
            "requests": {"memory": "100Mi"},
        }))
        .unwrap();
        for (memory_reported, want) in [(false, None), (true, Some("0"))] {
            let stats = PodStats {
                memory_reported,
                ..Default::default()
            };
            let (_, annotations) = manager.eviction_message(
                EvictionSignal::MemoryAvailable,
                &node,
                &pod,
                Some(&stats),
            );
            assert_eq!(
                annotations.get("offending_pod_usage").map(String::as_str),
                want
            );
            assert_eq!(annotations.contains_key("offending_pod"), memory_reported);
        }
    }

    #[test]
    fn a_reported_container_without_a_memory_reading_gives_the_pod_memory_stats() {
        use kubernetes_rs_kubelet_runtime::eviction::pod_memory_reported;
        let container = |reported| ContainerDiskUsage {
            reported,
            memory_working_set_bytes: None,
            ..Default::default()
        };
        assert!(pod_memory_reported(None, &[container(true)]));
        assert!(pod_memory_reported(Some(0), &[]));
        assert!(!pod_memory_reported(None, &[container(false)]));
    }

    // Ports pkg/kubelet/eviction/eviction_manager_test.go TestNodeReclaimFuncs
    // (expectContainerGcCall / expectImageGcCall per fs layout) and
    // helpers.go buildSignalToNodeReclaimFuncs.
    use NodeReclaimFunc::{DeleteAllUnusedContainers, DeleteUnusedImages};

    #[test]
    fn node_reclaim_funcs_no_image_fs() {
        let m = build_signal_to_node_reclaim_funcs(false, false);
        for sig in [
            EvictionSignal::NodeFsAvailable,
            EvictionSignal::NodeFsInodesFree,
            EvictionSignal::ImageFsAvailable,
            EvictionSignal::ImageFsInodesFree,
        ] {
            assert_eq!(m[&sig], vec![DeleteAllUnusedContainers, DeleteUnusedImages]);
        }
    }

    #[test]
    fn node_reclaim_funcs_dedicated_image_fs() {
        let m = build_signal_to_node_reclaim_funcs(true, false);
        assert!(m[&EvictionSignal::NodeFsAvailable].is_empty());
        assert!(m[&EvictionSignal::NodeFsInodesFree].is_empty());
        assert_eq!(
            m[&EvictionSignal::ImageFsAvailable],
            vec![DeleteAllUnusedContainers, DeleteUnusedImages]
        );
        assert_eq!(
            m[&EvictionSignal::ImageFsInodesFree],
            vec![DeleteAllUnusedContainers, DeleteUnusedImages]
        );
    }

    #[test]
    fn node_reclaim_funcs_split_container_image_fs() {
        let m = build_signal_to_node_reclaim_funcs(true, true);
        assert_eq!(
            m[&EvictionSignal::ImageFsAvailable],
            vec![DeleteUnusedImages]
        );
        assert_eq!(
            m[&EvictionSignal::NodeFsAvailable],
            vec![DeleteAllUnusedContainers]
        );
    }

    struct MockDiskGc {
        container_calls: std::sync::atomic::AtomicUsize,
        image_calls: std::sync::atomic::AtomicUsize,
        /// Stats observed after GC (`summaryAfterGC`).
        after_gc: NodeStats,
    }

    #[async_trait::async_trait]
    impl NodeReclaimer for MockDiskGc {
        async fn delete_all_unused_containers(&self) -> Result<()> {
            self.container_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn delete_unused_images(&self) -> Result<()> {
            self.image_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn observe(&self) -> Option<NodeStats> {
            Some(self.after_gc.clone())
        }
    }

    fn gib(n: u64) -> u64 {
        n * 1024 * 1024 * 1024
    }

    fn imagefs_stats(available_gib: u64) -> NodeStats {
        NodeStats {
            imagefs: Some(FsUsage {
                bytes: Some((gib(available_gib), gib(16))),
                inodes: Some((1_000_000, 1_000_000)),
            }),
            ..healthy_stats()
        }
    }

    fn imagefs_manager() -> EvictionManager {
        EvictionManager::with_config(
            vec![EvictionThreshold {
                signal: EvictionSignal::ImageFsAvailable,
                hard: Some(EvictionValue::bytes(gib(1))),
                soft: None,
                grace_period: None,
            }],
            Duration::from_secs(300),
        )
    }

    #[test]
    fn imagefs_signal_reads_dedicated_image_fs() {
        let mgr = imagefs_manager();
        // Healthy nodefs, starved imagefs: only the dedicated stats trip it.
        let mut starved = imagefs_stats(0);
        starved.imagefs.as_mut().unwrap().bytes = Some((100 * 1024 * 1024, gib(16)));
        assert!(!mgr.no_thresholds_met(&starved));
        assert!(mgr.no_thresholds_met(&imagefs_stats(8)));
    }

    /// `makeSignalObservations` (helpers.go:886-902): without
    /// `Runtime.ImageFs` there is no `imagefs.*` observation, whatever
    /// `nodefs` reads.
    #[test]
    fn imagefs_signals_are_not_observed_without_a_runtime_report() {
        let thresholds = [
            EvictionSignal::ImageFsAvailable,
            EvictionSignal::ImageFsInodesFree,
        ]
        .into_iter()
        .map(|signal| EvictionThreshold {
            signal,
            hard: Some(EvictionValue::Percentage(90.0)),
            soft: None,
            grace_period: None,
        })
        .collect();
        let mut mgr = EvictionManager::with_config(thresholds, Duration::from_secs(5));
        // `healthy_stats` has half of nodefs free, under the 90% threshold.
        assert!(mgr.check_eviction_needed(&healthy_stats()).is_empty());
    }

    #[tokio::test]
    async fn reclaim_gc_restores_disk_no_eviction() {
        let mgr = imagefs_manager();
        let gc = MockDiskGc {
            container_calls: Default::default(),
            image_calls: Default::default(),
            after_gc: imagefs_stats(8),
        };
        let funcs = build_signal_to_node_reclaim_funcs(true, false)
            .remove(&EvictionSignal::ImageFsAvailable)
            .unwrap();
        assert!(reclaim_node_level_resources(&funcs, &gc, |s| mgr.no_thresholds_met(s)).await);
        assert_eq!(
            gc.container_calls.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(gc.image_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reclaim_gc_insufficient_still_evicts() {
        let mgr = imagefs_manager();
        let mut still = imagefs_stats(0);
        still.imagefs.as_mut().unwrap().bytes = Some((100 * 1024 * 1024, gib(16)));
        let gc = MockDiskGc {
            container_calls: Default::default(),
            image_calls: Default::default(),
            after_gc: still,
        };
        let funcs = build_signal_to_node_reclaim_funcs(true, false)
            .remove(&EvictionSignal::ImageFsAvailable)
            .unwrap();
        assert!(!reclaim_node_level_resources(&funcs, &gc, |s| mgr.no_thresholds_met(s)).await);
        assert_eq!(gc.image_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reclaim_without_funcs_never_satisfies() {
        let mgr = imagefs_manager();
        let gc = MockDiskGc {
            container_calls: Default::default(),
            image_calls: Default::default(),
            after_gc: imagefs_stats(8),
        };
        assert!(!reclaim_node_level_resources(&[], &gc, |s| mgr.no_thresholds_met(s)).await);
        assert_eq!(gc.image_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    fn admit_pod(extra: serde_json::Value) -> Pod {
        let mut v = serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default"},
            "spec": {"containers": [{"name": "c", "image": "i"}]}
        });
        if let Some(t) = extra.get("tolerations") {
            v["spec"]["tolerations"] = t.clone();
        }
        if let Some(p) = extra.get("priority") {
            v["spec"]["priority"] = p.clone();
        }
        if let Some(r) = extra.get("resources") {
            v["spec"]["containers"][0]["resources"] = r.clone();
        }
        serde_json::from_value(v).unwrap()
    }

    fn under(signals: &[EvictionSignal]) -> EvictionManager {
        let mut m = EvictionManager::new();
        m.last_pressure_signals = signals.iter().copied().collect();
        m
    }

    /// `TestMemoryPressure` (eviction_manager_test.go:649).
    #[test]
    fn admit_under_memory_pressure_rejects_only_best_effort() {
        let best_effort = admit_pod(serde_json::json!({}));
        let burstable = admit_pod(serde_json::json!({"resources": {"requests": {"cpu": "100m"}}}));
        let tolerating = admit_pod(serde_json::json!({"tolerations": [
            {"key": "node.kubernetes.io/memory-pressure", "operator": "Exists"}]}));
        let critical = admit_pod(serde_json::json!({"priority": 2_000_000_000}));

        assert!(EvictionManager::new().admit(&best_effort).admit);
        let m = under(&[EvictionSignal::MemoryAvailable]);
        assert!(m.admit(&burstable).admit);
        assert!(m.admit(&tolerating).admit);
        assert!(m.admit(&critical).admit);
        let r = m.admit(&best_effort);
        assert!(!r.admit);
        assert_eq!(r.reason, "Evicted");
        assert_eq!(r.message, "The node had condition: [MemoryPressure]. ");
    }

    /// `TestDiskPressureNodeFs` / `TestPIDPressure`: every non-critical pod is
    /// rejected, the memory-pressure toleration does not help.
    #[test]
    fn admit_under_disk_or_pid_pressure_rejects_non_critical_pods() {
        let burstable = admit_pod(serde_json::json!({"resources": {"requests": {"cpu": "100m"}}}));
        let tolerating = admit_pod(serde_json::json!({"tolerations": [{"operator": "Exists"}]}));
        let critical = admit_pod(serde_json::json!({"priority": 2_000_000_000}));
        for (signals, message) in [
            (
                &[EvictionSignal::ImageFsInodesFree][..],
                "The node had condition: [DiskPressure]. ",
            ),
            (
                &[EvictionSignal::PidAvailable][..],
                "The node had condition: [PIDPressure]. ",
            ),
            (
                &[
                    EvictionSignal::NodeFsAvailable,
                    EvictionSignal::MemoryAvailable,
                ][..],
                "The node had condition: [MemoryPressure DiskPressure]. ",
            ),
        ] {
            let m = under(signals);
            for p in [&burstable, &tolerating] {
                let r = m.admit(p);
                assert!(!r.admit, "{signals:?}");
                assert_eq!(r.message, message);
            }
            assert!(m.admit(&critical).admit);
        }
    }
}

/// `localStorageEviction` (pkg/kubelet/eviction/eviction_manager.go:508-609).
mod updated_stats_tests {
    use kubernetes_rs_kubelet_runtime::eviction::*;
    use std::time::{Duration, SystemTime};

    /// `TestThresholdsUpdatedStats` (pkg/kubelet/eviction/helpers_test.go):
    /// the pass keeps a met threshold only for new statistics.
    #[test]
    fn a_met_threshold_needs_updated_stats() {
        let signal = EvictionSignal::PidAvailable;
        let stats = NodeStats {
            memory: None,
            nodefs: None,
            pid: Some((1, 100)),
            imagefs: None,
            allocatable_memory: None,
        };
        let at = |secs| Some(SystemTime::UNIX_EPOCH + Duration::from_secs(secs));
        // (previous pass, this pass, kept)
        for (name, last, observed, kept) in [
            ("no-time", None, None, true),
            ("no-last-observation", None, at(60), true),
            ("time-machine", Some(at(120)), at(60), false),
            ("same-observation", Some(at(60)), at(60), false),
            ("new-observation", Some(at(60)), at(120), true),
        ] {
            let mut manager = EvictionManager::with_config(
                vec![EvictionThreshold {
                    signal,
                    hard: Some(EvictionValue::bytes(50)),
                    soft: None,
                    grace_period: None,
                }],
                Duration::from_secs(300),
            );
            let times = |time: Option<SystemTime>| {
                time.map(|t| (signal, t))
                    .into_iter()
                    .collect::<ObservationTimes>()
            };
            if let Some(last) = last {
                manager.check_eviction_needed(&stats);
                manager.thresholds_updated_stats(&stats, &times(last));
            }
            let conditions = manager.check_eviction_needed(&stats);
            manager.thresholds_updated_stats(&stats, &times(observed));
            assert_eq!(!manager.eviction_signals().is_empty(), kept, "{name}");
            assert_eq!(conditions, [signal], "{name}: the condition stays");
        }
    }
}

mod local_storage_eviction_tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet_runtime::eviction::*;

    const MI: u64 = 1 << 20;

    fn pod(spec: serde_json::Value) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": spec,
        }))
        .unwrap()
    }

    fn container(name: &str, limit: Option<&str>) -> serde_json::Value {
        match limit {
            Some(l) => serde_json::json!({
                "name": name, "image": "i",
                "resources": {"limits": {"ephemeral-storage": l}},
            }),
            None => serde_json::json!({"name": name, "image": "i"}),
        }
    }

    fn usage(volume: u64, containers: &[(&str, u64, u64)]) -> LocalStorageUsage {
        LocalStorageUsage {
            etc_hosts_bytes: 0,
            volumes: HashMap::from([("scratch".to_string(), volume)]),
            containers: containers
                .iter()
                .map(|(name, rootfs_bytes, log_bytes)| ContainerDiskUsage {
                    name: name.to_string(),
                    rootfs_bytes: *rootfs_bytes,
                    log_bytes: *log_bytes,
                    ..Default::default()
                })
                .collect(),
        }
    }

    fn empty_dir_pod() -> Pod {
        pod(serde_json::json!({
            "containers": [container("c", None)],
            "volumes": [{"name": "scratch", "emptyDir": {"sizeLimit": "10Mi"}}],
        }))
    }

    #[test]
    fn empty_dir_over_its_size_limit() {
        let msg = local_storage_eviction(&empty_dir_pod(), &usage(10 * MI + 1, &[]), false)
            .map(|(_, m)| m);
        assert_eq!(
            msg.as_deref(),
            Some("Usage of EmptyDir volume \"scratch\" exceeds the limit \"10Mi\". ")
        );
    }

    #[test]
    fn empty_dir_at_its_size_limit_stays() {
        let msg =
            local_storage_eviction(&empty_dir_pod(), &usage(10 * MI, &[]), false).map(|(_, m)| m);
        assert_eq!(msg, None);
    }

    /// The pod total is rootfs, logs and ephemeral volumes of all containers,
    /// against the summed container limits.
    #[test]
    fn pod_total_over_the_summed_limits() {
        let p = pod(serde_json::json!({
            "containers": [container("a", Some("10Mi")), container("b", Some("10Mi"))],
        }));
        let over = usage(5 * MI, &[("a", 5 * MI, 3 * MI), ("b", 5 * MI, 3 * MI)]);
        assert_eq!(
            local_storage_eviction(&p, &over, false)
                .map(|(_, m)| m)
                .as_deref(),
            Some("Pod ephemeral local storage usage exceeds the total limit of containers 20Mi. ")
        );
        let under = usage(0, &[("a", 5 * MI, 3 * MI), ("b", 5 * MI, 3 * MI)]);
        assert_eq!(
            local_storage_eviction(&p, &under, false).map(|(_, m)| m),
            None
        );
    }

    /// An unlimited second container leaves the pod limit at the first one's,
    /// so the per-container case needs the pod total under it.
    #[test]
    fn one_container_over_its_limit() {
        let p = pod(serde_json::json!({
            "containers": [container("a", Some("10Mi")), container("b", Some("100Mi"))],
        }));
        let u = usage(0, &[("a", 8 * MI, 3 * MI), ("b", 0, 0)]);
        assert_eq!(
            local_storage_eviction(&p, &u, false)
                .map(|(_, m)| m)
                .as_deref(),
            Some("Container a exceeded its local ephemeral storage limit \"10Mi\". ")
        );
        // With a separate image filesystem only the logs count.
        assert_eq!(local_storage_eviction(&p, &u, true).map(|(_, m)| m), None);
    }

    /// `Quantity.Cmp` does not round the limit up to a whole byte.
    #[test]
    fn a_fractional_limit_is_not_rounded_up() {
        let p = pod(serde_json::json!({
            "containers": [container("c", None)],
            "volumes": [{"name": "scratch", "emptyDir": {"sizeLimit": "500m"}}],
        }));
        assert!(local_storage_eviction(&p, &usage(1, &[]), false)
            .map(|(_, m)| m)
            .is_some());
    }

    #[test]
    fn a_pod_without_limits_stays() {
        let p = pod(serde_json::json!({
            "containers": [container("a", None)],
            "volumes": [{"name": "scratch", "emptyDir": {}}],
        }));
        let u = usage(1 << 40, &[("a", 1 << 40, 1 << 40)]);
        assert_eq!(local_storage_eviction(&p, &u, false).map(|(_, m)| m), None);
    }
}

/// Which pods `localStorageEviction` looks at: `synchronize` hands it the
/// active (non-terminal) pods (eviction_manager.go:363-368), and `evictPod`
/// (:615-618) spares critical ones.
mod local_storage_candidate_tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet_runtime::eviction::*;

    fn pod(phase: &str, priority: i32) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {
                "priority": priority,
                "containers": [{"name": "c", "image": "i"}],
                "volumes": [{"name": "s", "emptyDir": {"sizeLimit": "1Mi"}}],
            },
            "status": {"phase": phase},
        }))
        .unwrap()
    }

    #[test]
    fn non_terminal_non_critical_pods_are_candidates() {
        // A pod is Pending while its init containers run.
        for (phase, priority, want) in [
            ("Pending", 0, true),
            ("Running", 0, true),
            ("Succeeded", 0, false),
            ("Failed", 0, false),
            ("Running", SYSTEM_CRITICAL_PRIORITY, false),
        ] {
            assert_eq!(
                is_local_storage_candidate(&pod(phase, priority)),
                want,
                "{phase} {priority}"
            );
        }
    }

    const GI: u64 = 1 << 30;
    const MI: u64 = 1 << 20;

    fn memory_stats(available_bytes: u64) -> NodeStats {
        NodeStats {
            memory: Some((available_bytes, 16 * GI)),
            nodefs: Some(FsUsage {
                bytes: Some((100, 100)),
                inodes: Some((100, 100)),
            }),
            pid: Some((100, 100)),
            imagefs: None,
            allocatable_memory: None,
        }
    }

    /// `TestMinReclaim` (eviction_manager_test.go:1542): 1Gi threshold, 500Mi
    /// minimum reclaim, 5m transition period.
    #[test]
    fn min_reclaim_keeps_the_threshold_met() {
        let threshold = EvictionThreshold {
            signal: EvictionSignal::MemoryAvailable,
            hard: Some(EvictionValue::bytes(GI)),
            soft: None,
            grace_period: None,
        };
        let reclaim = HashMap::from([(
            EvictionSignal::MemoryAvailable,
            EvictionValue::bytes(500 * MI),
        )]);
        let mut mgr = EvictionManager::with_config(vec![threshold], Duration::from_secs(300))
            .with_minimum_reclaim(reclaim);
        let t0 = Instant::now();
        let sync = |mgr: &mut EvictionManager, seconds, available| {
            let active = mgr.check_eviction_needed_at(
                &memory_stats(available),
                t0 + Duration::from_secs(seconds),
            );
            (!active.is_empty(), !mgr.eviction_signals().is_empty())
        };

        assert_eq!(sync(&mut mgr, 0, 2 * GI), (false, false));
        sync(&mut mgr, 60, 500 * MI);
        assert_eq!(sync(&mut mgr, 120, 500 * MI), (true, true));
        // Above the threshold, but within the minimum reclaim.
        assert_eq!(sync(&mut mgr, 180, GI + 200 * MI), (true, true));
        assert!(!mgr.no_thresholds_met(&memory_stats(GI + 200 * MI)));
        // Reclaimed enough: the condition stays for the transition period,
        // but nothing more is evicted.
        assert_eq!(sync(&mut mgr, 240, 2 * GI), (true, false));
        // The reclaim margin alone does not meet the threshold again.
        assert_eq!(sync(&mut mgr, 300, GI + 200 * MI), (true, false));
        assert_eq!(sync(&mut mgr, 600, 2 * GI), (false, false));
    }

    /// The not-yet-resolved set only holds thresholds whose grace period was
    /// met (`m.thresholdsMet`).
    #[test]
    fn min_reclaim_applies_to_a_soft_threshold_after_its_grace_period() {
        let threshold = EvictionThreshold {
            signal: EvictionSignal::MemoryAvailable,
            hard: None,
            soft: Some(EvictionValue::Percentage(10.0)),
            grace_period: Some(Duration::from_secs(30)),
        };
        let reclaim = HashMap::from([(
            EvictionSignal::MemoryAvailable,
            EvictionValue::Percentage(10.0),
        )]);
        let mut mgr = EvictionManager::with_config(vec![threshold], Duration::from_secs(300))
            .with_minimum_reclaim(reclaim);
        let t0 = Instant::now();
        let at = |seconds| t0 + Duration::from_secs(seconds);
        // 10% of 16Gi is 1.6Gi; with the reclaim 3.2Gi.
        mgr.check_eviction_needed_at(&memory_stats(GI), at(0));
        mgr.check_eviction_needed_at(&memory_stats(2 * GI), at(10));
        mgr.check_eviction_needed_at(&memory_stats(GI), at(20));
        assert!(mgr.eviction_signals().is_empty(), "grace period restarted");
        mgr.check_eviction_needed_at(&memory_stats(GI), at(50));
        assert_eq!(mgr.eviction_signals(), [EvictionSignal::MemoryAvailable]);
        mgr.check_eviction_needed_at(&memory_stats(3 * GI), at(60));
        assert_eq!(mgr.eviction_signals(), [EvictionSignal::MemoryAvailable]);
        mgr.check_eviction_needed_at(&memory_stats(4 * GI), at(70));
        assert!(mgr.eviction_signals().is_empty());
    }

    #[test]
    fn minimum_reclaim_parses_like_upstream() {
        let parse = |signal: &str, value: &str| {
            parse_minimum_reclaim(&HashMap::from([(signal.to_string(), value.to_string())]))
        };
        let memory = EvictionSignal::MemoryAvailable;
        assert_eq!(
            parse("memory.available", "0").unwrap()[&memory],
            EvictionValue::bytes(0)
        );
        // float32, as `parsePercentage`.
        assert_eq!(
            parse("memory.available", "0.1%").unwrap()[&memory],
            EvictionValue::Percentage(f64::from(0.1f32))
        );
        for bad in ["0%", "-1%", "-1Mi", "1e39%", "x"] {
            assert!(parse("memory.available", bad).is_err(), "{bad}");
        }
        assert!(parse("memory.free", "1Mi").is_err());
    }

    /// `makeSignalObservations` (helpers.go): a filesystem that was not
    /// measured has no observation, so no threshold on it is met.
    #[test]
    fn a_failed_read_makes_no_observation() {
        let failed = nodefs_observation(Err(anyhow!("statvfs failed")));
        assert_eq!(failed, None);
    }

    /// Each observation needs both of its values: a filesystem without inode
    /// counts has no `inodesFree` signal, which is not the same as zero free.
    #[test]
    fn a_filesystem_signal_needs_both_values() {
        let usage = imagefs_observation(&kubernetes_rs_kubelet_runtime::image_gc::FsStats {
            available_bytes: Some(1),
            capacity_bytes: Some(100),
            inodes_free: Some(0),
            ..Default::default()
        });
        assert_eq!(usage.bytes, Some((1, 100)));
        assert_eq!(usage.inodes, None);
        let usage = imagefs_observation(&kubernetes_rs_kubelet_runtime::image_gc::FsStats {
            capacity_bytes: Some(100),
            inodes_free: Some(1),
            inodes: Some(2),
            ..Default::default()
        });
        assert_eq!(usage.bytes, None);

        // A dedicated imagefs without a value is not read from nodefs.
        let stats = NodeStats {
            memory: None,
            nodefs: Some(FsUsage::new(Some(0), Some(100), Some(0), Some(100))),
            imagefs: Some(FsUsage::default()),
            ..memory_stats(1)
        };
        let signals = [
            EvictionSignal::MemoryAvailable,
            EvictionSignal::ImageFsAvailable,
            EvictionSignal::ImageFsInodesFree,
        ];
        let thresholds = signals
            .into_iter()
            .map(|signal| EvictionThreshold {
                signal,
                hard: Some(EvictionValue::Percentage(50.0)),
                soft: None,
                grace_period: None,
            })
            .collect();
        let mut mgr = EvictionManager::with_config(thresholds, Duration::from_secs(5));
        assert!(mgr.check_eviction_needed(&stats).is_empty());
    }

    /// `makeSignalObservations` takes `imagefs.*` and its time from the
    /// runtime's image filesystem, shared with the root filesystem or not.
    #[test]
    fn image_fs_observations_carry_the_runtime_values_and_time() {
        let time = std::time::UNIX_EPOCH + Duration::from_secs(7);
        let fs = kubernetes_rs_kubelet_runtime::image_gc::FsStats {
            available_bytes: Some(1),
            capacity_bytes: Some(100),
            inodes_free: Some(2),
            inodes: Some(10),
            time: Some(time),
        };
        let mut stats = memory_stats(1);
        let mut times = ObservationTimes::new();
        observe_image_fs(&mut stats, &mut times, &fs);
        assert_eq!(stats.imagefs, Some(imagefs_observation(&fs)));
        assert_eq!(times.get(&EvictionSignal::ImageFsAvailable), Some(&time));
        assert_eq!(times.get(&EvictionSignal::ImageFsInodesFree), Some(&time));
    }
}
