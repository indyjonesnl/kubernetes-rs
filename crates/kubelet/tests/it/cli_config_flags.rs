//! The `KubeletConfiguration` flags of `AddKubeletConfigFlags`
//! (cmd/kubelet/app/options/options.go:324-500, release-1.35), and their
//! precedence over the config file (`kubeletConfigFlagPrecedence`,
//! cmd/kubelet/app/server.go:405-431).

use clap::Parser;
use kubernetes_rs_kubelet::cli::{
    build_eviction_manager, check_file_check_frequency, check_start_durations, load_configuration,
    Args,
};
use kubernetes_rs_kubelet::config::KubeletConfiguration;
use std::collections::HashMap;

const SECOND: i64 = 1_000_000_000;

fn parse(flags: &[&str]) -> Args {
    let mut argv = vec!["kubelet"];
    argv.extend_from_slice(flags);
    Args::try_parse_from(argv).expect("flags parse")
}

fn load(flags: &[&str]) -> KubeletConfiguration {
    load_configuration(&parse(flags))
        .expect("configuration loads")
        .expect("a configuration")
}

fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn flags_set_their_config_fields_without_a_config_file() {
    let config = load(&[
        "--sync-frequency=30s",
        "--file-check-frequency=31s",
        "--http-check-frequency=32s",
        "--manifest-url=http://manifests.example/pods",
        "--node-status-update-frequency=33s",
        "--node-status-max-images=7",
        "--runtime-request-timeout=5m",
        "--volume-stats-agg-period=-1s",
        "--max-pods=42",
        "--pods-per-core=3",
        "--image-gc-high-threshold=70",
        "--image-gc-low-threshold=60",
        "--minimum-image-ttl-duration=4m",
        "--container-log-max-size=20Mi",
        "--container-log-max-files=3",
        "--enable-debugging-handlers=false",
        "--contention-profiling",
    ]);

    assert_eq!(config.sync_frequency, Some(30 * SECOND));
    assert_eq!(config.file_check_frequency, Some(31 * SECOND));
    assert_eq!(config.http_check_frequency, Some(32 * SECOND));
    assert_eq!(
        config.static_pod_url.as_deref(),
        Some("http://manifests.example/pods")
    );
    assert_eq!(config.node_status_update_frequency, Some(33 * SECOND));
    assert_eq!(config.node_status_max_images, Some(7));
    assert_eq!(config.runtime_request_timeout, Some(300 * SECOND));
    assert_eq!(config.volume_stats_agg_period, Some(-SECOND));
    assert_eq!(config.max_pods, Some(42));
    assert_eq!(config.pods_per_core, Some(3));
    assert_eq!(config.image_gc_high_threshold_percent, Some(70));
    assert_eq!(config.image_gc_low_threshold_percent, Some(60));
    assert_eq!(config.image_minimum_gc_age, Some(240 * SECOND));
    assert_eq!(config.container_log_max_size.as_deref(), Some("20Mi"));
    assert_eq!(config.container_log_max_files, Some(3));
    assert_eq!(config.enable_debugging_handlers, Some(false));
    assert_eq!(config.enable_contention_profiling, Some(true));
}

/// `cliflag.MapStringString` and `ColonSeparatedMultimapStringString`: the first
/// use clears the file's value, further uses accumulate.
#[test]
fn map_flags_replace_the_file_value_and_accumulate() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("kubelet.yaml");
    std::fs::write(
        &file,
        "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n\
         systemReserved:\n  pid: \"100\"\nkubeReserved:\n  pid: \"200\"\n\
         staticPodURLHeader:\n  old: [\"x\"]\nmaxPods: 10\npodsPerCore: 2\n",
    )
    .unwrap();

    let config = load(&[
        "--config",
        file.to_str().unwrap(),
        "--system-reserved=cpu=200m, memory=500Mi",
        "--system-reserved",
        "ephemeral-storage=1Gi",
        "--manifest-url-header=a:hello,b:again",
        "--manifest-url-header",
        "b: beautiful ",
        "--max-pods=20",
    ]);

    assert_eq!(
        config.system_reserved,
        Some(map(&[
            ("cpu", "200m"),
            ("memory", "500Mi"),
            ("ephemeral-storage", "1Gi")
        ]))
    );
    assert_eq!(config.kube_reserved, Some(map(&[("pid", "200")])));
    let headers = config.static_pod_url_header.expect("headers");
    assert_eq!(headers.len(), 2);
    assert_eq!(headers["a"], ["hello"]);
    assert_eq!(headers["b"], ["again", "beautiful"]);
    assert_eq!(config.max_pods, Some(20));
    assert_eq!(config.pods_per_core, Some(2), "unset flags keep the file");
}

/// `RegisterWithTaintsVar.Set` (pkg/util/flag/flags.go:266-286): each use
/// replaces the list, an empty value clears it.
#[test]
fn register_with_taints_flag_parses_as_upstream() {
    let config = load(&[
        "--register-with-taints=a=b:NoSchedule",
        "--register-with-taints=dedicated=gpu:NoExecute,spot:PreferNoSchedule",
    ]);
    let taints: Vec<(String, Option<String>, String)> = config
        .register_with_taints
        .expect("taints")
        .into_iter()
        .map(|t| (t.key, t.value, t.effect))
        .collect();
    assert_eq!(
        taints,
        [
            (
                "dedicated".to_string(),
                Some("gpu".to_string()),
                "NoExecute".to_string()
            ),
            ("spot".to_string(), None, "PreferNoSchedule".to_string()),
        ]
    );

    let cleared = load(&["--register-with-taints="]).register_with_taints;
    assert_eq!(cleared.map(|t| t.len()), Some(0));
}

/// `parseTaint` and `ParseTaints` (pkg/util/taints/taints.go:38-125).
#[test]
fn register_with_taints_flag_rejects_what_upstream_rejects() {
    for bad in [
        "key",
        "key=value",
        "key:Never",
        "a=b=c:NoSchedule",
        "a:NoSchedule:x",
        "bad key:NoSchedule",
        "k=bad value:NoSchedule",
        "k=a:NoSchedule,k=b:NoSchedule",
    ] {
        let flag = format!("--register-with-taints={bad}");
        assert!(
            Args::try_parse_from(["kubelet", &flag]).is_err(),
            "{bad} must be rejected"
        );
    }
}

#[test]
fn malformed_map_flags_are_rejected() {
    for flag in ["--system-reserved=cpu", "--manifest-url-header=novalue"] {
        assert!(Args::try_parse_from(["kubelet", flag]).is_err(), "{flag}");
    }
}

#[test]
fn flag_values_are_validated_like_the_file() {
    for flag in [
        "--max-pods=-1",
        "--image-gc-high-threshold=101",
        "--container-log-max-files=1",
    ] {
        assert!(load_configuration(&parse(&[flag])).is_err(), "{flag}");
    }
}

/// `SetDefaults_KubeletConfiguration` derives `nodeStatusReportFrequency` from
/// `nodeStatusUpdateFrequency` before the flags are applied, so the flag does
/// not move it (v1beta1/defaults.go:139-148).
#[test]
fn node_status_update_frequency_flag_leaves_the_report_frequency() {
    let config = load(&["--node-status-update-frequency=4s"]);
    assert_eq!(
        config.effective_node_status_report_frequency().as_secs(),
        300
    );
}

/// Without a config file the flags go over `NewKubeletConfiguration`, which
/// applies the legacy defaults (cmd/kubelet/app/options/options.go:195-222): a
/// configuration flag must not turn on webhook authentication or authorization.
#[test]
fn flags_without_a_config_file_keep_the_legacy_auth_defaults() {
    let config = load(&["--image-gc-high-threshold=100"]);
    let (authn, authz) =
        kubernetes_rs_kubelet::server_auth::resolve_auth_config(Some(&config), &Default::default());
    assert!(authn.anonymous_enabled);
    assert!(!authn.webhook_enabled);
    assert_eq!(
        authz.mode,
        kubernetes_rs_kubelet::server_auth::AuthzMode::AlwaysAllow
    );
}

/// The flags must not change what an unrelated part of the kubelet defaults to.
#[test]
fn flags_without_a_config_file_keep_the_default_eviction_thresholds() {
    let args = parse(&["--max-pods=42"]);
    let config = load_configuration(&args).unwrap();
    let without = build_eviction_manager(&args, None).unwrap();
    let with = build_eviction_manager(&args, config.as_ref()).unwrap();
    let sorted = |m: &kubernetes_rs_kubelet::eviction::EvictionManager| {
        let mut all: Vec<String> = m.thresholds.iter().map(|t| format!("{t:?}")).collect();
        all.sort();
        all
    };
    assert_eq!(sorted(&with), sorted(&without));
}

/// The flags are applied after `SetDefaults_KubeletConfiguration`
/// (cmd/kubelet/app/server.go:405-431), so a zero from a flag is not defaulted.
#[test]
fn a_zero_flag_is_not_defaulted() {
    let config = load(&[
        "--max-pods=0",
        "--sync-frequency=0s",
        "--file-check-frequency=0s",
        "--http-check-frequency=0s",
        "--node-status-update-frequency=0s",
        "--runtime-request-timeout=0s",
        "--volume-stats-agg-period=0s",
        "--minimum-image-ttl-duration=0s",
        "--container-log-max-size=",
    ]);
    // A period that is always due.
    let due = std::time::Duration::from_nanos(1);
    assert_eq!(config.effective_max_pods(), 0);
    assert_eq!(config.effective_sync_frequency(), due);
    assert_eq!(config.effective_file_check_frequency(), due);
    assert_eq!(config.effective_http_check_frequency(), due);
    assert_eq!(config.effective_node_status_update_frequency(), due);
    assert_eq!(config.effective_runtime_request_timeout(), due);
    // `fsResourceAnalyzer.Start`: a zero period disables collection.
    assert!(config.effective_volume_stats_agg_period().is_zero());
    assert!(config.effective_image_minimum_gc_age().is_zero());
    assert_eq!(config.image_minimum_gc_age_ns(), 0);
    assert_eq!(config.effective_container_log_config().max_size, "");
}

/// The same zeros in the file are unset (v1beta1/defaults.go).
#[test]
fn a_zero_in_the_file_is_defaulted() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("kubelet.yaml");
    std::fs::write(
        &file,
        "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n\
         maxPods: 0\nsyncFrequency: 0s\nfileCheckFrequency: 0s\nhttpCheckFrequency: 0s\n\
         nodeStatusUpdateFrequency: 0s\nruntimeRequestTimeout: 0s\n\
         volumeStatsAggPeriod: 0s\nimageMinimumGCAge: 0s\ncontainerLogMaxSize: \"\"\n",
    )
    .unwrap();

    let config = load(&["--config", file.to_str().unwrap()]);
    let secs = std::time::Duration::from_secs;
    assert_eq!(config.effective_max_pods(), 110);
    assert_eq!(config.effective_sync_frequency(), secs(60));
    assert_eq!(config.effective_file_check_frequency(), secs(20));
    assert_eq!(config.effective_http_check_frequency(), secs(20));
    assert_eq!(config.effective_node_status_update_frequency(), secs(10));
    assert_eq!(config.effective_runtime_request_timeout(), secs(120));
    assert_eq!(config.effective_volume_stats_agg_period(), secs(60));
    assert_eq!(config.effective_image_minimum_gc_age(), secs(120));
    assert_eq!(config.effective_container_log_config().max_size, "10Mi");
    assert!(check_start_durations(Some(&config)).is_ok());
}

/// `NewMainKubelet` (kubelet.go:408, :457) and `NewSourceFile`
/// (config/file.go:93) fail to start on these.
#[test]
fn zero_duration_flags_upstream_cannot_start_with_are_refused() {
    for flag in ["--sync-frequency=0s", "--runtime-request-timeout=0s"] {
        assert!(
            check_start_durations(Some(&load(&[flag]))).is_err(),
            "{flag}"
        );
    }
    let path = std::path::Path::new("/etc/kubernetes/manifests");
    let config = load(&["--file-check-frequency=0s"]);
    assert!(check_file_check_frequency(Some(path), Some(&config)).is_err());
    assert!(check_file_check_frequency(None, Some(&config)).is_ok());
}
