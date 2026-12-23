//! `--write-config-to` (cmd/kube-proxy/app/options.go `writeConfigFile`):
//! the defaulted configuration the flags describe is written and the process
//! exits.

use kubernetes_rs_kube_proxy::config::{load_config_from_file, Duration};
use std::process::Command;

fn kube_proxy(flags: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_kube-proxy"))
        .args(flags)
        .output()
        .unwrap()
}

#[test]
fn write_config_to_writes_the_flags_and_exits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    let out = kube_proxy(&[
        "--write-config-to",
        path.to_str().unwrap(),
        "--cluster-cidr",
        "10.244.0.0/16",
        "--bind-address",
        "192.0.2.7",
        "--config-sync-period",
        "7m",
        "--show-hidden-metrics-for-version",
        "1.34",
        "--iptables-sync-period",
        "45s",
        "--masquerade-all",
        "--hostname-override",
        " Node-A ",
        "--ipvs-scheduler",
        "lc",
        "--ipvs-exclude-cidrs",
        "10.0.0.0/8,192.168.0.0/16",
        "--ipvs-strict-arp",
        "--ipvs-tcp-timeout",
        "1s",
        "--ipvs-tcpfin-timeout",
        "2s",
        "--ipvs-udp-timeout",
        "3s",
        "--ipvs-sync-period",
        "9s",
        "--healthz-port",
        "0",
    ]);
    assert!(out.status.success(), "{out:?}");

    let c = load_config_from_file(&path).unwrap();
    assert_eq!(c.cluster_cidr, "10.244.0.0/16");
    assert_eq!(c.bind_address, "192.0.2.7");
    assert_eq!(c.config_sync_period, Duration::secs(7 * 60));
    assert_eq!(c.show_hidden_metrics_for_version, "1.34");
    assert_eq!(c.hostname_override, "node-a");
    // `platformApplyDefaults`.
    assert_eq!(c.mode, "iptables");
    assert_eq!(c.detect_local_mode, "ClusterCIDR");
    assert_eq!(c.iptables.sync_period, Duration::secs(45));
    assert!(c.iptables.masquerade_all);
    // Only the selected mode's section carries masqueradeAll and the sync
    // periods (conversion.go:40-58).
    assert!(!c.nftables.masquerade_all);
    assert_eq!(c.ipvs.scheduler, "lc");
    assert_eq!(c.ipvs.exclude_cidrs, ["10.0.0.0/8", "192.168.0.0/16"]);
    assert!(c.ipvs.strict_arp);
    assert_eq!(c.ipvs.tcp_timeout, Duration::secs(1));
    assert_eq!(c.ipvs.tcp_fin_timeout, Duration::secs(2));
    assert_eq!(c.ipvs.udp_timeout, Duration::secs(3));
    // options.go Complete(): the deprecated ports do not apply when writing.
    assert_eq!(c.healthz_bind_address, "0.0.0.0:10256");
}

#[test]
fn invalid_flag_values_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    let path = path.to_str().unwrap();
    for (flag, value, want) in [
        ("--bind-address", "nope", "nope"),
        ("--config-sync-period", "0s", "ConfigSyncPeriod"),
        (
            "--show-hidden-metrics-for-version",
            "x",
            "ShowHiddenMetricsForVersion",
        ),
    ] {
        let out = kube_proxy(&["--write-config-to", path, flag, value]);
        assert!(!out.status.success(), "{flag} {value}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(want), "{flag}: {stderr}");
    }
}
