//! `syncIPTablesRules` (pkg/kubelet/kubelet_network_linux.go) and `Monitor`
//! (pkg/util/iptables/iptables.go) against a stateful fake `iptables`.

use clap::Parser;
use kubernetes_rs_kubelet::cli::{make_iptables_util_chains, Args};
use kubernetes_rs_kubelet::config::KubeletConfiguration;
use kubernetes_rs_kubelet::network_util::{init_network_util_with, Iptables};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// A fake `iptables` keeping chains and rules as files under `state/` and
/// appending every call but `--version` to `log`.
struct Fake {
    dir: tempfile::TempDir,
}

impl Fake {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("state")).unwrap();
        let script = format!(
            r#"#!/bin/sh
d='{}'
if [ "$1" = --version ]; then echo 'iptables v1.8.9'; exit 0; fi
if [ "$1" = -w ]; then shift 2; fi
echo "$*" >> "$d/log"
op=$1; chain=$2; table=$4; shift 4
file="$d/state/$table.$chain"
case $op in
  -N) [ -e "$file" ] && exit 1; : > "$file" ;;
  -S) [ "$chain" = POSTROUTING ] && exit 0; [ -e "$file" ] || exit 1 ;;
  -C) grep -qxF -- "$*" "$file" 2>/dev/null || exit 1 ;;
  -I|-A) echo "$*" >> "$file" ;;
  -X) rm -f "$file" ;;
esac
"#,
            dir.path().display()
        );
        let path = dir.path().join("iptables");
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        Self { dir }
    }

    fn client(&self, ipv6: bool) -> Iptables {
        Iptables::new(self.dir.path().join("iptables").display().to_string(), ipv6)
    }

    fn calls(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.path().join("log"))
            .unwrap_or_default()
            .lines()
            .map(String::from)
            .collect()
    }

    fn chain(&self, name: &str) -> PathBuf {
        self.dir.path().join("state").join(name)
    }
}

const DROP_RULE: &str = "-m comment --comment block incoming localnet connections \
    --dst 127.0.0.0/8 ! --src 127.0.0.0/8 -m conntrack ! --ctstate \
    RELATED,ESTABLISHED,DNAT -j DROP";

#[test]
fn ipv4_rules_drop_martian_localhost_packets() {
    let fake = Fake::new();
    assert!(fake.client(false).sync_rules());
    assert_eq!(
        fake.calls(),
        [
            "-N KUBE-IPTABLES-HINT -t mangle".to_string(),
            "-N KUBE-FIREWALL -t filter".to_string(),
            "-C OUTPUT -t filter -j KUBE-FIREWALL".to_string(),
            "-I OUTPUT -t filter -j KUBE-FIREWALL".to_string(),
            "-C INPUT -t filter -j KUBE-FIREWALL".to_string(),
            "-I INPUT -t filter -j KUBE-FIREWALL".to_string(),
            format!("-C KUBE-FIREWALL -t filter {DROP_RULE}"),
            format!("-A KUBE-FIREWALL -t filter {DROP_RULE}"),
        ]
    );

    // Existing chains and rules are left alone.
    assert!(fake.client(false).sync_rules());
    let added = |calls: Vec<String>| {
        calls
            .iter()
            .filter(|c| c.starts_with("-A ") || c.starts_with("-I "))
            .count()
    };
    assert_eq!(added(fake.calls()), 3);
}

#[test]
fn ipv6_gets_only_the_hint_chain() {
    let fake = Fake::new();
    assert!(fake.client(true).sync_rules());
    assert_eq!(fake.calls(), ["-N KUBE-IPTABLES-HINT -t mangle"]);
}

#[test]
fn an_absent_iptables_is_skipped() {
    let client = Iptables::new("/nonexistent/iptables", false);
    assert!(!client.present());
    assert!(!client.sync_rules());
    init_network_util_with(vec![client]);
}

fn wait_for(what: &str, path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !path.exists() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn monitor_reloads_after_a_flush() {
    let fake = Fake::new();
    let client = fake.client(false);
    let tables = ["mangle", "nat", "filter"];
    let canaries: Vec<PathBuf> = tables
        .iter()
        .map(|t| fake.chain(&format!("{t}.KUBE-KUBELET-CANARY")))
        .collect();
    let (stop, stopped) = mpsc::channel();
    let (reloaded, reloads) = mpsc::channel();
    let monitor = std::thread::spawn(move || {
        client.monitor(
            "KUBE-KUBELET-CANARY",
            &tables,
            move || reloaded.send(()).unwrap(),
            Duration::from_millis(20),
            &stopped,
        )
    });

    for canary in &canaries {
        wait_for("canary created", canary);
    }
    assert!(reloads.try_recv().is_err());

    for canary in &canaries {
        std::fs::remove_file(canary).unwrap();
    }
    reloads
        .recv_timeout(Duration::from_secs(20))
        .expect("reload after the flush");
    for canary in &canaries {
        wait_for("canary created again", canary);
    }

    stop.send(()).unwrap();
    monitor.join().unwrap();
    assert!(canaries.iter().all(|c| !c.exists()));
}

#[test]
fn util_chains_flag_overrides_the_config_file() {
    let parse = |extra: &[&str]| {
        let mut args = vec!["kubelet", "--hostname-override", "n"];
        args.extend(extra);
        Args::try_parse_from(args).unwrap()
    };
    let config = |yaml: &str| -> KubeletConfiguration { serde_yaml::from_str(yaml).unwrap() };
    let off = config("makeIPTablesUtilChains: false");
    let on = config("makeIPTablesUtilChains: true");

    assert!(make_iptables_util_chains(&parse(&[]), None));
    assert!(!make_iptables_util_chains(&parse(&[]), Some(&off)));
    assert!(make_iptables_util_chains(
        &parse(&["--make-iptables-util-chains"]),
        Some(&off)
    ));
    assert!(!make_iptables_util_chains(
        &parse(&["--make-iptables-util-chains=false"]),
        Some(&on)
    ));
}
