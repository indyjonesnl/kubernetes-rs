//! The node object of `/stats/summary`: the root cgroup as cAdvisor reads it
//! (`pkg/kubelet/stats/helper.go`, cAdvisor's raw handler and libcontainer's
//! `fs2`), and the root and image filesystems.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_kubelet::node_stats::{
    memory_available_observation, root_cgroup_stats, CpuUsageSampler,
};
use kubernetes_rs_kubelet::server::{read_only_router, ServerState};
use kubernetes_rs_kubelet::server_resource_metrics::node_usage;
use kubernetes_rs_storage::StorageBackend;
use serde_json::Value;
use tower::ServiceExt;

fn write(root: &Path, files: &[(&str, &str)]) {
    for (name, body) in files {
        let path = root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
}

const MEMINFO: &str = "MemTotal:        1000 kB\nMemFree:          100 kB\n\
                       SwapTotal:        500 kB\nSwapFree:         300 kB\n";

/// The root cgroup v2 has no `memory.current`: usage is `anon` + `file`, swap
/// is what `/proc/meminfo` reports used, and both limits are the machine's.
#[test]
fn root_cgroup_v2_emulates_memory_usage_from_meminfo() {
    let dir = tempfile::tempdir().unwrap();
    let (cg, proc) = (dir.path().join("cg"), dir.path().join("proc"));
    write(
        &cg,
        &[
            ("cgroup.controllers", "cpu memory"),
            ("cpu.stat", "usage_usec 7\nuser_usec 3\n"),
            (
                "memory.stat",
                "anon 300000\nfile 200000\ninactive_file 100000\npgfault 11\npgmajfault 2\n",
            ),
            (
                "cpu.pressure",
                "some avg10=1.50 avg60=0.00 avg300=0.00 total=9\n",
            ),
        ],
    );
    write(&proc, &[("meminfo", MEMINFO)]);

    let got = root_cgroup_stats(&cg, &proc, false).unwrap();
    assert_eq!(got.cpu.usage_core_nano_seconds, Some(7000));
    assert_eq!(got.cpu.usage_nano_cores, Some(0));
    assert_eq!(got.cpu.psi, None);
    // `anon` + `file`, not `MemTotal` - `MemFree` (900 kB here).
    assert_eq!(got.memory.usage_bytes, Some(500_000));
    assert_eq!(got.memory.working_set_bytes, Some(400_000));
    assert_eq!(got.memory.available_bytes, Some(1000 * 1024 - 400_000));
    assert_eq!(got.memory.rss_bytes, Some(300_000));
    assert_eq!(got.memory.page_faults, Some(11));
    assert_eq!(got.memory.major_page_faults, Some(2));
    assert_eq!(got.swap.swap_usage_bytes, Some(200 * 1024));
    assert_eq!(got.swap.swap_available_bytes, Some(300 * 1024));
    assert_eq!(got.io, None);
    assert!(got.start_time.is_some());

    // `KubeletPSI`: a missing pressure file is all zeros.
    let got = root_cgroup_stats(&cg, &proc, true).unwrap();
    let psi = got.cpu.psi.unwrap();
    assert_eq!((psi.some.total, psi.some.avg10), (9, 1.5));
    assert_eq!(got.memory.psi, Some(Default::default()));
    assert_eq!(got.io.unwrap().psi, Some(Default::default()));
}

/// Inside a cgroup namespace the root does have `memory.current`.
#[test]
fn namespaced_cgroup_v2_root_reads_memory_current() {
    let dir = tempfile::tempdir().unwrap();
    let (cg, proc) = (dir.path().join("cg"), dir.path().join("proc"));
    write(
        &cg,
        &[
            ("cgroup.controllers", "cpu memory"),
            ("cpu.stat", "usage_usec 1\n"),
            ("memory.current", "700000\n"),
            ("memory.swap.current", "4096\n"),
            ("memory.stat", "anon 1\nfile 2\ninactive_file 800000\n"),
        ],
    );
    write(&proc, &[("meminfo", MEMINFO)]);

    let got = root_cgroup_stats(&cg, &proc, false).unwrap();
    assert_eq!(got.memory.usage_bytes, Some(700_000));
    // The working set never goes below zero.
    assert_eq!(got.memory.working_set_bytes, Some(0));
    assert_eq!(got.swap.swap_usage_bytes, Some(4096));
}

/// cgroup v1 reads `cpuacct` and the `total_*` memory keys.
#[test]
fn root_cgroup_v1() {
    let dir = tempfile::tempdir().unwrap();
    let (cg, proc) = (dir.path().join("cg"), dir.path().join("proc"));
    write(
        &cg,
        &[
            ("cpuacct/cpuacct.usage", "12345\n"),
            ("memory/memory.usage_in_bytes", "600000\n"),
            (
                "memory/memory.stat",
                "total_rss 5\ntotal_swap 6\ntotal_inactive_file 100000\npgfault 1\npgmajfault 0\n",
            ),
        ],
    );
    write(&proc, &[("meminfo", MEMINFO)]);

    let got = root_cgroup_stats(&cg, &proc, false).unwrap();
    assert_eq!(got.cpu.usage_core_nano_seconds, Some(12345));
    assert_eq!(got.memory.working_set_bytes, Some(500_000));
    assert_eq!(got.memory.rss_bytes, Some(5));
    assert_eq!(got.swap.swap_usage_bytes, Some(6));
}

#[test]
fn an_unreadable_root_cgroup_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    assert!(root_cgroup_stats(dir.path(), dir.path(), false).is_err());
}

/// `InstCpuStats`: core-nanoseconds per second between the last two samples.
#[test]
fn cpu_usage_rate_is_between_the_last_two_samples() {
    let sampler = CpuUsageSampler::default();
    let start = Instant::now();
    sampler.add(start, 1_000);
    assert_eq!(sampler.usage_nano_cores(), None);
    sampler.add(start + Duration::from_secs(10), 5_000_001_000);
    assert_eq!(sampler.usage_nano_cores(), Some(500_000_000));
    sampler.add(start + Duration::from_secs(20), 5_000_001_000);
    assert_eq!(sampler.usage_nano_cores(), Some(0));
    // "cumulative stats decrease": no rate for that pair.
    sampler.add(start + Duration::from_secs(30), 1);
    assert_eq!(sampler.usage_nano_cores(), None);
}

async fn summary(kubelet: Arc<Kubelet>, query: &str) -> (StatusCode, String) {
    let app = read_only_router(ServerState {
        node_name: "node-x".into(),
        storage: kubelet.storage.clone(),
        kubelet: Some(kubelet),
    });
    let resp = app
        .oneshot(
            Request::builder()
                .uri(format!("/stats/summary{query}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// `summaryProviderImpl.Get` / `GetCPUAndMemoryStats`
/// (`pkg/kubelet/server/stats/summary.go`) with `ImageFsStats`
/// (`cri_stats_provider.go`): the image filesystem is also the container one.
#[tokio::test]
#[serial_test::serial]
async fn summary_reports_the_node_cpu_memory_and_filesystems() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let mut kubelet = Kubelet::new(
        "node-x".into(),
        Arc::new(StorageBackend::new_memory()),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    kubelet.eviction_root_dir = dir.path().to_path_buf();
    let kubelet = Arc::new(kubelet);

    // `ImageFsStats`: no filesystem is an error.
    let (status, body) = summary(kubelet.clone(), "").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        body.starts_with("Internal Error: failed to get imageFs stats: "),
        "{body}"
    );

    fake.set_image_filesystems(vec![v1::FilesystemUsage {
        timestamp: 1_000_000_000,
        fs_id: Some(v1::FilesystemIdentifier {
            mountpoint: dir.path().display().to_string(),
        }),
        used_bytes: Some(v1::UInt64Value { value: 4242 }),
        inodes_used: Some(v1::UInt64Value { value: 7 }),
    }]);
    let (status, body) = summary(kubelet.clone(), "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let node = serde_json::from_str::<Value>(&body).unwrap()["node"].clone();
    for pointer in [
        "/cpu/usageCoreNanoSeconds",
        "/memory/workingSetBytes",
        "/memory/availableBytes",
        "/fs/capacityBytes",
        "/fs/usedBytes",
        "/fs/inodesUsed",
        "/runtime/imageFs/capacityBytes",
        "/runtime/imageFs/availableBytes",
    ] {
        assert!(
            node.pointer(pointer).and_then(Value::as_u64).unwrap_or(0) > 0,
            "{pointer}: {node}"
        );
    }
    assert!(node["cpu"]["usageNanoCores"].is_u64(), "{node}");
    assert!(node["swap"]["swapUsageBytes"].is_u64(), "{node}");
    assert_eq!(node["runtime"]["imageFs"]["usedBytes"], 4242);
    assert_eq!(node["runtime"]["imageFs"]["inodesUsed"], 7);
    assert_eq!(node["runtime"]["containerFs"], node["runtime"]["imageFs"]);

    // A filesystem this node does not know is reported without capacities.
    fake.set_image_filesystems(vec![v1::FilesystemUsage {
        timestamp: 1_000_000_000,
        used_bytes: Some(v1::UInt64Value { value: 1 }),
        ..Default::default()
    }]);
    let (status, body) = summary(kubelet.clone(), "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let node = serde_json::from_str::<Value>(&body).unwrap()["node"].clone();
    assert!(node["runtime"]["imageFs"].get("capacityBytes").is_none());

    let (status, body) = summary(kubelet, "?only_cpu_and_memory=true").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let node = serde_json::from_str::<Value>(&body).unwrap()["node"].clone();
    assert!(node["memory"]["workingSetBytes"].as_u64().unwrap() > 0);
    assert!(node["startTime"].is_string(), "{node}");
    for absent in ["fs", "runtime", "rlimit"] {
        assert!(node.get(absent).is_none(), "{absent}: {node}");
    }
}

/// The node memory eviction and `/metrics/resource` read is the summary's:
/// the root cgroup's working set, not `/proc/meminfo`'s `MemAvailable`
/// (`makeMemoryAvailableSignalObservation`, eviction/helpers.go;
/// `GetCPUAndMemoryStats`, server/stats/summary.go).
#[test]
fn eviction_and_resource_metrics_use_the_root_cgroup() {
    let dir = tempfile::tempdir().unwrap();
    let (cg, proc) = (dir.path().join("cg"), dir.path().join("proc"));
    write(
        &cg,
        &[
            ("cgroup.controllers", "cpu memory"),
            ("cpu.stat", "usage_usec 7\n"),
            (
                "memory.stat",
                "anon 300000\nfile 200000\ninactive_file 100000\n",
            ),
        ],
    );
    write(&proc, &[("meminfo", MEMINFO)]);

    let capacity = 1000 * 1024;
    assert_eq!(
        memory_available_observation(&cg, &proc),
        Some((capacity - 400_000, capacity))
    );
    assert_eq!(memory_available_observation(&proc, &proc), None);

    let usage = node_usage(&root_cgroup_stats(&cg, &proc, false).unwrap());
    assert_eq!(usage.cpu_usage_core_ns.unwrap().value, 7000);
    assert_eq!(usage.memory_working_set.unwrap().value, 400_000);
    assert_eq!(usage.swap_usage.unwrap().value, 200 * 1024);
}
